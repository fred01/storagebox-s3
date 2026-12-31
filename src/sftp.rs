//! Небольшой пул SFTP-соединений с переподключением.
//!
//! Hetzner разрешает не больше 10 одновременных соединений на Storage Box.
//! Каждое соединение пула мультиплексирует любое число запросов.

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use anyhow::{Context as _, bail};
use russh::client;
use russh::keys::{HashAlg, PrivateKeyWithHashAlg, PublicKeyOrCertificate, load_secret_key};
use russh_sftp::client::SftpSession;
use russh_sftp::client::error::Error;
use russh_sftp::protocol::StatusCode;
use tokio::sync::Mutex;

const PROBE_INTERVAL: Duration = Duration::from_secs(30);

#[derive(Clone)]
pub struct SftpConfig {
    pub host: String,
    pub port: u16,
    pub user: String,
    pub password: Option<String>,
    pub key_file: Option<PathBuf>,
    /// Ожидаемый отпечаток ключа сервера, `SHA256:...`.
    pub host_fingerprint: String,
    pub connections: usize,
}

struct Verifier {
    expected: String,
}

impl client::Handler for Verifier {
    type Error = anyhow::Error;

    async fn check_server_key(&mut self, key: &PublicKeyOrCertificate) -> Result<bool, Self::Error> {
        // Сертификаты не принимаем: подпись CA и срок действия проверять нечем.
        let PublicKeyOrCertificate::PublicKey { key, .. } = key else {
            bail!("сервер предъявил сертификат вместо ключа");
        };
        let actual = key.fingerprint(HashAlg::Sha256).to_string();
        if actual != self.expected {
            bail!("ключ сервера {actual} не совпадает с ожидаемым {}", self.expected);
        }
        Ok(true)
    }
}

pub struct Conn {
    ssh: client::Handle<Verifier>,
    pub sftp: SftpSession,
}

/// Соединение и время его последней проверки.
type Slot = Option<(Arc<Conn>, Instant)>;

pub struct Pool {
    config: SftpConfig,
    slots: Vec<Mutex<Slot>>,
    next: AtomicUsize,
}

impl Pool {
    pub fn new(config: SftpConfig) -> Self {
        let slots = (0..config.connections.clamp(1, 10)).map(|_| Mutex::new(None)).collect();
        Self {
            config,
            slots,
            next: AtomicUsize::new(0),
        }
    }

    pub async fn get(&self) -> anyhow::Result<Arc<Conn>> {
        let index = self.next.fetch_add(1, Ordering::Relaxed) % self.slots.len();
        let mut slot = self.slots[index].lock().await;
        if let Some((conn, checked)) = slot.as_mut()
            && !conn.ssh.is_closed()
        {
            // SFTP-сессия может умереть и при живом SSH, поэтому изредка проверяем.
            if checked.elapsed() < PROBE_INTERVAL {
                return Ok(conn.clone());
            }
            if conn.sftp.metadata(".").await.is_ok() {
                *checked = Instant::now();
                return Ok(conn.clone());
            }
        }
        let conn = Arc::new(self.connect().await.context("не удалось подключиться по SFTP")?);
        *slot = Some((conn.clone(), Instant::now()));
        Ok(conn)
    }

    async fn connect(&self) -> anyhow::Result<Conn> {
        let c = &self.config;
        let mut ssh_config = client::Config::default();
        ssh_config.keepalive_interval = Some(Duration::from_secs(15));
        ssh_config.keepalive_max = 3;
        ssh_config.nodelay = true;
        let verifier = Verifier {
            expected: c.host_fingerprint.clone(),
        };
        let mut ssh = client::connect(Arc::new(ssh_config), (c.host.as_str(), c.port), verifier).await?;

        let auth = if let Some(path) = &c.key_file {
            let key = load_secret_key(path, None).with_context(|| format!("ключ {}", path.display()))?;
            let hash = ssh.best_supported_rsa_hash().await?.flatten();
            ssh.authenticate_publickey(&c.user, PrivateKeyWithHashAlg::new(Arc::new(key), hash))
                .await?
        } else if let Some(password) = &c.password {
            ssh.authenticate_password(&c.user, password).await?
        } else {
            bail!("не задан ни ключ, ни пароль SFTP");
        };
        if !auth.success() {
            bail!("SFTP-сервер отклонил аутентификацию пользователя {}", c.user);
        }

        let channel = ssh.channel_open_session().await?;
        channel.request_subsystem(true, "sftp").await?;
        let sftp = SftpSession::new(channel.into_stream()).await?;
        sftp.set_timeout(60);
        Ok(Conn { ssh, sftp })
    }
}

pub fn is_not_found(error: &Error) -> bool {
    matches!(error, Error::Status(status) if status.status_code == StatusCode::NoSuchFile)
}
