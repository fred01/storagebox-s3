//! A small pool of SFTP connections with reconnection.
//!
//! Hetzner allows at most 10 simultaneous connections to a Storage Box.
//! Each pooled connection multiplexes any number of requests.

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use anyhow::{Context as _, bail};
use russh::client;
use russh::keys::{HashAlg, PrivateKeyWithHashAlg, PublicKeyOrCertificate, load_secret_key};
use russh_sftp::client::SftpSession;
use russh_sftp::client::error::Error;
use russh_sftp::protocol::StatusCode;
use tokio::sync::{Mutex, Semaphore};

use crate::copy::Copier;

const PROBE_INTERVAL: Duration = Duration::from_secs(30);
pub(crate) const TIMEOUT_SECS: u64 = 60;
/// Extra channels for server-side copies. OpenSSH allows 10 sessions per connection.
const COPY_CHANNELS: usize = 4;

#[derive(Clone)]
pub struct SftpConfig {
    pub host: String,
    pub port: u16,
    pub user: String,
    pub password: Option<String>,
    pub key_file: Option<PathBuf>,
    /// Expected fingerprint of the server host key, `SHA256:...`.
    pub host_fingerprint: String,
    pub connections: usize,
}

struct Verifier {
    expected: String,
}

impl client::Handler for Verifier {
    type Error = anyhow::Error;

    async fn check_server_key(&mut self, key: &PublicKeyOrCertificate) -> Result<bool, Self::Error> {
        // Certificates are rejected: there is nothing to check the CA signature and validity with.
        let PublicKeyOrCertificate::PublicKey { key, .. } = key else {
            bail!("server presented a certificate instead of a key");
        };
        let actual = key.fingerprint(HashAlg::Sha256).to_string();
        if actual != self.expected {
            bail!("server key {actual} does not match the expected {}", self.expected);
        }
        Ok(true)
    }
}

pub struct Conn {
    ssh: client::Handle<Verifier>,
    pub sftp: SftpSession,
    copy_channels: Arc<Semaphore>,
    /// The server turned out not to have `copy-data`.
    no_copy_data: AtomicBool,
}

impl Conn {
    /// A channel for a server-side copy, waits while too many are busy.
    /// `None` if the server does not support copying.
    pub async fn copier(self: &Arc<Self>) -> anyhow::Result<Option<Copier>> {
        if self.no_copy_data.load(Ordering::Relaxed) {
            return Ok(None);
        }
        let permit = self.copy_channels.clone().acquire_owned().await?;
        let channel = self.ssh.channel_open_session().await?;
        channel.request_subsystem(true, "sftp").await?;
        let copier = Copier::start(channel.into_stream(), permit, self.clone()).await?;
        if copier.is_none() {
            self.no_copy_data.store(true, Ordering::Relaxed);
        }
        Ok(copier)
    }
}

/// A connection and the time it was last checked.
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
            // The SFTP session may die while SSH is alive, so check now and then.
            if checked.elapsed() < PROBE_INTERVAL {
                return Ok(conn.clone());
            }
            if conn.sftp.metadata(".").await.is_ok() {
                *checked = Instant::now();
                return Ok(conn.clone());
            }
        }
        let conn = Arc::new(self.connect().await.context("failed to connect over SFTP")?);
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
            let key = load_secret_key(path, None).with_context(|| format!("key {}", path.display()))?;
            let hash = ssh.best_supported_rsa_hash().await?.flatten();
            ssh.authenticate_publickey(&c.user, PrivateKeyWithHashAlg::new(Arc::new(key), hash))
                .await?
        } else if let Some(password) = &c.password {
            ssh.authenticate_password(&c.user, password).await?
        } else {
            bail!("neither an SFTP key nor a password is set");
        };
        if !auth.success() {
            bail!("SFTP server rejected authentication of user {}", c.user);
        }

        let channel = ssh.channel_open_session().await?;
        channel.request_subsystem(true, "sftp").await?;
        let sftp = SftpSession::new(channel.into_stream()).await?;
        sftp.set_timeout(TIMEOUT_SECS);
        Ok(Conn {
            ssh,
            sftp,
            copy_channels: Arc::new(Semaphore::new(COPY_CHANNELS)),
            no_copy_data: AtomicBool::new(false),
        })
    }
}

pub fn is_not_found(error: &Error) -> bool {
    matches!(error, Error::Status(status) if status.status_code == StatusCode::NoSuchFile)
}
