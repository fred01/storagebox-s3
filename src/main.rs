use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context as _, ensure};
use clap::Parser;
use storagebox_s3::sftp::{Pool, SftpConfig};
use storagebox_s3::store::Store;
use tokio::signal::unix::{SignalKind, signal};

/// S3-совместимый сервис поверх Hetzner Storage Box.
#[derive(Parser)]
#[command(version)]
struct Args {
    #[arg(long, env = "LISTEN", default_value = "127.0.0.1:8014")]
    listen: String,
    #[arg(long, env = "S3_ACCESS_KEY")]
    access_key: String,
    #[arg(long, env = "S3_SECRET_KEY", hide_env_values = true)]
    secret_key: String,
    #[arg(long, env = "SFTP_HOST")]
    sftp_host: String,
    #[arg(long, env = "SFTP_PORT", default_value_t = 23)]
    sftp_port: u16,
    #[arg(long, env = "SFTP_USER")]
    sftp_user: String,
    #[arg(long, env = "SFTP_PASSWORD", hide_env_values = true)]
    sftp_password: Option<String>,
    #[arg(long, env = "SFTP_KEY_FILE")]
    sftp_key_file: Option<PathBuf>,
    /// Отпечаток ключа сервера, `SHA256:...`.
    #[arg(long, env = "SFTP_HOST_FINGERPRINT")]
    sftp_host_fingerprint: String,
    /// Каталог на Storage Box, в котором лежат все данные сервиса.
    #[arg(long, env = "SFTP_ROOT", default_value = "s3")]
    sftp_root: String,
    #[arg(long, env = "SFTP_CONNECTIONS", default_value_t = 4)]
    sftp_connections: usize,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info,russh=warn".into()),
        )
        .init();
    let args = Args::parse();
    ensure!(
        !args.access_key.is_empty() && !args.secret_key.is_empty(),
        "ключи S3 не должны быть пустыми"
    );

    let pool = Pool::new(SftpConfig {
        host: args.sftp_host,
        port: args.sftp_port,
        user: args.sftp_user,
        // docker compose передаёт незаданные переменные пустыми строками.
        password: args.sftp_password.filter(|v| !v.is_empty()),
        key_file: args.sftp_key_file.filter(|v| !v.as_os_str().is_empty()),
        host_fingerprint: args.sftp_host_fingerprint,
        connections: args.sftp_connections,
    });
    let store = Arc::new(Store::new(pool, &args.sftp_root));
    store
        .init()
        .await
        .context("не удалось подготовить каталоги на сервере")?;

    let sweeper = store.clone();
    tokio::spawn(async move {
        loop {
            if let Err(error) = sweeper.sweep().await {
                tracing::warn!(%error, "очистка временных файлов");
            }
            tokio::time::sleep(Duration::from_secs(6 * 3600)).await;
        }
    });

    let listener = tokio::net::TcpListener::bind(&args.listen).await?;
    tracing::info!("слушаю {}", listener.local_addr()?);
    let mut terminate = signal(SignalKind::terminate())?;
    storagebox_s3::server::serve(listener, store, &args.access_key, &args.secret_key, async move {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = terminate.recv() => {}
        }
    })
    .await
}
