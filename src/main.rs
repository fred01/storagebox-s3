use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context as _, ensure};
use clap::Parser;
use storagebox_s3::access::Keys;
use storagebox_s3::sftp::{Pool, SftpConfig};
use storagebox_s3::store::Store;
use tokio::signal::unix::{SignalKind, signal};

/// S3-compatible API for Hetzner Storage Box over SFTP.
#[derive(Parser)]
#[command(version)]
struct Args {
    #[arg(long, env = "LISTEN", default_value = "127.0.0.1:8014")]
    listen: String,
    #[arg(long, env = "S3_ACCESS_KEY")]
    access_key: String,
    #[arg(long, env = "S3_SECRET_KEY", hide_env_values = true)]
    secret_key: Option<String>,
    /// File with the S3 secret key, instead of S3_SECRET_KEY.
    #[arg(long, env = "S3_SECRET_KEY_FILE")]
    secret_key_file: Option<PathBuf>,
    /// File with additional keys, each limited to its own buckets.
    #[arg(long, env = "S3_KEYS_FILE")]
    keys_file: Option<PathBuf>,
    #[arg(long, env = "SFTP_HOST")]
    sftp_host: String,
    #[arg(long, env = "SFTP_PORT", default_value_t = 23)]
    sftp_port: u16,
    #[arg(long, env = "SFTP_USER")]
    sftp_user: String,
    #[arg(long, env = "SFTP_PASSWORD", hide_env_values = true)]
    sftp_password: Option<String>,
    /// File with the SFTP password, instead of SFTP_PASSWORD.
    #[arg(long, env = "SFTP_PASSWORD_FILE")]
    sftp_password_file: Option<PathBuf>,
    #[arg(long, env = "SFTP_KEY_FILE")]
    sftp_key_file: Option<PathBuf>,
    /// Fingerprint of the server host key, `SHA256:...`.
    #[arg(long, env = "SFTP_HOST_FINGERPRINT")]
    sftp_host_fingerprint: String,
    /// Directory on the Storage Box that holds all data of the service.
    #[arg(long, env = "SFTP_ROOT", default_value = "s3")]
    sftp_root: String,
    #[arg(long, env = "SFTP_CONNECTIONS", default_value_t = 4)]
    sftp_connections: usize,
}

/// A secret given directly or in a file. An empty string means "not set"
/// (this is how docker compose passes unset variables).
fn secret(name: &str, value: Option<String>, file: Option<PathBuf>) -> anyhow::Result<Option<String>> {
    let value = value.filter(|v| !v.is_empty());
    let Some(file) = file.filter(|f| !f.as_os_str().is_empty()) else {
        return Ok(value);
    };
    ensure!(value.is_none(), "both {name} and {name}_FILE are set: keep only one");
    let text = std::fs::read_to_string(&file).with_context(|| format!("{name}_FILE: {}", file.display()))?;
    // Editors and echo append a newline; spaces are part of the secret.
    let text = text.trim_end_matches(['\r', '\n']);
    ensure!(!text.is_empty(), "{name}_FILE: file {} is empty", file.display());
    Ok(Some(text.to_owned()))
}

/// Adds the keys of S3_KEYS_FILE, if it is set.
fn add_keys_file(keys: &mut Keys, file: Option<PathBuf>) -> anyhow::Result<()> {
    let Some(file) = file.filter(|f| !f.as_os_str().is_empty()) else {
        return Ok(());
    };
    std::fs::read_to_string(&file)
        .map_err(anyhow::Error::from)
        .and_then(|text| keys.add_limited(&text))
        .with_context(|| format!("S3_KEYS_FILE: {}", file.display()))
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info,russh=warn".into()),
        )
        .init();
    let args = Args::parse();
    ensure!(!args.access_key.is_empty(), "S3_ACCESS_KEY must not be empty");
    let secret_key = secret("S3_SECRET_KEY", args.secret_key, args.secret_key_file)?
        .context("set S3_SECRET_KEY or S3_SECRET_KEY_FILE")?;
    let mut keys = Keys::new(&args.access_key, &secret_key);
    add_keys_file(&mut keys, args.keys_file)?;
    let sftp_password = secret("SFTP_PASSWORD", args.sftp_password, args.sftp_password_file)?;

    let pool = Pool::new(SftpConfig {
        host: args.sftp_host,
        port: args.sftp_port,
        user: args.sftp_user,
        password: sftp_password,
        key_file: args.sftp_key_file.filter(|v| !v.as_os_str().is_empty()),
        host_fingerprint: args.sftp_host_fingerprint,
        connections: args.sftp_connections,
    });
    let store = Arc::new(Store::new(pool, &args.sftp_root));
    store
        .init()
        .await
        .context("failed to prepare directories on the server")?;

    let sweeper = store.clone();
    tokio::spawn(async move {
        loop {
            if let Err(error) = sweeper.sweep().await {
                tracing::warn!(%error, "cleanup of temporary files");
            }
            tokio::time::sleep(Duration::from_secs(6 * 3600)).await;
        }
    });

    let listener = tokio::net::TcpListener::bind(&args.listen).await?;
    tracing::info!("listening on {}", listener.local_addr()?);
    let mut terminate = signal(SignalKind::terminate())?;
    storagebox_s3::server::serve(listener, store, keys, async move {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = terminate.recv() => {}
        }
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keys_file_is_optional_and_named_in_errors() {
        let mut keys = Keys::new("main", "secret");
        add_keys_file(&mut keys, None).unwrap();
        add_keys_file(&mut keys, Some(PathBuf::new())).unwrap();

        let file = std::env::temp_dir().join(format!("keys-{}", uuid::Uuid::new_v4()));
        let mut error = |file: &PathBuf| format!("{:#}", add_keys_file(&mut keys, Some(file.clone())).unwrap_err());
        assert!(error(&file).contains("S3_KEYS_FILE"), "no file");
        std::fs::write(&file, "app hidden\n").unwrap();
        let message = error(&file);
        assert!(message.contains("line 1") && !message.contains("hidden"), "{message}");
        std::fs::remove_file(&file).unwrap();
    }

    #[test]
    fn secret_comes_from_value_or_file() {
        let file = std::env::temp_dir().join(format!("secret-{}", uuid::Uuid::new_v4()));
        std::fs::write(&file, " pass word \n").unwrap();
        let from = |value: &str, file: Option<&PathBuf>| secret("X", Some(value.into()), file.cloned());

        assert_eq!(from("", Some(&file)).unwrap().as_deref(), Some(" pass word "));
        assert_eq!(from("direct", None).unwrap().as_deref(), Some("direct"));
        assert_eq!(from("", None).unwrap(), None);
        assert_eq!(
            from("direct", Some(&PathBuf::new())).unwrap().as_deref(),
            Some("direct")
        );
        assert!(from("direct", Some(&file)).is_err(), "two sources at once");

        std::fs::write(&file, "\n").unwrap();
        assert!(from("", Some(&file)).is_err(), "empty file");
        std::fs::remove_file(&file).unwrap();
        assert!(from("", Some(&file)).is_err(), "no file");
    }
}
