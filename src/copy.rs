//! Server-side copy with the `copy-data` extension (see `PROTOCOL` in OpenSSH).
//!
//! `russh-sftp` does not give access to the handles of its high-level session,
//! so copying runs on an SFTP channel of its own. The server handles every
//! channel separately, which also keeps a long copy from delaying other requests.

use std::sync::Arc;

use anyhow::{Context as _, bail, ensure};
use russh_sftp::client::RawSftpSession;
use russh_sftp::protocol::{FileAttributes, OpenFlags, Packet, SftpHandle, StatusCode};
use tokio::sync::OwnedSemaphorePermit;

use crate::sftp::Conn;

const EXTENSION: &str = "copy-data";
/// Data copied by one request. A request has to fit into the SFTP timeout,
/// so this stays small enough for a slow disk.
const CHUNK: u64 = 16 * 1024 * 1024;

/// An SFTP channel on a server that advertises `copy-data`. Dropping it closes
/// the channel, and the server closes whatever was left open on it.
pub struct Copier {
    sftp: RawSftpSession,
    _permit: OwnedSemaphorePermit,
    _conn: Arc<Conn>,
    /// Makes the server reject the copy.
    #[cfg(test)]
    pub(crate) broken: bool,
}

impl Copier {
    /// `None` if the server does not have the extension.
    pub(crate) async fn start<S>(
        stream: S,
        permit: OwnedSemaphorePermit,
        conn: Arc<Conn>,
    ) -> anyhow::Result<Option<Self>>
    where
        S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
    {
        let sftp = RawSftpSession::new(stream);
        sftp.set_timeout(crate::sftp::TIMEOUT_SECS);
        let version = sftp.init().await?;
        if version.extensions.get(EXTENSION).is_none_or(|v| v != "1") {
            return Ok(None);
        }
        Ok(Some(Self {
            sftp,
            _permit: permit,
            _conn: conn,
            #[cfg(test)]
            broken: false,
        }))
    }

    pub async fn open(&self, path: &str) -> anyhow::Result<SftpHandle> {
        let file = self.sftp.open(path, OpenFlags::READ, FileAttributes::empty()).await?;
        Ok(file.handle)
    }

    async fn size(&self, file: &SftpHandle) -> anyhow::Result<u64> {
        let stat = self.sftp.fstat(file.clone()).await?;
        stat.attrs.size.context("server did not report the file size")
    }

    /// Copies `length` bytes of `from` starting at `offset` to position `at` of `to`.
    async fn copy(&self, from: &SftpHandle, offset: u64, length: u64, to: &SftpHandle, at: u64) -> anyhow::Result<()> {
        #[cfg(test)]
        let from = &if self.broken {
            SftpHandle::from("no such handle".to_owned())
        } else {
            from.clone()
        };
        let mut done = 0;
        // The length is never zero here: for the server that means "up to the end".
        while done < length {
            let chunk = CHUNK.min(length - done);
            let mut data = Vec::new();
            put_handle(&mut data, from);
            data.extend((offset + done).to_be_bytes());
            data.extend(chunk.to_be_bytes());
            put_handle(&mut data, to);
            data.extend((at + done).to_be_bytes());
            match self.sftp.extended(EXTENSION, data).await? {
                Packet::Status(status) if status.status_code == StatusCode::Ok => {}
                Packet::Status(status) => bail!("copy-data: {}", status.error_message),
                _ => bail!("copy-data: unexpected response packet"),
            }
            done += chunk;
        }
        Ok(())
    }

    /// Creates `path` from a range of an open file.
    pub async fn copy_range(&self, from: &SftpHandle, offset: u64, length: u64, path: &str) -> anyhow::Result<()> {
        let target = self.create(path).await?;
        self.copy(from, offset, length, &target, 0).await?;
        self.finish(target, length).await
    }

    /// Creates `path` from whole files, given with the sizes they must have.
    pub async fn concatenate(&self, files: &[(String, u64)], path: &str) -> anyhow::Result<()> {
        let target = self.create(path).await?;
        let mut total = 0;
        for (file, size) in files {
            let source = self.open(file).await?;
            // The file may have been replaced since its size was recorded.
            let actual = self.size(&source).await?;
            ensure!(actual == *size, "{file} has {actual} bytes instead of {size}");
            self.copy(&source, 0, *size, &target, total).await?;
            self.sftp.close(source).await?;
            total += size;
        }
        self.finish(target, total).await
    }

    async fn create(&self, path: &str) -> anyhow::Result<SftpHandle> {
        let flags = OpenFlags::CREATE | OpenFlags::TRUNCATE | OpenFlags::WRITE;
        Ok(self.sftp.open(path, flags, FileAttributes::empty()).await?.handle)
    }

    async fn finish(&self, target: SftpHandle, expected: u64) -> anyhow::Result<()> {
        let size = self.size(&target).await?;
        ensure!(size == expected, "copied {size} bytes instead of {expected}");
        self.sftp.close(target).await?;
        Ok(())
    }
}

/// An SSH string: length and bytes.
fn put_handle(out: &mut Vec<u8>, handle: &SftpHandle) {
    let bytes = handle.as_bytes();
    // Handles are at most 256 bytes long by the protocol.
    out.extend((bytes.len() as u32).to_be_bytes());
    out.extend(bytes);
}
