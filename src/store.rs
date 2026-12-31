//! Object storage over SFTP.
//!
//! ```text
//! <root>/buckets/<bucket>/...  object data (for paths see `keys`)
//! <root>/meta/<bucket>/...     JSON with ETag and headers, the same tree
//! <root>/uploads/<id>/...      unfinished multipart uploads
//! <root>/tmp/                  files before the atomic rename
//! ```

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use russh_sftp::client::error::Error;
use russh_sftp::client::fs::File;
use russh_sftp::protocol::SftpHandle;
use s3s::{S3Result, s3_error};
use serde::{Deserialize, Serialize};
use tokio::io::AsyncWriteExt;
use tokio::sync::{RwLock, RwLockReadGuard};
use uuid::Uuid;

use crate::copy::Copier;
use crate::keys;
use crate::sftp::{Conn, Pool, is_not_found};

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Meta {
    pub size: u64,
    pub etag: String,
    pub content_type: Option<String>,
    pub content_encoding: Option<String>,
    pub content_disposition: Option<String>,
    pub content_language: Option<String>,
    pub cache_control: Option<String>,
    pub metadata: Option<HashMap<String, String>>,
    /// `x-amz-checksum-*` header name to value.
    #[serde(default)]
    pub checksums: HashMap<String, String>,
}

/// An open object. `conn` keeps the connection alive while the file is read.
pub struct Object {
    pub conn: Arc<Conn>,
    pub file: File,
    pub meta: Meta,
    pub modified: SystemTime,
}

pub struct Entry {
    /// Part of the key; ends with `/` for directories.
    pub name: String,
    pub is_dir: bool,
    pub size: u64,
    pub modified: SystemTime,
}

/// Condition on the existing object, checked atomically with the write.
#[derive(Default)]
pub struct Precondition {
    /// `If-None-Match: *`
    pub must_not_exist: bool,
    /// `If-Match`: `Some(None)` means the object must exist, with any ETag.
    pub must_match: Option<Option<String>>,
}

pub struct Store {
    pool: Pool,
    root: String,
    /// Reads open the file and metadata under read, changes of the tree go under
    /// write. Therefore the service must run as a single instance.
    namespace: RwLock<()>,
    /// Bytes copied by the server, without passing through the service.
    server_copied: AtomicU64,
    /// Makes the server reject `copy-data`.
    #[cfg(test)]
    pub(crate) break_copy: std::sync::atomic::AtomicBool,
    /// Imitates a lost connection between replacing the data and the metadata.
    #[cfg(test)]
    interrupt_swap: std::sync::atomic::AtomicBool,
}

/// An SFTP error that the S3 client sees as 500.
pub fn internal(error: impl std::fmt::Display) -> s3s::S3Error {
    tracing::error!(%error, "storage error");
    s3_error!(InternalError, "storage backend error")
}

fn modified_time(mtime: Option<u32>) -> SystemTime {
    UNIX_EPOCH + Duration::from_secs(u64::from(mtime.unwrap_or(0)))
}

pub fn key_path(key: &str) -> S3Result<String> {
    keys::encode_key(key).map_err(|_| s3_error!(KeyTooLongError))
}

fn check_bucket(bucket: &str) -> S3Result<()> {
    if s3s::path::check_bucket_name(bucket) {
        Ok(())
    } else {
        Err(s3_error!(InvalidBucketName))
    }
}

impl Store {
    pub fn new(pool: Pool, root: &str) -> Self {
        Self {
            pool,
            root: root.trim_end_matches('/').to_owned(),
            namespace: RwLock::new(()),
            server_copied: AtomicU64::new(0),
            #[cfg(test)]
            break_copy: Default::default(),
            #[cfg(test)]
            interrupt_swap: Default::default(),
        }
    }

    pub async fn conn(&self) -> S3Result<Arc<Conn>> {
        self.pool.get().await.map_err(|e| internal(format!("{e:#}")))
    }

    pub fn path(&self, relative: &str) -> String {
        format!("{}/{relative}", self.root)
    }

    pub fn tmp_path(&self) -> String {
        self.path(&format!("tmp/{}", Uuid::new_v4()))
    }

    fn object_path(&self, tree: &str, bucket: &str, key: &str) -> S3Result<String> {
        check_bucket(bucket)?;
        Ok(self.path(&format!("{tree}/{bucket}/{}", key_path(key)?)))
    }

    /// Creates the service directories. Called at startup.
    pub async fn init(&self) -> S3Result<()> {
        let conn = self.conn().await?;
        let _ = conn.sftp.create_dir(self.root.clone()).await;
        for dir in ["buckets", "meta", "tmp", "uploads"] {
            self.mkdir_all(&conn, &self.path(dir)).await?;
        }
        Ok(())
    }

    pub async fn is_dir(&self, conn: &Conn, path: &str) -> S3Result<bool> {
        match conn.sftp.metadata(path).await {
            Ok(m) => Ok(m.is_dir()),
            Err(e) if is_not_found(&e) => Ok(false),
            Err(e) => Err(internal(e)),
        }
    }

    pub async fn require_bucket(&self, conn: &Conn, bucket: &str) -> S3Result<()> {
        check_bucket(bucket)?;
        if self.is_dir(conn, &self.path(&format!("buckets/{bucket}"))).await? {
            Ok(())
        } else {
            Err(s3_error!(NoSuchBucket))
        }
    }

    async fn mkdir_all(&self, conn: &Conn, dir: &str) -> S3Result<()> {
        let mut missing = vec![dir];
        // Go up until a directory can be created, then come back down.
        while let Some(&current) = missing.last() {
            match conn.sftp.create_dir(current).await {
                Ok(()) => {
                    missing.pop();
                }
                Err(e) if is_not_found(&e) => match current.rsplit_once('/') {
                    Some((parent, _)) if !parent.is_empty() => missing.push(parent),
                    _ => return Err(internal(e)),
                },
                Err(e) => {
                    if !self.is_dir(conn, current).await? {
                        return Err(internal(e));
                    }
                    missing.pop();
                }
            }
        }
        Ok(())
    }

    /// Rename that replaces the destination.
    pub async fn replace(&self, conn: &Conn, from: &str, to: &str) -> S3Result<()> {
        if conn.sftp.posix_rename(from, to).await.map_err(internal)? {
            return Ok(());
        }
        // A server without posix-rename@openssh.com: the replacement is not atomic.
        self.remove_if_exists(conn, to).await?;
        conn.sftp.rename(from, to).await.map_err(internal)
    }

    pub async fn remove_if_exists(&self, conn: &Conn, path: &str) -> S3Result<()> {
        match conn.sftp.remove_file(path).await {
            Ok(()) => Ok(()),
            Err(e) if is_not_found(&e) => Ok(()),
            Err(e) => Err(internal(e)),
        }
    }

    pub async fn write_json<T: Serialize>(&self, conn: &Conn, path: &str, value: &T) -> S3Result<()> {
        let data = serde_json::to_vec(value).map_err(internal)?;
        let mut file = conn.sftp.create(path).await.map_err(internal)?;
        file.write_all(&data).await.map_err(internal)?;
        file.shutdown().await.map_err(internal)
    }

    /// `None` if the file is missing or cannot be parsed.
    pub async fn read_json<T: serde::de::DeserializeOwned>(&self, conn: &Conn, path: &str) -> S3Result<Option<T>> {
        match conn.sftp.read(path).await {
            Ok(data) => Ok(serde_json::from_slice(&data).ok()),
            Err(e) if is_not_found(&e) => Ok(None),
            Err(e) => Err(internal(e)),
        }
    }

    /// Object metadata. If the file was changed bypassing the service, the stored
    /// ETag is wrong, and one that clearly does not look like MD5 is returned.
    pub async fn meta(&self, conn: &Conn, bucket: &str, key: &str, size: u64, modified: SystemTime) -> S3Result<Meta> {
        let path = self.object_path("meta", bucket, key)?;
        let stored: Option<Meta> = self.read_json(conn, &path).await?;
        Ok(stored.filter(|m| m.size == size).unwrap_or_else(|| {
            let seconds = modified.duration_since(UNIX_EPOCH).unwrap_or_default().as_secs();
            Meta {
                size,
                etag: format!("{size:x}-{seconds:x}-ext"),
                ..Meta::default()
            }
        }))
    }

    pub async fn open(&self, bucket: &str, key: &str) -> S3Result<Object> {
        let path = self.object_path("buckets", bucket, key)?;
        let conn = self.conn().await?;
        let _guard = self.namespace.read().await;
        self.open_locked(conn, path, bucket, key).await
    }

    /// Like [`Store::open`], and opens the same file for a server-side copy,
    /// if the server can do it. Both handles keep the current contents even if
    /// the object is overwritten later.
    pub async fn open_for_copy(&self, bucket: &str, key: &str) -> S3Result<(Object, Option<(Copier, SftpHandle)>)> {
        let path = self.object_path("buckets", bucket, key)?;
        let conn = self.conn().await?;
        // Before the lock: it may have to wait for a free channel.
        let copier = self.copier(&conn).await;
        let _guard = self.namespace.read().await;
        let object = self.open_locked(conn, path.clone(), bucket, key).await?;
        let source = match copier {
            Some(copier) => match copier.open(&path).await {
                Ok(handle) => Some((copier, handle)),
                Err(error) => {
                    tracing::warn!(error = %format!("{error:#}"), "server-side copy failed, copying through the service");
                    None
                }
            },
            None => None,
        };
        Ok((object, source))
    }

    async fn open_locked(&self, conn: Arc<Conn>, path: String, bucket: &str, key: &str) -> S3Result<Object> {
        let file = match conn.sftp.open(path).await {
            Ok(file) => file,
            Err(e) if is_not_found(&e) => {
                self.require_bucket(&conn, bucket).await?;
                return Err(s3_error!(NoSuchKey));
            }
            Err(e) => return Err(internal(e)),
        };
        let stat = file.metadata().await.map_err(internal)?;
        if stat.is_dir() {
            return Err(s3_error!(NoSuchKey));
        }
        let size = stat
            .size
            .ok_or_else(|| internal("server did not report the file size"))?;
        let modified = modified_time(stat.mtime);
        let meta = self.meta(&conn, bucket, key, size, modified).await?;
        Ok(Object {
            conn,
            file,
            meta,
            modified,
        })
    }

    /// Holds off changes of the tree, so that a file can be opened together
    /// with its metadata.
    pub async fn read_lock(&self) -> RwLockReadGuard<'_, ()> {
        self.namespace.read().await
    }

    /// `None` if data has to be copied through the service.
    pub async fn copier(&self, conn: &Arc<Conn>) -> Option<Copier> {
        match conn.copier().await {
            Ok(copier) => {
                #[cfg(test)]
                let copier = copier.map(|mut c| {
                    c.broken = self.break_copy.load(Ordering::Relaxed);
                    c
                });
                copier
            }
            Err(error) => {
                tracing::warn!(error = %format!("{error:#}"), "no channel for a server-side copy");
                None
            }
        }
    }

    /// Takes the outcome of a server-side copy of `size` bytes into the file `tmp`.
    /// `false` means that it failed, `tmp` is removed and the copy has to be
    /// made through the service.
    pub async fn server_copy_done(
        &self,
        tmp: &str,
        size: u64,
        started: Instant,
        result: anyhow::Result<()>,
    ) -> S3Result<bool> {
        match result {
            Ok(()) => {
                self.server_copied.fetch_add(size, Ordering::Relaxed);
                tracing::info!(size, elapsed = ?started.elapsed(), "copied on the server");
                Ok(true)
            }
            Err(error) => {
                tracing::warn!(error = %format!("{error:#}"), "server-side copy failed, copying through the service");
                let conn = self.conn().await?;
                self.remove_if_exists(&conn, tmp).await?;
                Ok(false)
            }
        }
    }

    /// Bytes copied by the server since the start.
    pub fn server_copied(&self) -> u64 {
        self.server_copied.load(Ordering::Relaxed)
    }

    /// Turns the uploaded file `tmp` into an object. The temporary file is removed on error too.
    pub async fn commit(
        &self,
        tmp: &str,
        bucket: &str,
        key: &str,
        meta: &Meta,
        condition: Precondition,
    ) -> S3Result<()> {
        let conn = self.conn().await?;
        let result = self.try_commit(&conn, tmp, bucket, key, meta, condition).await;
        if result.is_err() {
            let _ = self.remove_if_exists(&conn, tmp).await;
        }
        result
    }

    async fn try_commit(
        &self,
        conn: &Conn,
        tmp: &str,
        bucket: &str,
        key: &str,
        meta: &Meta,
        condition: Precondition,
    ) -> S3Result<()> {
        let data = self.object_path("buckets", bucket, key)?;
        let meta_path = self.object_path("meta", bucket, key)?;
        let meta_tmp = self.tmp_path();
        self.write_json(conn, &meta_tmp, meta).await?;

        let _guard = self.namespace.write().await;
        self.require_bucket(conn, bucket).await?;
        if condition.must_not_exist || condition.must_match.is_some() {
            let current = match conn.sftp.metadata(data.as_str()).await {
                Ok(stat) => {
                    let size = stat.size.unwrap_or(0);
                    Some(
                        self.meta(conn, bucket, key, size, modified_time(stat.mtime))
                            .await?
                            .etag,
                    )
                }
                Err(e) if is_not_found(&e) => None,
                Err(e) => return Err(internal(e)),
            };
            let failed = match &condition.must_match {
                Some(Some(expected)) => current.as_ref() != Some(expected),
                Some(None) => current.is_none(),
                None => current.is_some(),
            };
            if failed {
                let _ = self.remove_if_exists(conn, &meta_tmp).await;
                return Err(s3_error!(PreconditionFailed));
            }
        }
        for path in [&data, &meta_path] {
            if let Some((parent, _)) = path.rsplit_once('/') {
                self.mkdir_all(conn, parent).await?;
            }
        }
        self.swap(conn, tmp, &data, &meta_tmp, &meta_path).await
    }

    /// Replaces a data file and its metadata. Called under write.
    ///
    /// The old metadata is removed first: if interrupted at any step, new data
    /// cannot end up with the previous ETag, even when the size is the same.
    async fn swap(&self, conn: &Conn, tmp: &str, data: &str, meta_tmp: &str, meta: &str) -> S3Result<()> {
        self.remove_if_exists(conn, meta).await?;
        self.replace(conn, tmp, data).await?;
        #[cfg(test)]
        if self.interrupt_swap.load(std::sync::atomic::Ordering::Relaxed) {
            return Err(internal("interrupted"));
        }
        self.replace(conn, meta_tmp, meta).await
    }

    /// Turns the file `tmp` into a part of the multipart upload in `dir`.
    pub async fn commit_part<T: Serialize>(&self, tmp: &str, dir: &str, number: i32, meta: &T) -> S3Result<()> {
        let conn = self.conn().await?;
        let meta_tmp = self.tmp_path();
        self.write_json(&conn, &meta_tmp, meta).await?;
        // Under write so that two uploads of one part do not mix data and ETag.
        let _guard = self.namespace.write().await;
        self.swap(
            &conn,
            tmp,
            &format!("{dir}/{number}"),
            &meta_tmp,
            &format!("{dir}/{number}.json"),
        )
        .await
    }

    /// Deleting a missing object succeeds, as in S3.
    pub async fn delete(&self, bucket: &str, key: &str) -> S3Result<()> {
        let data = self.object_path("buckets", bucket, key)?;
        let meta = self.object_path("meta", bucket, key)?;
        let conn = self.conn().await?;
        let _guard = self.namespace.write().await;
        self.require_bucket(&conn, bucket).await?;
        for (tree, path) in [("buckets", data), ("meta", meta)] {
            self.remove_if_exists(&conn, &path).await?;
            // Remove emptied directories, otherwise they would show up as prefixes.
            let stop = self.path(&format!("{tree}/{bucket}"));
            let mut current = path.as_str();
            while let Some((parent, _)) = current.rsplit_once('/') {
                if parent.len() <= stop.len() || conn.sftp.remove_dir(parent).await.is_err() {
                    break;
                }
                current = parent;
            }
        }
        Ok(())
    }

    pub async fn create_bucket(&self, bucket: &str) -> S3Result<()> {
        check_bucket(bucket)?;
        let conn = self.conn().await?;
        let _guard = self.namespace.write().await;
        let path = self.path(&format!("buckets/{bucket}"));
        if self.is_dir(&conn, &path).await? {
            return Err(s3_error!(BucketAlreadyOwnedByYou));
        }
        conn.sftp.create_dir(path).await.map_err(internal)
    }

    pub async fn delete_bucket(&self, bucket: &str) -> S3Result<()> {
        let conn = self.conn().await?;
        let _guard = self.namespace.write().await;
        self.require_bucket(&conn, bucket).await?;
        if !self
            .remove_empty_tree(&conn, self.path(&format!("buckets/{bucket}")))
            .await?
        {
            return Err(s3_error!(BucketNotEmpty));
        }
        // Metadata without objects (say, after files were deleted by hand) is not needed.
        self.remove_tree(&conn, self.path(&format!("meta/{bucket}"))).await
    }

    /// Removes a tree if it holds only empty directories.
    async fn remove_empty_tree(&self, conn: &Conn, root: String) -> S3Result<bool> {
        let mut pending = vec![root];
        let mut dirs = Vec::new();
        while let Some(dir) = pending.pop() {
            for entry in conn.sftp.read_dir(dir.as_str()).await.map_err(internal)? {
                if !entry.file_type().is_dir() {
                    return Ok(false);
                }
                pending.push(format!("{dir}/{}", entry.file_name()));
            }
            dirs.push(dir);
        }
        for dir in dirs.into_iter().rev() {
            conn.sftp.remove_dir(dir).await.map_err(internal)?;
        }
        Ok(true)
    }

    pub async fn remove_tree(&self, conn: &Conn, root: String) -> S3Result<()> {
        let mut pending = vec![root];
        let mut dirs = Vec::new();
        while let Some(dir) = pending.pop() {
            let entries = match conn.sftp.read_dir(dir.as_str()).await {
                Ok(entries) => entries,
                Err(e) if is_not_found(&e) => continue,
                Err(e) => return Err(internal(e)),
            };
            for entry in entries {
                let path = format!("{dir}/{}", entry.file_name());
                if entry.file_type().is_dir() {
                    pending.push(path);
                } else {
                    self.remove_if_exists(conn, &path).await?;
                }
            }
            dirs.push(dir);
        }
        for dir in dirs.into_iter().rev() {
            conn.sftp.remove_dir(dir).await.map_err(internal)?;
        }
        Ok(())
    }

    /// Names, sizes and modification times in a directory. A missing directory is empty.
    pub async fn read_dir(&self, conn: &Conn, path: &str) -> S3Result<Vec<(String, bool, u64, SystemTime)>> {
        match conn.sftp.read_dir(path).await {
            Ok(entries) => Ok(entries
                .map(|e| {
                    let stat = e.metadata();
                    (
                        e.file_name(),
                        e.file_type().is_dir(),
                        stat.size.unwrap_or(0),
                        modified_time(stat.mtime),
                    )
                })
                .collect()),
            Err(Error::Status(s)) if s.status_code == russh_sftp::protocol::StatusCode::NoSuchFile => Ok(Vec::new()),
            Err(e) => Err(internal(e)),
        }
    }

    /// Contents of an object directory in S3 key order.
    pub async fn entries(&self, conn: &Conn, bucket: &str, dir_key: &str) -> S3Result<Vec<Entry>> {
        let mut path = self.path(&format!("buckets/{bucket}"));
        if let Some(dirs) = dir_key.strip_suffix('/') {
            for segment in dirs.split('/') {
                let Ok(name) = keys::encode_dir(segment) else {
                    return Ok(Vec::new());
                };
                path.push('/');
                path.push_str(&name);
            }
        }
        let mut entries: Vec<Entry> = self
            .read_dir(conn, &path)
            .await?
            .into_iter()
            .filter_map(|(name, is_dir, size, modified)| {
                let (name, is_dir) = keys::decode_name(&name, is_dir)?;
                Some(Entry {
                    name,
                    is_dir,
                    size,
                    modified,
                })
            })
            .collect();
        entries.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(entries)
    }

    /// Removes abandoned temporary files and multipart uploads.
    pub async fn sweep(&self) -> S3Result<()> {
        let conn = self.conn().await?;
        let older_than = |time: SystemTime, days: u64| {
            SystemTime::now()
                .duration_since(time)
                .is_ok_and(|age| age > Duration::from_secs(days * 86400))
        };
        for (name, _, _, modified) in self.read_dir(&conn, &self.path("tmp")).await? {
            if older_than(modified, 1) {
                self.remove_if_exists(&conn, &self.path(&format!("tmp/{name}"))).await?;
            }
        }
        for (name, _, _, modified) in self.read_dir(&conn, &self.path("uploads")).await? {
            if older_than(modified, 7) {
                self.remove_tree(&conn, self.path(&format!("uploads/{name}"))).await?;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use tokio::io::AsyncReadExt;

    use super::*;
    use crate::sftp::SftpConfig;

    /// A real SFTP server, as in `tests/e2e.rs`; `None` outside `scripts/integration-test.sh`.
    pub(crate) async fn store() -> Option<Store> {
        let Ok(host) = std::env::var("TEST_SFTP_HOST") else {
            assert!(std::env::var_os("CI").is_none(), "tests must not be skipped in CI");
            return None;
        };
        let var = |name: &str| std::env::var(name).unwrap();
        let pool = Pool::new(SftpConfig {
            host,
            port: var("TEST_SFTP_PORT").parse().unwrap(),
            user: "test".into(),
            password: Some(var("TEST_SFTP_PASSWORD")),
            key_file: None,
            host_fingerprint: var("TEST_SFTP_FINGERPRINT"),
            connections: 1,
        });
        let store = Store::new(pool, &format!("unit-{}", Uuid::new_v4()));
        store.init().await.unwrap();
        store.create_bucket("bkt").await.unwrap();
        Some(store)
    }

    async fn put(store: &Store, data: &[u8], etag: &str) -> S3Result<()> {
        let conn = store.conn().await?;
        let tmp = store.tmp_path();
        let mut file = conn.sftp.create(tmp.as_str()).await.map_err(internal)?;
        file.write_all(data).await.map_err(internal)?;
        file.shutdown().await.map_err(internal)?;
        let meta = Meta {
            size: data.len() as u64,
            etag: etag.into(),
            ..Meta::default()
        };
        store.commit(&tmp, "bkt", "key", &meta, Precondition::default()).await
    }

    #[tokio::test]
    async fn interrupted_overwrite_does_not_keep_stale_metadata() {
        let Some(store) = store().await else { return };
        put(&store, b"old!", "old-etag").await.unwrap();

        store.interrupt_swap.store(true, Ordering::Relaxed);
        put(&store, b"new!", "new-etag").await.unwrap_err();

        let object = store.open("bkt", "key").await.unwrap();
        assert_eq!(object.meta.size, 4);
        assert!(
            object.meta.etag.ends_with("-ext"),
            "old ETag on new data: {}",
            object.meta.etag
        );
    }

    async fn contents(store: &Store, path: &str) -> Vec<u8> {
        store.conn().await.unwrap().sftp.read(path).await.unwrap()
    }

    /// Both ways of reading the source see the object as it was opened.
    #[tokio::test]
    async fn source_overwritten_during_a_copy_keeps_its_old_contents() {
        let Some(store) = store().await else { return };
        put(&store, b"old!", "old-etag").await.unwrap();

        let (mut object, source) = store.open_for_copy("bkt", "key").await.unwrap();
        put(&store, b"newer", "new-etag").await.unwrap();

        let (copier, handle) = source.expect("the test server has copy-data");
        let tmp = store.tmp_path();
        copier.copy_range(&handle, 0, 4, &tmp).await.unwrap();
        assert_eq!(contents(&store, &tmp).await, b"old!");

        let mut read = Vec::new();
        object.file.read_to_end(&mut read).await.unwrap();
        assert_eq!(read, b"old!");
        assert_eq!(object.meta.etag, "old-etag");
    }

    #[tokio::test]
    async fn failed_server_copy_leaves_nothing_behind() {
        let Some(store) = store().await else { return };
        put(&store, b"data", "etag").await.unwrap();
        store.break_copy.store(true, Ordering::Relaxed);

        let (_, source) = store.open_for_copy("bkt", "key").await.unwrap();
        let (copier, handle) = source.expect("the test server has copy-data");
        let tmp = store.tmp_path();
        let result = copier.copy_range(&handle, 0, 4, &tmp).await;
        assert!(result.is_err(), "the server accepted a handle that does not exist");
        assert!(!store.server_copy_done(&tmp, 4, Instant::now(), result).await.unwrap());

        let conn = store.conn().await.unwrap();
        assert!(store.read_dir(&conn, &store.path("tmp")).await.unwrap().is_empty());
        assert_eq!(store.server_copied(), 0);
    }
}
