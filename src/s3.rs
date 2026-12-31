//! S3 operations on top of [`Store`].

use std::collections::HashMap;
use std::io::SeekFrom;
use std::sync::Arc;
use std::time::{Instant, SystemTime};

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use bytes::Bytes;
use futures::stream::BoxStream;
use futures::{FutureExt, Stream, StreamExt, TryStreamExt};
use russh_sftp::protocol::SftpHandle;
use s3s::checksum::ChecksumHasher;
use s3s::crypto::{Checksum as _, Md5};
use s3s::dto::*;
use s3s::{S3, S3Error, S3Request, S3Response, S3Result, TrailingHeaders, s3_error};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};
use tokio_util::io::ReaderStream;
use uuid::Uuid;

use crate::access::Scope;
use crate::copy::Copier;
use crate::sftp::{Conn, is_not_found};
use crate::store::{Meta, Object as Opened, Precondition, Store, internal, key_path};

const MIN_PART_SIZE: u64 = 5 * 1024 * 1024;
const MAX_PARTS: i32 = 10_000;
const READ_CHUNK: usize = 256 * 1024;

pub struct StorageBox {
    store: Arc<Store>,
}

/// Contents of `upload.json`.
#[derive(Serialize, Deserialize)]
struct Upload {
    bucket: String,
    key: String,
    initiated: u64,
    meta: Meta,
}

#[derive(Serialize, Deserialize)]
struct PartMeta {
    size: u64,
    etag: String,
}

/// A part that the request to complete an upload was checked against.
#[derive(Clone)]
struct PartFile {
    path: String,
    size: u64,
    etag: String,
}

/// Result of writing a stream to a temporary file.
struct Written {
    path: String,
    size: u64,
    md5: [u8; 16],
    checksums: HashMap<String, String>,
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn checksum_map(c: &s3s::dto::Checksum) -> HashMap<String, String> {
    [
        ("crc32", &c.checksum_crc32),
        ("crc32c", &c.checksum_crc32c),
        ("crc64nvme", &c.checksum_crc64nvme),
        ("sha1", &c.checksum_sha1),
        ("sha256", &c.checksum_sha256),
    ]
    .into_iter()
    .filter_map(|(name, value)| Some((format!("x-amz-checksum-{name}"), value.clone()?)))
    .collect()
}

/// Turns on hashing by algorithm or header name.
fn enable(hasher: &mut ChecksumHasher, name: &str) -> S3Result<()> {
    let name = name.trim().to_ascii_lowercase();
    match name.strip_prefix("x-amz-checksum-").unwrap_or(&name) {
        "crc32" => hasher.crc32 = Some(Default::default()),
        "crc32c" => hasher.crc32c = Some(Default::default()),
        "crc64nvme" => hasher.crc64nvme = Some(Default::default()),
        "sha1" => hasher.sha1 = Some(Default::default()),
        "sha256" => hasher.sha256 = Some(Default::default()),
        _ => return Err(s3_error!(NotImplemented, "unsupported checksum algorithm")),
    }
    Ok(())
}

/// What the client sent to verify the request body.
struct Expected {
    md5: Option<String>,
    checksums: HashMap<String, String>,
    hasher: ChecksumHasher,
    trailers: Option<TrailingHeaders>,
}

impl Expected {
    fn new<T>(
        req: &S3Request<T>,
        md5: Option<String>,
        algorithm: Option<&ChecksumAlgorithm>,
        checksums: HashMap<String, String>,
    ) -> S3Result<Self> {
        let mut hasher = ChecksumHasher::default();
        for name in checksums.keys() {
            enable(&mut hasher, name)?;
        }
        if let Some(algorithm) = algorithm {
            enable(&mut hasher, algorithm.as_str())?;
        }
        // A checksum may follow the body: x-amz-trailer says which one to compute.
        if let Some(names) = req.headers.get("x-amz-trailer").and_then(|v| v.to_str().ok()) {
            for name in names.split(',').filter(|n| n.trim().starts_with("x-amz-checksum-")) {
                enable(&mut hasher, name)?;
            }
        }
        Ok(Self {
            md5,
            checksums,
            hasher,
            trailers: req.trailing_headers.clone(),
        })
    }

    fn none() -> Self {
        Self {
            md5: None,
            checksums: HashMap::new(),
            hasher: ChecksumHasher::default(),
            trailers: None,
        }
    }
}

impl StorageBox {
    pub fn new(store: Arc<Store>) -> Self {
        Self { store }
    }

    /// Writes a stream to a temporary file and verifies checksums.
    async fn receive<S, E>(&self, mut body: S, mut expected: Expected) -> S3Result<Written>
    where
        S: Stream<Item = Result<Bytes, E>> + Unpin + Send,
        E: std::fmt::Display + Send,
    {
        let conn = self.store.conn().await?;
        let path = self.store.tmp_path();
        let mut file = conn.sftp.create(path.as_str()).await.map_err(internal)?;
        let mut md5 = Md5::new();
        let mut size = 0;

        let result: S3Result<()> = async {
            while let Some(chunk) = body.next().await {
                // Signature and body SHA-256 mismatches end up here too.
                let chunk = chunk.map_err(|e| s3_error!(BadDigest, "failed to read request body: {e}"))?;
                md5.update(&chunk);
                expected.hasher.update(&chunk);
                size += chunk.len() as u64;
                file.write_all(&chunk).await.map_err(internal)?;
            }
            file.shutdown().await.map_err(internal)
        }
        .await;

        let md5 = md5.finalize();
        let checksums = checksum_map(&std::mem::take(&mut expected.hasher).finalize());
        let result = result.and_then(|()| {
            if let Some(trailers) = expected.trailers.as_ref().and_then(TrailingHeaders::take) {
                for (name, value) in &trailers {
                    if name.as_str().starts_with("x-amz-checksum-") {
                        let value = value.to_str().map_err(|_| s3_error!(InvalidArgument))?;
                        expected.checksums.insert(name.as_str().to_owned(), value.to_owned());
                    }
                }
            }
            if expected.md5.as_ref().is_some_and(|m| *m != BASE64.encode(md5)) {
                return Err(s3_error!(BadDigest, "Content-MD5 mismatch"));
            }
            for (name, value) in &expected.checksums {
                if checksums.get(name) != Some(value) {
                    return Err(s3_error!(BadDigest, "{name} mismatch"));
                }
            }
            Ok(())
        });

        if let Err(error) = result {
            let _ = self.store.remove_if_exists(&conn, &path).await;
            return Err(error);
        }
        Ok(Written {
            path,
            size,
            md5,
            checksums,
        })
    }

    fn upload_dir(&self, upload_id: &str) -> S3Result<String> {
        // Parsing the UUID also rules out path injection.
        let id = Uuid::parse_str(upload_id).map_err(|_| s3_error!(NoSuchUpload))?;
        Ok(self.store.path(&format!("uploads/{id}")))
    }

    async fn upload(&self, conn: &Conn, upload_id: &str, bucket: &str, key: &str) -> S3Result<(String, Upload)> {
        let dir = self.upload_dir(upload_id)?;
        let upload: Option<Upload> = self.store.read_json(conn, &format!("{dir}/upload.json")).await?;
        match upload {
            Some(u) if u.bucket == bucket && u.key == key => Ok((dir, u)),
            _ => Err(s3_error!(NoSuchUpload)),
        }
    }

    /// Stores the file `tmp` as a part of an upload and returns its ETag.
    async fn store_part(&self, dir: &str, number: i32, tmp: &str, size: u64, etag: String) -> S3Result<String> {
        let meta = PartMeta {
            size,
            etag: etag.clone(),
        };
        self.store.commit_part(tmp, dir, number, &meta).await?;
        Ok(etag)
    }

    /// Copies a range of the source on the server into a new temporary file.
    /// `None` means it has to be copied through the service.
    async fn copy_on_server(
        &self,
        source: Option<(Copier, SftpHandle)>,
        offset: u64,
        length: u64,
    ) -> S3Result<Option<String>> {
        let Some((copier, handle)) = source else {
            return Ok(None);
        };
        let tmp = self.store.tmp_path();
        let started = Instant::now();
        let result = copier.copy_range(&handle, offset, length, &tmp).await;
        let done = self.store.server_copy_done(&tmp, length, started, result).await?;
        Ok(done.then_some(tmp))
    }

    /// Concatenates the parts on the server, the same way.
    async fn concatenate_on_server(&self, parts: &[PartFile], total: u64) -> S3Result<Option<String>> {
        let conn = self.store.conn().await?;
        let Some(copier) = self.store.copier(&conn).await else {
            return Ok(None);
        };
        let tmp = self.store.tmp_path();
        let started = Instant::now();
        let result = self.append_parts(&conn, &copier, parts, &tmp).await;
        let done = self.store.server_copy_done(&tmp, total, started, result).await?;
        Ok(done.then_some(tmp))
    }

    async fn append_parts(&self, conn: &Conn, copier: &Copier, parts: &[PartFile], tmp: &str) -> anyhow::Result<()> {
        let target = copier.create(tmp).await?;
        let mut total = 0;
        for part in parts {
            let source = {
                let _guard = self.store.read_lock().await;
                check_part(&self.store, conn, part).await?;
                copier.open(&part.path).await?
            };
            // The handle keeps the checked contents if the part is uploaded again.
            copier.append(source, part.size, &target, total).await?;
            total += part.size;
        }
        copier.finish(target, total).await
    }

    /// Concatenates the parts by reading them and writing the object again.
    async fn concatenate_through_service(
        &self,
        parts: &[PartFile],
        total: u64,
        expected: Expected,
    ) -> S3Result<Written> {
        let store = self.store.clone();
        let body = futures::stream::iter(parts.to_vec())
            .map(move |part| part_stream(store.clone(), part))
            .flatten();
        let written = self.receive(Box::pin(body), expected).await?;
        if written.size != total {
            let conn = self.store.conn().await?;
            let _ = self.store.remove_if_exists(&conn, &written.path).await;
            return Err(internal("parts were not read in full"));
        }
        Ok(written)
    }

    async fn open_source(&self, source: &CopySource) -> S3Result<(Opened, Option<(Copier, SftpHandle)>)> {
        match source {
            CopySource::Bucket {
                bucket,
                key,
                version_id: None,
            } => self.store.open_for_copy(bucket, key).await,
            _ => Err(s3_error!(NotImplemented, "unsupported copy source")),
        }
    }

    /// A listing page: objects and common prefixes in key order.
    async fn list(&self, q: ListQuery<'_>) -> S3Result<Page> {
        let conn = self.store.conn().await?;
        self.store.require_bucket(&conn, q.bucket).await?;
        let mut page = Page::default();
        if q.max_keys == 0 {
            return Ok(page);
        }

        // Start from the deepest directory that the prefix names in full.
        let start = q.prefix.rfind('/').map_or("", |i| &q.prefix[..=i]);
        let entries = self.store.entries(&conn, q.bucket, start).await?;
        let mut stack = vec![(start.to_owned(), entries.into_iter())];

        while let Some((dir, iter)) = stack.last_mut() {
            let Some(entry) = iter.next() else {
                stack.pop();
                continue;
            };
            let key = format!("{dir}{}", entry.name);

            if entry.is_dir {
                if !key.starts_with(q.prefix) && !q.prefix.starts_with(&key) {
                    continue;
                }
                // The whole directory is at or before the marker.
                if q.marker >= key.as_str() && !q.marker.starts_with(&key) {
                    continue;
                }
                // All keys of the directory collapse into one prefix: do not descend.
                if let Some(common) = q.common_prefix(&key) {
                    if common.as_str() > q.marker
                        && page.last_prefix() != Some(&common)
                        && !page.push_prefix(common, q.max_keys)
                    {
                        break;
                    }
                    continue;
                }
                let entries = self.store.entries(&conn, q.bucket, &key).await?;
                stack.push((key, entries.into_iter()));
            } else {
                if !key.starts_with(q.prefix) || key.as_str() <= q.marker {
                    continue;
                }
                if let Some(common) = q.common_prefix(&key) {
                    if common.as_str() > q.marker
                        && page.last_prefix() != Some(&common)
                        && !page.push_prefix(common, q.max_keys)
                    {
                        break;
                    }
                } else if !page.push_object(key, entry.size, entry.modified, q.max_keys) {
                    break;
                }
            }
        }

        // ETags live only in metadata, read them for the page in a batch.
        let lookups: Vec<_> = page
            .objects
            .iter()
            .map(|o| (o.key.clone(), o.size, o.modified))
            .collect();
        let bucket = q.bucket.to_owned();
        let etags: Vec<String> = futures::stream::iter(lookups)
            .map(|(key, size, modified)| {
                let (conn, store, bucket) = (conn.clone(), self.store.clone(), bucket.clone());
                async move { store.meta(&conn, &bucket, &key, size, modified).await.map(|m| m.etag) }.boxed()
            })
            .buffered(32)
            .try_collect()
            .await?;
        for (object, etag) in page.objects.iter_mut().zip(etags) {
            object.etag = etag;
        }
        Ok(page)
    }
}

#[derive(Clone, Copy)]
struct ListQuery<'a> {
    bucket: &'a str,
    prefix: &'a str,
    delimiter: Option<&'a str>,
    marker: &'a str,
    max_keys: usize,
}

impl ListQuery<'_> {
    fn common_prefix(&self, key: &str) -> Option<String> {
        let delimiter = self.delimiter.filter(|d| !d.is_empty())?;
        let rest = key.strip_prefix(self.prefix)?;
        let end = rest.find(delimiter)? + delimiter.len();
        Some(format!("{}{}", self.prefix, &rest[..end]))
    }
}

struct Listed {
    key: String,
    size: u64,
    modified: SystemTime,
    etag: String,
}

#[derive(Default)]
struct Page {
    objects: Vec<Listed>,
    prefixes: Vec<String>,
    truncated: bool,
    /// The last key or prefix returned.
    last: String,
}

impl Page {
    fn last_prefix(&self) -> Option<&String> {
        self.prefixes.last()
    }

    /// `false` if the page is already full.
    fn reserve(&mut self, item: &str, max: usize) -> bool {
        if self.objects.len() + self.prefixes.len() >= max {
            self.truncated = true;
            return false;
        }
        item.clone_into(&mut self.last);
        true
    }

    fn push_prefix(&mut self, prefix: String, max: usize) -> bool {
        let fits = self.reserve(&prefix, max);
        if fits {
            self.prefixes.push(prefix);
        }
        fits
    }

    fn push_object(&mut self, key: String, size: u64, modified: SystemTime, max: usize) -> bool {
        let fits = self.reserve(&key, max);
        if fits {
            self.objects.push(Listed {
                key,
                size,
                modified,
                etag: String::new(),
            });
        }
        fits
    }
}

/// Encodes keys in the response when the client asks for `encoding-type=url`.
fn encode_name(name: String, encoding: Option<&EncodingType>) -> String {
    if encoding.is_some_and(|e| e.as_str() == EncodingType::URL) {
        urlencoding::encode(&name).replace("%2F", "/")
    } else {
        name
    }
}

fn contents(objects: Vec<Listed>, encoding: Option<&EncodingType>) -> S3Result<Vec<s3s::dto::Object>> {
    objects
        .into_iter()
        .map(|o| {
            Ok(s3s::dto::Object {
                key: Some(encode_name(o.key, encoding)),
                size: Some(i64::try_from(o.size).map_err(internal)?),
                last_modified: Some(Timestamp::from(o.modified)),
                e_tag: Some(ETag::Strong(o.etag)),
                ..Default::default()
            })
        })
        .collect()
}

fn common_prefixes(prefixes: Vec<String>, encoding: Option<&EncodingType>) -> Vec<CommonPrefix> {
    prefixes
        .into_iter()
        .map(|p| CommonPrefix {
            prefix: Some(encode_name(p, encoding)),
        })
        .collect()
}

fn check_read_conditions(
    etag: &str,
    if_match: Option<&ETagCondition>,
    if_none_match: Option<&ETagCondition>,
) -> S3Result<()> {
    let current = ETag::Strong(etag.to_owned());
    let matches = |c: &ETagCondition| match c {
        ETagCondition::Any => true,
        ETagCondition::ETag(e) => current.weak_cmp(e),
    };
    if if_match.is_some_and(|c| !matches(c)) {
        return Err(s3_error!(PreconditionFailed));
    }
    if if_none_match.is_some_and(matches) {
        return Err(S3Error::new(s3s::S3ErrorCode::NotModified));
    }
    Ok(())
}

fn precondition(if_match: Option<ETagCondition>, if_none_match: Option<ETagCondition>) -> S3Result<Precondition> {
    let must_not_exist = match if_none_match {
        None => false,
        Some(ETagCondition::Any) => true,
        Some(ETagCondition::ETag(_)) => return Err(s3_error!(NotImplemented, "If-None-Match supports only *")),
    };
    let must_match = if_match.map(|c| match c {
        ETagCondition::Any => None,
        ETagCondition::ETag(e) => Some(e.into_value()),
    });
    Ok(Precondition {
        must_not_exist,
        must_match,
    })
}

fn not_range() -> S3Error {
    s3_error!(InvalidRange)
}

/// Response body of `length` bytes of the file starting at `start`.
async fn file_body(object: Opened, start: u64, length: u64) -> S3Result<StreamingBlob> {
    let Opened { conn, mut file, .. } = object;
    if start > 0 {
        file.seek(SeekFrom::Start(start)).await.map_err(internal)?;
    }
    let stream = ReaderStream::with_capacity(file.take(length), READ_CHUNK).map(move |chunk| {
        let _keep_alive = &conn;
        chunk
    });
    Ok(StreamingBlob::wrap(stream))
}

/// Fails if the part is not the one that was checked. Called under the read lock.
async fn check_part(store: &Store, conn: &Conn, part: &PartFile) -> S3Result<()> {
    let current: Option<PartMeta> = store.read_json(conn, &format!("{}.json", part.path)).await?;
    if current.is_some_and(|m| m.etag == part.etag && m.size == part.size) {
        Ok(())
    } else {
        Err(s3_error!(
            InvalidPart,
            "a part changed while the upload was being completed"
        ))
    }
}

/// Contents of a part file; opened when its turn comes.
fn part_stream(store: Arc<Store>, part: PartFile) -> BoxStream<'static, S3Result<Bytes>> {
    let open = async move {
        let conn = store.conn().await?;
        let file = {
            let _guard = store.read_lock().await;
            check_part(&store, &conn, &part).await?;
            match conn.sftp.open(part.path).await {
                Ok(file) => file,
                Err(e) if is_not_found(&e) => return Err(s3_error!(InvalidPart)),
                Err(e) => return Err(internal(e)),
            }
        };
        Ok(ReaderStream::with_capacity(file, READ_CHUNK).map(move |chunk| {
            let _keep_alive = &conn;
            chunk.map_err(internal)
        }))
    };
    futures::stream::once(open).try_flatten().boxed()
}

#[async_trait::async_trait]
impl S3 for StorageBox {
    async fn list_buckets(&self, req: S3Request<ListBucketsInput>) -> S3Result<S3Response<ListBucketsOutput>> {
        let scope = req.extensions.get::<Scope>().ok_or_else(|| s3_error!(AccessDenied))?;
        let conn = self.store.conn().await?;
        let mut buckets: Vec<Bucket> = self
            .store
            .read_dir(&conn, &self.store.path("buckets"))
            .await?
            .into_iter()
            .filter(|(name, is_dir, _, _)| *is_dir && s3s::path::check_bucket_name(name) && scope.includes(name))
            .map(|(name, _, _, modified)| Bucket {
                name: Some(name),
                creation_date: Some(Timestamp::from(modified)),
                ..Default::default()
            })
            .collect();
        buckets.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(S3Response::new(ListBucketsOutput {
            buckets: Some(buckets),
            ..Default::default()
        }))
    }

    async fn create_bucket(&self, req: S3Request<CreateBucketInput>) -> S3Result<S3Response<CreateBucketOutput>> {
        self.store.create_bucket(&req.input.bucket).await?;
        Ok(S3Response::new(CreateBucketOutput::default()))
    }

    async fn head_bucket(&self, req: S3Request<HeadBucketInput>) -> S3Result<S3Response<HeadBucketOutput>> {
        let conn = self.store.conn().await?;
        self.store.require_bucket(&conn, &req.input.bucket).await?;
        Ok(S3Response::new(HeadBucketOutput::default()))
    }

    async fn get_bucket_location(
        &self,
        req: S3Request<GetBucketLocationInput>,
    ) -> S3Result<S3Response<GetBucketLocationOutput>> {
        let conn = self.store.conn().await?;
        self.store.require_bucket(&conn, &req.input.bucket).await?;
        Ok(S3Response::new(GetBucketLocationOutput::default()))
    }

    // There are no versions or tags, but clients ask about them: aws-cli reads tags
    // before copying large objects, rclone reads bucket versioning.
    async fn get_bucket_versioning(
        &self,
        req: S3Request<GetBucketVersioningInput>,
    ) -> S3Result<S3Response<GetBucketVersioningOutput>> {
        let conn = self.store.conn().await?;
        self.store.require_bucket(&conn, &req.input.bucket).await?;
        Ok(S3Response::new(GetBucketVersioningOutput::default()))
    }

    async fn get_object_tagging(
        &self,
        req: S3Request<GetObjectTaggingInput>,
    ) -> S3Result<S3Response<GetObjectTaggingOutput>> {
        self.store.open(&req.input.bucket, &req.input.key).await?;
        Ok(S3Response::new(GetObjectTaggingOutput {
            tag_set: Vec::new(),
            ..Default::default()
        }))
    }

    async fn delete_bucket(&self, req: S3Request<DeleteBucketInput>) -> S3Result<S3Response<DeleteBucketOutput>> {
        self.store.delete_bucket(&req.input.bucket).await?;
        Ok(S3Response::new(DeleteBucketOutput::default()))
    }

    async fn put_object(&self, mut req: S3Request<PutObjectInput>) -> S3Result<S3Response<PutObjectOutput>> {
        let i = &req.input;
        let checksums = checksum_map(&s3s::dto::Checksum {
            checksum_crc32: i.checksum_crc32.clone(),
            checksum_crc32c: i.checksum_crc32c.clone(),
            checksum_crc64nvme: i.checksum_crc64nvme.clone(),
            checksum_sha1: i.checksum_sha1.clone(),
            checksum_sha256: i.checksum_sha256.clone(),
            ..Default::default()
        });
        let expected = Expected::new(&req, i.content_md5.clone(), i.checksum_algorithm.as_ref(), checksums)?;
        key_path(&i.key)?;
        {
            let conn = self.store.conn().await?;
            self.store.require_bucket(&conn, &i.bucket).await?;
        }
        let body = req.input.body.take().ok_or_else(|| s3_error!(IncompleteBody))?;
        let input = req.input;
        let condition = precondition(input.if_match, input.if_none_match)?;

        let written = self.receive(body, expected).await?;
        let etag = hex(&written.md5);
        let meta = Meta {
            size: written.size,
            etag: etag.clone(),
            content_type: input.content_type,
            content_encoding: input.content_encoding,
            content_disposition: input.content_disposition,
            content_language: input.content_language,
            cache_control: input.cache_control,
            metadata: input.metadata,
            checksums: written.checksums,
        };
        self.store
            .commit(&written.path, &input.bucket, &input.key, &meta, condition)
            .await?;

        let mut checksums = meta.checksums;
        Ok(S3Response::new(PutObjectOutput {
            e_tag: Some(ETag::Strong(etag)),
            checksum_crc32: checksums.remove("x-amz-checksum-crc32"),
            checksum_crc32c: checksums.remove("x-amz-checksum-crc32c"),
            checksum_crc64nvme: checksums.remove("x-amz-checksum-crc64nvme"),
            checksum_sha1: checksums.remove("x-amz-checksum-sha1"),
            checksum_sha256: checksums.remove("x-amz-checksum-sha256"),
            ..Default::default()
        }))
    }

    async fn get_object(&self, req: S3Request<GetObjectInput>) -> S3Result<S3Response<GetObjectOutput>> {
        let input = req.input;
        let object = self.store.open(&input.bucket, &input.key).await?;
        let mut meta = object.meta.clone();
        let modified = object.modified;
        check_read_conditions(&meta.etag, input.if_match.as_ref(), input.if_none_match.as_ref())?;

        let (start, length, content_range) = match input.range {
            None => (0, meta.size, None),
            Some(range) => {
                let r = range.check(meta.size).map_err(|_| not_range())?;
                (
                    r.start,
                    r.end - r.start,
                    Some(format!("bytes {}-{}/{}", r.start, r.end - 1, meta.size)),
                )
            }
        };
        // The checksum covers the whole object and would not match a range.
        if input.checksum_mode.is_none() || content_range.is_some() {
            meta.checksums.clear();
        }

        Ok(S3Response::new(GetObjectOutput {
            body: Some(file_body(object, start, length).await?),
            content_length: Some(i64::try_from(length).map_err(internal)?),
            content_range,
            accept_ranges: Some("bytes".to_owned()),
            e_tag: Some(ETag::Strong(meta.etag)),
            last_modified: Some(Timestamp::from(modified)),
            content_type: meta.content_type,
            content_encoding: meta.content_encoding,
            content_disposition: meta.content_disposition,
            content_language: meta.content_language,
            cache_control: meta.cache_control,
            metadata: meta.metadata,
            checksum_crc32: meta.checksums.remove("x-amz-checksum-crc32"),
            checksum_crc32c: meta.checksums.remove("x-amz-checksum-crc32c"),
            checksum_crc64nvme: meta.checksums.remove("x-amz-checksum-crc64nvme"),
            checksum_sha1: meta.checksums.remove("x-amz-checksum-sha1"),
            checksum_sha256: meta.checksums.remove("x-amz-checksum-sha256"),
            ..Default::default()
        }))
    }

    async fn head_object(&self, req: S3Request<HeadObjectInput>) -> S3Result<S3Response<HeadObjectOutput>> {
        let input = req.input;
        let object = self.store.open(&input.bucket, &input.key).await?;
        let meta = object.meta;
        check_read_conditions(&meta.etag, input.if_match.as_ref(), input.if_none_match.as_ref())?;
        Ok(S3Response::new(HeadObjectOutput {
            content_length: Some(i64::try_from(meta.size).map_err(internal)?),
            accept_ranges: Some("bytes".to_owned()),
            e_tag: Some(ETag::Strong(meta.etag)),
            last_modified: Some(Timestamp::from(object.modified)),
            content_type: meta.content_type,
            content_encoding: meta.content_encoding,
            content_disposition: meta.content_disposition,
            content_language: meta.content_language,
            cache_control: meta.cache_control,
            metadata: meta.metadata,
            ..Default::default()
        }))
    }

    async fn delete_object(&self, req: S3Request<DeleteObjectInput>) -> S3Result<S3Response<DeleteObjectOutput>> {
        self.store.delete(&req.input.bucket, &req.input.key).await?;
        Ok(S3Response::new(DeleteObjectOutput::default()))
    }

    async fn delete_objects(&self, req: S3Request<DeleteObjectsInput>) -> S3Result<S3Response<DeleteObjectsOutput>> {
        let input = req.input;
        let quiet = input.delete.quiet.unwrap_or(false);
        let mut deleted = Vec::new();
        let mut errors = Vec::new();
        for object in input.delete.objects {
            match self.store.delete(&input.bucket, &object.key).await {
                Ok(()) if quiet => {}
                Ok(()) => deleted.push(DeletedObject {
                    key: Some(object.key),
                    ..Default::default()
                }),
                Err(e) => errors.push(s3s::dto::Error {
                    key: Some(object.key),
                    code: Some(e.code().as_str().to_owned()),
                    message: e.message().map(str::to_owned),
                    ..Default::default()
                }),
            }
        }
        Ok(S3Response::new(DeleteObjectsOutput {
            deleted: Some(deleted),
            errors: Some(errors),
            ..Default::default()
        }))
    }

    async fn copy_object(&self, req: S3Request<CopyObjectInput>) -> S3Result<S3Response<CopyObjectOutput>> {
        let input = req.input;
        if input.copy_source_if_match.is_some() || input.copy_source_if_none_match.is_some() {
            return Err(s3_error!(NotImplemented, "conditional copy is not supported"));
        }
        let (source, on_server) = self.open_source(&input.copy_source).await?;
        let mut meta = source.meta.clone();
        if input
            .metadata_directive
            .as_ref()
            .is_some_and(|d| d.as_str() == MetadataDirective::REPLACE)
        {
            meta.content_type = input.content_type;
            meta.content_encoding = input.content_encoding;
            meta.content_disposition = input.content_disposition;
            meta.content_language = input.content_language;
            meta.cache_control = input.cache_control;
            meta.metadata = input.metadata;
        }
        let size = meta.size;
        // A copy made by the server keeps the ETag of the source: its bytes are
        // not seen here, so it cannot be computed anew.
        let tmp = match self.copy_on_server(on_server, 0, size).await? {
            Some(tmp) => tmp,
            None => {
                let body = file_body(source, 0, size).await?;
                let written = self.receive(body, Expected::none()).await?;
                if written.size != size {
                    return Err(internal("copy source was not read in full"));
                }
                meta.etag = hex(&written.md5);
                written.path
            }
        };
        self.store
            .commit(&tmp, &input.bucket, &input.key, &meta, Precondition::default())
            .await?;
        Ok(S3Response::new(CopyObjectOutput {
            copy_object_result: Some(CopyObjectResult {
                e_tag: Some(ETag::Strong(meta.etag)),
                last_modified: Some(Timestamp::from(SystemTime::now())),
                ..Default::default()
            }),
            ..Default::default()
        }))
    }

    async fn list_objects(&self, req: S3Request<ListObjectsInput>) -> S3Result<S3Response<ListObjectsOutput>> {
        let i = req.input;
        let max_keys = i.max_keys.unwrap_or(1000).clamp(0, 1000);
        let page = self
            .list(ListQuery {
                bucket: &i.bucket,
                prefix: i.prefix.as_deref().unwrap_or(""),
                delimiter: i.delimiter.as_deref(),
                marker: i.marker.as_deref().unwrap_or(""),
                max_keys: usize::try_from(max_keys).map_err(internal)?,
            })
            .await?;
        let encoding = i.encoding_type.as_ref();
        Ok(S3Response::new(ListObjectsOutput {
            name: Some(i.bucket),
            prefix: i.prefix.map(|p| encode_name(p, encoding)),
            marker: i.marker.map(|m| encode_name(m, encoding)),
            max_keys: Some(max_keys),
            is_truncated: Some(page.truncated),
            next_marker: page.truncated.then(|| encode_name(page.last, encoding)),
            contents: Some(contents(page.objects, encoding)?),
            common_prefixes: Some(common_prefixes(page.prefixes, encoding)),
            delimiter: i.delimiter.map(|d| encode_name(d, encoding)),
            encoding_type: i.encoding_type,
            ..Default::default()
        }))
    }

    async fn list_objects_v2(&self, req: S3Request<ListObjectsV2Input>) -> S3Result<S3Response<ListObjectsV2Output>> {
        let i = req.input;
        let max_keys = i.max_keys.unwrap_or(1000).clamp(0, 1000);
        // The continuation token is base64 of the last key returned.
        let token = match &i.continuation_token {
            None => None,
            Some(t) => Some(
                BASE64
                    .decode(t)
                    .ok()
                    .and_then(|b| String::from_utf8(b).ok())
                    .ok_or_else(|| s3_error!(InvalidArgument, "bad continuation token"))?,
            ),
        };
        let page = self
            .list(ListQuery {
                bucket: &i.bucket,
                prefix: i.prefix.as_deref().unwrap_or(""),
                delimiter: i.delimiter.as_deref(),
                marker: token.as_deref().or(i.start_after.as_deref()).unwrap_or(""),
                max_keys: usize::try_from(max_keys).map_err(internal)?,
            })
            .await?;
        let encoding = i.encoding_type.as_ref();
        let key_count = i32::try_from(page.objects.len() + page.prefixes.len()).map_err(internal)?;
        Ok(S3Response::new(ListObjectsV2Output {
            name: Some(i.bucket),
            prefix: i.prefix.map(|p| encode_name(p, encoding)),
            start_after: i.start_after.map(|s| encode_name(s, encoding)),
            max_keys: Some(max_keys),
            key_count: Some(key_count),
            is_truncated: Some(page.truncated),
            continuation_token: i.continuation_token,
            next_continuation_token: page.truncated.then(|| BASE64.encode(&page.last)),
            contents: Some(contents(page.objects, encoding)?),
            common_prefixes: Some(common_prefixes(page.prefixes, encoding)),
            delimiter: i.delimiter.map(|d| encode_name(d, encoding)),
            encoding_type: i.encoding_type,
            ..Default::default()
        }))
    }

    async fn create_multipart_upload(
        &self,
        req: S3Request<CreateMultipartUploadInput>,
    ) -> S3Result<S3Response<CreateMultipartUploadOutput>> {
        let i = req.input;
        key_path(&i.key)?;
        let conn = self.store.conn().await?;
        self.store.require_bucket(&conn, &i.bucket).await?;
        let id = Uuid::new_v4().to_string();
        let dir = self.upload_dir(&id)?;
        conn.sftp.create_dir(dir.as_str()).await.map_err(internal)?;
        let upload = Upload {
            bucket: i.bucket.clone(),
            key: i.key.clone(),
            initiated: SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs(),
            meta: Meta {
                content_type: i.content_type,
                content_encoding: i.content_encoding,
                content_disposition: i.content_disposition,
                content_language: i.content_language,
                cache_control: i.cache_control,
                metadata: i.metadata,
                ..Meta::default()
            },
        };
        self.store
            .write_json(&conn, &format!("{dir}/upload.json"), &upload)
            .await?;
        Ok(S3Response::new(CreateMultipartUploadOutput {
            bucket: Some(i.bucket),
            key: Some(i.key),
            upload_id: Some(id),
            ..Default::default()
        }))
    }

    async fn upload_part(&self, mut req: S3Request<UploadPartInput>) -> S3Result<S3Response<UploadPartOutput>> {
        let i = &req.input;
        let number = i.part_number;
        if !(1..=MAX_PARTS).contains(&number) {
            return Err(s3_error!(InvalidArgument, "part number must be between 1 and 10000"));
        }
        let checksums = checksum_map(&s3s::dto::Checksum {
            checksum_crc32: i.checksum_crc32.clone(),
            checksum_crc32c: i.checksum_crc32c.clone(),
            checksum_crc64nvme: i.checksum_crc64nvme.clone(),
            checksum_sha1: i.checksum_sha1.clone(),
            checksum_sha256: i.checksum_sha256.clone(),
            ..Default::default()
        });
        let expected = Expected::new(&req, i.content_md5.clone(), i.checksum_algorithm.as_ref(), checksums)?;
        let (dir, _) = {
            let conn = self.store.conn().await?;
            self.upload(&conn, &i.upload_id, &i.bucket, &i.key).await?
        };
        let body = req.input.body.take().ok_or_else(|| s3_error!(IncompleteBody))?;
        let written = self.receive(body, expected).await?;
        let etag = self
            .store_part(&dir, number, &written.path, written.size, hex(&written.md5))
            .await?;

        let mut checksums = written.checksums;
        Ok(S3Response::new(UploadPartOutput {
            e_tag: Some(ETag::Strong(etag)),
            checksum_crc32: checksums.remove("x-amz-checksum-crc32"),
            checksum_crc32c: checksums.remove("x-amz-checksum-crc32c"),
            checksum_crc64nvme: checksums.remove("x-amz-checksum-crc64nvme"),
            checksum_sha1: checksums.remove("x-amz-checksum-sha1"),
            checksum_sha256: checksums.remove("x-amz-checksum-sha256"),
            ..Default::default()
        }))
    }

    async fn upload_part_copy(
        &self,
        req: S3Request<UploadPartCopyInput>,
    ) -> S3Result<S3Response<UploadPartCopyOutput>> {
        let i = req.input;
        if !(1..=MAX_PARTS).contains(&i.part_number) {
            return Err(s3_error!(InvalidArgument, "part number must be between 1 and 10000"));
        }
        let (dir, _) = {
            let conn = self.store.conn().await?;
            self.upload(&conn, &i.upload_id, &i.bucket, &i.key).await?
        };
        let (source, on_server) = self.open_source(&i.copy_source).await?;
        let size = source.meta.size;
        let (start, length) = match &i.copy_source_range {
            None => (0, size),
            Some(range) => {
                let range = Range::parse(range).map_err(|_| s3_error!(InvalidArgument))?;
                let r = range.check(size).map_err(|_| not_range())?;
                (r.start, r.end - r.start)
            }
        };
        let source_etag = source.meta.etag.clone();
        let etag = match self.copy_on_server(on_server, start, length).await? {
            Some(tmp) => {
                let etag = copied_part_etag(&source_etag, size, start, length);
                self.store_part(&dir, i.part_number, &tmp, length, etag).await?
            }
            None => {
                let body = file_body(source, start, length).await?;
                let written = self.receive(body, Expected::none()).await?;
                if written.size != length {
                    return Err(internal("copy source was not read in full"));
                }
                let etag = hex(&written.md5);
                self.store_part(&dir, i.part_number, &written.path, length, etag)
                    .await?
            }
        };
        Ok(S3Response::new(UploadPartCopyOutput {
            copy_part_result: Some(CopyPartResult {
                e_tag: Some(ETag::Strong(etag)),
                last_modified: Some(Timestamp::from(SystemTime::now())),
                ..Default::default()
            }),
            ..Default::default()
        }))
    }

    async fn list_parts(&self, req: S3Request<ListPartsInput>) -> S3Result<S3Response<ListPartsOutput>> {
        let i = req.input;
        let conn = self.store.conn().await?;
        let (dir, _) = self.upload(&conn, &i.upload_id, &i.bucket, &i.key).await?;
        let after: i32 = i.part_number_marker.unwrap_or(0);
        let max = usize::try_from(i.max_parts.unwrap_or(1000).clamp(0, 1000)).map_err(internal)?;
        let mut numbers: Vec<(i32, u64, SystemTime)> = self
            .store
            .read_dir(&conn, &dir)
            .await?
            .into_iter()
            .filter_map(|(name, _, size, modified)| Some((name.parse().ok()?, size, modified)))
            .filter(|(n, _, _)| *n > after)
            .collect();
        numbers.sort_by_key(|p| p.0);
        let truncated = numbers.len() > max;
        numbers.truncate(max);

        let mut parts = Vec::with_capacity(numbers.len());
        for (number, size, modified) in numbers {
            let Some(meta) = self
                .store
                .read_json::<PartMeta>(&conn, &format!("{dir}/{number}.json"))
                .await?
            else {
                continue;
            };
            parts.push(Part {
                part_number: Some(number),
                size: Some(i64::try_from(size).map_err(internal)?),
                e_tag: Some(ETag::Strong(meta.etag)),
                last_modified: Some(Timestamp::from(modified)),
                ..Default::default()
            });
        }
        Ok(S3Response::new(ListPartsOutput {
            bucket: Some(i.bucket),
            key: Some(i.key),
            upload_id: Some(i.upload_id),
            is_truncated: Some(truncated),
            next_part_number_marker: parts.last().and_then(|p| p.part_number),
            parts: Some(parts),
            ..Default::default()
        }))
    }

    async fn list_multipart_uploads(
        &self,
        req: S3Request<ListMultipartUploadsInput>,
    ) -> S3Result<S3Response<ListMultipartUploadsOutput>> {
        let i = req.input;
        let conn = self.store.conn().await?;
        self.store.require_bucket(&conn, &i.bucket).await?;
        let prefix = i.prefix.as_deref().unwrap_or("");
        let mut uploads = Vec::new();
        for (id, _, _, _) in self.store.read_dir(&conn, &self.store.path("uploads")).await? {
            let path = self.store.path(&format!("uploads/{id}/upload.json"));
            let Some(upload) = self.store.read_json::<Upload>(&conn, &path).await? else {
                continue;
            };
            if upload.bucket != i.bucket || !upload.key.starts_with(prefix) {
                continue;
            }
            let initiated = SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(upload.initiated);
            uploads.push(MultipartUpload {
                key: Some(upload.key),
                upload_id: Some(id),
                initiated: Some(Timestamp::from(initiated)),
                ..Default::default()
            });
        }
        uploads.sort_by(|a, b| (&a.key, &a.upload_id).cmp(&(&b.key, &b.upload_id)));
        Ok(S3Response::new(ListMultipartUploadsOutput {
            bucket: Some(i.bucket),
            prefix: i.prefix,
            is_truncated: Some(false),
            uploads: Some(uploads),
            ..Default::default()
        }))
    }

    async fn abort_multipart_upload(
        &self,
        req: S3Request<AbortMultipartUploadInput>,
    ) -> S3Result<S3Response<AbortMultipartUploadOutput>> {
        let i = req.input;
        let conn = self.store.conn().await?;
        let (dir, _) = self.upload(&conn, &i.upload_id, &i.bucket, &i.key).await?;
        self.store.remove_tree(&conn, dir).await?;
        Ok(S3Response::new(AbortMultipartUploadOutput::default()))
    }

    async fn complete_multipart_upload(
        &self,
        req: S3Request<CompleteMultipartUploadInput>,
    ) -> S3Result<S3Response<CompleteMultipartUploadOutput>> {
        let i = req.input;
        let conn = self.store.conn().await?;
        let (dir, upload) = self.upload(&conn, &i.upload_id, &i.bucket, &i.key).await?;
        let requested = i.multipart_upload.and_then(|m| m.parts).unwrap_or_default();
        if requested.is_empty() {
            return Err(s3_error!(InvalidPart, "no parts specified"));
        }

        let mut parts = Vec::with_capacity(requested.len());
        let mut previous = 0;
        for (index, part) in requested.iter().enumerate() {
            let number = part.part_number.ok_or_else(|| s3_error!(InvalidPart))?;
            if number <= previous {
                return Err(s3_error!(InvalidPartOrder));
            }
            previous = number;
            let meta: PartMeta = self
                .store
                .read_json(&conn, &format!("{dir}/{number}.json"))
                .await?
                .ok_or_else(|| s3_error!(InvalidPart))?;
            if part.e_tag.as_ref().is_some_and(|e| e.value() != meta.etag) {
                return Err(s3_error!(InvalidPart, "ETag mismatch for part {number}"));
            }
            if index + 1 < requested.len() && meta.size < MIN_PART_SIZE {
                return Err(s3_error!(EntityTooSmall));
            }
            parts.push((number, meta));
        }

        // A full-object checksum is verified; a composite one (`...-N`) is not: parts already were.
        let full_object = checksum_map(&s3s::dto::Checksum {
            checksum_crc32: i.checksum_crc32,
            checksum_crc32c: i.checksum_crc32c,
            checksum_crc64nvme: i.checksum_crc64nvme,
            checksum_sha1: i.checksum_sha1,
            checksum_sha256: i.checksum_sha256,
            ..Default::default()
        })
        .into_iter()
        .filter(|(_, v)| !v.contains('-'))
        .collect::<HashMap<_, _>>();
        let condition = precondition(i.if_match, i.if_none_match)?;

        let this = Self {
            store: self.store.clone(),
        };
        let (bucket, key) = (i.bucket, i.key);
        let assemble = async move {
            let mut etag_hash = Md5::new();
            for (_, part) in &parts {
                etag_hash.update(&decode_md5(&part.etag)?);
            }
            let etag = format!("{}-{}", hex(&etag_hash.finalize()), parts.len());
            let total: u64 = parts.iter().map(|(_, p)| p.size).sum();

            let files: Vec<PartFile> = parts
                .into_iter()
                .map(|(number, part)| PartFile {
                    path: format!("{dir}/{number}"),
                    size: part.size,
                    etag: part.etag,
                })
                .collect();
            // A checksum of the whole object needs its bytes: the server cannot compute it.
            let on_server = if full_object.is_empty() {
                this.concatenate_on_server(&files, total).await?
            } else {
                None
            };
            let (tmp, checksums) = match on_server {
                Some(tmp) => (tmp, HashMap::new()),
                None => {
                    let mut expected = Expected::none();
                    for name in full_object.keys() {
                        enable(&mut expected.hasher, name)?;
                    }
                    expected.checksums = full_object;
                    let written = this.concatenate_through_service(&files, total, expected).await?;
                    (written.path, written.checksums)
                }
            };

            let meta = Meta {
                size: total,
                etag: etag.clone(),
                checksums,
                ..upload.meta
            };
            this.store.commit(&tmp, &bucket, &key, &meta, condition).await?;
            let conn = this.store.conn().await?;
            if let Err(error) = this.store.remove_tree(&conn, dir).await {
                tracing::warn!(%error, "object assembled, but parts were not removed");
            }
            Ok(CompleteMultipartUploadOutput {
                bucket: Some(bucket),
                key: Some(key),
                e_tag: Some(ETag::Strong(etag)),
                ..Default::default()
            })
        };

        // Assembling a large object takes long: s3s responds at once and keeps
        // the connection alive meanwhile.
        Ok(S3Response::new(CompleteMultipartUploadOutput {
            future: Some(Box::pin(assemble)),
            ..Default::default()
        }))
    }
}

/// ETag of a part copied by the server. The MD5 of its bytes is known only if it
/// is the whole of a source whose ETag is an MD5. Otherwise it is derived from
/// what was copied: it has the same form, but is not the MD5 of the part.
fn copied_part_etag(source_etag: &str, size: u64, start: u64, length: u64) -> String {
    if start == 0 && length == size && source_etag.len() == 32 && decode_md5(source_etag).is_ok() {
        return source_etag.to_owned();
    }
    let mut hash = Md5::new();
    hash.update(format!("{source_etag}:{start}:{length}").as_bytes());
    hex(&hash.finalize())
}

fn decode_md5(etag: &str) -> S3Result<[u8; 16]> {
    u128::from_str_radix(etag, 16).map(u128::to_be_bytes).map_err(internal)
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::Ordering;

    use super::*;
    use crate::store::tests::store;

    fn request<T>(input: T) -> S3Request<T> {
        S3Request {
            input,
            method: Default::default(),
            uri: Default::default(),
            headers: Default::default(),
            extensions: Default::default(),
            credentials: None,
            region: None,
            service: None,
            trailing_headers: None,
        }
    }

    #[tokio::test]
    async fn operations_fall_back_when_the_server_rejects_the_copy() {
        let Some(store) = store().await else { return };
        let store = Arc::new(store);
        store.break_copy.store(true, Ordering::Relaxed);
        let s3 = StorageBox::new(store.clone());
        let put = PutObjectInput::builder()
            .bucket("bkt".into())
            .key("source".into())
            .body(Some(StreamingBlob::wrap(futures::stream::iter([Ok::<
                _,
                std::io::Error,
            >(
                Bytes::from_static(b"0123456789"),
            )]))))
            .build()
            .unwrap();
        s3.put_object(request(put)).await.unwrap();

        let source = || CopySource::Bucket {
            bucket: "bkt".into(),
            key: "source".into(),
            version_id: None,
        };
        let copy = CopyObjectInput::builder()
            .bucket("bkt".into())
            .key("copy".into())
            .copy_source(source())
            .build()
            .unwrap();
        s3.copy_object(request(copy)).await.unwrap();

        let create = CreateMultipartUploadInput::builder()
            .bucket("bkt".into())
            .key("joined".into())
            .build()
            .unwrap();
        let id = s3
            .create_multipart_upload(request(create))
            .await
            .unwrap()
            .output
            .upload_id
            .unwrap();
        let part = UploadPartCopyInput::builder()
            .bucket("bkt".into())
            .key("joined".into())
            .upload_id(id.clone())
            .part_number(1)
            .copy_source(source())
            .copy_source_range(Some("bytes=2-5".into()))
            .build()
            .unwrap();
        let part = s3.upload_part_copy(request(part)).await.unwrap().output;
        let complete = CompleteMultipartUploadInput::builder()
            .bucket("bkt".into())
            .key("joined".into())
            .upload_id(id)
            .multipart_upload(Some(CompletedMultipartUpload {
                parts: Some(vec![CompletedPart {
                    part_number: Some(1),
                    e_tag: part.copy_part_result.unwrap().e_tag,
                    ..Default::default()
                }]),
            }))
            .build()
            .unwrap();
        let out = s3.complete_multipart_upload(request(complete)).await.unwrap().output;
        out.future.unwrap().await.unwrap();

        let conn = store.conn().await.unwrap();
        for (key, expected) in [("copy", "0123456789"), ("joined", "2345")] {
            let data = conn.sftp.read(store.path(&format!("buckets/bkt/{key}"))).await.unwrap();
            assert_eq!(data, expected.as_bytes(), "{key}");
        }
        assert!(store.read_dir(&conn, &store.path("tmp")).await.unwrap().is_empty());
        assert_eq!(store.server_copied(), 0);
    }

    fn body(data: &'static [u8]) -> Option<StreamingBlob> {
        let chunks = futures::stream::iter([Ok::<_, std::io::Error>(Bytes::from_static(data))]);
        Some(StreamingBlob::wrap(chunks))
    }

    /// The parts are checked when the request arrives and assembled later.
    #[tokio::test]
    async fn part_replaced_before_assembly_is_not_assembled() {
        // On the server and through the service.
        for broken in [false, true] {
            let Some(store) = store().await else { return };
            let store = Arc::new(store);
            store.break_copy.store(broken, Ordering::Relaxed);
            let s3 = StorageBox::new(store.clone());
            let create = CreateMultipartUploadInput::builder()
                .bucket("bkt".into())
                .key("key".into())
                .build()
                .unwrap();
            let id = s3
                .create_multipart_upload(request(create))
                .await
                .unwrap()
                .output
                .upload_id
                .unwrap();
            let upload = |data| {
                UploadPartInput::builder()
                    .bucket("bkt".into())
                    .key("key".into())
                    .upload_id(id.clone())
                    .part_number(1)
                    .body(body(data))
                    .build()
                    .unwrap()
            };
            let part = s3.upload_part(request(upload(b"validated"))).await.unwrap().output;
            let complete = CompleteMultipartUploadInput::builder()
                .bucket("bkt".into())
                .key("key".into())
                .upload_id(id.clone())
                .multipart_upload(Some(CompletedMultipartUpload {
                    parts: Some(vec![CompletedPart {
                        part_number: Some(1),
                        e_tag: part.e_tag,
                        ..Default::default()
                    }]),
                }))
                .build()
                .unwrap();
            let out = s3.complete_multipart_upload(request(complete)).await.unwrap().output;
            // The same size, other bytes.
            s3.upload_part(request(upload(b"replaced!"))).await.unwrap();

            assert!(out.future.unwrap().await.is_err(), "broken={broken}");
            assert!(store.open("bkt", "key").await.is_err(), "broken={broken}");
            let conn = store.conn().await.unwrap();
            assert!(store.read_dir(&conn, &store.path("tmp")).await.unwrap().is_empty());
        }
    }
}
