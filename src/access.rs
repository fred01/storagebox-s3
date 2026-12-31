//! Who may do what. Every request is authorized here, before its body is read
//! and before any handler runs.
//!
//! The main key pair has full access. Additional keys are limited to the data in
//! their own buckets: whatever is not listed below is denied to them.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use anyhow::{Context as _, bail, ensure};
use s3s::access::{S3Access, S3AccessContext};
use s3s::auth::{SecretKey, SimpleAuth};
use s3s::dto::{CopyObjectInput, CopySource, UploadPartCopyInput};
use s3s::path::S3Path;
use s3s::{S3Request, S3Result, s3_error};

/// Operations a limited key may run on its own buckets. `ListBuckets` is the only
/// other one, and its answer is filtered. A new operation stays denied until it
/// is added here; if it names a second bucket, that one has to be checked too,
/// like the source of a copy.
const BUCKET_OPERATIONS: &[&str] = &[
    "AbortMultipartUpload",
    "CompleteMultipartUpload",
    "CopyObject",
    "CreateMultipartUpload",
    "DeleteObject",
    "DeleteObjects",
    "GetBucketLocation",
    "GetBucketVersioning",
    "GetObject",
    "GetObjectTagging",
    "HeadBucket",
    "HeadObject",
    "ListMultipartUploads",
    "ListObjects",
    "ListObjectsV2",
    "ListParts",
    "PutObject",
    "UploadPart",
    "UploadPartCopy",
];

/// What the key that signed a request may access. [`Policy`] attaches it to the
/// request.
#[derive(Clone)]
pub enum Scope {
    All,
    Buckets(Arc<HashSet<String>>),
}

impl Scope {
    pub fn includes(&self, bucket: &str) -> bool {
        match self {
            Self::All => true,
            Self::Buckets(buckets) => buckets.contains(bucket),
        }
    }

    fn permits(&self, operation: &str, path: &S3Path) -> bool {
        match (self, path) {
            (Self::All, _) => true,
            (_, S3Path::Root) => operation == "ListBuckets",
            (_, S3Path::Bucket { bucket } | S3Path::Object { bucket, .. }) => {
                BUCKET_OPERATIONS.contains(&operation) && self.includes(bucket)
            }
        }
    }
}

/// All key pairs of the service.
pub struct Keys {
    secrets: SimpleAuth,
    scopes: HashMap<String, Scope>,
}

impl Keys {
    /// The main key pair, with full access.
    pub fn new(access_key: &str, secret_key: &str) -> Self {
        Self {
            secrets: SimpleAuth::from_single(access_key, secret_key),
            scopes: HashMap::from([(access_key.to_owned(), Scope::All)]),
        }
    }

    /// Adds limited keys, one per line: `access_key secret_key bucket[,bucket...]`.
    /// Empty lines and lines starting with `#` are skipped.
    ///
    /// Errors name the line and never quote it: with fields in the wrong order
    /// any of them may be a secret.
    pub fn add_limited(&mut self, text: &str) -> anyhow::Result<()> {
        let mut lines = HashMap::new();
        for (number, line) in (1..).zip(text.trim_start_matches('\u{feff}').lines()) {
            let line = line.trim();
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            let access_key = self.add_line(line, &lines).with_context(|| format!("line {number}"))?;
            lines.insert(access_key, number);
        }
        ensure!(!lines.is_empty(), "there are no keys in the file");
        Ok(())
    }

    fn add_line(&mut self, line: &str, lines: &HashMap<String, usize>) -> anyhow::Result<String> {
        let fields: Vec<&str> = line.split_whitespace().collect();
        let [access_key, secret_key, buckets] = fields[..] else {
            bail!(
                "expected 3 fields, `access_key secret_key bucket[,bucket...]`, found {}",
                fields.len()
            );
        };
        // A slash separates the parts of the SigV4 credential.
        ensure!(!access_key.contains('/'), "the access key contains `/`");
        if let Some(first) = lines.get(access_key) {
            bail!("the access key is the same as on line {first}");
        }
        ensure!(
            !self.scopes.contains_key(access_key),
            "the access key is the same as S3_ACCESS_KEY"
        );
        let buckets: HashSet<String> = buckets.split(',').map(str::to_owned).collect();
        ensure!(
            buckets.iter().all(|b| s3s::path::check_bucket_name(b)),
            "invalid bucket name; separate several buckets with commas, without spaces"
        );
        self.secrets
            .register(access_key.to_owned(), SecretKey::from(secret_key));
        self.scopes
            .insert(access_key.to_owned(), Scope::Buckets(Arc::new(buckets)));
        Ok(access_key.to_owned())
    }

    /// The authentication and authorization halves for `s3s`.
    pub(crate) fn split(self) -> (SimpleAuth, Policy) {
        (self.secrets, Policy { scopes: self.scopes })
    }
}

pub(crate) struct Policy {
    scopes: HashMap<String, Scope>,
}

fn denied() -> s3s::S3Error {
    s3_error!(AccessDenied, "Access Denied")
}

/// The source of a copy arrives in a header, apart from the path that
/// [`S3Access::check`] has seen.
fn check_source<T>(req: &S3Request<T>, source: &CopySource) -> S3Result<()> {
    match (req.extensions.get::<Scope>(), source) {
        (Some(Scope::All), _) => Ok(()),
        (Some(scope), CopySource::Bucket { bucket, .. }) if scope.includes(bucket) => Ok(()),
        _ => Err(denied()),
    }
}

#[async_trait::async_trait]
impl S3Access for Policy {
    async fn check(&self, cx: &mut S3AccessContext<'_>) -> S3Result<()> {
        // Anonymous requests have no credentials and end here.
        let scope = cx
            .credentials()
            .and_then(|c| self.scopes.get(&c.access_key))
            .ok_or_else(denied)?
            .clone();
        if !scope.permits(cx.s3_op().name(), cx.s3_path()) {
            return Err(denied());
        }
        cx.extensions_mut().insert(scope);
        Ok(())
    }

    async fn copy_object(&self, req: &mut S3Request<CopyObjectInput>) -> S3Result<()> {
        check_source(req, &req.input.copy_source)
    }

    async fn upload_part_copy(&self, req: &mut S3Request<UploadPartCopyInput>) -> S3Result<()> {
        check_source(req, &req.input.copy_source)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(text: &str) -> Result<Keys, String> {
        let mut keys = Keys::new("main", "main-secret");
        match keys.add_limited(text) {
            Ok(()) => Ok(keys),
            Err(e) => Err(format!("{e:#}")),
        }
    }

    #[test]
    fn keys_file() {
        let keys = parse("\u{feff}# comment\r\n\r\n one  s#cret  aaa,bbb \r\ntwo\tother\tccc\n").unwrap();
        assert_eq!(keys.secrets.lookup("one").unwrap().expose(), "s#cret");
        assert_eq!(keys.secrets.lookup("main").unwrap().expose(), "main-secret");
        let one = &keys.scopes["one"];
        assert!(one.includes("aaa") && one.includes("bbb") && !one.includes("ccc"));
        assert!(keys.scopes["two"].includes("ccc"));
    }

    #[test]
    fn mistakes_are_explained_without_quoting_the_file() {
        for (text, expected) in [
            ("", "no keys"),
            ("# only a comment\n", "no keys"),
            ("hidden1 bkt", "line 1: expected 3 fields"),
            ("hidden1 hidden2", "found 2"),
            ("hidden1 hidden2 bkt # comment", "found 5"),
            ("hidden1 hidden2 aaa, bbb", "found 4"),
            ("hidden1/x hidden2 bkt", "contains `/`"),
            (
                "hidden1 hidden2 bkt\n\nhidden1 hidden3 bkt",
                "line 3: the access key is the same as on line 1",
            ),
            ("main hidden2 bkt", "same as S3_ACCESS_KEY"),
            ("hidden1 hidden2 bkt,", "invalid bucket name"),
            ("hidden1 bkt Hidden_Secret", "invalid bucket name"),
        ] {
            let error = parse(text).err().unwrap_or_else(|| panic!("accepted {text:?}"));
            assert!(error.contains(expected), "{text:?}: {error}");
            assert!(!error.to_lowercase().contains("hidden"), "quoted the file: {error}");
        }
    }

    #[test]
    fn only_listed_operations_on_own_buckets() {
        let scope = Scope::Buckets(Arc::new(HashSet::from(["own".to_owned()])));
        let own = S3Path::object("own", "key");
        assert!(scope.permits("GetObject", &own));
        assert!(scope.permits("ListBuckets", &S3Path::Root));
        for operation in [
            "CreateBucket",
            "DeleteBucket",
            "PostObject",
            "PutObjectAcl",
            "SomethingNew",
        ] {
            assert!(!scope.permits(operation, &own), "{operation}");
            assert!(!scope.permits(operation, &S3Path::Root), "{operation}");
        }
        assert!(!scope.permits("GetObject", &S3Path::object("other", "key")));
        assert!(Scope::All.permits("SomethingNew", &S3Path::Root));
    }
}
