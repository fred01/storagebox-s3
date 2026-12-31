//! Keys limited to their own buckets. The limited key of these tests owns `own`
//! and `own-2`; `bkt` belongs to someone else and `ghost` does not exist.

mod common;

use std::time::Duration;

use aws_sdk_s3::Client;
use aws_sdk_s3::error::{ProvideErrorMetadata, SdkError};
use aws_sdk_s3::presigning::{PresignedRequest, PresigningConfig};
use aws_sdk_s3::primitives::ByteStream;
use aws_sdk_s3::types::{CompletedMultipartUpload, CompletedPart, Delete, ObjectIdentifier};
use common::{LIMITED, SECRET, Server, client_as, code, start_limited};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const DATA: &[u8] = b"file contents";

struct Setup {
    server: Server,
    main: Client,
    limited: Client,
}

/// `bkt` and `own` hold the object `key` and an unfinished upload of `big`.
async fn setup() -> Option<(Setup, String, String)> {
    let (server, main) = start_limited().await?;
    main.create_bucket().bucket("own").send().await.unwrap();
    let mut uploads = Vec::new();
    for bucket in ["bkt", "own"] {
        put(&main, bucket, "key").await;
        uploads.push(create_upload(&main, bucket, "big").await);
        upload_part(&main, bucket, "big", uploads.last().unwrap()).await;
    }
    let limited = client_as(&server.endpoint, LIMITED, SECRET);
    let own = uploads.pop().unwrap();
    let foreign = uploads.pop().unwrap();
    Some((Setup { server, main, limited }, own, foreign))
}

async fn put(client: &Client, bucket: &str, key: &str) {
    let body = ByteStream::from_static(DATA);
    client
        .put_object()
        .bucket(bucket)
        .key(key)
        .body(body)
        .send()
        .await
        .unwrap();
}

async fn read(client: &Client, bucket: &str, key: &str) -> Vec<u8> {
    let out = client.get_object().bucket(bucket).key(key).send().await.unwrap();
    out.body.collect().await.unwrap().to_vec()
}

async fn create_upload(client: &Client, bucket: &str, key: &str) -> String {
    let out = client.create_multipart_upload().bucket(bucket).key(key).send().await;
    out.unwrap().upload_id.unwrap()
}

async fn upload_part(client: &Client, bucket: &str, key: &str, id: &str) -> String {
    let request = client.upload_part().bucket(bucket).key(key).upload_id(id);
    let out = request.part_number(1).body(ByteStream::from_static(DATA)).send().await;
    out.unwrap().e_tag.unwrap()
}

fn parts(e_tag: &str) -> CompletedMultipartUpload {
    let part = CompletedPart::builder().part_number(1).e_tag(e_tag).build();
    CompletedMultipartUpload::builder().parts(part).build()
}

/// `ok`, or the status and error code. Responses to HEAD have no code.
fn outcome<T, E: ProvideErrorMetadata>(result: Result<T, SdkError<E>>) -> String {
    match result {
        Ok(_) => "ok".to_owned(),
        Err(error) => {
            let status = error.raw_response().map_or(0, |r| r.status().as_u16());
            let code = error.as_service_error().and_then(|e| e.code()).unwrap_or("");
            format!("{status} {code}").trim_end().to_owned()
        }
    }
}

const DENIED: &str = "403 AccessDenied";

/// Every operation that names one bucket, with the outcome of each. `upload` is
/// an unfinished upload of `big` there, with one part.
async fn every_operation(client: &Client, bucket: &str, upload: &str) -> Vec<(&'static str, String)> {
    let mut all = Vec::new();
    macro_rules! run {
        ($name:literal, $request:expr) => {
            all.push(($name, outcome($request.send().await)))
        };
    }
    run!("HeadBucket", client.head_bucket().bucket(bucket));
    run!("GetBucketLocation", client.get_bucket_location().bucket(bucket));
    run!("GetBucketVersioning", client.get_bucket_versioning().bucket(bucket));
    let body = ByteStream::from_static(DATA);
    run!("PutObject", client.put_object().bucket(bucket).key("new").body(body));
    run!("GetObject", client.get_object().bucket(bucket).key("key"));
    run!("HeadObject", client.head_object().bucket(bucket).key("key"));
    run!(
        "GetObjectTagging",
        client.get_object_tagging().bucket(bucket).key("key")
    );
    run!("ListObjects", client.list_objects().bucket(bucket));
    run!("ListObjectsV2", client.list_objects_v2().bucket(bucket));
    run!("ListMultipartUploads", client.list_multipart_uploads().bucket(bucket));
    run!(
        "ListParts",
        client.list_parts().bucket(bucket).key("big").upload_id(upload)
    );
    let body = ByteStream::from_static(DATA);
    let request = client.upload_part().bucket(bucket).key("big").upload_id(upload);
    run!("UploadPart", request.part_number(1).body(body));
    let e_tag = format!("\"{:x}\"", md5_of_data());
    let request = client
        .complete_multipart_upload()
        .bucket(bucket)
        .key("big")
        .upload_id(upload);
    run!("CompleteMultipartUpload", request.multipart_upload(parts(&e_tag)));
    let started = client
        .create_multipart_upload()
        .bucket(bucket)
        .key("other")
        .send()
        .await;
    let id = started
        .as_ref()
        .ok()
        .and_then(|o| o.upload_id())
        .unwrap_or(upload)
        .to_owned();
    all.push(("CreateMultipartUpload", outcome(started)));
    run!(
        "AbortMultipartUpload",
        client
            .abort_multipart_upload()
            .bucket(bucket)
            .key("other")
            .upload_id(id)
    );
    run!("DeleteObject", client.delete_object().bucket(bucket).key("new"));
    let object = ObjectIdentifier::builder().key("big").build().unwrap();
    let delete = Delete::builder().objects(object).build().unwrap();
    run!("DeleteObjects", client.delete_objects().bucket(bucket).delete(delete));
    all
}

/// The MD5 of [`DATA`], the ETag of every part and object written here.
fn md5_of_data() -> u128 {
    use s3s::crypto::{Checksum as _, Md5};
    u128::from_be_bytes(Md5::checksum(DATA))
}

#[tokio::test(flavor = "multi_thread")]
async fn own_bucket_allows_every_object_operation() {
    let Some((s, upload, _)) = setup().await else { return };
    for (operation, outcome) in every_operation(&s.limited, "own", &upload).await {
        assert_eq!(outcome, "ok", "{operation}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn other_buckets_deny_every_operation_whether_they_exist_or_not() {
    let Some((s, _, upload)) = setup().await else { return };
    for bucket in ["bkt", "ghost"] {
        for (operation, outcome) in every_operation(&s.limited, bucket, &upload).await {
            // A response to HEAD has no body to carry the code.
            let expected = if operation.starts_with("Head") { "403" } else { DENIED };
            assert!(
                outcome == expected || outcome == DENIED,
                "{operation} in {bucket}: {outcome}"
            );
        }
    }
    // Nothing has changed.
    assert_eq!(read(&s.main, "bkt", "key").await, DATA);
    assert_eq!(
        code(s.main.head_object().bucket("bkt").key("new").send().await),
        "NotFound"
    );
    let kept = s.main.list_parts().bucket("bkt").key("big").upload_id(&upload);
    assert_eq!(kept.send().await.unwrap().parts().len(), 1);
    let uploads = s.main.list_multipart_uploads().bucket("bkt").send().await.unwrap();
    assert_eq!(uploads.uploads().len(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn buckets_are_not_managed_by_a_limited_key() {
    let Some((s, _, _)) = setup().await else { return };
    // `own-2` is its own, but does not exist yet; `own` is empty enough to try.
    for bucket in ["own-2", "ghost", "bkt"] {
        let created = s.limited.create_bucket().bucket(bucket).send().await;
        assert_eq!(outcome(created), DENIED, "create {bucket}");
    }
    for bucket in ["own", "own-2", "bkt", "ghost"] {
        let deleted = s.limited.delete_bucket().bucket(bucket).send().await;
        assert_eq!(outcome(deleted), DENIED, "delete {bucket}");
    }
    assert_eq!(
        outcome(s.limited.head_bucket().bucket("own-2").send().await),
        "404 NotFound",
        "an own bucket that does not exist"
    );
    s.main.head_bucket().bucket("own").send().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn list_buckets_shows_only_own_buckets() {
    let Some((s, _, _)) = setup().await else { return };
    let names = async |client: &Client| -> Vec<String> {
        let out = client.list_buckets().send().await.unwrap();
        out.buckets().iter().map(|b| b.name().unwrap().to_owned()).collect()
    };
    assert_eq!(names(&s.limited).await, ["own"]);
    assert_eq!(names(&s.main).await, ["bkt", "own"]);
}

/// Operations the service does not implement are denied before that is found out.
#[tokio::test(flavor = "multi_thread")]
async fn operations_that_are_not_listed_are_denied() {
    let Some((s, _, _)) = setup().await else { return };
    let acl = s.limited.get_object_acl().bucket("own").key("key");
    assert_eq!(outcome(acl.send().await), DENIED);
    let policy = s.limited.get_bucket_policy().bucket("own");
    assert_eq!(outcome(policy.send().await), DENIED);
    let versions = s.limited.list_object_versions().bucket("own");
    assert_eq!(outcome(versions.send().await), DENIED);
    let tags = s.limited.delete_object_tagging().bucket("own").key("key");
    assert_eq!(outcome(tags.send().await), DENIED);
}

#[tokio::test(flavor = "multi_thread")]
async fn copying_needs_both_the_source_and_the_destination() {
    let Some((s, upload, foreign_upload)) = setup().await else {
        return;
    };
    let cases = [
        ("own/key", "own", "ok"),
        ("bkt/key", "own", DENIED),
        ("own/key", "bkt", DENIED),
        ("bkt/key", "bkt", DENIED),
        ("ghost/key", "own", DENIED),
        ("own/key", "ghost", DENIED),
        ("/bkt/key", "own", DENIED),
        ("bkt%2Fkey", "own", DENIED),
        ("bkt/missing", "own", DENIED),
    ];
    for (source, bucket, expected) in cases {
        let copy = s.limited.copy_object().bucket(bucket).key("copy").copy_source(source);
        assert_eq!(outcome(copy.send().await), expected, "{source} -> {bucket}");

        let id = if bucket == "own" { &upload } else { &foreign_upload };
        let part = s.limited.upload_part_copy().bucket(bucket).key("big").upload_id(id);
        let part = part.part_number(2).copy_source(source);
        assert_eq!(outcome(part.send().await), expected, "part {source} -> {bucket}");
    }
    assert_eq!(read(&s.limited, "own", "copy").await, DATA);
    assert_eq!(
        code(s.main.head_object().bucket("bkt").key("copy").send().await),
        "NotFound"
    );
    let parts = s.main.list_parts().bucket("bkt").key("big").upload_id(&foreign_upload);
    assert_eq!(parts.send().await.unwrap().parts().len(), 1);

    // The main key still copies between any buckets.
    let copy = s
        .main
        .copy_object()
        .bucket("own")
        .key("from-bkt")
        .copy_source("bkt/key");
    copy.send().await.unwrap();
}

/// The id of an upload in another bucket, used with an own bucket.
#[tokio::test(flavor = "multi_thread")]
async fn foreign_upload_id_gives_nothing() {
    let Some((s, _, foreign)) = setup().await else { return };
    let e_tag = format!("\"{:x}\"", md5_of_data());
    let limited = &s.limited;
    let list = limited.list_parts().bucket("own").key("big").upload_id(&foreign);
    assert_eq!(outcome(list.send().await), "404 NoSuchUpload");
    let part = limited.upload_part().bucket("own").key("big").upload_id(&foreign);
    let part = part.part_number(1).body(ByteStream::from_static(b"intruder"));
    assert_eq!(outcome(part.send().await), "404 NoSuchUpload");
    let part = limited.upload_part_copy().bucket("own").key("big").upload_id(&foreign);
    let part = part.part_number(1).copy_source("own/key");
    assert_eq!(outcome(part.send().await), "404 NoSuchUpload");
    let complete = limited
        .complete_multipart_upload()
        .bucket("own")
        .key("big")
        .upload_id(&foreign);
    assert_eq!(
        outcome(complete.multipart_upload(parts(&e_tag)).send().await),
        "404 NoSuchUpload"
    );
    let abort = limited
        .abort_multipart_upload()
        .bucket("own")
        .key("big")
        .upload_id(&foreign);
    assert_eq!(outcome(abort.send().await), "404 NoSuchUpload");

    let complete = s
        .main
        .complete_multipart_upload()
        .bucket("bkt")
        .key("big")
        .upload_id(&foreign);
    complete.multipart_upload(parts(&e_tag)).send().await.unwrap();
    assert_eq!(read(&s.main, "bkt", "big").await, DATA);
}

fn expires() -> PresigningConfig {
    PresigningConfig::expires_in(Duration::from_secs(60)).unwrap()
}

/// Sends a presigned request over plain HTTP and returns the whole response.
async fn send(endpoint: &str, request: &PresignedRequest, body: &[u8]) -> String {
    let address = endpoint.trim_start_matches("http://");
    let path = request.uri().strip_prefix(endpoint).unwrap();
    let mut head = format!(
        "{} {path} HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\n",
        request.method()
    );
    for (name, value) in request.headers() {
        head.push_str(&format!("{name}: {value}\r\n"));
    }
    head.push_str("\r\n");
    let mut socket = tokio::net::TcpStream::connect(address).await.unwrap();
    socket.write_all(head.as_bytes()).await.unwrap();
    // A rejected request may be answered without its body being read.
    let _ = socket.write_all(body).await;
    let mut response = Vec::new();
    let _ = socket.read_to_end(&mut response).await;
    String::from_utf8_lossy(&response).into_owned()
}

#[tokio::test(flavor = "multi_thread")]
async fn presigned_urls_allow_what_their_key_may_do() {
    let Some((s, _, _)) = setup().await else { return };
    for (bucket, status) in [("own", "200"), ("bkt", "403"), ("ghost", "403")] {
        let put = s.limited.put_object().bucket(bucket).key("presigned");
        let put = put
            .content_length(DATA.len() as i64)
            .presigned(expires())
            .await
            .unwrap();
        let response = send(&s.server.endpoint, &put, DATA).await;
        assert!(
            response.starts_with(&format!("HTTP/1.1 {status}")),
            "PUT {bucket}: {response}"
        );

        let get = s.limited.get_object().bucket(bucket).key("key");
        let get = get.presigned(expires()).await.unwrap();
        let response = send(&s.server.endpoint, &get, b"").await;
        assert!(
            response.starts_with(&format!("HTTP/1.1 {status}")),
            "GET {bucket}: {response}"
        );
        if status == "200" {
            assert!(response.ends_with("file contents"), "{response}");
        } else {
            assert!(response.contains("<Code>AccessDenied</Code>"), "{response}");
        }
    }
    assert_eq!(read(&s.main, "own", "presigned").await, DATA);
    assert_eq!(
        code(s.main.head_object().bucket("bkt").key("presigned").send().await),
        "NotFound"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn each_key_signs_with_its_own_secret() {
    let Some((s, _, _)) = setup().await else { return };
    let wrong = client_as(&s.server.endpoint, LIMITED, "wrong");
    assert_eq!(code(wrong.list_buckets().send().await), "SignatureDoesNotMatch");
    let unknown = client_as(&s.server.endpoint, "unknown", SECRET);
    assert!(unknown.list_buckets().send().await.is_err());
}
