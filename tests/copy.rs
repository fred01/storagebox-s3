//! Assembly and copying with and without `copy-data` on the SFTP server.
//! Run with `scripts/integration-test.sh`; without it the tests are skipped.

mod common;

use aws_sdk_s3::Client;
use aws_sdk_s3::primitives::ByteStream;
use aws_sdk_s3::types::{CompletedMultipartUpload, CompletedPart, MetadataDirective};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use common::{Server, code, get, put, start, start_as};
use sha2::{Digest as _, Sha256};

/// Larger than one `copy-data` request, so that offsets between requests matter.
const BIG: usize = 17 * 1024 * 1024 + 5;
const MIN_PART: usize = 5 * 1024 * 1024;

fn pattern(len: usize, seed: u8) -> Vec<u8> {
    (0..len).map(|i| (i % 251) as u8 ^ seed).collect()
}

async fn create(client: &Client, key: &str) -> String {
    let out = client.create_multipart_upload().bucket("bkt").key(key).send().await;
    out.unwrap().upload_id.unwrap()
}

async fn upload(client: &Client, key: &str, id: &str, number: i32, data: &[u8]) -> CompletedPart {
    let out = client
        .upload_part()
        .bucket("bkt")
        .key(key)
        .upload_id(id)
        .part_number(number)
        .body(ByteStream::from(data.to_vec()))
        .send()
        .await
        .unwrap();
    CompletedPart::builder()
        .part_number(number)
        .set_e_tag(out.e_tag)
        .build()
}

async fn copy_part(client: &Client, key: &str, id: &str, number: i32, range: Option<String>) -> CompletedPart {
    let out = client
        .upload_part_copy()
        .bucket("bkt")
        .key(key)
        .upload_id(id)
        .part_number(number)
        .copy_source("bkt/source")
        .set_copy_source_range(range)
        .send()
        .await
        .unwrap();
    CompletedPart::builder()
        .part_number(number)
        .set_e_tag(out.copy_part_result.unwrap().e_tag)
        .build()
}

async fn complete(client: &Client, key: &str, id: &str, parts: Vec<CompletedPart>) -> String {
    let out = client
        .complete_multipart_upload()
        .bucket("bkt")
        .key(key)
        .upload_id(id)
        .multipart_upload(CompletedMultipartUpload::builder().set_parts(Some(parts)).build())
        .send()
        .await
        .unwrap();
    out.e_tag.unwrap()
}

async fn assert_no_temporary_files(server: &Server) {
    let conn = server.store.conn().await.unwrap();
    let tmp = server.store.read_dir(&conn, &server.store.path("tmp")).await.unwrap();
    assert!(tmp.is_empty(), "{tmp:?}");
}

/// Runs every operation that can be done on the server and checks the contents.
/// `copied` turns the size of the data into the expected growth of the counter.
async fn assemble_and_copy(server: &Server, client: &Client, copied: fn(u64) -> u64) {
    let mut expected = 0;
    let mut check = |size: usize| {
        expected += copied(size as u64);
        assert_eq!(server.store.server_copied(), expected);
    };

    let parts = [pattern(BIG, 1), pattern(MIN_PART + 3, 2), pattern(11, 3)];
    let id = create(client, "source").await;
    let mut completed = Vec::new();
    for (i, data) in parts.iter().enumerate() {
        completed.push(upload(client, "source", &id, i as i32 + 1, data).await);
    }
    let etag = complete(client, "source", &id, completed).await;
    let source = parts.concat();
    assert!(etag.ends_with("-3\""), "{etag}");
    assert!(get(client, "source").await == source);
    check(source.len());

    // A source with a multipart ETag, which is not an MD5 of the data.
    let out = client
        .copy_object()
        .bucket("bkt")
        .key("copy")
        .copy_source("bkt/source")
        .metadata_directive(MetadataDirective::Replace)
        .content_type("a/b")
        .send()
        .await
        .unwrap();
    let copy_etag = out.copy_object_result.unwrap().e_tag.unwrap();
    // The server keeps the ETag of the source, the service computes the MD5 anew.
    assert_eq!(copy_etag == etag, copied(1) == 1, "{copy_etag}");
    assert!(get(client, "copy").await == source);
    let head = client.head_object().bucket("bkt").key("copy").send().await.unwrap();
    assert_eq!(
        (head.content_type(), head.e_tag()),
        (Some("a/b"), Some(copy_etag.as_str()))
    );
    check(source.len());

    // Parts copied from ranges, one of them longer than a request.
    let ranges = [(3, BIG + 3), (7, 7 + MIN_PART), (source.len() - 100, source.len())];
    let id = create(client, "ranges").await;
    let mut completed = Vec::new();
    let mut joined = Vec::new();
    for (i, (from, to)) in ranges.into_iter().enumerate() {
        let range = format!("bytes={from}-{}", to - 1);
        completed.push(copy_part(client, "ranges", &id, i as i32 + 1, Some(range)).await);
        joined.extend_from_slice(&source[from..to]);
        check(to - from);
    }
    let etag = complete(client, "ranges", &id, completed).await;
    assert!(etag.ends_with("-3\""), "{etag}");
    assert!(get(client, "ranges").await == joined);
    check(joined.len());

    // Empty objects and parts: for `copy-data` a zero length means "up to the end".
    put(client, "empty", b"").await;
    client
        .copy_object()
        .bucket("bkt")
        .key("empty-copy")
        .copy_source("bkt/empty")
        .send()
        .await
        .unwrap();
    assert!(get(client, "empty-copy").await.is_empty());
    let id = create(client, "empty-parts").await;
    let part = upload(client, "empty-parts", &id, 1, b"").await;
    complete(client, "empty-parts", &id, vec![part]).await;
    assert!(get(client, "empty-parts").await.is_empty());

    assert_no_temporary_files(server).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn server_with_copy_data() {
    let Some((server, client)) = start().await else { return };
    assemble_and_copy(&server, &client, |size| size).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn server_without_copy_data() {
    let Some((server, client)) = start_as("plain").await else {
        return;
    };
    assemble_and_copy(&server, &client, |_| 0).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn full_object_checksum_is_verified_by_the_service() {
    let Some((server, client)) = start().await else { return };
    let data = pattern(MIN_PART + 11, 4);
    for (checksum, result) in [(Sha256::digest(b"other"), "BadDigest"), (Sha256::digest(&data), "")] {
        let id = create(&client, "k").await;
        let parts = vec![
            upload(&client, "k", &id, 1, &data[..MIN_PART]).await,
            upload(&client, "k", &id, 2, &data[MIN_PART..]).await,
        ];
        let out = client
            .complete_multipart_upload()
            .bucket("bkt")
            .key("k")
            .upload_id(&id)
            .checksum_sha256(BASE64.encode(checksum))
            .multipart_upload(CompletedMultipartUpload::builder().set_parts(Some(parts)).build())
            .send()
            .await;
        if result.is_empty() {
            out.unwrap();
        } else {
            assert_eq!(code(out), result);
        }
    }
    assert!(get(&client, "k").await == data);
    assert_eq!(server.store.server_copied(), 0);
}

/// More copies than the server allows sessions on a connection (10).
#[tokio::test(flavor = "multi_thread")]
async fn many_copies_at_once_and_in_a_row() {
    let Some((server, client)) = start().await else { return };
    let data = pattern(100_000, 5);
    put(&client, "source", &data).await;
    let copy = |i: usize| {
        client
            .copy_object()
            .bucket("bkt")
            .key(format!("copy-{i}"))
            .copy_source("bkt/source")
            .send()
    };
    for result in futures::future::join_all((0..60).map(copy)).await {
        result.unwrap();
    }
    for i in 60..100 {
        copy(i).await.unwrap();
    }
    assert!(get(&client, "copy-59").await == data);
    assert_eq!(server.store.server_copied(), 100 * data.len() as u64);
}
