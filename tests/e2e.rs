//! Сервис целиком: официальный AWS SDK → HTTP → настоящий SFTP-сервер.
//! Запускать через `scripts/integration-test.sh`; без него тесты пропускаются.

use std::sync::Arc;
use std::time::Duration;

use aws_sdk_s3::Client;
use aws_sdk_s3::config::{BehaviorVersion, Credentials, Region};
use aws_sdk_s3::error::{ProvideErrorMetadata, SdkError};
use aws_sdk_s3::presigning::PresigningConfig;
use aws_sdk_s3::primitives::ByteStream;
use aws_sdk_s3::types::{
    ChecksumAlgorithm, CompletedMultipartUpload, CompletedPart, Delete, EncodingType, ObjectIdentifier,
};
use storagebox_s3::sftp::{Pool, SftpConfig};
use storagebox_s3::store::Store;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const ACCESS: &str = "test-access";
const SECRET: &str = "test-secret";

struct Server {
    endpoint: String,
    store: Arc<Store>,
}

fn client_with(endpoint: &str, secret: &str) -> Client {
    let config = aws_sdk_s3::Config::builder()
        .behavior_version(BehaviorVersion::latest())
        .region(Region::new("us-east-1"))
        .endpoint_url(endpoint)
        .credentials_provider(Credentials::new(ACCESS, secret, None, None, "test"))
        .force_path_style(true)
        .build();
    Client::from_conf(config)
}

/// Отдельный корень на SFTP для каждого теста; `None` вне скрипта.
async fn start() -> Option<(Server, Client)> {
    let Ok(host) = std::env::var("TEST_SFTP_HOST") else {
        assert!(std::env::var_os("CI").is_none(), "в CI тесты не должны пропускаться");
        eprintln!("TEST_SFTP_HOST не задан, тест пропущен");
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
        connections: 3,
    });
    let store = Arc::new(Store::new(pool, &format!("it-{}", uuid::Uuid::new_v4())));
    store.init().await.unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let served = store.clone();
    tokio::spawn(async move {
        storagebox_s3::server::serve(listener, served, ACCESS, SECRET, std::future::pending())
            .await
            .unwrap();
    });
    let client = client_with(&endpoint, SECRET);
    client.create_bucket().bucket("bkt").send().await.unwrap();
    Some((Server { endpoint, store }, client))
}

fn code<T: std::fmt::Debug, E: ProvideErrorMetadata + std::fmt::Debug, R: std::fmt::Debug>(
    result: Result<T, SdkError<E, R>>,
) -> String {
    let error = result.expect_err("ожидалась ошибка");
    match error.as_service_error().and_then(|e| e.code()) {
        Some(code) => code.to_owned(),
        None => format!("{error:?}"),
    }
}

async fn put(client: &Client, key: &str, data: &[u8]) {
    client
        .put_object()
        .bucket("bkt")
        .key(key)
        .body(ByteStream::from(data.to_vec()))
        .send()
        .await
        .unwrap();
}

async fn get(client: &Client, key: &str) -> Vec<u8> {
    let out = client.get_object().bucket("bkt").key(key).send().await.unwrap();
    out.body.collect().await.unwrap().to_vec()
}

fn pattern(len: usize, seed: u8) -> Vec<u8> {
    (0..len).map(|i| (i % 251) as u8 ^ seed).collect()
}

/// Все ключи и общие префиксы, страницами по `page`.
async fn list(client: &Client, prefix: &str, delimiter: Option<&str>, page: i32) -> (Vec<String>, Vec<String>) {
    let (mut keys, mut prefixes, mut token) = (Vec::new(), Vec::new(), None);
    loop {
        let out = client
            .list_objects_v2()
            .bucket("bkt")
            .prefix(prefix)
            .set_delimiter(delimiter.map(str::to_owned))
            .max_keys(page)
            .set_continuation_token(token)
            .send()
            .await
            .unwrap();
        assert!(out.key_count().unwrap() <= page);
        keys.extend(out.contents().iter().map(|o| o.key().unwrap().to_owned()));
        prefixes.extend(out.common_prefixes().iter().map(|p| p.prefix().unwrap().to_owned()));
        if !out.is_truncated().unwrap() {
            return (keys, prefixes);
        }
        token = out.next_continuation_token().map(str::to_owned);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn authentication_is_required() {
    let Some((server, client)) = start().await else { return };
    let wrong = client_with(&server.endpoint, "wrong");
    assert_eq!(code(wrong.list_buckets().send().await), "SignatureDoesNotMatch");

    let address = server.endpoint.trim_start_matches("http://");
    let response = http_get(address, "/bkt").await;
    assert!(response.starts_with("HTTP/1.1 403"), "{response}");

    put(&client, "secret.txt", b"signed access").await;
    let presigned = client
        .get_object()
        .bucket("bkt")
        .key("secret.txt")
        .presigned(PresigningConfig::expires_in(Duration::from_secs(60)).unwrap())
        .await
        .unwrap();
    let path = presigned.uri().strip_prefix(&server.endpoint).unwrap();
    let response = http_get(address, path).await;
    assert!(
        response.starts_with("HTTP/1.1 200") && response.ends_with("signed access"),
        "{response}"
    );
}

async fn http_get(address: &str, path: &str) -> String {
    let mut socket = tokio::net::TcpStream::connect(address).await.unwrap();
    let request = format!("GET {path} HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\n\r\n");
    socket.write_all(request.as_bytes()).await.unwrap();
    let mut response = String::new();
    socket.read_to_string(&mut response).await.unwrap();
    response
}

#[tokio::test(flavor = "multi_thread")]
async fn object_round_trip() {
    let Some((_server, client)) = start().await else { return };
    let data = pattern(3 * 1024 * 1024 + 17, 1);
    let out = client
        .put_object()
        .bucket("bkt")
        .key("builds/app.bin")
        .content_type("application/x-test")
        .metadata("commit", "abc123")
        .checksum_algorithm(ChecksumAlgorithm::Sha256)
        .body(ByteStream::from(data.clone()))
        .send()
        .await
        .unwrap();
    let etag = out.e_tag().unwrap().to_owned();
    assert_eq!(etag.len(), 34, "ETag — это MD5 в кавычках");
    assert!(get(&client, "builds/app.bin").await == data);

    let head = client
        .head_object()
        .bucket("bkt")
        .key("builds/app.bin")
        .send()
        .await
        .unwrap();
    assert_eq!(head.content_length(), Some(data.len() as i64));
    assert_eq!(head.content_type(), Some("application/x-test"));
    assert_eq!(head.metadata().unwrap()["commit"], "abc123");
    assert_eq!(head.e_tag(), Some(etag.as_str()));

    for (range, expected) in [("bytes=10-19", &data[10..20]), ("bytes=-5", &data[data.len() - 5..])] {
        let out = client
            .get_object()
            .bucket("bkt")
            .key("builds/app.bin")
            .range(range)
            .send()
            .await
            .unwrap();
        assert_eq!(out.body.collect().await.unwrap().to_vec(), expected);
    }
    let beyond = client
        .get_object()
        .bucket("bkt")
        .key("builds/app.bin")
        .range("bytes=99999999-")
        .send()
        .await;
    assert_eq!(code(beyond), "InvalidRange");

    put(&client, "empty", b"").await;
    assert!(get(&client, "empty").await.is_empty());

    assert_eq!(
        code(client.get_object().bucket("bkt").key("nope").send().await),
        "NoSuchKey"
    );
    assert_eq!(
        code(client.get_object().bucket("nobucket").key("x").send().await),
        "NoSuchBucket"
    );
    let orphan = client
        .put_object()
        .bucket("nobucket")
        .key("x")
        .body(ByteStream::from_static(b"1"))
        .send()
        .await;
    assert_eq!(code(orphan), "NoSuchBucket");
}

#[tokio::test(flavor = "multi_thread")]
async fn bad_digest_and_preconditions_keep_the_old_object() {
    let Some((server, client)) = start().await else { return };
    put(&client, "k", b"original").await;

    let bad_md5 = client
        .put_object()
        .bucket("bkt")
        .key("k")
        .content_md5("AAAAAAAAAAAAAAAAAAAAAA==")
        .body(ByteStream::from_static(b"corrupted"))
        .send()
        .await;
    assert_eq!(code(bad_md5), "BadDigest");

    let exists = client
        .put_object()
        .bucket("bkt")
        .key("k")
        .if_none_match("*")
        .body(ByteStream::from_static(b"2"))
        .send()
        .await;
    assert_eq!(code(exists), "PreconditionFailed");
    let stale = client
        .put_object()
        .bucket("bkt")
        .key("k")
        .if_match("\"00\"")
        .body(ByteStream::from_static(b"3"))
        .send()
        .await;
    assert_eq!(code(stale), "PreconditionFailed");
    assert_eq!(get(&client, "k").await, b"original");

    // Отклонённые записи не оставляют временных файлов.
    let conn = server.store.conn().await.unwrap();
    assert!(
        server
            .store
            .read_dir(&conn, &server.store.path("tmp"))
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn keys_and_listing() {
    let Some((_server, client)) = start().await else { return };
    let mut expected: Vec<String> = [
        "a",
        "a/b",
        "a-b",
        "a/c/d",
        "b/",
        "b/one",
        "c~d",
        "dot/./x",
        "dot/../y",
        "sp ace+plus%25.txt",
        "ключ/файл",
    ]
    .map(str::to_owned)
    .to_vec();
    for key in &expected {
        put(&client, key, key.as_bytes()).await;
    }
    expected.sort();
    for key in &expected {
        assert_eq!(get(&client, key).await, key.as_bytes(), "{key}");
    }

    // Порядок и пагинация не зависят от размера страницы.
    for page in [1, 2, 3, 1000] {
        assert_eq!(list(&client, "", None, page).await.0, expected, "page={page}");
        let (keys, prefixes) = list(&client, "", Some("/"), page).await;
        assert_eq!(keys, ["a", "a-b", "c~d", "sp ace+plus%25.txt"], "page={page}");
        assert_eq!(prefixes, ["a/", "b/", "dot/", "ключ/"], "page={page}");
    }
    assert_eq!(
        list(&client, "a/", Some("/"), 1).await,
        (vec!["a/b".into()], vec!["a/c/".into()])
    );
    assert_eq!(list(&client, "a", None, 2).await.0, ["a", "a-b", "a/b", "a/c/d"]);
    assert_eq!(list(&client, "missing/", None, 10).await.0, Vec::<String>::new());
    assert_eq!(list(&client, "", Some("-"), 100).await.1, ["a-"]);

    let v1 = client
        .list_objects()
        .bucket("bkt")
        .delimiter("/")
        .max_keys(2)
        .send()
        .await
        .unwrap();
    assert_eq!(v1.next_marker(), Some("a-b"));
    let v1 = client
        .list_objects()
        .bucket("bkt")
        .delimiter("/")
        .marker("a/")
        .send()
        .await
        .unwrap();
    assert_eq!(v1.contents()[0].key(), Some("c~d"));

    let encoded = client
        .list_objects_v2()
        .bucket("bkt")
        .prefix("sp")
        .encoding_type(EncodingType::Url)
        .send()
        .await
        .unwrap();
    assert_eq!(encoded.contents()[0].key(), Some("sp%20ace%2Bplus%2525.txt"));
    assert!(encoded.contents()[0].e_tag().unwrap().len() == 34);

    let long = "x".repeat(300);
    let result = client
        .put_object()
        .bucket("bkt")
        .key(long)
        .body(ByteStream::from_static(b"1"))
        .send()
        .await;
    assert_eq!(code(result), "KeyTooLongError");
}

#[tokio::test(flavor = "multi_thread")]
async fn copy_delete_and_buckets() {
    let Some((_server, client)) = start().await else { return };
    put(&client, "dir/sub/one", b"1").await;
    client
        .copy_object()
        .bucket("bkt")
        .key("copy/two")
        .copy_source("bkt/dir/sub/one")
        .send()
        .await
        .unwrap();
    assert_eq!(get(&client, "copy/two").await, b"1");
    assert!(
        client
            .get_object_tagging()
            .bucket("bkt")
            .key("copy/two")
            .send()
            .await
            .unwrap()
            .tag_set()
            .is_empty()
    );
    assert!(
        client
            .get_bucket_versioning()
            .bucket("bkt")
            .send()
            .await
            .unwrap()
            .status()
            .is_none()
    );

    assert_eq!(
        code(client.delete_bucket().bucket("bkt").send().await),
        "BucketNotEmpty"
    );
    assert_eq!(
        code(client.create_bucket().bucket("bkt").send().await),
        "BucketAlreadyOwnedByYou"
    );

    client
        .delete_object()
        .bucket("bkt")
        .key("dir/sub/one")
        .send()
        .await
        .unwrap();
    client
        .delete_object()
        .bucket("bkt")
        .key("dir/sub/one")
        .send()
        .await
        .unwrap();
    assert_eq!(
        list(&client, "", Some("/"), 10).await.1,
        ["copy/"],
        "пустые каталоги не видны"
    );

    let objects = ["copy/two", "never/existed"].map(|k| ObjectIdentifier::builder().key(k).build().unwrap());
    let delete = Delete::builder().set_objects(Some(objects.to_vec())).build().unwrap();
    let out = client
        .delete_objects()
        .bucket("bkt")
        .delete(delete)
        .send()
        .await
        .unwrap();
    assert_eq!((out.deleted().len(), out.errors().len()), (2, 0));

    client.delete_bucket().bucket("bkt").send().await.unwrap();
    assert!(client.list_buckets().send().await.unwrap().buckets().is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn multipart_upload() {
    let Some((_server, client)) = start().await else { return };
    let parts = [
        pattern(5 * 1024 * 1024, 2),
        pattern(5 * 1024 * 1024 + 3, 3),
        pattern(11, 4),
    ];
    let create = client
        .create_multipart_upload()
        .bucket("bkt")
        .key("big/file")
        .content_type("a/b")
        .send()
        .await
        .unwrap();
    let id = create.upload_id().unwrap();

    let mut completed = Vec::new();
    for (i, data) in parts.iter().enumerate() {
        let number = i as i32 + 1;
        let out = client
            .upload_part()
            .bucket("bkt")
            .key("big/file")
            .upload_id(id)
            .part_number(number)
            .body(ByteStream::from(data.clone()))
            .send()
            .await
            .unwrap();
        completed.push(
            CompletedPart::builder()
                .part_number(number)
                .set_e_tag(out.e_tag)
                .build(),
        );
    }
    let listed = client
        .list_parts()
        .bucket("bkt")
        .key("big/file")
        .upload_id(id)
        .send()
        .await
        .unwrap();
    assert_eq!(listed.parts().len(), 3);
    let uploads = client.list_multipart_uploads().bucket("bkt").send().await.unwrap();
    assert_eq!(uploads.uploads().len(), 1);

    let upload = CompletedMultipartUpload::builder().set_parts(Some(completed)).build();
    let out = client
        .complete_multipart_upload()
        .bucket("bkt")
        .key("big/file")
        .upload_id(id)
        .multipart_upload(upload.clone())
        .send()
        .await
        .unwrap();
    assert!(out.e_tag().unwrap().ends_with("-3\""));
    assert!(get(&client, "big/file").await == parts.concat());
    let head = client.head_object().bucket("bkt").key("big/file").send().await.unwrap();
    assert_eq!((head.content_type(), head.e_tag()), (Some("a/b"), out.e_tag()));
    assert!(
        client
            .list_multipart_uploads()
            .bucket("bkt")
            .send()
            .await
            .unwrap()
            .uploads()
            .is_empty()
    );

    // Серверное копирование частями.
    let create = client
        .create_multipart_upload()
        .bucket("bkt")
        .key("big/copy")
        .send()
        .await
        .unwrap();
    let id = create.upload_id().unwrap();
    let part = client
        .upload_part_copy()
        .bucket("bkt")
        .key("big/copy")
        .upload_id(id)
        .part_number(1)
        .copy_source("bkt/big/file")
        .copy_source_range("bytes=100-199")
        .send()
        .await
        .unwrap();
    let etag = part.copy_part_result().unwrap().e_tag().unwrap();
    let done = CompletedPart::builder().part_number(1).e_tag(etag).build();
    client
        .complete_multipart_upload()
        .bucket("bkt")
        .key("big/copy")
        .upload_id(id)
        .multipart_upload(CompletedMultipartUpload::builder().parts(done).build())
        .send()
        .await
        .unwrap();
    assert_eq!(get(&client, "big/copy").await, &parts[0][100..200]);

    // Слишком маленькая часть и отмена.
    let create = client
        .create_multipart_upload()
        .bucket("bkt")
        .key("small")
        .send()
        .await
        .unwrap();
    let id = create.upload_id().unwrap();
    let mut completed = Vec::new();
    for number in 1..=2 {
        let out = client
            .upload_part()
            .bucket("bkt")
            .key("small")
            .upload_id(id)
            .part_number(number)
            .body(ByteStream::from_static(b"tiny"))
            .send()
            .await
            .unwrap();
        completed.push(
            CompletedPart::builder()
                .part_number(number)
                .set_e_tag(out.e_tag)
                .build(),
        );
    }
    let result = client
        .complete_multipart_upload()
        .bucket("bkt")
        .key("small")
        .upload_id(id)
        .multipart_upload(CompletedMultipartUpload::builder().set_parts(Some(completed)).build())
        .send()
        .await;
    assert_eq!(code(result), "EntityTooSmall");
    client
        .abort_multipart_upload()
        .bucket("bkt")
        .key("small")
        .upload_id(id)
        .send()
        .await
        .unwrap();
    let gone = client
        .list_parts()
        .bucket("bkt")
        .key("small")
        .upload_id(id)
        .send()
        .await;
    assert_eq!(code(gone), "NoSuchUpload");
}
