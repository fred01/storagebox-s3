//! Shared by integration tests: the service over a real SFTP server and an SDK client.
//! Each test file takes what it needs, so some of the code is unused in it.
#![allow(dead_code)]

use std::sync::Arc;

use aws_sdk_s3::Client;
use aws_sdk_s3::config::{BehaviorVersion, Credentials, Region};
use aws_sdk_s3::error::{ProvideErrorMetadata, SdkError};
use aws_sdk_s3::primitives::ByteStream;
use storagebox_s3::access::Keys;
use storagebox_s3::sftp::{Pool, SftpConfig};
use storagebox_s3::store::Store;

pub const ACCESS: &str = "test-access";
pub const SECRET: &str = "test-secret";

/// A key limited to the buckets `own` and `own-2`; its secret is [`SECRET`] too.
pub const LIMITED: &str = "limited-access";

pub struct Server {
    pub endpoint: String,
    pub store: Arc<Store>,
}

pub fn client_with(endpoint: &str, secret: &str) -> Client {
    client_as(endpoint, ACCESS, secret)
}

pub fn client_as(endpoint: &str, access: &str, secret: &str) -> Client {
    let config = aws_sdk_s3::Config::builder()
        .behavior_version(BehaviorVersion::latest())
        .region(Region::new("us-east-1"))
        .endpoint_url(endpoint)
        .credentials_provider(Credentials::new(access, secret, None, None, "test"))
        .force_path_style(true)
        .build();
    Client::from_conf(config)
}

/// A separate SFTP root for each test; `None` outside the script.
pub async fn start() -> Option<(Server, Client)> {
    start_as("test").await
}

/// `test` has a server with `copy-data`, `plain` has one without it.
pub async fn start_as(user: &str) -> Option<(Server, Client)> {
    start_server(user, Keys::new(ACCESS, SECRET)).await
}

/// The main key pair and the [`LIMITED`] one.
pub async fn start_limited() -> Option<(Server, Client)> {
    let mut keys = Keys::new(ACCESS, SECRET);
    keys.add_limited(&format!("{LIMITED} {SECRET} own,own-2")).unwrap();
    start_server("test", keys).await
}

async fn start_server(user: &str, keys: Keys) -> Option<(Server, Client)> {
    let Ok(host) = std::env::var("TEST_SFTP_HOST") else {
        assert!(std::env::var_os("CI").is_none(), "tests must not be skipped in CI");
        eprintln!("TEST_SFTP_HOST is not set, test skipped");
        return None;
    };
    let var = |name: &str| std::env::var(name).unwrap();
    let pool = Pool::new(SftpConfig {
        host,
        port: var("TEST_SFTP_PORT").parse().unwrap(),
        user: user.into(),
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
        storagebox_s3::server::serve(listener, served, keys, std::future::pending())
            .await
            .unwrap();
    });
    let client = client_with(&endpoint, SECRET);
    client.create_bucket().bucket("bkt").send().await.unwrap();
    Some((Server { endpoint, store }, client))
}

pub fn code<T: std::fmt::Debug, E: ProvideErrorMetadata + std::fmt::Debug, R: std::fmt::Debug>(
    result: Result<T, SdkError<E, R>>,
) -> String {
    let error = result.expect_err("expected an error");
    match error.as_service_error().and_then(|e| e.code()) {
        Some(code) => code.to_owned(),
        None => format!("{error:?}"),
    }
}

pub async fn put(client: &Client, key: &str, data: &[u8]) {
    client
        .put_object()
        .bucket("bkt")
        .key(key)
        .body(ByteStream::from(data.to_vec()))
        .send()
        .await
        .unwrap();
}

pub async fn get(client: &Client, key: &str) -> Vec<u8> {
    let out = client.get_object().bucket("bkt").key(key).send().await.unwrap();
    out.body.collect().await.unwrap().to_vec()
}
