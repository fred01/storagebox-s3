//! Presigned URLs: a client without keys gets a link and uses it over plain HTTP.

mod common;

use std::time::Duration;

use aws_sdk_s3::presigning::{PresignedRequest, PresigningConfig};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use common::{code, get, put, start};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

const BODY: &[u8] = b"file contents";
const TYPE: &str = "application/gzip";
const DISPOSITION: &str = "attachment; filename=\"build.tar.gz\"";

type Headers = Vec<(String, String)>;

struct Response {
    status: u16,
    head: String,
    body: Vec<u8>,
}

impl Response {
    fn header(&self, name: &str) -> Option<&str> {
        self.head
            .lines()
            .filter_map(|l| l.split_once(": "))
            .find(|(n, _)| n.eq_ignore_ascii_case(name))
            .map(|h| h.1)
    }
}

/// Headers are sent exactly as given: the client adds and fixes nothing.
async fn open(endpoint: &str, method: &str, url: &str, headers: &Headers) -> TcpStream {
    let address = endpoint.trim_start_matches("http://");
    let path = url.strip_prefix(endpoint).unwrap();
    let mut request = format!("{method} {path} HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\n");
    for (name, value) in headers {
        request.push_str(&format!("{name}: {value}\r\n"));
    }
    request.push_str("\r\n");
    let mut socket = TcpStream::connect(address).await.unwrap();
    socket.write_all(request.as_bytes()).await.unwrap();
    socket
}

async fn finish(mut socket: TcpStream) -> Response {
    let mut raw = Vec::new();
    // Having rejected a request, the server may close the connection without reading the body.
    let read = tokio::time::timeout(Duration::from_secs(30), socket.read_to_end(&mut raw))
        .await
        .unwrap();
    let end = raw
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .unwrap_or_else(|| panic!("no response: {read:?}"));
    let head = String::from_utf8_lossy(&raw[..end]).into_owned();
    let status = head.split(' ').nth(1).unwrap().parse().unwrap();
    Response {
        status,
        head,
        body: raw[end + 4..].to_vec(),
    }
}

async fn send(endpoint: &str, method: &str, url: &str, headers: &Headers, body: &[u8]) -> Response {
    let mut socket = open(endpoint, method, url, headers).await;
    let _ = socket.write_all(body).await;
    finish(socket).await
}

fn headers_of(request: &PresignedRequest) -> Headers {
    request.headers().map(|(n, v)| (n.to_owned(), v.to_owned())).collect()
}

fn with(headers: &Headers, name: &str, value: Option<&str>) -> Headers {
    let mut out: Headers = headers.iter().filter(|h| h.0 != name).cloned().collect();
    assert_eq!(out.len() + 1, headers.len(), "no header {name}");
    if let Some(value) = value {
        out.push((name.to_owned(), value.to_owned()));
    }
    out
}

fn expires(seconds: u64) -> PresigningConfig {
    PresigningConfig::expires_in(Duration::from_secs(seconds)).unwrap()
}

async fn presigned_put(client: &aws_sdk_s3::Client, key: &str, seconds: u64) -> PresignedRequest {
    client
        .put_object()
        .bucket("bkt")
        .key(key)
        .content_length(BODY.len() as i64)
        .content_type(TYPE)
        .content_disposition(DISPOSITION)
        .if_none_match("*")
        .checksum_sha256(BASE64.encode(Sha256::digest(BODY)))
        .presigned(expires(seconds))
        .await
        .unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn presigned_put_accepts_only_what_was_signed() {
    let Some((server, client)) = start().await else { return };
    let url = presigned_put(&client, "up", 60).await;
    let headers = headers_of(&url);

    // All of these must be signed, not merely sent.
    let signed = url
        .uri()
        .split('&')
        .find_map(|p| p.strip_prefix("X-Amz-SignedHeaders="))
        .unwrap();
    let signed: Vec<&str> = signed.split("%3B").collect();
    for name in [
        "content-length",
        "content-type",
        "content-disposition",
        "if-none-match",
        "x-amz-checksum-sha256",
    ] {
        assert!(signed.contains(&name), "{name} is not signed: {signed:?}");
    }

    let other_sum = BASE64.encode(Sha256::digest(b"something else"));
    let shorter = (BODY.len() - 1).to_string();
    let tampered = [
        ("content-length", shorter.as_str(), &BODY[..BODY.len() - 1]),
        ("content-type", "text/html", BODY),
        ("content-disposition", "inline", BODY),
        ("if-none-match", "\"abc\"", BODY),
        ("x-amz-checksum-sha256", other_sum.as_str(), BODY),
    ];
    for (name, value, body) in tampered {
        let response = send(
            &server.endpoint,
            "PUT",
            url.uri(),
            &with(&headers, name, Some(value)),
            body,
        )
        .await;
        assert_eq!(response.status, 403, "changed {name}: {}", response.head);
        // Without Content-Length the request has no body.
        let body = if name == "content-length" { &b""[..] } else { body };
        let response = send(&server.endpoint, "PUT", url.uri(), &with(&headers, name, None), body).await;
        assert!(
            matches!(response.status, 403 | 411),
            "without {name}: {}",
            response.head
        );
    }

    let mut corrupted = BODY.to_vec();
    corrupted[0] ^= 1;
    let response = send(&server.endpoint, "PUT", url.uri(), &headers, &corrupted).await;
    assert_eq!(response.status, 400, "{}", response.head);
    assert!(String::from_utf8_lossy(&response.body).contains("<Code>BadDigest</Code>"));

    // A header that is not signed cannot copy another object into the key.
    put(&client, "private", b"not yours").await;
    let mut added = headers.clone();
    added.push(("x-amz-copy-source".into(), "bkt/private".into()));
    let response = send(&server.endpoint, "PUT", url.uri(), &added, BODY).await;
    assert_eq!(response.status, 403, "unsigned x-amz-copy-source: {}", response.head);

    // No rejected request created anything.
    assert_eq!(
        code(client.head_object().bucket("bkt").key("up").send().await),
        "NotFound"
    );

    let response = send(&server.endpoint, "PUT", url.uri(), &headers, BODY).await;
    assert_eq!(response.status, 200, "{}", response.head);
    let response = send(&server.endpoint, "PUT", url.uri(), &headers, BODY).await;
    assert_eq!(response.status, 412, "second upload: {}", response.head);
    assert_eq!(get(&client, "up").await, BODY);

    let download = client
        .get_object()
        .bucket("bkt")
        .key("up")
        .presigned(expires(60))
        .await
        .unwrap();
    let response = send(&server.endpoint, "GET", download.uri(), &Headers::new(), b"").await;
    assert_eq!((response.status, response.body.as_slice()), (200, BODY));
    assert_eq!(response.header("content-type"), Some(TYPE));
    assert_eq!(response.header("content-disposition"), Some(DISPOSITION));
}

#[tokio::test(flavor = "multi_thread")]
async fn upload_started_before_expiry_may_finish_after_it() {
    let Some((server, client)) = start().await else { return };
    let url = presigned_put(&client, "slow", 3).await;
    let headers = headers_of(&url);

    let mut socket = open(&server.endpoint, "PUT", url.uri(), &headers).await;
    socket.write_all(&BODY[..5]).await.unwrap();
    tokio::time::sleep(Duration::from_secs(5)).await;
    socket.write_all(&BODY[5..]).await.unwrap();
    let response = finish(socket).await;
    assert_eq!(response.status, 200, "{}", response.head);
    assert_eq!(get(&client, "slow").await, BODY);

    // And a new request with the same URL can no longer be started.
    let response = send(&server.endpoint, "PUT", url.uri(), &headers, BODY).await;
    assert_eq!(response.status, 403, "{}", response.head);
}

#[tokio::test(flavor = "multi_thread")]
async fn presigned_get_overrides_response_headers() {
    let Some((server, client)) = start().await else { return };
    let url = presigned_put(&client, "file", 60).await;
    assert_eq!(
        send(&server.endpoint, "PUT", url.uri(), &headers_of(&url), BODY)
            .await
            .status,
        200
    );

    let download = client
        .get_object()
        .bucket("bkt")
        .key("file")
        .response_content_disposition("attachment; filename=\"renamed.bin\"")
        .response_content_type("application/x-renamed")
        .presigned(expires(60))
        .await
        .unwrap();
    let response = send(&server.endpoint, "GET", download.uri(), &Headers::new(), b"").await;
    assert_eq!(response.status, 200, "{}", response.head);
    assert_eq!(
        response.header("content-disposition"),
        Some("attachment; filename=\"renamed.bin\"")
    );
    assert_eq!(response.header("content-type"), Some("application/x-renamed"));

    // The parameters are signed.
    let tampered = download.uri().replace("renamed.bin", "evil.html");
    assert_eq!(
        send(&server.endpoint, "GET", &tampered, &Headers::new(), b"")
            .await
            .status,
        403
    );
}
