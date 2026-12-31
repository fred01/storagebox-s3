# storagebox-s3

S3-compatible API for [Hetzner Storage Box](https://www.hetzner.com/storage/storage-box/) over SFTP. The S3 protocol comes from [`s3s`](https://github.com/Nugine/s3s).

```
S3 client ──HTTP/SigV4──▶ storagebox-s3 ──SFTP──▶ Storage Box
```

## Running

1. Enable **SSH support** (port 23) for the Storage Box in the Hetzner console.
2. Create `.env` from the example and fill it in:

   ```sh
   cp .env.example .env && chmod 600 .env
   openssl rand -hex 24   # S3_SECRET_KEY
   ssh-keyscan -p 23 -t ed25519 uXXXXXX.your-storagebox.de | ssh-keygen -lf -   # SFTP_HOST_FINGERPRINT
   ```

3. `docker compose up -d --build`

The service listens on `127.0.0.1:8014`. For outside access put a reverse proxy with TLS in front of it: the proxy must pass `Host` unchanged (it is part of the signature) and must not limit the request body size.

```sh
export AWS_ACCESS_KEY_ID=my-access-key AWS_SECRET_ACCESS_KEY=... AWS_DEFAULT_REGION=us-east-1
aws --endpoint-url http://127.0.0.1:8014 s3 mb s3://my-bucket
aws --endpoint-url http://127.0.0.1:8014 s3 cp file.tar.gz s3://my-bucket/path/file.tar.gz
```

Clients must use **path-style** addressing (`endpoint/bucket/key`); virtual-hosted-style is not supported.

CI publishes an image after every change in `main`: `ghcr.io/fred01/storagebox-s3:<run number>`.

## systemd

Without Docker: a static binary for ARM64 (`aarch64-unknown-linux-musl`) is in the [releases](https://github.com/fred01/storagebox-s3/releases).

```sh
sha256sum -c storagebox-s3-aarch64-unknown-linux-musl.sha256
sudo install -m 755 storagebox-s3-aarch64-unknown-linux-musl /usr/local/bin/storagebox-s3
sudo install -d -m 700 /etc/storagebox-s3
openssl rand -hex 24 | sudo tee /etc/storagebox-s3/s3_secret_key >/dev/null
sudo install -m 600 sftp_key /etc/storagebox-s3/sftp_key   # without a passphrase
sudo chmod 600 /etc/storagebox-s3/s3_secret_key /etc/storagebox-s3/sftp_key
sudo cp contrib/storagebox-s3.service /etc/systemd/system/   # and fill in your SFTP_*
sudo systemctl daemon-reload && sudo systemctl enable --now storagebox-s3
```

Secrets can be given as a value or as a file: `S3_SECRET_KEY` / `S3_SECRET_KEY_FILE`, `SFTP_PASSWORD` / `SFTP_PASSWORD_FILE`; the SFTP key only as `SFTP_KEY_FILE`. The service listens on `127.0.0.1`, TLS is the job of a reverse proxy.

## Supported

- Buckets: list, create, head, delete, location.
- Objects: put, get (including `Range`), head, delete, delete-objects, copy.
- ListObjects v1 and v2: prefix, delimiter, pagination, `encoding-type=url`.
- Multipart upload, including upload-part-copy.
- SigV4 with a single key pair, presigned URLs. No anonymous access.
- `Content-MD5` and `x-amz-checksum-*` (CRC32, CRC32C, CRC64NVME, SHA1, SHA256).
- `If-Match` / `If-None-Match`.

No versioning, ACLs, policies, lifecycle or server-side encryption. Tags are not stored (a request for object tags returns an empty list).

## Limitations

- **A single instance** of the service per `SFTP_ROOT` directory: write consistency relies on an in-memory lock. On Kubernetes use `replicas: 1` and `strategy: {type: Recreate}`, since `RollingUpdate` runs two instances for a while.
- If the connection breaks during an overwrite, the object may lose its metadata: it is readable, but without `Content-Type`, custom headers and checksums, and its ETag ends in `-ext`. Repeat the write.
- **Multipart assembly and copying** are done by the SFTP server with the [`copy-data`](https://github.com/openssh/openssh-portable/blob/master/PROTOCOL) extension, without moving the data through the service. If the server does not have it or a copy fails, the service reads the data and writes it again: run it close to the Storage Box. A multipart upload completed with a checksum of the whole object always takes that way. Either way a second copy of the object needs room.
- After a copy made by the server, `CopyObject` keeps the ETag of the source (so a copy of a multipart object has a multipart ETag), and `UploadPartCopy` of anything but a whole object with an MD5 ETag returns an ETag that is not the MD5 of the part.
- A key segment between `/` is at most 255 bytes after encoding (253 for directories).
- Listing walks directories over SFTP and reads the ETag of every object separately: it is slow on large flat directories.
- A Storage Box is RAID on a single server, not replicated storage. Keep irreplaceable data somewhere else too.

## Data layout

```
<SFTP_ROOT>/buckets/<bucket>/...   object contents
<SFTP_ROOT>/meta/<bucket>/...      ETag and headers (JSON)
<SFTP_ROOT>/uploads/               unfinished multipart uploads (removed after 7 days)
<SFTP_ROOT>/tmp/                   partially written files (removed after a day)
```

Object files are stored as they are and can be read with any SFTP client. Directory names get the suffix `~d` (the keys `a` and `a/b` must coexist), and `~` in names is written as `~7E`.

## Development

```sh
scripts/cargo.sh build          # cargo in a container, no Rust needed on the host
scripts/integration-test.sh     # all tests against OpenSSH SFTP in a container
```

To release, set the version in `Cargo.toml`, then push the tag `vX.Y.Z` with the same number.

## Alternative

`rclone serve s3` over an SFTP remote offers similar access without a dedicated service.
