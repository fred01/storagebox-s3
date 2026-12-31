#!/bin/sh
# All tests against a real OpenSSH SFTP server in a container.
# With cargo installed the tests run on the host, otherwise in a container too.
set -eu
cd "$(dirname "$0")/.."
name=sbs3-test-$$
docker build -q -t sbs3-test-sftp docker/test-sftp >/dev/null
docker network create "$name" >/dev/null
trap 'docker rm -f "$name" >/dev/null 2>&1; docker network rm "$name" >/dev/null' EXIT
docker run -d --name "$name" --network "$name" -p 127.0.0.1::22 sbs3-test-sftp >/dev/null
fingerprint=$(docker exec "$name" ssh-keygen -lf /etc/ssh/ssh_host_ed25519_key.pub | cut -d' ' -f2)
sleep 2

export TEST_SFTP_PASSWORD=test-password TEST_SFTP_FINGERPRINT="$fingerprint"
if command -v cargo >/dev/null; then
  port=$(docker port "$name" 22/tcp | head -n1 | cut -d: -f2)
  TEST_SFTP_HOST=127.0.0.1 TEST_SFTP_PORT="$port" cargo test "$@"
else
  docker run --rm --network "$name" -v "$PWD":/src -w /src \
    -v sbs3-cargo:/usr/local/cargo/registry -v sbs3-target:/target -e CARGO_TARGET_DIR=/target \
    -e TEST_SFTP_HOST="$name" -e TEST_SFTP_PORT=22 -e TEST_SFTP_PASSWORD -e TEST_SFTP_FINGERPRINT \
    rust:1-bookworm cargo test "$@"
fi
