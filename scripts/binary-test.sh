#!/bin/sh
# Runs a built binary against SFTP in a container: secrets from files,
# write and read back with curl. Needs docker and curl.
set -eu
binary=$(realpath "$1")
cd "$(dirname "$0")/.."
name=sbs3-bin-$$
dir=$(mktemp -d)
pid=
cleanup() {
  [ -z "$pid" ] || kill "$pid" 2>/dev/null || true
  docker rm -f "$name" >/dev/null 2>&1 || true
  rm -rf "$dir"
}
trap cleanup EXIT

"$binary" --version
docker build -q -t sbs3-test-sftp docker/test-sftp >/dev/null
docker run -d --name "$name" -p 127.0.0.1::22 sbs3-test-sftp >/dev/null
fingerprint=$(docker exec "$name" ssh-keygen -lf /etc/ssh/ssh_host_ed25519_key.pub | cut -d' ' -f2)
sleep 2

echo smoke-secret >"$dir/s3_secret_key"
echo test-password >"$dir/sftp_password"
LISTEN=127.0.0.1:18014 S3_ACCESS_KEY=smoke S3_SECRET_KEY_FILE="$dir/s3_secret_key" \
  SFTP_HOST=127.0.0.1 SFTP_PORT="$(docker port "$name" 22/tcp | head -n1 | cut -d: -f2)" SFTP_USER=test \
  SFTP_PASSWORD_FILE="$dir/sftp_password" SFTP_HOST_FINGERPRINT="$fingerprint" "$binary" &
pid=$!

request() {
  curl -fsS --retry 10 --retry-connrefused --retry-delay 1 --user smoke:smoke-secret \
    --aws-sigv4 aws:amz:us-east-1:s3 -H 'x-amz-content-sha256: UNSIGNED-PAYLOAD' "$@"
}
head -c 3000000 /dev/urandom >"$dir/data"
request -X PUT http://127.0.0.1:18014/smoke
request -T "$dir/data" http://127.0.0.1:18014/smoke/data
request -o "$dir/back" http://127.0.0.1:18014/smoke/data
cmp "$dir/data" "$dir/back"

kill "$pid"
wait "$pid"
pid=
echo "$1: write and read back work"
