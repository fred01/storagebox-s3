#!/bin/sh
# cargo внутри контейнера: на хосте Rust не нужен.
set -e
cd "$(dirname "$0")/.."
docker run --rm -v "$PWD":/src -w /src \
  -v sbs3-cargo:/usr/local/cargo/registry -v sbs3-target:/target \
  -e CARGO_TARGET_DIR=/target rust:1-bookworm cargo "$@"
