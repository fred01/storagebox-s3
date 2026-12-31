#!/bin/sh
# Fails if the binary needs a loader or shared libraries.
set -eu
headers=$(readelf --program-headers --dynamic "$1")
if printf '%s\n' "$headers" | grep -E 'INTERP|\(NEEDED\)'; then
  echo "$1: has dynamic dependencies" >&2
  exit 1
fi
echo "$1: statically linked"
