#!/usr/bin/env bash
# fetch-kafka.sh <dir>: downloads Apache Kafka's distribution into <dir>, unless it is there, checks its SHA-512,
# unpacks it and prints the unpacked directory.
set -euo pipefail

version=4.4.0
name=kafka_2.13-$version
url=https://archive.apache.org/dist/kafka/$version/$name.tgz
# The SHA-512 the archive must have. While empty, it is checked against the one Apache publishes beside the archive
# and printed, to be written here.
pinned=

dir=${1:?usage: fetch-kafka.sh <dir>}
mkdir -p "$dir"
if [ ! -f "$dir/$name.tgz" ]; then
    curl -fsSL --retry 3 -o "$dir/$name.tgz.part" "$url"
    mv "$dir/$name.tgz.part" "$dir/$name.tgz"
fi
got=$(sha512sum "$dir/$name.tgz" | cut -d' ' -f1)
want=$pinned
if [ -z "$want" ]; then
    want=$(curl -fsSL --retry 3 "$url.sha512" | sed 's/^[^:]*://' | tr -d ' \n\r\t' | tr 'A-F' 'a-f')
    echo "$name.tgz sha512, not yet pinned: $got" >&2
fi
[ "$got" = "$want" ] || { echo "$name.tgz has SHA-512 $got, expected $want" >&2; exit 1; }
rm -rf "${dir:?}/$name"
tar -xzf "$dir/$name.tgz" -C "$dir"
echo "$dir/$name"
