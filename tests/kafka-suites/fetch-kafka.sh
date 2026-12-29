#!/usr/bin/env bash
# fetch-kafka.sh <dir>: downloads Apache Kafka's distribution into <dir>, unless it is there, checks its SHA-512,
# unpacks it and prints the unpacked directory.
set -euo pipefail

version=4.4.0
name=kafka_2.13-$version
# The CDN holds the current releases only; the archive holds every release, but CI runners often cannot reach it.
urls=(
    "https://dlcdn.apache.org/kafka/$version/$name.tgz"
    "https://archive.apache.org/dist/kafka/$version/$name.tgz"
)
# The SHA-512 the archive must have. It matched the one Apache publishes beside the archive when it was written here.
# While empty (a new version), it is checked against that file and printed, to be written here.
pinned=f5ceba8a265ab6bb2d68362b1f6859a95e15d60ef92ba83b43fdf065b557dc18e98d6383c15b9977320e25b3a2c8b6f11decb17b0fa6c0f163423793a0eb95cb

# A download that stalls or breaks is tried again, so that it cannot hold a CI job until its time limit: given up after
# a minute below 100 kB/s.
fetch=(curl -fsSL --retry 3 --retry-all-errors --connect-timeout 30 --speed-limit 100000 --speed-time 60)

dir=${1:?usage: fetch-kafka.sh <dir>}
mkdir -p "$dir"
if [ ! -f "$dir/$name.tgz" ]; then
    # A source that fails leaves the next one; the SHA-512 below holds for whichever delivered.
    got_it=
    for url in "${urls[@]}"; do
        if "${fetch[@]}" -o "$dir/$name.tgz.part" "$url"; then
            got_it=1
            break
        fi
        echo "could not download $url" >&2
    done
    [ -n "$got_it" ] || exit 1
    mv "$dir/$name.tgz.part" "$dir/$name.tgz"
fi
got=$(sha512sum "$dir/$name.tgz" | cut -d' ' -f1)
want=$pinned
if [ -z "$want" ]; then
    # Always from the archive: the checksum of a new version is not taken from the server that sent the file.
    want=$("${fetch[@]}" "${urls[1]}.sha512" | sed 's/^[^:]*://' | tr -d ' \n\r\t' | tr 'A-F' 'a-f')
    echo "$name.tgz sha512, not yet pinned: $got" >&2
fi
[ "$got" = "$want" ] || { echo "$name.tgz has SHA-512 $got, expected $want" >&2; exit 1; }
rm -rf "${dir:?}/$name"
tar -xzf "$dir/$name.tgz" -C "$dir"
echo "$dir/$name"
