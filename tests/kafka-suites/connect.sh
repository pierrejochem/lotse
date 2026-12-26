#!/usr/bin/env bash
# Runs Kafka Connect standalone (a file source into a topic, a file sink out of it) against three Lotse nodes on
# this machine, restarts the worker, and checks that every line arrives once. Needs Java 17, curl, Python 3 and Linux.
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
dist=$("$here/fetch-kafka.sh" "${KAFKA_DIST:-${TMPDIR:-/tmp}/kafka-dist}")

# shellcheck source=../kafka-common/cluster.sh
source "$here/../kafka-common/cluster.sh"
# shellcheck source=common.sh
source "$here/common.sh"
start_cluster

work=$LOTSE_KAFKA_WORK
write_client_properties "$work/client.properties"
timeout 120 "$dist/bin/kafka-topics.sh" --bootstrap-server "$LOTSE_KAFKA_BOOTSTRAP" \
    --command-config "$work/client.properties" --create --topic lines --partitions 1 --replication-factor 3

{
    cat "$work/client.properties"
    for client in producer consumer admin; do
        grep -v '^bootstrap' "$work/client.properties" | sed "s/^/$client./"
    done
    cat <<PROPS
key.converter=org.apache.kafka.connect.storage.StringConverter
value.converter=org.apache.kafka.connect.storage.StringConverter
offset.storage.file.filename=$work/connect.offsets
offset.flush.interval.ms=1000
plugin.path=$dist/libs/connect-file-4.4.0.jar
listeners=http://127.0.0.1:0
PROPS
} >"$work/worker.properties"
cat >"$work/source.properties" <<PROPS
name=lines-source
connector.class=FileStreamSource
file=$work/source.txt
topic=lines
PROPS
cat >"$work/sink.properties" <<PROPS
name=lines-sink
connector.class=FileStreamSink
file=$work/sink.txt
topics=lines
PROPS

worker=
stop_worker() {
    [ -z "$worker" ] || { kill "$worker" 2>/dev/null || true; wait "$worker" 2>/dev/null || true; worker=; }
}
# until_lines <n>: runs the worker until the sink holds n lines, a little longer for any more, and stops it.
until_lines() {
    "$dist/bin/connect-standalone.sh" "$work/worker.properties" "$work/source.properties" "$work/sink.properties" \
        >>"$work/connect.log" 2>&1 &
    worker=$!
    for _ in $(seq 1 120); do
        [ "$(wc -l 2>/dev/null <"$work/sink.txt" || echo 0)" -ge "$1" ] && break
        kill -0 "$worker" 2>/dev/null || break
        sleep 1
    done
    sleep 5
    stop_worker
    local got
    got=$(wc -l <"$work/sink.txt")
    if [ "$got" -ne "$1" ]; then
        tail -100 "$work/connect.log" >&2
        echo "the sink holds $got lines, expected $1" >&2
        exit 1
    fi
}

echo "=== file source and sink"
seq 1 100 >"$work/source.txt"
until_lines 100
echo "=== after a restart of the worker"
seq 101 200 >>"$work/source.txt"
until_lines 200
diff <(sort -n "$work/sink.txt") <(seq 1 200)
cluster_ok
echo "=== Connect passed"
