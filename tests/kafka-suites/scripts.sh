#!/usr/bin/env bash
# Runs Apache Kafka's kafka-*.sh tools against three Lotse nodes on this machine, as an operator would, and checks
# what each says. Needs Java 17, curl, Python 3 and Linux. KAFKA_DIST keeps the download (default: a directory under
# TMPDIR).
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
# Not `kafka`: cluster.sh keeps the listeners' port under that name.
dist=$("$here/fetch-kafka.sh" "${KAFKA_DIST:-${TMPDIR:-/tmp}/kafka-dist}")

# shellcheck source=../kafka-common/cluster.sh
source "$here/../kafka-common/cluster.sh"
# shellcheck source=common.sh
source "$here/common.sh"
start_cluster

work=$LOTSE_KAFKA_WORK
props=$work/client.properties
write_client_properties "$props"
out=$work/out

step() { echo "=== $*"; }
# run <tool> <args>: the tool against the cluster; its output is left in $out and printed.
run() {
    local tool=$1
    shift
    local code=0
    timeout 120 "$dist/bin/$tool.sh" --bootstrap-server "$LOTSE_KAFKA_BOOTSTRAP" "$@" >"$out" 2>&1 || code=$?
    cat "$out"
    # Some tools report a failure and still exit 0.
    if [ "$code" -ne 0 ] || grep -q -E 'Error while executing|Exception:|Error occurred' "$out"; then
        echo "$tool failed (exit $code)" >&2
        exit 1
    fi
}
admin() { local tool=$1; shift; run "$tool" --command-config "$props" "$@"; }
expect() { grep -q -E -- "$1" "$out" || { echo "expected /$1/ in the output above" >&2; exit 1; }; }
expect_not() { ! grep -q -E -- "$1" "$out" || { echo "did not expect /$1/ in the output above" >&2; exit 1; }; }

step "broker API versions"
admin kafka-broker-api-versions
expect 'ShareFetch'

step "topics"
admin kafka-topics --create --topic cli --partitions 3 --replication-factor 3
expect 'Created topic cli'
admin kafka-topics --describe --topic cli
expect 'PartitionCount: 3'
expect 'ReplicationFactor: 3'
admin kafka-topics --alter --topic cli --partitions 6
admin kafka-topics --describe --topic cli
expect 'PartitionCount: 6'
admin kafka-topics --list
expect '^cli$'

step "console producer and consumer"
seq 1 100 >"$work/input"
run kafka-console-producer --command-config "$props" --topic cli <"$work/input"
# Read until nothing more comes, not up to 100 messages: stopped at the last one, the consumer may commit before it
# has a position in every partition, and the group then shows fewer than six.
timeout 120 "$dist/bin/kafka-console-consumer.sh" --bootstrap-server "$LOTSE_KAFKA_BOOTSTRAP" \
    --command-config "$props" --topic cli --group cli-group --from-beginning --timeout-ms 20000 >"$work/consumed"
diff <(sort -n "$work/consumed") "$work/input"

step "consumer groups"
admin kafka-consumer-groups --describe --group cli-group
awk '$1 == "cli-group" && $2 == "cli" { n++; if ($6 != "0") bad = 1 } END { exit !(n == 6 && !bad) }' "$out" ||
    { echo "expected lag 0 on all six partitions" >&2; exit 1; }
step "the offsets topic"
# Kafka's own formatters read every record of the topic: one they cannot parse stops them.
read_offsets_topic() {
    timeout 120 "$dist/bin/kafka-console-consumer.sh" --bootstrap-server "$LOTSE_KAFKA_BOOTSTRAP" \
        --command-config "$props" --topic __consumer_offsets --from-beginning --timeout-ms 20000 \
        --formatter "org.apache.kafka.tools.consumer.$1" >"$out" 2>"$work/offsets.log"
    cat "$out"
    echo
    if grep -q 'Could not read record' "$work/offsets.log"; then
        cat "$work/offsets.log" >&2
        exit 1
    fi
}
read_offsets_topic OffsetsMessageFormatter
expect '"group":"cli-group","topic":"cli"'
read_offsets_topic GroupMetadataMessageFormatter
expect '"group":"cli-group"'
admin kafka-consumer-groups --group cli-group --reset-offsets --to-earliest --topic cli --execute
admin kafka-consumer-groups --list
expect '^cli-group$'

step "configs"
admin kafka-configs --alter --entity-type topics --entity-name cli --add-config retention.ms=3600000
admin kafka-configs --describe --entity-type topics --entity-name cli
expect 'retention.ms=3600000'

step "ACLs"
admin kafka-acls --add --allow-principal User:someone --operation Read --topic cli
admin kafka-acls --list --topic cli
expect 'principal=User:someone'
admin kafka-acls --remove --force --allow-principal User:someone --operation Read --topic cli
admin kafka-acls --list --topic cli
expect_not 'principal=User:someone'

step "offsets and deleting records"
admin kafka-get-offsets --topic cli --time latest
expect '^cli:0:[0-9]+'
partitions=$(for p in 0 1 2 3 4 5; do echo "{\"topic\":\"cli\",\"partition\":$p,\"offset\":-1}"; done | paste -sd,)
echo "{\"version\":1,\"partitions\":[$partitions]}" >"$work/delete.json"
latest=$(grep '^cli:' "$out" | sort)
admin kafka-delete-records --offset-json-file "$work/delete.json"
expect 'low_watermark'
expect_not 'error:'
admin kafka-get-offsets --topic cli --time earliest
diff <(grep '^cli:' "$out" | sort) <(echo "$latest")

step "log dirs, elections, reassignments"
admin kafka-log-dirs --describe --topic-list cli
expect '"logDir":"/lotse"'
admin kafka-leader-election --election-type preferred --all-topic-partitions
echo '{"version":1,"topics":[{"topic":"cli"}]}' >"$work/move.json"
admin kafka-reassign-partitions --generate --topics-to-move-json-file "$work/move.json" --broker-list 1,2,3
awk '/Proposed partition reassignment configuration/ { getline; print }' "$out" >"$work/reassign.json"
admin kafka-reassign-partitions --execute --reassignment-json-file "$work/reassign.json"
admin kafka-reassign-partitions --list

step "transactions"
admin kafka-transactions list
expect 'TransactionalId'

step "delegation tokens"
admin kafka-delegation-tokens --create --max-life-time-period -1
expect 'Created delegation token'
hmac=$(awk '$1 == "TOKENID" { header = 1; next } header && NF { print $2; exit }' "$out")
[ -n "$hmac" ] || { echo "no HMAC in the output above" >&2; exit 1; }
# Without an owner the tool asks for an empty list of owners, which a Kafka broker answers with no token.
admin kafka-delegation-tokens --describe --owner-principal "User:$LOTSE_KAFKA_USER"
expect 'Total number of tokens : 1'
admin kafka-delegation-tokens --renew --hmac "$hmac" --renew-time-period -1
expect 'Completed renew operation'
admin kafka-delegation-tokens --expire --hmac "$hmac" --expiry-time-period -1
expect 'Completed expire operation'

step "share groups"
admin kafka-configs --alter --entity-type groups --entity-name cli-share --add-config share.auto.offset.reset=earliest
run kafka-console-producer --command-config "$props" --topic cli <"$work/input"
timeout 120 "$dist/bin/kafka-console-share-consumer.sh" --bootstrap-server "$LOTSE_KAFKA_BOOTSTRAP" \
    --command-config "$props" --topic cli --group cli-share --max-messages 100 >"$work/shared"
diff <(sort -n "$work/shared") "$work/input"
admin kafka-share-groups --describe --group cli-share
expect 'cli-share +cli'
admin kafka-share-groups --group cli-share --reset-offsets --to-earliest --topic cli --execute

step "deleting"
admin kafka-consumer-groups --delete --group cli-group
admin kafka-share-groups --delete --group cli-share
admin kafka-topics --delete --topic cli
admin kafka-topics --list
expect_not '^cli$'

cluster_ok
echo "=== all kafka-*.sh scenarios passed"
