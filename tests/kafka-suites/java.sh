#!/usr/bin/env bash
# Runs Apache Kafka's Java clients and Kafka Streams (java/) against three Lotse nodes on this machine, compiled against
# the distribution's own jars. Needs Java 17, curl, Python 3 and Linux.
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
mkdir -p "$work/classes"
javac -Xlint:-options -d "$work/classes" -cp "$dist/libs/*" "$here"/java/*.java
timeout 600 java -cp "$work/classes:$dist/libs/*" Clients "$work/client.properties"
timeout 600 java -cp "$work/classes:$dist/libs/*" Streams "$work/client.properties"
cluster_ok
