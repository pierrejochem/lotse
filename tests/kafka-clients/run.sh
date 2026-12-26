#!/usr/bin/env bash
# Runs the Kafka client tests (test_basic.py, test_groups.py, test_transactions.py, test_admin.py) against three Lotse
# nodes on this machine (tests/kafka-common/cluster.sh starts them and describes the users).
#
# Needs Python 3 with confluent-kafka and kafka-python (pip install 'confluent-kafka==2.16.*' 'kafka-python==3.0.13')
# and Linux. Arguments go to unittest, e.g. `run.sh -k offsets`.
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
# shellcheck source=../kafka-common/cluster.sh
source "$here/../kafka-common/cluster.sh"
start_cluster

cd "$here"
python3 -m unittest -v test_basic test_groups test_transactions test_admin "$@"
cluster_ok
