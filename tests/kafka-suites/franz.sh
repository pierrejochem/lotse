#!/usr/bin/env bash
# Runs franz-go's own integration tests (its package pkg/kgo) against three Lotse nodes on this machine
# (tests/kafka-common/cluster.sh).
#
# Needs Go 1.26, git, socat, Python 3 and Linux, and reaches github.com and the Go module proxy. The clients speak
# plaintext to a proxy in front of each node, which signs in with the admin's client certificate (cluster.sh);
# franz-go's SCRAM test signs in with SCRAM-SHA-256 over such a connection.
# KGO_TEST_RECORDS is the number of records franz-go's heavier tests produce (default here 50,000, franz-go's own is
# 500,000, which releases use). Arguments go to `go test`, e.g. `franz.sh -run TestTxnETL`.
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
# The franz-go release tested, and the commit its tag names.
tag=v1.22.5
commit=3b178667b76603ee83ce81a1ea94cbdc3d64073b

src=$(mktemp -d "${TMPDIR:-/tmp}/franz-go.XXXXXX")
git clone --quiet --depth 1 --branch "$tag" https://github.com/twmb/franz-go "$src/franz-go"
got=$(git -C "$src/franz-go" rev-parse HEAD)
[ "$got" = "$commit" ] || { echo "franz-go $tag is $got, expected $commit" >&2; exit 1; }

# shellcheck source=../kafka-common/cluster.sh
source "$here/../kafka-common/cluster.sh"
# franz-go's tests assume a broker without TLS: several give their client a dialer of their own, which franz-go does
# not allow beside a TLS configuration, and the SCRAM tests configure none.
LOTSE_TEST_PROXY=1
start_cluster

cd "$src/franz-go/pkg/kgo"
# KGO_TEST_OAUTH_SEEDS stays unset: that test signs in with unsecured tokens, which Lotse does not accept.
KGO_SEEDS=$LOTSE_KAFKA_BOOTSTRAP \
    KGO_TEST_RF=3 \
    KGO_TEST_RECORDS=${KGO_TEST_RECORDS:-50000} \
    KGO_TEST_SCRAM="$LOTSE_KAFKA_USER_256:$LOTSE_KAFKA_PASSWORD_256:256" \
    KGO_TEST_SCRAM_SEEDS=$LOTSE_KAFKA_BOOTSTRAP \
    go test -count=1 -timeout 40m "$@" ./... 2>&1 | tee "$src/test.log" || go_status=$?
if [ "${go_status:-0}" != 0 ]; then
    # The job fails either way; this tells a new failure from the known ones (README.md).
    new=$(grep -oE '^--- FAIL: [^ ]+' "$src/test.log" | awk '{print $3}' |
        grep -vxE 'TestConsumeRegex|TestConsumeRegexShareSkipsInternal|Test848RegexBrokerResolves' || true)
    if grep -qE '^panic:' "$src/test.log"; then new="$new (the run panicked or timed out)"; fi
    echo "franz-go failures beyond the known ones: ${new:-none}"
    exit "$go_status"
fi
cluster_ok
rm -rf "$src"
