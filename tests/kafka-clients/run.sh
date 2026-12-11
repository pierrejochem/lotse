#!/usr/bin/env bash
# Runs the librdkafka tests (test_basic.py, test_groups.py, test_transactions.py) against three Lotse nodes on this
# machine.
#
# Builds `lotse` with Kafka listeners (the cargo feature `kafka`, ADR 0150), makes the cluster's CA and node
# certificates with `lotse certs`, starts three nodes on loopback addresses 127.0.0.1 to 127.0.0.3 (each node's
# Kafka listener on the same port of its own address, as on three machines), sets a SCRAM-SHA-512 user's password
# and runs the tests over TLS. Needs Python 3 with confluent-kafka (pip install 'confluent-kafka==2.12.*') and
# Linux, where all of 127.0.0.0/8 is loopback. Arguments go to unittest, e.g. `run.sh -k offsets`.
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/../.." && pwd)
target=${CARGO_TARGET_DIR:-$root/target}

cargo build --manifest-path "$root/Cargo.toml" -p lotse-node --features kafka --bin lotse --example set_password
lotse=$target/debug/lotse
set_password=$target/debug/examples/set_password

work=$(mktemp -d "${TMPDIR:-/tmp}/lotse-kafka-clients.XXXXXX")
pids=()
status=1
cleanup() {
    for pid in "${pids[@]}"; do kill "$pid" 2>/dev/null || true; done
    for pid in "${pids[@]}"; do wait "$pid" 2>/dev/null || true; done
    if [ "$status" -ne 0 ]; then
        for log in "$work"/node-*.log; do
            [ -f "$log" ] || continue
            echo "--- $log (last 200 lines)"
            tail -n 200 "$log" | sed 's/\x1b\[[0-9;]*m//g'
        done
    fi
    if [ "$status" -eq 0 ] || [ -z "${KEEP:-}" ]; then rm -rf "$work"; else echo "kept $work"; fi
}
trap cleanup EXIT

# Ports nothing listens on, on all three addresses, below the ephemeral range.
ports=$(python3 - <<'PY'
import random, socket
def free(port):
    for host in ("127.0.0.1", "127.0.0.2", "127.0.0.3"):
        s = socket.socket()
        try:
            s.bind((host, port))
        except OSError:
            return False
        finally:
            s.close()
    return True
picked = []
while len(picked) < 3:
    p = random.randrange(20000, 32000)
    if p not in picked and free(p):
        picked.append(p)
print(*picked)
PY
)
read -r peer client kafka <<<"$ports"

user=kafka
password=$(python3 -c 'import secrets; print(secrets.token_urlsafe(24))')
config=$work/cluster.toml
cat >"$config" <<TOML
[cluster]
data_dir = "$work/data/node-{id}"

[tls]
ca = "$work/tls/ca.pem"
cert = "$work/tls/node-{id}.pem"
key = "$work/tls/node-{id}.key"

[disk]
free_limit = 0

[auth]
# admin signs in with its client certificate and sets the password of $user, who the Kafka clients sign in as.
admins = ["admin", "$user"]

[kafka]
port = $kafka

[[kafka.listener]]
tenant = "default"

[[node]]
id = 1
peer = "127.0.0.1:$peer"
client = "127.0.0.1:$client"

[[node]]
id = 2
peer = "127.0.0.2:$peer"
client = "127.0.0.2:$client"

[[node]]
id = 3
peer = "127.0.0.3:$peer"
client = "127.0.0.3:$client"
TOML

"$lotse" certs --config "$config" >/dev/null
"$lotse" certs --config "$config" --client admin --out "$work/admin" >/dev/null
for id in 1 2 3; do
    LOTSE_LOG=${LOTSE_LOG:-info} "$lotse" run --config "$config" --node "$id" >"$work/node-$id.log" 2>&1 &
    pids+=($!)
done

LOTSE_PASSWORD=$password "$set_password" --config "$config" \
    --cert "$work/admin/admin.pem" --key "$work/admin/admin.key" --user "$user" 2>"$work/set-password.log" ||
    { cat "$work/set-password.log"; exit 1; }

cd "$here"
LOTSE_KAFKA_BOOTSTRAP="127.0.0.1:$kafka,127.0.0.2:$kafka,127.0.0.3:$kafka" \
    LOTSE_KAFKA_CA="$work/tls/ca.pem" \
    LOTSE_KAFKA_USER=$user \
    LOTSE_KAFKA_PASSWORD=$password \
    python3 -m unittest -v test_basic test_groups test_transactions "$@"
status=0
