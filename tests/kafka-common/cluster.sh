# shellcheck shell=bash
# A three-node Lotse cluster with Kafka listeners on this machine, for the harnesses that test real Kafka clients
# (tests/kafka-clients, tests/kafka-suites). Source it in a bash script running with `set -euo pipefail`, then call
# `start_cluster`; call `cluster_ok` once the tests passed, or the end of every node's log is printed on exit.
#
# It builds `lotse` with Kafka listeners (the cargo feature `kafka`, ADR 0150), makes the cluster's CA and node
# certificates with `lotse certs`, starts three nodes on loopback addresses 127.0.0.1 to 127.0.0.3 (each node's
# Kafka listener on the same port of its own address, as on three machines) and sets the passwords of five users
# (each gets SCRAM-SHA-512's and SCRAM-SHA-256's credential). Needs Python 3 and Linux, where all of 127.0.0.0/8 is
# loopback. It leaves in the environment:
#
#   LOTSE_KAFKA_BOOTSTRAP                  the nodes' Kafka addresses, host:port separated by commas
#   LOTSE_KAFKA_CA                         the cluster CA's certificate (PEM)
#   LOTSE_KAFKA_ADMIN_CERT, _ADMIN_KEY     the client certificate of `admin`, a cluster admin
#   LOTSE_KAFKA_WORK                       the cluster's directory, removed on exit
#   LOTSE_KAFKA_USER, _PASSWORD            a cluster admin (the tests use SCRAM-SHA-512); likewise _USER_256 and
#   ..._256, _PLAIN, _QUOTA                _PASSWORD_256 and so on
#   LOTSE_KAFKA_USER_APP, _PASSWORD_APP    no admin: a producer and consumer of the names starting with `app-`, a
#                                          consumer of those starting with `readonly-` and of the groups starting
#                                          with `reader-`, nothing else
#
# Set before `start_cluster`, both optional:
#
#   LOTSE_TEST_PROXY=1            for tests that only speak plaintext: in front of each node a proxy (socat) takes
#                                 plaintext on loopback and speaks TLS to the listener with admin's certificate. The
#                                 nodes advertise the proxies and LOTSE_KAFKA_BOOTSTRAP names them.
#   LOTSE_TEST_MAX_BATCH_BYTES    the cluster's `max_batch_bytes`, for tests that write longer batches

cluster_ok() { status=0; }

start_cluster() {
root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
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
while len(picked) < 4:
    p = random.randrange(20000, 32000)
    if p not in picked and free(p):
        picked.append(p)
print(*picked)
PY
)
read -r peer client kafka proxy <<<"$ports"
advertise=
max_batch=
[ -z "${LOTSE_TEST_PROXY:-}" ] || advertise="advertise = \"{host}:$proxy\""
[ -z "${LOTSE_TEST_MAX_BATCH_BYTES:-}" ] || max_batch="max_batch_bytes = $LOTSE_TEST_MAX_BATCH_BYTES"

user=kafka
user_256=kafka-256
user_plain=kafka-plain
user_quota=kafka-quota
user_app=kafka-app
secret() { python3 -c 'import secrets; print(secrets.token_urlsafe(24))'; }
password=$(secret)
password_256=$(secret)
password_plain=$(secret)
password_quota=$(secret)
password_app=$(secret)
config=$work/cluster.toml
cat >"$config" <<TOML
[cluster]
data_dir = "$work/data/node-{id}"
$max_batch

[tls]
ca = "$work/tls/ca.pem"
cert = "$work/tls/node-{id}.pem"
key = "$work/tls/node-{id}.key"

[disk]
free_limit = 0

[auth]
# admin signs in with its client certificate and sets the passwords of the users the Kafka clients sign in as.
# $user_app is not an admin: it has the role bindings set_password gives it below, and nothing else.
admins = ["admin", "$user", "$user_256", "$user_plain", "$user_quota"]

[kafka]
port = $kafka

[[kafka.listener]]
tenant = "default"
$advertise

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

set_password_of() {
    LOTSE_PASSWORD=$2 "$set_password" --config "$config" \
        --cert "$work/admin/admin.pem" --key "$work/admin/admin.key" --user "$1" "${@:3}" 2>"$work/set-password.log" ||
        { cat "$work/set-password.log"; exit 1; }
}
set_password_of "$user" "$password"
set_password_of "$user_256" "$password_256"
set_password_of "$user_plain" "$password_plain"
set_password_of "$user_quota" "$password_quota"
set_password_of "$user_app" "$password_app" \
    --bind producer:app- --bind consumer:app- --bind consumer:readonly- --bind consumer:reader-

local port=$kafka
if [ -n "${LOTSE_TEST_PROXY:-}" ]; then
    port=$proxy
    for host in 127.0.0.1 127.0.0.2 127.0.0.3; do
        socat "TCP-LISTEN:$proxy,bind=$host,fork,reuseaddr,nodelay" \
            "OPENSSL:$host:$kafka,cafile=$work/tls/ca.pem,cert=$work/admin/admin.pem,key=$work/admin/admin.key,nodelay" \
            2>>"$work/proxy.log" &
        pids+=($!)
    done
fi
export LOTSE_KAFKA_BOOTSTRAP="127.0.0.1:$port,127.0.0.2:$port,127.0.0.3:$port"
export LOTSE_KAFKA_CA="$work/tls/ca.pem"
export LOTSE_KAFKA_ADMIN_CERT="$work/admin/admin.pem"
export LOTSE_KAFKA_ADMIN_KEY="$work/admin/admin.key"
export LOTSE_KAFKA_WORK="$work"
export LOTSE_KAFKA_USER=$user LOTSE_KAFKA_PASSWORD=$password
export LOTSE_KAFKA_USER_256=$user_256 LOTSE_KAFKA_PASSWORD_256=$password_256
export LOTSE_KAFKA_USER_PLAIN=$user_plain LOTSE_KAFKA_PASSWORD_PLAIN=$password_plain
export LOTSE_KAFKA_USER_QUOTA=$user_quota LOTSE_KAFKA_PASSWORD_QUOTA=$password_quota
export LOTSE_KAFKA_USER_APP=$user_app LOTSE_KAFKA_PASSWORD_APP=$password_app
}
