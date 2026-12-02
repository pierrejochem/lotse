# The cluster file

One TOML file describes the whole cluster. It is the same file on every node; a node learns which entry is its own from `--node` (or `LOTSE_NODE`). Streams, queues and exchanges are not in the file: clients create them at runtime ([ADR 0047](https://github.com/pierrejochem/lotse/blob/main/docs/adr/0047-the-lotse-binary.md)).

Unknown keys are refused. So is a file that could not run: no `[[node]]`, a duplicate id or address, missing certificates, plain TCP off loopback, authentication without TLS, or authentication required with no admin. `lotse check --config cluster.toml` reads the file and says what it describes.

## Example

```toml
[cluster]
data_dir = "/var/lib/lotse"

[[node]]
id = 1
peer = "10.0.0.1:7000"
client = "10.0.0.1:9000"

[[node]]
id = 2
peer = "10.0.0.2:7000"
client = "10.0.0.2:9000"

[[node]]
id = 3
peer = "10.0.0.3:7000"
client = "10.0.0.3:9000"

[tls]
ca = "/etc/lotse/ca.pem"
cert = "/etc/lotse/node-{id}.pem"
key = "/etc/lotse/node-{id}.key"
crl = "/etc/lotse/crl.pem"

[retention]
ms = 604800000

[auth]
admins = ["admin"]
```

The Debian package installs the same example as `/usr/share/doc/lotse/cluster.toml.example`.

## `{id}` in paths

In `cluster.data_dir`, `tls.cert` and `tls.key`, the text `{id}` becomes the node's id. Several nodes can then share one machine and one file. `tls.ca` and `tls.crl` are taken as written.

## `[cluster]`

| Key | Type, unit | Default | Meaning |
| --- | --- | --- | --- |
| `data_dir` | string, required | none | Where a node keeps its data. |
| `tick_ms` | integer, ms | 10 | The Raft tick. Must be at least 1. |
| `election_timeout_ms` | integer, ms | 1000 | A group that hears no leader for this long, up to twice as long, elects another; a leader that hears no quorum for this long steps down. Shorter fails over sooner after a crash, but a node whose disk or CPU stalls that long loses the leadership of its groups ([ADR 0144](https://github.com/pierrejochem/lotse/blob/main/docs/adr/0144-groups-elect-after-a-second.md)). Must be at least twice `heartbeat_ms`. |
| `heartbeat_ms` | integer, ms | 100 | How often a leader sends heartbeats. Must be at least `tick_ms`. |
| `segment_bytes` | integer, bytes | 134217728 (128 MiB) | Log segment size. Retention deletes whole segments. Must be at least 4096. |
| `segment_ms` | integer, ms | 3600000 (an hour) | A runtime stream's or queue's active segment closes at this age, so retention can free it without new data ([ADR 0146](https://github.com/pierrejochem/lotse/blob/main/docs/adr/0146-segments-close-by-age.md)). Must be at least 60000. |
| `max_batch_bytes` | integer, bytes | 1048592 | The longest record batch the cluster takes, header included, and the most a stream's `max.message.bytes` may allow plus 4 bytes (Kafka counts its own header, which is 4 bytes shorter). The default is Kafka's default `max.message.bytes`, 1,048,588, plus those 4 bytes. It applies once the cluster runs at cluster version 0.5; before, the limit is 1,048,576 bytes (1 MiB), which a node of an earlier release can follow ([ADR 0150](https://github.com/pierrejochem/lotse/blob/main/docs/adr/0150-kafka-clients-speak-to-lotse-through-listeners-in-the-node.md)). Every node must have the same value: each leader enforces its own file's, so nodes with different values take different batches depending on which one leads. 1048576 to 16711680: a frame (16 MiB) less 64 KiB, so that an entry of the limit fits one frame between nodes and one fetch answer, with room for their framing. |
| `group_session_timeout_ms` | integer, ms | 45000 | A consumer group member without a heartbeat for this long is removed. |
| `group_heartbeat_ms` | integer, ms | 5000 | How often group members send heartbeats. |
| `follower_max_lag_ms` | integer, ms | 10000 | How long a follower may go without having applied what its leader said was committed and still serve reads to clients in its zone; after that it sends them to the leader, like Kafka's `replica.lag.time.max.ms` ([ADR 0116](https://github.com/pierrejochem/lotse/blob/main/docs/adr/0116-followers-answer-listoffsets-and-stop-serving-when-they-lag.md)). A leader sends readers back to a follower once it is within this again (ADR 0141). |

## `[[node]]`

One entry per node, at least one.

| Key | Type | Default | Meaning |
| --- | --- | --- | --- |
| `id` | integer, required | none | The node's id, 1 or more, unique. |
| `peer` | `host:port`, required | none | The address other nodes dial. |
| `client` | `host:port`, required | none | The address clients dial. |
| `peer_bind` | `host:port` | the `peer` address | Where the node listens for nodes, if not on `peer`, such as `0.0.0.0:7000`. |
| `client_bind` | `host:port` | the `client` address | Where the node listens for clients, if not on `client`. |
| `zone` | string | none | The node's zone (a data centre or availability zone). Clients that name the same zone fetch from its replicas and read committed offsets and admin state there (ADR 0104, [ADR 0141](https://github.com/pierrejochem/lotse/blob/main/docs/adr/0141-reads-in-the-client-s-zone-with-read-your-writes.md)). A node added later takes it with `lotse node add --zone`. |
| `metrics` | `host:port` | none | Where the node serves `/metrics`, `/healthz`, `/readyz` and `/safe-to-stop` over HTTP ([ADR 0117](https://github.com/pierrejochem/lotse/blob/main/docs/adr/0117-prometheus-metrics-and-health-endpoints-on-every-node.md)). Plain HTTP on a loopback address, TLS with the node's certificate anywhere else. Left out, nothing listens. See [Monitoring](monitoring.md). |

Every `peer`, `client` and `metrics` address must be unique in the file.

## `[tls]`

Either name `ca`, `cert` and `key`, or set `plaintext_on_loopback`. Naming both is refused. See [Certificates](certificates.md).

| Key | Type | Default | Meaning |
| --- | --- | --- | --- |
| `ca` | path | none | The CA certificate, PEM. |
| `cert` | path with `{id}` | none | The node's certificate chain, PEM. |
| `key` | path with `{id}` | none | The node's private key, PEM. |
| `crl` | path | none | The certificate revocation list, PEM. Optional. A certificate it names is refused in every handshake ([ADR 0060](https://github.com/pierrejochem/lotse/blob/main/docs/adr/0060-certificate-renewal-and-revocation.md)). |
| `renewal_ca` | path | none | The renewal CA's certificate, PEM, made by `lotse certs --renewal-ca`. Optional. With it, a client certificate is renewed over a connection made with it ([ADR 0123](https://github.com/pierrejochem/lotse/blob/main/docs/adr/0123-client-certificates-are-renewed-over-a-connection-made-with-them.md)). Not with `plaintext_on_loopback`. |
| `renewal_ca_key` | path | `renewal_ca` ending in `.key` | The renewal CA's private key, PEM. Only with `renewal_ca`. |
| `plaintext_on_loopback` | boolean | false | No TLS. Allowed only when every address, including `peer_bind` and `client_bind`, is on loopback. Needs `auth.required = false`. For trying a cluster on one machine. |

Plain TCP is refused off loopback ([ADR 0037](https://github.com/pierrejochem/lotse/blob/main/docs/adr/0037-tls-and-node-identity.md)).

## `[retention]`

What streams keep unless they say otherwise. A stream created at runtime can override them; see [Retention and compaction](retention-and-compaction.md).

| Key | Type, unit | Default | Meaning |
| --- | --- | --- | --- |
| `ms` | integer, ms | 604800000 (7 days) | Records older than this go. `-1` for no limit. |
| `bytes` | integer, bytes | no limit | Each partition keeps at least this much. `-1` for no limit. |

Any other value must be positive.

## `[compaction]`

How compacted streams are compacted; see [Retention and compaction](retention-and-compaction.md).

| Key | Type, unit | Default | Meaning |
| --- | --- | --- | --- |
| `map_bytes` | integer, bytes | 67108864 (64 MiB) | Memory the key map of the node's one compaction sweep may take, 48 bytes per key. |

## `[disk]`

How much free space each node keeps on its data volume ([ADR 0122](https://github.com/pierrejochem/lotse/blob/main/docs/adr/0122-a-node-low-on-disk-stops-new-data-in-its-groups.md)).

| Key | Type, unit | Default | Meaning |
| --- | --- | --- | --- |
| `free_limit` | bytes or a share | the larger of 1 GiB and 5 % | Below this much free space a node takes no new data in the groups it votes in. Bytes as a number (`2147483648`) or text with a unit (`"2GiB"`, `"500MB"`; KB, MB, GB, TB, KiB, MiB, GiB, TiB), a share of the volume (`"5%"`, `"2.5%"`), or `0` for no limit. |
| `check_interval_ms` | integer | 1000 | How often a node reads its volume's free space, 10 to 60000. A node that crosses the limit reports it at its next read ([ADR 0124](https://github.com/pierrejochem/lotse/blob/main/docs/adr/0124-a-node-reports-a-low-disk-at-once.md)). |

A node reads its volume every `check_interval_ms`. Below the limit it is low: the leaders of every group with a replica on it refuse produces, publishes and dead letters with `STORAGE_FULL`, which clients retry; reads, acks and metadata changes go on. It is no longer low once its free space is a tenth above the limit. The node tells the metadata group at once, so other nodes learn of it within a few seconds; the node itself refuses at once for the groups it leads. See [Nodes](nodes.md#a-node-low-on-disk).

## `[quotas]`

How the metadata leader counts storage quotas ([ADR 0147](https://github.com/pierrejochem/lotse/blob/main/docs/adr/0147-storage-quotas-per-tenant-and-prefix.md)); see [Storage quotas](storage-quotas.md).

| Key | Type, unit | Default | Meaning |
| --- | --- | --- | --- |
| `check_interval_ms` | integer, ms | 10000 | How often the metadata leader asks every node for its groups' sizes and counts each limit. A tenant may overshoot its limit by what it writes in about two of these. 1000 to 600000. |

## `[limits]`

What each node allows its clients ([ADR 0148](https://github.com/pierrejochem/lotse/blob/main/docs/adr/0148-throttling-byte-rates-and-connection-limits.md)); see [Throttling](throttling.md).

| Key | Type, unit | Default | Meaning |
| --- | --- | --- | --- |
| `connections_per_ip_per_s` | integer, connections per second | 100 | New client connections a node takes from one address per second; the next one waits for the following second, and closes if it is still over after 10 s; as many as the rate wait at a time, the rest close at once. 0 for no limit, at most 100000. |

## `[audit]`

How long the audit log keeps its records ([ADR 0149](https://github.com/pierrejochem/lotse/blob/main/docs/adr/0149-an-audit-log-in-a-replicated-hash-chained-group.md)); see [The audit log](audit.md). Only here: the API cannot change it. Use the same values on every node.

| Key | Type, unit | Default | Meaning |
| --- | --- | --- | --- |
| `retention_days` | integer, days | 365 | How long a record is kept. 1 to 36500. |
| `retention_bytes` | integer, bytes | none | How many bytes each replica keeps at most. |

## `[producers]`

How each partition keeps idempotent producers ([ADR 0110](https://github.com/pierrejochem/lotse/blob/main/docs/adr/0110-idle-producers-expire-and-a-full-partition-refuses-new-ones.md)). Use the same values on every node.

| Key | Type, unit | Default | Meaning |
| --- | --- | --- | --- |
| `max` | integer | 10000 | Producers a partition admits. While it knows this many, a new producer is refused with `PRODUCER_LIMIT` and its client retries. A known producer is never refused or forgotten to make room. |
| `expiration_ms` | integer, ms | 86400000 (a day) | How long a producer may write nothing to a partition before its leader forgets it. A retry after that is taken as a new batch. |

Both must be at least 1.

## `[auth]`

| Key | Type, unit | Default | Meaning |
| --- | --- | --- | --- |
| `required` | boolean | true | Clients must authenticate. With `false`, everyone may do everything. |
| `mtls` | boolean | true | A client certificate names its principal. |
| `scram` | boolean | true | SASL SCRAM-SHA-512, with users set at runtime. |
| `tokens` | boolean | true | SASL `LOTSE-TOKEN`: access tokens made at runtime sign in ([Access tokens](access-tokens.md)). |
| `admins` | list of strings | empty | Principals that are cluster admins from the start. Must not be empty while `required` is true. |
| `tenants` | list of strings | empty | Tenants besides `default` that exist from the start. |
| `max_session_s` | integer, s | 3600 | A session ends after this at the latest. |

With `required` true, at least one of `mtls`, `scram` and `oidc` must be on, and TLS is required: nodes prove who they are by their certificates.

### `[auth.oidc]`

Present only when tokens from an identity provider are accepted (SASL OAUTHBEARER).

| Key | Type | Default | Meaning |
| --- | --- | --- | --- |
| `issuer` | string, required | none | The issuer, as in the tokens' `iss`. |
| `audience` | string, required | none | The audience tokens must be for. |
| `principal_claim` | string | `sub` | The claim that names the principal. |
| `groups_claim` | string | `groups` | The claim that lists the user's groups. |
| `jwks_url` | URL | the issuer's discovery document | The key set's URL. |

See [Authentication and roles](authentication-and-roles.md).

## Environment variables

| Variable | Used by | Meaning |
| --- | --- | --- |
| `LOTSE_CONFIG` | every command that reads the file | The cluster file, when `--config` is not given. |
| `LOTSE_NODE` | `lotse run` | The node's id, when `--node` is not given. |
| `LOTSE_JOIN` | `lotse run` | `1` or `true` makes the node join a running cluster, like `--join`. |
| `LOTSE_LOG` | `lotse run` | The log filter, in the syntax of the `tracing` env filter. Default `info`. |
| `LOTSE_PASSWORD` | `lotse node` | The password for `--user`. |

A flag wins over the variable. The systemd unit and the container image use these variables ([ADR 0049](https://github.com/pierrejochem/lotse/blob/main/docs/adr/0049-packaging.md)).

## Commands

```text
lotse run   --config <cluster.toml> --node <id> [--join]
lotse certs --config <cluster.toml> [--days <n>]
lotse certs --config <cluster.toml> --client <principal> --out <dir> [--days <n>]
lotse certs --config <cluster.toml> --revoke <cert.pem>
lotse check --config <cluster.toml>
lotse node add    --config <cluster.toml> --node <id> [--peer <host:port> --client-addr <host:port>] <admin>
lotse node remove --config <cluster.toml> --node <id> <admin>
lotse node list   --config <cluster.toml> <admin>
lotse --version
```

`<admin>` is `--cert <file> --key <file>` (a client certificate) or `--user <name>` with the password in `LOTSE_PASSWORD`.

`lotse run` stops cleanly on Ctrl-C or SIGTERM, after handing the groups its node leads to other voters (at most 30 s). `lotse check` prints the node count, the TLS mode, the certificates on this machine that expire within 30 days, the retention defaults and the sign-in methods.
