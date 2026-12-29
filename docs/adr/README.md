# Architecture decision records

Each record states one decision: why it was needed, what was decided and what follows. Records are never rewritten to mean something else; a changed decision gets a new record that supersedes the old one ([ADR 0000](0000-record-architecture-decisions.md)). The [design document](../design.md) describes the current system; these records keep the reasons.

| # | Decision | Status |
| --- | --- | --- |
| 0000 | [Record architecture decisions](0000-record-architecture-decisions.md) | Accepted |
| 0001 | [One log engine for queues and streams](0001-one-log-engine-for-queues-and-streams.md) | Accepted |
| 0002 | [Multi-Raft with batching per node pair](0002-multi-raft-with-batching-per-node-pair.md) | Accepted |
| 0003 | [One broker process per node](0003-one-broker-process-per-node.md) | Accepted |
| 0004 | [Native protocol first, adapters later](0004-native-protocol-first-adapters-later.md) | Accepted |
| 0005 | [Exactly-once from the MVP](0005-exactly-once-from-the-mvp.md) | Accepted |
| 0006 | [Tokio behind a runtime seam](0006-tokio-behind-a-runtime-seam.md) | Accepted |
| 0007 | [Record format: fixed batch header and varint-delta records](0007-record-format-fixed-batch-header-and-varint-delta-records.md) | Accepted |
| 0008 | [Snapshots as state plus segment references](0008-snapshots-as-state-plus-segment-references.md) | Accepted |
| 0009 | [Own sans-I/O Raft core where the partition log is the Raft log](0009-own-sans-i-o-raft-core-where-the-partition-log-is-the-raft-log.md) | Accepted |
| 0010 | [Deterministic simulation and mutation checking](0010-deterministic-simulation-and-mutation-checking.md) | Accepted; seed count amended by 0027 |
| 0011 | [Flow control: throttle, never drop](0011-flow-control-throttle-never-drop.md) | Accepted, in part superseded by [0122](0122-a-node-low-on-disk-stops-new-data-in-its-groups.md), [0147](0147-storage-quotas-per-tenant-and-prefix.md) and [0148](0148-throttling-byte-rates-and-connection-limits.md) |
| 0012 | [Priorities as sub-logs; single active consumer on the leader](0012-priorities-as-sub-logs-single-active-consumer-on-the-leader.md) | Accepted |
| 0013 | [Cooperative, broker-side consumer group rebalancing](0013-cooperative-broker-side-consumer-group-rebalancing.md) | Accepted; coordinator placement amended by 0033 |
| 0014 | [Permissions per queue and stream, never per record](0014-permissions-per-queue-and-stream-never-per-record.md) | Accepted |
| 0015 | [Membership changes through learners and joint consensus](0015-membership-changes-through-learners-and-joint-consensus.md) | Accepted |
| 0016 | [Elections: check-quorum always on, pre-vote optional](0016-elections-check-quorum-always-on-pre-vote-optional.md) | Accepted |
| 0017 | [Linearizable reads: ReadIndex by default, leases opt-in](0017-linearizable-reads-readindex-by-default-leases-opt-in.md) | Accepted |
| 0018 | [Leader transfer with TimeoutNow](0018-leader-transfer-with-timeoutnow.md) | Accepted |
| 0019 | [Management console on a dedicated node with the user's identity](0019-management-console-on-a-dedicated-node-with-the-user-s-identity.md) | Accepted |
| 0020 | [Console user groups, role mapping and audit](0020-console-user-groups-role-mapping-and-audit.md) | Accepted |
| 0021 | [Metrics: admin API for the console, Prometheus for operations](0021-metrics-admin-api-for-the-console-prometheus-for-operations.md) | Accepted, carried out by 0117 |
| 0022 | [Brand: Lotse and the Fairway mark](0022-brand-lotse-and-the-fairway-mark.md) | Accepted |
| 0023 | [Persist the hard state after the log](0023-persist-the-hard-state-after-the-log.md) | Accepted |
| 0024 | [Tool-independent project memory and agent](0024-tool-independent-project-memory-and-agent.md) | Accepted |
| 0025 | [Frame-oriented network seam and Raft wire format](0025-frame-oriented-network-seam-and-raft-wire-format.md) | Accepted, in part changed by [0130](0130-node-links-notice-a-peer-that-went-away.md) |
| 0026 | [Native protocol: the first cut](0026-native-protocol-first-cut.md) | Accepted |
| 0027 | [Client simulation depth in CI](0027-client-simulation-depth-in-ci.md) | Accepted; job layout amended by 0030 |
| 0028 | [Idempotent producers](0028-idempotent-producers.md) | Accepted, in part superseded by [0110](0110-idle-producers-expire-and-a-full-partition-refuses-new-ones.md) |
| 0029 | [Transactions](0029-transactions.md) | Accepted |
| 0030 | [Client simulation in its own CI job](0030-client-simulation-in-its-own-ci-job.md) | Accepted |
| 0031 | [Queues: the first cut](0031-queues-first-cut.md) | Accepted |
| 0032 | [Publish: exchanges routed by the client](0032-publish-routed-by-the-client.md) | Accepted |
| 0033 | [Consumer groups: the first cut](0033-consumer-groups-first-cut.md) | Accepted, in part changed by [0125](0125-a-group-change-writes-only-the-members-it-changes.md) |
| 0034 | [The metadata group: resources created at runtime](0034-metadata-group.md) | Accepted |
| 0035 | [Deleting resources and changing settings](0035-deleting-resources-and-changing-settings.md) | Accepted; in part superseded by 0100 |
| 0036 | [DescribeMetrics and the console against a real cluster](0036-describemetrics-and-the-console-against-a-real-cluster.md) | Accepted, refined by 0117 |
| 0037 | [TLS and node identity](0037-tls-and-node-identity.md) | Accepted |
| 0038 | [Authentication](0038-authentication.md) | Accepted |
| 0039 | [Tenants and roles](0039-tenants-and-roles.md) | Accepted |
| 0040 | [Console sign-in](0040-console-sign-in.md) | Accepted |
| 0041 | [Console sessions in a sealed cookie, the sampler's client credentials, charts per user](0041-console-sessions-sampler-sign-in-and-charts-per-user.md) | Accepted |
| 0042 | [The console keeps its session key](0042-the-console-keeps-its-session-key.md) | Accepted |
| 0043 | [A cluster-wide viewer role](0043-cluster-viewer-role.md) | Accepted |
| 0044 | [Sign-ins in progress in a sealed cookie](0044-sign-ins-in-progress-in-a-sealed-cookie.md) | Accepted |
| 0045 | [Chart history coarser with age](0045-chart-history-coarser-with-age.md) | Accepted |
| 0046 | [Retention: trimming the log at snapshot points](0046-retention.md) | Accepted |
| 0047 | [The `lotse` binary: one cluster file, resources at runtime](0047-the-lotse-binary.md) | Accepted |
| 0048 | [Adding and removing nodes](0048-adding-and-removing-nodes.md) | Accepted, in part superseded by 0050 |
| 0049 | [Packaging: an image, a systemd unit, a Debian package and releases](0049-packaging.md) | Accepted |
| 0050 | [Rebalancing groups onto new nodes](0050-rebalancing-groups-onto-new-nodes.md) | Accepted, refined by [0113](0113-a-leader-hands-back-once-its-preferred-voter-is-steady.md) and [0115](0115-replication-changes-at-runtime.md) |
| 0051 | [A drained node stops](0051-a-drained-node-stops.md) | Accepted, in part superseded by [0105](0105-a-forgotten-node-stops-without-seeing-its-drain.md) |
| 0052 | [Rebalancing weighs moves by size](0052-rebalancing-weighs-moves-by-size.md) | Accepted |
| 0053 | [Snapshots travel in chunks](0053-snapshots-travel-in-chunks.md) | Accepted; in part superseded by 0099 and 0103 |
| 0054 | [A moved replica does not elect itself](0054-a-moved-replica-does-not-elect-itself.md) | Accepted |
| 0055 | [Dead-letter queues and message TTL](0055-dead-letter-queues-and-message-ttl.md) | Accepted |
| 0056 | [Client SDKs for the JVM](0056-client-sdks-for-the-jvm.md) | Accepted |
| 0057 | [Partitions verify transactions with the coordinator](0057-partitions-verify-transactions-with-the-coordinator.md) | Accepted |
| 0058 | [zstd and lz4 compression](0058-zstd-and-lz4-compression.md) | Accepted |
| 0059 | [ListOffsets](0059-list-offsets.md) | Accepted |
| 0060 | [Certificate renewal and revocation](0060-certificate-renewal-and-revocation.md) | Accepted |
| 0061 | [Optional codecs in the Java SDK](0061-optional-codecs-in-the-java-sdk.md) | Accepted |
| 0062 | [Transactional and group ids live in a tenant](0062-transactional-and-group-ids-live-in-a-tenant.md) | Accepted |
| 0063 | [Conditional delete](0063-conditional-delete.md) | Accepted |
| 0064 | [Purge and requeue](0064-purge-and-requeue.md) | Accepted |
| 0065 | [Pinned leaders](0065-pinned-leaders.md) | Accepted |
| 0066 | [Console actions: purge, requeue, move leader](0066-console-actions.md) | Accepted |
| 0067 | [Log compaction](0067-log-compaction.md) | Accepted |
| 0068 | [Connections end when their certificate expires](0068-connections-end-when-their-certificate-expires.md) | Accepted |
| 0069 | [Tenant incarnations](0069-tenant-incarnations.md) | Accepted |
| 0070 | [Revoking sessions by principal](0070-revoking-sessions-by-principal.md) | Accepted |
| 0071 | [Named idempotent producers](0071-named-idempotent-producers.md) | Accepted |
| 0072 | [Static group membership](0072-static-group-membership.md) | Accepted |
| 0073 | [Pattern subscriptions](0073-pattern-subscriptions.md) | Accepted |
| 0074 | [Adding partitions to a stream](0074-adding-partitions-to-a-stream.md) | Accepted |
| 0075 | [Queue acks in transactions](0075-queue-acks-in-transactions.md) | Accepted |
| 0076 | [Single active consumer](0076-single-active-consumer.md) | Accepted |
| 0077 | [Delayed delivery](0077-delayed-delivery.md) | Accepted |
| 0078 | [Queue priorities](0078-queue-priorities.md) | Accepted |
| 0079 | [Publish: routed by the node](0079-publish-routed-by-the-node.md) | Accepted; changed by 0101 |
| 0080 | [Kotlin layer: suspend functions on Dispatchers.IO](0080-kotlin-layer-on-dispatchers-io.md) | Accepted |
| 0081 | [User guides with mdBook on GitHub Pages](0081-user-guides-with-mdbook-on-github-pages.md) | Accepted |
| 0082 | [Simulations run on pull requests; merging needs a green CI](0082-simulations-run-on-pull-requests-and-merging-needs-green.md) | Accepted; amends 0027 and 0030; where the simulations run changed by 0088; required checks amended by 0153 |
| 0083 | [Client SDKs for C# and Node.js](0083-client-sdks-for-csharp-and-nodejs.md) | Accepted |
| 0084 | [Codecs in the C# SDK](0084-codecs-in-the-csharp-sdk.md) | Accepted |
| 0085 | [Codecs in the Node.js SDK](0085-codecs-in-the-nodejs-sdk.md) | Accepted |
| 0087 | [Group subscriptions are kept as named](0087-group-subscriptions-are-kept-as-named.md) | Accepted |
| 0088 | [Simulations gate the release, not the pull request](0088-simulations-gate-the-release.md) | Accepted; changes 0082; required checks amended by 0153 |
| 0089 | [Console users and access](0089-console-users-and-access.md) | Accepted |
| 0090 | [Revoking client certificates in the metadata group](0090-revoking-client-certificates-in-the-metadata-group.md) | Accepted |
| 0091 | [Client certificate inventory](0091-client-certificate-inventory.md) | Accepted |
| 0092 | [Requesting and signing client certificates](0092-requesting-and-signing-client-certificates.md) | Accepted, in part changed by [0123](0123-client-certificates-are-renewed-over-a-connection-made-with-them.md) |
| 0093 | [Rust 1.88 as the minimum version](0093-rust-1-88-as-the-minimum-version.md) | Accepted |
| 0094 | [Segment index files and reads without copies](0094-segment-index-files-and-reads-without-copies.md) | Accepted |
| 0095 | [A new group starts on its preferred node](0095-a-new-group-starts-on-its-preferred-node.md) | Accepted |
| 0096 | [Recorded certificates are checked; issuers by name and key identifier](0096-recorded-certificates-are-checked.md) | Accepted |
| 0097 | [A queue leader delivers only with a recent quorum](0097-a-queue-leader-delivers-only-with-a-recent-quorum.md) | Accepted |
| 0098 | [Compaction maps a bounded number of keys per sweep](0098-compaction-maps-a-bounded-number-of-keys-per-sweep.md) | Accepted |
| 0099 | [Snapshots live in files](0099-snapshots-live-in-files.md) | Accepted |
| 0100 | [Tombstones go once every node removed the files](0100-tombstones-go-once-every-node-removed-the-files.md) | Accepted |
| 0101 | [A publish refused by a node behind is sent again](0101-a-publish-refused-by-a-node-behind-is-sent-again.md) | Accepted |
| 0102 | [A leader probes after a conflict](0102-a-leader-probes-after-a-conflict.md) | Accepted |
| 0103 | [Snapshot chunks travel in a window](0103-snapshot-chunks-travel-in-a-window.md) | Accepted |
| 0104 | [Followers serve fetches in their zone](0104-followers-serve-fetches-in-their-zone.md) | Accepted, refined by [0116](0116-followers-answer-listoffsets-and-stop-serving-when-they-lag.md) |
| 0105 | [A forgotten node stops without seeing its drain](0105-a-forgotten-node-stops-without-seeing-its-drain.md) | Accepted |
| 0106 | [A requeue names its subscription](0106-a-requeue-names-its-subscription.md) | Accepted |
| 0107 | [Sequences belong to a stream's incarnation](0107-sequences-belong-to-a-stream-s-incarnation.md) | Accepted |
| 0108 | [A replica placed again starts from an empty log](0108-a-replica-placed-again-starts-from-an-empty-log.md) | Accepted |
| 0109 | [Deliveries are written to the log](0109-deliveries-are-written-to-the-log.md) | Accepted, refined by [0111](0111-checkouts-commit-with-new-data.md) and [0112](0112-a-resuming-consumer-names-what-it-holds.md) |
| 0110 | [Idle producers expire, and a full partition refuses new ones](0110-idle-producers-expire-and-a-full-partition-refuses-new-ones.md) | Accepted |
| 0111 | [Checkouts commit with new data](0111-checkouts-commit-with-new-data.md) | Accepted |
| 0112 | [A resuming consumer names what it holds](0112-a-resuming-consumer-names-what-it-holds.md) | Accepted |
| 0113 | [A leader hands back once its preferred voter is steady](0113-a-leader-hands-back-once-its-preferred-voter-is-steady.md) | Accepted |
| 0114 | [A stopping node hands its groups over first](0114-a-stopping-node-hands-its-groups-over-first.md) | Accepted |
| 0115 | [Replication changes at runtime](0115-replication-changes-at-runtime.md) | Accepted |
| 0116 | [Followers answer ListOffsets and stop serving when they lag](0116-followers-answer-listoffsets-and-stop-serving-when-they-lag.md) | Accepted |
| 0117 | [Prometheus metrics and health endpoints on every node](0117-prometheus-metrics-and-health-endpoints-on-every-node.md) | Accepted |
| 0118 | [Queue length limits](0118-queue-length-limits.md) | Accepted |
| 0119 | [Users request certificates in their own name](0119-users-request-certificates-in-their-own-name.md) | Accepted, in part changed by [0123](0123-client-certificates-are-renewed-over-a-connection-made-with-them.md) |
| 0120 | [Queue metrics per priority level and consumer state](0120-queue-metrics-per-priority-level-and-consumer-state.md) | Accepted |
| 0121 | [The console places partitions and lists open sessions](0121-the-console-places-partitions-and-lists-open-sessions.md) | Accepted |
| 0122 | [A node low on disk stops new data in its groups](0122-a-node-low-on-disk-stops-new-data-in-its-groups.md) | Accepted, in part changed by [0124](0124-a-node-reports-a-low-disk-at-once.md) |
| 0123 | [Client certificates are renewed over a connection made with them](0123-client-certificates-are-renewed-over-a-connection-made-with-them.md) | Accepted, in part changed by [0127](0127-rolling-upgrades-with-a-cluster-version-and-restart-turns.md) |
| 0124 | [A node reports a low disk at once](0124-a-node-reports-a-low-disk-at-once.md) | Accepted |
| 0125 | [A group change writes only the members it changes](0125-a-group-change-writes-only-the-members-it-changes.md) | Accepted, in part changed by [0127](0127-rolling-upgrades-with-a-cluster-version-and-restart-turns.md) |
| 0126 | [Reproducible releases, built by one script, for every init system](0126-reproducible-releases-built-by-one-script-for-every-init-system.md) | Accepted |
| 0127 | [Rolling upgrades with a cluster version and restart turns](0127-rolling-upgrades-with-a-cluster-version-and-restart-turns.md) | Accepted |
| 0128 | [A Helm chart whose pods take the restart turn](0128-a-helm-chart-whose-pods-take-the-restart-turn.md) | Accepted |
| 0129 | [A Kubernetes operator after the chart](0129-a-kubernetes-operator-after-the-chart.md) | Proposed |
| 0130 | [Node links notice a peer that went away](0130-node-links-notice-a-peer-that-went-away.md) | Accepted |
| 0131 | [Long release simulations run in parallel shards](0131-long-release-simulations-run-in-parallel-shards.md) | Accepted |
| 0132 | [The Rust client renews its certificate through a store on the runtime seam](0132-the-rust-client-renews-its-certificate-through-a-store-on-the-runtime-seam.md) | Accepted |
| 0133 | [Access tokens with fixed lifetimes](0133-access-tokens-with-fixed-lifetimes.md) | Accepted |
| 0134 | [`lotse mcp`, a separate command for AI agents](0134-lotse-mcp-a-separate-command-for-ai-agents.md) | Accepted |
| 0135 | [`alter_configs` asks for `confirm` when a setting can delete data](0135-alter-configs-asks-for-confirm-when-a-setting-can-delete-data.md) | Accepted |
| 0136 | [Message lifetime and delivery limit need `confirm` too](0136-message-lifetime-and-delivery-limit-need-confirm-too.md) | Accepted |
| 0137 | [The console ships in the release, with HTTPS of its own](0137-the-console-ships-in-the-release-with-https-of-its-own.md) | Accepted |
| 0138 | [Every release has its notes, and images are tagged by version](0138-every-release-has-its-notes-and-version-tagged-images.md) | Accepted |
| 0139 | [Nodes log their groups' elections and stalls](0139-nodes-log-their-groups-elections-and-stalls.md) | Accepted |
| 0140 | [The console has a navy primary action and red only for danger](0140-the-console-has-a-navy-primary-action-and-red-only-for-danger.md) | Accepted |
| 0141 | [Reads in the client's zone, with read-your-writes](0141-reads-in-the-client-s-zone-with-read-your-writes.md) | Accepted |
| 0142 | [The SDKs are released with the broker, on GitHub first](0142-the-sdks-are-released-with-the-broker-on-github-first.md) | Accepted |
| 0143 | [A round persists its groups together](0143-a-round-persists-its-groups-together.md) | Accepted |
| 0144 | [Groups elect after a second](0144-groups-elect-after-a-second.md) | Accepted |
| 0145 | [A node behind does not call a name unknown](0145-a-node-behind-does-not-call-a-name-unknown.md) | Accepted |
| 0146 | [Segments close by age](0146-segments-close-by-age.md) | Accepted |
| 0147 | [Storage quotas per tenant and name prefix](0147-storage-quotas-per-tenant-and-prefix.md) | Accepted |
| 0148 | [Throttling: byte rates and connection limits](0148-throttling-byte-rates-and-connection-limits.md) | Accepted |
| 0149 | [An audit log in a replicated, hash-chained group](0149-an-audit-log-in-a-replicated-hash-chained-group.md) | Accepted |
| 0150 | [Kafka clients speak to Lotse through listeners in the node](0150-kafka-clients-speak-to-lotse-through-listeners-in-the-node.md) | Accepted |
| 0151 | [Nodes tell each other which groups they lead](0151-nodes-tell-each-other-which-groups-they-lead.md) | Accepted |
| 0152 | [A node forwards an admin write with the principal](0152-a-node-forwards-an-admin-write-with-the-principal.md) | Accepted |
| 0153 | [The Kafka client suite is a required check](0153-the-kafka-client-suite-is-a-required-check.md) | Accepted; amends 0082 and 0088 |
| 0154 | [Kafka consumer groups on the coordinator](0154-kafka-consumer-groups-on-the-coordinator.md) | Accepted |
| 0155 | [Kafka transactions on the native coordinator](0155-kafka-transactions-on-the-native-coordinator.md) | Accepted |
| 0156 | [Kafka ACLs as a second authorization model](0156-kafka-acls-as-a-second-authorization-model.md) | Accepted |
| 0157 | [SCRAM-SHA-256 and PLAIN on Kafka listeners](0157-scram-sha-256-and-plain-on-kafka-listeners.md) | Accepted |
| 0158 | [Kafka client quotas map onto principal byte rates](0158-kafka-client-quotas-map-onto-principal-byte-rates.md) | Accepted |
| 0159 | [Kafka delegation tokens on access tokens](0159-kafka-delegation-tokens-on-access-tokens.md) | Accepted |
| 0160 | [Kafka elections and reassignments on pins and placements](0160-kafka-elections-and-reassignments-on-pins-and-placements.md) | Proposed |
| 0161 | [DeleteRecords writes a log start into the log](0161-delete-records-writes-a-log-start-into-the-log.md) | Proposed |
| 0162 | [gzip and snappy in the SDKs](0162-gzip-and-snappy-in-the-sdks.md) | Proposed |
| 0163 | [SCRAM's made-up salts are keyed under a cluster secret](0163-scram-made-up-salts-are-keyed-under-a-cluster-secret.md) | Proposed |
| 0164 | [A node behind does not call a cluster version unsupported](0164-a-node-behind-does-not-call-a-cluster-version-unsupported.md) | Proposed |
| 0165 | [A Kafka listener answers 29 for a name the principal may not describe](0165-a-kafka-listener-answers-29-for-a-name-the-principal-may-not-describe.md) | Proposed |
| 0166 | [Kafka share groups](0166-kafka-share-groups.md) | Proposed |
| 0167 | [A leader of an empty stream partition writes no no-op](0167-a-leader-of-an-empty-stream-partition-writes-no-no-op.md) | Proposed |
| 0168 | [Upstream Kafka client suites run on Kafka changes and releases](0168-upstream-kafka-client-suites-run-on-kafka-changes-and-releases.md) | Proposed |
| 0169 | [A `__consumer_offsets` topic in Kafka's format](0169-consumer-offsets-topic.md) | Proposed |

To add one: copy [template.md](template.md), take the next number, and link it here in the same change.
