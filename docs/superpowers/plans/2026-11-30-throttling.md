# Throttling Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Byte rates per tenant and per user within it, open-connection limits per principal and a new-connection rate per IP address, enforced on each node and slowed with `throttle_ms` as Kafka does.

**Architecture:** Limits live in the metadata state (like storage limits, ADR 0147) and reach every node through its applied view. Each node meters bytes in a sliding window per bucket, answers an over-rate request at once with `throttle_ms`, and holds that connection's data requests in that direction (and its queue pushes, for out) until the pause ends. Connection limits are checked at sign-in against the node's open-session registry; the per-IP rate in the accept loop.

**Tech Stack:** Rust (lotse-server, lotse-proto, lotse-client, lotse-mcp, lotse-node, lotse-console), Java 17 with the Kotlin layer, C# (.NET 10), Node.js (TypeScript), React 19.

**Spec:** `docs/superpowers/specs/2026-11-30-throttling-design.md`

## Global Constraints

- AGENTS.md rules 1 to 8: no `Instant::now`/`SystemTime::now`/`HashMap` above `lotse-rt` (`Clock` seam, `BTreeMap`); the user acts as themselves; safety rules mutation-checked; a changed decision gets an ADR.
- New formats are written only while the cluster version in force is at least 0.3 (`THROTTLING_SINCE = cluster_version::of(0, 3)`), read either way; a test runs with 0.2 in force. The release becomes 0.3.0.
- Rates count on each node. Traffic between nodes (`Principal::Node`) is never counted or limited; `Principal::Anonymous` has no per-principal limits (the per-IP rate still applies).
- Over a rate: never an error. The answer carries `throttle_ms`; in and out pause separately.
- Never held back: `Ack`, `Nack`, `Credit`, `EndTxn`, `AddPartitionsToTxn`, `GroupHeartbeat`, `CommitOffsets`, `Unsubscribe`, sign-in, admin and metadata requests.
- A group limit applies to each member on their own; a user's own limit overrides their groups'; of several groups' limits the most generous applies.
- Over an open-connection limit: sign-in refused with `CONNECTION_LIMIT` (36, retriable), connection closed.
- Who sets: tenant rates and connection limits a cluster admin; per-user rates in a tenant also a tenant admin of it, except one a cluster admin set.
- Brand voice: calm, exact, units named (bytes per second, connections, ms), no exclamation marks, no emoji.
- Any change to a request or answer regenerates `sdk/conformance` with `make sdk-vectors` in the same PR (the `ApiVersions` vector changes with every new key); a vector an SDK cannot decode yet waits for that SDK's task.
- Commits authored `Pierre Jochem <pierrejochem@msn.com>`, no AI trailers.

## Review Focus

1. A consumer whose publishes are throttled (in) keeps receiving and acking deliveries on the same connection: its queue drains. → Task 7 test `an_in_pause_lets_deliveries_and_acks_through`.
2. A client that ignores `throttle_ms` and keeps sending cannot grow the node's memory: once `MAX_HELD` requests wait, the node stops reading. → Task 6 test `a_client_that_ignores_throttle_stops_being_read`.
3. A throttled tenant does not slow another tenant's connections on the same node. → Task 13 simulation oracle.
4. A rate lowered, removed or a tenant deleted while a connection is paused: the pause ends on time and nothing stays held. → Task 6 test `a_pause_ends_after_its_limit_is_removed`.
5. A principal at its connection limit whose connection closes can sign in again at once (the count drops on close, also on a broken connection). → Task 8 test `a_closed_connection_frees_its_place`.

---

## Phase A: server, Rust client, tools, docs (one PR)

### Task 1: Raise the release to 0.3.0

**Files:** `Cargo.toml` (workspace version), `packaging/helm/lotse/Chart.yaml`, every SDK version (`packaging/sdk-versions.sh` lists them), `sdk/README.md`, `console/web/openapi.json` (`npm run api`), `crates/lotse-server/src/version.rs`, `docs/releases/0.3.0.md`.

**Interfaces:** Produces `pub const THROTTLING_SINCE: u32 = cluster_version::of(0, 3);` in `version.rs`.

- [ ] Step 1: Raise the versions; add `THROTTLING_SINCE`; write `docs/releases/0.3.0.md` (heading, one line "Throttling: byte rates and connection limits", filled in Task 14).
- [ ] Step 2: Run `packaging/sdk-versions.sh 0.3.0` and `cargo test -p lotse-server --lib version`. Expected: pass; fix any test pinned to 0.2 so it accepts 0.2 or newer (the check is wrong, not the code).
- [ ] Step 3: Commit "Raise the release to 0.3.0".

### Task 2: The meter

**Files:** Create `crates/lotse-server/src/throttle.rs` and `crates/lotse-server/src/throttle/tests.rs`; `lib.rs` adds `mod throttle;`.

**Interfaces — produces:**
- `pub(crate) const SAMPLES: usize = 11; pub(crate) const SAMPLE_MS: u64 = 1_000; pub(crate) const MAX_THROTTLE_MS: u32 = 10_000;`
- `pub(crate) struct Meter` with `fn record(&mut self, now_ms: u64, bytes: u64)`, `fn rate(&self, now_ms: u64) -> u64` (bytes per second over the window, the window measured from its oldest live sample to `now_ms`, at least one sample long) and `fn delay_ms(&self, now_ms: u64, limit: u64) -> u32`.
- Delay is Kafka's: with `O` the measured rate, `T` the limit and `W` the window length in ms, `delay = (O - T) * W / T` when `O > T`, else 0, capped at `MAX_THROTTLE_MS`; `limit == 0` is treated as no limit.

- [ ] Step 1: Tests in `throttle/tests.rs`:
```rust
#[test] fn under_the_limit_no_delay() { let mut m = Meter::default(); m.record(0, 500); assert_eq!(m.delay_ms(1_000, 1_000), 0); }
#[test] fn twice_the_limit_waits_one_window() { let mut m = Meter::default(); for s in 0..11 { m.record(s * 1_000, 2_000); } assert_eq!(m.rate(11_000), 2_000); assert_eq!(m.delay_ms(11_000, 1_000), 10_000); }
#[test] fn a_burst_passes() { let mut m = Meter::default(); for s in 0..10 { m.record(s * 1_000, 100); } m.record(10_000, 1_500); assert_eq!(m.delay_ms(10_500, 1_000), 0); }
#[test] fn old_samples_leave_the_window() { let mut m = Meter::default(); m.record(0, 1_000_000); assert_eq!(m.delay_ms(12_000, 1_000), 0); }
#[test] fn the_delay_is_capped() { let mut m = Meter::default(); m.record(0, u64::MAX / 4); assert_eq!(m.delay_ms(1, 1), MAX_THROTTLE_MS); }
```
- [ ] Step 2: `cargo test -p lotse-server --lib throttle` fails (no `Meter`).
- [ ] Step 3: Implement `Meter` (a `VecDeque<(u64 sample_start_ms, u64 bytes)>`, at most `SAMPLES`, saturating arithmetic).
- [ ] Step 4: Tests pass. Commit "Meter byte rates over a sliding window".

### Task 3: Limits in the metadata state

**Files:** `crates/lotse-server/src/metadata.rs`, `metadata/tests.rs`; `crates/lotse-auth/src/roles.rs` (derive `Ord` on `Subject` if missing).

**Interfaces — produces:**
- `pub(crate) struct Rate { pub(crate) in_bps: Option<u64>, pub(crate) out_bps: Option<u64>, pub(crate) by_cluster_admin: bool }`
- `MetadataState.rates: BTreeMap<(String, Option<Subject>), Rate>` (tenant; `None` the tenant's own rate, `Some` a user's or group's within it) and `MetadataState.connection_limits: BTreeMap<Option<Subject>, u32>` (`None` the default).
- `Change::SetRate { tenant: String, subject: Option<Subject>, in_bps: Option<u64>, out_bps: Option<u64>, by_cluster_admin: bool }` (tag 40; both `None` removes it) and `Change::SetConnectionLimit { subject: Option<Subject>, max: Option<u32> }` (tag 41; `None` removes it). Snapshot section 22. `MAX_SUBJECT_RATES: usize = 1_000` per tenant, `MAX_CONNECTION_LIMITS: usize = 10_000`; a change beyond them applies as nothing. A deleted tenant drops its rates.
- Written only when `writes(THROTTLING_SINCE)`.

- [ ] Step 1: Tests `rates_and_connection_limits_apply_and_round_trip` (set, change, remove; encode/decode of both changes; snapshot round trip), `a_deleted_tenant_drops_its_rates`, `rates_beyond_the_cap_are_not_kept`, `throttling_is_not_written_before_0_3` (with 0.2 in force the snapshot has no section 22 and the leader refuses to propose the changes, as `QUOTAS_SINCE` does).
- [ ] Step 2: They fail to compile. Step 3: implement, following `SetQuota` (apply, `change_bytes`, decode, snapshot section). Step 4: pass, plus `cargo test -p lotse-server --test metadata`. Commit "Keep rates and connection limits in the metadata state".

### Task 4: Resolving a principal's limits

**Files:** `throttle.rs` (+ tests).

**Interfaces — produces:**
- `pub(crate) enum Dir { In, Out }`
- `pub(crate) struct Limits { rates: BTreeMap<(String, Option<Subject>), Rate>, connections: BTreeMap<Option<Subject>, u32> }` built by `Limits::of(&MetadataState)`; carried in the node's view next to `quotas_full`.
- `fn tenant_rate(&self, tenant: &str, dir: Dir) -> Option<u64>`
- `fn user_rate(&self, tenant: &str, principal: &Principal, dir: Dir) -> Option<u64>`: the user's own (`Subject::User(name)`) if set for that direction, else the largest of their groups', else `None`; `None` for `Anonymous` and `Node`.
- `fn connection_limit(&self, principal: &Principal) -> Option<u32>`: user's own, else the largest of their groups', else the default; `None` for `Anonymous` and `Node`.

- [ ] Step 1: Tests `a_users_own_rate_wins_over_their_groups`, `the_most_generous_group_applies`, `anonymous_and_nodes_have_no_limits`, `the_default_connection_limit_applies_without_an_override`, `directions_resolve_on_their_own` (a user with only `in_bps` set falls back to groups for out).
- [ ] Step 2: fail. Step 3: implement. Step 4: pass. Commit "Resolve a principal's rates and connection limit".

### Task 5: Charging and `throttle_ms` in answers

**Files:** `throttle.rs`; `crates/lotse-server/src/node.rs` (shared `Throttles`); `client.rs` (Produce and Fetch answers), `client/publish.rs` (Publish answer).

**Interfaces — produces:**
- `pub(crate) struct Throttles` (`Mutex<BTreeMap<(String, Option<String>, Dir), Meter>>`: tenant, user name, direction) with `fn charge(&self, now_ms: u64, limits: &Limits, principal: &Principal, charges: &[(String /*tenant*/, u64 /*bytes*/)], dir: Dir) -> u32`: records every charge in the tenant's bucket and, when the principal has a user rate there, in its user bucket; returns the largest delay over the buckets touched. Buckets with no limit are not kept; a bucket untouched for a whole window is dropped.
- Charged: Produce, the batch bytes the node takes as leader, per resource's tenant (In); Publish, the message bytes once per routed queue's tenant (In), not per queue; Fetch, the batch bytes in the answer, per resource's tenant (Out). The returned delay goes into the answer's `throttle_ms`.

- [ ] Step 1: Tests in `client/tests.rs`: `an_over_rate_produce_is_answered_with_throttle_ms` (tenant `in_bps` 1,000; produce 30,000 bytes; answer `throttle_ms > 0`, error none, records written), `a_fetch_over_the_out_rate_carries_throttle_ms`, `a_users_rate_throttles_only_that_user`, `node_traffic_is_never_charged`, `a_publish_to_two_queues_is_charged_once`.
- [ ] Step 2: fail. Step 3: implement. Step 4: pass. Mutation: charge nothing for Publish → `a_publish...` or the over-rate test fails. Commit "Answer over-rate requests with throttle_ms".

### Task 6: Pausing a connection's data requests

**Files:** `client.rs` (`Outbox` gains `in_until` and `out_until`, `Mutex<Option<Instant>>`; `serve()` holds requests); tests in `client/tests.rs`.

**Interfaces — produces:** `Outbox::pause(&self, dir: Dir, until: Instant)` (keeps the later of the two), `Outbox::paused(&self, dir: Dir, now: Instant) -> bool`; `pub(crate) const MAX_HELD: usize = 64;`. A held request is dispatched in arrival order once its direction's pause ends; while `MAX_HELD` requests are held, `serve()` stops reading until one is dispatched. `Produce`/`Publish` are In, `Fetch` is Out; nothing else is ever held.

- [ ] Step 1: Tests: `a_produce_after_a_throttle_waits_for_the_pause` (second produce answered no earlier than `throttle_ms` after the first answer, virtual time), `acks_and_heartbeats_pass_a_pause`, `an_in_pause_does_not_hold_fetches`, `a_client_that_ignores_throttle_stops_being_read` (send 200 produces at once over the rate; the node holds at most `MAX_HELD`; all are answered in order once time passes), `a_pause_ends_after_its_limit_is_removed`.
- [ ] Step 2: fail. Step 3: implement. Step 4: pass. Mutation: hold `Ack` too → `acks_and_heartbeats_pass_a_pause` fails. Commit "Hold a throttled connection's data requests".

### Task 7: Queue deliveries

**Files:** `client/queues.rs`; tests in `client/tests.rs` or `tests/queues.rs`.

**Interfaces:** Consumes `Outbox::pause`/`paused`, `Throttles::charge`. Each pushed delivery's bytes are charged Out to the queue's tenant for the subscription's principal; a returned delay pauses the subscription's outbox Out. A dispatch round skips subscriptions whose outbox is paused Out (credit kept, nothing redelivered) and runs again when the pause ends.

- [ ] Step 1: Tests `deliveries_over_the_out_rate_pause_and_resume` (all messages arrive, none twice, later than without a limit), `an_in_pause_lets_deliveries_and_acks_through` (Review Focus 1: a consumer that also publishes over its in-rate drains its queue).
- [ ] Step 2: fail. Step 3: implement. Step 4: pass. Commit "Pause queue deliveries over the out-rate".

### Task 8: Connection limits

**Files:** `crates/lotse-proto/src/lib.rs` (`ErrorCode::CONNECTION_LIMIT = ErrorCode(36)`, retriable); `auth.rs` (`OpenSessions::count(&self, principal: &Principal) -> usize`); `client/session.rs` (check at SASL authenticate and at a certificate session's first request); `node.rs` accept loop and `NodeConfig.connections_per_ip_per_s: u32` (default 100; 0 none); `crates/lotse-node/src/config.rs` `[limits] connections_per_ip_per_s` (0 to 100,000); `packaging/cluster.toml.example`.

**Interfaces — produces:** a sign-in over `Limits::connection_limit` on that node answers `CONNECTION_LIMIT` and closes. Per IP: the accept loop keeps a one-second count per peer address (host, without port); a connection over the rate is delayed, not refused (spec decision 7): its task waits until its address is under the rate again before serving it, so the accept loop never blocks for other addresses, and closes it only if it is still over after `MAX_THROTTLE_MS`.

- [ ] Step 1: Tests `a_principal_at_its_limit_is_refused_at_sign_in`, `a_closed_connection_frees_its_place` (Review Focus 5, also a broken connection), `a_group_limit_counts_each_member_on_their_own`, `anonymous_sessions_are_not_counted`, `new_connections_over_the_ip_rate_wait_their_turn`, config `connections_per_ip_per_s_has_a_default_and_bounds`.
- [ ] Step 2: fail. Step 3: implement. Step 4: pass. Mutation: count across principals → the group test fails. Commit "Limit open connections per principal and new ones per address".

### Task 9: Setting and reading limits

**Files:** `crates/lotse-proto` (keys `ALTER_RATE` 71, `ALTER_CONNECTION_LIMIT` 72, `DESCRIBE_LIMITS` 73; messages; `samples.rs`); `crates/lotse-server/src/client/limits.rs` (+ `limits/tests.rs`); `access.rs`; dispatch in `client.rs`.

**Interfaces — produces:**
- `AlterRateRequest { tenant: String, subject: Option<SubjectRef>, in_bps: Option<u64>, out_bps: Option<u64> }`, `AlterConnectionLimitRequest { subject: Option<SubjectRef>, max: Option<u32> }`, both answered with `AdminResponse`; `SubjectRef { group: bool, name: String }` on the wire.
- `DescribeLimitsRequest { tenant: Option<String> }` → `DescribeLimitsResponse { error, leader_hint, rates: Vec<RateEntry { tenant, subject: Option<SubjectRef>, in_bps: Option<u64>, out_bps: Option<u64>, set_by_cluster_admin: bool }>, connection_limits: Vec<ConnectionLimitEntry { subject: Option<SubjectRef>, max: u32 }> }`, answered by any node from its applied state; a principal sees the rates of tenants it may see and the connection limits only as cluster admin or viewer, plus its own.
- Access: tenant rate and connection limits need cluster admin; a subject rate cluster admin or `Admin` on the tenant, and not one with `by_cluster_admin` unless cluster admin (checked in the handler against the record). Before 0.3: `UNSUPPORTED_VERSION`.
- Pure functions `alter_rate_change`, `alter_connection_limit_change`, `describe_limits_answer` as in `client/quotas.rs`.
- Regenerate `sdk/conformance` (Global Constraints); the samples for keys 71 to 73 are added with Phase B's SDK codecs.

- [ ] Step 1: Tests in `limits/tests.rs`: `a_tenant_admin_sets_a_users_rate`, `a_tenant_admin_cannot_change_a_cluster_admins_rate`, `only_a_cluster_admin_sets_tenant_rates_and_connection_limits`, `describe_shows_only_what_the_principal_may_see`, `refused_before_0_3`; proto round-trip tests.
- [ ] Step 2: fail. Step 3: implement. Step 4: pass; `make sdk-vectors-check` passes after regenerating. Mutation: drop the `by_cluster_admin` check → test fails. Commit "Set and read rates and connection limits".

### Task 10: The Rust client

**Files:** `crates/lotse-client/src/lib.rs` (`Connection` gains `in_until`, `out_until`), new admin calls; tests in `src/tests.rs` and `tests/`.

**Interfaces — produces:** before sending a `Produce`/`Publish` (In) or `Fetch` (Out) on a connection, the client waits until that direction's `until`; an answer's `throttle_ms > 0` sets it to now + `throttle_ms` (the later one wins). Waiting counts against the call's time budget and is never an error; `Client::throttled_ms_total(&self) -> u64` reports the time waited. `CONNECTION_LIMIT` at sign-in is retried with the existing backoff until the budget ends. Admin: `alter_rate(tenant, subject: Option<Subject>, in_bps, out_bps)`, `alter_connection_limit(subject, max)`, `describe_limits(tenant: Option<&str>)`.

- [ ] Step 1: Tests `the_client_waits_for_throttle_ms_before_the_next_produce`, `a_throttled_produce_does_not_delay_fetches`, `connection_limit_is_retried_until_time_runs_out`, `alter_and_describe_limits_reach_a_node`.
- [ ] Step 2: fail. Step 3: implement. Step 4: pass. Commit "Honour throttle_ms in the Rust client".

### Task 11: Metrics

**Files:** `ops.rs` (+ tests).

**Interfaces:** OpenMetrics gauges and counters: `lotse_rate_limit_bytes_per_second{tenant,subject,direction}`, `lotse_rate_bytes_per_second{tenant,subject,direction}` (measured, buckets with a limit only), `lotse_throttle_ms_total{tenant,direction}`, `lotse_connections_refused_total{reason="principal"|"address"}`, `lotse_connection_limit{subject}`.

- [ ] Step 1: Test `throttling_metrics_render`. Step 2: fail. Step 3: implement. Step 4: pass. Commit "Report rates and throttling on /metrics".

### Task 12: `lotse mcp` tools

**Files:** `crates/lotse-mcp/src/look.rs` (`describe_limits`), `change.rs` (`set_rate`, `set_connection_limit`), `src/tests.rs` (NAMES 28), `tests/tools.rs`.

- [ ] Step 1: Tests: names list; `rates_and_connection_limits_are_set_and_read_through_the_tools` against real nodes, including a viewer refused. Step 2: fail. Step 3: implement. Step 4: pass. Commit "Set and read limits through lotse mcp".

### Task 13: Simulation

**Files:** Create `crates/lotse-server/tests/throttling.rs`.

**Interfaces:** Oracle written in the test: over a long virtual run with faults (`check_seeds`), (a) a tenant limited to `R` bytes per second in gets, per node, at most `R × (window + 1 s)` more than `R × elapsed` taken; (b) another tenant on the same nodes without a limit is never answered with `throttle_ms > 0`; (c) every queue message of the throttled tenant is delivered and acked, none twice; (d) every held request is answered.

- [ ] Step 1: Write `throttled_tenants_drain_and_others_are_untouched`. Step 2: run at 300 seeds. Step 3: mutation: skip the hold (answer at once) → (a) fails. Step 4: commit "Simulate throttling under faults". Add it to `release.yml` as `throttle-simulation` (5,000 seeds; build and reproduce need it) and to AGENTS.md and `docs/testing.md`.

### Task 14: Docs

**Files:** `docs/adr/0148-throttling-byte-rates-and-connection-limits.md` (+ index), `docs/design.md` (German: Flow Control & Quotas table and text, the line that connection limits use `throttle_ms` changed to refusal at sign-in), `docs/guide/src/admin/throttling.md` (+ `SUMMARY.md`), `docs/guide/src/.../cluster-file.md` (`[limits]`), `docs/status.md` (limits by design: per node, Publish only on the receiving node, mixed tenants on one connection; request rate not built), `AGENTS.md`, `docs/releases/0.3.0.md`.

- [ ] Step 1: Write them. Step 2: `cargo test --workspace --no-fail-fast` and `cargo clippy --workspace --all-targets -- -D warnings`. Expected: green. Commit "Document throttling". Open PR A; dispatch the release workflow.

## Phase B: SDKs and console (second PR, after PR A merges)

### Task 15: Vectors and the Node.js SDK

**Files:** `crates/lotse-proto/src/samples.rs` (samples for 71 to 73), `sdk/conformance` (`make sdk-vectors`); `sdk/node/src` (keys, messages, `CONNECTION_LIMIT`, `throttle_ms` per connection and direction, `alterRate`, `alterConnectionLimit`, `describeLimits`, `throttledMsTotal`); tests in `sdk/node/test`.

- [ ] Tests mirroring Task 10's four, plus vectors. Commit "Throttling in the Node.js SDK".

### Task 16: Java and Kotlin

**Files:** `sdk/java/src/main/java/dev/lotse/{proto,client}`, tests; `sdk/kotlin` (`suspend` wrappers).

- [ ] Same tests as Task 15 in `ProducerTest`/`AdminTest`; Kotlin `limitsAreSetAndReadFromACoroutine`. Commit "Throttling in the Java SDK and the Kotlin layer".

### Task 17: C#

**Files:** `sdk/csharp/src/Lotse.Proto`, `Lotse.Client`; tests.

- [ ] Same tests. Commit "Throttling in the C# SDK".

### Task 18: Console

**Files:** `crates/lotse-console` (model `RateLimit`, `ConnectionLimit`; trait `set_rate`, `set_connection_limit`; native and demo; `api.rs` POST `/api/v1/clusters/{cluster}/rates` and `/connection-limits`; `tests/native.rs`), `console/web` (`npm run api`; `useSetRate`, `useSetConnectionLimit`; tenants page: in and out rate with the measured rate, per-user rates; people page: connection limits; tests).

- [ ] Tests: native `rates_show_on_tenants`, web `Tenants` rates render and set in MB/s, people page connection limit set and removed. Mutation: native `set_rate` a no-op → native test fails. Commit "Show and set rates and connection limits in the console". Open PR B; dispatch the release workflow.
