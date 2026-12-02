# Kafka protocol, part 1: foundation — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Kafka clients connect to a Kafka listener of a Lotse node, sign in, read metadata, create and configure topics, produce and fetch, with Kafka's answers, behind a build feature that stays off until the whole Kafka project is done.

**Architecture:** A new I/O-free crate `lotse-kafka` holds Kafka's message codecs (generated from Apache Kafka 4.4.0's message definitions), the request and response frames, and the translation between Kafka's record batch header and Lotse's. In `lotse-server`, a Kafka connection task decodes Kafka frames and hands each request to the main loop as a `ClientRequest` in the Kafka dialect; there `client/kafka.rs` translates it to native requests that run through the same handlers (access checks, quotas, throttling, audit), and the connection's outbox translates the native answers back to Kafka's.

**Tech Stack:** Rust (workspace crates), `bytes`, `crc32c`, `sha2`, new `flate2` (gzip) and `snap` (snappy), `serde_json` in the generator; Python `confluent-kafka` (librdkafka) for the real-client smoke test.

**Spec:** `docs/superpowers/specs/2026-12-01-kafka-protocol-design.md`

**The whole project in five plans** (the spec's split, all shipped in one release, 0.5.0): 1. this plan; 2. consumer groups (classic, then KIP-848); 3. transactions; 4. admin, ACLs, quotas, PLAIN and SCRAM-SHA-256, tokens, gzip and snappy in the SDKs, MCP tools and the console; 5. share groups, the client test suites in CI, the guide, the release notes, and switching the listener on. Each gets its own plan once the one before it is merged.

## Global Constraints

- AGENTS.md holds: nothing above `lotse-rt` touches the real world; `BTreeMap`/`BTreeSet`, never `HashMap`; no `unsafe`; `cargo fmt --all` (max_width 120); `cargo clippy --workspace --all-targets -- -D warnings` clean; unit tests in `tests.rs` beside the code; simulations seeded through `lotse_sim::check_seeds`, their oracle written in the test.
- Kafka's message definitions are those of Apache Kafka **4.4.0** (`clients/src/main/resources/common/message/*.json`), vendored with their Apache-2.0 licence and a NOTICE line; never edited by hand.
- `ApiVersions` lists only the APIs Lotse answers, each with Kafka 4.4.0's `validVersions` (versions marked `latestVersionUnstable` left out), except `SaslHandshake`, which is 1 to 1.
- A Kafka offset is the Lotse offset; a Kafka leader epoch is the Raft term, at most `i32::MAX`.
- Every refusal uses Kafka's own error code and number.
- New formats (gzip and snappy batches, stored Kafka topic configs, batches above 1 MiB, `min.insync.replicas`) are written only from cluster version 0.5 (`version::KAFKA_SINCE`) and read either way; each has a test with 0.4 in force.
- Until plan 5, `lotse-node` takes a `[kafka]` section only when built with the cargo feature `kafka` (off by default) and the guide does not mention Kafka.
- Commits: author `Pierre Jochem <pierrejochem@msn.com>` (`git -c user.name="Pierre Jochem" -c user.email="pierrejochem@msn.com" commit`), imperative subject, a body that says why, no AI attribution or session trailers.
- Docs and messages in the brand voice: calm, exact, units named, no exclamation marks.

## Review Focus

1. A produce with `acks=0` gets no answer at all, and the connection's next request is still answered: a Kafka client with `acks=0` reads no produce response, so one sent would arrive as an answer to its next request. (Test in Task 8.)
2. A fetch whose range holds only batches that are not data (a term's first entry, a producer expiration, a Raft membership entry) moves the consumer on: each becomes an empty Kafka batch with its offsets, never dropped, or the client asks for the same offset forever. (Tests in Tasks 4 and 9.)
3. A request with an API key or version Lotse does not list: `ApiVersions` answers with version 0 and `UNSUPPORTED_VERSION` (35) plus the table, as Kafka does; anything else closes the connection. (Test in Task 3.)
4. Producer fields from Kafka: `producer_id` −1 (not idempotent) becomes Lotse's 0 and back; a Kafka batch naming producer id 0, which Lotse never hands out, is refused with `UNKNOWN_PRODUCER_ID` (59), never stored as "not idempotent". (Tests in Tasks 4 and 8.)
5. A stream whose name Kafka cannot spell (Kafka: `[a-zA-Z0-9._-]`, 1 to 249 characters, not `.` or `..`) is left out of a Kafka `Metadata` for all topics and is unknown by that name, so a Kafka client never receives a name it rejects. (Test in Task 7.)

---

### Task 1: Release 0.5 and the decision record

**Files:**
- Modify: `Cargo.toml` (workspace version 0.5.0), `Cargo.lock`, `console/web/openapi.json`, `packaging/helm/lotse/Chart.yaml` and every SDK version file `packaging/sdk-versions.sh` checks, as commit 87c7c18 did for 0.4.0
- Modify: `crates/lotse-server/src/version.rs`, `crates/lotse-server/src/version/tests.rs`
- Create: `docs/adr/0150-kafka-clients-speak-to-lotse-through-listeners-in-the-node.md`; Modify: `docs/adr/README.md` (index), `docs/design.md` (German: a section "Kafka-Protokoll"), `docs/status.md`

**Interfaces:**
- Produces: `pub const KAFKA_SINCE: u32 = cluster_version::of(0, 5);` in `version.rs`.

- [ ] **Step 1: Write the failing test** `kafka_formats_need_cluster_version_0_5` in `version/tests.rs`: `assert_eq!(KAFKA_SINCE, cluster_version::of(0, 5)); assert!(CLUSTER_VERSION >= KAFKA_SINCE);`
- [ ] **Step 2: Run it**: `cargo test -p lotse-server --lib version` → FAIL (`KAFKA_SINCE` not found).
- [ ] **Step 3: Raise the version to 0.5.0** everywhere 87c7c18 touched for 0.4.0 (simulation tests that set the cluster version to the current one follow by themselves), and add `KAFKA_SINCE` with a doc comment naming ADR 0150.
- [ ] **Step 4: Write ADR 0150** from `template.md`: context (drop-in replacement, the programme), decision (the spec's "Decided" sections in short: listeners per tenant, one namespace, header translation in the node, versions of Kafka 4.4.0, ACLs as a second model, sign-in, mappings, codecs, one release behind the `kafka` feature), consequences; MCP: no tools in this part, ACL tools come with plan 4. Add it to the index; add the German section to `docs/design.md`; one line in `status.md` under work in progress.
- [ ] **Step 5: Verify**: `cargo test -p lotse-server --lib version` → PASS; `packaging/sdk-versions.sh 0.5.0` → exit 0; `cargo clippy --workspace --all-targets -- -D warnings` → clean.
- [ ] **Step 6: Commit** "Raise the release to 0.5.0 for the Kafka protocol" (body: Kafka support writes new formats, which follow the cluster version; ADR 0150).

### Task 2: Kafka's messages, generated

**Files:**
- Create: `crates/lotse-kafka/` (library, `missing_docs` on): `Cargo.toml`, `src/lib.rs`, `src/wire.rs`, `src/messages/mod.rs` and one generated file per API under `src/messages/`, `src/tests.rs`
- Create: `crates/lotse-kafka/schema/` (the 4.4.0 JSON files, `LICENSE`, `NOTICE`, `VERSION` containing `4.4.0`)
- Create: `crates/lotse-kafka-gen/` (binary, `publish = false`): reads `schema/`, writes `src/messages/`
- Modify: `Cargo.toml` (members, `[workspace.dependencies]` `serde_json` if missing), `Makefile` (target `kafka-messages`), `.github/workflows/ci.yml` (check job: run the generator, then `git diff --exit-code crates/lotse-kafka/src/messages`), `AGENTS.md` (repository map and the command)

**Interfaces:**
- Produces in `lotse_kafka::wire`: `pub trait Encode { fn encode(&self, out: &mut BytesMut, version: i16); fn encoded_len(&self, version: i16) -> usize; }`, `pub trait Decode: Sized { fn decode(buf: &mut Bytes, version: i16) -> Result<Self, WireError>; }`, `pub enum WireError { Truncated, Invalid(&'static str), UnsupportedVersion { api_key: i16, version: i16 } }`, and readers and writers for Kafka's primitives (int8 to int64, uint16, varint, varlong, float64, bool, uuid as `[u8; 16]`, string, compact string, nullable forms, bytes, compact bytes, records as `Option<Bytes>`, arrays and compact arrays, tagged fields).
- Produces in `lotse_kafka::messages`: one `pub struct` per request and response (`ProduceRequest`, `ProduceResponse`, …, named as Kafka names them), nested structs as Kafka names them, each `Encode + Decode + Default + Clone + Debug + PartialEq`; `pub const API_KEY: i16`, `pub const VERSIONS: (i16, i16)` (stable range) and `pub const FLEXIBLE_FROM: i16` per request struct. Unknown tagged fields are kept in `pub unknown_tags: Vec<(u32, Bytes)>` and written back.

- [ ] **Step 1: Vendor the schema** from tag 4.4.0 (`git clone --depth 1 --branch 4.4.0 --filter=blob:none --sparse https://github.com/apache/kafka`, sparse path `clients/src/main/resources/common/message`), with Kafka's `LICENSE` and a `NOTICE` naming Apache Kafka.
- [ ] **Step 2: Write the failing tests** in `src/tests.rs`:
  - `primitives_round_trip`: every primitive through write and read; `varint` of `i32::MIN`, −1, 0, 300, `i32::MAX`; a compact string of length 0 is `0x01`; a null compact string is `0x00`.
  - `api_versions_request_v3_matches_kafka`: `ApiVersionsRequest { client_software_name: "lotse".into(), client_software_version: "1".into(), ..Default::default() }` at version 3 encodes to `[0x06, b'l', b'o', b't', b's', b'e', 0x02, b'1', 0x00]`.
  - `metadata_request_v12_matches_kafka`: one topic `{topic_id: [0; 16], name: Some("t")}`, `allow_auto_topic_creation: true`, `include_topic_authorized_operations: false` encodes to `[0x02, 0;16..., 0x02, b't', 0x00, 0x01, 0x00, 0x00]` (compact array of 1, uuid, compact nullable string, tags; then the two bools; then tags).
  - `unknown_tags_survive`: a flexible message decoded with an extra tag 7 encodes back byte for byte.
  - `every_message_round_trips` (generated by the generator into `src/messages/tests.rs`): for each message and each version in its range, a value with every field set that the version has decodes back equal, and `encoded_len` equals the bytes written.
- [ ] **Step 3: Run**: `cargo test -p lotse-kafka` → FAIL (crate or items missing).
- [ ] **Step 4: Implement `lotse-kafka-gen`**: parse each JSON (strip `//` comments first), resolve `commonStructs`, and emit Rust that honours `versions`, `nullableVersions`, `flexibleVersions`, `taggedVersions` with `tag`, `default` and `ignorable` (an ignorable field with a non-default value at a version without it is dropped on encode; a field that is not ignorable makes `encode` panic in debug and is a generator test). `"type": "records"` becomes `Option<Bytes>`. Emit for requests whose `listeners` include `broker`; leave out versions above `latestVersionUnstable`'s stable bound. Output is `rustfmt`-formatted and stable (sorted, no timestamps) so the drift check holds.
- [ ] **Step 5: Implement `wire.rs`** to make the primitive tests pass, then run the generator: `cargo run -p lotse-kafka-gen`.
- [ ] **Step 6: Verify**: `cargo test -p lotse-kafka` → PASS; running the generator twice leaves `git status` clean; clippy clean.
- [ ] **Step 7: Commit** "Generate Kafka's message codecs from Kafka 4.4.0" (body: generated rather than hand-written so every version and tagged field matches Kafka; the drift check keeps the checked-in code honest).

### Task 3: Kafka frames

**Files:**
- Create: `crates/lotse-kafka/src/frame.rs`, `crates/lotse-kafka/src/frame/tests.rs`

**Interfaces:**
- Consumes: Task 2's message structs and traits.
- Produces:
  - `pub struct RequestHeader { pub api_key: i16, pub api_version: i16, pub correlation_id: i32, pub client_id: Option<String> }`
  - `pub enum KafkaRequest { ApiVersions(ApiVersionsRequest), Metadata(MetadataRequest), … }`, one variant per API this plan answers; plans 2 to 5 add variants.
  - `pub enum Decoded { Request(RequestHeader, KafkaRequest), UnsupportedApiVersions(RequestHeader), Unsupported(RequestHeader) }`
  - `pub fn decode_request(frame: Bytes) -> Result<Decoded, WireError>`
  - `pub fn encode_response(header: &RequestHeader, response: &KafkaResponse) -> Bytes` (`KafkaResponse` mirrors `KafkaRequest`)
  - `pub fn api_versions_table() -> Vec<ApiVersion>` (the stable ranges of the variants `KafkaRequest` has, `SaslHandshake` 1 to 1)
  - `pub fn unsupported_api_versions(header: &RequestHeader) -> Bytes` (version 0 response, error 35, the table)

- [ ] **Step 1: Write the failing tests**:
  - `request_header_v2_for_flexible_versions`: a `MetadataRequest` v12 frame decodes with header v2 (client id, then tags); v8 with header v1.
  - `api_versions_answers_with_header_v0`: `encode_response` of an `ApiVersionsResponse` at v3 has no tag byte after the correlation id (Kafka's exception), every other flexible response has one.
  - `an_unknown_version_of_api_versions_gets_v0_and_the_table`: `ApiVersions` v9 decodes to `UnsupportedApiVersions`; `unsupported_api_versions` encodes `error_code` 35 and the table at version 0.
  - `an_unknown_api_key_or_version_is_unsupported`: key 999 and `Produce` v99 decode to `Unsupported`.
  - `the_table_lists_kafka_s_stable_ranges`: `Produce` 3 to 13, `Fetch` 4 to 18, `Metadata` 0 to 13, `ApiVersions` 0 to 5, `SaslHandshake` 1 to 1.
- [ ] **Step 2: Run**: `cargo test -p lotse-kafka frame` → FAIL.
- [ ] **Step 3: Implement** `frame.rs`. A frame here is what `Conn::recv` returns: the bytes after Kafka's 4-byte size, which `lotse-rt` already reads big-endian, as Kafka writes it.
- [ ] **Step 4: Verify**: `cargo test -p lotse-kafka` → PASS.
- [ ] **Step 5: Commit** "Decode Kafka request frames and encode their answers".

### Task 4: Batch header translation

**Files:**
- Create: `crates/lotse-kafka/src/batch.rs`, `crates/lotse-kafka/src/batch/tests.rs`, `crates/lotse-kafka/tests/data/` (golden batches)

**Interfaces:**
- Consumes: `lotse_record::{Batch, Attributes, Compression, HEADER_LEN}`.
- Produces:
  - `pub const KAFKA_HEADER_LEN: usize = 61;`
  - `pub fn to_kafka(batch: &Batch, out: &mut BytesMut)`: writes the Kafka batch (header rewritten, record block appended as stored).
  - `pub fn from_kafka(batch: Bytes) -> Result<Bytes, BatchError>`: one Kafka v2 batch to one Lotse batch; offsets and term are stamped later by the leader.
  - `pub enum BatchError { Truncated, Magic(i8), Checksum, ProducerIdZero, Compression(u8), Malformed(&'static str) }`
  - `pub(crate) fn crc_with_header(old_crc: u32, old: &[u8; 40], new: &[u8; 40], block_len: usize) -> u32`

Both checksums cover the same 40 header bytes (attributes, last offset delta, two timestamps, producer id, epoch, sequence, record count), in the same order and widths, followed by the record block: Lotse writes them little-endian, Kafka big-endian. CRC32C is linear over equal-length inputs, so `crc(new ‖ R) = crc(old ‖ R) ⊕ crc((old ⊕ new) ‖ 0ⁿ) ⊕ crc(0^(40+n))`; both extra terms are a CRC of 40 bytes shifted by `n` zero bytes (`crc32c::crc32c_combine`), computed without reading the block.

Field mapping: producer id 0 ↔ −1, producer epoch 0 with producer id 0 ↔ −1, base sequence of a batch without producer ↔ −1; attributes: compression (Lotse's codes ↔ Kafka's 0 none, 1 gzip, 2 snappy, 3 lz4, 4 zstd), transactional ↔ bit 4, control ↔ bit 5, Lotse's compacted bit 8 ↔ Kafka's delete horizon bit 6, timestamp type always create time (bit 3 clear). A Lotse batch whose kind is not data and that is not a transaction marker becomes a Kafka batch with record count 0 and an empty block, keeping base offset, last offset delta, timestamps and term; its CRC is computed over its 40 bytes. Transaction markers stay control batches (records rewritten in plan 3; here they become empty batches like the rest).

- [ ] **Step 1: Make the golden batches**: with `pip install --break-system-packages kafka-python` in the scratchpad, write three Kafka v2 batches with `kafka.record.default_records.DefaultRecordBatchBuilder` to `tests/data/`: plain with two records with keys and a header; idempotent (producer id 7, epoch 1, sequence 0); lz4. Record the script in `tests/data/README.md`.
- [ ] **Step 2: Write the failing tests**:
  - `a_kafka_batch_becomes_a_lotse_batch_with_a_valid_crc`: each golden batch through `from_kafka`, then `Batch::parse` succeeds (it checks the CRC), records equal Kafka's.
  - `a_lotse_batch_becomes_kafka_s_bytes_again`: `to_kafka(&parse(from_kafka(golden)))` equals the golden bytes except base offset and leader epoch.
  - `the_derived_crc_equals_a_computed_one`: for 1,000 random headers and blocks of 0 to 4,096 bytes (seeded), `crc_with_header` equals `crc32c` over the new header and block.
  - `no_producer_is_minus_one_in_kafka_and_zero_in_lotse`, `producer_id_zero_from_kafka_is_refused` (`ProducerIdZero`).
  - `a_batch_that_is_not_data_becomes_an_empty_kafka_batch`: a Raft control batch at offset 10 spanning 1 offset becomes record count 0, base offset 10, last offset delta 0, valid Kafka CRC (computed with `crc32c` in the test).
  - `the_record_block_is_not_copied_or_decoded`: `to_kafka` of an lz4 batch whose block is not valid lz4 still succeeds and carries the block unchanged.
- [ ] **Step 3: Run**: `cargo test -p lotse-kafka batch` → FAIL.
- [ ] **Step 4: Implement** `batch.rs`.
- [ ] **Step 5: Verify**: `cargo test -p lotse-kafka` → PASS. Mutation check: flip one bit of the shift length passed to the combine and confirm `the_derived_crc_equals_a_computed_one` fails (`scratchpad/mutate.sh`).
- [ ] **Step 6: Commit** "Translate between Kafka's batch header and Lotse's" (body: the record block passes through untouched; the CRC follows arithmetically, so a fetch never reads records to answer).

### Task 5: gzip and snappy as stored codecs

**Files:**
- Modify: `crates/lotse-record/src/lib.rs` (`Compression::Gzip`, `Compression::Snappy`, attribute codes, `compress` and `decompress`), `crates/lotse-record/src/tests.rs`, `Cargo.toml` (`flate2`, `snap` in `[workspace.dependencies]`), `crates/lotse-kafka/src/batch.rs` (mapping)

**Interfaces:**
- Produces: `Compression::Gzip` and `Compression::Snappy`; `Compression::needs_cluster_version(self) -> u32` (`KAFKA_SINCE`'s value for these two, 0 for the rest; `lotse-record` holds the number as a constant, as it may not depend on `lotse-server`).

Snappy as Kafka clients write it comes in two forms, and the leader's one decode (ADR 0058) accepts both: the Java client's xerial framing (magic `\x82SNAPPY\x00`, two big-endian i32 versions, then chunks of a big-endian i32 length and a raw snappy block) and librdkafka's raw snappy. `BatchBuilder` writes raw snappy. Decompression keeps the 16 MiB limit.

- [ ] **Step 1: Write the failing tests**: `gzip_and_snappy_round_trip`; `xerial_framed_snappy_decodes` (bytes from a golden batch made with `kafka-python` and the `python-snappy` package's xerial writer, or hand-built frame of two chunks); `a_gzip_bomb_is_refused` (a block that inflates past 16 MiB → `DecompressedTooLarge`); `new_codecs_need_cluster_version_0_5`.
- [ ] **Step 2: Run**: `cargo test -p lotse-record` → FAIL.
- [ ] **Step 3: Implement**; extend `lotse-kafka`'s mapping and its test `every_kafka_codec_maps_to_a_lotse_codec`.
- [ ] **Step 4: Verify**: `cargo test -p lotse-record -p lotse-kafka` → PASS; `make sdk-vectors` leaves `sdk/conformance` unchanged (the SDKs learn the codecs in plan 4).
- [ ] **Step 5: Commit** "Store gzip and snappy batches as they come".

### Task 6: Kafka listeners

**Files:**
- Modify: `crates/lotse-rt/src/lib.rs` (`Conn::server_name`), `crates/lotse-rt-tokio/src/net.rs`, `crates/lotse-rt-tokio/src/tls.rs`, `crates/lotse-sim/src/` (the simulated network records the name dialled)
- Modify: `crates/lotse-server/src/node.rs` (`NodeConfig::kafka`, opening listeners), `crates/lotse-server/src/lib.rs`
- Create: `crates/lotse-server/src/kafka.rs` (connection task), `crates/lotse-server/src/kafka/tests.rs`
- Modify: `crates/lotse-node/Cargo.toml` (feature `kafka`), `crates/lotse-node/src/config.rs`, `crates/lotse-node/src/config/tests.rs`
- Test: `crates/lotse-server/tests/kafka.rs` (new; Tasks 7 to 13 add to it), `crates/lotse-server/tests/tokio_cluster.rs`

**Interfaces:**
- Produces in `lotse-rt`: `fn server_name(&self) -> Option<String> { None }` on `Conn` (the TLS SNI the client sent).
- Produces in `lotse-server`:
  - `pub struct KafkaConfig { pub port: Option<u16>, pub listeners: Vec<KafkaListener> }` and `pub struct KafkaListener { pub tenant: String, pub port: Option<u16>, pub server_names: Vec<String>, pub advertise: String, pub auto_create_topics: bool }` (`advertise` a pattern with `{node}` and `{host}`, default `"{host}:{port}"`; `server_names` patterns with one leading `*`), `NodeConfig::kafka: Option<KafkaConfig>`.
  - `pub(crate) async fn kafka::serve<R: Runtime>(rt, conn, peer, listener: Arc<KafkaListener>, commands, net, stop, auth)`, the twin of `client::serve`: decodes Kafka frames, answers `ApiVersions` and the SASL requests itself (translated to the native `SaslHandshakeRequest`/`SaslAuthenticateRequest` that `Session` takes; mechanisms `SCRAM-SHA-512` and `OAUTHBEARER`, a client certificate signs in by itself), and passes the rest to `commands` as `ClientRequest` with `dialect: Dialect::Kafka(KafkaCall)`.
  - In `client.rs`: `pub(crate) enum Dialect { Native, Kafka(KafkaCall) }`, field `dialect` on `ClientRequest`.
- Cluster file (feature `kafka` only; without it, a `[kafka]` section is refused with "this build has no Kafka support"):

```toml
[kafka]
port = 9092                      # shared port, tenants told apart by TLS server name

[[kafka.listener]]
tenant = "payments"
server_names = ["payments-*.kafka.example.com"]
advertise = "payments-{node}.kafka.example.com:9092"
auto_create_topics = true        # default

[[kafka.listener]]
tenant = "billing"
port = 9093                      # a port of its own
```

A connection on the shared port whose server name matches no listener, or that sends none, is closed after the TLS handshake. Plain TCP only on loopback (ADR 0037), where a shared port serves the listener without `server_names`, if exactly one has none.

- [ ] **Step 1: Write the failing tests**:
  - `config/tests.rs`: `a_kafka_section_parses` (the example above), `two_listeners_on_one_port_need_server_names`, `a_listener_may_name_a_tenant_not_created_yet` (tenants are created at runtime, so the file cannot require one; until it exists the listener signs nobody in, answering `SASL_AUTHENTICATION_FAILED` (58), and the node logs it once), `without_the_feature_kafka_is_refused` (`#[cfg(not(feature = "kafka"))]`).
  - `tokio_cluster.rs`: `kafka_listeners_are_chosen_by_server_name`: one node, two listeners on a shared port; a TLS client sending SNI `payments-1.kafka.example.com` gets `ApiVersions` answered; SNI `other.example.com` is closed.
  - `kafka.rs` (simulation, few seeds): `api_versions_is_answered_before_sign_in`, `sasl_scram_sha_512_signs_in_over_kafka` (the native test user signs in with Kafka's `SaslHandshake` v1 and `SaslAuthenticate` v2, then `Metadata` is not refused for lack of a session).
- [ ] **Step 2: Run**: `cargo test -p lotse-server --test kafka` and `cargo test -p lotse-node --features kafka config` → FAIL.
- [ ] **Step 3: Implement**, in that order: `server_name` on the seam (rustls `ServerConnection::server_name()`; the simulation keeps the dialled host), config parsing, the node opening one `Link::Client` listener per distinct port, `kafka::serve`.
- [ ] **Step 4: Verify**: the tests above → PASS; `cargo test -p lotse-rt-tokio -p lotse-sim` → PASS.
- [ ] **Step 5: Commit** "Kafka listeners per tenant, by port or TLS server name".

### Task 7: The Kafka dialect in the main loop, and Metadata

**Files:**
- Create: `crates/lotse-server/src/client/kafka.rs`, `crates/lotse-server/src/client/kafka/tests.rs`
- Modify: `crates/lotse-server/src/client.rs` (`Outbox` in Kafka mode, `handle_one` dispatch)
- Test: `crates/lotse-server/tests/kafka.rs`

**Interfaces:**
- Consumes: Task 3's `KafkaRequest`/`KafkaResponse`, Task 6's `Dialect`.
- Produces:
  - `pub(crate) struct KafkaCall { pub header: lotse_kafka::RequestHeader, pub request: KafkaRequest, pub listener: Arc<KafkaListener> }`
  - `Outbox::kafka(listener: Arc<KafkaListener>) -> Outbox`: an outbox whose `push_applied` encodes nothing native; `Outbox::expect(correlation: u32, ctx: KafkaCtx)` registers how the native answer to that id becomes Kafka's, and `push_applied` then calls `KafkaCtx::answer(&Response) -> Option<Bytes>` (`None`: send nothing).
  - `pub(crate) enum KafkaCtx` with one variant per translated request, holding what the answer needs (api version, names in the client's order, topic ids, the listener).
  - `Clients::kafka(&mut self, call: KafkaCall, …)`: translates and calls `handle_one` with the native request, so access checks, audit and throttling apply; correlation ids pass through as `u32` bits.
  - `pub(crate) fn topic_id(resource_id: u64) -> [u8; 16]`: the first 16 bytes of SHA-256 of `b"lotse kafka topic id"` and the id little-endian, with the UUID version nibble set to 8 and the variant bits to `10`, so it is never Kafka's zero or one id. (Resource ids are never reused, ADR 0100; if the builder finds otherwise, add the tenant incarnation to the hash.)
  - `pub(crate) fn cluster_id(tenant: &str, incarnation: u64) -> String`: 22-character URL-safe base64 of 16 bytes of SHA-256 of `b"lotse kafka cluster id"`, the tenant and its incarnation.
  - `pub(crate) fn kafka_name_ok(name: &str) -> bool` (Review Focus 5).

Metadata: topics are the listener tenant's streams the principal may see; brokers are the nodes, each at its `advertise` address; partition leader epoch is the term (`leader_term`), replicas and ISR are the voters (the ISR is the voters the leader heard within an election timeout once Task 13 exists), offline replicas empty; `controller_id` the metadata group's leader; `cluster_id` per tenant. A missing name with `allow_auto_topic_creation` and the listener's `auto_create_topics`: the node sends a native `CreateStream` with the tenant's defaults, answers that topic with `LEADER_NOT_AVAILABLE` (5), and the client asks again, as against Kafka; without the right to create, `TOPIC_AUTHORIZATION_FAILED` (29). `DescribeCluster` answers from the same view.

- [ ] **Step 1: Write the failing tests**:
  - unit: `topic_ids_are_stable_and_never_zero_or_one`, `cluster_ids_differ_per_tenant_and_incarnation`, `kafka_names_follow_kafka_s_rule` (`"a.b-c_d"` yes; `""`, `"."`, `".."`, `"a/b"`, 250 characters no).
  - `kafka.rs`: `metadata_lists_the_tenant_s_streams_at_advertised_addresses` (two tenants, two listeners; each sees only its own streams; brokers carry `{node}` substituted; leader epoch equals the native `leader_term`); `a_stream_kafka_cannot_name_is_left_out`; `metadata_creates_a_missing_topic_when_allowed` (first answer `LEADER_NOT_AVAILABLE`, a later one lists it with the tenant's default partitions); `auto_create_respects_the_listener_setting_and_roles`; `a_kafka_request_refused_by_roles_is_in_the_audit_log`.
- [ ] **Step 2: Run** → FAIL. **Step 3: Implement.** **Step 4: Verify** → PASS, and `cargo test -p lotse-server --lib` → PASS (native paths unchanged).
- [ ] **Step 5: Commit** "Answer Kafka requests through the native handlers; Metadata first".

### Task 7a: Nodes tell each other which groups they lead

Maintainer's decision (2026-12-02): a Kafka `Metadata` answer names every partition's leader, also for groups the answering node does not host, because nodes tell each other which groups they lead.

**Files:** Modify `crates/lotse-server/src/wire.rs` (new node frame), `crates/lotse-server/src/node.rs` (send and receive), Create `crates/lotse-server/src/leaders.rs` (+ `leaders/tests.rs`); Modify `crates/lotse-server/src/client/kafka.rs` (Metadata uses it); Create `docs/adr/0151-nodes-tell-each-other-which-groups-they-lead.md`, Modify `docs/adr/README.md`, `docs/design.md` (German); Test `crates/lotse-server/tests/kafka.rs`

**Interfaces:**
- Produces: node frame `LeaderReport { groups: Vec<(GroupId, u64 /* term */)> }`, sent by a node for the groups it leads with a quorum heard within an election timeout (ADR 0095's rule), on every change of that set and every `LEADER_REPORT_INTERVAL = 2 s`, to every node of its view; written only while the cluster version is at least 0.5 (`KAFKA_SINCE`), read either way.
- Produces: `pub(crate) struct Leaders` with `fn report(&mut self, from: NodeId, groups: &[(GroupId, u64)], now: Instant)` and `fn leader(&self, group: GroupId, now: Instant) -> Option<(NodeId, u64)>`: per group the report with the highest term wins; an entry not refreshed within three intervals (6 s) is forgotten; a report from a node naming a group at a lower term than known is ignored; a node's report that leaves a group out removes that node's entry for it.
- Kafka `Metadata`: a hosted group answers from the replica as now; any other from `Leaders` (leader and term as the leader epoch); unknown → `LEADER_NOT_AVAILABLE` as now.

- [ ] **Step 1: Write the failing tests**: unit `the_highest_term_wins`, `a_stale_report_does_not_replace_a_newer_leader`, `an_entry_not_refreshed_is_forgotten`, `a_report_leaving_a_group_out_removes_it`; `kafka.rs` (4 nodes): `metadata_names_the_leader_of_a_group_this_node_does_not_host` (a stream with replication factor 1 on another node: leader and epoch match that node's replica), `metadata_follows_a_failover_within_three_intervals` (replication 3 on nodes 2 to 4, the leader crashes; node 1 names the new leader within 6 s of simulated time, never the crashed one after its entry ages out), `below_0_5_no_report_is_sent` (0.4 in force: no `LeaderReport` frame on the wire, Metadata answers as before).
- [ ] **Step 2: Run** → FAIL. **Step 3: Implement**, and write ADR 0151 (context: Kafka clients need every leader in Metadata; decision as above; alternatives the maintainer weighed: the preferred voter with KIP-951 hints, asking a voter on demand). **Step 4: Verify** → PASS; `LOTSE_SIM_SEEDS=500 cargo test -p lotse-server --release --test kafka --test membership` → PASS. Mutation check: let a lower term replace a higher one and confirm `a_stale_report_does_not_replace_a_newer_leader` fails.
- [ ] **Step 5: Commit** "Nodes tell each other which groups they lead".

### Task 7b: Forwarding an admin write with the principal

Maintainer's decision (2026-12-02): a node that is not the metadata leader forwards an admin write it takes from a Kafka client to the metadata leader in an internal request naming the signed-in principal, as Kafka forwards to its controller (KIP-590).

**Files:** Modify `crates/lotse-proto/src/messages.rs` and `lib.rs` (internal `Forward`, key 76), `crates/lotse-server/src/access.rs` (only node identities may send it; on plain TCP without peer identities, anonymous peers too, as for `AppendAudit`), Create `crates/lotse-server/src/client/forward.rs` (+ `forward/tests.rs`); Modify `crates/lotse-server/src/client/kafka.rs` (auto-create forwards); Create `docs/adr/0152-a-node-forwards-an-admin-write-with-the-principal.md`, Modify `docs/adr/README.md`, `docs/design.md`; Test `crates/lotse-server/tests/kafka.rs`, `crates/lotse-server/tests/access.rs`

**Interfaces:**
- Produces: `ForwardRequest { principal: String, mechanism: u8, idp_groups: Vec<String>, peer: String, request: Bytes }` (the inner request a whole native request frame) and `ForwardResponse { response: Bytes }`; internal, never in `ApiVersions` for clients; sent only while the cluster version is at least 0.5.
- The metadata leader runs the inner request through `handle_one` as that principal, so the access check, the audit record (the principal and the client's peer, not `node:<id>`) and the answer are the same as if the client had sent it there; only these inner requests are taken: `CreateStream` now, `DeleteResource`, `CreatePartitions`, `AlterConfigs` and the Kafka config change from Task 11; any other → `INVALID_REQUEST`. A `Forward` inside a `Forward` → `INVALID_REQUEST`.
- `Clients::forward(&mut self, request: Request, principal: &Principal, peer: &str, then: impl FnOnce(Response))`: proposes locally on the metadata leader, else sends `Forward` to it (leader unknown or not answering within the request timeout → the Kafka answer `LEADER_NOT_AVAILABLE`, and the client asks again).
- Auto-create (Task 7) uses `forward`; the pending-create guard holds until the forwarded answer arrives.

- [ ] **Step 1: Write the failing tests**: `access.rs` `a_client_cannot_send_forward` (a client certificate's `Forward` → `UNAUTHORIZED`, audited as denied), `forward_runs_as_the_named_principal` (a node forwards for a viewer: refused as that viewer would be; for a producer with the right: created, and the audit change record names the producer and the client's address); unit `only_listed_requests_are_forwarded`, `a_forward_inside_a_forward_is_refused`; `kafka.rs` (3 nodes) `auto_create_works_from_any_node` (a Kafka client talking only to a node that is not the metadata leader gets its topic within two Metadata retries).
- [ ] **Step 2: Run** → FAIL. **Step 3: Implement**, and write ADR 0152 (context, decision, the trust it adds: a node may act as any principal for these requests, which a node could already do by writing to groups it votes in; alternatives weighed: answering from the leader only, switching auto-create off). **Step 4: Verify** → PASS. Mutation check: accept `Forward` from a client and confirm `a_client_cannot_send_forward` fails.
- [ ] **Step 5: Commit** "A node forwards an admin write with the principal".

### Task 8: Produce

**Files:** Modify `crates/lotse-server/src/client/kafka.rs` (submodule `kafka/produce.rs`), `crates/lotse-server/src/client.rs` (`produce` takes already translated batches); Test `crates/lotse-server/tests/kafka.rs`

**Interfaces:**
- Consumes: Task 4's `from_kafka`, Task 7's `KafkaCtx`.
- Produces: `KafkaCtx::Produce { version: i16, topics: Vec<(String, Vec<i32>)>, acks: i16 }`.

Each Kafka batch becomes a Lotse batch (`from_kafka`) before the native `ProduceRequest` is built; a batch that does not translate fails its partition with `CORRUPT_MESSAGE` (2), `UNKNOWN_PRODUCER_ID` (59) for producer id 0, `UNSUPPORTED_COMPRESSION_TYPE` (76) for gzip or snappy below cluster version 0.5. `acks=1` is served as `acks=all` (stronger: committed on a quorum). `acks=0`: the request is served and `KafkaCtx::answer` returns `None`. Topics by name (Produce v13 by topic id: look up by `topic_id`). Native error codes map to Kafka's in one table in `kafka.rs` (`NOT_LEADER` → `NOT_LEADER_OR_FOLLOWER` 6, `UNKNOWN_RESOURCE` → `UNKNOWN_TOPIC_OR_PARTITION` 3, `DUPLICATE_SEQUENCE` → 46 or success as Kafka answers a duplicate, `OUT_OF_ORDER_SEQUENCE` → 45, `QUOTA_EXCEEDED` → `POLICY_VIOLATION` 44, `STORAGE_FULL` → `KAFKA_STORAGE_ERROR` 56, `REQUEST_TIMED_OUT` → 7, `UNAUTHORIZED` → `TOPIC_AUTHORIZATION_FAILED` 29, `PRODUCER_LIMIT` → `THROTTLING_QUOTA_EXCEEDED` 89 …); `throttle_time_ms` from the outbox's pause. Each answer names `base_offset`, `log_append_time_ms` −1 and `log_start_offset`.

- [ ] **Step 1: Write the failing tests** in `kafka.rs`: `a_kafka_produce_is_read_by_a_native_client` (keys, values, headers, timestamps equal); `acks_0_gets_no_answer_and_the_next_request_does` (Review Focus 1: produce with `acks=0` correlation 7, then `Metadata` correlation 8; the only frame back carries 8); `an_idempotent_retry_lands_once`; `producer_id_zero_is_refused`; `gzip_below_0_5_is_refused_and_from_0_5_stored` (cluster version 0.4 in force, then raised); `a_produce_without_the_producer_role_is_refused_with_29`; `a_full_quota_answers_44_and_a_throttled_one_carries_throttle_time`. Unit: `every_native_error_has_a_kafka_code` (iterates the native codes; none maps to `UNKNOWN_SERVER_ERROR` (−1) except those listed as having no Kafka equivalent in the table's doc).
- [ ] **Step 2: Run** → FAIL. **Step 3: Implement.** **Step 4: Verify** → PASS. Mutation check: answer `acks=0` with a response and confirm `acks_0_gets_no_answer_and_the_next_request_does` fails.
- [ ] **Step 5: Commit** "Kafka produce, idempotent, with Kafka's acks and error codes".

### Task 9: Fetch, ListOffsets and OffsetForLeaderEpoch

**Files:** Create `crates/lotse-server/src/client/kafka/fetch.rs`; Modify `crates/lotse-server/src/replica.rs` (term boundaries), `crates/lotse-log/src/` if the segment index lacks terms; Test `kafka.rs`, `replica/tests.rs`

**Interfaces:**
- Consumes: Task 4's `to_kafka`.
- Produces: `Replica::end_offset_for_term(&self, term: u64) -> Option<(u64, u64)>`: the largest term at most `term` the log holds and the offset after its last entry (Kafka's `OffsetForLeaderEpoch`); `None` below the log start (Kafka: `UNDEFINED_EPOCH_OFFSET`). `KafkaCtx::Fetch`, `KafkaCtx::ListOffsets`, `KafkaCtx::OffsetForLeaderEpoch`.

Fetch v4 to 18, by name or topic id; `max_wait_ms`, `min_bytes`, `max_bytes`, `partition_max_bytes` and `isolation_level` pass to the native fetch; the native answer's batches become Kafka's through `to_kafka` while the frame is assembled; `high_watermark` the commit index, `last_stable_offset`, `log_start_offset`; `aborted_transactions` from the native answer; `preferred_read_replica` from the native `preferred_replica` when the client sent `rack_id` (its zone); a fetch naming a `current_leader_epoch` above the term answers `UNKNOWN_LEADER_EPOCH` (74), below it `FENCED_LEADER_EPOCH` (74 and 75 as Kafka uses them). This task answers fetch sessions with `session_id` 0, which Kafka clients accept as "no session"; Task 10 adds them. ListOffsets: −1 latest, −2 earliest, −3 the offset of the largest timestamp, −4 as −2 and −5 as −1 (no tiered storage), a time as the native lookup.

- [ ] **Step 1: Write the failing tests**: `replica/tests.rs` `end_offset_for_term_names_the_term_s_last_offset` (terms 1, 1, 3, 3, 4: term 2 → (1, offset after term 1), term 5 → (4, end)); `kafka.rs` `a_native_produce_is_fetched_by_kafka`, `a_range_of_entries_that_are_not_data_moves_the_consumer_on` (Review Focus 2: a leader change puts a no-op between data; a Kafka consumer reading from 0 reaches the end, next offset increases each fetch), `read_committed_stops_at_the_last_stable_offset`, `fetch_by_topic_id`, `a_follower_in_the_client_s_rack_is_preferred`, `list_offsets_answers_all_five_specials`, `offset_for_leader_epoch_follows_raft_terms`, `a_stale_leader_epoch_is_fenced`.
- [ ] **Step 2: Run** → FAIL. **Step 3: Implement.** **Step 4: Verify** → PASS. Mutation check: drop non-data batches instead of turning them empty and confirm the Review Focus 2 test fails.
- [ ] **Step 5: Commit** "Kafka fetch, offsets by time and by leader epoch".

### Task 10: Fetch sessions (KIP-227)

**Files:** Create `crates/lotse-server/src/client/kafka/sessions.rs`, `…/kafka/sessions/tests.rs`; Test `kafka.rs`

**Interfaces:**
- Produces: `pub(crate) struct FetchSessions` (per node, keyed by session id, at most `MAX_FETCH_SESSIONS = 1000`, the least recently used evicted), `FetchSessions::apply(&mut self, id: i32, epoch: i32, changes: &FetchChanges) -> Result<SessionView, KafkaError>`.

A session holds the partitions and each one's last fetch offset and the high watermark and log start last sent; an incremental answer leaves out partitions with no news. Errors as Kafka: `FETCH_SESSION_ID_NOT_FOUND` (70), `INVALID_FETCH_SESSION_EPOCH` (71), `FETCH_SESSION_TOPIC_ID_ERROR` (106). Sessions belong to the node and the principal: another principal naming the id gets 70. A node's sessions are lost on restart; clients start over, as against Kafka.

- [ ] **Step 1: Write the failing tests**: unit `an_incremental_fetch_names_only_partitions_with_news`, `a_wrong_epoch_is_refused`, `the_oldest_session_goes_first`, `another_principal_cannot_use_a_session`; `kafka.rs` `a_consumer_with_sessions_reads_everything` (sessions on, three partitions, produce to one at a time).
- [ ] **Step 2: Run** → FAIL. **Step 3: Implement.** **Step 4: Verify** → PASS.
- [ ] **Step 5: Commit** "Kafka fetch sessions".

### Task 11: Topics: create, delete, partitions, configs

**Files:** Create `crates/lotse-server/src/client/kafka/topics.rs`, `crates/lotse-server/src/kafka_configs.rs` (+ `tests.rs`); Modify `crates/lotse-server/src/metadata.rs` (stored Kafka configs: `Change::SetKafkaConfigs`, next metadata tag, next snapshot section, written from 0.5), `crates/lotse-server/src/audit/changes.rs` (describe the change); Test `kafka.rs`, `metadata/tests.rs`

**Interfaces:**
- Produces: `pub(crate) enum ConfigMapping { Native(&'static str), Real(&'static str), Stored }` and `pub(crate) fn mapping(kafka_name: &str) -> ConfigMapping`; `Change::SetKafkaConfigs { resource_id: u64, configs: BTreeMap<String, Option<String>> }` (`None` deletes).

Mapping: `retention.ms`, `retention.bytes`, `cleanup.policy`, `segment.ms`, `delete.retention.ms` → the native settings of the same name; `max.message.bytes` and `min.insync.replicas` → real (Tasks 12 and 13); every other config Kafka 4.4.0 documents for topics → stored and reported with `source` `DYNAMIC_TOPIC_CONFIG`, its default reported otherwise with source `DEFAULT_CONFIG`; names Kafka does not know → `INVALID_CONFIG` (40). `CreateTopics` with `num_partitions` −1 and `replication_factor` −1 takes the tenant's defaults; manual `assignments` → `INVALID_REQUEST` (42) with the message that plan 4 places partitions (`AlterPartitionReassignments`); `validate_only` checks and writes nothing. `DeleteTopics` by name or id → native `DeleteResource`. Every topic write goes through `Clients::forward` (Task 7b), since Kafka admin clients send them to any broker. `CreatePartitions` → native. `DescribeConfigs`, `IncrementalAlterConfigs` (SET, DELETE, APPEND and SUBTRACT for list configs) and `AlterConfigs` → native `DescribeConfigs`/`AlterConfigs` plus the stored ones; a broker resource → `INVALID_REQUEST` until plan 4.

- [ ] **Step 1: Write the failing tests**: unit `every_documented_topic_config_has_a_mapping`, `unknown_configs_are_invalid`; `metadata/tests.rs` `kafka_configs_are_stored_from_0_5_only` (0.4 in force: refused; 0.5: in the snapshot and back); `kafka.rs` `create_topics_with_configs_shows_them_to_native_clients`, `create_topics_validate_only_writes_nothing`, `delete_topics_by_id`, `create_partitions_raises_the_count`, `incremental_alter_configs_sets_and_deletes`, `a_stored_config_is_reported_but_changes_nothing`, `manual_assignments_are_refused_for_now`, `changing_a_topic_s_configs_is_in_the_audit_log`.
- [ ] **Step 2: Run** → FAIL. **Step 3: Implement.** **Step 4: Verify** → PASS.
- [ ] **Step 5: Commit** "Kafka topic administration and topic configs".

### Task 12: `max.message.bytes` and a larger batch limit

**Files:** Modify `crates/lotse-record/src/lib.rs` (`MAX_BATCH_LEN` becomes the default `DEFAULT_MAX_BATCH_LEN = 1_048_592`, parsing takes a limit), `crates/lotse-log`, `crates/lotse-raft` and `crates/lotse-server/src/replica.rs` and `replica/snapshots.rs` (entries and chunks up to the cluster limit), `crates/lotse-server/src/audit.rs` (`BATCH_BYTES` from the limit), `crates/lotse-server/src/metadata.rs` (`max.message.bytes` per resource), `crates/lotse-node/src/config.rs` (`[cluster] max_batch_bytes`); Tests in each crate and `kafka.rs`

**Interfaces:**
- Produces: `[cluster] max_batch_bytes` (bytes, default 1,048,592: Kafka's default `max.message.bytes` 1,048,588 plus the 4 bytes Lotse's header is longer; 1,048,576 to 16,777,216); `NodeConfig::max_batch_bytes: usize`; per resource `max.message.bytes` (native setting too, set through `AlterConfigs`, at most the cluster limit). Kafka's `max.message.bytes` counts Kafka's header; the leader compares the Kafka batch's length with it before translation, and a native batch's length minus 4.

A batch above 1 MiB is taken only from cluster version 0.5 (a 0.4 node refuses longer entries); below it the limit stays 1 MiB whatever the file says. A batch over the topic's limit → native `MESSAGE_TOO_LARGE` (new code 37 with its Rust, Java, C# and Node.js constants and the conformance vectors via `make sdk-vectors`), Kafka `MESSAGE_TOO_LARGE` (10).

- [ ] **Step 1: Write the failing tests**: `lotse-record` `a_batch_up_to_the_given_limit_parses`; `replica/tests.rs` `an_entry_of_the_cluster_limit_replicates_and_snapshots`; `kafka.rs` `a_batch_of_kafka_s_default_limit_is_taken`, `a_batch_over_the_topic_s_limit_is_refused_with_10`, `above_1_mib_needs_0_5`; `audit` `audit_batches_follow_the_cluster_limit`.
- [ ] **Step 2: Run** → FAIL. **Step 3: Implement.** **Step 4: Verify** → `cargo test --workspace` PASS; `LOTSE_SIM_SEEDS=500 cargo test -p lotse-sim -p lotse-server --release` PASS. Mutation check: let a 0.4 cluster take a batch of 1 MiB + 1 and confirm `above_1_mib_needs_0_5` fails.
- [ ] **Step 5: Commit** "A cluster-wide batch limit and max.message.bytes per resource" (ADR 0150 already records why).

### Task 13: `min.insync.replicas`

**Files:** Modify `crates/lotse-server/src/replica.rs` (`propose_admitted` gate), `crates/lotse-server/src/metadata.rs` (setting), `crates/lotse-proto/src/lib.rs` (`NOT_ENOUGH_REPLICAS`, code 38, retriable), the SDKs' error constants, `sdk/conformance` via `make sdk-vectors`; Tests `replica/tests.rs`, `kafka.rs`, `crates/lotse-server/tests/clients.rs`

**Interfaces:**
- Produces: per resource `min.insync.replicas` (1 to the replication factor, default 1, native setting too, from 0.5); `Replica::in_sync(&self, now: Instant) -> usize` (the leader plus the voters it heard from within an election timeout); new data is refused with `NOT_ENOUGH_REPLICAS` (Kafka 19) while `in_sync < min.insync.replicas`, through the same gate as `STORAGE_FULL`; acks, markers, checkouts and metadata changes pass. Kafka's `Metadata` ISR becomes those voters.

- [ ] **Step 1: Write the failing tests**: `replica/tests.rs` `in_sync_counts_voters_heard_within_an_election_timeout`; `kafka.rs` `with_two_of_three_down_and_min_2_produce_answers_19`, `the_isr_shows_the_voters_heard`; `clients.rs` `a_native_produce_retries_not_enough_replicas_until_a_voter_returns`.
- [ ] **Step 2: Run** → FAIL. **Step 3: Implement.** **Step 4: Verify** → PASS. Mutation check: count all voters as in sync and confirm `with_two_of_three_down_and_min_2_produce_answers_19` fails.
- [ ] **Step 5: Commit** "min.insync.replicas refuses new data without enough voters".

### Task 14: A Kafka simulation under faults

**Files:** Create `crates/lotse-kafka/src/testing.rs` (feature `testing`: a small Kafka client on `lotse-rt` that signs in, reads metadata, produces idempotently and fetches, following leader changes); Modify `crates/lotse-server/tests/kafka.rs` (the simulation), `.github/workflows/release.yml` (the `kafka` simulation at 5,000 seeds), `docs/testing.md`, `AGENTS.md` (twelve becomes thirteen simulations)

**Interfaces:**
- Produces: `lotse_kafka::testing::Client<R: Runtime>` with `connect`, `produce(topic, partition, records) -> Result<i64, KafkaError>` (idempotent, retrying the same batch), `fetch(topic, partition, offset) -> Result<Vec<KafkaRecord>, KafkaError>`.

The simulation (`kafka_clients_keep_kafka_s_guarantees_under_faults`, `check_seeds`): three nodes, crashes, partitions, disk faults and leader changes; three Kafka producers and two Kafka consumers on two topics, one native producer on the same topics. Oracle in the test: every record whose produce was acknowledged is read exactly once per consumer pass, in each producer's order within a partition; no record appears that no producer sent; offsets rise; every fetched batch's CRC verifies with Kafka's algorithm, computed in the test.

- [ ] **Step 1: Write the simulation** and run it at 200 seeds: `LOTSE_SIM_SEEDS=200 cargo test -p lotse-server --release --test kafka` → find and fix what fails (each a bug until shown otherwise; say in the commit whether the code or the check was wrong).
- [ ] **Step 2: Run at CI depth**: `LOTSE_SIM_SEEDS=5000 cargo test -p lotse-server --release --test kafka` → PASS.
- [ ] **Step 3: Add it to the release workflow** like the audit simulation; update `docs/testing.md` and `AGENTS.md`.
- [ ] **Step 4: Commit** "Simulate Kafka clients under faults".

### Task 15: A real Kafka client against real nodes

**Files:** Create `tests/kafka-clients/test_basic.py`, `tests/kafka-clients/README.md`, `tests/kafka-clients/run.sh` (builds `lotse` with `--features kafka`, starts three nodes on loopback from a cluster file with a Kafka listener and makes a user, runs the tests); Modify `.github/workflows/ci.yml` (job `kafka-clients`: `pip install confluent-kafka==2.12.*`, then `run.sh`), `Makefile` (`kafka-clients-test`), `AGENTS.md` (commands, CI)

- [ ] **Step 1: Write the tests** with `confluent-kafka` (librdkafka): `test_admin_creates_and_describes_a_topic` (`AdminClient.create_topics`, `describe_configs`), `test_produce_and_consume` (1,000 messages, idempotent producer, `acks=all`, gzip, snappy, lz4 and zstd each; a consumer with `assign` reads them all in order), `test_offsets_for_times`, `test_sasl_scram_sha_512`, `test_auto_created_topic`.
- [ ] **Step 2: Run**: `make kafka-clients-test` → PASS (fix the server, never the test, where they disagree with what Kafka does; `kcat -L` output against Lotse can help).
- [ ] **Step 3: Verify the whole branch**: `cargo fmt --all --check`, `cargo clippy --workspace --all-targets -- -D warnings`, `cargo clippy -p lotse-node --all-targets --features kafka -- -D warnings`, `cargo test --workspace`, `cargo test -p lotse-node --features kafka`, `make sdk-test` (where the tools exist locally; otherwise CI), `cd console/web && npm run api` leaves no diff.
- [ ] **Step 4: Update** `docs/status.md` (Kafka part 1 built, behind the `kafka` feature; what plans 2 to 5 add), `docs/crates.md` (`lotse-kafka`, `lotse-kafka-gen`), `AGENTS.md` (map, current state). The guide stays silent.
- [ ] **Step 5: Commit** "Test Lotse with librdkafka" and open the pull request (title "Kafka protocol, part 1: foundation", body: what it adds, that the listener stays off until part 5, how it was verified), with the release workflow dispatched on the branch.
