# Kafka protocol, part 4: admin, ACLs, sign-in and the SDKs — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Everything else a Kafka client or tool sends works as Apache Kafka 4.4.0 answers it: Kafka ACLs as a second authorization model, SCRAM-SHA-256 and PLAIN sign-in, client quotas, user SCRAM credentials and delegation tokens, leader and reassignment requests, `DeleteRecords`, the describe requests for producers, transactions and log dirs. The native SDKs read gzip and snappy and gain group admin calls; `lotse mcp` and the console get the ACL surface. All behind the `kafka` feature, off until part 5.

**Architecture:** Each Kafka admin request is checked as Kafka checks it, then runs as the native request it maps to, as the signed-in principal in the listener's tenant, through the handlers of parts 1 to 3 (`client/kafka/*.rs`). Two things are new in kind. ACLs are a second model next to role bindings, stored in the metadata group and combined in one place (`Access::may`), so every protocol gets one answer per resource: a role or an ACL allows, an ACL deny refuses. `DeleteRecords` needs a logical log start per partition, written as one control batch every replica applies; Lotse still trims whole segments.

**Tech Stack:** Rust (workspace crates); generated messages of `lotse-kafka` (Kafka 4.4.0, all already generated); Python `confluent-kafka` 2.12 for the real-client suite; Java 17, .NET 10 and Node.js 20+ SDKs.

**Spec:** `docs/superpowers/specs/2026-12-01-kafka-protocol-design.md` (sections "Authorization", "Sign-in", "Mapped onto what exists", "Codecs", "Left to the builder"). Part 1's plan (`2026-12-01-kafka-foundation.md`), part 2's (`2026-12-03-kafka-groups.md`) and part 3's (`2026-12-09-kafka-transactions.md`) show the structure this builds on. This plan assumes part 3 (PR #177) is merged; start from `main` after it.

## Global Constraints

- Everything in the Global Constraints of parts 1 to 3 holds: AGENTS.md rules, Kafka 4.4.0's definitions and `validVersions` (no `latestVersionUnstable`), Kafka's own error codes and numbers, the `kafka` feature off until part 5, the guide silent about Kafka, commits as `Pierre Jochem <pierrejochem@msn.com>` with no AI attribution, the brand voice (UI copy).
- An API enters the `ApiVersions` table in the task that answers it (part 1's Task 3 ruling).
- New formats are written only from cluster version 0.5 (`version::KAFKA_SINCE`) and read either way; each has a test with 0.4 in force. In this plan: ACL records and their snapshot section, the SHA-256 credential on a user, a token's SCRAM credentials, the log-start control batch. Every Kafka request that would write one answers `UNSUPPORTED_VERSION` (35) while 0.4 is in force and writes nothing; reads that need no new format work.
- ACL semantics are Kafka's `AclAuthorizer`: resource types Topic, Group, Cluster, TransactionalId, DelegationToken; pattern types Literal and Prefixed (a literal `*` matches every name of its type); operations All, Read, Write, Create, Delete, Alter, Describe, ClusterAction, DescribeConfigs, AlterConfigs, IdempotentWrite, CreateTokens, DescribeTokens; permission Allow or Deny; principal `User:<name>` or `Group:<name>` (or `User:*`); host an address or `*`. Implications: Allow on `All` allows every operation; Allow on Read, Write, Delete or Alter allows Describe; Allow on AlterConfigs allows DescribeConfigs; a Deny on `All` denies every operation, and a Deny on an operation denies only that operation (and `All`), never what it implies, as `AclAuthorizer` checks it (Task 1 ruling). Kafka's Cluster resource is the listener's tenant (spec).
- Where neither a role nor an ACL allows, the request is refused (`allow.everyone.if.no.acl.found` never applies); an ACL never grants managing ACLs or role bindings (spec): `CreateAcls`, `DeleteAcls`, `DescribeAcls` and role bindings need a tenant admin or cluster admin role, whatever ACLs hold.
- ACLs of one tenant never apply to or show in another.
- Every refusal is audited as a denial in the listener's tenant; every change is a `Change::Attributed` (ADR 0149).
- Native requests added here take the next free API keys (79 and up) and tags; `make sdk-vectors` after any message change, never edit `sdk/conformance` by hand.
- MCP follows the features (AGENTS.md): Task 14.

## Review Focus

1. An ACL deny beats a role that allows, and a prefixed deny beats a literal allow; a deny on `All` for `User:*` locks everyone out of one topic, cluster admins included only where Kafka's rule says so (spec: an ACL deny refuses even what a role allows). (Tests in Task 3.)
2. A principal holding an ACL `All` on the Cluster resource still cannot create, delete or describe ACLs or bind roles; only a role makes an admin. (Test in Task 3 and Task 4.)
3. A user whose password was set before 0.5 has no SHA-256 credential: SCRAM-SHA-256 fails exactly as a wrong password does (no hint), SCRAM-SHA-512 and PLAIN work, and setting the password again gives both. (Tests in Tasks 5 and 6.)
4. SASL PLAIN is refused when the connection is not TLS, and a PLAIN failure answers `SASL_AUTHENTICATION_FAILED` (58) without saying whether the user exists. (Test in Task 6.)
5. After `DeleteRecords`, a fetch below the new log start answers `OFFSET_OUT_OF_RANGE`, `ListOffsets` earliest is the new start, a leader failover and a restart keep it, a delete beyond the high watermark is refused, and a stream's retention, compaction and read_committed fetch carry on unchanged. (Tests in Task 11.)

---

### Task 1: The Kafka ACL model, free of I/O

**Files:**
- Create: `crates/lotse-auth/src/acl.rs`
- Modify: `crates/lotse-auth/src/lib.rs` (`pub mod acl`), `crates/lotse-auth/src/tests.rs`

**Interfaces:**
- Produces in `lotse-auth::acl`:
  - `pub enum ResourceType { Topic, Group, Cluster, TransactionalId, DelegationToken }`, `pub enum PatternType { Literal, Prefixed }`, `pub enum AclOperation { All, Read, Write, Create, Delete, Alter, Describe, ClusterAction, DescribeConfigs, AlterConfigs, IdempotentWrite, CreateTokens, DescribeTokens }`, `pub enum Permission { Allow, Deny }`, each with `code(self) -> u8` and `from_code(u8) -> Option<Self>` using Kafka's codes (`AclOperation`: 2 All … 12 IdempotentWrite, 13 CreateTokens, 14 DescribeTokens; `PatternType`: 3 Literal, 4 Prefixed; `Permission`: 2 Deny, 3 Allow; `ResourceType`: 2 Topic, 3 Group, 4 Cluster, 5 TransactionalId, 6 DelegationToken).
  - `pub struct Acl { pub resource_type: ResourceType, pub resource_name: String, pub pattern: PatternType, pub principal: String, pub host: String, pub operation: AclOperation, pub permission: Permission }` (ordered, `Eq`, `Ord`), `Acl::is_valid(&self) -> bool` (a Cluster resource named `kafka-cluster`; no empty name or principal; principal `User:` or `Group:` prefixed; names and principals at most 4,096 bytes).
  - `pub struct Acls { pub acls: BTreeSet<Acl> }` with `pub fn decide(&self, who: &Who<'_>, host: &str, op: AclOperation, resource: ResourceType, name: &str) -> Decision` where `pub enum Decision { Allowed, Denied, NoMatch }`: `Denied` if any matching deny covers `op` (a deny covers its own operation and `All`; a deny on `Describe` does not deny `Read`), else `Allowed` if any matching allow covers `op` (its own operation, `All`, or one that implies it), else `NoMatch`. A principal matches `User:<name>`, `User:*`, or `Group:<g>` for a group of `who`.
  - `pub struct AclFilter { pub resource_type: Option<ResourceType>, pub resource_name: Option<String>, pub pattern: Option<PatternType>, pub matching: bool, pub principal: Option<String>, pub host: Option<String>, pub operation: Option<AclOperation>, pub permission: Option<Permission> }` with `matches(&self, acl: &Acl) -> bool`: a `None` matches anything; `matching` is Kafka's `Match` pattern filter (a literal, `*` or prefixed ACL that covers `resource_name`).

- [ ] **Step 1: Write the failing tests** in `tests.rs`: `literal_allow_matches_only_that_name`, `star_literal_matches_every_name`, `prefixed_allow_matches_names_with_the_prefix`, `deny_beats_allow_at_any_pattern`, `allow_all_allows_every_operation`, `allow_read_implies_describe_but_not_write`, `allow_alter_configs_implies_describe_configs`, `a_deny_on_describe_leaves_an_allowed_read_allowed`, `filters_match_by_every_field_and_none_matches_all`, `a_match_filter_covers_literal_star_and_prefix_acls`, `deny_all_denies_everything`, `group_principals_match_the_whos_groups`, `a_host_other_than_the_request_does_not_match`, `an_acl_for_another_resource_type_never_matches`, `invalid_acls_are_rejected` (Cluster name other than `kafka-cluster`, empty principal, principal without `User:` or `Group:`).
- [ ] **Step 2: Run**: `cargo test -p lotse-auth acl` → FAIL (module missing).
- [ ] **Step 3: Implement** the types and `decide` following Kafka's `AclAuthorizer.authorize`: collect matching ACLs for the resource (literal exact, `*`, prefixed by `starts_with`), principal and host filters, then apply deny-first; an allow covers `op` when its operation is `All`, `op` itself, or one that implies it (Read, Write, Delete, Alter imply Describe; AlterConfigs implies DescribeConfigs).
- [ ] **Step 4: Run** → PASS; mutation check: let allow win over deny, a test fails.
- [ ] **Step 5: Commit** "Model Kafka ACLs in lotse-auth".

### Task 2: ACLs in the metadata group, with native requests

**Files:**
- Modify: `crates/lotse-server/src/metadata.rs` (`Change::AddAcls { acls: Vec<Acl> }`, `Change::RemoveAcls { acls: Vec<Acl> }`, state `acls: BTreeMap<String, Acls>` by tenant, encode/decode tags after `AlterTopic`'s 45, a snapshot section after 24, `writes_kafka` gate), `crates/lotse-server/src/audit/changes.rs`
- Modify: `crates/lotse-proto/src/lib.rs` and `messages.rs` (`ApiKey::CREATE_ACLS` 79, `DESCRIBE_ACLS` 80, `DELETE_ACLS` 81, each with request and response; `AclBinding` and `AclFilter` types), `crates/lotse-proto/examples/vectors.rs`, `sdk/PROTOCOL.md`
- Create: `crates/lotse-server/src/client/acls.rs` (serving the three native requests), wire into `client.rs`
- Modify: `crates/lotse-server/src/access.rs` (`check`: ACL requests need `Admin` on the tenant, which only tenant and cluster admin roles give)
- Modify: `crates/lotse-client/src/lib.rs` (`create_acls`, `describe_acls`, `delete_acls`)
- Test: `crates/lotse-server/tests/access.rs`, `crates/lotse-server/tests/metadata.rs`

**Interfaces:**
- Consumes: Task 1's `Acl`, `Acls`, `AclFilter`.
- Produces: `Client::create_acls(&self, tenant: &str, acls: Vec<Acl>) -> Result<(), Error>`, `describe_acls(&self, tenant: &str, filter: AclFilter) -> Result<Vec<Acl>, Error>`, `delete_acls(&self, tenant: &str, filters: Vec<AclFilter>) -> Result<Vec<Vec<Acl>>, Error>` (the deleted ones per filter, all of one request in one metadata change); `MetadataState::acls_of(tenant) -> &Acls`.

- [ ] **Step 1: Write the failing tests**: `metadata.rs`: `acls_are_kept_per_tenant`, `adding_an_acl_twice_keeps_one`, `removing_what_is_not_there_changes_nothing`, `acls_survive_a_snapshot_and_replay`, `acls_are_not_written_while_0_4_is_in_force` (the native handler answers `UNSUPPORTED_VERSION`, the state unchanged); `access.rs`: `only_admins_manage_acls` (consumer, producer, viewer refused; tenant admin of the tenant may, tenant admin of another tenant may not, cluster admin may), `an_acl_all_on_the_cluster_does_not_make_an_admin` (Review Focus 2, with the ACL enforcement of Task 3 still off here: the request needs the role), `describe_acls_shows_only_the_requested_tenant`, `a_delete_returns_what_it_removed_per_filter`, `acl_changes_are_audited_with_the_principal`.
- [ ] **Step 2: Run** → FAIL.
- [ ] **Step 3: Implement** the changes (applied like `SetBindings`, validated with `Acl::is_valid`, at most 10,000 ACLs per tenant, refusing a request over it with `INVALID_REQUEST`), the three handlers on the metadata leader (forwarded as other admin writes are, `client/forward.rs`, ADR 0152), the client calls; `make sdk-vectors`.
- [ ] **Step 4: Run**: the new tests, `cargo test -p lotse-server -p lotse-proto -p lotse-client`, `make sdk-vectors-check` → PASS.
- [ ] **Step 5: Commit** "Store Kafka ACLs in the metadata group".

### Task 3: One answer: a role or an ACL allows, an ACL deny refuses

**Files:**
- Modify: `crates/lotse-server/src/access.rs` (`may`, `may_on`, `check_group_id`, `describe_group_id`, `describe_transactional_id`, `check`), `crates/lotse-server/src/client/kafka*.rs` where a Kafka request names its resource and operation, `crates/lotse-server/src/audit/*` (a denial names the ACL when one denied)
- Modify: `crates/lotse-server/tests/access_sim.rs` (the access simulation covers roles and ACLs together)
- Create: `docs/adr/0156-kafka-acls-as-a-second-authorization-model.md`
- Modify: `docs/design.md` (German), `docs/adr/README.md`

**Interfaces:**
- Consumes: Task 1's `Acls::decide`, Task 2's `acls_of`.
- Produces in `access.rs`: `Access::may_acl(&self, p: &Principal, host: &str, op: Operation, resource: ResourceType, tenant: &str, name: &str) -> bool`, which is `false` when `decide` is `Denied`, `true` when the role grants `op` (`may`) or `decide(.., kafka_op(op), ..)` is `Allowed`, `false` otherwise; `fn kafka_op(op: Operation) -> AclOperation` for native requests: `Describe`→Describe, `Read`→Read, `Write`→Write, `Admin`→Alter; and `fn may_kafka(&self, p: &Principal, host: &str, op: AclOperation, resource: ResourceType, tenant: &str, name: &str) -> bool` for the Kafka translation, which names the Kafka operation itself (Create, Delete, AlterConfigs, DescribeConfigs, IdempotentWrite on the Cluster for an idempotent producer without `Write` on a topic, as Kafka) and maps it to the role operation for the role half (Create, Delete, Alter, AlterConfigs → `Admin`; DescribeConfigs → `Describe`; IdempotentWrite → `Write`).
- Every existing call of `may` for a Kafka-translated request goes through `may_acl`/`may_kafka`; native requests too (spec: "for every protocol"), with the principal's host the peer address.

- [ ] **Step 1: Write the failing tests** (`access.rs`): `an_acl_allow_grants_what_no_role_does`, `an_acl_deny_refuses_what_a_role_allows` (a consumer role plus a Deny Read on `User:alice` for topic `t`: refused; other topics still allowed), `a_prefixed_deny_beats_a_literal_allow`, `a_deny_for_user_star_refuses_cluster_admins_too` (ruling: the deny applies to everyone including admins, as Kafka's super.users aside; Lotse has no super users and ADR 0156 says so), `an_acl_on_another_tenants_name_never_applies`, `an_idempotent_producer_needs_write_on_the_topic_or_idempotent_write_on_the_cluster`, `acl_allow_for_a_group_principal_reaches_idp_group_members`, `without_a_role_or_an_acl_the_request_is_refused`, `a_refused_request_is_audited_as_a_denial_naming_the_acl`; simulation: extend the access simulation with random `AddAcls`/`RemoveAcls` interleaved with binding changes, oracle written in the test: a request is allowed iff (some binding allows or some allow ACL covers it) and no deny ACL covers it, evaluated from the test's own model of what was applied.
- [ ] **Step 2: Run** → FAIL.
- [ ] **Step 3: Implement** `may_acl` and route every authorization of the Kafka translation and the native handlers through it; the principal's host is the connection's peer address (`Conn::peer`); `Describe` on a resource the principal may not see stays "unknown to it" (a topic denied Describe by ACL is `UNKNOWN_TOPIC_OR_PARTITION` where Kafka answers `TOPIC_AUTHORIZATION_FAILED`: keep Kafka's by request, as parts 1 to 3 do).
- [ ] **Step 4: Run**: `cargo test -p lotse-server --test access`, `LOTSE_SIM_SEEDS=500 cargo test -p lotse-server --release --test access_sim` → PASS. Mutation checks: (a) skip the deny check, (b) let an ACL allow bypass the tenant, (c) evaluate ACLs for `ClusterAdmin` operations: each fails a test.
- [ ] **Step 5: ADR 0156**: the two models and their combination, the operation mapping table, no super users, hosts, why ACLs never grant admin; design.md "Autorisierung"; README index.
- [ ] **Step 6: Commit** "Combine roles and Kafka ACLs in one check".

### Task 4: `CreateAcls`, `DescribeAcls`, `DeleteAcls`

**Files:**
- Create: `crates/lotse-server/src/client/kafka/acls.rs`
- Modify: `crates/lotse-server/src/client/kafka.rs` (dispatch), `crates/lotse-kafka/src/frame.rs` (`ApiVersions` entries with Kafka's `VERSIONS`), `crates/lotse-kafka/src/testing.rs` (client calls)
- Test: `crates/lotse-server/tests/kafka.rs`

**Interfaces:**
- Consumes: Task 2's `Client::{create_acls, describe_acls, delete_acls}`, Task 3.
- Produces: Kafka's three requests, answered as `KafkaApis.handleCreateAcls`, `handleDescribeAcls`, `handleDeleteAcls`: `ALTER` on the Cluster resource for create and delete, `DESCRIBE` on it for describe, each meaning a tenant admin or cluster admin role (Global Constraints), else `CLUSTER_AUTHORIZATION_FAILED` (31) for the whole request; per creation `INVALID_REQUEST` (42) for an invalid ACL (resource type `Any` or `Unknown`, pattern type `Any` or `Match`, a wildcard in a literal name other than `*`, an empty principal, operation or permission `Any`/`Unknown`, a principal not `User:` or `Group:`), `UNSUPPORTED_VERSION` for pattern types at version 0; Kafka's `Match` filter (pattern type 1) maps to the filter's `matching` flag.

- [ ] **Step 1: Write the failing tests** (`tests/kafka.rs`, with `lotse-kafka`'s test client): `create_then_describe_returns_the_acl`, `describe_filters_by_resource_principal_operation_and_pattern`, `delete_returns_the_matching_acls_per_filter`, `a_match_filter_returns_literal_star_and_prefix_matches`, `an_invalid_acl_answers_42_and_creates_nothing_else_of_the_request` (Kafka answers per creation: valid ones are created), `a_non_admin_gets_31_for_all_three`, `acls_are_per_listener_tenant`, `acls_are_refused_with_35_while_0_4_is_in_force`, `acl_denials_and_changes_are_audited`.
- [ ] **Step 2: Run** → FAIL.
- [ ] **Step 3: Implement** each request's checks in Kafka's order, translation to Task 2's calls, `UNSUPPORTED_VERSION` below cluster version 0.5; add the three to the `ApiVersions` table.
- [ ] **Step 4: Run**: `cargo test -p lotse-server --test kafka acl` → PASS; `LOTSE_SIM_SEEDS=500 cargo test -p lotse-server --release --test kafka` → PASS.
- [ ] **Step 5: Commit** "Serve Kafka's ACL requests".

### Task 5: SCRAM-SHA-256

**Files:**
- Modify: `crates/lotse-auth/src/scram.rs` (generic over the hash: `pub enum ScramHash { Sha256, Sha512 }`, `ScramCredential::new(hash, ..)`, `ScramServer::new(hash)`, `ScramClient::new(hash, ..)`; key lengths 32 or 64; `from_salted(hash, salted_password, salt, iterations)` for Task 7), `crates/lotse-auth/src/tests.rs`
- Modify: `crates/lotse-server/src/metadata.rs` (`users` keeps both: `users: BTreeMap<String, UserCredentials { sha512: ScramCredential, sha256: Option<ScramCredential> }>`; `Change::SetUser { user, credential, credential_256: Option<ScramCredential> }` written with the second only from cluster version 0.5; snapshot reads old and new), `crates/lotse-server/src/client/session.rs` and `auth.rs` (`SCRAM-SHA-256` in the mechanism list of a Kafka listener only; native listeners keep offering SCRAM-SHA-512, OAUTHBEARER and `LOTSE-TOKEN`), `crates/lotse-proto/src/lib.rs` (`session_mechanism::SCRAM_SHA_256 = 5`, `PLAIN = 6` reserved here for Task 6; `AlterUser` tag for the second credential), `crates/lotse-client/src/lib.rs` (`alter_user` derives both when the cluster is at 0.5), `crates/lotse-console` (derives both in the browser: `console/web/src/scramCredential.ts`)
- Modify: `crates/lotse-server/src/audit.rs` (`mechanism_name`), `docs/adr/0157-scram-sha-256-and-plain-on-kafka-listeners.md`
- Test: `crates/lotse-auth/src/tests.rs`, `crates/lotse-server/tests/auth.rs`, `crates/lotse-server/tests/kafka.rs`

**Interfaces:**
- Produces: `ScramCredential::new(hash: ScramHash, password: &str, salt: &[u8], iterations: u32)`; the existing SHA-512 callers pass `ScramHash::Sha512`; `MetadataState::user_credential(user, hash) -> Option<&ScramCredential>`.

- [ ] **Step 1: Write the failing tests**: `lotse-auth`: `sha256_scram_round_trips_between_client_and_server`, `sha256_matches_the_rfc_7677_test_vector`, `a_sha256_credential_has_32_byte_keys_and_is_invalid_with_64`, `the_sha512_flow_is_unchanged` (the existing vectors still pass); server: `a_user_set_before_0_5_cannot_sign_in_with_sha256_and_gets_the_wrong_password_error` (Review Focus 3), `setting_the_password_stores_both_from_0_5_and_only_sha512_before`, `a_kafka_listener_offers_sha256_sha512_and_oauthbearer_but_not_plain_yet`, `a_native_listener_does_not_offer_sha256`, `a_snapshot_with_both_credentials_round_trips_and_an_old_one_reads`; `tests/kafka.rs`: `a_kafka_client_signs_in_with_scram_sha_256` (`kafka-clients`' `sasl.mechanism=SCRAM-SHA-256` is exercised in Task 16; here the test client).
- [ ] **Step 2: Run** → FAIL.
- [ ] **Step 3: Implement** the generic hash (`sha2::Sha256` next to `Sha512`, `pbkdf2` generic over it), the stored second credential, the Kafka listener's mechanism list from `Listener` (`session.rs` `mechanisms()` takes the dialect), the session mechanism code and audit name `SCRAM-SHA-256`, the console and client derivation of the second credential.
- [ ] **Step 4: Run**: `cargo test -p lotse-auth -p lotse-server --test auth`, `cd console/web && npm run typecheck && npm test` → PASS. Mutation: verify the SHA-256 proof against the SHA-512 stored key, a test fails.
- [ ] **Step 5: ADR 0157** (decisions of this task and Task 6) and the design.md row; **Commit** "Sign in to a Kafka listener with SCRAM-SHA-256".

### Task 6: SASL PLAIN

**Files:**
- Modify: `crates/lotse-server/src/client/session.rs` (`PLAIN` on Kafka listeners over TLS only), `crates/lotse-auth/src/scram.rs` (`ScramCredential::matches_password(&self, hash, password: &str) -> bool`, constant time), `crates/lotse-server/src/audit.rs`
- Test: `crates/lotse-server/tests/auth.rs`, `crates/lotse-server/tests/kafka.rs`

**Interfaces:**
- Consumes: Task 5's `user_credential`, `session_mechanism::PLAIN`.
- Produces: PLAIN checked against the stored SCRAM-SHA-512 credential: derive `SaltedPassword` from the presented password with the credential's salt and iterations, compare the derived stored key in constant time. The authorization identity must be empty or equal the user, as Kafka's `PlainSaslServer`.

- [ ] **Step 1: Write the failing tests**: `plain_signs_in_with_the_scram_password`, `plain_is_not_offered_or_accepted_on_a_plain_tcp_connection` (Review Focus 4), `a_wrong_password_and_an_unknown_user_give_the_same_58`, `a_different_authorization_id_is_refused`, `plain_sign_ins_and_refusals_are_audited_with_mechanism_plain`, `plain_is_not_offered_on_a_native_listener`, `iterations_above_the_maximum_are_still_refused` (a stored credential is trusted only within `MAX_ITERATIONS`).
- [ ] **Step 2: Run** → FAIL.
- [ ] **Step 3: Implement** the mechanism in `SaslHandshake`'s list for a Kafka listener on a TLS connection and the check; one PBKDF2 per attempt is the cost (the throttle of new connections per address bounds it, ADR 0148).
- [ ] **Step 4: Run**: `cargo test -p lotse-auth -p lotse-server --test auth --test kafka plain` → PASS. Mutation: compare without constant time is not testable; mutate the iteration check instead, a test fails.
- [ ] **Step 5: Commit** "Sign in to a Kafka listener with SASL PLAIN".

### Task 7: `DescribeUserScramCredentials` and `AlterUserScramCredentials`

**Files:**
- Create: `crates/lotse-server/src/client/kafka/users.rs`
- Modify: `crates/lotse-server/src/client/kafka.rs` (dispatch), `crates/lotse-kafka/src/frame.rs`, `crates/lotse-kafka/src/testing.rs`
- Test: `crates/lotse-server/tests/kafka.rs`

**Interfaces:**
- Consumes: Task 5's `ScramCredential::from_salted`, native `AlterUser`/`DescribeUsers`.
- Produces: Kafka's two requests as `AdminManager` answers them. Describe: `DESCRIBE` on the Cluster, answering each user's mechanisms and iterations (never keys); a user with only SHA-512 lists one mechanism. Alter: `ALTER` on the Cluster resource which only cluster admins have (users are cluster-wide; Global Constraints: only roles make admins); an upsert carries `salt` and `salted_password` (Kafka's client derives it): the node computes the stored key and server key from the salted password and writes one `SetUser` keeping the other mechanism's credential; a deletion removes one mechanism, removing the last one deletes the user's credential entirely; errors `UNSUPPORTED_SASL_MECHANISM` (33) for an unknown mechanism, `UNACCEPTABLE_CREDENTIAL` (93) for iterations outside `[MIN_ITERATIONS, MAX_ITERATIONS]` or an empty salt, `RESOURCE_NOT_FOUND` (91) for deleting what does not exist, `DUPLICATE_RESOURCE` (92) for a user named twice, and `UNSUPPORTED_VERSION` below cluster version 0.5.

- [ ] **Step 1: Write the failing tests**: `describe_lists_mechanisms_and_iterations_but_no_keys`, `an_upsert_of_sha256_keeps_sha512`, `an_upsert_with_a_salted_password_lets_the_user_sign_in` (derive in the test's own client, sign in with SCRAM-SHA-256), `deleting_one_mechanism_keeps_the_other`, `deleting_the_last_mechanism_removes_the_user_credential`, `unacceptable_iterations_answer_115`, `only_cluster_admins_alter_credentials` (tenant admin gets 31), `a_user_named_twice_answers_92`, `credentials_are_not_written_while_0_4_is_in_force`, `credential_changes_are_audited_without_secrets`.
- [ ] **Step 2: Run** → FAIL.
- [ ] **Step 3: Implement** the two handlers; `ScramCredential::from_salted(hash, salted_password, salt, iterations)` computes `ClientKey = HMAC(salted, "Client Key")`, `StoredKey = H(ClientKey)`, `ServerKey = HMAC(salted, "Server Key")`.
- [ ] **Step 4: Run** → PASS; `LOTSE_SIM_SEEDS=500 cargo test -p lotse-server --release --test kafka` → PASS.
- [ ] **Step 5: Commit** "Serve Kafka's user SCRAM credential requests".

### Task 8: `DescribeClientQuotas` and `AlterClientQuotas`

**Files:**
- Create: `crates/lotse-server/src/client/kafka/quotas.rs`
- Modify: `crates/lotse-server/src/client/kafka.rs`, `crates/lotse-kafka/src/frame.rs`, `crates/lotse-kafka/src/testing.rs`
- Test: `crates/lotse-server/tests/kafka.rs`

**Interfaces:**
- Consumes: native `AlterRate` and `DescribeLimits` (ADR 0148), `AlterConnectionLimit`.
- Produces: the entity `user` (a name, the default entity, or all) in the listener's tenant, with `producer_byte_rate` and `consumer_byte_rate` mapped to the user's byte rate in and out in bytes per second, and `connection_creation_rate` rejected; any other quota key, an entity of type `client-id` or `ip`, or a user entity combined with a client id answers `INVALID_REQUEST` (42) naming what Lotse does not take (the implementer's call: Lotse limits by principal, not by client id; recorded as a gap in ADR 0158). `Describe` with `strict` follows Kafka's matching of exact entities versus defaults. `ALTER_CONFIGS` and `DESCRIBE_CONFIGS` on the Cluster resource mean a tenant admin or cluster admin (rates are set by tenant admins within their tenant, as natively). `validate_only` writes nothing. Produce and fetch answers already carry `throttle_time_ms` from the native `throttle_ms` (part 1), asserted here again from a throttled user.

- [ ] **Step 1: Write the failing tests**: `a_producer_byte_rate_for_a_user_is_the_native_rate_in`, `a_consumer_byte_rate_is_the_rate_out`, `the_default_user_entity_is_the_tenants_default_rate`, `describe_strict_returns_exact_entities_only`, `a_removed_quota_removes_the_rate`, `a_client_id_entity_answers_42_and_changes_nothing_else_of_the_request`, `validate_only_writes_nothing`, `a_throttled_users_produce_answer_carries_throttle_time_ms`, `only_admins_alter_quotas`, `quota_changes_need_cluster_version_0_3_and_answer_35_before` (the native rates exist from 0.3; 0.4 and 0.5 are fine, the existing gate decides).
- [ ] **Step 2: Run** → FAIL.
- [ ] **Step 3: Implement** the translation; one `AlterRate` per changed (user, direction); results per entity with Kafka's `error_code`.
- [ ] **Step 4: Run** → PASS; mutation: swap in and out, a test fails.
- [ ] **Step 5: Commit** "Map Kafka client quotas onto byte rates".

### Task 9: Delegation tokens on access tokens

**Files:**
- Create: `crates/lotse-server/src/client/kafka/tokens.rs`
- Modify: `crates/lotse-server/src/metadata.rs` (a token's optional `scram: Option<(ScramCredential, ScramCredential)>` for SHA-256 and SHA-512, written from cluster version 0.5; snapshot section of tokens reads old and new), `crates/lotse-server/src/client/tokens.rs`, `crates/lotse-server/src/client/session.rs` (SCRAM with the `tokenauth=true` extension: user name is the token's id, the credential is the token's), `crates/lotse-server/src/client/kafka.rs`, `crates/lotse-kafka/src/frame.rs`, `crates/lotse-kafka/src/testing.rs`, `docs/adr/0158-kafka-delegation-tokens-on-access-tokens.md`
- Test: `crates/lotse-server/tests/kafka.rs`, `crates/lotse-server/tests/auth.rs`

**Interfaces:**
- Consumes: ADR 0133's `Token`, `Lifetime::{from_code, millis}`, native `CreateToken`/`DescribeTokens`/`RevokeToken`; Task 5's generic SCRAM.
- Produces: `CreateDelegationToken` (`CREATE_TOKENS` on the DelegationToken resource, which Lotse grants the user for themselves and cluster admins for anyone; owner and renewers; `max_lifetime_ms` rounded up to the next of 7, 30, 90, 180, 365 days, −1 meaning 7 days, over 365 days `INVALID_REQUEST`): the node draws the secret, stores the token's SHA-256 hash as the native token does and the two SCRAM credentials derived from the secret, and answers the token id as the decimal Lotse token id, the HMAC field as the token text (`Token::text`) and the expiry; `DescribeDelegationToken` (the owner's, or `DESCRIBE_TOKENS` for others' by role), `ExpireDelegationToken` (negative `expiry_time_period` expires now: native `RevokeToken`; a non-negative one answers the unchanged expiry), `RenewDelegationToken` (answers the unchanged expiry: lifetimes are fixed, ADR 0133; the implementer's call, recorded in ADR 0159). A token signs in to a Kafka listener with SCRAM-SHA-256 or -512 and the `tokenauth=true` extension as the owner with no IdP groups until it expires, is revoked or the owner's sessions are revoked; a session so signed in cannot make tokens (ADR 0133). `UNSUPPORTED_VERSION` below cluster version 0.5.

- [ ] **Step 1: Write the failing tests**: `a_delegation_token_is_a_native_access_token_with_the_next_lifetime` (create with 40 days asks 90; `describe_tokens` natively lists it), `the_hmac_is_the_text_a_native_client_signs_in_with`, `a_kafka_client_signs_in_with_scram_and_the_token` (both hashes), `a_token_session_cannot_create_tokens`, `an_expired_or_revoked_token_cannot_sign_in`, `renew_answers_the_current_expiry_and_extends_nothing`, `expire_with_a_negative_period_revokes`, `describing_others_tokens_needs_a_role`, `tokens_without_scram_credentials_sign_in_natively_only` (a token made natively before this task), `no_token_secret_is_ever_stored_or_audited`, `tokens_are_refused_with_35_while_0_4_is_in_force`.
- [ ] **Step 2: Run** → FAIL.
- [ ] **Step 3: Implement** the four requests and the `tokenauth` SCRAM lookup; derive the credentials with a random salt and 4,096 iterations; the node, not the client, draws the secret here (Kafka's protocol returns it), unlike the native request where the client draws it; the stored hash is the same, so native sign-in works with the text.
- [ ] **Step 4: Run** → PASS. Mutation: let an expired token sign in, a test fails.
- [ ] **Step 5: ADR 0158** (the lifetime rounding, renewal, the credentials stored with the token, quota gap from Task 8); **Commit** "Serve Kafka's delegation tokens on access tokens".

### Task 10: `ElectLeaders`, `AlterPartitionReassignments`, `ListPartitionReassignments`

**Files:**
- Create: `crates/lotse-server/src/client/kafka/partitions.rs`
- Modify: `crates/lotse-server/src/client/kafka.rs`, `crates/lotse-kafka/src/frame.rs`, `crates/lotse-kafka/src/testing.rs`
- Test: `crates/lotse-server/tests/kafka.rs`

**Interfaces:**
- Consumes: native `MoveLeader` (ADR 0065), `ReassignPartition` (ADR 0115), `Metadata`'s placement tags (ADR 0121).
- Produces: `ElectLeaders`: `ALTER` on the Cluster resource (cluster admins; pins are cluster-wide placement, as natively), type 0 (preferred) pins the partition's leader to its first listed voter and answers `ELECTION_NOT_NEEDED` (84) when it already leads, type 1 (unclean) answers `ELIGIBLE_LEADERS_NOT_AVAILABLE` (83) because Lotse never elects outside the voters that hold the committed log; a null topic list means every partition of the listener's tenant; per partition `UNKNOWN_TOPIC_OR_PARTITION`. `AlterPartitionReassignments`: `ALTER` on the Cluster resource, placing a partition on the named broker ids (nodes) with `ReassignPartition`, `null` replicas cancelling a placement (the native release) and answering `NO_REASSIGNMENT_IN_PROGRESS` (85) when there was none; broker ids that are not voters of the cluster `INVALID_REPLICA_ASSIGNMENT` (39). `ListPartitionReassignments`: `DESCRIBE` on the Cluster resource, listing the partitions whose placement the planner is still carrying out (voters not yet settled), with adding and removing replicas; none when settled.

- [ ] **Step 1: Write the failing tests**: `a_preferred_election_pins_the_leader_to_the_first_voter`, `an_election_for_the_current_leader_answers_84`, `an_unclean_election_answers_83`, `a_null_topic_list_elects_for_every_partition_of_the_tenant`, `a_reassignment_places_the_partition_on_the_named_nodes_and_the_group_follows` (simulation-driven: the node list changes after the planner settles, asserted through `Metadata`), `a_null_reassignment_cancels_and_answers_85_without_one`, `unknown_broker_ids_answer_39_and_change_nothing`, `list_shows_a_placement_in_flight_and_nothing_once_settled`, `non_admins_get_31`.
- [ ] **Step 2: Run** → FAIL.
- [ ] **Step 3: Implement** the three on the metadata leader (forwarded, ADR 0152).
- [ ] **Step 4: Run** → PASS.
- [ ] **Step 5: Commit** "Serve Kafka's leader and reassignment requests".

### Task 11: `DeleteRecords` and a logical log start

**Files:**
- Modify: `crates/lotse-record/src/lib.rs` (control type `LOG_START`, kind next free after 11, `control_batch` with a start offset), `crates/lotse-server/src/replica.rs` and `replica/snapshots.rs` (a partition's `log_start` applied by every replica from the batch, kept in snapshots, never below the physical start), `crates/lotse-server/src/client/fetch*.rs` and `crates/lotse-server/src/client/kafka/{fetch,offsets}.rs` (a fetch below it `OFFSET_OUT_OF_RANGE`, `ListOffsets` earliest answers it, `log_start_offset` in answers), `crates/lotse-server/src/client/kafka/records.rs` (new: `DeleteRecords`), `crates/lotse-kafka/src/batch.rs` (a log-start batch shows as a control batch Kafka clients skip), the SDK batch readers (as the transaction markers of part 3 were), `crates/lotse-proto` (`DeleteRecords` native key 82, tag 0 `delete_records`), `crates/lotse-client`, `docs/adr/0159-delete-records-writes-a-log-start-into-the-log.md`
- Test: `crates/lotse-server/tests/retention.rs`, `crates/lotse-server/tests/kafka.rs`, `crates/lotse-server/src/replica/tests.rs`

**Interfaces:**
- Produces: `DeleteRecords` on a stream's partition leader: `DELETE` on the topic (the producer role has no delete: an admin role or an ACL Delete), `offset` −1 meaning the high watermark, an offset above the high watermark or below the log start `OFFSET_OUT_OF_RANGE` (1), the answer's `low_watermark` the new log start; the leader appends one log-start control batch (cluster version 0.5; `UNSUPPORTED_VERSION` before) and answers once applied; every replica raises its logical log start when it applies the batch, so a failover and a replay keep it. Segments wholly below the logical log start are removed by the retention step that already runs (ADR 0046, a boundary like a snapshot's), never mid-segment. `Replica::log_start(&self) -> u64`: `max(physical start, logical start)`, used by every reader.

- [ ] **Step 1: Write the failing tests**: `replica/tests.rs`: `a_log_start_batch_raises_the_start_on_apply`, `a_log_start_survives_restart_and_snapshot_install`, `a_log_start_never_moves_back`; `retention.rs`: `segments_below_the_log_start_are_removed_at_the_next_boundary` (and none above), a failover under faults keeps it (seeded: oracle written in the test: no record below the largest acknowledged delete offset is ever returned by a fetch); `kafka.rs`: `delete_records_answers_the_new_low_watermark`, `a_fetch_below_the_log_start_answers_1`, `list_offsets_earliest_is_the_log_start` (Review Focus 5), `a_delete_beyond_the_high_watermark_answers_1_and_deletes_nothing`, `delete_minus_one_deletes_everything_readable`, `a_compacted_streams_log_start_is_honoured`, `read_committed_fetches_are_unchanged_by_a_log_start`, `delete_records_is_refused_with_35_while_0_4_is_in_force`, `a_consumer_group_below_the_log_start_goes_on_from_it` (ADR 0046's rule), `without_delete_rights_the_answer_is_29`.
- [ ] **Step 2: Run** → FAIL.
- [ ] **Step 3: Implement** the control batch, apply, readers and the request.
- [ ] **Step 4: Run**: the new tests, `LOTSE_SIM_SEEDS=500 cargo test -p lotse-server --release --test retention --test compaction --test kafka`, `make sdk-vectors-check` → PASS. Mutation checks: (a) apply on the leader only, (b) forget it in a snapshot, (c) serve from the physical start: each fails a test.
- [ ] **Step 5: ADR 0159**, design.md; **Commit** "Delete records through a logical log start".

### Task 12: The describe requests: producers, transactions, log dirs, topic partitions, and the trivial ones

**Files:**
- Create: `crates/lotse-server/src/client/kafka/describe.rs`
- Modify: `crates/lotse-server/src/client/kafka.rs`, `crates/lotse-kafka/src/frame.rs`, `crates/lotse-kafka/src/testing.rs`
- Test: `crates/lotse-server/tests/kafka.rs`

**Interfaces:**
- Consumes: part 3's `TxnState` (a partition's producers and open transactions), the coordinator's applied state, `Metadata`.
- Produces: `DescribeProducers` (`READ` on each topic: the leader's active producers with id, epoch, last sequence, last timestamp, coordinator epoch and the first offset of an open transaction; a follower or non-leader `NOT_LEADER_OR_FOLLOWER` (6)); `DescribeTransactions` (`DESCRIBE` on the transactional id: state, timeout, start time, producer id and epoch, partitions, answered by the coordinator's leader, `TRANSACTIONAL_ID_NOT_FOUND` (105) unknown); `ListTransactions` (the coordinator's leader lists the ids the principal may `DESCRIBE`, filtered by state and producer id; `COORDINATOR_LOAD_IN_PROGRESS` as other coordinator requests); `DescribeLogDirs` (one log dir `/lotse` per node answering sizes of the partitions the node holds that the principal may see, with the cluster `DESCRIBE`); `DescribeTopicPartitions` (a paged `Metadata` with the cursor Kafka defines, `TOPIC_AUTHORIZATION_FAILED` per topic as `Metadata`); `GetTelemetrySubscriptions` and `PushTelemetry` (`GetTelemetrySubscriptions` answers a client instance id and no requested metrics with a push interval of 5 minutes; `PushTelemetry` answers `NONE` and stores nothing: the implementer's call, clients accept it); `ListConfigResources` (topics of the tenant, the listener's tenant as the only Cluster resource). Requests Lotse does not answer (`AlterReplicaLogDirs`, `DescribeQuorum`, `UpdateFeatures`, the share and streams groups before part 5, the broker-to-broker ones) stay out of the `ApiVersions` table, so a client never sends them.

- [ ] **Step 1: Write the failing tests**: `describe_producers_lists_the_active_producer_with_its_open_transaction`, `describe_producers_on_a_follower_answers_6`, `describe_transactions_shows_an_ongoing_transaction_with_its_partitions`, `an_unknown_transactional_id_answers_105`, `list_transactions_filters_by_state_and_hides_ids_the_principal_may_not_describe`, `describe_log_dirs_reports_each_partitions_size_on_this_node`, `describe_topic_partitions_pages_with_the_cursor`, `a_topic_the_principal_may_not_read_is_29_in_describe_producers`, `telemetry_requests_are_answered_and_store_nothing`, `unanswered_requests_are_not_in_api_versions`.
- [ ] **Step 2: Run** → FAIL.
- [ ] **Step 3: Implement** each from the replica's and coordinator's applied state; add the answered ones to the `ApiVersions` table with Kafka's `VERSIONS`.
- [ ] **Step 4: Run** → PASS; `LOTSE_SIM_SEEDS=500 cargo test -p lotse-server --release --test kafka` → PASS.
- [ ] **Step 5: Commit** "Answer Kafka's describe requests for producers, transactions and log dirs".

### Task 13: gzip and snappy in the native SDKs

**Files:**
- Modify (Java): `sdk/java/src/main/java/dev/lotse/record/Codecs.java` and `Compression.java` (gzip through `java.util.zip`, always present; snappy through `org.xerial.snappy:snappy-java`, an optional dependency whose absence names itself as zstd and lz4 do, ADR 0061; raw and xerial framing read, raw written), `sdk/java/build.gradle*`, tests
- Modify (Kotlin): none beyond its tests re-running on the Java layer
- Modify (C#): `sdk/csharp/src/Lotse.Client` (gzip through `System.IO.Compression`), `sdk/csharp/src/Lotse.Client.Codecs` (snappy through a package, ADR 0084), tests
- Modify (Node.js): `sdk/node/src/record/codecs.ts` (gzip from `node:zlib`; snappy written in the SDK like lz4 is, ADR 0085, raw and xerial read, raw written), `sdk/node/src/record/snappy.ts`, tests
- Modify: `sdk/PROTOCOL.md`, `docs/adr/0150-*` is not touched; a new `docs/adr/0160-gzip-and-snappy-in-the-sdks.md`
- Test: each SDK's record tests against `sdk/conformance` (add gzip and snappy batch vectors from `crates/lotse-proto/examples/vectors.rs`; `make sdk-vectors`)

**Interfaces:**
- Consumes: the batch attribute codes of `lotse-record` (gzip 1, snappy 2 as Kafka numbers them, which the format already carries).
- Produces: each SDK reads and writes batches with both codecs; a missing optional library fails with a message naming it, as zstd's does.

- [ ] **Step 1: Write the failing tests** in each SDK: `a_gzip_batch_from_the_vector_decodes`, `a_snappy_batch_from_the_vector_decodes` (raw framing) and `... in_the_xerial_framing`, `a_batch_written_with_each_codec_round_trips_with_the_rust_vector`, `a_missing_snappy_library_is_named_in_the_error` (Java, C#; Node has none to miss), `a_gzip_bomb_over_16_mib_is_refused` (the cap of ADR 0058), `a_corrupt_stream_is_refused_as_malformed`.
- [ ] **Step 2: Run**: `make sdk-test` per SDK where the toolchain exists (Node: `make sdk-node-test`); otherwise CI is the check, stated in the commit body → FAIL.
- [ ] **Step 3: Implement** per SDK; the Node.js snappy is the block format only (length varint, literals, copies with 1-, 2- and 4-byte offsets), under 200 lines, with its own tests including Kafka's xerial header.
- [ ] **Step 4: Run** → PASS; mutation: skip the decompressed-size cap, a test fails.
- [ ] **Step 5: Commit** "Read and write gzip and snappy batches in the SDKs".

### Task 14: Group admin calls in the SDKs, and `lotse mcp`'s ACL tools

**Files:**
- Modify (SDKs): `sdk/java/src/main/java/dev/lotse/client/` (`deleteGroups`, `deleteOffsets`), `sdk/kotlin` (`suspend` forms), `sdk/csharp/src/Lotse.Client` (`DeleteGroupsAsync`, `DeleteOffsetsAsync`), `sdk/node/src/client` (`deleteGroups`, `deleteOffsets`), their `proto` codecs for keys 77 and 78 and the three ACL requests (79 to 81) and `DeleteRecords` (82), `sdk/PROTOCOL.md`, vectors
- Modify (MCP): `crates/lotse-mcp/src/{look,change,destroy}.rs`, `crates/lotse-mcp/src/lib.rs`: `describe_acls`, `create_acl`, `delete_acls` (`confirm` must be the principal and resource named, `destroy.rs` style), `delete_records` (`confirm` the stream's name), `docs/guide/src/user/ai-agents.md`, `AGENTS.md` (the tool count)
- Test: `crates/lotse-mcp/tests/tools.rs`, each SDK's client tests against a real node (`LOTSE_BIN`)

**Interfaces:**
- Consumes: Task 2's and Task 11's client calls; the existing Rust `delete_groups` and `delete_offsets`.
- Produces: `Tools::list` names `describe_acls`, `create_acl`, `delete_acls`, `delete_records` (35 tools), each running as the signed-in principal.

- [ ] **Step 1: Write the failing tests**: MCP: `describe_acls_lists_the_tenants_acls`, `create_acl_then_describe`, `delete_acls_needs_confirm_naming_the_principal`, `delete_records_needs_confirm_naming_the_stream`, `a_consumer_cannot_create_an_acl`; each SDK: `delete_groups_removes_an_empty_group_and_refuses_a_group_with_members`, `delete_offsets_removes_offsets_of_unsubscribed_streams`, `the_vector_round_trips`.
- [ ] **Step 2: Run** → FAIL.
- [ ] **Step 3: Implement** the SDK codecs and calls, the tools.
- [ ] **Step 4: Run**: `cargo test -p lotse-mcp`, `make sdk-vectors-check`, `make sdk-node-test`; Java, Kotlin and C# by CI → PASS.
- [ ] **Step 5: Commit** "Add group admin calls to the SDKs and ACL tools to lotse mcp".

### Task 15: The console shows ACLs next to role bindings

**Files:**
- Modify: `crates/lotse-console/src/{api,cluster/*}.rs` (list, create and delete ACLs as the signed-in user; the demo cluster has sample ACLs), `console/web/src` (the Access page: an *ACLs* tab beside *Role bindings*, a table with `TableWrap`, create dialog, `ConfirmDialog` for deletion; copy in the brand voice), `console/web/openapi.json` and the generated client (`npm run api`), the audit page already shows the changes
- Test: `crates/lotse-console/tests/native.rs`, `console/web` tests

**Interfaces:**
- Consumes: Task 2's client calls.
- Produces: `GET/POST/DELETE /api/acls` as the signed-in user (rule 8: never admin rights of its own).

- [ ] **Step 1: Write the failing tests**: `acls_are_listed_created_and_deleted_as_the_signed_in_user`, `a_consumer_sees_no_acls_tab_data` (403), `the_demo_cluster_lists_sample_acls`; web: `the_acls_tab_lists_a_table`, `deleting_an_acl_asks_for_confirmation`, `a_phone_shows_cards`.
- [ ] **Step 2: Run** → FAIL.
- [ ] **Step 3: Implement** the API, the demo data, the tab (mockup style of `docs/console/mockups/v2/`, navy primary, red only for the deletion).
- [ ] **Step 4: Run**: `cargo test -p lotse-console`, `cd console/web && npm run api && npm run typecheck && npm test` (no `openapi.json` drift) → PASS.
- [ ] **Step 5: Commit** "Show Kafka ACLs in the console".

### Task 16: Real clients: admin, ACLs, sign-in; documentation

**Files:**
- Create: `tests/kafka-clients/test_admin.py`
- Modify: `tests/kafka-clients/run.sh` (runs `test_admin`; adds a SCRAM-SHA-256 and a PLAIN user), `tests/kafka-clients/README.md`, `crates/lotse-node/examples/set_password.rs` (sets both credentials), `docs/status.md`, `docs/crates.md`, `docs/testing.md`, `AGENTS.md` (map and current state: parts 1 to 4 built), `docs/design.md` (German, "Prüfung" row), `docs/guide` stays silent (part 5)

**Interfaces:**
- Consumes: Tasks 1 to 12.

- [ ] **Step 1: Write the tests** (librdkafka through confluent-kafka 2.12): `test_acls_create_describe_delete` (`AdminClient.create_acls`, `describe_acls`, `delete_acls`), `test_a_deny_acl_stops_a_producer_a_role_would_allow`, `test_scram_sha_256_and_plain_sign_in` (each mechanism produces and consumes), `test_user_scram_credentials` (`alter_user_scram_credentials`, then sign in with the new password), `test_delete_records_moves_the_earliest_offset`, `test_describe_producers_and_transactions` (a committed transaction's producer is listed, an open one is `Ongoing`), `test_client_quota_throttles_a_producer` (`alter_client_quotas` for the user, then a produce reports `throttle_time_ms`; confluent-kafka exposes it through statistics, `statistics.interval.ms`).
- [ ] **Step 2: Run** `make kafka-clients-test` → FAIL where a request is missing; fix the broker where a test disagrees with Kafka, never the test to match.
- [ ] **Step 3: Update the docs** as listed, in the same change (AGENTS.md rule: wrong or missing is fixed in the same change); the ADRs 0156 to 0160 in the index.
- [ ] **Step 4: Run** the whole set: `cargo fmt --all --check`, `cargo clippy --workspace --all-targets -- -D warnings` and `-p lotse-node --features kafka`, `cargo test --workspace`, `cargo test -p lotse-node --features kafka`, `LOTSE_SIM_SEEDS=500` for `--test kafka`, `--test access_sim`, `--test retention`, `--test compaction`, `make sdk-vectors-check`, `npm run api` without a diff, `make sdk-node-test`, `make kafka-clients-test` → all pass; what cannot run here (Java, Kotlin, C#) is said plainly.
- [ ] **Step 5: Commit** "Test Kafka admin and sign-in with librdkafka".

---

## Self-review

- **Spec coverage:** ACLs (Tasks 1 to 4, 14, 15), sign-in PLAIN and SCRAM-SHA-256 (5, 6), `DescribeUserScramCredentials`/`AlterUserScramCredentials` (7), client quotas (8), delegation tokens (9), `ElectLeaders` and `AlterPartitionReassignments` (10), `DeleteRecords` (11), describe requests and the trivial ones (12), codecs in the SDKs (13), group admin SDK calls (14, owed by part 2), MCP ACL tools (14), console ACL view (15), CI suites and docs (16). Not here, by design: share groups, the Java 4.x and other client suites, the guide and release notes, switching the listener on (plan 5).
- **Type consistency:** `Acl`, `Acls`, `AclFilter`, `Decision` (Task 1) are used by Tasks 2 to 4 and 14; `ScramHash` and `from_salted` (Task 5) by Tasks 7 and 9; `Replica::log_start` (Task 11) by the fetch and `ListOffsets` paths.
- **Rulings this plan makes** (the executor records them in its ledger): ACL deny applies to everyone with no super users; client-id and ip quota entities refused; renewals answer the unchanged expiry; unclean election refused; `ElectLeaders` pins; `DeleteRecords` through a control batch; telemetry answered and discarded.
