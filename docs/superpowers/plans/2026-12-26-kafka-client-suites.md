# Kafka client suites in CI (part 5b) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** franz-go's own integration tests, Kafka 4.4.0's Java clients, Streams, Connect and `kafka-*.sh` scripts run against three Lotse nodes in CI, and what they find is fixed in the broker.

**Architecture:** The cluster start-up of `tests/kafka-clients/run.sh` moves into a sourced script that both harnesses use. A new workflow `kafka-suites.yml` runs the new suites on pull requests that touch Kafka-relevant paths and, called from `release.yml`, on every version tag. Java programs are compiled with `javac` against the distribution's `libs/*`, so no Maven project is needed.

**Tech Stack:** bash, Go (franz-go v1.22.5), Java 17, Apache Kafka 4.4.0 distribution (`kafka_2.13-4.4.0.tgz`), GitHub Actions.

**Spec:** `docs/superpowers/specs/2026-12-18-kafka-part-5-design.md` (5b) and `2026-12-01-kafka-protocol-design.md` (Goals, "Left to the builder").

## Global Constraints

- Suites: Java `kafka-clients`, franz-go, Kafka Streams, Kafka Connect, `kafka-*.sh`, a transaction-version-2 client, share consumers; all against three nodes.
- "Where Lotse answers otherwise than Kafka, the broker is fixed, never the test."
- No franz-go test is skipped, excluded or patched without the maintainer's approval, asked one case at a time.
- franz-go pinned to tag `v1.22.5`, commit `3b178667b76603ee83ce81a1ea94cbdc3d64073b`.
- Decided 2026-12-26: franz-go's own tests; new suites run on pull requests only for Kafka-relevant paths, and on every release tag. The workflow is not a required check (a path-filtered required check would block other pull requests).
- The `kafka` feature stays off by default (5c switches it on).
- A format change is written only from cluster version 0.5; safety rules are mutation-checked.
- Commits by Pierre Jochem <pierrejochem@msn.com>, no AI trailers.
- The suites cannot run in the development session (no Maven, Apache or Go proxy access): they are developed through CI runs on the pull request.

## Review Focus

1. A connection with a client certificate that also signs in with SASL (franz-go's SCRAM tests do): as Kafka on `SASL_SSL`, the SASL principal acts and a wrong password fails. Pinned in Task 2.
2. A transaction-version-2 producer whose epoch must rise at every commit. Pinned in Task 4.
3. A share consumer closing with unacknowledged records: another member gets them. Pinned in Task 4.
4. A Streams application restarted with its state directory removed: the count resumes from the changelog, nothing counted twice. Pinned in Task 5.
5. A Connect worker restarted: the source resumes from its stored offset, no line twice. Pinned in Task 5.

## File Structure

| File | Responsibility |
| --- | --- |
| `tests/kafka-common/cluster.sh` | build, certificates, three nodes, users, cleanup; exports `LOTSE_KAFKA_*` |
| `tests/kafka-clients/run.sh` | sources it, runs the Python tests |
| `tests/kafka-suites/franz.sh` | clones franz-go at the pin, runs `pkg/kgo` |
| `tests/kafka-suites/fetch-kafka.sh` | downloads and verifies the Kafka distribution |
| `tests/kafka-suites/scripts.sh` | `kafka-*.sh` scenarios |
| `tests/kafka-suites/java/{Clients,Streams}.java`, `java.sh` | Java client, Streams |
| `tests/kafka-suites/connect.sh` | Connect standalone, file source and sink |
| `tests/kafka-suites/README.md` | what each suite checks, how to run |
| `.github/workflows/kafka-suites.yml` | one job per suite |

---

### Task 1: Shared cluster harness

**Files:** Create `tests/kafka-common/cluster.sh`; modify `tests/kafka-clients/run.sh`.

**Interfaces — Produces:** `source cluster.sh` then `start_cluster` (builds, starts, sets users, installs the cleanup trap). Exports `LOTSE_KAFKA_BOOTSTRAP`, `_CA`, `_USER`, `_PASSWORD`, `_USER_256`, `_PASSWORD_256`, `_USER_PLAIN`, `_PASSWORD_PLAIN`, `_USER_QUOTA`, `_PASSWORD_QUOTA`, `_USER_APP`, `_PASSWORD_APP` as today, plus `LOTSE_KAFKA_ADMIN_CERT`, `LOTSE_KAFKA_ADMIN_KEY` (`$work/admin/admin.{pem,key}`) and `LOTSE_KAFKA_WORK`. `cluster_ok` marks success (no log dump).

- [ ] **Step 1:** Move the code of `run.sh` up to the `unittest` call into `cluster.sh`; no behaviour change.
- [ ] **Step 2:** Run `make kafka-clients-test`. Expected: all Python tests pass, exit 0.
- [ ] **Step 3:** Commit `Share the Kafka test cluster between harnesses`.

### Task 2: franz-go's integration tests

**Files:** Create `tests/kafka-suites/franz.sh`, `.github/workflows/kafka-suites.yml`; modify `Makefile` (target `kafka-franz-test`).

**Interfaces — Consumes:** `start_cluster`. **Produces:** the workflow, with jobs `franz`, to which later tasks add `scripts`, `java`, `connect`.

- [ ] **Step 1:** `franz.sh`: clone `https://github.com/twmb/franz-go` at tag `v1.22.5`, fail unless `HEAD` is the pinned commit, then in `pkg/kgo` run `go test -count=1 -timeout 40m ./...` with:
  `KGO_SEEDS=$LOTSE_KAFKA_BOOTSTRAP`, `KGO_TEST_RF=3`, `KGO_TEST_RECORDS=${KGO_TEST_RECORDS:-50000}`,
  `KGO_TEST_TLS=ca:$LOTSE_KAFKA_CA,cert:$LOTSE_KAFKA_ADMIN_CERT,key:$LOTSE_KAFKA_ADMIN_KEY`,
  `KGO_TEST_SCRAM=$LOTSE_KAFKA_USER_256:$LOTSE_KAFKA_PASSWORD_256:256`, `KGO_TEST_SCRAM_SEEDS=$LOTSE_KAFKA_BOOTSTRAP`.
  `KGO_TEST_OAUTH_SEEDS` stays unset (it needs unsecured tokens, which Lotse does not accept).
- [ ] **Step 2:** Workflow triggers: `workflow_dispatch`, `workflow_call` (input `records`, default 50000), `pull_request` with `paths`: `crates/lotse-{kafka,kafka-gen,server,node,auth,log,record,proto,raft,queue,route,rt,rt-tokio,client}/**` (one entry each), `Cargo.toml`, `Cargo.lock`, `tests/kafka-common/**`, `tests/kafka-suites/**`, `.github/workflows/kafka-suites.yml`. Job `franz`: checkout, stable Rust, rust-cache as `kafka-clients`, `actions/setup-go` with `go-version: '1.26'`, `make kafka-franz-test`, `timeout-minutes: 60`, node logs uploaded on failure.
- [ ] **Step 3:** Push the branch, open the pull request. Expected: job `franz` runs. Record every failing test with its broker log lines in the ledger; fixes are Task 7.
- [ ] **Step 4:** Commit `Run franz-go's integration tests against Lotse`.

### Task 3: The distribution and `kafka-*.sh`

**Files:** Create `fetch-kafka.sh`, `scripts.sh`; modify the workflow, `Makefile` (`kafka-scripts-test`).

**Interfaces — Produces:** `fetch-kafka.sh <dir>` prints the unpacked `kafka_2.13-4.4.0` path; `scripts.sh` writes `client.properties` (`SASL_SSL`, SCRAM-SHA-512, `ssl.truststore.type=PEM`) the same way Task 4 and 5 use it: `write_client_properties <file>` in `tests/kafka-suites/common.sh`.

- [ ] **Step 1:** `fetch-kafka.sh`: download `https://archive.apache.org/dist/kafka/4.4.0/kafka_2.13-4.4.0.tgz`, verify SHA-512 against a value in the script. First run: print it beside Apache's `.sha512`, compare by eye in the log, commit the value. Cache with `actions/cache`.
- [ ] **Step 2:** `scripts.sh`, each step asserting on output, `set -euo pipefail`:
  `kafka-broker-api-versions`; `kafka-topics` create (3 partitions, RF 3), describe, alter partitions, delete; `kafka-console-producer`/`-consumer` 100 lines, sorted output equals input; `kafka-consumer-groups --describe` lag 0, `--reset-offsets --to-earliest`; `kafka-configs` set and describe `retention.ms`; `kafka-acls` add, list, remove; `kafka-get-offsets`; `kafka-delete-records`; `kafka-log-dirs`; `kafka-leader-election --election-type preferred`; `kafka-reassign-partitions --generate` and `--execute`; `kafka-delegation-tokens` create, describe, renew, expire; `kafka-share-groups` describe and reset offsets.
- [ ] **Step 3:** Add job `scripts` (`actions/setup-java` temurin 17). Push. Expected: job runs to the last scenario or fails at a named one.
- [ ] **Step 4:** Commit.

### Task 4: Java clients

**Files:** Create `java/Clients.java`, `java.sh`; modify the workflow, `Makefile` (`kafka-java-test`).

**Interfaces — Consumes:** `fetch-kafka.sh`, `write_client_properties`. `Clients.java` takes the properties file as its argument and one `static void` per scenario; the first failed assertion exits non-zero with the scenario's name.

- [ ] **Step 1:** Scenarios with their assertions:
  - `idempotentProduceConsume`: 10,000 records, `acks=all`, each read once, order per partition.
  - `consumerGroups`: both `group.protocol=classic` and `consumer`; two members split 6 partitions; commits resume.
  - `transactionsV2`: three committed, one aborted; `read_committed` sees the three; `Admin.describeProducers` shows producer epoch `>= 4` (transaction version 2 raises it at each end).
  - `shareGroup`: two `KafkaShareConsumer`s, explicit acknowledgement; accepted records once; released ones again; rejected never; a member closed with 10 unacknowledged: the other receives those 10.
  - `admin`: `createTopics`, `describeCluster` (3 nodes), `describeConfigs`, `listGroups`, `deleteTopics`.
- [ ] **Step 2:** Add job `java`. Push. Expected: job runs; failures recorded.
- [ ] **Step 3:** Commit.

### Task 5: Streams and Connect

**Files:** Create `java/Streams.java`, `connect.sh`; modify `java.sh`, the workflow, `Makefile` (`kafka-connect-test`).

- [ ] **Step 1:** `Streams.java`: word count, `processing.guarantee=exactly_once_v2`, internal topics RF 3. Produce 1,000 words, assert final counts; close, delete `state.dir`, restart, produce 1,000 more, assert each count exactly doubled. Run once with `group.protocol=classic` and once with the client's default.
- [ ] **Step 2:** `connect.sh`: `connect-standalone.sh`, `plugin.path=$KAFKA/libs/connect-file-4.4.0.jar`, file source → topic → file sink. 100 lines; stop the worker; append 100; start; assert the sink file holds 200 lines, each once.
- [ ] **Step 3:** Add job `connect`; push; commit.

### Task 6: Release gate and documents

**Files:** Modify `.github/workflows/release.yml`, `tests/kafka-suites/README.md` (create), `tests/kafka-clients/README.md`, `AGENTS.md`, `docs/status.md`, `docs/design.md` (German); create `docs/adr/0168-upstream-kafka-client-suites-run-on-kafka-changes-and-releases.md` and add it to the index.

- [ ] **Step 1:** In `release.yml` add job `kafka-suites` (`uses: ./.github/workflows/kafka-suites.yml`, `records: 500000`) and add it to `build.needs`.
- [ ] **Step 2:** Documents; remove "part 5b brings Kafka's Java client" and the delegation-token gap if Task 3 passes.
- [ ] **Step 3:** Run `release.yml` by hand on the branch. Expected: `kafka-suites` green, nothing published.
- [ ] **Step 4:** Commit.

### Task 7: Fix what the suites find

Runs after each of Tasks 2 to 5, once per finding.

- [ ] **Step 1:** Find the cause (superpowers:systematic-debugging) with Kafka 4.4.0's source beside the broker log.
- [ ] **Step 2:** Write a failing test in `crates/lotse-server/tests/kafka.rs` (or the unit beside the code) with Lotse's own client. Run it: fails for the expected reason.
- [ ] **Step 3:** Fix; mutation-check safety rules; add the MCP tool or ADR reason if it is a feature; commit.
- [ ] **Step 4:** Push; the suite's job passes that test.

A finding that needs a design decision, or a difference from Kafka to be kept, goes to the maintainer as one question with a recommendation.
