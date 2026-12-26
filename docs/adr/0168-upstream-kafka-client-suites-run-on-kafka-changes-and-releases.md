# 168. Upstream Kafka client suites run on Kafka changes and releases

- Status: Proposed
- Date: 2026-12-26

## Context
The protocol tests use Lotse's own Kafka client, and `tests/kafka-clients` uses two clients request by request. Neither shows that the programs Kafka users run work against Lotse.

## Decision
franz-go's own integration tests, Kafka 4.4.0's Java clients, Streams, Connect and `kafka-*.sh` run against three nodes (`tests/kafka-suites`, workflow `kafka-suites.yml`): on pull requests that touch Kafka-relevant paths, and from `release.yml` on every version tag, where nothing is built unless they pass. franz-go is pinned by tag and commit, the Kafka distribution by version and SHA-512. No franz-go test is skipped, excluded or patched without the maintainer's decision.

## Consequences
A release waits for the suites. The workflow cannot be a required check, so a red run on a pull request has to be noticed. Raising Kafka or franz-go is a deliberate change.
