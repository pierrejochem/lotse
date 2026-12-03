# 153. The Kafka client suite is a required check

- Status: Accepted; amends [ADR 0082](0082-simulations-run-on-pull-requests-and-merging-needs-green.md) and [ADR 0088](0088-simulations-gate-the-release.md), which named the required checks of `main`
- Date: 2026-12-03

## Context
The `ci` workflow gained a job `kafka-clients` with the first part of Kafka support ([ADR 0150](0150-kafka-clients-speak-to-lotse-through-listeners-in-the-node.md)): it builds `lotse` with the `kafka` feature, starts three nodes with a Kafka listener over TLS and runs librdkafka against them (`make kafka-clients-test`). It is the only job in which a real Kafka client talks to Lotse; the Rust tests and the Kafka simulation use Lotse's own small Kafka client. Branch protection required only `check`, `console-web`, `packaging` and `sdk`, so a pull request could merge with the Kafka client suite red, and a regression in what real clients see would surface only at the next run of it.

## Decision
`main`'s branch protection requires five checks: `check`, `console-web`, `packaging`, `sdk` and `kafka-clients`. A change reaches `main` only through a pull request in which all five are green. `sdk-node-20` and the `docs` workflow stay optional.

## Consequences
A change that breaks what librdkafka sees cannot merge, even while the listener is off by default. Every pull request waits for the job, a few minutes on a runner, alongside the others. The job must keep running on every pull request: a required job that is skipped or renamed blocks every merge, so renaming it means changing the branch protection in the same change. The later Kafka plans add their client suites to this job, not as new required jobs, unless this record is amended.
