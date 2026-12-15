# 163. SCRAM's made-up salts are keyed under a cluster secret

- Status: Proposed (the ruling on where the key lives awaits the maintainer's confirmation)
- Date: 2026-12-15

## Context

SCRAM's first step shows the client the salt of its credential. A node answers a user it does not know, or one without a credential of the mechanism asked for, with an answer of the same form and lets the exchange fail at the proof, exactly as a wrong password does ([ADR 0038](0038-authentication.md), [ADR 0157](0157-scram-sha-256-and-plain-on-kafka-listeners.md)). The salt in that answer was made up as the unkeyed SHA-512 of a public string built from the name and the mechanism. Anyone who knows the algorithm computes it and compares: the first answer then tells whether a user exists (SCRAM-SHA-512), whether a user has a SCRAM-SHA-256 credential, and whether a Kafka delegation token id is live ([ADR 0159](0159-kafka-delegation-tokens-on-access-tokens.md)). It was a known gap in `docs/status.md`; the maintainer decided to key the salt.

A keyed salt needs a secret that every node holds and that is the same on every node, or two nodes answer differently for one name and a client that asks both learns as much as from the computable salt. Nothing of the kind existed: the cluster file is the same on every node but holds no secret (paths, addresses, the public CA certificate); the renewal CA's key ([ADR 0123](0123-client-certificates-are-renewed-over-a-connection-made-with-them.md)) is optional; node keys differ per node; the OIDC keys are public.

Nodes of 0.4 and 0.5 run side by side during an upgrade ([ADR 0127](0127-rolling-upgrades-with-a-cluster-version-and-restart-turns.md)). A 0.4 node answers the unkeyed salt and always will.

## Decision

**The metadata leader draws a 32-byte key once the cluster version is at least 0.5 and writes it into the metadata group; every node makes up the salt of a user without a credential as `HMAC-SHA-512(key, "lotse scram made-up salt" NUL mechanism NUL name)`, cut to 16 bytes, once it has applied the key, and the unkeyed salt before.**

- **The key** is 32 bytes from the runtime's `Rng::fill_secret`, the operating system's random source in production ([ADR 0038](0038-authentication.md)). The metadata group's leader draws it in its planning pass, once it has applied everything of its term, when its state holds no key and the cluster version in force is at least 0.5 (`version::SCRAM_SALT_KEY_SINCE`, which is `KAFKA_SINCE`). The record is `ScramSaltKey`, metadata tag 51, attributed to `node:<id>` like the node's other changes ([ADR 0149](0149-an-audit-log-in-a-replicated-hash-chained-group.md)).
- **The first key applied stays.** A leader that drew a key and lost leadership before it applied may leave a second record from its successor; applying a record when a key is held does nothing, so every replica holds the same key. The key is never replaced or rotated: nothing depends on it but the made-up salts, and a new key would only show a different made-up salt.
- **In snapshots** the key is section 28, after the Kafka tokens' credentials, written only while a key is held and 0.5 is in force, so a snapshot of a cluster at 0.4 still reads on a node of 0.4.
- **Never shown:** no request returns the key. The audit log describes the record as `scram_salt_key` with `"key": "set"`, never its bytes; `lotse_auth::scram::SaltKey` has a `Debug` that does not print it. It lives where the users' SCRAM credentials live: the metadata log and snapshots on every node's disk, and the node links, which are TLS between nodes ([ADR 0037](0037-tls-and-node-identity.md)). Whoever reads a node's data directory reads the user list itself.
- **The salt:** `lotse_auth::scram::made_up_salt(hash, user, key)`. The label keeps this use of the key apart from any later one; the NUL bytes keep mechanism and name apart. 16 bytes, as long as the salts clients draw, so a made-up salt does not stand out by its length. The two mechanisms' made-up salts differ, as a real user's two salts do. A known user's salt and the whole exchange are unchanged. `ScramServer::with_salt_key` sets the key; `ScramServer::new` keeps the unkeyed salt (the vectors of `sdk/conformance` do not change).
- **The cluster version decides,** through the key's record: below 0.5 the leader draws nothing and every node answers the unkeyed salt, the same as a 0.4 node, so a client asking two nodes during a rolling upgrade sees one salt. After the cluster version is raised, the leader draws the key at its next pass, and each node answers the keyed salt as soon as it has applied it. In the moment between, nodes that have applied the key and nodes that have not differ; that window is one metadata commit long and comes once in a cluster's life.
- **No missing-key case:** the key is not configuration and cannot be left out. A node whose metadata state holds no key answers the unkeyed salt only because the cluster is below 0.5 or the key's record has not reached it yet, both of which end by themselves; a new cluster takes 0.5 once every node has reported its versions, and its metadata leader draws the key at its next planning pass.

**No tools in `lotse mcp`:** nothing about the key is for an operator or an agent to see or change. It has no setting, no request and no state worth showing; whether a node keys its salts is visible only in a SCRAM answer, which is what an attacker must not learn from.

## Consequences

- A first SCRAM answer no longer tells an unknown user from a known one, a user without a SCRAM-SHA-256 credential from one with it, or a dead delegation token id from a live one, to anyone who does not hold the key. The exchange still fails at the proof exactly as a wrong password does. What stays: timing (a credential with more iterations than the usual 4,096 shows more iterations), and the unkeyed salt while 0.4 is in force.
- The made-up salt for a given name changes once, when a cluster at 0.5 draws its key. A client that remembered a salt sees a different one; SCRAM clients do not remember salts.
- The SHA-512 answer bytes for unknown users change; the vector of `lotse-auth`'s tests for the unkeyed salt still holds for a server without a key.
- Operators do nothing: no file, no setting, no step in an upgrade, no Helm secret. The cost is one more metadata record and snapshot section, and a secret in the metadata state.
- Cost if this ruling is wrong: the alternative, a key in a file the cluster file names (`[auth]`), made by `lotse certs` and distributed by the operator, can replace it in a later release: a node would prefer the file's key and the metadata record would be ignored. The salts would change once more, which costs nothing.
