# 157. SCRAM-SHA-256 and PLAIN on Kafka listeners

- Status: Accepted
- Date: 2026-12-13

## Context

Kafka clients sign in with SASL SCRAM-SHA-256, SCRAM-SHA-512, PLAIN, OAUTHBEARER or a client certificate. Lotse stores one SCRAM-SHA-512 credential per user in the metadata group ([ADR 0038](0038-authentication.md)) and offers SCRAM-SHA-512, OAUTHBEARER and `LOTSE-TOKEN` on every listener. Many Kafka deployments, tools and managed-service habits use SCRAM-SHA-256 or PLAIN, so part 4 of the Kafka work ([ADR 0150](0150-kafka-clients-speak-to-lotse-through-listeners-in-the-node.md)) adds both, on Kafka listeners. The [Kafka protocol design](../superpowers/specs/2026-12-01-kafka-protocol-design.md) ("Sign-in") settles the outline: PLAIN only over TLS, checked against the SCRAM-SHA-512 credential; SCRAM-SHA-256 as a second credential stored beside the first when a password is set, from cluster version 0.5, so users set before have none until their password is set again.

A SCRAM credential is bound to its hash: a SHA-256 credential cannot be derived from a SHA-512 one, only from the password. The broker never sees the password (ADR 0038, ADR 0089: the console's browser derives the credential), so the second credential has to come from whoever sets the password.

## Decision

**A user has a SCRAM-SHA-512 credential and, for a password set from cluster version 0.5, a SCRAM-SHA-256 credential beside it, each with a salt of its own. Kafka listeners offer SCRAM-SHA-512, SCRAM-SHA-256 and OAUTHBEARER (and PLAIN, below); native listeners keep SCRAM-SHA-512, OAUTHBEARER and `LOTSE-TOKEN`. A user without a SHA-256 credential fails SCRAM-SHA-256 exactly as with a wrong password.**

### SCRAM-SHA-256

- `lotse_auth::scram` is built on either hash: `ScramHash::{Sha256, Sha512}`, keys of 32 or 64 bytes. `ScramCredential::new(hash, ..)`, `ScramCredential::from_salted(hash, ..)` (for Kafka's `AlterUserScramCredentials`, which sends a salted password), `ScramServer::new(hash)` and `ScramClient::new(hash, ..)`. A credential does not carry its hash; `is_valid(hash)` checks the keys' length, and a server takes only a credential valid for its own hash, so a SHA-512 credential is never what a SHA-256 proof is checked against. The SHA-512 exchange is unchanged byte for byte, the made-up salt for an unknown user too.
- Setting a password sends both credentials: `AlterUser` tag 0 `credential_256`, only beside a SHA-512 credential. The Rust client's `set_user_password` and the console's browser derive both, each with a fresh 16-byte salt. Separate salts avoid one more signal: with one salt for both, a user who has both would show the same salt under both mechanisms. They do not hide which credentials a user has, because the made-up salt is computable (below).
- The metadata leader keeps the SHA-256 credential only from cluster version 0.5 (`version::KAFKA_SINCE`, ADR 0127) and drops it before, storing SHA-512's alone. `SetUser` writes the pair with credential flag 2, which a node before 0.5 refuses to read, and a snapshot holds the SHA-256 credentials as section 26, written only from 0.5. Both are read either way. A password set without a SHA-256 credential removes the user's earlier one, which belongs to the old password.
- Users from the node configuration have a SHA-512 credential only; they cannot sign in with SCRAM-SHA-256.
- A user without a SHA-256 credential, unknown or not, gets a first answer of the same form, with a made-up salt that depends only on the name and the mechanism, then `SASL_AUTHENTICATION_FAILED` (58) with the same message as a wrong password, and the connection closes. At the proof step the three cases cannot be told apart. The salt can: it is an unkeyed SHA-512 of a public string, so anyone who knows the algorithm computes it from the name and learns from the first answer whether the user has a SHA-256 credential (over SHA-512, whether the user exists). This was already so for SHA-512 since [ADR 0038](0038-authentication.md); the fix, a made-up salt keyed under a cluster-wide secret, changes the SHA-512 answer too and is a separate decision (known gap in `docs/status.md`). Setting the password again from 0.5 gives both.
- `DescribeSessions` names the mechanism `5` (`session_mechanism::SCRAM_SHA_256`); the audit log names it `scram-sha-256` (SHA-512 stays `scram`).
- Only Kafka listeners offer SCRAM-SHA-256: native clients have SHA-512 and gain nothing from a second hash, and a native listener that took it would widen what a stolen SHA-256 credential reaches.

### PLAIN

- SASL PLAIN is offered on Kafka listeners only, and only on a connection over TLS: the password travels in the message. A connection is over TLS when the node's runtime verifies peers (`Net::verifies_peers`); without it, as for plain TCP on loopback, PLAIN is neither named in `SaslHandshake`'s list nor chosen, and the session refuses a PLAIN message even so. Native listeners never offer it. It needs SCRAM switched on (`[auth] scram`), as it checks the SCRAM credential.
- It is checked against the stored SCRAM-SHA-512 credential, which every user has (configured users and users set before 0.5 too), so it needs no new storage and no cluster version: the node derives the salted password from the presented password with the credential's salt and iterations (PBKDF2-HMAC-SHA-512, `ScramCredential::matches_password`) and compares the derived stored key in constant time. A credential whose iterations lie outside `MIN_ITERATIONS` to `MAX_ITERATIONS` is not trusted and never matches, so a stored count cannot make a sign-in cost more than a SCRAM one.
- The message is read as Kafka's `PlainSaslServer` reads it: three UTF-8 parts split by NUL, user and password not empty. The authorization identity must be empty or name the user; any other is refused. Kafka checks it after the password; Lotse checks it first, so the refusal for it, which has a message of its own, says nothing about the password.
- A wrong password, an unknown user and a malformed message answer `SASL_AUTHENTICATION_FAILED` (58) with the same message, and the connection closes. An unknown user's password is derived against a stand-in credential at `MIN_ITERATIONS`, which is what a password set through the client or the console uses, so the work done is comparable too (a user whose credential has more iterations takes longer whichever password is sent). PLAIN has no salt exchange, so it adds nothing to the computable SCRAM salt of the known gap: PLAIN itself does not tell whether a user exists, while SCRAM's first step still does.
- One PBKDF2 derivation an attempt is the cost; the new connections an address may open per second bound the attempts ([ADR 0148](0148-throttling-byte-rates-and-connection-limits.md)), as each failure closes the connection.
- `DescribeSessions` names the mechanism `6` (`session_mechanism::PLAIN`); the audit log names it `plain`, a refusal naming the user tried and never the password.

### Formats

| What | Where | From |
| --- | --- | --- |
| `AlterUser` tag 0 `credential_256` | native protocol | always sent by the Rust client and console; stored from 0.5 |
| `SetUser` credential flag 2 (SHA-512 then SHA-256) | metadata tag 7 | cluster version 0.5 |
| users' SHA-256 credentials | metadata snapshot section 26 | cluster version 0.5 |
| session mechanisms 5 and 6 | `DescribeSessions` | release 0.5 |
| PLAIN | none: checked against the SCRAM-SHA-512 credential | release 0.5, any cluster version |

## Consequences

- Kafka clients configured for SCRAM-SHA-256 sign in once their user's password was set from 0.5. After an upgrade, users set before need their password set again for SCRAM-SHA-256; until then they sign in with SCRAM-SHA-512 or PLAIN.
- A Kafka listener on plain TCP (loopback only) offers no PLAIN: clients there use SCRAM.
- Setting a password costs the client a second PBKDF2 derivation.
- The SDKs (Java, Kotlin, C#, Node.js) still send SHA-512's credential alone: a password they set does not sign in with SCRAM-SHA-256 until they send the tag too. The golden vectors leave the tag out until they do.
- `lotse mcp` gains no tools: signing in is not something an agent asks a cluster to do, and setting a password already goes through the client, which sends both credentials.
