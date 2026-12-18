# 159. Kafka delegation tokens on access tokens

- Status: Accepted
- Date: 2026-12-13

## Context

Kafka's admin tools make, list, renew and expire delegation tokens with `CreateDelegationToken`, `DescribeDelegationToken`, `RenewDelegationToken` and `ExpireDelegationToken` (KIP-48, KIP-373), and a Kafka client signs in with one over SCRAM: the token's id as the user name, its HMAC in base64 as the password, and the SCRAM extension `tokenauth=true` in the first message. Kafka's broker keeps each token's SCRAM credentials, derived from the HMAC, and answers the create with the HMAC itself, so the client learns its secret from the broker.

Lotse has access tokens ([ADR 0133](0133-access-tokens-with-fixed-lifetimes.md)): a credential that acts as its owner, with one of five fixed lifetimes, made, listed and revoked by the native `CreateToken`, `DescribeTokens` and `RevokeToken`. The client draws the secret and sends only its SHA-256, which the metadata group keeps; the text `lotse_tok_<id>_<secret>` signs in with SASL `LOTSE-TOKEN`; the id is the index of the record that made the token. Part 4 of the Kafka work ([ADR 0150](0150-kafka-clients-speak-to-lotse-through-listeners-in-the-node.md)) has to answer Kafka's token requests and sign Kafka clients in with them on that model. SCRAM for Kafka clients exists ([ADR 0157](0157-scram-sha-256-and-plain-on-kafka-listeners.md)), with a known gap: an unknown user's made-up salt is computable, so a first answer tells whether a name has a credential.

## Decision

**A Kafka delegation token is an access token of ADR 0133 that also carries SCRAM-SHA-256 and SCRAM-SHA-512 credentials of its text. The node that takes the create draws the secret and the id, derives the credentials, and sends the metadata leader the secret's SHA-256 and the credentials, never the secret; the answer carries the token's id in decimal and its text as the HMAC. The four requests run as the native token requests, by role and ownership, never by a Kafka ACL.**

### Create

- **The node draws the secret, not the client:** Kafka's protocol returns it in the answer. 32 bytes and the token's id come from the runtime's source of secrets (`Rng::fill_secret`).
- **The id is drawn too, at or above 2^63, before the record is written.** A Kafka client's SCRAM password is the HMAC in base64, the HMAC is the token's text, and the text names the id: the credentials can only be derived once the id is known, and a record's index is known only once it is written. Indexes never reach 2^63, so a drawn id never meets a native one. The leader refuses a drawn id below 2^63 or one a token holds (`INVALID_REQUEST`), and a record of an id taken meanwhile is without effect: the answer is decided once it applied (`AdminThen::Token` with `kept`), as ADR 0157's `ScramAltered`, and a token that did not hold is refused, never answered success.
- **The credentials:** both SCRAM mechanisms of the password `base64(text)` (with padding, as Java's encoder writes it), each with a random 16-byte salt and 4,096 iterations. They are derived in the main loop; the node takes at most 32 at once and then 32 a second (the budget of ADR 0157's PLAIN, a separate one), and refuses the rest with `THROTTLING_QUOTA_EXCEEDED` (89) before anything is drawn. A refusal takes no turn, so a flood held back does not push later creates further back; only checks that come before the budget refuse without any.
- **The native request:** `CreateToken` gains tag 0 `kafka` (the id and both credentials). Only a node sends it, and only while cluster version 0.5 is in force: the leader takes the tag only on a request a node translated from a Kafka client's, on itself or carried by a `Forward`, which only member nodes may send (`Dialect::Translated`); a client's own `CreateToken` with it is `INVALID_REQUEST` before anything else is judged and writes nothing, so nobody stores credentials not derived from a token's text or skips the derivation budget. The forwarded writes of ADR 0152 all run as translated requests for this; from any node it is forwarded to the metadata leader ([ADR 0152](0152-a-node-forwards-an-admin-write-with-the-principal.md)), which now forwards `CreateToken` with the tag and `RevokeToken`. A node of an earlier release would not know the tag: it is never sent to one, since 0.5 in force means every node supports it.
- **The record:** `CreateToken` with the credentials is written as metadata tag 50 (the fields of tag 35, then the two credentials), kept under its id (a record naming an id below 2^63 does nothing), and the tokens' credentials go into snapshot section 27; both only from cluster version 0.5, read either way. Below 0.5 the create is answered `UNSUPPORTED_VERSION` (35) and nothing is drawn or sent.
- **The answer:** the token id is the id in decimal, the HMAC the text (`Token::text`), the issue time the leader's, and the expiry and the maximum time both the expiry. Who asked is named from version 3, as Kafka does.
- **Owner and lifetime:** the owner is the requester, or from version 3 a named `User` principal; another type, for the owner or a renewer, is `INVALID_PRINCIPAL_TYPE` (67). `max_lifetime_ms` is rounded up to the next of 7, 30, 90, 180 and 365 days; 0 and less mean 7 days, Kafka's "server default"; over 365 days is `INVALID_REQUEST` (42). Renewers are checked and not kept: a renewal changes nothing.

### Who may

- **The native rule, by role and ownership:** a user makes tokens for themselves, a cluster admin for anyone; refused `DELEGATION_TOKEN_AUTHORIZATION_FAILED` (65), audited as a denied `CreateToken` naming no secret. A user lists their own tokens, a cluster admin or viewer every one. A user expires their own, a cluster admin anyone's; another's is `DELEGATION_TOKEN_OWNER_MISMATCH` (63), audited as a denied `RevokeToken`.
- **Kafka ACLs are not consulted.** Tokens are the whole cluster's credentials, ACLs a tenant's ([ADR 0156](0156-kafka-acls-as-a-second-authorization-model.md)), and Kafka checks `CREATE_TOKENS` and `DESCRIBE_TOKENS` on the `User` resource, a type Lotse's ACLs do not have. No ACL makes a token that acts as someone else, nor lists another's tokens, and no ACL deny refuses a user's own token. Ruling of this task; if wrong, an operator who expects an ACL on `DelegationToken` to grant or deny sees no effect.
- **A session signed in with a token does nothing with tokens:** each of the four requests is `DELEGATION_TOKEN_REQUEST_NOT_ALLOWED` (64), as Kafka refuses token requests over a token's session, audited as the native request it stands for (a create `CreateToken`, a describe or a renewal `DescribeTokens`, an expiry the `RevokeToken` of the id its HMAC names, else `DescribeTokens`); natively it still cannot create one (ADR 0133). A Kafka token sign-in is session mechanism 4 (`TOKEN`), as `LOTSE-TOKEN`'s.
- `[auth] tokens = false` answers all four `DELEGATION_TOKEN_AUTH_DISABLED` (61) and signs no token in.

### Describe, renew, expire

- **Describe** is the native `DescribeTokens`, served by any node whose replica of the metadata group keeps up (ADR 0141), at every cluster version. It lists Kafka tokens only (ids at or above 2^63; a native token cannot sign in over SCRAM), filtered by the owners asked for (`User` principals; null for all, an empty list for none). The HMAC is empty: the cluster keeps no secret to show.
- **Renew** answers the token's expiry and changes nothing: lifetimes are fixed (ADR 0133).
- **Expire** with a period of 0 or more changes nothing and answers the expiry; with a negative one it revokes the token through the native `RevokeToken` and answers the time of the request. Below cluster version 0.5 a revoke is answered 35, since a node forwards nothing then.
- **Both find the token by its HMAC**, the text, checked against the stored hash in constant time as a sign-in checks it, on this node's replica of the metadata group: not a Kafka token's text, an unknown id or another hash `DELEGATION_TOKEN_NOT_FOUND` (62), expired `DELEGATION_TOKEN_EXPIRED` (66), another's `DELEGATION_TOKEN_OWNER_MISMATCH` (63), audited as a `DescribeTokens` of the owner's tokens for a renewal and a `RevokeToken` for an expiry. A token made on another node and not yet applied here is not found until it is.

### Sign-in

- **A Kafka listener takes `tokenauth=true`** (case-insensitive, the last one deciding) in SCRAM's first message, of either mechanism. The name is the token's id in decimal as Lotse writes it (no sign, no leading zero); the credential is the token's, of that mechanism, while tokens sign in, the node's metadata view holds the token, it has not expired by the node's clock and it has credentials. The extension is part of the signed exchange. A token login and a user login of the same name are different logins: neither takes the other's password. User names are any string, so a user may be named as a token's id: their password never signs in as the token's owner, on a native listener a token login looks nothing up and the step after the proof refuses it there too, and a user login with that name is that user.
- **Everything else fails as a wrong password does, along the same path:** an unknown, expired or revoked id, a native token, a token on a native listener, a wrong password. The first answer has the made-up salt of an unknown user of that name, the proof fails, the code is `SASL_AUTHENTICATION_FAILED` (58) with the same message, and the connection closes. After the proof the token is looked up again: one revoked or expired between the two steps fails the same way.
- **The session** acts as the owner with no IdP groups, dates from the token's creation (so a revocation of the owner's sessions covers it, [ADR 0070](0070-revoking-sessions-by-principal.md)), and ends when the token expires or is revoked, as a `LOTSE-TOKEN` session does. The text signs in natively with `LOTSE-TOKEN` too.

### What is hidden and what is not

- **Hidden:** the secret and the text are never stored, logged or audited: the record and the snapshot hold the SHA-256 of the secret and SCRAM credentials (salts, stored keys and server keys), none of which signs anyone in without the text; the audit log names a token's id, owner, expiry and that it signs in over SCRAM, never a salt, key or hash. Whether a guessed password is right is learnt only from the proof. Ids are drawn from 63 random bits, so an id is not found by guessing.
- **Not hidden:** an id is not secret. The audit log, `DescribeTokens` (to whoever may list the token) and the answer to the create name it. Whoever knows an id can tell from the first SCRAM answer whether that token is live: a live token's salt is its own, every other id's is the computable made-up salt of ADR 0157's known gap. The proof still fails without the text. This does not widen that gap; a keyed made-up salt would close both. (Note, 2026-12-15: closed by [ADR 0163](0163-scram-made-up-salts-are-keyed-under-a-cluster-secret.md): from cluster version 0.5 every other id's made-up salt is keyed, so an id's salt no longer tells whether its token lives.)

### Around it

- **Quotas:** a token's session is its owner, so the owner's byte rates and connection limit apply ([ADR 0148](0148-throttling-byte-rates-and-connection-limits.md), [ADR 0158](0158-kafka-client-quotas-map-onto-principal-byte-rates.md)); there is no quota of its own per token. Kafka's `controller_mutation_rate` is refused (ADR 0158), so token creations are bounded by the node's derivation budget above instead.
- **`lotse mcp` needs no new tool:** `list_tokens` lists Kafka tokens as any other, and making a token is the user's own act, whose secret an agent should not hold ([ADR 0134](0134-lotse-mcp-a-separate-command-for-ai-agents.md)).
- The four requests enter the `ApiVersions` table at Kafka 4.4.0's versions: `CreateDelegationToken` 1 to 3, `RenewDelegationToken` 1 to 2, `ExpireDelegationToken` 1 to 2, `DescribeDelegationToken` 1 to 3.

### Checked

Against Kafka 4.4.0's `KafkaApis`: a token's session is refused 64 before anything else (`allowTokenRequests`), an empty or null owner is the requester, and `ScramExtensions` reads `tokenauth` by its exact name with a value compared ignoring case (`Boolean.parseBoolean`). Neither librdkafka's Python client nor kafka-python has calls for the four token requests, so only Lotse's own test client (`lotse_kafka::testing`) has spoken them; a real client's sign-in with a token is not checked.

## Consequences

- Kafka's `kafka-delegation-tokens` and admin clients make, list and expire tokens, and Kafka clients sign in with them over SCRAM-SHA-256 or SCRAM-SHA-512; the same token signs in natively.
- **A Kafka token's HMAC is shown once,** in the answer to its create, as a native token's text is; describe cannot show it again, where Kafka's broker shows the HMAC to the owner.
- **Renewal does nothing:** Kafka clients that renew a token before its expiry time keep working until the fixed lifetime ends, then need a new token. Renewers are not kept, so only the owner or a cluster admin expires a token, where Kafka lets a renewer.
- **Token ids of two kinds:** native ones below 2^63 from record indexes, Kafka ones at or above it, drawn. The native requests list and revoke both.
- **Two derivations in the main loop per create,** bounded per node; a flood of creates is refused with 89 for up to a few seconds, for every user of the node.
- **Expire and renew read the receiving node's view:** a token just made elsewhere is not found there for a moment.
