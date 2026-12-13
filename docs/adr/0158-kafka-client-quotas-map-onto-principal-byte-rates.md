# 158. Kafka client quotas map onto principal byte rates

- Status: Accepted
- Date: 2026-12-13

## Context

Kafka's admin tools set and read client quotas with `AlterClientQuotas` and `DescribeClientQuotas` (KIP-546): byte rates in (`producer_byte_rate`) and out (`consumer_byte_rate`), a share of request time (`request_percentage`), a rate of partition mutations (`controller_mutation_rate`) and new connections per address (`connection_creation_rate`), each for an entity made of a user, a client id, both, or an IP address, a name or the default of its type. Kafka's broker resolves the most specific entity that matches a connection and meters it.

Lotse limits by principal ([ADR 0148](0148-throttling-byte-rates-and-connection-limits.md)): byte rates in and out per tenant and per user or IdP group within it, open connections per principal, and new connections per address as a node setting. A client id is a string a client chooses for itself, not an identity Lotse checks; it limits nothing. Part 4 of the Kafka work ([ADR 0150](0150-kafka-clients-speak-to-lotse-through-listeners-in-the-node.md)) has to answer Kafka's quota requests on that model, without a new format, since the rates of ADR 0148 already exist from cluster version 0.3.

## Decision

**A Kafka client quota of the entity `user` alone is a byte rate of ADR 0148 in the listener's tenant: a named user's `producer_byte_rate` and `consumer_byte_rate` are that user's rates in and out, in bytes per second, and the default user is the tenant's own rate. Every other entity and key is refused with `INVALID_REQUEST` (42), naming what Lotse does not take.**

### What maps

- `user=<name>` with `producer_byte_rate` or `consumer_byte_rate` is the native rate of that user in the tenant (`AlterRate` with a user subject), in or out.
- `user=<default>` (a null name) is the tenant's own rate (`AlterRate` without a subject). This is not Kafka's meaning: Kafka's default user quota applies to each user without a quota of their own, metered per user, while the tenant's own rate covers the traffic of everyone in the tenant together on a node. Lotse has no per-user default rate; the tenant's own rate is the nearest thing it has and the one a Kafka operator most likely wants when they set a default for "everyone". As natively, only a cluster admin sets it.
- IdP group rates have no Kafka entity: `DescribeClientQuotas` leaves them out, and Kafka's requests cannot set them; the native requests, `lotse mcp` and the console do.
- Refused with `INVALID_REQUEST`, per entry, naming the reason: an entity of type `client-id` or `ip`, a user combined with a client id, and the keys `request_percentage`, `controller_mutation_rate` and `connection_creation_rate`. The new-connection rate per address stays a node setting (`[limits] connections_per_ip_per_s`), and open connections per principal stay the native `AlterConnectionLimit`.

### Alter

- **Authorization first, by role:** Kafka asks `ALTER_CONFIGS` on the Cluster resource. Rates belong to admins (ADR 0148), and an ACL never makes an admin ([ADR 0156](0156-kafka-acls-as-a-second-authorization-model.md)), so the whole request needs a role that sets user rates in the tenant: an admin of the whole tenant or a cluster admin, the check of the native `AlterRate`. Without it every entry is `CLUSTER_AUTHORIZATION_FAILED` (31), audited as a denial in the listener's tenant.
- **Then each entry as Kafka's `ClientQuotaControlManager` validates it:** an empty entity, an unknown entity type, an empty name, a type twice in one entity and an IP combined with anything are 42 with Kafka's messages; then Lotse's restriction above. Each operation's key must be one of the two rates; a value must be a whole number of at least 1 (natively a rate is at least 1 byte per second; Kafka requires more than 0) and below 2^63; a later operation on a key replaces an earlier one, as in Kafka. A user named in more than one entry of the request is 42 in each, since which one wins is not said. An entry refused for any reason changes nothing; the other entries go on.
- **Then each entry as the metadata leader judges an `AlterRate`**, against this node's applied state with the same function (`client::limits::alter_rate_change`): the cluster version (rates from 0.3, so below it `UNSUPPORTED_VERSION` (35) and nothing is sent), the role for this subject (the default user is a cluster admin's: 31, audited), a rate a cluster admin set (only a cluster admin changes it: 31, audited), and the number of rates a tenant holds. `validate_only` stops here and writes nothing.
- **Then one native `AlterRate` per user**, sent to the metadata leader, from any other node in the internal `Forward` ([ADR 0152](0152-a-node-forwards-an-admin-write-with-the-principal.md)), which now carries `AlterRate` too. The leader judges it again against its own state. Each entry's answer is the native answer: a refusal before the write `LEADER_NOT_AVAILABLE` (5), a lost answer `REQUEST_TIMED_OUT` (7).
- **A direction the entry leaves alone keeps what the node has applied:** `AlterRate` sets both directions at once, so an entry that sets only `producer_byte_rate` sends the out rate this node holds. Removing both directions removes the rate; removing what is not there is no error, as in Kafka.
- **No new format and no native message changes:** `SetRate` exists from cluster version 0.3, and the `Forward` that carries a write from another node exists from 0.5. At 0.3 and 0.4 only the metadata leader's own listener takes a quota change; another node answers 5 (ADR 0152 sends no `Forward` below 0.5).

### Describe

- **Authorization:** Kafka asks `DESCRIBE_CONFIGS` on the Cluster resource. A rate of another user names them, so as natively only those who list every rate of the tenant read it: a cluster admin or cluster viewer, or an admin of the whole tenant, by role (`client::limits::lists_rates`, which the native `DescribeLimits` uses too). Without it the answer is 31 with no entries, audited.
- **The filter as Kafka's `ClientQuotasImage.describe` reads it:** an empty or repeated entity type, an exact match without a name, a default or any-name match with one, and an IP combined with a user or client id are 42; an unknown entity type or match type 35, as Kafka. A strict filter matches only entities with exactly the types it names; every type named must be the entity's, with the name asked for, the default for match type 1, any for match type 2 (the default too). Lotse's entities have one type, `user`, so a filter naming a client id or an IP matches nothing.
- **Served like `DescribeLimits`:** by any node from its replica of the metadata group, once it keeps up (ADR 0141); it needs no new format and works at every cluster version.

### Around it

- `throttle_time_ms` in Kafka's `Produce` and `Fetch` answers already carries the native `throttle_ms` (ADR 0150); a user over a rate set through Kafka is slowed the same way.
- **`lotse mcp` needs no new tool:** `describe_limits` and `set_rate` already read and set the same rates as the signed-in principal ([ADR 0134](0134-lotse-mcp-a-separate-command-for-ai-agents.md)).
- `DescribeClientQuotas` and `AlterClientQuotas` enter the `ApiVersions` table at versions 0 to 1.

## Consequences

- Kafka's `kafka-configs --entity-type users` and admin clients manage the per-user byte rates Lotse enforces, and see what the native requests set.
- **The default user is not Kafka's default.** A Kafka operator who sets `user=<default>` to 10 MB/s limits the whole tenant's traffic on each node to 10 MB/s, not each user. A per-user default rate would be a new metadata format and a change of ADR 0148's resolution; it waits for a need.
- **Client ids and addresses are not limited through Kafka.** Requests that name them are refused per entry with the reason, never taken and ignored.
- **A direction left alone is taken from the node's applied state:** if another admin changed it a moment earlier and this node has not applied that yet, the entry writes the older value back. Closing that race needs `AlterRate` to name the directions it changes, a native message change left for a need.
- Below cluster version 0.5 a quota change sent to a node that does not lead the metadata group is answered `LEADER_NOT_AVAILABLE` until the cluster is raised, as every forwarded admin write is.
