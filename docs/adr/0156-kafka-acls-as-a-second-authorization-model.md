# 156. Kafka ACLs as a second authorization model

- Status: Accepted
- Date: 2026-12-12

## Context

Part 4 of the Kafka work ([ADR 0150](0150-kafka-clients-speak-to-lotse-through-listeners-in-the-node.md)) lets Kafka's admin tools manage access the way they do against Kafka: `kafka-acls.sh`, `AdminClient.createAcls`, Terraform providers and operators write ACLs. Lotse already decides access with role bindings per tenant and name prefix ([ADR 0039](0039-tenants-and-roles.md)), for every protocol. Two models that each answer on their own would give a principal two answers for one resource, depending on the protocol it speaks. The [Kafka protocol design](../superpowers/specs/2026-12-01-kafka-protocol-design.md) ("Authorization") asks for one answer per resource: a role or an ACL allows, an ACL deny refuses, and an ACL never grants managing ACLs or role bindings.

Kafka's `StandardAuthorizer` decides by its ACLs alone: a matching deny wins over any allow, an allow on `All` or on an operation that implies the one asked for allows, and `super.users` skip every ACL. `lotse_auth::acl` models that (`Acls::decide`, a deny covering only its own operation and `All`, never what it implies). The metadata group stores each tenant's ACLs and serves `CreateAcls`, `DescribeAcls` and `DeleteAcls` (keys 79 to 81, metadata tags 46 and 47, snapshot section 25, from cluster version 0.5).

## Decision

**`lotse-server`'s `Access` combines both models in one place: for a resource, an ACL deny refuses whatever a role says; otherwise a role or an ACL allow allows; otherwise the request is refused. Administration stays the roles' alone. Native and Kafka requests go through the same check.**

### One answer per resource

`Access::judge` asks the tenant's ACLs first: a deny that covers the operation refuses and is named; an allow that covers it allows. With no ACL speaking, the role decides (`role_allows`, the check of ADR 0039). `allow.everyone.if.no.acl.found` has no counterpart: with neither a role nor an ACL, the request is refused. Only the tenant's own ACLs count, the tenant of the resource or of the transactional or group id; an ACL of one tenant never reaches a name in another. Kafka's Cluster resource is the listener's tenant: an ACL on it, named `kafka-cluster`, holds in the tenant it is stored in, and its role half asks a role over the whole tenant (an empty name, so a binding with a prefix never covers it).

Entry points: `may` (a stream, queue or exchange, which are all Kafka's Topic), `may_acl` (a role operation on any resource type, its ACL operation by `kafka_op`), `may_kafka` (a Kafka operation, its role operation by `role_op`), `check` and `check_detail` (a whole native request), `check_group_id`, `delete_group_id`, `describe_group_id`, `describe_transactional_id` and `may_idempotent`.

### No super users

Lotse has no `super.users`. A deny holds for everyone it names, cluster admins included: a deny of `All` for `User:*` on topic `t` keeps every principal out of `t`, as an operator who writes it expects. It holds for what ACLs govern: topics (streams, queues, exchanges), groups, transactional ids, delegation tokens (once Kafka's token requests are served) and the Cluster resource's operations on data (`Create`, `IdempotentWrite`). It never touches administration, below. A cluster admin locked out of a topic by a deny is still a cluster admin and removes the deny. Without authentication the principal is Kafka's `User:ANONYMOUS`: everything is allowed, as before, except what an ACL denies to it or to `User:*`. A broker node is subject to no ACL.

### An ACL never makes an admin

Every administrative check asks the roles alone (`role_allows`) and never sees an ACL, so an ACL, even `All` on the Cluster resource, cannot make an admin, manage ACLs or bind roles. Managing ACLs (`CreateAcls`, `DescribeAcls`, `DeleteAcls`) needs a cluster admin or an admin of the whole tenant, by role. `DescribeAcls` is admin-only too: cluster viewers and auditors cannot list ACLs, because the list says who may do what and from where, which is as sensitive as the ACLs' power over data, and Kafka itself grants `DescribeAcls` only with `Describe` on the Cluster, which here would make an ACL decide who sees ACLs. The callers, decided one by one:

| Check | Model |
| --- | --- |
| `cluster_admin`, `sees_cluster`, `audits_cluster`, `knows_tenant` | role only |
| Users, tenants, role bindings, nodes, pins, placements, sessions, certificates, upgrades (`AlterUser`, `CreateTenant`, `DeleteTenant`, `AlterRoleBindings`, `AddNode`, `RemoveNode`, `MoveLeader`, `ReassignPartition`, `RevokeSessions`, `RevokeCertificate`, `RecordCertificate`, `RequestCertificate` for others, `AlterUpgrade`, `DescribeUsers`, `DescribeRoleBindings`, `DescribeCertificates`, `DescribeNodes`, `DescribeUpgrade`) | role only |
| `CreateAcls`, `DescribeAcls`, `DeleteAcls` (`manages_acls`) | role only |
| Storage limits, rates and connection limits (`AlterQuota`, `AlterRate`, `AlterConnectionLimit`, and their handlers in `client/quotas.rs`, `client/limits.rs`) | role only |
| Access tokens for others, certificate lists for others (`client/tokens.rs`, `client/certs.rs`) | role only |
| A tenant's audit log (`Operation::Audit`, `client/audit.rs`) | role only |
| Every `Operation::ClusterAdmin` or `Operation::Audit`: `kafka_op` maps neither to an ACL operation | role only |
| Native data and resource requests in `check` (table below) | role or ACL |
| What a listing shows: `Metadata`, `DescribeMetrics` (resources and groups), pattern and named group subscriptions, Kafka's `ListGroups`, `DescribeGroups`, `ConsumerGroupDescribe`, `FindCoordinator`, topic lookups | role or ACL |
| Kafka's translated requests: through `check` as their native request, and Kafka's own checks through the functions above | role or ACL |

### Operations

A native request needs on each resource the role operation it always did and the ACL operation Kafka checks for its request of the same kind; a request that is translated from Kafka is checked again as its native request, so both agree.

| Native request | Resource | Role | ACL |
| --- | --- | --- | --- |
| `Produce`, `Publish` (the exchange and each routed queue), `AddPartitionsToTxn` | Topic | Write | Write |
| `Fetch`, `Subscribe`, `Ack`, `Nack`, `CommitOffsets`, `AddOffsetsToTxn`, `GroupHeartbeat`, `DeleteOffsets` | Topic | Read | Read |
| `ListOffsets`, `OffsetFetch` | Topic | Read | Describe |
| `CreateStream`, `CreateQueue`, `DeclareExchange` | Cluster, else Topic | Admin on the name | Create |
| `DeleteResource`, `PurgeQueue` | Topic | Admin | Delete |
| `Bind`, `Unbind`, `Requeue`, `CreatePartitions` | Topic | Admin | Alter |
| `AlterConfigs` | Topic | Admin | AlterConfigs |
| `DescribeConfigs` | Topic | Describe | DescribeConfigs |
| What a principal sees (`Metadata` and the listings) | Topic | Describe | Describe |
| Transactional id of `Produce`, `InitProducer`, `AddPartitionsToTxn`, `EndTxn`, `AddOffsetsToTxn`, `Ack` | TransactionalId | Write | Write |
| Group of `GroupHeartbeat`, `CommitOffsets`, `AddOffsetsToTxn`, Kafka's classic group requests | Group | Read | Read |
| Group of `OffsetFetch` | Group | Read | Describe |
| Group of `DeleteGroups`, `DeleteOffsets` | Group | Read ([ADR 0154](0154-kafka-consumer-groups-on-the-coordinator.md)) | Delete |
| A group or transactional id `FindCoordinator`, `DescribeGroups`, `ListGroups` ask for | Group, TransactionalId | Describe | Describe |

A create is allowed, as Kafka's `CreateTopics` decides it, by an ACL allowing `Create` on the Cluster resource, or else by a role or an ACL allowing it on the name; the role half is asked only for the name, so a deny of `Create` on the name refuses a tenant admin too, unless an ACL allows `Create` on the Cluster. Kafka's `InitProducerId` without a transactional id needs `IdempotentWrite` on the Cluster resource (an ACL, or a role that writes in the whole tenant, through `may_kafka`) or `Write` on some topic of the tenant by Kafka's `authorizeByResourceType` (`Acls::allows_any`), where every role binding that writes under a prefix counts as an allow of that prefix; else `CLUSTER_AUTHORIZATION_FAILED` (31), audited. A native `InitProducer` without a transactional id stays free, as before: a producer id grants nothing by itself. `kafka_op` maps a role operation with no more exact counterpart (`Describe`, `Read`, `Write`, `Admin` to `Alter`), and `role_op` the other way for `may_kafka` (`Create`, `Delete`, `Alter`, `AlterConfigs` and `All` to `Admin`, `DescribeConfigs` to `Describe`, `IdempotentWrite` to `Write`; `ClusterAction` and the token operations to no role).

A resource a principal may not see stays unknown to it (ADR 0039): a topic whose `Describe` an ACL denies is answered as missing where parts 1 to 3 answer a topic the roles hide.

### Hosts

An ACL's host is the address the connection came from, `Conn`'s peer without its port and, for IPv6, without brackets, as Kafka writes it (`access::acl_host`); `*` is every host. A forwarded admin write ([ADR 0152](0152-a-node-forwards-an-admin-write-with-the-principal.md)) carries the client's address, so the metadata leader judges the client's host, not the forwarding node's.

### Auditing

A refusal is audited as a denial as before ([ADR 0149](0149-an-audit-log-in-a-replicated-hash-chained-group.md)). When an ACL deny refused it, the event's `before` names that entry as JSON, as a change names an ACL; the record format is unchanged.

### Kafka's ACL requests

Kafka's `CreateAcls`, `DescribeAcls` and `DeleteAcls` (versions 1 to 3; version 0, which knows no pattern types, is not offered) act on the listener's tenant and run as the native requests. Kafka's `ALTER` (create, delete) and `DESCRIBE` (describe) on the Cluster mean `manages_acls`: without it the whole request is refused with `CLUSTER_AUTHORIZATION_FAILED` and audited. Then each creation and each filter is answered on its own, as Kafka 4.4.0's controller answers the checks it makes per creation (`AclControlManager.validateNewAcl`, `validateFilter`): one no ACL can hold, or no filter can be, `INVALID_REQUEST` with why, also for an `UNKNOWN` or `ANY` value; while cluster version 0.4 is in force `UNSUPPORTED_VERSION`; the rest go to the metadata leader as one native write. Creating an entry that exists is a success that adds nothing, as in Kafka. A literal name may hold `*`, as Kafka's controller takes it: only the name `*` alone is every name of its type, any other literal name covers the name spelled with it (the first cut refused such names; Kafka 4.4.0's source, `AclControlManager.validateNewAcl`, shows Kafka takes them; the client suite only shows that Lotse now does). Two of Lotse's checks are stricter than Kafka's and stay: the principal `Group:*`, which never matches, and a host that is neither `*` nor an address. Kafka 4.4.0 also takes a CIDR range as the host from its metadata version 4.4-IV1; Lotse does not (`docs/status.md`).

Checked with real clients (`tests/kafka-clients/test_admin.py`, librdkafka through confluent-kafka 2.12): `create_acls`, `describe_acls` with `ANY` and `MATCH` filters, `delete_acls` answering what it removed, a create of an existing entry, a literal name with `*` taken by Lotse, and a deny on `Write` for a cluster admin refusing its produce while `Metadata` and fetches go on.

## Consequences

- One rule for every protocol: a Kafka tool's ACLs also govern native clients and the SDKs, and a role binding also lets a Kafka client in.
- An operator can lock a topic down for everyone with one deny, and no ACL can escalate to administration; the price is that a cluster admin is not exempt from a deny on data, and lifting one is an explicit `DeleteAcls`.
- Every check of a resource now takes the client's host; `Access::may` and `check` gained the parameter, so every caller was decided again (the table above).
- ACLs are copied into every node's `Access` with the rest of the metadata state; a tenant holds at most 10,000.
- Delegation tokens' ACLs (`DescribeTokens` on a token) take effect with Kafka's token requests, later in part 4.
- `lotse mcp` has the ACL surface: `describe_acls` (a tenant's entries a filter matches), `create_acl` (one entry) and `delete_acls` (the entries of one principal on one resource name that match, with `confirm` the principal and the name separated by one space, such as `User:alice orders`, so an agent names whose access it removes; literal entries unless `pattern` is `prefixed`, whose `confirm` ends the name with `*`, as `User:alice orders*`, and never any pattern or `match`, so it removes no more than `confirm` shows). Each is the native request as the signed-in principal, so the broker refuses it to anyone without an admin role of the whole tenant or a cluster admin's, as above; a deny an agent writes for itself takes effect on its own requests too. The SDKs read and write the three requests and their answers (they are in the golden vectors), without calls of their own yet; the console gets the surface later in part 4.
