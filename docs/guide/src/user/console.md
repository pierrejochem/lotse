# The management console

The console is a web app for looking at a cluster and, if your roles allow, changing it. It shows streams, queues, nodes and tenants, with live numbers and charts. It runs on a node of its own and talks to the cluster as you.

Ask your administrator for its address. The setup of the console itself is in [the administration guide](../admin/console.md).

## Sign in

Users sign in with OpenID Connect at the identity provider the cluster trusts. On a development machine, the console may instead be in dev mode with one configured user and an optional password. The console passes your credential on to the cluster, so every screen shows only what your roles allow ([ADR 0040](https://github.com/pierrejochem/lotse/blob/main/docs/adr/0040-console-sign-in.md)). A queue you may not see is not listed. Sessions survive a console restart ([ADR 0042](https://github.com/pierrejochem/lotse/blob/main/docs/adr/0042-the-console-keeps-its-session-key.md)).

## Overview

The overview shows the cluster at a glance: nodes, groups, throughput and latency. Charts add up only the streams and queues you may see, and history gets coarser with age ([ADR 0045](https://github.com/pierrejochem/lotse/blob/main/docs/adr/0045-chart-history-coarser-with-age.md)). What a real cluster does not report yet, such as zones, disk limits or quotas, shows as a dash.

![Cluster overview](../images/overview.png)

## Nodes

The nodes page lists each node with its state, replicas and leaders, and shows a rolling upgrade while one runs: the cluster version, which node holds the restart turn, and each node's release. A cluster admin pauses and resumes turns there and raises the cluster version once every node runs the new release ([Upgrades](../admin/upgrades.md)).

![Nodes](../images/nodes.png)

## Streams

The list shows each stream with its partitions, replication and rates. The detail page shows its partitions, where their leaders are, retention, and a message browser.

![Streams](../images/streams.png)

![Stream detail](../images/stream-detail.png)

A cluster admin can pin a partition's leader to one of its voters from the detail page ("Pin to"). The spreading of leaders then leaves that partition alone ([ADR 0065](https://github.com/pierrejochem/lotse/blob/main/docs/adr/0065-pinned-leaders.md)).

## Queues

The list shows the messages per queue and how many were dead-lettered. The detail page shows tags for the queue's priority levels, single active consumer and dead-letter setting, the dead-lettered count, the dead letters held in the dead-letter queue, and charts.

![Queues](../images/queues.png)

![Queue detail](../images/queue-detail.png)

### Purge

**Purge** removes the ready messages of a queue. Messages a consumer holds, and messages in open transactions, stay. The console asks you to type the queue's name again before it acts. You need the tenant-admin role on the queue.

### Requeue

On a queue that is another queue's dead-letter queue, **Requeue all** moves its messages back to the queues they came from. A message moves once. Messages whose origin is unknown or gone stay where they are. Same role as for purge. Both actions are done as you ([ADR 0066](https://github.com/pierrejochem/lotse/blob/main/docs/adr/0066-console-actions.md), [ADR 0064](https://github.com/pierrejochem/lotse/blob/main/docs/adr/0064-purge-and-requeue.md)).

## Record browser

The record browser reads the records of a stream partition without joining a consumer group or moving an offset. Choose a stream, a partition and a start offset, then *Read 50 records*. *Oldest*, *Older*, *Newer* and *Latest* page through the log; *Older* means lower offsets. Records of open transactions show as *Uncommitted*; the switch *Show uncommitted records* turns them off, which is the view of a consumer that reads only committed records. Choosing a record opens its key, headers and value beside the table. Every read is logged with your name.

![Record browser](../images/messages.png)

## Tenants

The tenant page lists tenants and the role bindings that apply to them: who holds which of the seven roles, on which name prefix.

![Tenants](../images/tenants.png)

## People and credentials

The *People and credentials* pages manage who may sign in and what they may do, as you: every change is a request the cluster checks against your roles, and the console adds no rights of its own ([ADR 0089](https://github.com/pierrejochem/lotse/blob/main/docs/adr/0089-console-users-and-access.md)). Users, role bindings and certificates are for cluster admins; every signed-in user sees their own tokens, sessions and certificate requests. In the sidebar the pages are *Users*, *Role bindings*, *Tokens*, *Certificates* and *Sessions*; on a narrow screen they are tabs above the page.

**Users** lists the SCRAM users and where each comes from. *Create user* and *Set password* turn the password into a salted key in your browser and send only the key; the console never sees the password. The row's *…* menu holds *Set password*, *Revoke sessions* and *Delete user*; each asks you to type the name again, and the red button that confirms stays off until you do.

![Users](../images/users.png)

**Role bindings** shows every binding over all tenants with its source, and adds or removes bindings for users and identity provider groups. Bindings from the node configuration are read only.

![Role bindings](../images/bindings.png)

**Sessions** ends the sessions of a user or an identity provider group. Type the name again to confirm.

### Access tokens

**Tokens** lists the access tokens you may see, with name, owner, when each was made and when it ends, and the last four digits of its id. *Create token* asks for a name and one of five lifetimes: 1 week, 1 month (the default), 3 months, 6 months or 1 year. The text of the token appears once, with a copy button; it cannot be shown again, and the console keeps it only while that dialog is open ([ADR 0133](https://github.com/pierrejochem/lotse/blob/main/docs/adr/0133-access-tokens-with-fixed-lifetimes.md)).

![Tokens](../images/tokens.png)

A token acts as its owner with the roles bound to the owner's own name. Your identity provider's groups do not count, so if all your roles come from groups, the token grants nothing until a cluster admin binds a role to your name. *Revoke* asks you to type the token's name first: connections signed in with the token end at once. You see and revoke your own tokens; cluster admins see every token, can filter by owner, and can make a token for another principal, such as a service account. On a cluster below version 0.1 the dialog shows the cluster's message instead of making a token. See [Access tokens](../admin/access-tokens.md).

### Client certificates

**Certificates** lists the client certificates the nodes accepted, with the principal, when they expire and their state: valid, expiring within 30 days, expired or revoked. *Revoke* refuses a certificate on every node at once and ends the connections that showed it; type the serial again to confirm ([ADR 0090](https://github.com/pierrejochem/lotse/blob/main/docs/adr/0090-revoking-client-certificates-in-the-metadata-group.md), [ADR 0091](https://github.com/pierrejochem/lotse/blob/main/docs/adr/0091-client-certificate-inventory.md)).

![Certificates](../images/certificates.png)

*Request certificate* asks the CA holder for a new client certificate. Your browser makes the key and the signing request; the private key is saved as a file once and never reaches the console. The CA holder signs the request with `lotse certs --sign`, and the signed certificate can then be downloaded from the list ([ADR 0092](https://github.com/pierrejochem/lotse/blob/main/docs/adr/0092-requesting-and-signing-client-certificates.md)).

You need not be a cluster admin to ask for a certificate in your own name. The tab then lists only your requests, and the dialog fills in your name. Asking again replaces your request that is still waiting, and the key file of the old one will not fit a certificate signed from then on. If no role is bound to your name itself, the page says so: a certificate signs in without your identity provider's groups, so ask a cluster admin to bind a role to your name. Cluster admins see every request, and the tab shows how many wait for the CA holder ([ADR 0119](https://github.com/pierrejochem/lotse/blob/main/docs/adr/0119-users-request-certificates-in-their-own-name.md)).

![Request a certificate](../images/request-certificate.png)

## Audit log

The *Audit log* page lists who changed what in the cluster, who signed in and who was refused, oldest first ([ADR 0149](https://github.com/pierrejochem/lotse/blob/main/docs/adr/0149-an-audit-log-in-a-replicated-hash-chained-group.md)). It appears in the sidebar for cluster admins, cluster auditors and admins of a whole tenant; a tenant's admin sees that tenant's events only. Filter by principal, tenant and kind; *Details* shows how the principal signed in, from where, and for a change what it touched before and after; *Show more* reads on. On *Tenants*, the selected tenant's events are listed below its panel. Nothing on the page changes the log; see [The audit log](../admin/audit.md).

## When something is missing

If a stream or queue you expect is absent, check the tenant you are looking at and your role bindings first. What a principal may not see is unknown to it, so a missing permission looks like a missing resource.
