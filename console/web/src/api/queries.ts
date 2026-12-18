import { useInfiniteQuery, useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { api, unwrap, type S } from './client';
import { useLive } from './live';

export type Range = '15m' | '1h' | '6h' | '24h';

export const keys = {
  me: ['me'] as const,
  clusters: ['clusters'] as const,
  overview: (c: string) => ['overview', c] as const,
  nodes: (c: string) => ['nodes', c] as const,
  streams: (c: string) => ['streams', c] as const,
  stream: (c: string, n: string) => ['stream', c, n] as const,
  queues: (c: string) => ['queues', c] as const,
  queue: (c: string, n: string) => ['queue', c, n] as const,
  tenants: (c: string) => ['tenants', c] as const,
  users: (c: string) => ['users', c] as const,
  bindings: (c: string) => ['bindings', c] as const,
  acls: (c: string, tenant: string) => ['acls', c, tenant] as const,
  certificates: (c: string) => ['certificates', c] as const,
  certificateRequests: (c: string) => ['certificate-requests', c] as const,
  sessions: (c: string) => ['sessions', c] as const,
  tokens: (c: string, owner: string) => ['tokens', c, owner] as const,
  audit: (c: string, f: AuditFilter) => ['audit', c, f] as const,
  metrics: (c: string, s: string, r: Range) => ['metrics', c, s, r] as const,
};

const path = (cluster: string) => ({ params: { path: { cluster } } });

export const useMe = () => useQuery({ queryKey: keys.me, queryFn: () => unwrap(api.GET('/api/v1/me')) });

export const useClusters = () =>
  useQuery({ queryKey: keys.clusters, queryFn: () => unwrap(api.GET('/api/v1/clusters')), refetchInterval: 15_000 });

export function useOverview(cluster: string) {
  useLive({ kind: 'overview', cluster }, keys.overview(cluster));
  return useQuery({
    queryKey: keys.overview(cluster),
    queryFn: () => unwrap(api.GET('/api/v1/clusters/{cluster}/overview', path(cluster))),
  });
}

export function useNodes(cluster: string) {
  useLive({ kind: 'nodes', cluster }, keys.nodes(cluster));
  return useQuery({
    queryKey: keys.nodes(cluster),
    queryFn: () => unwrap(api.GET('/api/v1/clusters/{cluster}/nodes', path(cluster))),
  });
}

export const useStreams = (cluster: string) =>
  useQuery({
    queryKey: keys.streams(cluster),
    queryFn: () => unwrap(api.GET('/api/v1/clusters/{cluster}/streams', path(cluster))),
  });

export function useStream(cluster: string, name: string) {
  useLive(name ? { kind: 'stream', cluster, name } : null, keys.stream(cluster, name));
  return useQuery({
    // The record browser asks before its stream list has arrived; an empty name is not a stream.
    enabled: name !== '',
    queryKey: keys.stream(cluster, name),
    queryFn: () =>
      unwrap(api.GET('/api/v1/clusters/{cluster}/streams/{name}', { params: { path: { cluster, name } } })),
  });
}

export const useQueues = (cluster: string) =>
  useQuery({
    queryKey: keys.queues(cluster),
    queryFn: () => unwrap(api.GET('/api/v1/clusters/{cluster}/queues', path(cluster))),
  });

export function useQueue(cluster: string, name: string) {
  useLive({ kind: 'queue', cluster, name }, keys.queue(cluster, name));
  return useQuery({
    queryKey: keys.queue(cluster, name),
    queryFn: () =>
      unwrap(api.GET('/api/v1/clusters/{cluster}/queues/{name}', { params: { path: { cluster, name } } })),
  });
}

export const useTenants = (cluster: string, enabled = true) =>
  useQuery({
    queryKey: keys.tenants(cluster),
    queryFn: () => unwrap(api.GET('/api/v1/clusters/{cluster}/tenants', path(cluster))),
    enabled,
  });

/** The cluster's entry from the cluster list: what it has. */
export function useClusterRef(cluster: string) {
  return useClusters().data?.find((c) => c.id === cluster);
}

export const useMetrics = (cluster: string, series: string, range: Range) =>
  useQuery({
    queryKey: keys.metrics(cluster, series, range),
    queryFn: () =>
      unwrap(api.GET('/api/v1/clusters/{cluster}/metrics', { params: { path: { cluster }, query: { series, range } } })),
    refetchInterval: 10_000,
  });

export type ReadArgs = { stream: string; partition: number; offset: number; count: number; isolation: S['Isolation'] };

export const readRecords = (cluster: string, a: ReadArgs) =>
  unwrap(
    api.GET('/api/v1/clusters/{cluster}/streams/{name}/records', {
      params: {
        path: { cluster, name: a.stream },
        query: { partition: a.partition, offset: a.offset, count: a.count, isolation: a.isolation },
      },
    }),
  );

export function useCreateQueue(cluster: string) {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: (body: S['CreateQueue']) =>
      unwrap(api.POST('/api/v1/clusters/{cluster}/queues', { params: { path: { cluster } }, body })),
    onSuccess: () => {
      void qc.invalidateQueries({ queryKey: keys.queues(cluster) });
      void qc.invalidateQueries({ queryKey: keys.tenants(cluster) });
    },
  });
}

export function usePauseUpgrade(cluster: string) {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: () => unwrap(api.POST('/api/v1/clusters/{cluster}/upgrade/pause', path(cluster))),
    onSuccess: () => void qc.invalidateQueries({ queryKey: keys.nodes(cluster) }),
  });
}

/** Resumes a paused rolling upgrade (ADR 0127). */
export function useResumeUpgrade(cluster: string) {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: () => unwrap(api.POST('/api/v1/clusters/{cluster}/upgrade/resume', path(cluster))),
    onSuccess: () => void qc.invalidateQueries({ queryKey: keys.nodes(cluster) }),
  });
}

/** Raises the cluster version to the newest every node runs with (ADR 0127). */
export function useRaiseClusterVersion(cluster: string) {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: () => unwrap(api.POST('/api/v1/clusters/{cluster}/upgrade/raise', path(cluster))),
    onSuccess: () => void qc.invalidateQueries({ queryKey: keys.nodes(cluster) }),
  });
}

/** Purges a queue's ready messages; `confirm` is the queue's name typed again (ADR 0064). */
export function usePurgeQueue(cluster: string, name: string) {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: (confirm: string) =>
      unwrap(
        api.POST('/api/v1/clusters/{cluster}/queues/{name}/purge', {
          params: { path: { cluster, name } },
          body: { confirm },
        }),
      ),
    onSuccess: () => {
      void qc.invalidateQueries({ queryKey: keys.queue(cluster, name) });
      void qc.invalidateQueries({ queryKey: keys.queues(cluster) });
    },
  });
}

/** Moves a dead-letter queue's messages back to the queues they came from (ADR 0064). */
export function useRequeue(cluster: string) {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: (dlq: string) =>
      unwrap(api.POST('/api/v1/clusters/{cluster}/queues/{name}/requeue', { params: { path: { cluster, name: dlq } } })),
    onSuccess: () => void qc.invalidateQueries({ queryKey: ['queue', cluster] }),
  });
}

/** Pins a partition's leader to a replica, or unpins it with `node: null` (ADR 0065). */
export function useMoveLeader(cluster: string) {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: (body: S['MoveLeader']) =>
      unwrap(api.POST('/api/v1/clusters/{cluster}/leaders', { params: { path: { cluster } }, body })),
    onSuccess: () => {
      void qc.invalidateQueries({ queryKey: ['stream', cluster] });
      void qc.invalidateQueries({ queryKey: ['queue', cluster] });
    },
  });
}

/** Sets a stream's or queue's replicas per partition; releases its placed partitions (ADR 0115). */
export function useSetReplication(cluster: string) {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: (body: S['SetReplication']) =>
      unwrap(api.POST('/api/v1/clusters/{cluster}/replication', { ...path(cluster), body })),
    onSuccess: () => {
      void qc.invalidateQueries({ queryKey: ['stream', cluster] });
      void qc.invalidateQueries({ queryKey: ['queue', cluster] });
    },
  });
}

/** Sets or removes a storage limit of a tenant or a name prefix in it (ADR 0147). */
export function useSetQuota(cluster: string) {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: (body: S['SetQuota']) => unwrap(api.POST('/api/v1/clusters/{cluster}/quotas', { ...path(cluster), body })),
    onSuccess: () => {
      void qc.invalidateQueries({ queryKey: keys.tenants(cluster) });
    },
  });
}

/** Sets or removes a byte rate of a tenant, or of a user or group in it, on each node (ADR 0148). */
export function useSetRate(cluster: string) {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: (body: S['SetRate']) => unwrap(api.POST('/api/v1/clusters/{cluster}/rates', { ...path(cluster), body })),
    onSuccess: () => {
      void qc.invalidateQueries({ queryKey: keys.tenants(cluster) });
    },
  });
}

/** Sets or removes how many connections a user, a group or every principal may hold open on one node (ADR 0148). */
export function useSetConnectionLimit(cluster: string) {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: (body: S['SetConnectionLimit']) =>
      unwrap(api.POST('/api/v1/clusters/{cluster}/connection-limits', { ...path(cluster), body })),
    onSuccess: () => {
      void qc.invalidateQueries({ queryKey: keys.sessions(cluster) });
    },
  });
}

/** Places a partition on named nodes, or releases it with none (ADR 0115). */
export function usePlacePartition(cluster: string) {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: (body: S['PlacePartition']) =>
      unwrap(api.POST('/api/v1/clusters/{cluster}/placements', { ...path(cluster), body })),
    onSuccess: () => {
      void qc.invalidateQueries({ queryKey: ['stream', cluster] });
      void qc.invalidateQueries({ queryKey: ['queue', cluster] });
    },
  });
}

/** Open client sessions on every node: all for a cluster admin or viewer, one's own otherwise (ADR 0121). */
export const useSessions = (cluster: string) =>
  useQuery({
    queryKey: keys.sessions(cluster),
    queryFn: () => unwrap(api.GET('/api/v1/clusters/{cluster}/sessions', path(cluster))),
    refetchInterval: 15_000,
  });

/** SCRAM users; only a cluster admin gets the list (403 for everyone else). */
export const useUsers = (cluster: string, enabled = true) =>
  useQuery({
    enabled,
    queryKey: keys.users(cluster),
    queryFn: () => unwrap(api.GET('/api/v1/clusters/{cluster}/users', path(cluster))),
  });

/** Role bindings: all for a cluster admin, one's own for everyone else. */
export const useBindings = (cluster: string) =>
  useQuery({
    queryKey: keys.bindings(cluster),
    queryFn: () => unwrap(api.GET('/api/v1/clusters/{cluster}/bindings', path(cluster))),
  });

/** Creates a user, or sets a new password. The credential is derived in the browser (ADR 0089). */
export function useSetCredential(cluster: string) {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: ({ name, credential, create }: { name: string; credential: S['Credential']; create: boolean }) =>
      create
        ? unwrap(api.POST('/api/v1/clusters/{cluster}/users', { ...path(cluster), body: { name, ...credential } }))
        : unwrap(
            api.PUT('/api/v1/clusters/{cluster}/users/{name}/credential', {
              params: { path: { cluster, name } },
              body: credential,
            }),
          ),
    onSuccess: () => void qc.invalidateQueries({ queryKey: keys.users(cluster) }),
  });
}

/** Deletes a user; `confirm` is the name typed again. */
export function useDeleteUser(cluster: string) {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: ({ name, confirm }: { name: string; confirm: string }) =>
      unwrap(api.DELETE('/api/v1/clusters/{cluster}/users/{name}', { params: { path: { cluster, name } }, body: { confirm } })),
    onSuccess: () => {
      void qc.invalidateQueries({ queryKey: keys.users(cluster) });
      void qc.invalidateQueries({ queryKey: keys.bindings(cluster) });
    },
  });
}

/** Adds or removes one role binding. */
export function useAlterBinding(cluster: string) {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: ({ binding, add }: { binding: S['BindingRow']; add: boolean }) =>
      add
        ? unwrap(api.POST('/api/v1/clusters/{cluster}/bindings', { ...path(cluster), body: binding }))
        : unwrap(api.DELETE('/api/v1/clusters/{cluster}/bindings', { ...path(cluster), body: binding })),
    onSuccess: () => {
      void qc.invalidateQueries({ queryKey: keys.bindings(cluster) });
      void qc.invalidateQueries({ queryKey: keys.users(cluster) });
      void qc.invalidateQueries({ queryKey: keys.tenants(cluster) });
    },
  });
}

/** A tenant's Kafka ACLs (ADR 0156); only an admin of the whole tenant or a cluster admin may list them. */
export const useAcls = (cluster: string, tenant: string) =>
  useQuery({
    queryKey: keys.acls(cluster, tenant),
    queryFn: () => unwrap(api.GET('/api/v1/clusters/{cluster}/acls', { params: { path: { cluster }, query: { tenant } } })),
  });

/** Adds one ACL entry, or deletes exactly the one the row shows. */
export function useAclChange(cluster: string) {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: ({ tenant, acl, add }: { tenant: string; acl: S['AclRow']; add: boolean }) =>
      add
        ? unwrap(api.POST('/api/v1/clusters/{cluster}/acls', { ...path(cluster), body: { tenant, acl } }))
        : unwrap(api.DELETE('/api/v1/clusters/{cluster}/acls', { ...path(cluster), body: { tenant, acl } })),
    onSettled: (_d, _e, v) => void qc.invalidateQueries({ queryKey: keys.acls(cluster, v.tenant) }),
  });
}

/** Client certificates the cluster has seen or had revoked, by expiry; cluster admins only (ADR 0091). */
export const useCertificates = (cluster: string) =>
  useQuery({
    queryKey: keys.certificates(cluster),
    queryFn: () => unwrap(api.GET('/api/v1/clusters/{cluster}/certificates', path(cluster))),
  });

/** Requests for client certificates, newest first, with the certificate of each signed one; cluster admins only (ADR 0092). */
export const useCertificateRequests = (cluster: string) =>
  useQuery({
    queryKey: keys.certificateRequests(cluster),
    queryFn: () => unwrap(api.GET('/api/v1/clusters/{cluster}/certificate-requests', path(cluster))),
    refetchInterval: 30_000,
  });

/** Asks for a client certificate with a signing request made in the browser (ADR 0092). */
export function useRequestCertificate(cluster: string) {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: (body: S['RequestCertificate']) =>
      unwrap(api.POST('/api/v1/clusters/{cluster}/certificate-requests', { ...path(cluster), body })),
    onSuccess: () => void qc.invalidateQueries({ queryKey: keys.certificateRequests(cluster) }),
  });
}

/** Revokes one client certificate by issuer and serial; `confirm` is the serial typed again (ADR 0090). */
export function useRevokeCertificate(cluster: string) {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: (body: S['RevokeCertificate']) =>
      unwrap(api.POST('/api/v1/clusters/{cluster}/certificates/revoke', { ...path(cluster), body })),
    onSuccess: () => void qc.invalidateQueries({ queryKey: keys.certificates(cluster) }),
  });
}

/** Revokes the sessions of a user or an IdP group; `confirm` is the name typed again (ADR 0070). */
export function useRevokeSessions(cluster: string) {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: (body: S['RevokeSessions']) =>
      unwrap(api.POST('/api/v1/clusters/{cluster}/sessions/revoke', { ...path(cluster), body })),
    onSuccess: () => void qc.invalidateQueries({ queryKey: keys.sessions(cluster) }),
  });
}

/** What the audit log is narrowed to; empty strings are no filter. */
export type AuditFilter = { tenant: string; principal: string; kind: string };

/** Events a page of the audit log asks for. */
export const AUDIT_PAGE = 100;

/**
 * The audit log as the signed-in user may see it (ADR 0149), page by page: each page reads on from the last one's
 * `next`. A node reads at most 1 MiB a time and leaves out what the user may not see, so a short page, even an empty
 * one, may have more behind it; the end is where `next` stops moving.
 */
export const useAudit = (cluster: string, f: AuditFilter) =>
  useInfiniteQuery({
    queryKey: keys.audit(cluster, f),
    initialPageParam: undefined as number | undefined,
    queryFn: ({ pageParam }) =>
      unwrap(
        api.GET('/api/v1/clusters/{cluster}/audit', {
          params: {
            path: { cluster },
            query: {
              limit: AUDIT_PAGE,
              ...(pageParam === undefined ? {} : { from: pageParam }),
              ...(f.tenant ? { tenant: f.tenant } : {}),
              ...(f.principal ? { principal: f.principal } : {}),
              ...(f.kind ? { kind: f.kind } : {}),
            },
          },
        }),
      ),
    getNextPageParam: (last: S['AuditView'], _pages: S['AuditView'][], from: number | undefined) =>
      last.next === (from ?? 0) ? undefined : last.next,
  });

/** The access tokens of the signed-in user, or of `owner` for a cluster admin or viewer (ADR 0133). Never the text. */
export const useTokens = (cluster: string, owner: string) =>
  useQuery({
    queryKey: keys.tokens(cluster, owner),
    queryFn: () =>
      unwrap(
        api.GET('/api/v1/clusters/{cluster}/tokens', {
          params: { path: { cluster }, query: owner ? { owner } : {} },
        }),
      ),
  });

/**
 * Makes an access token. The answer holds the only copy of its text, so the
 * result is not kept: the caller takes it from `mutateAsync` and nothing stays
 * in the mutation cache (`gcTime: 0`).
 */
export function useCreateToken(cluster: string) {
  const qc = useQueryClient();
  return useMutation({
    gcTime: 0,
    mutationFn: (body: S['CreateTokenBody']) =>
      unwrap(api.POST('/api/v1/clusters/{cluster}/tokens', { ...path(cluster), body })),
    onSuccess: () => void qc.invalidateQueries({ queryKey: ['tokens', cluster] }),
  });
}

/** Revokes one token by id: the connections signed in with it end at once (ADR 0133). */
export function useRevokeToken(cluster: string) {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: (id: number) =>
      unwrap(api.POST('/api/v1/clusters/{cluster}/tokens/{id}/revoke', { params: { path: { cluster, id } } })),
    onSuccess: () => void qc.invalidateQueries({ queryKey: ['tokens', cluster] }),
  });
}
