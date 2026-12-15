import type { S } from './api/client';

/** One ACL entry, every field by the lower-case name the console API takes (ADR 0156). */
export type AclRow = S['AclRow'];

export const RESOURCE_TYPES = [
  { value: 'topic', label: 'Topic' },
  { value: 'group', label: 'Consumer group' },
  { value: 'cluster', label: 'Cluster' },
  { value: 'transactional_id', label: 'Transactional ID' },
  { value: 'delegation_token', label: 'Delegation token' },
] as const;

export const OPERATIONS = [
  { value: 'all', label: 'All' },
  { value: 'read', label: 'Read' },
  { value: 'write', label: 'Write' },
  { value: 'create', label: 'Create' },
  { value: 'delete', label: 'Delete' },
  { value: 'alter', label: 'Alter' },
  { value: 'describe', label: 'Describe' },
  { value: 'cluster_action', label: 'Cluster action' },
  { value: 'describe_configs', label: 'Describe configs' },
  { value: 'alter_configs', label: 'Alter configs' },
  { value: 'idempotent_write', label: 'Idempotent write' },
  { value: 'create_tokens', label: 'Create tokens' },
  { value: 'describe_tokens', label: 'Describe tokens' },
] as const;

export const PATTERNS = [
  { value: 'literal', label: 'Exact name' },
  { value: 'prefixed', label: 'Names starting with' },
] as const;

export const PERMISSIONS = [
  { value: 'allow', label: 'Allow' },
  { value: 'deny', label: 'Deny' },
] as const;

/** The only name of the cluster resource, as in Kafka. */
export const CLUSTER_NAME = 'kafka-cluster';

const MAX_BYTES = 4096;
const bytes = (s: string) => new TextEncoder().encode(s).length;
const label = (list: readonly { value: string; label: string }[], v: string) => list.find((x) => x.value === v)?.label ?? v;

/**
 * What the cluster would refuse in an entry, in words, or null: the checks
 * of the broker's `entry` and `Acl::is_valid`, so the dialog says it before
 * sending.
 */
export function aclError(a: AclRow): string | null {
  const principal = a.principal;
  const named = (p: string) => principal.startsWith(p) && principal.length > p.length;
  if (!named('User:') && !named('Group:')) return 'Enter the principal as User:<name>, User:* or Group:<name>.';
  if (principal === 'Group:*') return 'Group:* matches no one. Use User:* for everyone.';
  if (bytes(principal) > MAX_BYTES) return 'A principal has at most 4,096 bytes.';
  if (a.resource_name === '') return 'Enter the resource name.';
  if (bytes(a.resource_name) > MAX_BYTES) return 'A resource name has at most 4,096 bytes.';
  if (a.resource_type === 'cluster' && a.resource_name !== CLUSTER_NAME) return `The cluster resource is named ${CLUSTER_NAME}.`;
  if (a.pattern === 'literal' && a.resource_name !== '*' && a.resource_name.includes('*')) {
    return 'An exact name holds no *, except * alone for every name. For names that start with a prefix, choose Names starting with.';
  }
  if (a.host === '') return 'Enter the host, or * for any.';
  return null;
}

/** `Allow Read on topic orders* for User:alice`, as the dialogs name an entry. */
export function aclText(a: AclRow): string {
  const star = a.pattern === 'prefixed' ? '*' : '';
  const kind = label(RESOURCE_TYPES, a.resource_type).toLowerCase();
  const from = a.host === '*' ? '' : ` from ${a.host}`;
  return `${label(PERMISSIONS, a.permission)} ${label(OPERATIONS, a.operation)} on ${kind} ${a.resource_name}${star} for ${a.principal}${from}`;
}

export const operationLabel = (v: string) => label(OPERATIONS, v);
export const resourceLabel = (v: string) => label(RESOURCE_TYPES, v);
export const permissionLabel = (v: string) => label(PERMISSIONS, v);
