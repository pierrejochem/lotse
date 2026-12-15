import { describe, expect, it } from 'vitest';
import { aclError, aclText, type AclRow } from './acl';

const row: AclRow = { resource_type: 'topic', resource_name: 'orders', pattern: 'literal', principal: 'User:alice', host: '*', operation: 'read', permission: 'allow' };

describe('aclError', () => {
  it('takes what the cluster takes', () => {
    expect(aclError(row)).toBeNull();
    expect(aclError({ ...row, principal: 'User:*' })).toBeNull();
    expect(aclError({ ...row, principal: 'Group:ops' })).toBeNull();
    expect(aclError({ ...row, resource_name: '*' })).toBeNull();
    expect(aclError({ ...row, pattern: 'prefixed', resource_name: 'pay*' })).toBeNull();
    expect(aclError({ ...row, resource_type: 'cluster', resource_name: 'kafka-cluster' })).toBeNull();
  });

  it('refuses what the cluster refuses', () => {
    for (const principal of ['alice', 'User:', 'Group:', 'Group:*', 'user:alice']) {
      expect(aclError({ ...row, principal }), principal).not.toBeNull();
    }
    expect(aclError({ ...row, resource_name: '' })).not.toBeNull();
    // An exact name may hold *, as in Kafka: it is that name alone.
    expect(aclError({ ...row, resource_name: 'ord*' })).toBeNull();
    expect(aclError({ ...row, resource_name: 'x'.repeat(4097) })).not.toBeNull();
    expect(aclError({ ...row, resource_type: 'cluster', resource_name: 'shop' })).not.toBeNull();
    expect(aclError({ ...row, host: '' })).not.toBeNull();
  });
});

describe('aclText', () => {
  it('names a prefix and a host', () => {
    expect(aclText(row)).toBe('Allow Read on topic orders for User:alice');
    expect(aclText({ ...row, pattern: 'prefixed', host: '10.0.0.1', permission: 'deny', operation: 'idempotent_write' })).toBe(
      'Deny Idempotent write on topic orders* for User:alice from 10.0.0.1',
    );
  });
});
