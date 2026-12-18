import { useState, type FormEvent } from 'react';
import * as AlertDialog from '@radix-ui/react-alert-dialog';
import * as Dialog from '@radix-ui/react-dialog';
import { ApiError } from '../api/client';
import { useAclChange, useAcls, useTenants } from '../api/queries';
import { aclError, aclText, operationLabel, OPERATIONS, PATTERNS, PERMISSIONS, permissionLabel, resourceLabel, RESOURCE_TYPES, CLUSTER_NAME, type AclRow } from '../acl';
import { ConfirmDialog } from '../components/ConfirmDialog';
import { useToast } from '../components/toast';
import { Chip, Failed, Icon, Loading, Select, TableWrap } from '../components/ui';

const narrow = { width: 'min(520px, calc(100vw - 32px))' };
const failure = (e: unknown, fallback: string) => (e instanceof ApiError ? e.message : fallback);
const key = (a: AclRow) => [a.permission, a.operation, a.resource_type, a.pattern, a.resource_name, a.principal, a.host].join('\u0000');

/** Adds one ACL entry to the tenant, checked here as the cluster checks it before it is sent. */
export function AclDialog({ cluster, tenant }: { cluster: string; tenant: string }) {
  const blank: AclRow = { principal: '', host: '*', permission: 'allow', operation: 'read', resource_type: 'topic', resource_name: '', pattern: 'literal' };
  const [open, setOpen] = useState(false);
  const [acl, setAcl] = useState<AclRow>(blank);
  const [error, setError] = useState<string | null>(null);
  const change = useAclChange(cluster);
  const toast = useToast();
  const set = (field: keyof AclRow) => (e: { target: { value: string } }) => {
    const value = e.target.value;
    setAcl((a) => ({ ...a, [field]: value, ...(field === 'resource_type' && value === 'cluster' ? { resource_name: CLUSTER_NAME, pattern: 'literal' } : {}) }));
  };

  const submit = (e: FormEvent) => {
    e.preventDefault();
    const row = { ...acl, principal: acl.principal.trim(), resource_name: acl.resource_name.trim(), host: acl.host.trim() };
    const wrong = aclError(row);
    if (wrong) return setError(wrong);
    setError(null);
    change.mutate(
      { tenant, acl: row, add: true },
      {
        onSuccess: (d) => {
          toast({ title: d.message, cli: d.cli });
          setOpen(false);
        },
        onError: (err) => setError(failure(err, 'The ACL could not be added.')),
      },
    );
  };

  return (
    <Dialog.Root
      open={open}
      onOpenChange={(o) => {
        setOpen(o);
        if (o) {
          setAcl(blank);
          setError(null);
        }
      }}
    >
      <Dialog.Trigger className="btn primary">
        <Icon name="plus" /> Add ACL
      </Dialog.Trigger>
      <Dialog.Portal>
        <Dialog.Overlay className="overlay" />
        <Dialog.Content className="dialog" style={narrow} aria-describedby="acl-desc">
          <form onSubmit={submit} style={{ display: 'contents' }} noValidate>
            <div className="dialog-head">
              <div>
                <Dialog.Title className="h2">Add ACL to {tenant}</Dialog.Title>
                <Dialog.Description id="acl-desc" className="sub" style={{ margin: '4px 0 0' }}>
                  An allow adds to what roles allow. A deny refuses, whatever a role or another ACL allows, cluster admins included.
                </Dialog.Description>
              </div>
              <Dialog.Close className="btn icon" aria-label="Close">
                <Icon name="close" size={14} />
              </Dialog.Close>
            </div>
            <div className="dialog-body">
              {error && (
                <p role="alert" className="error-text" style={{ margin: 0, padding: '10px 12px', borderRadius: 4, background: 'var(--crit-bg)' }}>
                  {error}
                </p>
              )}
              <div className="two">
                <div className="field">
                  <label htmlFor="acl-principal">Principal</label>
                  <input id="acl-principal" className="input" value={acl.principal} onChange={set('principal')} placeholder="User:alice" autoComplete="off" spellCheck={false} autoFocus />
                </div>
                <div className="field">
                  <label htmlFor="acl-host">Host</label>
                  <input id="acl-host" className="input" value={acl.host} onChange={set('host')} autoComplete="off" spellCheck={false} />
                </div>
              </div>
              <div className="two">
                <div className="field">
                  <label htmlFor="acl-permission">Permission</label>
                  <select id="acl-permission" className="input sans" value={acl.permission} onChange={set('permission')}>
                    {PERMISSIONS.map((p) => <option key={p.value} value={p.value}>{p.label}</option>)}
                  </select>
                </div>
                <div className="field">
                  <label htmlFor="acl-operation">Operation</label>
                  <select id="acl-operation" className="input sans" value={acl.operation} onChange={set('operation')}>
                    {OPERATIONS.map((o) => <option key={o.value} value={o.value}>{o.label}</option>)}
                  </select>
                </div>
              </div>
              <div className="two">
                <div className="field">
                  <label htmlFor="acl-type">Resource type</label>
                  <select id="acl-type" className="input sans" value={acl.resource_type} onChange={set('resource_type')}>
                    {RESOURCE_TYPES.map((t) => <option key={t.value} value={t.value}>{t.label}</option>)}
                  </select>
                </div>
                <div className="field">
                  <label htmlFor="acl-pattern">Matches</label>
                  <select id="acl-pattern" className="input sans" value={acl.pattern} onChange={set('pattern')} disabled={acl.resource_type === 'cluster'}>
                    {PATTERNS.map((p) => <option key={p.value} value={p.value}>{p.label}</option>)}
                  </select>
                </div>
              </div>
              <div className="field">
                <label htmlFor="acl-name">{acl.pattern === 'prefixed' ? 'Name prefix' : 'Resource name'}</label>
                <input id="acl-name" className="input" value={acl.resource_name} onChange={set('resource_name')} placeholder={acl.pattern === 'prefixed' ? 'payments.' : 'orders, or * for every name'} autoComplete="off" spellCheck={false} disabled={acl.resource_type === 'cluster'} />
              </div>
            </div>
            <div className="dialog-foot">
              <Dialog.Close className="btn">Cancel</Dialog.Close>
              <button type="submit" className="btn primary" disabled={change.isPending}>Add ACL</button>
            </div>
          </form>
        </Dialog.Content>
      </Dialog.Portal>
    </Dialog.Root>
  );
}

/** Deletes the one entry of its row, after asking. */
function DeleteAcl({ cluster, tenant, acl }: { cluster: string; tenant: string; acl: AclRow }) {
  const change = useAclChange(cluster);
  const toast = useToast();
  const what = aclText(acl);
  return (
    <ConfirmDialog
      trigger={
        <AlertDialog.Trigger className="btn small">
          Delete{' '}<span className="sr-only">{what}</span>
        </AlertDialog.Trigger>
      }
      title="Delete this ACL?"
      body={
        <>
          <span className="mono">{what}</span> in {tenant}. Only this entry goes.{' '}
          {acl.permission === 'deny' ? 'What it refused is decided by roles and other ACLs again.' : 'What it allowed is decided by roles and other ACLs again.'}
        </>
      }
      action="Delete ACL"
      keep="Keep the ACL"
      pending={change.isPending}
      onConfirm={() =>
        change.mutate(
          { tenant, acl, add: false },
          {
            onSuccess: (d) => toast({ title: d.message, cli: d.cli }),
            onError: (e) => toast({ title: failure(e, 'Could not delete the ACL.'), error: true }),
          },
        )
      }
    />
  );
}

/** A tenant's ACLs (ADR 0156), for an admin of the whole tenant or a cluster admin; the cluster decides. */
function AclTable({ cluster, tenant }: { cluster: string; tenant: string }) {
  const q = useAcls(cluster, tenant);
  if (q.isPending) return <Loading />;
  if (q.isError) {
    if (q.error instanceof ApiError && q.error.status === 403) {
      return <p className="muted">You need the tenant-admin role for all of {tenant}, or cluster-admin, to see its ACLs.</p>;
    }
    if (q.error instanceof ApiError && q.error.status === 409) {
      return <p className="muted">{q.error.message}</p>;
    }
    return <Failed error={q.error} retry={() => q.refetch()} />;
  }
  const { acls } = q.data;
  return (
    <div className="stack">
      <div className="row" style={{ justifyContent: 'flex-end' }}>
        <AclDialog cluster={cluster} tenant={tenant} />
      </div>
      {acls.length === 0 ? (
        <p className="empty">No ACLs in {tenant}. Role bindings alone decide what each principal may do here.</p>
      ) : (
        <TableWrap label={`ACLs of ${tenant}`}>
          <table>
            <thead>
              <tr>
                <th scope="col">Principal</th>
                <th scope="col">Permission</th>
                <th scope="col">Operation</th>
                <th scope="col">Resource</th>
                <th scope="col">Name</th>
                <th scope="col">Host</th>
                <th scope="col"><span className="sr-only">Actions</span></th>
              </tr>
            </thead>
            <tbody>
              {acls.map((a) => (
                <tr key={key(a)}>
                  <th scope="row" className="mono">{a.principal}</th>
                  <td><Chip tone={a.permission === 'deny' ? 'info' : 'plain'}>{permissionLabel(a.permission)}</Chip></td>
                  <td>{operationLabel(a.operation)}</td>
                  <td>{resourceLabel(a.resource_type)}</td>
                  <td className="mono">
                    {a.resource_name === '*' && a.pattern === 'literal' ? <span className="muted sans">every name</span> : a.resource_name}
                    {a.pattern === 'prefixed' && <span className="muted"> (prefix)</span>}
                  </td>
                  <td className="mono">{a.host === '*' ? <span className="muted sans">any</span> : a.host}</td>
                  <td style={{ textAlign: 'right' }}><DeleteAcl cluster={cluster} tenant={tenant} acl={a} /></td>
                </tr>
              ))}
            </tbody>
          </table>
        </TableWrap>
      )}
    </div>
  );
}

/** The ACLs tab: one tenant at a time, the first the user can see by default. */
export function Acls({ cluster }: { cluster: string }) {
  const tenants = useTenants(cluster);
  const [picked, setPicked] = useState('');
  if (tenants.isPending) return <Loading />;
  if (tenants.isError) return <Failed error={tenants.error} retry={() => tenants.refetch()} />;
  const names = tenants.data.tenants.map((t) => t.name).sort();
  const tenant = names.includes(picked) ? picked : (names[0] ?? '');
  return (
    <div className="stack">
      <div className="row" style={{ justifyContent: 'space-between' }}>
        <p className="sub" style={{ margin: 0 }}>
          Kafka ACLs, a second way to grant access beside role bindings. A role or an allow lets a request through; a deny refuses it. Only roles make someone an admin.
        </p>
        {names.length > 0 && <Select label="Tenant" sans value={tenant} onChange={setPicked} options={names.map((n) => ({ value: n }))} />}
      </div>
      {tenant ? <AclTable cluster={cluster} tenant={tenant} /> : <p className="empty">No tenants you can see. ACLs belong to a tenant.</p>}
    </div>
  );
}
