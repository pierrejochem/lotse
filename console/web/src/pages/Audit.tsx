import { Fragment, useId, useState, type FormEvent } from 'react';
import { useParams } from 'react-router-dom';
import { ApiError, type S } from '../api/client';
import { useAudit, type AuditFilter } from '../api/queries';
import { Failed, Loading, TableWrap } from '../components/ui';

/** The kinds of audit events (ADR 0149), in the order a reader looks for them. */
const KINDS = [
  { value: '', label: 'Every kind' },
  { value: 'change', label: 'Changes' },
  { value: 'sign_in', label: 'Sign-ins' },
  { value: 'sign_in_refused', label: 'Refused sign-ins' },
  { value: 'denied', label: 'Refused requests' },
  { value: 'revoked', label: 'Revoked connections' },
  { value: 'dropped', label: 'Dropped events' },
] as const;

const time = (ms: number) =>
  new Date(ms).toLocaleString('en-GB', {
    year: 'numeric',
    month: 'short',
    day: 'numeric',
    hour: '2-digit',
    minute: '2-digit',
    second: '2-digit',
  });

/** What a refused read says, with who may read the log. */
function refusal(e: unknown) {
  if (e instanceof ApiError && e.status === 403) {
    return 'You may not read the audit log. It needs cluster-admin, cluster-auditor or the admin of a whole tenant.';
  }
  if (e instanceof ApiError && e.status === 409) return e.message;
  return null;
}

/** One event's details: who, from where, and for a change what it touched before and after. */
function Details({ e }: { e: S['AuditEventRow'] }) {
  const facts: [string, string][] = [];
  if (e.mechanism) facts.push(['Signed in with', e.mechanism]);
  if (e.group) facts.push(['Through the group', e.group]);
  if (e.peer) facts.push(['From', e.peer]);
  if (e.outcome) facts.push(['Refused with', e.outcome]);
  if (e.count > 1) facts.push(['Times in one round', String(e.count)]);
  facts.push(['Node', String(e.node)], ['Offset', String(e.offset)]);
  return (
    <div className="stack" style={{ '--gap': '8px' } as React.CSSProperties}>
      <dl className="small" style={{ margin: 0, display: 'grid', gridTemplateColumns: 'max-content 1fr', gap: '4px 12px' }}>
        {facts.map(([k, v]) => (
          <Fragment key={k}>
            <dt className="muted">{k}</dt>
            <dd className="mono" style={{ margin: 0, overflowWrap: 'anywhere' }}>{v}</dd>
          </Fragment>
        ))}
      </dl>
      {e.kind === 'change' && (
        <div className="row" style={{ alignItems: 'flex-start' }}>
          <div style={{ flex: '1 1 240px', minWidth: 0 }}>
            <span className="label">Before</span>
            <pre className="value" style={{ whiteSpace: 'pre-wrap', overflowWrap: 'anywhere' }}>{e.before || 'Nothing: it was created.'}</pre>
          </div>
          <div style={{ flex: '1 1 240px', minWidth: 0 }}>
            <span className="label">After</span>
            <pre className="value" style={{ whiteSpace: 'pre-wrap', overflowWrap: 'anywhere' }}>{e.after || 'Nothing: it was removed.'}</pre>
          </div>
        </div>
      )}
    </div>
  );
}

/**
 * The audit log as the signed-in user may see it (ADR 0149), oldest first, read page by page. With `tenant`, only that
 * tenant's events and no tenant field.
 */
export function AuditLog({ cluster, tenant }: { cluster: string; tenant?: string }) {
  const [typed, setTyped] = useState<AuditFilter>({ tenant: '', principal: '', kind: '' });
  const [filter, setFilter] = useState<AuditFilter>({ tenant: '', principal: '', kind: '' });
  const [open, setOpen] = useState<number | null>(null);
  const id = useId();
  const q = useAudit(cluster, tenant === undefined ? filter : { ...filter, tenant });

  const submit = (e: FormEvent) => {
    e.preventDefault();
    setOpen(null);
    setFilter({ tenant: typed.tenant.trim(), principal: typed.principal.trim(), kind: typed.kind });
  };

  const events = q.data?.pages.flatMap((p) => p.events) ?? [];
  return (
    <section className="stack" aria-label="Audit events">
      <form className="row" onSubmit={submit} style={{ alignItems: 'flex-end' }}>
        <div className="stack" style={{ '--gap': '4px' } as React.CSSProperties}>
          <label className="label" htmlFor={`${id}-principal`}>Principal</label>
          <input
            id={`${id}-principal`}
            className="input"
            placeholder="user:alice"
            value={typed.principal}
            onChange={(e) => setTyped({ ...typed, principal: e.target.value })}
            autoComplete="off"
            spellCheck={false}
          />
        </div>
        {tenant === undefined && (
          <div className="stack" style={{ '--gap': '4px' } as React.CSSProperties}>
            <label className="label" htmlFor={`${id}-tenant`}>Tenant</label>
            <input
              id={`${id}-tenant`}
              className="input"
              placeholder="Every tenant"
              value={typed.tenant}
              onChange={(e) => setTyped({ ...typed, tenant: e.target.value })}
              autoComplete="off"
              spellCheck={false}
            />
          </div>
        )}
        <div className="stack" style={{ '--gap': '4px' } as React.CSSProperties}>
          <label className="label" htmlFor={`${id}-kind`}>Kind</label>
          <select id={`${id}-kind`} className="input sans" value={typed.kind} onChange={(e) => setTyped({ ...typed, kind: e.target.value })}>
            {KINDS.map((k) => (
              <option key={k.value} value={k.value}>{k.label}</option>
            ))}
          </select>
        </div>
        <button type="submit" className="btn">Filter</button>
      </form>
      {q.isPending ? (
        <Loading />
      ) : q.isError ? (
        refusal(q.error) ? <p className="note">{refusal(q.error)}</p> : <Failed error={q.error} retry={() => q.refetch()} />
      ) : events.length === 0 ? (
        <p className="empty">No events match.</p>
      ) : (
        <>
          <TableWrap label="Audit events">
            <table>
              <thead>
                <tr>
                  <th scope="col">Time</th>
                  <th scope="col">Kind</th>
                  <th scope="col">Principal</th>
                  <th scope="col">Action</th>
                  <th scope="col">Resource</th>
                  {tenant === undefined && <th scope="col">Tenant</th>}
                  <th scope="col"><span className="sr-only">Details</span></th>
                </tr>
              </thead>
              <tbody>
                {events.map((e) => (
                  <Fragment key={e.offset}>
                    <tr>
                      <th scope="row">{time(e.time_ms)}</th>
                      <td>{e.kind}{e.count > 1 ? ` ×${e.count}` : ''}</td>
                      <td className="mono">{e.principal}</td>
                      <td className="mono">
                        {e.action}
                        {e.outcome && <span className="small muted"> · {e.outcome}</span>}
                      </td>
                      <td className="mono">{e.resource}</td>
                      {tenant === undefined && <td className="mono">{e.tenant}</td>}
                      <td>
                        <button
                          type="button"
                          className="btn small"
                          aria-expanded={open === e.offset}
                          aria-label={`Details of ${e.action || e.kind} at ${time(e.time_ms)}`}
                          onClick={() => setOpen(open === e.offset ? null : e.offset)}
                        >
                          {open === e.offset ? 'Hide' : 'Details'}
                        </button>
                      </td>
                    </tr>
                    {open === e.offset && (
                      <tr>
                        <td colSpan={tenant === undefined ? 7 : 6}>
                          <Details e={e} />
                        </td>
                      </tr>
                    )}
                  </Fragment>
                ))}
              </tbody>
            </table>
          </TableWrap>
          {q.hasNextPage && (
            <button type="button" className="btn" disabled={q.isFetchingNextPage} onClick={() => void q.fetchNextPage()}>
              {q.isFetchingNextPage ? 'Loading' : 'Show more'}
            </button>
          )}
        </>
      )}
    </section>
  );
}

/** The audit log page: who changed what, who signed in and who was refused (ADR 0149). */
export function Audit() {
  const { cluster = '' } = useParams();
  return (
    <main className="page">
      <div>
        <h1 className="h1">Audit log</h1>
        <p className="sub">
          Every change to the cluster's metadata with who made it, sign-ins, refused sign-ins and refused requests, oldest first. Nobody can change
          or shorten it from here; its retention is set in the cluster file.
        </p>
      </div>
      <AuditLog cluster={cluster} />
    </main>
  );
}
