import { useSessions } from '../api/queries';
import { ConnectionLimitButton, subjectText } from '../components/Actions';
import { Failed, Loading } from '../components/ui';
import { counted } from '../format';

/**
 * How many connections a principal may hold open on one node (ADR 0148): the default for every principal and those
 * of named users and groups. A cluster admin or viewer sees every one; anyone else those that concern them.
 */
export function ConnectionLimits({ cluster }: { cluster: string }) {
  const q = useSessions(cluster);
  if (q.isPending) return <Loading />;
  if (q.isError) return <Failed error={q.error} retry={() => q.refetch()} />;
  const limits = q.data.connection_limits;
  const fallback = limits.find((l) => !l.subject);
  const named = limits.filter((l) => l.subject);
  return (
    <section className="stack" aria-labelledby="connection-limits" style={{ '--gap': '10px' } as React.CSSProperties}>
      <div className="between">
        <div>
          <h2 id="connection-limits" className="h3">Connection limits</h2>
          <p className="small muted" style={{ margin: '4px 0 0' }}>
            Open connections per principal on each node. A user's own limit wins over their groups'; of several groups, the most generous counts.
          </p>
        </div>
        <ConnectionLimitButton cluster={cluster} subject={null} max={fallback?.max ?? null} label={fallback ? 'Change default' : 'Set default'} />
      </div>
      <p className="small muted" style={{ margin: 0 }}>
        {fallback ? `Every principal without a limit of its own: ${counted(fallback.max, 'connection')} per node.` : 'No default limit.'}
      </p>
      {named.length > 0 && (
        <ul style={{ margin: 0, padding: 0, listStyle: 'none' }}>
          {named.map((l) => l.subject && (
            <li key={subjectText(l.subject)} className="between" style={{ padding: '10px 0', borderTop: '1px solid var(--line)', gap: 12 }}>
              <div style={{ minWidth: 0 }}>
                <span className="mono">{l.subject.name}</span> <span className="tag" style={{ padding: '0 6px', fontSize: 12 }}>{l.subject.auth}</span>
                <div className="small muted">{counted(l.max, 'connection')} per node</div>
              </div>
              <ConnectionLimitButton cluster={cluster} subject={l.subject} max={l.max} label="Change" />
            </li>
          ))}
        </ul>
      )}
      <div>
        <ConnectionLimitButton cluster={cluster} max={null} label="Add user or group limit" />
      </div>
    </section>
  );
}
