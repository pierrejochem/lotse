import { useState, type ReactNode, type RefObject } from 'react';
import * as AlertDialog from '@radix-ui/react-alert-dialog';
import { ApiError } from '../api/client';
import {
  useMoveLeader,
  useNodes,
  usePlacePartition,
  usePurgeQueue,
  useRequeue,
  useSetConnectionLimit,
  useSetQuota,
  useSetRate,
  useSetReplication,
} from '../api/queries';
import { Select } from './ui';
import { ConfirmDialog } from './ConfirmDialog';
import { useToast } from './toast';

const narrow = { width: 'min(480px, calc(100vw - 32px))' };

/** The purge confirmation, opened by its caller (a row menu) or by PurgeButton: the queue's name is typed again (ADR 0064). */
export function PurgeDialog({
  cluster,
  queue,
  ready,
  open,
  onOpenChange,
  trigger,
  returnFocus,
}: {
  cluster: string;
  queue: string;
  ready: number;
  open?: boolean;
  onOpenChange?: (open: boolean) => void;
  trigger?: ReactNode;
  returnFocus?: RefObject<HTMLElement | null>;
}) {
  const purge = usePurgeQueue(cluster, queue);
  const toast = useToast();
  return (
    <ConfirmDialog
      open={open}
      onOpenChange={onOpenChange}
      trigger={trigger}
      returnFocus={returnFocus}
      title={`Purge ${queue}?`}
      body={`Deletes the ${ready.toLocaleString('en-US')} messages that are ready now. Messages that consumers hold are not deleted, and messages published meanwhile stay. This cannot be undone.`}
      name={queue}
      prompt={`Type ${queue} to confirm`}
      action={`Purge ${queue}`}
      keep="Keep the messages"
      pending={purge.isPending}
      onConfirm={(typed) =>
        purge.mutate(typed, {
          onSuccess: (d) => toast({ title: d.message, cli: d.cli }),
          onError: (e) => toast({ title: e instanceof ApiError ? e.message : `Could not purge ${queue}.`, error: true }),
        })
      }
    />
  );
}

/** Purge, with its own button (on the queue's page). */
export function PurgeButton({ cluster, queue, ready }: { cluster: string; queue: string; ready: number }) {
  return <PurgeDialog cluster={cluster} queue={queue} ready={ready} trigger={<AlertDialog.Trigger className="btn">Purge</AlertDialog.Trigger>} />;
}

/** Requeue: moves a dead-letter queue's messages back to the queues they came from, once each. */
export function RequeueButton({ cluster, dlq }: { cluster: string; dlq: string }) {
  const requeue = useRequeue(cluster);
  const toast = useToast();
  return (
    <AlertDialog.Root>
      <AlertDialog.Trigger className="btn">Requeue all</AlertDialog.Trigger>
      <AlertDialog.Portal>
        <AlertDialog.Overlay className="overlay" />
        <AlertDialog.Content className="dialog" style={narrow}>
          <div className="dialog-head">
            <div>
              <AlertDialog.Title className="h2">Requeue the dead letters in {dlq}?</AlertDialog.Title>
              <AlertDialog.Description className="sub" style={{ margin: '4px 0 0' }}>
                Each ready message goes back to the queue its headers name, once, and is delivered again from there. Messages
                without an origin, or whose queue was deleted, stay.
              </AlertDialog.Description>
            </div>
          </div>
          <div className="dialog-foot">
            <AlertDialog.Cancel className="btn">Cancel</AlertDialog.Cancel>
            <AlertDialog.Action
              className="btn primary"
              onClick={() =>
                requeue.mutate(dlq, {
                  onSuccess: (d) => toast({ title: d.message, cli: d.cli }),
                  onError: (e) => toast({ title: e instanceof ApiError ? e.message : `Could not requeue from ${dlq}.`, error: true }),
                })
              }
            >
              Requeue
            </AlertDialog.Action>
          </div>
        </AlertDialog.Content>
      </AlertDialog.Portal>
    </AlertDialog.Root>
  );
}

/** Moves a partition's leader to one of its replicas, pinned there, or unpins it (ADR 0065). */
export function MoveLeaderButton({
  cluster,
  resource,
  partition,
  leader,
  replicas,
}: {
  cluster: string;
  resource: string;
  partition: number;
  leader: string;
  replicas: string[];
}) {
  const move = useMoveLeader(cluster);
  const toast = useToast();
  const others = replicas.filter((r) => r !== leader);
  const [to, setTo] = useState(others[0] ?? '');
  const run = (node: string | null) =>
    move.mutate(
      { resource, partition, node },
      {
        onSuccess: (d) => toast({ title: d.message, cli: d.cli }),
        onError: (e) => toast({ title: e instanceof ApiError ? e.message : 'Could not pin the leader. The cluster did not accept the change; try again.', error: true }),
      },
    );
  return (
    <AlertDialog.Root onOpenChange={(open) => open && setTo(others[0] ?? '')}>
      <AlertDialog.Trigger className="btn small" aria-label={`Move the leader of partition ${partition}`}>
        Move
      </AlertDialog.Trigger>
      <AlertDialog.Portal>
        <AlertDialog.Overlay className="overlay" />
        <AlertDialog.Content className="dialog" style={narrow}>
          <div className="dialog-head">
            <div>
              <AlertDialog.Title className="h2">Move the leader of partition {partition}</AlertDialog.Title>
              <AlertDialog.Description className="sub" style={{ margin: '4px 0 0' }}>
                The leader moves to the replica you choose once it has every entry, and stays there until you unpin it or the node
                leaves. Now on <span className="mono">{leader}</span>.
              </AlertDialog.Description>
            </div>
          </div>
          <div className="field" style={{ padding: '4px 24px 8px' }}>
            <label htmlFor="move-to">Pin to</label>
            <select id="move-to" className="input mono" value={to} onChange={(e) => setTo(e.target.value)}>
              {others.map((r) => (
                <option key={r} value={r}>
                  {r}
                </option>
              ))}
            </select>
          </div>
          <div className="dialog-foot">
            <AlertDialog.Action className="btn" onClick={() => run(null)}>
              Unpin
            </AlertDialog.Action>
            <AlertDialog.Cancel className="btn">Cancel</AlertDialog.Cancel>
            <AlertDialog.Action className="btn primary" disabled={!to} onClick={() => run(to)}>
              Pin to {to || '…'}
            </AlertDialog.Action>
          </div>
        </AlertDialog.Content>
      </AlertDialog.Portal>
    </AlertDialog.Root>
  );
}

/** Sets how many replicas every partition of a stream or queue has (`replication.factor`, ADR 0115). */
export function ReplicationButton({ cluster, resource, current }: { cluster: string; resource: string; current: number }) {
  const set = useSetReplication(cluster);
  const nodes = useNodes(cluster);
  const toast = useToast();
  const [factor, setFactor] = useState(current);
  const active = nodes.data?.nodes.length ?? 0;
  const valid = Number.isInteger(factor) && factor >= 1 && (active === 0 || factor <= active);
  return (
    <AlertDialog.Root onOpenChange={(open) => open && setFactor(current)}>
      <AlertDialog.Trigger className="btn">Change replication</AlertDialog.Trigger>
      <AlertDialog.Portal>
        <AlertDialog.Overlay className="overlay" />
        <AlertDialog.Content className="dialog" style={narrow}>
          <div className="dialog-head">
            <div>
              <AlertDialog.Title className="h2">Replication of {resource}</AlertDialog.Title>
              <AlertDialog.Description className="sub" style={{ margin: '4px 0 0' }}>
                Every partition gets this many replicas. Partitions move four at a time, each as a full copy, and partitions placed on
                named nodes are released. Now {current} replica{current === 1 ? '' : 's'}.
              </AlertDialog.Description>
            </div>
          </div>
          <div className="field" style={{ padding: '4px 24px 8px' }}>
            <label htmlFor="replication-factor">Replicas per partition{active > 0 ? `, 1 to ${active}` : ''}</label>
            <input
              id="replication-factor"
              className="input mono"
              type="number"
              min={1}
              max={active > 0 ? active : undefined}
              value={Number.isNaN(factor) ? '' : factor}
              onChange={(e) => setFactor(e.target.valueAsNumber)}
            />
          </div>
          <div className="dialog-foot">
            <AlertDialog.Cancel className="btn">Cancel</AlertDialog.Cancel>
            <AlertDialog.Action
              className="btn primary"
              disabled={!valid || factor === current || set.isPending}
              onClick={() =>
                set.mutate(
                  { resource, factor },
                  {
                    onSuccess: (d) => toast({ title: d.message, cli: d.cli }),
                    onError: (e) => toast({ title: e instanceof ApiError ? e.message : 'Could not change the replication factor.', error: true }),
                  },
                )
              }
            >
              {valid ? `Set ${factor} ${factor === 1 ? 'replica' : 'replicas'}` : 'Set replicas'}
            </AlertDialog.Action>
          </div>
        </AlertDialog.Content>
      </AlertDialog.Portal>
    </AlertDialog.Root>
  );
}

const GIB = 1024 ** 3;

/**
 * Sets or removes a storage limit (ADR 0147): a tenant's own without `prefix`, or one on a name prefix. The cluster
 * decides who may: a tenant's own limit needs a cluster admin, a prefix limit also a tenant admin under their binding.
 */
export function QuotaButton({
  cluster,
  tenant,
  prefix,
  bytes: current,
  label,
}: {
  cluster: string;
  tenant: string;
  /** Fixed when editing a prefix limit; `undefined` asks for one, `''` is the tenant's own limit. */
  prefix?: string;
  bytes: number | null;
  label: string;
}) {
  const set = useSetQuota(cluster);
  const toast = useToast();
  const asks = prefix === undefined;
  const [name, setName] = useState(prefix ?? '');
  const [gib, setGib] = useState(current != null ? current / GIB : NaN);
  const valid = Number.isFinite(gib) && gib > 0 && (!asks || name.length > 0);
  const send = (bytes: number | null) =>
    set.mutate(
      { tenant, prefix: name, bytes },
      {
        onSuccess: (d) => toast({ title: d.message, cli: d.cli }),
        onError: (e) => toast({ title: e instanceof ApiError ? e.message : 'Could not change the storage limit.', error: true }),
      },
    );
  const what = name ? <>names starting with <span className="mono">{name}</span> in {tenant}</> : <>tenant {tenant}</>;
  return (
    <AlertDialog.Root
      onOpenChange={(open) => {
        if (open) {
          setName(prefix ?? '');
          setGib(current != null ? current / GIB : NaN);
        }
      }}
    >
      <AlertDialog.Trigger className="btn">{label}</AlertDialog.Trigger>
      <AlertDialog.Portal>
        <AlertDialog.Overlay className="overlay" />
        <AlertDialog.Content className="dialog" style={narrow}>
          <div className="dialog-head">
            <div>
              <AlertDialog.Title className="h2">Storage limit</AlertDialog.Title>
              <AlertDialog.Description className="sub" style={{ margin: '4px 0 0' }}>
                Every replica counts. Once {what} use{name ? '' : 's'} the limit, new data is refused with QUOTA_EXCEEDED; nothing is
                deleted, and reads and acknowledgements go on.
              </AlertDialog.Description>
            </div>
          </div>
          {asks && (
            <div className="field" style={{ padding: '4px 24px 0' }}>
              <label htmlFor="quota-prefix">Name prefix</label>
              <input id="quota-prefix" className="input mono" value={name} onChange={(e) => setName(e.target.value)} placeholder="orders." />
            </div>
          )}
          <div className="field" style={{ padding: '4px 24px 8px' }}>
            <label htmlFor="quota-gib">Limit, GiB</label>
            <input
              id="quota-gib"
              className="input mono"
              type="number"
              min={0}
              step="any"
              value={Number.isNaN(gib) ? '' : gib}
              onChange={(e) => setGib(e.target.valueAsNumber)}
            />
          </div>
          <div className="dialog-foot">
            <AlertDialog.Cancel className="btn">Cancel</AlertDialog.Cancel>
            {current != null && (
              <AlertDialog.Action className="btn" disabled={set.isPending} onClick={() => send(null)}>
                Remove limit
              </AlertDialog.Action>
            )}
            <AlertDialog.Action className="btn primary" disabled={!valid || set.isPending} onClick={() => send(Math.round(gib * GIB))}>
              Set limit
            </AlertDialog.Action>
          </div>
        </AlertDialog.Content>
      </AlertDialog.Portal>
    </AlertDialog.Root>
  );
}

/** A user or an identity provider group a rate or connection limit names (ADR 0148). */
export type LimitSubject = { auth: string; name: string };

const MB = 1_000_000;

/** Bytes per second as MB/s, or "no limit". */
export const mbps = (v: number | null | undefined) => (v == null ? 'no limit' : `${+(v / MB).toFixed(2)} MB/s`);

/** "user alice" or "group ops". */
export const subjectText = (s: LimitSubject) => `${s.auth} ${s.name}`;

/** Asks for a user or group when none is fixed. */
function SubjectFields({ kind, setKind, name, setName, id }: { kind: string; setKind: (v: string) => void; name: string; setName: (v: string) => void; id: string }) {
  return (
    <div className="two" style={{ padding: '4px 24px 0' }}>
      <div className="field">
        <span className="field-label">Applies to</span>
        <Select label="Applies to" sans value={kind} onChange={setKind} options={[{ value: 'user' }, { value: 'group', label: 'Group from your identity provider' }]} />
      </div>
      <div className="field">
        <label htmlFor={id}>{kind === 'group' ? 'Group name' : 'User name'}</label>
        <input id={id} className="input mono" value={name} onChange={(e) => setName(e.target.value)} autoComplete="off" spellCheck={false} />
      </div>
    </div>
  );
}

/**
 * Sets or removes a byte rate in MB/s (ADR 0148): a tenant's own with `subject` null, a user's or group's in it, or,
 * with `subject` undefined, asks whose. An empty direction has no limit.
 */
export function RateButton({
  cluster,
  tenant,
  subject,
  inBps,
  outBps,
  label,
}: {
  cluster: string;
  tenant: string;
  subject?: LimitSubject | null;
  inBps: number | null;
  outBps: number | null;
  label: string;
}) {
  const set = useSetRate(cluster);
  const toast = useToast();
  const asks = subject === undefined;
  const exists = inBps != null || outBps != null;
  const [kind, setKind] = useState('user');
  const [name, setName] = useState('');
  const [inMb, setIn] = useState(inBps != null ? inBps / MB : NaN);
  const [outMb, setOut] = useState(outBps != null ? outBps / MB : NaN);
  const ok = (v: number) => Number.isNaN(v) || (Number.isFinite(v) && v > 0);
  const some = !Number.isNaN(inMb) || !Number.isNaN(outMb);
  const valid = some && ok(inMb) && ok(outMb) && (!asks || name.trim().length > 0);
  const who: LimitSubject | null = asks ? { auth: kind, name: name.trim() } : subject;
  const bps = (v: number) => (Number.isNaN(v) ? null : Math.round(v * MB));
  const send = (in_bps: number | null, out_bps: number | null) =>
    set.mutate(
      { tenant, subject: who, in_bps, out_bps },
      {
        onSuccess: (d) => toast({ title: d.message, cli: d.cli }),
        onError: (e) => toast({ title: e instanceof ApiError ? e.message : 'Could not change the rate.', error: true }),
      },
    );
  const field = (id: string, text: string, v: number, change: (v: number) => void) => (
    <div className="field">
      <label htmlFor={id}>{text}</label>
      <input id={id} className="input mono" type="number" min={0} step="any" placeholder="No limit" value={Number.isNaN(v) ? '' : v} onChange={(e) => change(e.target.valueAsNumber)} />
    </div>
  );
  return (
    <AlertDialog.Root
      onOpenChange={(open) => {
        if (open) {
          setKind('user');
          setName('');
          setIn(inBps != null ? inBps / MB : NaN);
          setOut(outBps != null ? outBps / MB : NaN);
        }
      }}
    >
      <AlertDialog.Trigger className="btn">{label}</AlertDialog.Trigger>
      <AlertDialog.Portal>
        <AlertDialog.Overlay className="overlay" />
        <AlertDialog.Content className="dialog" style={narrow}>
          <div className="dialog-head">
            <div>
              <AlertDialog.Title className="h2">Byte rate</AlertDialog.Title>
              <AlertDialog.Description className="sub" style={{ margin: '4px 0 0' }}>
                Each node counts on its own. Traffic over the rate is slowed, never refused: the node asks the client to wait
                and holds its next requests that way. {subject ? <>Each member of a group is counted on their own.</> : <>For tenant <span className="mono">{tenant}</span>.</>}
              </AlertDialog.Description>
            </div>
          </div>
          {asks && <SubjectFields id="rate-name" kind={kind} setKind={setKind} name={name} setName={setName} />}
          <div className="two" style={{ padding: '4px 24px 8px' }}>
            {field('rate-in', 'In, MB/s', inMb, setIn)}
            {field('rate-out', 'Out, MB/s', outMb, setOut)}
          </div>
          <div className="dialog-foot">
            <AlertDialog.Cancel className="btn">Cancel</AlertDialog.Cancel>
            {exists && (
              <AlertDialog.Action className="btn" disabled={set.isPending} onClick={() => send(null, null)}>
                Remove rate
              </AlertDialog.Action>
            )}
            <AlertDialog.Action className="btn primary" disabled={!valid || set.isPending} onClick={() => send(bps(inMb), bps(outMb))}>
              Set rate
            </AlertDialog.Action>
          </div>
        </AlertDialog.Content>
      </AlertDialog.Portal>
    </AlertDialog.Root>
  );
}

/**
 * Sets or removes how many connections a principal may hold open on one node (ADR 0148): the default with `subject`
 * null, a user's or group's, or, with `subject` undefined, asks whose.
 */
export function ConnectionLimitButton({ cluster, subject, max, label }: { cluster: string; subject?: LimitSubject | null; max: number | null; label: string }) {
  const set = useSetConnectionLimit(cluster);
  const toast = useToast();
  const asks = subject === undefined;
  const [kind, setKind] = useState('user');
  const [name, setName] = useState('');
  const [n, setN] = useState(max ?? NaN);
  const valid = Number.isInteger(n) && n > 0 && (!asks || name.trim().length > 0);
  const who: LimitSubject | null = asks ? { auth: kind, name: name.trim() } : subject;
  const send = (m: number | null) =>
    set.mutate(
      { subject: who, max: m },
      {
        onSuccess: (d) => toast({ title: d.message, cli: d.cli }),
        onError: (e) => toast({ title: e instanceof ApiError ? e.message : 'Could not change the connection limit.', error: true }),
      },
    );
  return (
    <AlertDialog.Root
      onOpenChange={(open) => {
        if (open) {
          setKind('user');
          setName('');
          setN(max ?? NaN);
        }
      }}
    >
      <AlertDialog.Trigger className="btn">{label}</AlertDialog.Trigger>
      <AlertDialog.Portal>
        <AlertDialog.Overlay className="overlay" />
        <AlertDialog.Content className="dialog" style={narrow}>
          <div className="dialog-head">
            <div>
              <AlertDialog.Title className="h2">Connection limit</AlertDialog.Title>
              <AlertDialog.Description className="sub" style={{ margin: '4px 0 0' }}>
                {subject ? <>For {subjectText(subject)}. </> : subject === null ? <>For every principal without a limit of its own. </> : null}
                Each node counts on its own. Open connections stay; a new one over the limit is refused with CONNECTION_LIMIT, and
                clients try again.
              </AlertDialog.Description>
            </div>
          </div>
          {asks && <SubjectFields id="limit-name" kind={kind} setKind={setKind} name={name} setName={setName} />}
          <div className="field" style={{ padding: '4px 24px 8px' }}>
            <label htmlFor="limit-max">Connections per node</label>
            <input id="limit-max" className="input mono" type="number" min={1} step={1} value={Number.isNaN(n) ? '' : n} onChange={(e) => setN(e.target.valueAsNumber)} />
          </div>
          <div className="dialog-foot">
            <AlertDialog.Cancel className="btn">Cancel</AlertDialog.Cancel>
            {max != null && (
              <AlertDialog.Action className="btn" disabled={set.isPending} onClick={() => send(null)}>
                Remove limit
              </AlertDialog.Action>
            )}
            <AlertDialog.Action className="btn primary" disabled={!valid || set.isPending} onClick={() => send(n)}>
              Set limit
            </AlertDialog.Action>
          </div>
        </AlertDialog.Content>
      </AlertDialog.Portal>
    </AlertDialog.Root>
  );
}

/** Places a partition on nodes the user names, or releases it to the planner (ADR 0115). */
export function PlaceButton({
  cluster,
  resource,
  partition,
  replicas,
  placed,
}: {
  cluster: string;
  resource: string;
  partition: number;
  replicas: string[];
  placed: boolean;
}) {
  const place = usePlacePartition(cluster);
  const nodes = useNodes(cluster);
  const toast = useToast();
  const [chosen, setChosen] = useState<string[]>(replicas);
  const all = nodes.data?.nodes.map((n) => n.id) ?? replicas;
  const toggle = (n: string) => setChosen((c) => (c.includes(n) ? c.filter((x) => x !== n) : [...c, n]));
  const run = (to: string[]) =>
    place.mutate(
      { resource, partition, nodes: to },
      {
        onSuccess: (d) => toast({ title: d.message, cli: d.cli }),
        onError: (e) => toast({ title: e instanceof ApiError ? e.message : 'Could not place the partition on those nodes.', error: true }),
      },
    );
  const same = chosen.length === replicas.length && chosen.every((n) => replicas.includes(n));
  return (
    <AlertDialog.Root onOpenChange={(open) => open && setChosen(replicas)}>
      <AlertDialog.Trigger className="btn small" aria-label={`Place partition ${partition} on nodes`}>
        Place
      </AlertDialog.Trigger>
      <AlertDialog.Portal>
        <AlertDialog.Overlay className="overlay" />
        <AlertDialog.Content className="dialog" style={narrow}>
          <div className="dialog-head">
            <div>
              <AlertDialog.Title className="h2">Place partition {partition} of {resource}</AlertDialog.Title>
              <AlertDialog.Description className="sub" style={{ margin: '4px 0 0' }}>
                Its replicas move to the nodes you choose, as a full copy, and stay there: rebalancing and the replication factor leave a
                placed partition alone, and only draining a node moves it. A pinned leader on a node it leaves is unpinned.
              </AlertDialog.Description>
            </div>
          </div>
          <fieldset className="field" style={{ padding: '4px 24px 8px', border: 0, margin: 0 }}>
            <legend className="small muted" style={{ padding: 0, margin: '8px 0 6px' }}>Nodes</legend>
            {all.map((n) => (
              <label key={n} style={{ display: 'flex', alignItems: 'center', gap: 8, minHeight: 28 }}>
                <input type="checkbox" checked={chosen.includes(n)} onChange={() => toggle(n)} />
                <span className="mono">{n}</span>
              </label>
            ))}
          </fieldset>
          <div className="dialog-foot">
            {placed && (
              <AlertDialog.Action className="btn" onClick={() => run([])}>
                Release
              </AlertDialog.Action>
            )}
            <AlertDialog.Cancel className="btn">Cancel</AlertDialog.Cancel>
            <AlertDialog.Action className="btn primary" disabled={chosen.length === 0 || (placed && same) || place.isPending} onClick={() => run(chosen)}>
              Place on {chosen.length} node{chosen.length === 1 ? '' : 's'}
            </AlertDialog.Action>
          </div>
        </AlertDialog.Content>
      </AlertDialog.Portal>
    </AlertDialog.Root>
  );
}
