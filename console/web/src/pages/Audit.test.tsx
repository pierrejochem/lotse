// @vitest-environment jsdom
import { cleanup, render, screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { MemoryRouter } from 'react-router-dom';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

const { get } = vi.hoisted(() => ({ get: vi.fn() }));

vi.mock('../api/client', async (importActual) => {
  const actual = await importActual<typeof import('../api/client')>();
  return { ...actual, api: { GET: get, POST: vi.fn() } };
});

import { AuditLog } from './Audit';

const ok = (data: unknown) => Promise.resolve({ data, response: { ok: true, status: 200 } });
const fail = (status: number, message: string) =>
  Promise.resolve({ error: { code: 'X', message }, response: { ok: false, status } });

const event = (offset: number, over: Record<string, unknown> = {}) => ({
  offset,
  time_ms: Date.UTC(2026, 11, 1, 9, offset),
  node: 1,
  kind: 'change',
  principal: 'user:ana',
  mechanism: 'scram',
  group: null,
  tenant: 'shop',
  action: 'create_stream',
  resource: `orders-${offset}`,
  before: '',
  after: '{"partitions":6}',
  outcome: null,
  peer: '',
  count: 1,
  ...over,
});

type Query = { from?: number; limit?: number; tenant?: string; principal?: string; kind?: string };
let answer: (q: Query) => Promise<unknown>;
const queries: Query[] = [];
let client: QueryClient;

beforeEach(() => {
  get.mockReset();
  queries.length = 0;
  answer = () => ok({ events: [event(1), event(2, { kind: 'denied', action: 'DeleteResource', outcome: 'UNAUTHORIZED', after: '' })], next: 3 });
  get.mockImplementation((url: string, opts?: { params?: { query?: Query } }) => {
    if (url.endsWith('/audit')) {
      const q = opts?.params?.query ?? {};
      queries.push(q);
      return answer(q);
    }
    return fail(404, 'unknown');
  });
  client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
});
afterEach(cleanup);

const view = (tenant?: string) =>
  render(
    <QueryClientProvider client={client}>
      <MemoryRouter>
        <AuditLog cluster="c1" tenant={tenant} />
      </MemoryRouter>
    </QueryClientProvider>,
  );

describe('AuditLog', () => {
  it('lists time, kind, principal, action and resource of each event', async () => {
    view();
    const table = await screen.findByRole('table');
    const rows = within(table).getAllByRole('row').map((r) => r.textContent ?? '');
    expect(rows[0]).toMatch(/Time.*Kind.*Principal.*Action.*Resource/);
    expect(rows[1]).toContain('change');
    expect(rows[1]).toContain('user:ana');
    expect(rows[1]).toContain('create_stream');
    expect(rows[1]).toContain('orders-1');
    expect(rows[2]).toContain('denied');
    expect(rows[2]).toContain('UNAUTHORIZED');
  });

  it('sends the filters as its query', async () => {
    const user = userEvent.setup();
    view();
    await screen.findByRole('table');
    await user.type(screen.getByLabelText('Principal'), 'user:bob');
    await user.type(screen.getByLabelText('Tenant'), 'shop');
    await user.selectOptions(screen.getByLabelText('Kind'), 'sign_in_refused');
    await user.click(screen.getByRole('button', { name: 'Filter' }));
    await waitFor(() =>
      expect(queries.at(-1)).toMatchObject({ principal: 'user:bob', tenant: 'shop', kind: 'sign_in_refused' }),
    );
    expect(queries.at(-1)?.from).toBeUndefined();
  });

  it('shows an event before and after when it is opened', async () => {
    const user = userEvent.setup();
    answer = () =>
      ok({ events: [event(7, { action: 'alter_configs', before: '{"retention.ms":"1"}', after: '{"retention.ms":"2"}' })], next: 8 });
    view();
    await user.click(await screen.findByRole('button', { name: /details of alter_configs/i }));
    expect(screen.getByText('{"retention.ms":"1"}')).toBeTruthy();
    expect(screen.getByText('{"retention.ms":"2"}')).toBeTruthy();
  });

  it('reads on from next when asked for more, until next stops moving', async () => {
    const user = userEvent.setup();
    // With a filter a short page may have more behind it: the node reads at most 1 MiB a time.
    answer = (q) =>
      q.from === 3 ? ok({ events: [event(3)], next: 9 }) : q.from === 9 ? ok({ events: [], next: 9 }) : ok({ events: [event(1), event(2)], next: 3 });
    view();
    await screen.findByRole('table');
    await user.selectOptions(screen.getByLabelText('Kind'), 'change');
    await user.click(screen.getByRole('button', { name: 'Filter' }));
    await user.click(await screen.findByRole('button', { name: 'Show more' }));
    await screen.findByText('orders-3');
    await user.click(screen.getByRole('button', { name: 'Show more' }));
    await waitFor(() => expect(screen.queryByRole('button', { name: 'Show more' })).toBeNull());
    expect(queries.filter((q) => q.kind === 'change').map((q) => q.from)).toEqual([undefined, 3, 9]);
  });

  it('reads on after a short page without a filter too, until next stops moving', async () => {
    // A tenant admin's page is short whenever other tenants' events fill the node's read.
    const user = userEvent.setup();
    answer = (q) => (q.from === 3 ? ok({ events: [], next: 3 }) : ok({ events: [event(1), event(2)], next: 3 }));
    view();
    await user.click(await screen.findByRole('button', { name: 'Show more' }));
    await waitFor(() => expect(screen.queryByRole('button', { name: 'Show more' })).toBeNull());
    expect(queries.map((q) => q.from)).toEqual([undefined, 3]);
  });

  it('keeps a tenant fixed and offers no tenant field', async () => {
    view('shop');
    await screen.findByRole('table');
    expect(screen.queryByLabelText('Tenant')).toBeNull();
    expect(queries[0]).toMatchObject({ tenant: 'shop' });
  });

  it('says who may read it when the cluster refuses', async () => {
    answer = () => fail(403, 'ana may read no audit events');
    view();
    expect(await screen.findByText(/cluster-admin, cluster-auditor or the admin of a whole tenant/i)).toBeTruthy();
  });
});
