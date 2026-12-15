// @vitest-environment jsdom
import { cleanup, render, screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

const { get, post, del } = vi.hoisted(() => ({ get: vi.fn(), post: vi.fn(), del: vi.fn() }));

vi.mock('../api/client', async (importActual) => {
  const actual = await importActual<typeof import('../api/client')>();
  return { ...actual, api: { GET: get, POST: post, DELETE: del } };
});

import { Acls } from './Acls';
import { ToastProvider } from '../components/toast';

const ok = (data: unknown) => Promise.resolve({ data, response: { ok: true, status: 200 } });
const fail = (status: number, message: string) =>
  Promise.resolve({ error: { code: 'X', message }, response: { ok: false, status } });

const read = { resource_type: 'topic', resource_name: 'orders', pattern: 'literal', principal: 'User:alice', host: '*', operation: 'read', permission: 'allow' };
const deny = { resource_type: 'topic', resource_name: 'payments.', pattern: 'prefixed', principal: 'User:bob', host: '10.0.0.7', operation: 'write', permission: 'deny' };

let acls: unknown[];
let refuse: number | null;
let client: QueryClient;

function phone(matches: boolean) {
  vi.stubGlobal('matchMedia', () => ({ matches, addEventListener: () => undefined, removeEventListener: () => undefined }));
}

beforeEach(() => {
  acls = [read, deny];
  refuse = null;
  phone(false);
  get.mockReset();
  post.mockReset();
  del.mockReset();
  get.mockImplementation((url: string, opts?: { params?: { query?: { tenant?: string } } }) => {
    if (url.endsWith('/tenants')) return ok({ tenants: [{ name: 'shop' }, { name: 'lab' }], bindings: [] });
    if (url.endsWith('/acls')) {
      if (refuse) return fail(refuse, 'carl is no admin of tenant lab and may not manage its ACLs');
      return ok({ tenant: opts?.params?.query?.tenant, acls });
    }
    return fail(404, 'unknown');
  });
  client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
});
afterEach(() => {
  cleanup();
  vi.unstubAllGlobals();
});

const view = () =>
  render(
    <QueryClientProvider client={client}>
      <ToastProvider>
        <Acls cluster="c1" />
      </ToastProvider>
    </QueryClientProvider>,
  );

describe('Acls', () => {
  it('the_acls_tab_lists_a_table', async () => {
    view();
    const table = await screen.findByRole('table');
    const rows = within(table).getAllByRole('row').map((r) => r.textContent ?? '');
    expect(rows[0]).toMatch(/Principal.*Permission.*Operation.*Resource.*Name.*Host/);
    expect(rows[1]).toContain('User:alice');
    expect(rows[1]).toContain('Allow');
    expect(rows[1]).toContain('Read');
    expect(rows[1]).toContain('orders');
    expect(rows[1]).toContain('any');
    expect(rows[2]).toContain('Deny');
    expect(rows[2]).toContain('payments.');
    expect(rows[2]).toContain('(prefix)');
    expect(rows[2]).toContain('10.0.0.7');
    // The first tenant by name is the one listed.
    expect(get).toHaveBeenCalledWith('/api/v1/clusters/{cluster}/acls', { params: { path: { cluster: 'c1' }, query: { tenant: 'lab' } } });
    expect(screen.getByRole('region', { name: 'ACLs of lab' })).toBeTruthy();
  });

  it('says so when the tenant has none, and when the user may not see them', async () => {
    acls = [];
    view();
    expect(await screen.findByText('No ACLs in lab. Role bindings alone decide what each principal may do here.')).toBeTruthy();
    cleanup();
    refuse = 403;
    client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
    view();
    expect(await screen.findByText('You need the tenant-admin role for all of lab, or cluster-admin, to see its ACLs.')).toBeTruthy();
    expect(screen.queryByRole('table')).toBeNull();
    expect(screen.queryByRole('button', { name: /add acl/i })).toBeNull();
  });

  it('deleting_an_acl_asks_for_confirmation', async () => {
    del.mockImplementation(() => ok({ message: 'Deleted from lab: deny write on topic payments.* for User:bob from 10.0.0.7.', cli: 'lotse-cli acl delete' }));
    const user = userEvent.setup();
    view();
    await screen.findByRole('table');
    await user.click(screen.getByRole('button', { name: 'Delete Deny Write on topic payments.* for User:bob from 10.0.0.7' }));
    const dialog = await screen.findByRole('alertdialog');
    expect(within(dialog).getByText('Delete this ACL?')).toBeTruthy();
    expect(dialog.textContent).toContain('Deny Write on topic payments.* for User:bob from 10.0.0.7');
    expect(dialog.textContent).toContain('in lab');
    expect(del).not.toHaveBeenCalled();

    // Keeping it sends nothing.
    await user.click(within(dialog).getByRole('button', { name: 'Keep the ACL' }));
    await waitFor(() => expect(screen.queryByRole('alertdialog')).toBeNull());
    expect(del).not.toHaveBeenCalled();

    await user.click(screen.getByRole('button', { name: /Delete Deny Write/ }));
    await user.click(within(await screen.findByRole('alertdialog')).getByRole('button', { name: 'Delete ACL' }));
    // Exactly the row's entry, every field as listed.
    await waitFor(() =>
      expect(del).toHaveBeenCalledWith('/api/v1/clusters/{cluster}/acls', { params: { path: { cluster: 'c1' } }, body: { tenant: 'lab', acl: deny } }),
    );
    expect(del).toHaveBeenCalledTimes(1);
  });

  it('a_phone_shows_cards', async () => {
    phone(true);
    const { container } = view();
    await screen.findByRole('table');
    const table = container.querySelector('table')!;
    await waitFor(() => expect(table.classList.contains('cards')).toBe(true));
    const cells = Array.from(container.querySelectorAll('tbody tr:first-child > *:not(.morec)'));
    expect(cells.map((c) => c.getAttribute('data-label'))).toEqual(['Principal', 'Permission', 'Operation', 'Resource', 'Name', 'Host', 'Actions']);
    // The principal names the card, the Delete button stays on it.
    expect(cells[0]?.getAttribute('role')).toBe('rowheader');
    expect(cells[6]?.hasAttribute('data-extra')).toBe(false);
    expect(cells[4]?.hasAttribute('data-extra')).toBe(true);
  });

  it('checks a new entry as the cluster does before sending it', async () => {
    post.mockImplementation(() => ok({ message: 'Added to lab: allow read on topic orders for User:carol.', cli: 'lotse-cli acl create' }));
    const user = userEvent.setup();
    view();
    await user.click(await screen.findByRole('button', { name: /add acl/i }));
    const dialog = await screen.findByRole('dialog');
    const submit = within(dialog).getByRole('button', { name: 'Add ACL' });

    await user.type(within(dialog).getByLabelText('Principal'), 'carol');
    await user.type(within(dialog).getByLabelText('Resource name'), 'orders');
    await user.click(submit);
    expect((await within(dialog).findByRole('alert')).textContent).toContain('User:<name>');

    await user.clear(within(dialog).getByLabelText('Principal'));
    await user.type(within(dialog).getByLabelText('Principal'), 'Group:*');
    await user.click(submit);
    expect(within(dialog).getByRole('alert').textContent).toContain('Group:* matches no one');

    await user.clear(within(dialog).getByLabelText('Principal'));
    await user.type(within(dialog).getByLabelText('Principal'), 'User:carol');
    await user.clear(within(dialog).getByLabelText('Resource name'));
    await user.type(within(dialog).getByLabelText('Resource name'), 'ord*');
    await user.click(submit);
    expect(within(dialog).getByRole('alert').textContent).toContain('An exact name holds no *');
    expect(post).not.toHaveBeenCalled();

    await user.clear(within(dialog).getByLabelText('Resource name'));
    await user.type(within(dialog).getByLabelText('Resource name'), 'orders');
    await user.click(submit);
    await waitFor(() =>
      expect(post).toHaveBeenCalledWith('/api/v1/clusters/{cluster}/acls', {
        params: { path: { cluster: 'c1' } },
        body: { tenant: 'lab', acl: { ...read, principal: 'User:carol' } },
      }),
    );
  });

  it('shows the cluster refusal as it is', async () => {
    post.mockImplementation(() => fail(400, 'The cluster refused the ACL: a tenant holds at most 10,000 ACLs'));
    const user = userEvent.setup();
    view();
    await user.click(await screen.findByRole('button', { name: /add acl/i }));
    const dialog = await screen.findByRole('dialog');
    await user.type(within(dialog).getByLabelText('Principal'), 'User:carol');
    await user.type(within(dialog).getByLabelText('Resource name'), 'orders');
    await user.click(within(dialog).getByRole('button', { name: 'Add ACL' }));
    expect((await within(dialog).findByRole('alert')).textContent).toBe('The cluster refused the ACL: a tenant holds at most 10,000 ACLs');
  });
});
