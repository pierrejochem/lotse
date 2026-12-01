// @vitest-environment jsdom
import { cleanup, render, screen, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

const { get, post } = vi.hoisted(() => ({ get: vi.fn(), post: vi.fn() }));

vi.mock('../api/client', async (importActual) => {
  const actual = await importActual<typeof import('../api/client')>();
  return { ...actual, api: { GET: get, POST: post } };
});

import { ConnectionLimits } from './ConnectionLimits';

const ok = (data: unknown) => Promise.resolve({ data, response: { ok: true, status: 200 } });

let client: QueryClient;
beforeEach(() => {
  get.mockReset();
  post.mockReset();
  get.mockImplementation(() =>
    ok({
      sessions: [],
      unreachable: [],
      everyone: true,
      connection_limits: [
        { subject: null, max: 500 },
        { subject: { auth: 'user', name: 'etl' }, max: 20 },
      ],
    }),
  );
  post.mockImplementation(() => ok({ message: 'Connection limit set.', cli: 'lotse-cli connection-limit set --max 50' }));
  client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
});
afterEach(cleanup);

const view = () =>
  render(
    <QueryClientProvider client={client}>
      <ConnectionLimits cluster="c1" />
    </QueryClientProvider>,
  );

describe('Connection limits', () => {
  it('shows the default and the limits of users and groups', async () => {
    view();
    const section = within(await screen.findByRole('region', { name: 'Connection limits' }));
    expect(section.getByText('Every principal without a limit of its own: 500 connections per node.')).toBeTruthy();
    const [etl] = section.getAllByRole('listitem').map((li) => li.textContent ?? '');
    expect(etl).toContain('etl');
    expect(etl).toContain('20 connections per node');
  });

  it('changes the default and removes a user limit', async () => {
    const user = userEvent.setup();
    view();
    const section = within(await screen.findByRole('region', { name: 'Connection limits' }));
    await user.click(section.getByRole('button', { name: 'Change default' }));
    const max = await screen.findByLabelText('Connections per node');
    await user.clear(max);
    await user.type(max, '50');
    await user.click(screen.getByRole('button', { name: 'Set limit' }));
    expect(post).toHaveBeenLastCalledWith('/api/v1/clusters/{cluster}/connection-limits', expect.objectContaining({
      body: { subject: null, max: 50 },
    }));

    await user.click(section.getByRole('button', { name: 'Change' }));
    await user.click(await screen.findByRole('button', { name: 'Remove limit' }));
    expect(post).toHaveBeenLastCalledWith('/api/v1/clusters/{cluster}/connection-limits', expect.objectContaining({
      body: { subject: { auth: 'user', name: 'etl' }, max: null },
    }));
  });

  it('does not set a limit of nothing', async () => {
    const user = userEvent.setup();
    view();
    const section = within(await screen.findByRole('region', { name: 'Connection limits' }));
    await user.click(section.getByRole('button', { name: 'Add user or group limit' }));
    await user.type(await screen.findByLabelText('User name'), 'bob');
    await user.type(screen.getByLabelText('Connections per node'), '0');
    expect((screen.getByRole('button', { name: 'Set limit' }) as HTMLButtonElement).disabled).toBe(true);
  });
});
