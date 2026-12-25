// @vitest-environment jsdom
import { cleanup, render, screen, within } from '@testing-library/react';
import { afterEach, describe, expect, it, vi } from 'vitest';
import type { S } from '../api/client';
import { Groups } from './Streams';

const stable = { tone: 'ok', text: 'Stable' };
const group = (id: string, kind: string, lag: number | null) => ({ id, kind, lag, members: 2, epoch: 3, state: stable, lag_trend: lag === null ? [] : [lag] });
const stream = (kind: string) =>
  ({
    groups: [group('ledger', 'native', 88), group('billing', 'consumer', 5), group('mailers', 'share', null)],
    assignment: { group: 'mailers', kind, coordinator: 'node-1', members: [{ id: 'm1', owned: [0], incoming: [] }, { id: 'm2', owned: [0], incoming: [] }], note: null },
  }) as unknown as S['StreamDetail'];

vi.stubGlobal('matchMedia', () => ({ matches: false, addEventListener: () => undefined, removeEventListener: () => undefined }));
afterEach(cleanup);

const cells = (name: RegExp) => within(screen.getByRole('row', { name })).getAllByRole('cell').map((c) => c.textContent);

describe('Consumer groups of a stream', () => {
  it('shows each group with its kind, and no lag for a share group', () => {
    render(<Groups d={stream('share')} />);
    expect(screen.getByRole('columnheader', { name: 'Kind' })).toBeTruthy();
    expect(cells(/^ledger/).slice(0, 5)).toEqual(['native', '2', 'Stable', '3', '88']);
    expect(cells(/^billing/)[0]).toBe('consumer');
    expect(cells(/^mailers/)).toEqual(['share', '2', 'Stable', '3', '—', '—']);
  });

  it('says of a share group that its members read a partition together', () => {
    render(<Groups d={stream('share')} />);
    expect(screen.getByText(/^Share group: members read a partition together\. Assigned by the coordinator on/)).toBeTruthy();
    cleanup();
    render(<Groups d={stream('native')} />);
    expect(screen.getByText(/^Cooperative, assigned by the coordinator on/)).toBeTruthy();
  });
});
