import assert from "node:assert/strict";
import { afterEach, beforeEach, describe, test } from "node:test";
import {
  type AuditRecord,
  checkAuditChain,
  type AuditVerified,
  BrokerResponseError,
  ErrorCode,
  type LeaderHint,
  LotseClient,
  type Request,
  type Response,
  Role,
} from "../src/index.js";
import { closeAll, type FakeNode, startNodes } from "./support/fake-node.js";
import * as fx from "./support/fx.js";

/** The audit log's reads against scripted brokers (ADR 0149): node 2 leads the audit group, node 1 points to it. */

const HINT: LeaderHint = { leader: 2, term: 1n };

function rec(offset: bigint, prev: number, hash: number): AuditRecord {
  return {
    offset,
    timeMs: 1_764_590_400_000n + offset,
    node: 1n,
    kind: "change",
    principal: "user:ada",
    mechanism: "scram",
    group: null,
    tenant: "shop",
    action: "create_stream",
    resource: `s${offset}`,
    before: "",
    after: "{}",
    outcome: null,
    peer: "",
    count: 1,
    metaIndex: offset + 100n,
    prevHash: Buffer.alloc(32, prev),
    hash: Buffer.alloc(32, hash),
  };
}

const page = (records: AuditRecord[], next: bigint): Response => ({
  type: "DescribeAudit",
  error: ErrorCode.NONE,
  leaderHint: null,
  records,
  next,
});

const notLeader = (): Response => ({
  type: "DescribeAudit",
  error: ErrorCode.NOT_LEADER,
  leaderHint: HINT,
  records: [],
  next: 0n,
});

describe("the audit log against scripted brokers", () => {
  let a: FakeNode;
  let b: FakeNode;
  let all: FakeNode[];
  let client: LotseClient;

  /** Node 1 answers metadata and points audit reads to node 2; node 2 answers them with `handler`. */
  function serve(handler: (r: Request) => Response): void {
    a.on((_n, r) => (r.type === "Metadata" ? fx.metadata(all) : notLeader()));
    b.on((_n, r) => (r.type === "Metadata" ? fx.metadata(all) : handler(r)));
    client = new LotseClient(fx.config(all, { retryForMs: 1_000 }));
  }

  beforeEach(async () => {
    all = await startNodes(2);
    [a, b] = all as [FakeNode, FakeNode];
  });

  afterEach(async () => {
    client?.close();
    await closeAll(all);
  });

  test("describeAudit follows the hint to the audit leader and sends the filters", async () => {
    const answer = page([rec(4n, 1, 2)], 5n);
    serve(() => answer);
    const got = await client.describeAudit({
      from: 4n,
      limit: 10,
      tenant: "shop",
      principal: "user:ada",
      kind: "change",
      sinceMs: 1n,
      untilMs: 2n,
    });
    assert.deepEqual(got, answer);
    assert.deepEqual(b.requests("DescribeAudit"), [
      {
        type: "DescribeAudit",
        from: 4n,
        limit: 10,
        tenant: "shop",
        principal: "user:ada",
        kind: "change",
        sinceMs: 1n,
        untilMs: 2n,
      },
    ]);
    await client.describeAudit();
    assert.equal(a.requests("DescribeAudit").length, 1, "the leader is remembered: node 1 is asked once");
    assert.deepEqual(b.requests("DescribeAudit")[1], {
      type: "DescribeAudit",
      from: null,
      limit: 0,
      tenant: null,
      principal: null,
      kind: null,
      sinceMs: null,
      untilMs: null,
    });
  });

  test("a refusal that is not retriable fails at once", async () => {
    serve(() => ({ type: "DescribeAudit", error: ErrorCode.UNSUPPORTED_VERSION, leaderHint: null, records: [], next: 0n }));
    await assert.rejects(client.describeAudit(), (e: unknown) => {
      return e instanceof BrokerResponseError && e.code === ErrorCode.UNSUPPORTED_VERSION;
    });
  });

  test("verifyAudit reads every page from next and checks the chain across them", async () => {
    serve((r) => {
      const from = r.type === "DescribeAudit" ? (r.from ?? 0n) : 0n;
      if (from === 0n) return page([rec(0n, 9, 1), rec(1n, 1, 2)], 2n);
      if (from === 2n) return page([rec(2n, 2, 3)], 3n);
      return page([], 3n);
    });
    const v = await client.verifyAudit();
    assert.equal(v.checked, 3);
    assert.deepEqual(v.anchor, Buffer.alloc(32, 9));
    assert.equal(v.brokenAt, null);
    assert.deepEqual(
      b.requests("DescribeAudit").map((r) => (r.type === "DescribeAudit" ? r.from : -1n)),
      [null, 2n, 3n],
    );
  });

  test("verifyAudit names the first break, also across pages", async () => {
    serve((r) => {
      const from = r.type === "DescribeAudit" ? (r.from ?? 0n) : 0n;
      if (from === 0n) return page([rec(0n, 9, 1), rec(1n, 1, 2)], 2n);
      return page([rec(2n, 7, 3)], 3n);
    });
    const v = await client.verifyAudit();
    assert.equal(v.checked, 2);
    assert.deepEqual(v.brokenAt, { offset: 2n, before: Buffer.alloc(32, 2), named: Buffer.alloc(32, 7) });
  });
});

test("checkAuditChain notes the anchor once and stops at a record that names another hash", () => {
  const out: AuditVerified = { checked: 0, anchor: new Uint8Array(0), brokenAt: null };
  const last = { hash: null as Uint8Array | null };
  assert.equal(checkAuditChain([rec(0n, 5, 6), rec(1n, 6, 7)], last, out), true);
  assert.equal(checkAuditChain([rec(2n, 7, 8), rec(3n, 1, 9), rec(4n, 9, 10)], last, out), false);
  assert.equal(out.checked, 3);
  assert.deepEqual(out.anchor, Buffer.alloc(32, 5));
  assert.equal(out.brokenAt?.offset, 3n);
});

test("the cluster-auditor role is wire value 6", () => {
  assert.equal(Role.CLUSTER_AUDITOR, 6);
});
