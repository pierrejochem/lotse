import assert from "node:assert/strict";
import { afterEach, beforeEach, describe, test } from "node:test";
import {
  AuthenticationError,
  ErrorCode,
  isRetriable,
  LotseClient,
  type OutMessage,
  type Response,
  retriableSignIn,
} from "../src/index.js";
import * as fx from "./support/fx.js";
import { closeAll, FakeNode } from "./support/fake-node.js";

/** Byte rates and connection limits (ADR 0148) as the client meets them. */

const messages = (n: number): OutMessage[] => Array.from({ length: n }, (_, i) => ({ value: `m${i}` }));

describe("throttling against a scripted broker", () => {
  let node: FakeNode;
  const clients: LotseClient[] = [];

  beforeEach(async () => {
    node = await FakeNode.start(1);
  });

  afterEach(async () => {
    for (const c of clients.splice(0)) {
      c.close();
    }
    await closeAll([node]);
  });

  /** Metadata for stream `s` led by node 1; `answer` serves everything else, with the time it arrived. */
  function serve(answer: (request: { type: string }, at: number) => Response | undefined): void {
    node.on((n, request) => {
      if (request.type === "Metadata") {
        return fx.metadata([n], fx.stream("s", fx.STREAM_ID, fx.partition(0, 1, 1, 1)));
      }
      const r = answer(request, performance.now());
      if (r === undefined) {
        throw new Error(`unexpected ${request.type}`);
      }
      return r;
    });
  }

  function client(): LotseClient {
    const c = new LotseClient(fx.config([node], { idempotent: false, retryForMs: 10_000 }));
    clients.push(c);
    return c;
  }

  test("the client waits for throttle_ms before the next produce", async () => {
    const arrived: number[] = [];
    serve((r, at) => {
      if (r.type !== "Produce") return undefined;
      arrived.push(at);
      return { ...fx.produced(fx.STREAM_ID, 0, 0), throttleMs: 300 };
    });
    const lotse = client();
    await lotse.produce("s", 0, messages(1));
    await lotse.produce("s", 0, messages(1));
    assert.equal(arrived.length, 2);
    assert.ok((arrived[1] ?? 0) - (arrived[0] ?? 0) >= 280, `${arrived}`);
    assert.ok(lotse.throttledMsTotal() >= 250, `${lotse.throttledMsTotal()}`);
  });

  test("a throttled produce does not delay fetches", async () => {
    let fetchedAt = 0;
    serve((r, at) => {
      if (r.type === "Produce") return { ...fx.produced(fx.STREAM_ID, 0, 0), throttleMs: 5_000 };
      if (r.type === "Fetch") {
        fetchedAt ||= at;
        return fx.fetched(fx.STREAM_ID, 0);
      }
      return undefined;
    });
    const lotse = client();
    await lotse.produce("s", 0, messages(1));
    const answered = performance.now();
    await lotse.fetch("s", 0, 0n, 0);
    assert.ok(fetchedAt - answered < 1_000, "the out direction is free");
  });

  test("a connection over its limit is tried again until it clears", async () => {
    let refused = 0;
    serve((r) => {
      if (refused < 2) {
        refused++;
        return { type: "Error", code: ErrorCode.CONNECTION_LIMIT };
      }
      return r.type === "Produce" ? fx.produced(fx.STREAM_ID, 0, 0) : undefined;
    });
    await client().produce("s", 0, messages(1));
    assert.equal(refused, 2);
  });

  test("alter and describe limits reach a node", async () => {
    const limits: Response = {
      type: "DescribeLimits",
      error: ErrorCode.NONE,
      leaderHint: null,
      rates: [{ tenant: "shop", subject: { group: true, name: "ops" }, inBps: 1_000n, outBps: null, setByClusterAdmin: true }],
      connectionLimits: [{ subject: null, max: 100 }],
    };
    const ok: Response = { type: "Admin", error: ErrorCode.NONE, errorMsg: null, leaderHint: null };
    serve((r) => (r.type === "DescribeLimits" ? limits : r.type === "AlterRate" || r.type === "AlterConnectionLimit" ? ok : undefined));
    const lotse = client();
    await lotse.alterRate("shop", { group: true, name: "ops" }, 1_000, null);
    await lotse.alterConnectionLimit(null, 100);
    assert.deepEqual(await lotse.describeLimits("shop"), limits);
    assert.deepEqual(node.requests("AlterRate"), [
      { type: "AlterRate", tenant: "shop", subject: { group: true, name: "ops" }, inBps: 1_000n, outBps: null },
    ]);
    assert.deepEqual(node.requests("AlterConnectionLimit"), [{ type: "AlterConnectionLimit", subject: null, max: 100 }]);
  });
});

test("connection limit is retriable and so is a sign-in refused for it", () => {
  assert.equal(ErrorCode.CONNECTION_LIMIT, 36);
  assert.ok(isRetriable(ErrorCode.CONNECTION_LIMIT));
  assert.ok(retriableSignIn(new AuthenticationError("over the limit", ErrorCode.CONNECTION_LIMIT)));
  assert.ok(!retriableSignIn(new AuthenticationError("authentication failed", ErrorCode.AUTHENTICATION_FAILED)));
});
