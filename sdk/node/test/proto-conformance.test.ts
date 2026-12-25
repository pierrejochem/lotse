import assert from "node:assert/strict";
import { test } from "node:test";
import {
  AclCode,
  ApiKey,
  DecodeError,
  decodePush,
  decodeRequest,
  decodeResponse,
  encodePush,
  encodeRequest,
  encodeResponse,
  ErrorCode,
  errorName,
  Flags,
  GroupConfigSource,
  IMPLEMENTED_KEYS,
  isPush,
  isRetriable,
  type Request,
  type Response,
  ShareBatchState,
  responseCorrelationId,
  Writer,
} from "../src/proto/index.js";
import { field, hex, lines, toHex } from "./vectors.js";

/** Every frame the broker's codec wrote is decoded here and written again byte for byte. */

function decodeFails(f: () => unknown): DecodeError {
  try {
    f();
  } catch (e) {
    assert.ok(e instanceof DecodeError, `expected a DecodeError, got ${String(e)}`);
    return e;
  }
  assert.fail("expected a DecodeError");
}

test("every request decodes and is written again to the same bytes", () => {
  const vectors = lines("requests.hex");
  assert.ok(vectors.length >= 40, "the vectors cover every client request");
  for (const v of vectors) {
    if (tagged(v)) {
      continue; // aHeaderTagRidesOnItsFrame
    }
    const label = field(v, 0);
    const frame = hex(field(v, 1));
    const decoded = decodeRequest(frame);
    assert.deepEqual(decoded.readAtLeast, [], label);
    const correlationId = Number(label.split("-")[1]) + 1;
    assert.equal(decoded.header.correlationId, correlationId, label);
    assert.equal(decoded.header.apiVersion, 0, label);
    assert.equal(decoded.header.flags, 0, label);
    assert.equal(toHex(encodeRequest(correlationId, decoded.request)), field(v, 1), label);
  }
});

/** The samples of header tag 0 ride on a frame of their own, labelled `-tagged-` with correlation id 900. */
function tagged(v: string[]): boolean {
  return field(v, 0).includes("-tagged-");
}

/**
 * Header tag 0: `read_at_least` on a request, `applied` on a response, read as the broker wrote them and written
 * again byte for byte; an empty list writes no tag.
 */
test("aHeaderTagRidesOnItsFrame", () => {
  const req = lines("requests.hex").find(tagged);
  assert.ok(req !== undefined);
  const r = decodeRequest(hex(field(req, 1)));
  assert.equal(r.header.correlationId, 900);
  assert.deepEqual(r.request, { type: "DescribeNodes" });
  const wanted = [
    { group: 1n, index: 7n },
    { group: 2n, index: -1n },
  ];
  assert.deepEqual(r.readAtLeast, wanted, "u64::MAX is -1n, as every u64 here");
  assert.equal(toHex(encodeRequest(900, r.request, wanted)), field(req, 1));
  assert.deepEqual(encodeRequest(900, r.request, []), encodeRequest(900, r.request));

  const res = lines("responses.hex").find(tagged);
  assert.ok(res !== undefined);
  const d = decodeResponse(hex(field(res, 2)), Number(field(res, 1)));
  assert.equal(d.correlationId, 900);
  assert.deepEqual(d.response, { type: "Outcome", error: ErrorCode.NONE, leaderHint: null });
  assert.deepEqual(d.applied, [{ group: 1n, index: 9n }]);
  assert.equal(toHex(encodeResponse(900, d.response, d.applied)), field(res, 2));
});

/** A header index count larger than the field holds is refused, not trusted. */
test("aHeaderIndexCountBeyondTheFieldIsRefused", () => {
  const w = new Writer();
  w.u16(ApiKey.DESCRIBE_NODES).u16(0).u32(1).u16(0);
  w.tags([{ tag: 0, value: new Writer().u32(2).u64(1n).u64(7n).toBytes() }]);
  w.noTags();
  const e = decodeFails(() => decodeRequest(w.toBytes()));
  assert.equal(e.kind, "MALFORMED");
});

/** The zone reads' message tags: `Fetch` tag 1 `zone`, a fetched partition's tag 1 `preferredReplica` and `FindCoordinator`'s tag 0 `voters`. */
test("zoneTagsAreReadAsTheBrokerWroteThem", () => {
  let zone = false;
  for (const v of lines("requests.hex")) {
    const r: Request = decodeRequest(hex(field(v, 1))).request;
    if (r.type === "Fetch" && r.zone !== undefined) {
      zone = true;
      assert.equal(r.zone, "eu-1");
      assert.equal(r.allowFollower, true);
    }
  }
  let preferred = false;
  let voters = false;
  for (const v of lines("responses.hex")) {
    const r = decodeResponse(hex(field(v, 2)), Number(field(v, 1))).response;
    if (r.type === "Fetch") {
      for (const res of r.resources) {
        for (const p of res.partitions) {
          if (p.preferredReplica !== undefined) {
            preferred = true;
            assert.equal(p.preferredReplica, 2);
          }
        }
      }
    }
    if (r.type === "FindCoordinator" && r.voters !== undefined) {
      voters = true;
      assert.deepEqual(r.voters, [1, 2, 3]);
    }
  }
  assert.ok(zone && preferred && voters);
});

test("every client API key has a request vector", () => {
  const seen = new Set<number>();
  for (const v of lines("requests.hex")) {
    seen.add(decodeRequest(hex(field(v, 1))).header.apiKey);
  }
  for (const key of IMPLEMENTED_KEYS) {
    assert.ok(seen.has(key), `no vector for API key ${key}`);
  }
});

test("every response decodes and is written again to the same bytes", () => {
  const vectors = lines("responses.hex");
  assert.ok(vectors.length >= 40);
  for (const v of vectors) {
    if (tagged(v)) {
      continue; // aHeaderTagRidesOnItsFrame
    }
    const label = field(v, 0);
    const frame = hex(field(v, 2));
    const key = Number(field(v, 1));
    const decoded = decodeResponse(frame, key);
    assert.deepEqual(decoded.applied, [], label);
    const correlationId = Number(label.split("-")[1]);
    assert.equal(decoded.correlationId, correlationId, label);
    assert.equal(responseCorrelationId(frame), correlationId, label);
    assert.equal(toHex(encodeResponse(correlationId, decoded.response)), field(v, 2), label);
  }
});

test("every push decodes and is written again to the same bytes", () => {
  for (const v of lines("pushes.hex")) {
    const frame = hex(field(v, 1));
    assert.ok(isPush(frame), field(v, 0));
    assert.equal(toHex(encodePush(decodePush(frame))), field(v, 1), field(v, 0));
  }
});

test("the push layout puts the subscription id first in the body", () => {
  // correlation 0 | flags PUSH | no tags | api key 11 | version 0 | subscription id | error | ...
  const vectors = lines("pushes.hex");
  const frame = hex(field(vectors[0] as string[], 1));
  assert.deepEqual([...frame.subarray(0, 17)], [0, 0, 0, 0, 1, 0, 0, 11, 0, 0, 0, 3, 0, 0, 0, 0, 0]);
  const push = decodePush(frame);
  assert.equal(push.subscriptionId, 3);
  assert.equal(push.error, ErrorCode.NONE);
  assert.equal(push.deliveries.length, 2);
  assert.equal(push.deliveries[1]?.offset, 42n);
  assert.equal(push.deliveries[1]?.deliveryCount, 3);
  const ended = decodePush(hex(field(vectors[1] as string[], 1)));
  assert.equal(ended.error, ErrorCode.NOT_LEADER);
  assert.deepEqual(ended.leaderHint, { leader: 1, term: 7n });
});

test("a frame cut at every length is refused", () => {
  for (const v of lines("requests.hex")) {
    const frame = hex(field(v, 1));
    for (let cut = 0; cut < frame.length; cut++) {
      decodeFails(() => decodeRequest(frame.subarray(0, cut)));
    }
  }
  for (const v of lines("responses.hex")) {
    const frame = hex(field(v, 2));
    const key = Number(field(v, 1));
    for (let cut = 0; cut < frame.length; cut++) {
      decodeFails(() => decodeResponse(frame.subarray(0, cut), key));
    }
  }
  for (const v of lines("pushes.hex")) {
    const frame = hex(field(v, 1));
    for (let cut = 0; cut < frame.length; cut++) {
      decodeFails(() => decodePush(frame.subarray(0, cut)));
    }
  }
});

function plusOne(frame: Uint8Array): Uint8Array {
  const out = new Uint8Array(frame.length + 1);
  out.set(frame);
  return out;
}

test("a frame with a byte too many is refused as malformed", () => {
  for (const v of lines("requests.hex")) {
    const e = decodeFails(() => decodeRequest(plusOne(hex(field(v, 1)))));
    assert.equal(e.kind, "MALFORMED", field(v, 0));
  }
  for (const v of lines("responses.hex")) {
    const e = decodeFails(() => decodeResponse(plusOne(hex(field(v, 2))), Number(field(v, 1))));
    assert.equal(e.kind, "MALFORMED", field(v, 0));
  }
  for (const v of lines("pushes.hex")) {
    decodeFails(() => decodePush(plusOne(hex(field(v, 1)))));
  }
});

test("error codes have the broker's names and retry classes", () => {
  const vectors = lines("error-codes.txt");
  assert.equal(vectors.length, 45, "codes 0 to 43 and an unknown one");
  for (const v of vectors) {
    const code = Number(field(v, 0));
    assert.equal(errorName(code), field(v, 1), field(v, 0));
    assert.equal(isRetriable(code), field(v, 2) === "true", field(v, 0));
  }
  assert.equal(errorName(999), "UNKNOWN");
});

test("the error flag is checked before the typed body", () => {
  // A response with the ERROR flag whose body would be nonsense as a Produce response.
  let seen = 0;
  for (const v of lines("responses.hex")) {
    const frame = hex(field(v, 2));
    if (((frame[4] as number) & Flags.ERROR) === 0) {
      continue;
    }
    seen++;
    for (const key of [ApiKey.PRODUCE, ApiKey.FETCH, ApiKey.METADATA, ApiKey.DESCRIBE_METRICS]) {
      const r = decodeResponse(frame, key).response;
      assert.ok(r.type === "Error" || r.type === "Refused", field(v, 0));
    }
  }
  assert.ok(seen > 0);
  // Without the flag the same bytes are read as the typed body, which fails for the wrong key.
  const error = lines("responses.hex").find((v) => field(v, 0).endsWith("Error"));
  assert.ok(error !== undefined);
  const frame = hex(field(error, 2)).slice();
  frame[4] = 0;
  decodeFails(() => decodeResponse(frame, ApiKey.PRODUCE));
});

test("a refusal carries its reason", () => {
  let found = false;
  for (const v of lines("responses.hex")) {
    const r = decodeResponse(hex(field(v, 2)), Number(field(v, 1))).response;
    if (r.type === "Refused") {
      found = true;
      assert.equal(r.code, ErrorCode.UNAUTHORIZED);
      assert.equal(r.message, "no producer role for orders in shop");
    }
  }
  assert.ok(found);
});

test("tags 0 and 1 of a partition carry its pinned leader and placement (ADR 0121)", () => {
  let found = false;
  for (const v of lines("responses.hex")) {
    const r = decodeResponse(hex(field(v, 2)), Number(field(v, 1))).response;
    if (r.type === "Metadata") {
      for (const res of r.resources) {
        for (const p of res.partitions) {
          // Only partition 0 of "orders" has a pin (node 2) and a placement.
          const set = res.name === "orders" && p.partition === 0;
          found ||= set;
          assert.equal(p.pinnedLeader, set ? 2 : 0);
          assert.equal(p.placed, set);
        }
      }
    }
  }
  assert.ok(found);
});

test("tag 3 of a metrics answer is read into its queues (ADR 0120)", () => {
  let found = false;
  for (const v of lines("responses.hex")) {
    const r = decodeResponse(hex(field(v, 2)), Number(field(v, 1))).response;
    if (r.type === "DescribeMetrics" && r.queues.length > 0) {
      found = true;
      const q = r.queues[0]!;
      assert.deepEqual(q.readyByLevel, [2n, 1n, 1n]);
      assert.equal(q.readyLevelUnread, 1n);
      assert.equal(q.consumers[0]!.state, "active");
      assert.equal(q.consumers[1]!.state, "standby");
      assert.equal(q.consumers[1]!.peer, "10.0.0.9:40100");
      // Tags 4 to 6 (ADR 0122).
      const p = r.partitions[0]!;
      assert.equal(p.oldestTimestampMs, 1_763_000_000_000n);
      assert.equal(p.openTransactions, 1);
      assert.equal(q.consumers[0]!.inFlightBytes, 2048n);
      assert.equal(q.consumers[1]!.inFlightBytes, 0n);
      assert.deepEqual(r.disk, { freeLimitBytes: 1n << 30n, low: true });
      // Tag 7: Kafka share groups.
      assert.deepEqual(r.shares, [
        {
          tenant: "default",
          groupId: "pipe",
          resourceId: 7n,
          partition: 2,
          inFlight: 12n,
          archived: 1n << 33n,
          deadLetters: 5n,
          deadLettersFailed: 1n,
        },
        {
          tenant: "shop",
          groupId: "pipe",
          resourceId: 9n,
          partition: 0,
          inFlight: 0n,
          archived: 3n,
          deadLetters: 0n,
          deadLettersFailed: 0n,
        },
      ]);
      assert.equal(r.sharesLeftOut, 4n);
    }
  }
  assert.ok(found);
});

test("leader hints are read where the tag block is", () => {
  let produce = false;
  let describe = false;
  for (const v of lines("responses.hex")) {
    const r = decodeResponse(hex(field(v, 2)), Number(field(v, 1))).response;
    if (r.type === "Produce") {
      for (const res of r.resources) {
        for (const p of res.partitions) {
          if (p.error === ErrorCode.NOT_LEADER) {
            assert.deepEqual(p.leaderHint, { leader: 2, term: 9n });
            produce = true;
          } else {
            assert.equal(p.leaderHint, null);
          }
        }
      }
    }
    if (r.type === "DescribeRoleBindings" && r.leaderHint !== null) {
      assert.deepEqual(r.leaderHint, { leader: 3, term: 9n });
      describe = true;
    }
  }
  assert.ok(produce && describe);
  assert.equal(isPush(hex(field(lines("responses.hex")[0] as string[], 2))), false);
});

/**
 * The group admin, ACL and record deletion requests (keys 77 to 82, ADR 0154, 0156, 0161) read as the broker's samples
 * wrote them, field by field, and are written again byte for byte by the tests above.
 */
test("the_vector_round_trips", () => {
  const requests = lines("requests.hex").map((v) => decodeRequest(hex(field(v, 1))).request);
  const of = <T extends Request["type"]>(type: T) =>
    requests.filter((r): r is Extract<Request, { type: T }> => r.type === type);
  assert.deepEqual(
    of("DeleteGroups").map((r) => [r.groupIds, r.tenant]),
    [
      [["pipe"], "default"],
      [["pipe", "old"], "shop"],
    ],
  );
  const offsets = of("DeleteOffsets")[0];
  assert.deepEqual(offsets, {
    type: "DeleteOffsets",
    groupId: "pipe",
    resources: [{ resourceId: 7n, partitions: [0, 2] }],
    tenant: "shop",
  });
  const create = of("CreateAcls")[0];
  assert.equal(create?.tenant, "shop");
  assert.deepEqual(create?.acls[1], {
    resourceType: 2,
    resourceName: "pay",
    pattern: 4,
    principal: "Group:ops",
    host: "10.0.0.7",
    operation: 4,
    permission: 2,
  });
  const describeFilter = of("DescribeAcls")[1]?.filter;
  assert.deepEqual(describeFilter, {
    resourceType: 2,
    resourceName: "orders",
    pattern: AclCode.MATCH,
    principal: null,
    host: null,
    operation: AclCode.ANY,
    permission: 3,
  });
  assert.deepEqual(
    of("DeleteAcls")[0]?.filters.map((f) => f.principal),
    ["User:alice", null],
  );
  assert.deepEqual(of("DeleteRecords")[0], {
    type: "DeleteRecords",
    resources: [
      {
        resourceId: 7n,
        partitions: [
          { partition: 0, offset: 120n },
          { partition: 2, offset: -1n },
        ],
      },
    ],
    timeoutMs: 30_000,
  });

  const responses = lines("responses.hex")
    .filter((v) => !tagged(v))
    .map((v) => decodeResponse(hex(field(v, 2)), Number(field(v, 1))).response);
  const groups = responses.find((r) => r.type === "DeleteGroups");
  assert.deepEqual(
    groups?.type === "DeleteGroups" ? groups.results.map((g) => g.error) : null,
    [ErrorCode.NONE, ErrorCode.GROUP_NOT_EMPTY, ErrorCode.GROUP_NOT_FOUND],
  );
  const records = responses.find((r) => r.type === "DeleteRecords");
  assert.deepEqual(records?.type === "DeleteRecords" ? records.resources[0]?.partitions : null, [
    { partition: 0, error: ErrorCode.NONE, lowWatermark: 120n, leaderHint: null },
    { partition: 2, error: ErrorCode.NOT_LEADER, lowWatermark: 0n, leaderHint: { leader: 3, term: 4n } },
  ]);
  const deleted = responses.filter((r) => r.type === "DeleteAcls");
  assert.equal(deleted.length, 2);
  assert.deepEqual(
    deleted.map((r) => (r.type === "DeleteAcls" ? [r.results.length, r.errorMsg] : null)),
    [
      [2, null],
      [0, "ACLs need cluster version 0.5"],
    ],
  );
});

/** The group config and share state requests (keys 83 to 86) read as the broker's samples wrote them, field by field. */
test("group configs and share states read as the broker wrote them", () => {
  const requests = lines("requests.hex").map((v) => decodeRequest(hex(field(v, 1))).request);
  const sent = requests.filter((r) =>
    ["AlterGroupConfigs", "DescribeGroupConfigs", "ReadShareState", "WriteShareState"].includes(r.type),
  );
  assert.deepEqual(sent, [
    {
      type: "AlterGroupConfigs",
      group: "pipe",
      set: [{ key: "share.delivery.count.limit", value: "7" }],
      delete: ["share.record.lock.duration.ms"],
      validateOnly: false,
      tenant: "shop",
    },
    {
      type: "AlterGroupConfigs",
      group: "pipe",
      set: [{ key: "share.auto.offset.reset", value: "earliest" }],
      delete: [],
      validateOnly: true,
      tenant: "default",
    },
    { type: "DescribeGroupConfigs", groups: ["pipe", "batch"], tenant: "shop" },
    { type: "ReadShareState", group: "pipe", resourceId: 1n << 40n, partition: 3, leaderEpoch: 4, tenant: "shop" },
    {
      type: "WriteShareState",
      group: "pipe",
      resourceId: 1n << 40n,
      partition: 3,
      leaderEpoch: 4,
      stateEpoch: 1,
      write: 7n,
      startOffset: 120n,
      batches: [
        { first: 120n, last: 124n, deliveryCount: 1, state: ShareBatchState.ACKNOWLEDGED },
        { first: 125n, last: 125n, deliveryCount: 5, state: ShareBatchState.ARCHIVED },
        { first: 126n, last: 130n, deliveryCount: 2, state: ShareBatchState.AVAILABLE },
      ],
      tenant: "default",
    },
  ]);

  const answers = (key: number): Response[] =>
    lines("responses.hex")
      .filter((v) => !tagged(v) && Number(field(v, 1)) === key)
      .map((v) => decodeResponse(hex(field(v, 2)), key).response);
  assert.deepEqual(answers(ApiKey.ALTER_GROUP_CONFIGS), [
    {
      type: "Admin",
      error: ErrorCode.UNSUPPORTED_VERSION,
      errorMsg: "group configs need cluster version 0.5",
      leaderHint: null,
    },
  ]);
  const hint = { leader: 3, term: 4n };
  assert.deepEqual(answers(ApiKey.DESCRIBE_GROUP_CONFIGS), [
    {
      type: "DescribeGroupConfigs",
      error: ErrorCode.NONE,
      errorMsg: null,
      leaderHint: null,
      groups: [
        {
          group: "pipe",
          error: ErrorCode.NONE,
          configs: [
            { key: "share.delivery.count.limit", value: "7", source: GroupConfigSource.GROUP },
            { key: "share.record.lock.duration.ms", value: "15000", source: GroupConfigSource.CLUSTER },
            { key: "streams.assignor.name", value: null, source: GroupConfigSource.KAFKA },
          ],
        },
        { group: "", error: ErrorCode.INVALID_REQUEST, configs: [] },
      ],
    },
    { type: "DescribeGroupConfigs", error: ErrorCode.NOT_LEADER, errorMsg: null, leaderHint: hint, groups: [] },
  ]);
  assert.deepEqual(answers(ApiKey.READ_SHARE_STATE), [
    {
      type: "ReadShareState",
      error: ErrorCode.NONE,
      leaderHint: null,
      found: true,
      leaderEpoch: 4,
      stateEpoch: 1,
      write: 7n,
      startOffset: 120n,
      batches: [{ first: 125n, last: 125n, deliveryCount: 5, state: ShareBatchState.ARCHIVING }],
    },
    {
      type: "ReadShareState",
      error: ErrorCode.NOT_LEADER,
      leaderHint: hint,
      found: false,
      leaderEpoch: 0,
      stateEpoch: 0,
      write: 0n,
      startOffset: 0n,
      batches: [],
    },
  ]);
  assert.deepEqual(answers(ApiKey.WRITE_SHARE_STATE), [
    { type: "Outcome", error: ErrorCode.FENCED_STATE_EPOCH, leaderHint: null },
  ]);
});
