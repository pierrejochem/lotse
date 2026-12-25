import assert from "node:assert/strict";
import { after, before, describe, test } from "node:test";
import { setTimeout as sleep } from "node:timers/promises";
import { BrokerResponseError, ErrorCode, type GroupConsumer, GroupConfigSource, LotseClient } from "../src/index.js";
import { createStreamEverywhere, PlainCluster } from "./support/cluster.js";
import { binary, skipWithoutBinary } from "./support/lotse.js";

/**
 * The group admin calls against three real `lotse` processes (ADR 0154): `deleteGroups` and `deleteOffsets`, as the
 * Rust client's `delete_groups` and `delete_offsets`, and the group configs. The changes need cluster version 0.5, which a new cluster reaches once
 * every node has reported its release, so the first call is retried while it is refused for the version. Skipped, with
 * the reason, when no `lotse` executable is found (set LOTSE_BIN).
 */

const skip = skipWithoutBinary();

describe("group admin calls against three real nodes", { skip }, () => {
  let cluster: PlainCluster;
  let client: LotseClient;
  const extra: LotseClient[] = [];

  const newClient = (): LotseClient => {
    const c = new LotseClient({
      bootstrap: cluster.bootstrap,
      plaintextOnLoopback: true,
      requestTimeoutMs: 5_000,
      retryForMs: 60_000,
    });
    extra.push(c);
    return c;
  };

  before(async () => {
    cluster = await PlainCluster.started(binary(), 3);
    client = newClient();
  });

  after(async () => {
    for (const c of extra) {
      c.close();
    }
    await cluster?.stop();
  });

  /** Retries `action` while the cluster has not reached version 0.5 yet. */
  async function atVersion05<T>(action: () => Promise<T>): Promise<T> {
    const deadline = Date.now() + 60_000;
    for (;;) {
      try {
        return await action();
      } catch (e) {
        if (!(e instanceof BrokerResponseError) || e.code !== ErrorCode.UNSUPPORTED_VERSION || Date.now() > deadline) {
          throw e;
        }
        await sleep(200);
      }
    }
  }

  /** A member of `group` reading `stream`, polled until it holds a position, which it commits. */
  async function member(group: string, stream: string): Promise<GroupConsumer> {
    const g = await newClient().joinGroup(group, [stream], { autoCommit: false });
    const deadline = Date.now() + 30_000;
    while (g.positions().size === 0) {
      assert.ok(Date.now() < deadline, "the member got partitions");
      await g.poll(200);
    }
    await g.commit();
    return g;
  }

  test("delete_groups_removes_an_empty_group_and_refuses_a_group_with_members", async () => {
    await createStreamEverywhere(cluster, client, "ga-s", 1);
    await client.produce("ga-s", 0, { value: "a" });
    const m = await member("ga-busy", "ga-s");
    const busy = await atVersion05(() => client.deleteGroups(["ga-busy", "ga-none"]));
    assert.deepEqual(busy, [
      { groupId: "ga-busy", error: ErrorCode.GROUP_NOT_EMPTY },
      { groupId: "ga-none", error: ErrorCode.GROUP_NOT_FOUND },
    ]);
    await m.close();
    // The member's leave reaches the coordinator with its close; its offsets stay until the group goes.
    assert.deepEqual(await client.deleteGroups(["ga-busy"]), [{ groupId: "ga-busy", error: ErrorCode.NONE }]);
    assert.deepEqual(await client.deleteGroups(["ga-busy"]), [{ groupId: "ga-busy", error: ErrorCode.GROUP_NOT_FOUND }]);
  });

  test("delete_offsets_removes_offsets_of_unsubscribed_streams", async () => {
    await createStreamEverywhere(cluster, client, "go-read", 2);
    await createStreamEverywhere(cluster, client, "go-old", 1);
    await client.produce("go-read", 0, { value: "a" });
    await client.produce("go-old", 0, { value: "b" });
    // Offsets of go-old from an earlier member, then a member reading go-read.
    await (await member("go-g", "go-old")).close();
    const m = await member("go-g", "go-read");
    // One call, two outcomes: a stream a member reads keeps its offsets, the other loses them.
    const mixed = await atVersion05(() =>
      client.deleteOffsets("go-g", [
        { stream: "go-read", partition: 1 },
        { stream: "go-old", partition: 0 },
      ]),
    );
    assert.deepEqual(mixed, [
      { stream: "go-read", partition: 1, error: ErrorCode.GROUP_SUBSCRIBED_TO_TOPIC },
      { stream: "go-old", partition: 0, error: ErrorCode.NONE },
    ]);
    const kept = await client.deleteOffsets("go-g", [{ stream: "go-read", partition: 0 }]);
    assert.deepEqual(kept, [{ stream: "go-read", partition: 0, error: ErrorCode.GROUP_SUBSCRIBED_TO_TOPIC }]);
    await m.close();
    await assert.rejects(
      () => client.deleteOffsets("no-such-group", [{ stream: "go-old", partition: 0 }]),
      (e: unknown) => e instanceof BrokerResponseError && e.code === ErrorCode.GROUP_NOT_FOUND,
    );
  });

  test("group_configs_are_checked_set_read_and_returned_to_their_default", async () => {
    const limit = "share.delivery.count.limit";
    const inForce = async (): Promise<{ value: string | null; source: number }> => {
      const groups = await client.describeGroupConfigs(["gc-g"]);
      assert.deepEqual(groups.map((g) => [g.group, g.error]), [["gc-g", ErrorCode.NONE]]);
      const c = groups[0]?.configs.find((x) => x.key === limit);
      assert.ok(c !== undefined, "every config Kafka defines is listed");
      return { value: c.value, source: c.source };
    };
    const byDefault = { value: "5", source: GroupConfigSource.KAFKA };
    await atVersion05(() => client.alterGroupConfigs("gc-g", { [limit]: "7" }, [], { validateOnly: true }));
    assert.deepEqual(await inForce(), byDefault, "checked, not made");
    await client.alterGroupConfigs("gc-g", { [limit]: "7" });
    assert.deepEqual(await inForce(), { value: "7", source: GroupConfigSource.GROUP });
    await client.alterGroupConfigs("gc-g", {}, [limit]);
    assert.deepEqual(await inForce(), byDefault);
    await assert.rejects(
      () => client.alterGroupConfigs("gc-g", { "no.such.config": "1" }),
      (e: unknown) =>
        e instanceof BrokerResponseError && e.code === ErrorCode.INVALID_REQUEST && e.brokerMessage !== null,
    );
    // Tag 7 of the metrics is read; without a share group it says nothing.
    for (const n of await client.nodeMetrics()) {
      assert.deepEqual([n.metrics?.shares, n.metrics?.sharesLeftOut], [[], 0n]);
    }
  });
});
