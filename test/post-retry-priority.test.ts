import * as Schema from "effect/Schema";
import { afterEach, expect, it, vi } from "vitest";
import { Watchdog, type WatchdogRuntime } from "@fungi.computer/watchdog";

import { createPost, definePostRoute } from "../src/post.js";
import { createSqliteOwnerFixture } from "../../watchdog/test/sqlite-owner.fixture.js";

afterEach(() => vi.restoreAllMocks());

const Event = Schema.Struct({ text: Schema.String });

/** Two Addresses with several queued deliveries each; one is then waited on. */
async function fixture() {
  const producer = createSqliteOwnerFixture();
  const delivered: string[] = [];
  vi.spyOn(Date, "now").mockImplementation(() => 1_000);
  const routes = {
    app: definePostRoute({
      addressKind: "app",
      address: Schema.Struct({ id: Schema.String }),
      event: Event,
      name: (address) => address.id,
      namespace: {
        getByName: () => ({
          deliver: (envelope) => {
            delivered.push(envelope.key);
            return Promise.resolve("accepted" as const);
          },
        }),
      },
    }),
  };
  const watchdog: WatchdogRuntime = await Watchdog.make({
    owner: producer.owner,
    retryPolicy: (job) => post.retryPolicy(job),
    execute: (job, signal, attempt) => post.execute(job, attempt, signal),
    isAlive: () => Promise.resolve(false),
    wake: { recompute: () => Promise.resolve() },
  });
  const post = createPost({
    routes,
    owner: producer.owner,
    transactional: watchdog.transactional,
    now: () => 1_000,
    scheduleWake: () => Promise.resolve(),
  });
  const send = (id: string, key: string) => {
    producer.owner.transactionSync(() => {
      post.send({ key, kind: "app", address: { id }, event: { text: key } });
    });
  };
  return { producer, post, watchdog, delivered, send };
}

it("a waited-on queue drains first, and keeps its own order", async () => {
  const { producer, post, watchdog, delivered, send } = await fixture();
  try {
    for (const [id, key] of [
      ["q-a", "a1"],
      ["q-a", "a2"],
      ["q-b", "b1"],
      ["q-b", "b2"],
      ["q-c", "c1"],
      ["q-c", "c2"],
      ["waited", "w1"],
      ["waited", "w2"],
    ] as const)
      send(id, key);
    await post.retry("w2", { priority: 100 });
    for (let count = 0; count < 8; count += 1) await watchdog.tick();
    expect(delivered.slice(0, 2)).toEqual(["w1", "w2"]);
    expect(delivered.slice(2)).toEqual(["a1", "a2", "b1", "b2", "c1", "c2"]);
  } finally {
    producer.close();
  }
});

it("a plain retry leaves the drain order alone", async () => {
  const { producer, post, watchdog, delivered, send } = await fixture();
  try {
    send("q-a", "a1");
    send("waited", "w1");
    await post.retry("w1");
    for (let count = 0; count < 2; count += 1) await watchdog.tick();
    expect(delivered).toEqual(["a1", "w1"]);
  } finally {
    producer.close();
  }
});
