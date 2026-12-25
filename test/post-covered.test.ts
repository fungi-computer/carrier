import * as Schema from "effect/Schema";
import { expect, it } from "vitest";
import { Watchdog, type WatchdogRuntime } from "@fungi.computer/watchdog";

import { createPost, definePostRoute } from "../src/post.js";
import { createSqliteOwnerFixture } from "../../watchdog/test/sqlite-owner.fixture.js";

const Copy = Schema.Struct({ version: Schema.Number });
const Address = Schema.Struct({ id: Schema.String });

/** One route of complete copies beside one of ordinary events. */
async function fixture() {
  const producer = createSqliteOwnerFixture();
  const sent: string[] = [];
  const arrived = new Map<string, number>();
  let newest = 0;
  const namespace = {
    getByName: (id: string) => ({
      deliver: (envelope: { kind: string; event: unknown }) => {
        const { version } = Schema.decodeUnknownSync(Copy)(envelope.event);
        sent.push(`${envelope.kind} ${id} ${String(version)}`);
        return Promise.resolve("accepted" as const);
      },
    }),
  };
  const common = {
    addressKind: "reader",
    address: Address,
    event: Copy,
    name: (address: typeof Address.Type) => address.id,
    namespace,
  };
  const watchdog: WatchdogRuntime = await Watchdog.make({
    owner: producer.owner,
    retryPolicy: (job) => post.retryPolicy(job),
    execute: (job, signal, attempt) => post.execute(job, attempt, signal),
    isAlive: () => Promise.resolve(false),
    wake: { recompute: () => Promise.resolve() },
  });
  const post = createPost({
    routes: {
      copy: definePostRoute({
        ...common,
        prepare: {
          event: Copy,
          run: () => Promise.resolve({ version: newest }),
        },
        covered: ({ id }, { version }) => (arrived.get(id) ?? 0) >= version,
        onDelivered: ({ id }, { version }) => {
          arrived.set(id, version);
        },
      }),
      change: definePostRoute(common),
    },
    owner: producer.owner,
    transactional: watchdog.transactional,
    now: () => Date.now(),
    scheduleWake: () => Promise.resolve(),
  });
  const send = (kind: "copy" | "change", id: string, version: number) => {
    producer.owner.transactionSync(() => {
      if (kind === "copy") newest = version;
      post.send({
        key: `${kind}-${id}-${String(version)}`,
        kind,
        address: { id },
        event: { version },
      });
    });
  };
  return { producer, post, watchdog, sent, send };
}

it("settles only the complete copies that a delivered one covers", async () => {
  const f = await fixture();
  try {
    f.send("copy", "a", 1);
    f.send("change", "a", 1);
    f.send("copy", "a", 2);
    f.send("change", "a", 2);
    f.send("copy", "a", 3);
    for (let count = 0; count < 5; count += 1) await f.watchdog.tick();
    expect(f.sent).toEqual(["copy a 3", "change a 1", "change a 2"]);
    for (const version of [1, 2, 3])
      expect(f.post.read(`copy-a-${String(version)}`)?.state).toBe("delivered");
    f.send("copy", "a", 4);
    await f.watchdog.tick();
    expect(f.sent.at(-1)).toBe("copy a 4");
  } finally {
    f.producer.close();
  }
});
