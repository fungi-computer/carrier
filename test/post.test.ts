import type { WatchdogRuntime } from "@fungi.computer/watchdog";
import { afterEach, expect, it, vi } from "vitest";
import * as Schema from "effect/Schema";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

import {
  PostError,
  admitPost,
  createPost,
  definePostRoute,
  POST_RECEIPT_RETENTION_MS,
} from "../src/post.js";
import type { PostEnvelope, PostRegistryRoute } from "../src/post.js";
import { openSqlPost } from "../src/internal/post-sql.js";
import { deliverPost } from "../src/internal/post-execution.js";
import { Watchdog, type WatchdogSqliteOwner } from "@fungi.computer/watchdog";

import { createSqliteOwnerFixture } from "../../watchdog/test/sqlite-owner.fixture.js";

const fixtures: ReturnType<typeof createSqliteOwnerFixture>[] = [];
const temporaryDirectories: string[] = [];
afterEach(() => {
  vi.useRealTimers();
  vi.restoreAllMocks();
  for (const fixture of fixtures.splice(0)) fixture.close();
  for (const directory of temporaryDirectories.splice(0))
    rmSync(directory, { recursive: true, force: true });
});
const sqliteFixture = (filename?: string) => {
  const fixture = createSqliteOwnerFixture(filename);
  let open = true;
  const tracked = Object.freeze({
    owner: fixture.owner,
    close: () => {
      if (!open) return;
      open = false;
      fixture.close();
    },
  });
  fixtures.push(tracked);
  return tracked;
};
const sqliteOwner = () => {
  const fixture = sqliteFixture();
  return fixture.owner;
};

async function openPost<R extends Record<string, PostRegistryRoute>>(
  options: Omit<Parameters<typeof createPost<R>>[0], "transactional">,
) {
  if (options.now !== Date.now)
    vi.spyOn(Date, "now").mockImplementation(options.now);
  const watchdog: WatchdogRuntime = await Watchdog.make({
    owner: options.owner,
    isAlive: () => Promise.resolve(false),
    retryPolicy: (job) => post.retryPolicy(job),
    execute: (job, signal, attempt) => post.execute(job, attempt, signal),
    wake: {
      recompute: async () => {
        const state = await watchdog.wakeState(options.now());
        const due = state.pending ? options.now() : state.nextWakeAt;
        if (due !== null) await options.scheduleWake(due);
      },
    },
  });
  const post = createPost({
    ...options,
    transactional: watchdog.transactional,
  });
  return {
    ...post,
    tick: watchdog.tick,
    wakeState: () => watchdog.wakeState(options.now()),
    jobs: () =>
      options.owner.sql
        .exec(
          "SELECT job_id,queue_name,attempt_count FROM watchdog_jobs ORDER BY sequence",
        )
        .toArray(),
  };
}

const address = Schema.Struct({ teamId: Schema.String });
const event = Schema.Struct({ text: Schema.String });

it("marks the old-store probe once and retains live work, dead letters, recent receipts and heads", async () => {
  const owner = sqliteOwner();
  owner.sql.exec(
    "CREATE TABLE carrier_post_rows (key TEXT PRIMARY KEY,value TEXT NOT NULL)",
  );
  owner.sql.exec(
    "INSERT INTO carrier_post_rows VALUES(?,?)",
    "post:old-delivered",
    '{ "state": "delivered" }',
  );
  owner.sql.exec(
    "INSERT INTO carrier_post_rows VALUES(?,?)",
    "post:dead-letter",
    JSON.stringify({
      state: "dead",
      envelope: {
        key: "dead-letter",
        kind: "fact",
        address: { teamId: "team-c" },
        event: { text: "failed" },
      },
      attempts: 20,
      reason: "exhausted",
    }),
  );
  let now = 100;
  const options = {
    owner,
    now: () => now,
    scheduleWake: () => Promise.resolve(),
    routes: {
      fact: definePostRoute({
        addressKind: "team",
        address,
        event,
        name: ({ teamId }) => teamId,
        namespace: {
          getByName: () => ({
            deliver: () => Promise.resolve("accepted" as const),
          }),
        },
      }),
    },
  };
  const post = await openPost(options);
  expect(
    owner.sql
      .exec(
        "SELECT value FROM carrier_post_rows WHERE key='post:old-delivered'",
      )
      .toArray(),
  ).toEqual([{ value: '{ "state": "delivered" }' }]);
  const probe = vi.spyOn(owner.sql, "exec");
  await openPost(options);
  expect(probe.mock.calls.some(([sql]) => sql.includes("nextAttemptAt"))).toBe(
    false,
  );
  probe.mockRestore();
  post.send({
    key: "head",
    kind: "fact",
    address: { teamId: "team-a" },
    event: { text: "kept" },
  });
  await post.tick();
  post.send({
    key: "pending",
    kind: "fact",
    address: { teamId: "team-b" },
    event: { text: "pending" },
  });
  await post.pruneDelivered();
  expect(post.read("old-delivered")).toEqual({ state: "delivered" });
  now += POST_RECEIPT_RETENTION_MS + 1;
  await post.pruneDelivered();
  expect(post.read("old-delivered")).toBeUndefined();
  expect(post.latest("fact", { teamId: "team-a" })?.row).toMatchObject({
    state: "delivered",
  });
  expect(post.read("pending")).toMatchObject({ state: "pending" });
  expect(post.read("dead-letter")).toMatchObject({
    state: "dead",
    reason: "exhausted",
  });
  expect(post.jobs()).toHaveLength(1);
});

it("turns an undecodable receiver reply into unavailable evidence with its cause", async () => {
  const route = definePostRoute({
    addressKind: "team",
    address,
    event,
    name: ({ teamId }) => teamId,
    namespace: {
      getByName: () => ({
        deliver: () => Promise.resolve(JSON.parse('{"unexpected":true}')),
      }),
    },
  });
  const attempt = {
    state: "pending" as const,
    envelope: {
      key: "malformed-reply",
      kind: "team",
      address: { teamId: "t1" },
      event: { text: "hello" },
    },
    attempts: 1,
    nextAttemptAt: 100,
    jobId: "post_work_one",
  };

  const evidence = await deliverPost({
    attempt,
    route,
    savePrepared: () => undefined,
  });

  expect(evidence).toMatchObject({ result: "unavailable" });
  expect(evidence.failure).toBeDefined();
});

it("encodes domain values for delivery and decodes receipt callbacks with the maintained schema", async () => {
  const owner = sqliteOwner();
  const wire: PostEnvelope[] = [];
  const applied: number[] = [];
  const acknowledged: number[] = [];
  const receipts = new Set<string>();
  const address = Schema.Struct({ teamId: Schema.NumberFromString });
  const event = Schema.Struct({ sequence: Schema.NumberFromString });
  const post = await openPost({
    owner,
    routes: {
      fact: definePostRoute({
        addressKind: "team",
        address,
        event,
        name: ({ teamId }) => String(teamId),
        namespace: {
          getByName: (name) => ({
            deliver: (envelope) => {
              expect(name).toBe("42");
              wire.push(envelope);
              return Promise.resolve(
                admitPost({
                  key: envelope.key,
                  event: envelope.event,
                  schema: event,
                  hasReceipt: (key) => receipts.has(key),
                  putReceipt: (key) => {
                    receipts.add(key);
                  },
                  apply: ({ sequence }) => {
                    applied.push(sequence);
                    return "accepted";
                  },
                }),
              );
            },
          }),
        },
        onDelivered: ({ teamId }, { sequence }) => {
          expect(teamId).toBe(42);
          acknowledged.push(sequence);
        },
      }),
    },

    now: () => 1_000,
    scheduleWake: () => Promise.resolve(),
  });
  owner.transactionSync(() => {
    post.send({
      key: "encoded-fact",
      kind: "fact",
      address: { teamId: 42 },
      event: { sequence: 7 },
    });
  });
  await post.tick();
  expect(wire).toMatchObject([
    { address: { teamId: "42" }, event: { sequence: "7" } },
  ]);
  expect(applied).toEqual([7]);
  expect(acknowledged).toEqual([7]);
  expect(post.read("encoded-fact")).toMatchObject({ state: "delivered" });
  expect(post.latest("fact", { teamId: 42 })?.key).toBe("encoded-fact");
});

it("delivers a higher-priority post before an earlier one with the default priority", async () => {
  const owner = sqliteOwner();
  const delivered: string[] = [];
  const receipts = new Set<string>();
  const post = await openPost({
    owner,
    routes: {
      fact: definePostRoute({
        addressKind: "team",
        address,
        event,
        // One queue per key: priority orders jobs across queues, not within one.
        name: (to) => to.teamId,
        namespace: {
          getByName: () => ({
            deliver: (envelope: PostEnvelope) => {
              delivered.push(envelope.key);
              return Promise.resolve(
                admitPost({
                  key: envelope.key,
                  event: envelope.event,
                  schema: event,
                  hasReceipt: (key) => receipts.has(key),
                  putReceipt: (key) => {
                    receipts.add(key);
                  },
                  apply: () => "accepted",
                }),
              );
            },
          }),
        },
      }),
    },
    now: () => 1_000,
    scheduleWake: () => Promise.resolve(),
  });
  owner.transactionSync(() => {
    post.send({
      key: "ordinary",
      kind: "fact",
      address: { teamId: "a" },
      event: { text: "first" },
    });
    post.send(
      {
        key: "urgent",
        kind: "fact",
        address: { teamId: "b" },
        event: { text: "second" },
      },
      { priority: 10 },
    );
  });
  await post.tick();
  await post.tick();
  expect(delivered).toEqual(["urgent", "ordinary"]);
});

it("holds a pending job of the requested kind behind more than 512 earlier rows of other kinds, and expedites it back", async () => {
  const owner = sqliteOwner();
  const route = (kind: string) =>
    definePostRoute({
      addressKind: "team",
      address,
      event,
      name: (to) => `${kind}:${to.teamId}`,
      namespace: {
        getByName: () => ({
          deliver: () => Promise.reject(new Error("not delivered")),
        }),
      },
    });
  const post = await openPost({
    owner,
    routes: { fact: route("fact"), late: route("late") },
    now: () => 1_000,
    scheduleWake: () => Promise.resolve(),
  });
  owner.transactionSync(() => {
    // Every one of these sorts before the late job's key.
    for (let index = 0; index < 600; index += 1)
      post.send({
        key: `agent-${String(index).padStart(4, "0")}`,
        kind: "fact",
        address: { teamId: `t${String(index)}` },
        event: { text: "earlier" },
      });
    post.send({
      key: "app-late",
      kind: "late",
      address: { teamId: "z" },
      event: { text: "late" },
    });
  });
  const held = post.deferPending(["late"], 9_000);
  expect(held).toHaveLength(1);
  // Held jobs are not due; a second pass holds nothing new.
  expect(post.deferPending(["late"], 9_000)).toEqual([]);
  expect(post.deferPending(["nothing"], 9_000)).toEqual([]);
  post.expedite(held);
  expect(post.deferPending(["late"], 9_000)).toHaveLength(1);
});

it("commits an addressed Watchdog job and keeps its receipt through replay", async () => {
  const owner = sqliteOwner();
  const received: string[] = [];
  const receipts = new Set<string>();
  const wakes: number[] = [];
  let releaseFirst: () => void = () => {
    throw new Error("delivery did not start");
  };
  const firstDelivery = new Promise<void>((resolve) => {
    releaseFirst = resolve;
  });
  const route = definePostRoute({
    addressKind: "team",
    address,
    event,
    name: (to) => to.teamId,
    namespace: {
      getByName: (name) => ({
        deliver: async (envelope: PostEnvelope) => {
          if (envelope.key === "one") await firstDelivery;
          return admitPost({
            key: envelope.key,
            event: envelope.event,
            schema: event,
            hasReceipt: (key) => receipts.has(key),
            apply: (body) => {
              received.push(`${name}:${body.text}`);
              return "accepted";
            },
            putReceipt: (key) => {
              receipts.add(key);
            },
          });
        },
      }),
    },
  });
  const options = {
    routes: { team: route },
    owner,

    now: () => 100,
    scheduleWake: (at: number) => {
      wakes.push(at);
      return Promise.resolve();
    },
  };
  const post = await openPost(options);
  post.send({
    key: "one",
    kind: "team",
    address: { teamId: "t1" },
    event: { text: "hello" },
  });
  expect((await post.wakeState()).pending).toBe(true);
  expect(post.jobs()).toHaveLength(1);
  expect(post.jobs()[0]?.queue_name).toBe('["team","t1"]');
  const firstExecution = post.tick();
  post.send({
    key: "two",
    kind: "team",
    address: { teamId: "t1" },
    event: { text: "later" },
  });
  expect(post.jobs()).toHaveLength(2);
  expect(post.latest("team", { teamId: "t1" })).toMatchObject({
    key: "two",
    row: { state: "pending" },
  });
  expect(post.latest("team", { teamId: "other" })).toBeUndefined();
  releaseFirst();
  await firstExecution;
  expect(post.jobs()).toHaveLength(2);
  await post.tick();
  post.send({
    key: "one",
    kind: "team",
    address: { teamId: "t1" },
    event: { text: "hello" },
  });
  await post.tick();
  expect(post.jobs()).toHaveLength(2);
  expect(received).toEqual(["t1:hello", "t1:later"]);
  expect(post.read("one")).toEqual({ state: "delivered" });
  expect((await openPost(options)).latest("team", { teamId: "t1" })).toEqual({
    key: "two",
    row: { state: "delivered" },
  });
  expect((await post.wakeState()).nextWakeAt).toBeNull();
  expect((await post.wakeState()).pending).toBe(false);
});

it("commits a typed receiver cursor with the producer receipt", async () => {
  const owner = sqliteOwner();
  const cursors: number[] = [];
  const post = await openPost({
    routes: {
      team: definePostRoute({
        addressKind: "team",
        address,
        event,
        name: (to) => to.teamId,
        namespace: {
          getByName: () => ({
            deliver: () =>
              Promise.resolve({ status: "accepted" as const, cursor: 7 }),
          }),
        },
        onCursor: (_to, _event, cursor) => {
          cursors.push(cursor);
        },
      }),
    },
    owner,

    now: () => 100,
    scheduleWake: () => Promise.resolve(),
  });
  post.send({
    key: "cursor",
    kind: "team",
    address: { teamId: "t1" },
    event: { text: "hello" },
  });
  await post.tick();
  expect(post.read("cursor")).toEqual({ state: "delivered" });
  expect(cursors).toEqual([7]);
});

it("bounds unavailable delivery at twenty attempts and retains inspectable dead letters", async () => {
  const owner = sqliteOwner();
  const wakes: number[] = [];
  let now = 100;
  let refuse = false;
  const givenUp: unknown[] = [];
  const post = await openPost({
    onGivenUp: (...facts) => givenUp.push(facts),
    routes: {
      team: definePostRoute({
        addressKind: "team",
        address,
        event,
        name: (to) => to.teamId,
        namespace: {
          getByName: () => ({
            deliver: () =>
              refuse
                ? Promise.resolve("refused" as const)
                : Promise.reject(new Error("offline")),
          }),
        },
      }),
    },
    owner,
    now: () => now,

    scheduleWake: (at) => {
      wakes.push(at);
      return Promise.resolve();
    },
  });
  post.send({
    key: "retry",
    kind: "team",
    address: { teamId: "t1" },
    event: { text: "x" },
  });
  await post.tick();
  expect(wakes).toEqual([2_100]);
  expect((await post.wakeState()).nextWakeAt).toBe(2_100);
  for (let attempt = 1; attempt < 20; attempt += 1) {
    now += Math.min(2_000 * 2 ** (attempt - 1), 300_000);
    expect(wakes.at(-1)).toBe(now);

    await post.tick();
  }

  expect(post.jobs()).toMatchObject([{ attempt_count: 20 }]);
  expect(givenUp).toMatchObject([
    ["team", 20, "exhausted", { key: "retry", event: { text: "x" } }],
  ]);
  expect(post.deadLetters().letters).toMatchObject([
    {
      key: "post:retry",
      reason: "exhausted",
      attempts: 20,
      envelope: { key: "retry", event: { text: "x" } },
    },
  ]);
  refuse = true;
  post.send({
    key: "refused",
    kind: "team",
    address: { teamId: "t1" },
    event: { text: "refuse" },
  });
  await post.tick();
  // A receiver's refusal is its answer, not Post giving up.
  expect(givenUp).toHaveLength(1);
  expect(post.deadLetters().letters[0]).toMatchObject({
    key: "post:refused",
    reason: "refused",
    attempts: 1,
    envelope: { key: "refused", event: { text: "refuse" } },
  });
});

it("retries a seven-day route past the attempt ceiling and expires after physical SQLite reopens", async () => {
  const directory = mkdtempSync(join(tmpdir(), "carrier-post-deadline-"));
  temporaryDirectories.push(directory);
  const filename = join(directory, "post.sqlite");
  let fixture = sqliteFixture(filename);
  let now = 100;
  let deliveries = 0;
  const startAt = now;
  const deadlineMs = 604_800_000;
  const deadlineAt = startAt + deadlineMs;
  const routes = {
    team: definePostRoute({
      addressKind: "team",
      address,
      event,
      deadlineMs,
      name: (to) => to.teamId,
      namespace: {
        getByName: () => ({
          deliver: () => {
            deliveries += 1;
            return Promise.reject(new Error("offline"));
          },
        }),
      },
    }),
  };
  const open = (owner: WatchdogSqliteOwner) =>
    openPost({
      routes,
      owner,

      now: () => now,
      scheduleWake: () => Promise.resolve(),
    });
  let post = await open(fixture.owner);
  post.send({
    key: "seven-day-deadline",
    kind: "team",
    address: { teamId: "t1" },
    event: { text: "x" },
  });

  for (let attempts = 1; attempts <= 20; attempts += 1) {
    await post.tick();
    const row = post.read("seven-day-deadline");
    expect(row).toMatchObject({
      state: "pending",
      deadlineAt,
    });
    expect(post.deadLetters().letters).toEqual([]);
    if (attempts < 20) {
      if (row?.state !== "pending")
        throw new Error("Expected a pending seven-day route");
      const due = (await post.wakeState()).nextWakeAt;
      if (due === null) throw new Error("Missing retained retry deadline");
      now = due;
    }
  }
  expect(now - startAt).toBe(3_810_000);
  expect(deliveries).toBe(20);

  fixture.close();
  fixture = sqliteFixture(filename);
  post = await open(fixture.owner);
  now = startAt + 6 * 24 * 60 * 60 * 1_000;

  await post.tick();
  expect(post.read("seven-day-deadline")).toMatchObject({
    state: "pending",
    deadlineAt,
  });
  expect(post.jobs()).toMatchObject([{ attempt_count: 21 }]);
  expect(post.deadLetters().letters).toEqual([]);
  expect(deliveries).toBe(21);

  fixture.close();
  fixture = sqliteFixture(filename);
  post = await open(fixture.owner);
  now = deadlineAt + 1;
  const settledJobs = post.jobs().length;
  await post.tick();

  expect(post.read("seven-day-deadline")).toMatchObject({
    state: "dead",
    reason: "expired",
    attempts: 21,
    deadlineAt,
  });
  const letters = post.deadLetters().letters;
  expect(letters).toHaveLength(1);
  expect(letters).toMatchObject([
    {
      key: "post:seven-day-deadline",
      reason: "expired",
      attempts: 21,
    },
  ]);

  expect(post.jobs()).toHaveLength(settledJobs);
  expect(deliveries).toBe(21);
});

it("expires a route whose active delivery fails after its deadline", async () => {
  const owner = sqliteOwner();
  let now = 100;
  const post = await openPost({
    routes: {
      team: definePostRoute({
        addressKind: "team",
        address,
        event,
        deadlineMs: 1_000,
        name: (to) => to.teamId,
        namespace: {
          getByName: () => ({
            deliver: () => {
              now = 1_101;
              return Promise.reject(new Error("offline"));
            },
          }),
        },
      }),
    },
    owner,

    now: () => now,
    scheduleWake: () => Promise.resolve(),
  });
  post.send({
    key: "crossed-deadline",
    kind: "team",
    address: { teamId: "t1" },
    event: { text: "x" },
  });

  await post.tick();

  expect(post.read("crossed-deadline")).toMatchObject({
    state: "dead",
    reason: "expired",
    attempts: 1,
    deadlineAt: 1_100,
  });
});

it("refuses deadline routes on relational Post adapters with a typed reason", () => {
  const route = definePostRoute({
    addressKind: "team",
    address,
    event,
    deadlineMs: 1_000,
    name: (to) => to.teamId,
    namespace: {
      getByName: () => ({
        deliver: () => Promise.resolve("accepted"),
      }),
    },
  });

  expect(() =>
    openSqlPost(
      {
        query: () => Promise.resolve([]),
      },
      {
        routes: { team: route },
        now: () => 100,
      },
    ),
  ).toThrow(
    expect.objectContaining({
      _tag: PostError.name,
      reason: "relational-deadline-unsupported",
    }),
  );
});

it("refuses covered routes on relational Post adapters with a typed reason", () => {
  const route = definePostRoute({
    addressKind: "team",
    address,
    event,
    name: (to) => to.teamId,
    covered: () => false,
    namespace: {
      getByName: () => ({
        deliver: () => Promise.resolve("accepted"),
      }),
    },
  });
  expect(() =>
    openSqlPost(
      { query: () => Promise.resolve([]) },
      { routes: { team: route }, now: () => 100 },
    ),
  ).toThrow(
    expect.objectContaining({
      _tag: PostError.name,
      reason: "relational-covered-unsupported",
    }),
  );
});

it("times out a hung receiver, preserves its retry, and lets the next recipient run", async () => {
  vi.useFakeTimers({ toFake: ["Date", "setTimeout", "clearTimeout"] });
  vi.setSystemTime(100);
  const owner = sqliteOwner();
  let release: (result: "accepted") => void = () => undefined;
  let begin: () => void = () => {
    throw new Error("Missing start observer");
  };
  const started = new Promise<void>((resolve) => {
    begin = resolve;
  });
  const hung = new Promise<"accepted">((resolve) => {
    release = resolve;
  });
  const post = await openPost({
    routes: {
      team: definePostRoute({
        addressKind: "team",
        address,
        event,
        name: (to) => to.teamId,
        namespace: {
          getByName: (name) => ({
            deliver: () => {
              begin();
              return name === "hung"
                ? hung
                : Promise.resolve("accepted" as const);
            },
          }),
        },
      }),
    },
    owner,

    now: Date.now,
    scheduleWake: () => Promise.resolve(),
  });
  post.send({
    key: "hung",
    kind: "team",
    address: { teamId: "hung" },
    event: { text: "first" },
  });
  post.send({
    key: "healthy",
    kind: "team",
    address: { teamId: "healthy" },
    event: { text: "second" },
  });
  const attempt = post.tick();
  await started;
  await vi.advanceTimersByTimeAsync(10_000);
  await attempt;
  expect(post.read("hung")).toMatchObject({ state: "pending" });
  await post.tick();
  expect((await post.wakeState()).nextWakeAt).toBe(Date.now() + 2_000);
  expect(post.read("healthy")).toEqual({ state: "delivered" });
  release("accepted");
  await Promise.resolve();
  expect(post.read("hung")).toMatchObject({ state: "pending" });
  await vi.advanceTimersByTimeAsync(2_000);

  await post.tick();
  expect(post.read("hung")).toEqual({ state: "delivered" });
});

it("runs one attempt at a time for a receiver that works longer than a try waits", async () => {
  vi.useFakeTimers({ toFake: ["Date", "setTimeout", "clearTimeout"] });
  vi.setSystemTime(100);
  const fixture = sqliteFixture();
  const answers: {
    accept: () => void;
    fail: () => void;
  }[] = [];
  const failures: number[] = [];
  const open = () =>
    openPost({
      routes: {
        app: definePostRoute({
          addressKind: "app",
          address,
          event,
          attemptLeaseMs: 100_000,
          name: (to) => to.teamId,
          namespace: {
            getByName: () => ({
              deliver: () =>
                new Promise<"accepted">((resolve, reject) => {
                  answers.push({
                    accept: () => {
                      resolve("accepted");
                    },
                    fail: () => {
                      reject(new Error("offline"));
                    },
                  });
                }),
            }),
          },
        }),
      },
      owner: fixture.owner,
      now: Date.now,
      scheduleWake: () => Promise.resolve(),
      onFailure: (_kind, attempt) => {
        failures.push(attempt);
        return Promise.resolve({ name: "Error", message: "offline" });
      },
    });
  let post = await open();
  const send = (key: string) => {
    post.send({
      key,
      kind: "app",
      address: { teamId: "a" },
      event: { text: key },
    });
  };
  // A try has begun once its own wait is set.
  const begin = async () => {
    const tick = post.tick();
    while (vi.getTimerCount() === 0)
      await new Promise((resolve) => setImmediate(resolve));
    return { tick };
  };
  const wait = async (ms: number) => {
    const { tick } = await begin();
    await vi.advanceTimersByTimeAsync(ms);
    await tick;
  };
  const untilDue = async () => {
    const due = (await post.wakeState()).nextWakeAt;
    if (due === null) throw new Error("Nothing is due");
    await vi.advanceTimersByTimeAsync(Math.max(0, due - Date.now()));
  };

  // Slow: the second try joins the first, and nothing is called a failure.
  send("slow");
  await wait(10_000);
  expect(post.read("slow")).toMatchObject({ state: "pending" });
  await untilDue();
  const joined = await begin();
  await vi.advanceTimersByTimeAsync(5_000);
  answers[0]?.accept();
  await joined.tick;
  expect(post.read("slow")).toEqual({ state: "delivered" });
  expect([answers.length, failures]).toEqual([1, []]);

  // Answered between two tries, even long after the lease: the answer counts.
  send("between");
  await wait(10_000);
  answers[1]?.accept();
  await vi.advanceTimersByTimeAsync(200_000);
  await post.tick();
  expect(post.read("between")).toEqual({ state: "delivered" });
  expect([answers.length, failures]).toEqual([2, []]);

  // Really failed: that is reported once, and the next try delivers anew.
  send("failed");
  await wait(10_000);
  answers[2]?.fail();
  await untilDue();
  await post.tick();
  expect(failures).toHaveLength(1);
  await untilDue();
  const again = await begin();
  expect(answers).toHaveLength(4);
  answers[3]?.accept();
  await again.tick;
  expect(post.read("failed")).toEqual({ state: "delivered" });

  // Never answers: only once its lease has run out is it sent again.
  send("hung");
  const sentAt = Date.now();
  while (answers.length < 6) {
    await wait(10_000);
    await untilDue();
    if (Date.now() - sentAt > 1_000_000) throw new Error("Never sent again");
  }
  expect(Date.now() - sentAt).toBeGreaterThanOrEqual(110_000);

  // The host ends during an attempt: the next host delivers anew.
  send("cut off");
  answers.at(-1)?.accept();
  await post.tick();
  const cutOff = await begin();
  // Should the first host come back, it may not settle what it lost.
  const lost = expect(cutOff.tick).rejects.toThrow("settlement rejected");
  const before = answers.length;
  post = await open();
  const anew = (async () => {
    while (post.read("cut off")?.state === "pending") {
      await post.tick();
      await new Promise((resolve) => setImmediate(resolve));
    }
  })();
  while (answers.length === before) {
    await new Promise((resolve) => setImmediate(resolve));
    await vi.advanceTimersByTimeAsync(1_000);
  }
  answers.at(-1)?.accept();
  await anew;
  expect(answers).toHaveLength(before + 1);
  expect(post.read("cut off")).toEqual({ state: "delivered" });
  await vi.advanceTimersByTimeAsync(10_000);
  await lost;
});

it("orders different event kinds for one recipient through lost receipts without delaying another namespace", async () => {
  const owner = sqliteOwner();
  const applied: string[] = [];
  const receipts = new Set<string>();
  let loseReceipt = true;
  let now = 100;
  const route = (addressKind: string) => {
    const definition = {
      addressKind,
      address,
      event,
      name: (to: Schema.Schema.Type<typeof address>) => to.teamId,
      namespace: {
        getByName: () => ({
          deliver: (envelope: PostEnvelope) => {
            const duplicate = receipts.has(envelope.key);
            if (!duplicate) {
              receipts.add(envelope.key);
              applied.push(envelope.key);
            }
            if (envelope.key === "home" && loseReceipt) {
              loseReceipt = false;
              return Promise.reject(new Error("accepted receipt lost"));
            }
            return Promise.resolve(
              duplicate ? ("duplicate" as const) : ("accepted" as const),
            );
          },
        }),
      },
    };
    return definePostRoute(definition);
  };
  const options = {
    routes: {
      home: route("agent"),
      control: route("agent"),
      member: route("memberInbox"),
    },
    owner,

    now: () => now,
    scheduleWake: () => Promise.resolve(),
  };
  let post = await openPost(options);
  for (const kind of ["home", "control", "member"] as const)
    post.send({
      key: kind,
      kind,
      address: { teamId: "same-name" },
      event: { text: kind },
    });
  expect(post.latest("home", { teamId: "same-name" })?.key).toBe("home");
  expect(post.latest("control", { teamId: "same-name" })?.key).toBe("control");
  expect(post.latest("member", { teamId: "same-name" })?.key).toBe("member");
  expect(post.jobs()).toHaveLength(3);
  await post.tick();
  await post.tick();
  expect(applied).toEqual(["home", "member"]);
  expect(post.read("control")).toMatchObject({ state: "pending" });
  expect((await post.wakeState()).nextWakeAt).toBe(2_100);
  post = await openPost(options);
  now = 2_100;

  expect(post.jobs()).toHaveLength(3);
  await post.tick();
  expect(post.jobs()).toHaveLength(3);
  await post.tick();
  expect(applied).toEqual(["home", "member", "control"]);
  expect(post.read("home")).toEqual({ state: "delivered" });
  expect((await post.wakeState()).nextWakeAt).toBeNull();
});

it("persists a prepared fact before delivery and commits its producer acknowledgment with the receipt", async () => {
  const owner = sqliteOwner();
  let now = 100;
  let prepareCount = 0;
  let loseResponse = true;
  let rejectAck = true;
  const received: unknown[] = [];
  owner.sql.exec(
    "CREATE TABLE grant_expiry (grant TEXT PRIMARY KEY, expires_at INTEGER NOT NULL)",
  );
  const intent = Schema.Struct({ revision: Schema.Int });
  const fact = Schema.Struct({
    revision: Schema.Int,
    grant: Schema.String,
    expiresAt: Schema.NumberFromString,
  });
  const route = definePostRoute({
    addressKind: "team",
    address,
    event: intent,
    name: (to) => to.teamId,
    prepare: {
      event: fact,
      run: (_to, value) => {
        prepareCount += 1;
        return Promise.resolve({
          ...value,
          grant: `sealed-${String(prepareCount)}`,
          expiresAt: now + 60_000,
        });
      },
    },
    onDelivered: (_to, value) => {
      owner.sql.exec(
        "INSERT INTO grant_expiry VALUES (?,?)",
        value.grant,
        value.expiresAt,
      );
      if (rejectAck) throw new Error("Producer acknowledgment failed");
    },
    namespace: {
      getByName: () => ({
        deliver: (envelope: PostEnvelope) => {
          received.push(Schema.decodeUnknownSync(fact)(envelope.event));
          if (loseResponse) {
            loseResponse = false;
            return Promise.reject(new Error("Accepted response lost"));
          }
          return Promise.resolve("duplicate" as const);
        },
      }),
    },
  });
  const options = {
    routes: { team: route },
    owner,

    now: () => now,
    scheduleWake: () => Promise.resolve(),
  };
  const input = {
    key: "prepared",
    kind: "team",
    address: { teamId: "t1" },
    event: { revision: 1 },
  } as const;
  const post = await openPost(options);
  post.send(input);
  await post.tick();
  expect(post.read(input.key)).toMatchObject({
    state: "pending",
    delivery: { event: { grant: "sealed-1", expiresAt: "60100" } },
  });
  const reopened = await openPost(options);
  reopened.send(input);
  expect(() => {
    reopened.send({ ...input, event: { revision: 2 } });
  }).toThrow(
    expect.objectContaining({
      _tag: "PostError",
      message: "conflicting post key",
    }),
  );
  now = 2_100;

  await expect(reopened.tick()).resolves.toMatchObject({ status: "requeued" });
  expect(reopened.read(input.key)).toMatchObject({ state: "pending" });
  expect(owner.sql.exec("SELECT * FROM grant_expiry").toArray()).toEqual([]);
  rejectAck = false;
  now = 10_100;

  await reopened.tick();
  expect(prepareCount).toBe(1);
  expect(received).toEqual(
    Array.from({ length: 3 }, () => ({
      revision: 1,
      grant: "sealed-1",
      expiresAt: 60_100,
    })),
  );
  expect(owner.sql.exec("SELECT * FROM grant_expiry").toArray()).toEqual([
    { grant: "sealed-1", expires_at: 60_100 },
  ]);
  expect(reopened.read(input.key)).toEqual({ state: "delivered" });
});

it("bounds preparation and ignores a fact prepared after its attempt timed out", async () => {
  vi.useFakeTimers({ toFake: ["Date", "setTimeout", "clearTimeout"] });
  vi.setSystemTime(100);
  const owner = sqliteOwner();
  const received: unknown[] = [];
  let release: (value: { text: string }) => void = () => {
    throw new Error("Preparation did not start");
  };
  let begin: () => void = () => {
    throw new Error("Missing start observer");
  };
  const started = new Promise<void>((resolve) => {
    begin = resolve;
  });
  const hung = new Promise<{ text: string }>((resolve) => {
    release = resolve;
  });
  let first = true;
  const post = await openPost({
    routes: {
      team: definePostRoute({
        addressKind: "team",
        address,
        event,
        name: (to) => to.teamId,
        prepare: {
          event,
          run: (_to, intent) => {
            if (first) {
              first = false;
              begin();
              return hung;
            }
            return Promise.resolve(intent);
          },
        },
        namespace: {
          getByName: () => ({
            deliver: (envelope: PostEnvelope) => {
              received.push(envelope.event);
              return Promise.resolve("accepted");
            },
          }),
        },
      }),
    },
    owner,

    now: Date.now,
    scheduleWake: () => Promise.resolve(),
  });
  post.send({
    key: "hung-preparation",
    kind: "team",
    address: { teamId: "t1" },
    event: { text: "current" },
  });
  const attempt = post.tick();
  await started;
  await vi.advanceTimersByTimeAsync(10_000);
  await attempt;
  release({ text: "late" });
  await vi.advanceTimersByTimeAsync(0);
  expect(received).toEqual([]);
  expect(post.read("hung-preparation")).toMatchObject({
    state: "pending",
  });
  await vi.advanceTimersByTimeAsync(2_000);

  await post.tick();
  expect(received).toEqual([{ text: "current" }]);
  expect(post.read("hung-preparation")).toEqual({ state: "delivered" });
});

it("refuses a pre-scheduler SQLite Post store without loading, admitting or rewriting it", async () => {
  const owner = sqliteOwner();
  const received: string[] = [];
  owner.sql.exec(
    "CREATE TABLE carrier_post_rows (key TEXT PRIMARY KEY, value TEXT NOT NULL)",
  );
  // A pending row as Post wrote it before the Watchdog scheduler (Fungi 0.14).
  owner.sql.exec(
    "INSERT INTO carrier_post_rows VALUES (?,?)",
    "post:retained",
    JSON.stringify({
      state: "pending",
      envelope: {
        key: "retained",
        kind: "team",
        address: { teamId: "team-a" },
        event: { text: "kept" },
      },
      attempts: 0,
      nextAttemptAt: 100,
      jobId: "retained-job",
    }),
  );
  const rows = () =>
    owner.sql.exec("SELECT key,value FROM carrier_post_rows").toArray();
  const before = rows();
  const route = definePostRoute({
    addressKind: "team",
    address,
    event,
    name: (to) => to.teamId,
    namespace: {
      getByName: () => ({
        deliver: (envelope: PostEnvelope) => {
          received.push(envelope.key);
          return Promise.resolve("accepted");
        },
      }),
    },
  });
  await expect(
    openPost({
      routes: { team: route },
      owner,
      now: () => 100,
      scheduleWake: () => Promise.resolve(),
    }),
  ).rejects.toMatchObject({
    _tag: "PostError",
    reason: "pre-scheduler-store",
  });
  expect(rows()).toEqual(before);
  expect(
    owner.sql.exec("SELECT COUNT(*) AS count FROM watchdog_jobs").one(),
  ).toEqual({ count: 0 });
  expect(received).toEqual([]);
});

it("reports every unavailable attempt and retains the last safe explanation until delivery", async () => {
  const owner = sqliteOwner();
  let now = 100;
  let accepts = false;
  const cause = new Error("Receiver unavailable");
  const onFailure = vi.fn<
    NonNullable<Parameters<typeof createPost>[0]["onFailure"]>
  >((_kind, _attempt, failure) => {
    expect(failure).toBe(cause);
    return Promise.resolve({
      name: "Error",
      message: "Receiver unavailable",
    });
  });
  const post = await openPost({
    owner,
    now: () => now,
    scheduleWake: () => Promise.resolve(),
    onFailure,
    routes: {
      fact: definePostRoute({
        addressKind: "team",
        address,
        event,
        name: ({ teamId }) => teamId,
        namespace: {
          getByName: () => ({
            deliver: () =>
              accepts
                ? Promise.resolve("accepted" as const)
                : Promise.reject(cause),
          }),
        },
      }),
    },
  });
  post.send({
    key: "failure-reason",
    kind: "fact",
    address: { teamId: "team-a" },
    event: { text: "hello" },
  });
  await post.tick();
  expect(onFailure).toHaveBeenLastCalledWith("fact", 1, cause);
  expect(post.latest("fact", { teamId: "team-a" })?.row).toMatchObject({
    state: "pending",
    lastFailure: { name: "Error", message: "Receiver unavailable" },
  });
  now = (await post.wakeState()).nextWakeAt ?? 100_000;
  await post.tick();
  expect(onFailure).toHaveBeenLastCalledWith("fact", 2, cause);
  accepts = true;
  now = (await post.wakeState()).nextWakeAt ?? 200_000;
  await post.tick();
  expect(post.read("failure-reason")).toEqual({ state: "delivered" });
  expect(onFailure).toHaveBeenCalledTimes(2);
});
