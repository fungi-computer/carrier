import { env } from "cloudflare:test";
import * as Schema from "effect/Schema";
import { expect, it } from "vitest";
import {
  createD1Watchdog,
  watchdogD1Schema,
} from "@fungi.computer/watchdog/d1";
import {
  createD1Post,
  postD1Schema,
  purgeD1Post,
  purgeD1SettledPost,
} from "../src/post-d1.js";
import { definePostRoute } from "../src/post.js";
import { sqlPostLaws } from "./sql-post-laws.fixture.js";

async function open(retry) {
  const database = env.POST_DB;
  for (const table of ["producer_facts", "carrier_post_rows", "watchdog_jobs"])
    await database.prepare(`DROP TABLE IF EXISTS ${table}`).run();
  for (const sql of [...watchdogD1Schema, ...postD1Schema])
    await database.prepare(sql).run();
  await database
    .prepare(
      "CREATE TABLE producer_facts (id INTEGER PRIMARY KEY AUTOINCREMENT)",
    )
    .run();
  const clock = { now: 1_000 };
  const deliveries = [];
  const exhausted = [];
  const receiver = { run: () => Promise.resolve("accepted") };
  const routes = {
    account: definePostRoute({
      addressKind: "account",
      address: Schema.Struct({ id: Schema.String }),
      event: Schema.Struct({ text: Schema.String }),
      name: ({ id }) => id,
      namespace: {
        getByName: () => ({
          deliver: async (envelope) => {
            deliveries.push(envelope.key);
            return receiver.run();
          },
        }),
      },
    }),
  };
  const reopen = () => {
    const watchdog = createD1Watchdog({
      database,
      now: () => clock.now,
      retryPolicy: (job) => post.retryPolicy(job),
      execute: (job, signal, attempt) => post.execute(job, attempt, signal),
      wake: { recompute: () => Promise.resolve() },
    });
    const options = {
      database,
      watchdog,
      routes,
      onExhausted: (envelope, attempts) => {
        exhausted.push({ envelope, attempts });
      },
      now: () => clock.now,
    };
    const post = createD1Post(
      retry === undefined ? options : { ...options, retry },
    );
    return { watchdog, post };
  };
  const { watchdog, post } = reopen();
  return {
    watchdog,
    worker: (execute, useDatabaseTime = false) => {
      const options = {
        database,
        execute,
        wake: { recompute: () => Promise.resolve() },
      };
      return createD1Watchdog(
        useDatabaseTime ? options : { ...options, now: () => clock.now },
      );
    },
    lease: async (jobId) =>
      Schema.decodeUnknownSync(Schema.Number)(
        await database
          .prepare("SELECT lease_until FROM watchdog_jobs WHERE job_id=?")
          .bind(jobId)
          .first("lease_until"),
      ),
    commitJob: async (job) => {
      await database.batch([
        database.prepare("INSERT INTO producer_facts DEFAULT VALUES"),
        watchdog.enqueue(job),
      ]);
    },
    post,
    reopen,
    clock,
    deliveries,
    exhausted,
    receiver,
    close: () => Promise.resolve(),
    commit: async (envelope, fail = false) => {
      await database.batch([
        database.prepare("INSERT INTO producer_facts DEFAULT VALUES"),
        ...post.send(envelope),
        ...(fail
          ? [database.prepare("INSERT INTO producer_facts(id) VALUES (1)")]
          : []),
      ]);
    },
    purge: async (key, fail = false) => {
      const statements = purgeD1Post({
        text: "SELECT queue_name FROM carrier_post_rows WHERE post_key=?1",
        values: [key],
      }).map(({ text, values }) => database.prepare(text).bind(...values));
      statements.push(
        database.prepare("DELETE FROM producer_facts WHERE id=1"),
      );
      if (fail)
        statements.push(
          database.prepare("INSERT INTO producer_facts(id) VALUES (2)"),
        );
      await database.batch(statements);
    },
    counts: async () => {
      const result = [];
      for (const table of [
        "producer_facts",
        "carrier_post_rows",
        "watchdog_jobs",
      ]) {
        result.push(
          await database
            .prepare(`SELECT count(*) AS count FROM ${table}`)
            .first("count"),
        );
      }
      return result;
    },
  };
}
sqlPostLaws(open);

it("admits a conditionally generated ledger event and its job in the producer's one D1 batch", async () => {
  const f = await open();
  const db = env.POST_DB;
  await db
    .prepare(
      "CREATE TABLE ledger (id TEXT PRIMARY KEY,eligible INTEGER NOT NULL)",
    )
    .run();
  const source = {
    text: `SELECT id AS post_key,json_object('key',id,'kind','account','address',json_object('id','a'),
    'event',json_object('text','hello')) AS envelope_json,'["account","a"]' AS queue_name,
    'ledger:'||id AS job_id FROM ledger WHERE id=?1 AND eligible=1`,
    values: ["conditional"],
  };
  const statements = () => [
    db.prepare("INSERT INTO ledger VALUES (?,1)").bind("conditional"),
    ...f.post.sendFromSelect(source),
  ];
  await expect(
    db.batch([
      ...statements(),
      db.prepare("INSERT INTO ledger VALUES (?,1)").bind("conditional"),
    ]),
  ).rejects.toThrow();
  expect(
    await db.prepare("SELECT count(*) AS count FROM ledger").first("count"),
  ).toBe(0);
  expect(await f.counts()).toEqual([0, 0, 0]);
  await db.batch(statements());
  expect(await f.counts()).toEqual([0, 1, 1]);
  await f.watchdog.tick();
  expect(f.deliveries).toEqual(["conditional"]);
});

it("purges bounded terminal D1 receipts and settled jobs while live and shared job references survive", async () => {
  await open();
  const db = env.POST_DB;
  for (const [id, state, postState] of [
    ["old1", "settled", "delivered"],
    ["old2", "settled", "dead"],
    ["queued", "queued", "delivered"],
    ["running", "running", "delivered"],
    ["completing", "completing", "delivered"],
    ["pending", "settled", "pending"],
    ["shared", "settled", "delivered"],
  ]) {
    await db
      .prepare(
        `INSERT INTO watchdog_jobs(job_id,queue_name,lane,priority,payload_json,state,outcome,claim_token,lease_until)
      VALUES(?,?,'post',0,'{}',?,?,?,?)`,
      )
      .bind(
        id,
        id,
        state,
        state === "settled" || state === "completing" ? "completed" : null,
        state === "running" || state === "completing" ? "claim" : null,
        state === "running" ? 1000 : null,
      )
      .run();
    await db
      .prepare(
        "INSERT INTO carrier_post_rows(post_key,envelope_json,queue_name,job_id,state,settled_at) VALUES(?,'{}',?,?,?,1)",
      )
      .bind(id, id, id, postState)
      .run();
  }
  await db
    .prepare(
      "INSERT INTO carrier_post_rows(post_key,envelope_json,queue_name,job_id,state,settled_at) VALUES('shared-other','{}','shared','shared','delivered',1)",
    )
    .run();
  const statements = () =>
    purgeD1SettledPost(
      { text: "SELECT post_key FROM carrier_post_rows", values: [] },
      1,
    ).map((s) => db.prepare(s.text).bind(...s.values));
  await db.prepare("INSERT INTO producer_facts(id) VALUES(99)").run();
  await expect(
    db.batch([
      ...statements(),
      db.prepare("INSERT INTO producer_facts(id) VALUES(99)"),
    ]),
  ).rejects.toThrow();
  expect(
    await db.prepare("SELECT COUNT(*) AS n FROM carrier_post_rows").first("n"),
  ).toBe(8);
  for (const remaining of [7, 6, 6]) {
    await db.batch(statements());
    expect(
      await db
        .prepare("SELECT COUNT(*) AS n FROM carrier_post_rows")
        .first("n"),
    ).toBe(remaining);
    expect(
      await db.prepare("SELECT COUNT(*) AS n FROM watchdog_jobs").first("n"),
    ).toBe(remaining - 1);
  }
  for (const id of [
    "queued",
    "running",
    "completing",
    "pending",
    "shared",
    "shared-other",
  ])
    expect(
      await db
        .prepare("SELECT post_key FROM carrier_post_rows WHERE post_key=?")
        .bind(id)
        .first(),
    ).not.toBeNull();
  expect(() =>
    purgeD1SettledPost(
      { text: "SELECT post_key FROM carrier_post_rows", values: [] },
      0,
    ),
  ).toThrow(RangeError);
});

it("purges only the selected settled posts, and never reads all of them to find those", async () => {
  await open();
  const db = env.POST_DB;
  await db.prepare("CREATE TABLE retired (id TEXT PRIMARY KEY)").run();
  for (const [id, state, settledAt, jobState, retired] of [
    ["delivered", "delivered", 1, "settled", true],
    ["dead", "dead", 1, "settled", true],
    ["without-job", "delivered", 1, undefined, true],
    ["open", "pending", null, "queued", true],
    ["undelivered", "delivered", 1, "queued", true],
    ["unsettled", "delivered", null, "settled", true],
    ["foreign", "delivered", 1, "settled", false],
  ]) {
    if (jobState !== undefined)
      await db
        .prepare(
          "INSERT INTO watchdog_jobs(job_id,queue_name,lane,priority,payload_json,state,outcome) VALUES(?,'q','post',0,'{}',?,?)",
        )
        .bind(id, jobState, jobState === "settled" ? "completed" : null)
        .run();
    await db
      .prepare(
        "INSERT INTO carrier_post_rows(post_key,envelope_json,queue_name,job_id,state,settled_at) VALUES(?,'{}','q',?,?,?)",
      )
      .bind(id, id, state, settledAt)
      .run();
    if (retired)
      await db.prepare("INSERT INTO retired(id) VALUES(?)").bind(id).run();
  }
  const purge = purgeD1SettledPost({
    text: "SELECT id AS post_key FROM retired",
    values: [],
  });
  const plans = await Promise.all(
    purge.map(({ text, values }) =>
      db
        .prepare(`EXPLAIN QUERY PLAN ${text}`)
        .bind(...values)
        .all(),
    ),
  );
  const steps = plans.flatMap(({ results }) => results.map((r) => r.detail));
  expect(
    steps.filter((step) => /^SCAN (?:p|carrier_post_rows)\b/u.test(step)),
  ).toEqual([]);
  await db.batch(
    purge.map(({ text, values }) => db.prepare(text).bind(...values)),
  );
  const left = async (table, key) =>
    (
      await db.prepare(`SELECT ${key} AS id FROM ${table} ORDER BY id`).all()
    ).results.map(({ id }) => id);
  const kept = ["foreign", "open", "undelivered", "unsettled"];
  expect(await left("carrier_post_rows", "post_key")).toEqual(kept);
  expect(await left("watchdog_jobs", "job_id")).toEqual(kept);
  await db.prepare("DROP TABLE retired").run();
});

it("uses a bounded default page when a D1 host retires settled receipts", async () => {
  await open();
  const db = env.POST_DB;
  await db.exec(
    `WITH RECURSIVE n(i) AS (SELECT 0 UNION ALL SELECT i+1 FROM n WHERE i<1000) INSERT INTO watchdog_jobs(job_id,queue_name,lane,priority,payload_json,state,outcome) SELECT printf('default:%04d',i),'default','post',0,'{}','settled','completed' FROM n;`,
  );
  await db.exec(
    `INSERT INTO carrier_post_rows(post_key,envelope_json,queue_name,job_id,state,settled_at) SELECT job_id,'{}','default',job_id,'delivered',1 FROM watchdog_jobs;`,
  );
  await db.batch(
    purgeD1SettledPost({
      text: "SELECT post_key FROM carrier_post_rows",
      values: [],
    }).map((s) => db.prepare(s.text).bind(...s.values)),
  );
  expect(
    await db.prepare("SELECT COUNT(*) AS n FROM carrier_post_rows").first("n"),
  ).toBe(1);
  expect(
    await db.prepare("SELECT COUNT(*) AS n FROM watchdog_jobs").first("n"),
  ).toBe(1);
});
