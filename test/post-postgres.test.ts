import { execFileSync } from "node:child_process";
import { mkdtempSync, mkdirSync, rmSync, existsSync } from "node:fs";
import { tmpdir } from "node:os";
import { resolve } from "node:path";
import { Pool } from "pg";
import { beforeAll, afterAll, it, expect, vi } from "vitest";
import * as Schema from "effect/Schema";
import {
  createPostgresWatchdog,
  watchdogPostgresSchema,
} from "@fungi.computer/watchdog/postgres";
import {
  createPostgresPost,
  purgePostgresPost,
  postPostgresSchema,
} from "../src/post-postgres.js";
import { definePostRoute } from "../src/post.js";
import {
  sqlPostLaws,
  type Fixture,
  type SqlPostRetry,
} from "./sql-post-laws.fixture.js";

const pg = process.env.BOTANICAL_TEST_POSTGRES_ROOT ?? "/";
const bin = resolve(pg, "usr/lib/postgresql/16/bin");
let directory: string | undefined;
let socketDirectory: string | undefined;
let pool: Pool | undefined;

const poolErrors: Error[] = [];

beforeAll(() => {
  const scratch = resolve("../../.botanical/carrier-post");
  mkdirSync(scratch, { recursive: true });
  directory = mkdtempSync(`${scratch}/pg-`);
  execFileSync(
    `${bin}/initdb`,
    [
      "-D",
      `${directory}/data`,
      "-L",
      resolve(pg, "usr/share/postgresql/16"),
      "-U",
      "postgres",
      "--auth=trust",
    ],
    { stdio: "ignore", timeout: 20_000 },
  );
  socketDirectory = mkdtempSync(resolve(tmpdir(), "carrier-post-"));
  execFileSync(
    `${bin}/pg_ctl`,
    [
      "-D",
      `${directory}/data`,
      "-l",
      `${directory}/server.log`,
      "-o",
      `-h '' -k ${socketDirectory}`,
      "-w",
      "start",
    ],
    { stdio: "ignore", timeout: 20_000 },
  );
  pool = new Pool({
    host: socketDirectory,
    user: "postgres",
    database: "postgres",
  });
  // Record, never ignore: an idle client dying is a test failure.
  pool.on("error", (error) => poolErrors.push(error));
}, 30_000);
afterAll(async () => {
  if (directory === undefined) return;
  try {
    // End every client before the server goes away, so none is killed (57P01).
    await pool?.end();
    if (existsSync(`${directory}/data/postmaster.pid`))
      execFileSync(
        `${bin}/pg_ctl`,
        ["-D", `${directory}/data`, "-m", "fast", "-w", "stop"],
        { stdio: "ignore", timeout: 20_000 },
      );
  } finally {
    rmSync(directory, { recursive: true, force: true });
    if (socketDirectory !== undefined)
      rmSync(socketDirectory, { recursive: true, force: true });
  }
  const [firstError] = poolErrors;
  if (firstError !== undefined) throw firstError;
});

const openFixture = async (retry?: SqlPostRetry): Promise<Fixture> => {
  const database = pool;
  if (database === undefined)
    throw new Error("Postgres fixture was not started");
  await database.query(
    "DROP TABLE IF EXISTS producer_facts,carrier_post_rows,watchdog_jobs CASCADE",
  );
  for (const sql of [...watchdogPostgresSchema, ...postPostgresSchema])
    await database.query(sql);
  await database.query("CREATE TABLE producer_facts (id SERIAL PRIMARY KEY)");
  const clock = { now: Date.UTC(2026, 9, 3) };
  const deliveries: string[] = [];
  const receiver = {
    run: (): Promise<"accepted"> => Promise.resolve("accepted"),
  };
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
    const watchdog = createPostgresWatchdog({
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
      now: () => clock.now,
    };
    const post = createPostgresPost(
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
      return createPostgresWatchdog(
        useDatabaseTime ? options : { ...options, now: () => clock.now },
      );
    },
    lease: async (jobId) =>
      Schema.decodeUnknownSync(Schema.Struct({ lease_until: Schema.Number }))(
        (
          await database.query(
            "SELECT lease_until FROM watchdog_jobs WHERE job_id=$1",
            [jobId],
          )
        ).rows[0],
      ).lease_until,
    commitJob: async (job) => {
      const client = await database.connect();
      try {
        await client.query("BEGIN");
        await client.query("INSERT INTO producer_facts DEFAULT VALUES");
        await watchdog.enqueue(client, job);
        await client.query("COMMIT");
      } catch (error) {
        await client.query("ROLLBACK");
        throw error;
      } finally {
        client.release();
      }
    },
    post,
    reopen,
    clock,
    deliveries,
    receiver,
    close: () => Promise.resolve(),
    commit: async (envelope, fail = false) => {
      const client = await database.connect();
      try {
        await client.query("BEGIN");
        await client.query("INSERT INTO producer_facts DEFAULT VALUES");
        await post.send(client, envelope);
        if (fail) await client.query("SELECT 1/0");
        await client.query("COMMIT");
      } catch (error) {
        await client.query("ROLLBACK");
        throw error;
      } finally {
        client.release();
      }
    },
    purge: async (key, fail = false) => {
      const client = await database.connect();
      try {
        await client.query("BEGIN");
        for (const { text, values } of purgePostgresPost({
          text: "SELECT queue_name FROM carrier_post_rows WHERE post_key=$1",
          values: [key],
        }))
          await client.query(text, [...values]);
        await client.query("DELETE FROM producer_facts WHERE id=1");
        if (fail)
          await client.query("INSERT INTO producer_facts(id) VALUES (2)");
        await client.query("COMMIT");
      } catch (error) {
        await client.query("ROLLBACK");
        throw error;
      } finally {
        client.release();
      }
    },
    counts: async () => {
      const result: number[] = [];
      for (const table of [
        "producer_facts",
        "carrier_post_rows",
        "watchdog_jobs",
      ]) {
        const row = Schema.decodeUnknownSync(
          Schema.Struct({ count: Schema.Number }),
        )(
          (await database.query(`SELECT count(*)::int AS count FROM ${table}`))
            .rows[0],
        );
        result.push(row.count);
      }
      return result;
    },
  };
};
sqlPostLaws(openFixture);

it("checks a burst of independent queues without a scan per message", async () => {
  await openFixture();
  if (pool === undefined) throw new Error("Postgres fixture was not started");
  const client = await pool.connect();
  try {
    await client.query("BEGIN");
    await client.query(`INSERT INTO watchdog_jobs
      (job_id, queue_name, lane, priority, payload_json, state)
      SELECT 'job-' || i, 'queue-' || i, 'post', 0, 'null', 'queued'
      FROM generate_series(1, 1000) i`);
    await client.query("ANALYZE watchdog_jobs");
    const worker = createPostgresWatchdog({
      database: client,
      execute: () => Promise.resolve({ kind: "completed" }),
      wake: { recompute: () => Promise.resolve() },
    });
    // Count work on this connection only. Allow incidental lookups without
    // pinning a specific PostgreSQL plan or a machine-dependent time budget.
    const scans = async () => {
      const result = await client.query(
        "SELECT (seq_scan + idx_scan)::int AS scans FROM pg_stat_xact_user_tables WHERE relid='watchdog_jobs'::regclass",
      );
      return Schema.decodeUnknownSync(Schema.Struct({ scans: Schema.Number }))(
        result.rows[0],
      ).scans;
    };
    const start = await scans();
    await expect(worker.wakeState(Date.now())).resolves.toMatchObject({
      pending: true,
    });
    const afterWake = await scans();
    await expect(worker.tick()).resolves.toMatchObject({
      job: { jobId: "job-1" },
    });
    expect.soft(afterWake - start).toBeLessThan(100);
    expect((await scans()) - afterWake).toBeLessThan(100);
  } finally {
    await client.query("ROLLBACK");
    client.release();
  }
});

it("skips a locked queue head without letting its follower jump ahead", async () => {
  const f = await openFixture();
  if (pool === undefined) throw new Error("Postgres fixture was not started");
  const lock = await pool.connect();
  try {
    await f.commit({
      key: "head",
      kind: "account",
      address: { id: "a" },
      event: { text: "one" },
    });
    await f.commit({
      key: "tail",
      kind: "account",
      address: { id: "a" },
      event: { text: "two" },
    });
    await f.commit({
      key: "other",
      kind: "account",
      address: { id: "b" },
      event: { text: "three" },
    });
    await lock.query("BEGIN");
    await lock.query(
      "SELECT job_id FROM watchdog_jobs ORDER BY sequence LIMIT 1 FOR UPDATE",
    );
    await f.watchdog.tick();
    expect(f.deliveries).toEqual(["other"]);
    await expect(f.reopen().watchdog.tick()).resolves.toEqual({
      status: "no_ready",
    });
  } finally {
    await lock.query("ROLLBACK");
    lock.release();
  }
  await f.watchdog.tick();
  await f.watchdog.tick();
  expect(f.deliveries).toEqual(["other", "head", "tail"]);
});

it("serializes erasure with requeue of the same charged job", async () => {
  const f = await openFixture();
  if (pool === undefined) throw new Error("Postgres fixture was not started");
  const database = pool;
  await f.commit({
    key: "racing",
    kind: "account",
    address: { id: "a" },
    event: { text: "hello" },
  });
  f.receiver.run = () => Promise.reject(new Error("retry"));
  const barrier = await database.connect();
  await barrier.query("SELECT pg_advisory_lock(918237)");
  await database.query(`CREATE OR REPLACE FUNCTION hold_post_retry() RETURNS trigger LANGUAGE plpgsql AS $$
    BEGIN PERFORM pg_advisory_xact_lock(918237); RETURN NEW; END; $$;
    CREATE TRIGGER hold_post_retry BEFORE UPDATE ON watchdog_jobs FOR EACH ROW WHEN (OLD.state='running' AND NEW.state='queued') EXECUTE FUNCTION hold_post_retry()`);
  const retry = f.watchdog.tick();
  let erasure: Promise<void> | undefined;
  try {
    // Watchdog retains the charged row lock while its retry update waits.
    await vi.waitFor(
      async () => {
        const waiting = await database.query(
          "SELECT pid FROM pg_stat_activity WHERE wait_event='advisory' AND query LIKE 'UPDATE watchdog_jobs%'",
        );
        expect(waiting.rowCount).toBe(1);
      },
      { timeout: 3000 },
    );
    erasure = f.purge("racing");
    await vi.waitFor(
      async () => {
        const waiting = await database.query(
          "SELECT pid FROM pg_stat_activity WHERE wait_event='transactionid' AND query LIKE 'DELETE FROM watchdog_jobs%'",
        );
        expect(waiting.rowCount).toBe(1);
      },
      { timeout: 3000 },
    );
  } finally {
    await barrier.query("SELECT pg_advisory_unlock(918237)");
    barrier.release();
    await retry;
    await erasure;
    await database.query(
      "DROP TRIGGER hold_post_retry ON watchdog_jobs; DROP FUNCTION hold_post_retry()",
    );
  }
  expect(await f.counts()).toEqual([0, 0, 0]);
});
