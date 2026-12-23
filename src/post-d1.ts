import type {
  D1Database,
  D1PreparedStatement,
} from "@cloudflare/workers-types";
import {
  purgeD1Queues,
  purgeD1SettledJobs,
  prepareD1Admission,
  type D1Watchdog,
} from "@fungi.computer/watchdog/d1";
import type { PostEnvelope, PostRegistryRoute } from "./post.js";
import {
  admitPostSelect,
  jobSelect,
  openSqlPost,
  postSchema,
  preparePost,
  type Row,
  type SqlPostOptions,
  type SqlPostRuntime,
  type Statement,
} from "./internal/post-sql.js";

export type { SqlPostOptions, SqlPostRuntime } from "./internal/post-sql.js";
/** Trusted SELECT yielding post_key, envelope_json, queue_name and job_id. */
export type D1PostSource = Readonly<{
  /** Trusted native SELECT text with SQLite ?NNN bindings. */
  text: string;
  /** Scalar values bound by the native driver. */
  values: readonly (string | number | null)[];
}>;

/** Post admission statements; callers commit them with the originating D1 fact. */
export type D1Post = SqlPostRuntime &
  Readonly<{
    /** Prepare envelope and Watchdog admission without performing I/O. */
    send: (envelope: PostEnvelope) => readonly D1PreparedStatement[];
    /** Admit conditionally generated source facts entirely inside the producer batch. */
    sendFromSelect: (source: D1PostSource) => readonly D1PreparedStatement[];
  }>;
/** Carrier-owned D1 schema, applied by the deployment migration owner. */
export const postD1Schema: readonly string[] = [
  ...postSchema(false),
  "CREATE INDEX IF NOT EXISTS idx_post_job ON carrier_post_rows(job_id)",
];

/** Bind the Post registry to D1; route deadlines are rejected with PostError. */
export function createD1Post<R extends Record<string, PostRegistryRoute>>(
  options: SqlPostOptions<R> &
    Readonly<{
      database: D1Database;
      watchdog: D1Watchdog;
    }>,
): D1Post {
  // Only package-owned templates use $N; caller SELECTs remain native SQL.
  const prepare = (statement: Statement) =>
    options.database
      .prepare(statement.text.replace(/\$(\d+)/gu, "?$1"))
      .bind(...statement.values);
  const runtime = openSqlPost(
    {
      query: async (statement) => (await prepare(statement).all<Row>()).results,
    },
    options,
  );
  return {
    ...runtime,
    send: (envelope) => {
      const prepared = preparePost(options, envelope);
      return [
        prepare(prepared.statement),
        options.watchdog.enqueueFromSelect(jobSelect(prepared.key, false)),
      ];
    },
    sendFromSelect: (source) =>
      prepareD1PostAdmission(options.database, source),
  };
}

/** Prepare conditional envelopes and their jobs inside the producer's D1 batch. */
export function prepareD1PostAdmission(
  database: D1Database,
  source: D1PostSource,
): readonly D1PreparedStatement[] {
  return [
    database.prepare(admitPostSelect(source).text).bind(...source.values),
    prepareD1Admission(database).enqueueFromSelect({
      text: `SELECT p.job_id,p.queue_name,'post' AS lane,0 AS priority,
        json_object('postKey',p.post_key) AS payload_json,CAST(NULL AS INTEGER) AS recovery_max,CAST(NULL AS INTEGER) AS recovery_window_ms,CAST(0 AS INTEGER) AS not_before
        FROM carrier_post_rows p JOIN (${source.text}) AS source ON p.post_key=source.post_key
        WHERE p.state='pending'`,
      values: source.values,
    }),
  ];
}

/** Native erasure statement; its values remain bound by the caller's D1 driver. */
export type D1PostErasureStatement = Readonly<{
  text: string;
  values: readonly (string | number | null)[];
}>;
/** Remove selected recipient queues, including every envelope and attempt, atomically.
 * The trusted SELECT yields queue_name from producer/envelope facts, not job state. */
export function purgeD1Post(
  source: D1PostErasureStatement,
): readonly D1PostErasureStatement[] {
  return [
    ...purgeD1Queues(source),
    {
      text: `DELETE FROM carrier_post_rows WHERE queue_name IN (SELECT queue_name FROM (${source.text}) AS erasure)`,
      values: source.values,
    },
  ];
}

/** Retire terminal envelopes and only their settled jobs in one native batch.
 * The producer SELECT yields post_key from retired facts, independently of job
 * state. It must close replay and receipt reads before applying this purge.
 * Pending envelopes, live jobs and shared job references always survive.
 */
export function purgeD1SettledPost(
  source: D1PostErasureStatement,
  limit = 1_000,
): readonly D1PostErasureStatement[] {
  if (!Number.isSafeInteger(limit) || limit < 1 || limit > 1000)
    throw new RangeError("Settled Post purge limit must be between 1 and 1000");
  // CROSS JOIN makes SQLite start from the few retired posts. It would read every
  // envelope of the table instead, and compare each with every retired one.
  const selected = `SELECT p.post_key FROM (${source.text}) AS retired
    CROSS JOIN carrier_post_rows p ON p.post_key=retired.post_key
    WHERE p.state IN ('delivered','dead') AND p.settled_at IS NOT NULL
      AND NOT EXISTS(SELECT 1 FROM watchdog_jobs j WHERE j.job_id=p.job_id AND j.state<>'settled')
      AND NOT EXISTS(SELECT 1 FROM carrier_post_rows other WHERE other.job_id=p.job_id AND other.post_key<>p.post_key)
    ORDER BY p.sequence LIMIT ?${String(source.values.length + 1)}`;
  const values = [...source.values, limit];
  return [
    ...purgeD1SettledJobs(
      {
        text: `SELECT p.job_id FROM carrier_post_rows p WHERE p.post_key IN (${selected})`,
        values,
      },
      limit,
    ),
    {
      text: `DELETE FROM carrier_post_rows WHERE post_key IN (${selected})`,
      values,
    },
  ];
}
