import {
  carrierPolicy,
  type FeedbackLimit,
  type FeedbackLimits,
} from "./policy.js";
import type { Row, Statement, Value } from "./post-sql.js";

const policy = carrierPolicy.standing;
const dayMs = 24 * 60 * 60 * 1000;

/**
 * Run the statements in order inside one transaction and return each one's
 * rows. This is all the standing needs from a database.
 */
export type StandingSql = (
  statements: readonly Statement[],
) => Promise<readonly (readonly Row[])[]>;

/** Positional `?` bindings for SQLite and D1, from the shared `$N` templates. */
export function sqliteStatement(statement: Statement) {
  const values: Value[] = [];
  const text = statement.text.replace(/\$(\d+)/gu, (_, index: string) => {
    const value = statement.values[Number(index) - 1];
    if (value === undefined) throw new Error("A SQL binding is missing");
    values.push(value);
    return "?";
  });
  return { text, values };
}

/** The same tables on SQLite, D1 and PostgreSQL; times are Unix milliseconds. */
export const standingSchema: readonly string[] = [
  `CREATE TABLE IF NOT EXISTS carrier_standing_suppliers (
    supplier TEXT PRIMARY KEY,
    reservation TEXT,
    next_slot_at DOUBLE PRECISION NOT NULL DEFAULT 0,
    counted_from DOUBLE PRECISION NOT NULL DEFAULT 0,
    stopped_at DOUBLE PRECISION,
    stop_reason TEXT CHECK(stop_reason IN ('bounce','complaint'))
  )`,
  `CREATE TABLE IF NOT EXISTS carrier_standing_sends (
    id TEXT PRIMARY KEY,
    supplier TEXT NOT NULL,
    at DOUBLE PRECISION NOT NULL,
    recipients INTEGER NOT NULL CHECK(recipients>0),
    proven INTEGER NOT NULL CHECK(proven BETWEEN 0 AND recipients)
  )`,
  "CREATE INDEX IF NOT EXISTS carrier_standing_sends_at ON carrier_standing_sends(supplier,at)",
  // One day of mail to each address that is not proven.
  `CREATE TABLE IF NOT EXISTS carrier_standing_new (
    address_digest TEXT NOT NULL CHECK(length(address_digest)=64),
    id TEXT NOT NULL,
    at DOUBLE PRECISION NOT NULL,
    PRIMARY KEY(address_digest,id)
  )`,
  `CREATE TABLE IF NOT EXISTS carrier_standing_feedback (
    supplier TEXT NOT NULL,
    id TEXT NOT NULL,
    kind TEXT NOT NULL CHECK(kind IN ('bounce','complaint')),
    counted INTEGER NOT NULL CHECK(counted>=0),
    proven INTEGER NOT NULL CHECK(proven BETWEEN 0 AND counted),
    at DOUBLE PRECISION NOT NULL,
    PRIMARY KEY(supplier,id)
  )`,
  `CREATE TABLE IF NOT EXISTS carrier_standing_suppressed (
    address_digest TEXT PRIMARY KEY CHECK(length(address_digest)=64),
    reason TEXT NOT NULL CHECK(reason IN ('bounce','complaint','supplier')),
    since DOUBLE PRECISION NOT NULL
  )`,
  `CREATE TABLE IF NOT EXISTS carrier_standing_pause (
    id INTEGER PRIMARY KEY CHECK(id=1),
    code TEXT NOT NULL,
    since DOUBLE PRECISION NOT NULL,
    probe_at DOUBLE PRECISION NOT NULL
  )`,
  `CREATE TABLE IF NOT EXISTS carrier_standing_log (
    id TEXT PRIMARY KEY,
    at DOUBLE PRECISION NOT NULL,
    actor TEXT NOT NULL,
    action TEXT NOT NULL CHECK(action IN ('release','resume')),
    subject TEXT NOT NULL,
    changed INTEGER NOT NULL
  )`,
];

/**
 * Take the supplier's row for the rest of the transaction. Later statements
 * then see every send and event committed before it, on PostgreSQL as well.
 */
const lock = (supplier: string): Statement => ({
  text: `INSERT INTO carrier_standing_suppliers(supplier) VALUES($1)
    ON CONFLICT(supplier) DO UPDATE SET supplier=excluded.supplier`,
  values: [supplier],
});

/** A `$N,$N…` list starting after `offset` earlier bindings. */
const list = (count: number, offset: number) =>
  Array.from({ length: count }, (_, at) => `$${String(at + offset + 1)}`).join(
    ",",
  );

const suppressedAmong = (digests: readonly string[], offset: number) =>
  `SELECT reason FROM carrier_standing_suppressed WHERE address_digest IN (${list(digests.length, offset)})`;

export const readSuppressed = (digests: readonly string[]): Statement => ({
  text: `${suppressedAmong(digests, 0)} ORDER BY reason`,
  values: digests,
});

export const suppressOne = (
  digest: string,
  reason: string,
  now: number,
): Statement => ({
  text: `INSERT INTO carrier_standing_suppressed(address_digest,reason,since)
    VALUES($1,$2,$3) ON CONFLICT(address_digest) DO NOTHING`,
  values: [digest, reason, now],
});

export type Kind = "bounce" | "complaint";
/** All recipients, only the proven ones, or only the new ones. */
type Whom = "all" | "proven" | "new";

/** Recipients sent to by the supplier of the outer row, over the sends `where` keeps. */
const sentTo = (whom: Whom, where: string) => {
  const counted = {
    all: "s.recipients",
    proven: "s.proven",
    new: "s.recipients-s.proven",
  }[whom];
  return `(SELECT CAST(COALESCE(SUM(${counted}),0) AS DOUBLE PRECISION)
    FROM carrier_standing_sends s
    WHERE s.supplier=carrier_standing_suppliers.supplier AND ${where})`;
};
/** Rows inside the window that starts at binding `from`, since the last resume. */
const inWindow = (table: "s" | "f", from: string) =>
  `${table}.at>${from} AND ${table}.at>carrier_standing_suppliers.counted_from`;
const eventsOf = (kind: Kind, whom: "all" | "proven", from: string) =>
  `(SELECT CAST(COALESCE(SUM(f.${whom === "all" ? "counted" : "proven"}),0) AS DOUBLE PRECISION)
    FROM carrier_standing_feedback f
    WHERE f.supplier=carrier_standing_suppliers.supplier
    AND f.kind='${kind}' AND ${inWindow("f", from)})`;
const tooMany = (
  kind: Kind,
  whom: "all" | "proven",
  from: string,
  { count, share }: FeedbackLimit,
) => {
  const events = eventsOf(kind, whom, from);
  return `(${events}>=${String(count)} AND ${events}>=${String(share)}*${sentTo(whom, inWindow("s", from))})`;
};
/** Which of the limits a supplier's row has reached, or NULL. */
const reached = (limits: FeedbackLimits, from: string) =>
  `(CASE WHEN ${tooMany("bounce", "all", from, limits.bounces)} THEN 'bounce'
    WHEN ${tooMany("complaint", "all", from, limits.complaints)} THEN 'complaint' END)`;
/** Why mail to new addresses waits in a supplier's row, or NULL. */
const heldBecause = (from: string) => reached(policy.hold, from);
/** Whether one of these new addresses had its Emails of the day. */
const hadEnough = (count: number, offset: number, dayAgo: string) =>
  `EXISTS(SELECT 1 FROM carrier_standing_new n
    WHERE n.address_digest IN (${list(count, offset)}) AND n.at>${dayAgo}
    GROUP BY n.address_digest HAVING COUNT(*)>=${String(policy.newAddressPerDay)})`;

/** Whom we wrote to is kept no longer than the daily count needs it. */
const forgetNew = (dayAgo: number): Statement => ({
  text: "DELETE FROM carrier_standing_new WHERE at<=$1",
  values: [dayAgo],
});

/**
 * Take a turn under the daily and per-second limits, or change nothing. The
 * last statement reads why.
 */
export const reserve = (
  turn: Readonly<{
    id: string;
    supplier: string;
    digests: readonly string[];
    /** Those of them that are not proven. */
    newDigests: readonly string[];
    now: number;
    spacingMs: number;
    perDay: number;
    newPerDay: number;
  }>,
): readonly Statement[] => {
  const { id, supplier, now, newDigests } = turn;
  const recipients = turn.digests.length;
  const dayAgo = now - dayMs;
  const windowStart = now - policy.windowMs;
  const fresh = newDigests.length;
  const forNew = `AND ${heldBecause("$8")} IS NULL AND ${sentTo("new", "s.at>$6")}<=$9
    AND NOT ${hadEnough(fresh, 9, "$6")}`;
  const others =
    fresh === 0 ? [] : [windowStart, turn.newPerDay - fresh, ...newDigests];
  return [
    lock(supplier),
    readSuppressed(turn.digests),
    {
      text: `UPDATE carrier_standing_suppliers SET reservation=$2,
        next_slot_at=(CASE WHEN next_slot_at>$3 THEN next_slot_at ELSE $3 END)+$4
        WHERE supplier=$1 AND stopped_at IS NULL AND next_slot_at<=$5
        AND ${sentTo("all", "s.at>$6")}<=$7 ${fresh === 0 ? "" : forNew}
        AND NOT EXISTS(${suppressedAmong(turn.digests, 7 + others.length)})`,
      values: [
        supplier,
        id,
        now,
        turn.spacingMs,
        now + policy.maxPaceWaitMs,
        dayAgo,
        turn.perDay - recipients,
        ...others,
        ...turn.digests,
      ],
    },
    {
      text: `INSERT INTO carrier_standing_sends(id,supplier,at,recipients,proven)
        SELECT reservation,supplier,CAST($3 AS DOUBLE PRECISION),
          CAST($4 AS INTEGER),CAST($5 AS INTEGER)
        FROM carrier_standing_suppliers WHERE supplier=$1 AND reservation=$2`,
      values: [supplier, id, now, recipients, recipients - fresh],
    },
    ...newDigests.map((digest): Statement => ({
      text: `INSERT INTO carrier_standing_new(address_digest,id,at)
        SELECT CAST($3 AS TEXT),reservation,CAST($4 AS DOUBLE PRECISION)
        FROM carrier_standing_suppliers WHERE supplier=$1 AND reservation=$2`,
      values: [supplier, id, digest, now],
    })),
    forgetNew(dayAgo),
    {
      text: `SELECT reservation,next_slot_at,stopped_at,
        ${sentTo("all", "s.at>$2")} AS sent_today,
        ${sentTo("new", "s.at>$2")} AS new_today,
        ${heldBecause("$3")} AS held,
        ${fresh === 0 ? "0" : `CASE WHEN ${hadEnough(fresh, 3, "$2")} THEN 1 ELSE 0 END`} AS had_enough
        FROM carrier_standing_suppliers WHERE supplier=$1`,
      values: [supplier, dayAgo, windowStart, ...newDigests],
    },
  ];
};

/** The supplier refused it, so it was not a send. */
export const giveBack = (id: string): readonly Statement[] =>
  ["carrier_standing_sends", "carrier_standing_new"].map((table) => ({
    text: `DELETE FROM ${table} WHERE id=$1`,
    values: [id],
  }));

/** Stop everything once people we know bounced or complained too often. */
const stopWhen = (
  supplier: string,
  kind: Kind,
  now: number,
  limits: FeedbackLimits,
): Statement => ({
  text: `UPDATE carrier_standing_suppliers SET stopped_at=$2,stop_reason=$3
    WHERE supplier=$1 AND stopped_at IS NULL AND ${tooMany(
      kind,
      "proven",
      "$4",
      kind === "bounce" ? limits.bounces : limits.complaints,
    )} RETURNING supplier`,
  values: [supplier, now, kind, now - policy.windowMs],
});

/** How many of these addresses no bounce or complaint has listed yet. */
const unlisted = (digests: readonly string[], offset: number) =>
  digests.length === 0
    ? "0"
    : `(SELECT ${String(digests.length)}-CAST(COUNT(*) AS INTEGER) FROM carrier_standing_suppressed
        WHERE reason<>'supplier' AND address_digest IN (${list(digests.length, offset)}))`;

/**
 * Record one event once: count the addresses it is the first to list, list
 * them, and stop if it is too many. An address counts once however many Emails
 * to it bounce, so nobody can add up events on an address of their own.
 */
export const recordFeedback = (
  event: Readonly<{
    supplier: string;
    id: string;
    kind: Kind;
    digests: readonly string[];
    /** Those of them that count; and of those, the proven ones. */
    counted: readonly string[];
    proven: readonly string[];
    /** New for each attempt; marks that this one found the event unrecorded. */
    attempt: string;
    now: number;
  }>,
): readonly Statement[] => {
  const { supplier, id, kind, now, counted, proven, attempt } = event;
  const expired = now - policy.retentionMs;
  return [
    lock(supplier),
    // A repeated event claims nothing, so it cannot undo a person's release.
    {
      text: `UPDATE carrier_standing_suppliers SET reservation=$2
        WHERE supplier=$1 AND NOT EXISTS(
          SELECT 1 FROM carrier_standing_feedback f WHERE f.supplier=$1 AND f.id=$3)`,
      values: [supplier, attempt, id],
    },
    {
      text: `INSERT INTO carrier_standing_feedback(supplier,id,kind,counted,proven,at)
        SELECT supplier,CAST($3 AS TEXT),CAST($4 AS TEXT),${unlisted(counted, 5)},
          ${unlisted(proven, 5 + counted.length)},CAST($5 AS DOUBLE PRECISION)
        FROM carrier_standing_suppliers WHERE supplier=$1 AND reservation=$2
        RETURNING id`,
      values: [supplier, attempt, id, kind, now, ...counted, ...proven],
    },
    ...event.digests.map((digest): Statement => ({
      text: `INSERT INTO carrier_standing_suppressed(address_digest,reason,since)
          SELECT CAST($1 AS TEXT),CAST($2 AS TEXT),CAST($3 AS DOUBLE PRECISION)
          FROM carrier_standing_suppliers WHERE supplier=$4 AND reservation=$5
          ON CONFLICT(address_digest) DO UPDATE SET reason=excluded.reason
          WHERE excluded.reason='complaint' OR carrier_standing_suppressed.reason='supplier'`,
      values: [digest, kind, now, supplier, attempt],
    })),
    {
      text: `DELETE FROM carrier_standing_sends WHERE supplier=$1 AND at<$2`,
      values: [supplier, expired],
    },
    {
      text: `DELETE FROM carrier_standing_feedback WHERE supplier=$1 AND at<$2`,
      values: [supplier, expired],
    },
    forgetNew(now - dayMs),
    stopWhen(supplier, kind, now, policy.stop),
    {
      text: `SELECT ${heldBecause("$2")} AS held,${reached(policy.alert, "$2")} AS warned
        FROM carrier_standing_suppliers WHERE supplier=$1`,
      values: [supplier, now - policy.windowMs],
    },
  ];
};

export const readStanding = (supplier: string, now: number): Statement => {
  const sent = (whom: Whom) => sentTo(whom, inWindow("s", "$3"));
  return {
    text: `SELECT stopped_at,stop_reason,${heldBecause("$3")} AS held,
      ${reached(policy.alert, "$3")} AS warned,
      ${sentTo("all", "s.at>$2")} AS sent_today,
      ${sentTo("new", "s.at>$2")} AS new_today,
      ${sent("all")} AS sent,
      ${eventsOf("bounce", "all", "$3")} AS bounces,
      ${eventsOf("complaint", "all", "$3")} AS complaints,
      ${sent("proven")} AS proven_sent,
      ${eventsOf("bounce", "proven", "$3")} AS proven_bounces,
      ${eventsOf("complaint", "proven", "$3")} AS proven_complaints
      FROM carrier_standing_suppliers WHERE supplier=$1`,
    values: [supplier, now - dayMs, now - policy.windowMs],
  };
};

const log = (
  entry: Readonly<{
    id: string;
    actor: string;
    action: "release" | "resume";
    subject: string;
    now: number;
  }>,
  changed: string,
  more: readonly Value[] = [],
): Statement => ({
  text: `INSERT INTO carrier_standing_log(id,at,actor,action,subject,changed)
    SELECT CAST($1 AS TEXT),CAST($2 AS DOUBLE PRECISION),CAST($3 AS TEXT),
      CAST($4 AS TEXT),CAST($5 AS TEXT),(${changed}) RETURNING changed`,
  values: [
    entry.id,
    entry.now,
    entry.actor,
    entry.action,
    entry.subject,
    ...more,
  ],
});

/** Take one address off the list, and say who did, changed or not. */
export const releaseAddress = (
  entry: Readonly<{ id: string; actor: string; subject: string; now: number }>,
): readonly Statement[] => [
  log(
    { ...entry, action: "release" },
    "SELECT CAST(COUNT(*) AS INTEGER) FROM carrier_standing_suppressed WHERE address_digest=$5",
  ),
  {
    text: "DELETE FROM carrier_standing_suppressed WHERE address_digest=$1",
    values: [entry.subject],
  },
];

/** Every hold is past the alert limits as well. */
const stoppedOrWarned = (from: string) =>
  `(stopped_at IS NOT NULL OR ${reached(policy.alert, from)} IS NOT NULL)`;

/** End a stop, hold or warning and count afresh, or the old events bring it back at once. */
export const resumeSupplier = (
  entry: Readonly<{ id: string; actor: string; subject: string; now: number }>,
): readonly Statement[] => {
  const windowStart = entry.now - policy.windowMs;
  return [
    lock(entry.subject),
    log(
      { ...entry, action: "resume" },
      `SELECT CAST(COUNT(*) AS INTEGER) FROM carrier_standing_suppliers
        WHERE supplier=$5 AND ${stoppedOrWarned("$6")}`,
      [windowStart],
    ),
    {
      text: `UPDATE carrier_standing_suppliers
        SET stopped_at=NULL,stop_reason=NULL,counted_from=$2
        WHERE supplier=$1 AND ${stoppedOrWarned("$3")}`,
      values: [entry.subject, entry.now, windowStart],
    },
  ];
};

export const readPause: Statement = {
  text: "SELECT code,since,probe_at FROM carrier_standing_pause WHERE id=1",
  values: [],
};
export const endPause: Statement = {
  text: "DELETE FROM carrier_standing_pause WHERE id=1",
  values: [],
};
export const beginPause = (
  code: string,
  now: number,
  probeAt: number,
): Statement => ({
  text: `INSERT INTO carrier_standing_pause(id,code,since,probe_at) VALUES(1,$1,$2,$3)
    ON CONFLICT(id) DO UPDATE SET code=excluded.code,probe_at=excluded.probe_at`,
  values: [code, now, probeAt],
});
/** One of several workers wins the probe; the others wait with their mail. */
export const claimProbe = (now: number, probeAt: number): Statement => ({
  text: "UPDATE carrier_standing_pause SET probe_at=$1 WHERE id=1 AND probe_at<=$2 RETURNING id",
  values: [probeAt, now],
});
export const offerNextNow = (now: number): Statement => ({
  text: "UPDATE carrier_standing_pause SET probe_at=$1 WHERE id=1 AND probe_at>$1",
  values: [now],
});
