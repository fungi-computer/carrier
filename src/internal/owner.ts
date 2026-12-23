import { defineIdFamily } from "@fungi.computer/cairn";
import {
  makeRuntime,
  type WatchdogRuntimeEffect,
  type WatchdogRunningJob,
} from "@fungi.computer/watchdog/effect";
import { WatchdogError } from "@fungi.computer/watchdog";
import * as Effect from "effect/Effect";
import * as Predicate from "effect/Predicate";
import * as Schema from "effect/Schema";
import * as Struct from "effect/Struct";

import {
  CarrierError,
  type Options,
  type ProviderRejection,
  type Receipt,
  type SendEvidence,
  type SendingPause,
  type Submission as CarrierSubmission,
} from "./contracts.js";
import { carrierPolicy } from "./policy.js";
import { recipientKey } from "./recipients.js";
import { CarrierStatusSchema, RejectionClassSchema } from "./receipt-schema.js";

const ids = defineIdFamily({
  family: "carrier",
  version: 1,
  kinds: {
    message: { prefix: "carrier_message" },
    work: { prefix: "carrier_work" },
  },
});
const Address = Schema.Union([
  Schema.NonEmptyString,
  Schema.Struct({ email: Schema.NonEmptyString, name: Schema.String }),
]);
const Submission = Schema.Struct({
  id: Schema.NonEmptyString,
  sendBefore: Schema.optionalKey(Schema.Number.check(Schema.isFinite())),
  from: Address,
  to: Schema.optionalKey(Schema.Array(Address)),
  cc: Schema.optionalKey(Schema.Array(Address)),
  bcc: Schema.optionalKey(Schema.Array(Address)),
  subject: Schema.String,
  html: Schema.optionalKey(Schema.String),
  text: Schema.optionalKey(Schema.String),
  headers: Schema.optionalKey(Schema.Record(Schema.String, Schema.String)),
});
const decodeSubmission = Schema.decodeUnknownSync(Submission, {
  onExcessProperty: "error",
});
const decodeStoredSubmission = Schema.decodeUnknownSync(
  Schema.fromJsonString(Submission),
);
const Row = Schema.Struct({
  id: Schema.String,
  content: Schema.NullOr(Schema.String),
  fingerprint: Schema.String,
  status: CarrierStatusSchema,
  job_id: Schema.String,
  provider_id: Schema.NullOr(Schema.String),
  attempts: Schema.Number,
  retry_at: Schema.NullOr(Schema.Number),
  error_code: Schema.NullOr(Schema.String),
  error_class: Schema.NullOr(RejectionClassSchema),
});
const rowColumns =
  "id,content,fingerprint,status,job_id,provider_id,attempts,retry_at,error_code,error_class";
const decodeRow = Schema.decodeUnknownSync(Row);
const decodeRepairRow = Schema.decodeUnknownSync(
  Schema.Struct({
    ...Row.mapFields(Struct.pick(["id", "job_id", "status", "retry_at"]))
      .fields,
    accepted_at: Schema.Number,
  }),
);
const decodeId = Schema.decodeUnknownSync(Schema.Struct({ id: Schema.String }));
const MessageRow = Schema.Struct({
  id: Schema.String,
  recipient: Schema.String,
  roles: Schema.fromJsonString(
    Schema.Array(Schema.Literals(["to", "cc", "bcc"])),
  ),
});
const decodeMessage = Schema.decodeUnknownSync(MessageRow);
const Evidence = Schema.Union([
  Schema.Struct({
    kind: Schema.Literal("provider_accepted"),
    providerMessageId: Schema.NonEmptyString,
  }),
  Schema.Struct({
    kind: Schema.Literal("provider_rejected"),
    code: Schema.NonEmptyString.check(Schema.isMaxLength(64)),
    class: RejectionClassSchema,
  }),
  Schema.Struct({
    kind: Schema.Literal("outcome_unknown"),
    cause: Schema.optionalKey(Schema.String.check(Schema.isMaxLength(64))),
  }),
]);
const decodePause = Schema.decodeUnknownSync(
  Schema.Struct({
    code: Schema.String,
    since: Schema.Number,
    probe_at: Schema.Number,
  }),
);
const decodeEvidence = Schema.decodeUnknownSync(Evidence);
/** One structured line per failed or refused delivery; never content or addresses. */
const logFailure = (
  fields: Readonly<{
    id: string;
    class: ProviderRejection["class"] | "unknown" | "recipient_cap";
    cause: string;
    status: Receipt["status"];
    attempt?: number;
  }>,
) => {
  console.error("Carrier delivery failed", fields);
};
const unavailable = () => new CarrierError("unavailable");
const sync = <A>(operation: () => A) =>
  Effect.try({ try: operation, catch: unavailable });
const promise = <A>(operation: () => Promise<A>) =>
  Effect.tryPromise({ try: operation, catch: unavailable });

/** One private lifecycle; the public Promise entry only runs these effects. */
export function openOwner(options: Options) {
  const sql = options.storage.sql;
  let watchdog: WatchdogRuntimeEffect;
  let ticking = false;
  // Emails that let an older one go first, once each: an older Email whose
  // source stays unavailable must not hold up the rest.
  const gaveWay = new Set<string>();
  const repairStart = { acceptedAt: -1, id: "" };
  let repairCursor = repairStart;
  const readRow = (id: string) => {
    const row = sql
      .exec(`SELECT ${rowColumns} FROM carrier_emails WHERE id=?`, id)
      .toArray()[0];
    return row === undefined ? undefined : decodeRow(row);
  };
  const readPause = (): SendingPause | null => {
    const raw = sql
      .exec("SELECT code,since,probe_at FROM carrier_pause WHERE id=1")
      .toArray()[0];
    if (raw === undefined) return null;
    const { code, since, probe_at: probeAt } = decodePause(raw);
    return { code, since, probeAt };
  };
  const nextProbeAt = () => options.now() + carrierPolicy.pause.probeIntervalMs;
  const receipt = (id: string): Receipt | undefined => {
    const row = readRow(id);
    if (row === undefined) return undefined;
    const messages = sql
      .exec(
        "SELECT id,recipient,roles FROM carrier_messages WHERE email_id=? ORDER BY position",
        id,
      )
      .toArray()
      .map((raw) => ({
        ...decodeMessage(raw),
        status: "unconfirmed" as const,
      }));
    const result: Receipt = { id, status: row.status, messages };
    if (row.provider_id !== null)
      return { ...result, providerMessageId: row.provider_id };
    const pause = row.status === "queued" ? readPause() : null;
    if (pause !== null)
      return {
        ...result,
        providerRejection: { code: pause.code, class: "paused" },
      };
    if (row.error_code !== null && row.error_class !== null)
      return {
        ...result,
        providerRejection: { code: row.error_code, class: row.error_class },
      };
    return result;
  };
  const enqueue = (id: string, jobId: string) => {
    watchdog.transactional.enqueueAcceptedJob({
      jobId,
      queue: "carrier",
      lane: "email",
      priority: 0,
      payload: { emailId: id },
      state: "queued",
    });
  };
  const finish = (
    id: string,
    status: Receipt["status"],
    providerId: string | null = null,
  ) => {
    gaveWay.delete(id);
    sql.exec(
      "UPDATE carrier_emails SET status=?,provider_id=?,content=NULL,retry_at=NULL,terminal_at=? WHERE id=?",
      status,
      providerId,
      options.now(),
      id,
    );
    // The provider's id stays, so later feedback still finds this Email.
    if (isForgotten(id))
      sql.exec("DELETE FROM carrier_messages WHERE email_id=?", id);
  };
  const isForgotten = (id: string) =>
    sql
      .exec("SELECT 1 FROM carrier_emails WHERE id=? AND forgotten=1", id)
      .toArray().length !== 0;
  /** Call where a dispatched Email would wait for another try. */
  const supersedeForgotten = (id: string) => {
    if (isForgotten(id)) finish(id, "superseded");
  };
  /** The probe was refused for itself; those waiting for the next one move up. */
  const offerNextSoon = () => {
    const pause = readPause();
    if (pause === null) return;
    const probeAt = options.now() + carrierPolicy.pause.refusedProbeIntervalMs;
    sql.exec("UPDATE carrier_pause SET probe_at=?", probeAt);
    sql.exec(
      "UPDATE carrier_emails SET retry_at=? WHERE status='queued' AND retry_at=?",
      probeAt,
      pause.probeAt,
    );
  };
  /** After a pause, jobs that never ran sit ahead of older ones that did. */
  const givesWay = (id: string) => {
    if (gaveWay.has(id)) return false;
    const older = sql
      .exec(
        "SELECT o.id FROM carrier_emails o JOIN carrier_emails e ON (o.accepted_at,o.id)<(e.accepted_at,e.id) WHERE e.id=? AND o.status='queued' AND (o.retry_at IS NULL OR o.retry_at<=?) LIMIT 1",
        id,
        options.now(),
      )
      .toArray();
    if (older.length === 0) return false;
    gaveWay.add(id);
    return true;
  };
  const retryDelay = (attempt: number) =>
    Math.min(
      carrierPolicy.retry.baseDelayMs * 2 ** (attempt - 1),
      carrierPolicy.retry.maxDelayMs,
    );
  const execute = (job: WatchdogRunningJob) =>
    Effect.gen(function* () {
      const row = yield* sync(() => {
        const raw = sql
          .exec(
            `SELECT ${rowColumns} FROM carrier_emails WHERE job_id=?`,
            job.jobId,
          )
          .toArray()[0];
        if (raw === undefined) throw unavailable();
        return decodeRow(raw);
      });
      if (row.status !== "queued") return { kind: "completed" as const };
      const content = row.content;
      if (content === null) return yield* Effect.fail(unavailable());
      const submission = yield* sync(() => decodeStoredSubmission(content));
      if (
        submission.sendBefore !== undefined &&
        submission.sendBefore <= options.now()
      ) {
        yield* sync(() => {
          options.storage.transactionSync(() => {
            finish(row.id, "expired");
          });
        });
        return { kind: "completed" as const };
      }
      // Paused: wait for the next probe with content and attempts intact.
      const held = yield* sync(() =>
        options.storage.transactionSync(() => {
          const pause = readPause();
          if (pause === null || pause.probeAt <= options.now()) return false;
          sql.exec(
            "UPDATE carrier_emails SET retry_at=? WHERE id=? AND status='queued'",
            pause.probeAt,
            row.id,
          );
          return true;
        }),
      );
      if (held) return { kind: "failed" as const };
      // Repair then enqueues both, oldest first.
      if (yield* sync(() => givesWay(row.id)))
        return { kind: "failed" as const };
      const canSend = options.canSend;
      const current =
        canSend === undefined ? true : yield* promise(() => canSend(row.id));
      const eligible = yield* sync(() =>
        options.storage.transactionSync(() => {
          // A shared owner may erase a queued Email while canSend awaits its
          // source. The earlier snapshot cannot authorize a later dispatch.
          if (readRow(row.id)?.status !== "queued") return false;
          if (
            submission.sendBefore !== undefined &&
            submission.sendBefore <= options.now()
          ) {
            finish(row.id, "expired");
            return false;
          }
          if (!current) {
            finish(row.id, "superseded");
            return false;
          }
          // While paused this Email is the probe: the rest wait an interval.
          sql.exec("UPDATE carrier_pause SET probe_at=?", nextProbeAt());
          sql.exec(
            "UPDATE carrier_emails SET status='dispatching' WHERE id=? AND status='queued'",
            row.id,
          );
          return true;
        }),
      );
      if (!eligible) return { kind: "completed" as const };
      // Dispatch intent is committed before the one provider invocation.
      // Any interruption after the marker is ambiguous and cannot authorize a resend.
      const email = Struct.omit(submission, ["id", "sendBefore"]);
      const evidence = yield* promise(async (): Promise<SendEvidence> => {
        try {
          return decodeEvidence(await options.transport(email));
        } catch (cause) {
          // Exception messages may contain email content; retain only the
          // transport failure class as safe evidence for the outcome log.
          return {
            kind: "outcome_unknown",
            cause:
              cause instanceof Error
                ? "transport_exception"
                : "non_error_thrown",
          };
        }
      });
      if (evidence.kind === "provider_accepted") {
        yield* sync(() => {
          options.storage.transactionSync(() => {
            finish(row.id, "provider_accepted", evidence.providerMessageId);
            if (readPause() === null) return;
            sql.exec("DELETE FROM carrier_pause");
            sql.exec(
              "UPDATE carrier_emails SET retry_at=NULL WHERE status='queued'",
            );
          });
        });
        return { kind: "completed" as const };
      }
      if (evidence.kind === "outcome_unknown") {
        yield* sync(() => {
          options.storage.transactionSync(() => {
            finish(row.id, "outcome_unknown");
          });
        });
        logFailure({
          id: row.id,
          class: "unknown",
          cause: evidence.cause ?? "no_provider_answer",
          status: "outcome_unknown",
        });
        return { kind: "outcome_unknown" as const };
      }
      if (evidence.class === "paused") {
        // The account is stopped, not this Email: it keeps its content and its
        // attempts, and waits with the rest for the next probe.
        yield* sync(() => {
          options.storage.transactionSync(() => {
            const probeAt = nextProbeAt();
            sql.exec(
              "INSERT INTO carrier_pause (id,code,since,probe_at) VALUES (1,?,?,?) ON CONFLICT(id) DO UPDATE SET code=excluded.code,probe_at=excluded.probe_at",
              evidence.code,
              options.now(),
              probeAt,
            );
            sql.exec(
              "UPDATE carrier_emails SET status='queued',retry_at=? WHERE id=?",
              probeAt,
              row.id,
            );
            supersedeForgotten(row.id);
          });
        });
        logFailure({
          id: row.id,
          class: "paused",
          cause: evidence.code,
          status: "queued",
        });
        return { kind: "failed" as const };
      }
      if (evidence.class === "held") {
        // Nobody was asked. It keeps its content and attempts, and the others
        // go on. The transport's own log says why; this is no failed delivery.
        yield* sync(() => {
          options.storage.transactionSync(() => {
            sql.exec(
              "UPDATE carrier_emails SET status='queued',error_code=?,error_class=?,retry_at=? WHERE id=?",
              evidence.code,
              evidence.class,
              options.now() + carrierPolicy.held.retryMs,
              row.id,
            );
            supersedeForgotten(row.id);
            offerNextSoon();
          });
        });
        return { kind: "failed" as const };
      }
      // A definite provider refusal: nothing was accepted, so a temporary one
      // may be dispatched again after backoff under this same owner.
      const attempt = row.attempts + 1;
      const retry =
        evidence.class === "temporary" &&
        attempt < carrierPolicy.retry.maxAttempts;
      yield* sync(() => {
        options.storage.transactionSync(() => {
          sql.exec(
            "UPDATE carrier_emails SET attempts=?,error_code=?,error_class=? WHERE id=?",
            attempt,
            evidence.code,
            evidence.class,
            row.id,
          );
          if (retry) {
            sql.exec(
              "UPDATE carrier_emails SET status='queued',retry_at=? WHERE id=?",
              options.now() + retryDelay(attempt),
              row.id,
            );
            supersedeForgotten(row.id);
          } else {
            finish(row.id, "rejected");
            // An edge in front of the provider refused it: nobody was asked.
            if (!evidence.code.startsWith("E_EDGE_")) offerNextSoon();
          }
        });
      });
      logFailure({
        id: row.id,
        class: evidence.class,
        cause: evidence.code,
        status: retry ? "queued" : "rejected",
        attempt,
      });
      // Settling this job lets repair enqueue fresh work once retry_at passes.
      return { kind: retry ? ("failed" as const) : ("completed" as const) };
    }).pipe(Effect.mapError(() => new WatchdogError("execution_failed")));

  const initialize = Effect.gen(function* () {
    yield* sync(() => {
      options.storage.transactionSync(() => {
        sql.exec(
          "CREATE TABLE IF NOT EXISTS carrier_emails (id TEXT PRIMARY KEY,content TEXT,fingerprint TEXT NOT NULL,status TEXT NOT NULL,job_id TEXT NOT NULL UNIQUE,provider_id TEXT,accepted_at INTEGER NOT NULL,attempts INTEGER NOT NULL DEFAULT 0,retry_at INTEGER,error_code TEXT,error_class TEXT) STRICT",
        );
        sql.exec(
          "CREATE INDEX IF NOT EXISTS carrier_emails_waiting ON carrier_emails(accepted_at,id) WHERE status IN ('queued','dispatching')",
        );
        sql.exec("DROP INDEX IF EXISTS carrier_emails_open");
        sql.exec(
          "CREATE TABLE IF NOT EXISTS carrier_pause (id INTEGER PRIMARY KEY CHECK(id=1),code TEXT NOT NULL,since INTEGER NOT NULL,probe_at INTEGER NOT NULL) STRICT",
        );
        const columns = sql.exec("PRAGMA table_info(carrier_emails)").toArray();
        if (!columns.some((column) => column.name === "terminal_at")) {
          sql.exec("ALTER TABLE carrier_emails ADD COLUMN terminal_at INTEGER");
          // Historical settlement time is unknown. Preserve a full window from migration.
          sql.exec(
            "UPDATE carrier_emails SET terminal_at=? WHERE status IN ('provider_accepted','outcome_unknown','rejected','refused','expired','superseded')",
            options.now(),
          );
        }
        if (!columns.some((column) => column.name === "forgotten"))
          sql.exec(
            "ALTER TABLE carrier_emails ADD COLUMN forgotten INTEGER NOT NULL DEFAULT 0",
          );
        sql.exec(
          "CREATE INDEX IF NOT EXISTS carrier_emails_terminal ON carrier_emails(terminal_at,id) WHERE status IN ('provider_accepted','outcome_unknown','rejected','refused','expired','superseded')",
        );
        sql.exec(
          "CREATE TABLE IF NOT EXISTS carrier_messages (id TEXT PRIMARY KEY,email_id TEXT NOT NULL REFERENCES carrier_emails(id),position INTEGER NOT NULL,recipient TEXT NOT NULL,recipient_key TEXT NOT NULL,roles TEXT NOT NULL,UNIQUE(email_id,recipient),UNIQUE(email_id,position)) STRICT",
        );
        sql.exec(
          "CREATE INDEX IF NOT EXISTS carrier_messages_recipient_key ON carrier_messages(recipient_key)",
        );
      });
    });
    watchdog = yield* makeRuntime({
      // One Carrier owns this store for its runtime lifetime. Its tick guard
      // excludes overlapping reconciliation; running claims observed by a new
      // runtime therefore belong to the terminated previous lifetime.
      owner: options.storage,
      isAlive: () => Effect.succeed(false),
      executor: { execute },
      wake: {
        recompute: () =>
          Effect.tryPromise({
            try: options.host.requestWake,
            catch: () => new WatchdogError("wake_unavailable"),
          }),
      },
    }).pipe(Effect.mapError(unavailable));
  });

  const send = (input: CarrierSubmission) =>
    Effect.gen(function* () {
      const submission = yield* Effect.try({
        try: () => {
          const parsed = decodeSubmission(input);
          if (parsed.html === undefined && parsed.text === undefined)
            throw new CarrierError("invalid_input");
          if (
            (parsed.to?.length ?? 0) +
              (parsed.cc?.length ?? 0) +
              (parsed.bcc?.length ?? 0) ===
            0
          )
            throw new CarrierError("invalid_input");
          return parsed;
        },
        catch: () => new CarrierError("invalid_input"),
      });
      const address = (value: Schema.Schema.Type<typeof Address>) =>
        Predicate.isString(value)
          ? value
          : { email: value.email, name: value.name };
      // Stable serialization preserves address spelling and recipient ordering.
      const content = JSON.stringify({
        id: submission.id,
        sendBefore: submission.sendBefore,
        from: address(submission.from),
        to: submission.to?.map(address),
        cc: submission.cc?.map(address),
        bcc: submission.bcc?.map(address),
        subject: submission.subject,
        html: submission.html,
        text: submission.text,
        headers: submission.headers,
      });
      const digest = yield* promise(() =>
        crypto.subtle.digest("SHA-256", new TextEncoder().encode(content)),
      );
      const fingerprint = Array.from(new Uint8Array(digest), (byte) =>
        byte.toString(16).padStart(2, "0"),
      ).join("");
      const { accepted, refused } = yield* Effect.tryPromise({
        try: () =>
          options.host.commit(() =>
            options.storage.transactionSync(() => {
              const prior = readRow(submission.id);
              let refused = false;
              if (prior !== undefined) {
                if (prior.fingerprint !== fingerprint)
                  throw new CarrierError("conflict");
              } else {
                const recipients = new Map<string, ("to" | "cc" | "bcc")[]>();
                for (const role of ["to", "cc", "bcc"] as const) {
                  for (const address of submission[role] ?? []) {
                    const recipient = Predicate.isString(address)
                      ? address
                      : address.email;
                    const roles = recipients.get(recipient) ?? [];
                    if (!roles.includes(role)) roles.push(role);
                    recipients.set(recipient, roles);
                  }
                }
                const acceptedAt = options.now();
                const cap = carrierPolicy.recipientCap;
                // Emails that never reached the provider do not use the cap.
                const outside = options.outsideRecipientCap ?? (() => false);
                const capped =
                  !outside(submission.id) &&
                  [...recipients.keys()].some(
                    (recipient) =>
                      sql
                        .exec(
                          "SELECT DISTINCT e.id AS id FROM carrier_messages m JOIN carrier_emails e ON e.id=m.email_id WHERE m.recipient_key=? AND e.accepted_at>? AND e.status IN ('queued','dispatching','provider_accepted','outcome_unknown')",
                          recipientKey(recipient),
                          acceptedAt - cap.windowMs,
                        )
                        .toArray()
                        .filter((row) => !outside(decodeId(row).id)).length >=
                      cap.messages,
                  );
                // A refusal is durable: replaying this ID cannot bypass the cap.
                // Its unused job identity only satisfies the row's key.
                const jobId = ids.work.generate();
                sql.exec(
                  "INSERT INTO carrier_emails (id,content,fingerprint,status,job_id,accepted_at,terminal_at) VALUES (?,?,?,?,?,?,?)",
                  submission.id,
                  capped ? null : content,
                  fingerprint,
                  capped ? "refused" : "queued",
                  jobId,
                  acceptedAt,
                  capped ? acceptedAt : null,
                );
                let position = 0;
                for (const [recipient, roles] of recipients) {
                  sql.exec(
                    "INSERT INTO carrier_messages (id,email_id,position,recipient,recipient_key,roles) VALUES (?,?,?,?,?,?)",
                    ids.message.generate(),
                    submission.id,
                    position++,
                    recipient,
                    recipientKey(recipient),
                    JSON.stringify(roles),
                  );
                }
                if (capped) refused = true;
                else enqueue(submission.id, jobId);
              }
              const accepted = receipt(submission.id);
              if (accepted === undefined) throw unavailable();
              // Only the first refusal logs; a replay returns the same receipt.
              return { accepted, refused };
            }),
          ),
        catch: (error) =>
          error instanceof CarrierError ? error : unavailable(),
      });
      if (refused)
        logFailure({
          id: submission.id,
          class: "recipient_cap",
          cause: "recipient_cap_reached",
          status: "refused",
        });
      return accepted;
    });

  const forget = (id: string) =>
    promise(() =>
      options.host.commit(() => {
        options.storage.transactionSync(() => {
          const status = readRow(id)?.status;
          if (status === undefined) return;
          sql.exec("UPDATE carrier_emails SET forgotten=1 WHERE id=?", id);
          if (status === "queued") finish(id, "superseded");
          // One being handed over needs its recipients until that ends.
          else if (status !== "dispatching")
            sql.exec("DELETE FROM carrier_messages WHERE email_id=?", id);
        });
      }),
    );

  const repair = Effect.gen(function* () {
    const rows = yield* sync(() =>
      sql
        .exec(
          "SELECT id,job_id,status,retry_at,accepted_at FROM carrier_emails WHERE status IN ('queued','dispatching') AND (accepted_at,id)>(?,?) ORDER BY accepted_at,id LIMIT 64",
          repairCursor.acceptedAt,
          repairCursor.id,
        )
        .toArray()
        .map((row) => decodeRepairRow(row)),
    );
    for (const row of rows) {
      const work = yield* watchdog
        .read(row.job_id)
        .pipe(Effect.mapError(unavailable));
      if (work.status !== "found") return yield* Effect.fail(unavailable());
      if (work.job.state !== "settled") continue;
      // A temporary provider rejection waits for its backoff on the same wake.
      if (row.retry_at !== null && row.retry_at > options.now()) continue;
      const interrupted = yield* promise(() =>
        options.host.commit(() =>
          options.storage.transactionSync(() => {
            const current = readRow(row.id);
            if (current === undefined) return false;
            if (current.job_id !== row.job_id || current.status !== row.status)
              return false;
            if (row.status === "dispatching") {
              finish(row.id, "outcome_unknown");
              return true;
            }
            const jobId = ids.work.generate();
            sql.exec(
              "UPDATE carrier_emails SET job_id=? WHERE id=? AND job_id=? AND status='queued'",
              jobId,
              row.id,
              row.job_id,
            );
            enqueue(row.id, jobId);
            return false;
          }),
        ),
      );
      if (interrupted)
        logFailure({
          id: row.id,
          class: "unknown",
          cause: "interrupted_dispatch",
          status: "outcome_unknown",
        });
    }
    const last = rows.at(-1);
    repairCursor =
      rows.length === 64 && last !== undefined
        ? { acceptedAt: last.accepted_at, id: last.id }
        : repairStart;
  });
  const prune = sync(() => {
    options.storage.transactionSync(() => {
      const expired = sql
        .exec(
          "SELECT id FROM carrier_emails WHERE status IN ('provider_accepted','outcome_unknown','rejected','refused','expired','superseded') AND terminal_at<? ORDER BY terminal_at,id LIMIT 64",
          options.now() - carrierPolicy.terminalRetentionMs,
        )
        .toArray()
        .map(
          (row) =>
            Schema.decodeUnknownSync(Schema.Struct({ id: Schema.String }))(row)
              .id,
        );
      if (expired.length === 0) return;
      const placeholders = expired.map(() => "?").join(",");
      sql.exec(
        `DELETE FROM carrier_messages WHERE email_id IN (${placeholders})`,
        ...expired,
      );
      sql.exec(
        `DELETE FROM carrier_emails WHERE id IN (${placeholders})`,
        ...expired,
      );
    });
  });
  const nextRetentionAt = sync(() => {
    const row = sql
      .exec(
        "SELECT terminal_at FROM carrier_emails WHERE status IN ('provider_accepted','outcome_unknown','rejected','refused','expired','superseded') AND terminal_at IS NOT NULL ORDER BY terminal_at,id LIMIT 1",
      )
      .toArray()[0];
    return row === undefined
      ? null
      : Schema.decodeUnknownSync(Schema.Struct({ terminal_at: Schema.Number }))(
          row,
        ).terminal_at +
          carrierPolicy.terminalRetentionMs +
          1;
  });
  const tick = Effect.suspend(() => {
    if (ticking) return Effect.void;
    ticking = true;
    return watchdog.tick().pipe(
      Effect.mapError(unavailable),
      Effect.andThen(repair),
      Effect.andThen(prune),
      Effect.asVoid,
      Effect.ensuring(
        Effect.sync(() => {
          ticking = false;
        }),
      ),
    );
  });
  return {
    initialize,
    send,
    forget,
    tick,
    nextRetentionAt,
    sendingPause: sync(readPause),
    get: (id: string) => sync(() => receipt(id)),
    hasPendingWork: Effect.gen(function* () {
      const domainPending = yield* sync(
        () =>
          sql
            .exec(
              "SELECT 1 FROM carrier_emails WHERE status IN ('queued','dispatching') LIMIT 1",
            )
            .toArray().length !== 0,
      );
      return (
        domainPending ||
        (yield* watchdog
          .wakeState(options.now())
          .pipe(Effect.mapError(unavailable))).pending
      );
    }),
  };
}
