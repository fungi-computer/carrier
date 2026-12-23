import { defineIdFamily } from "@fungi.computer/cairn";
import * as Schema from "effect/Schema";

import type {
  Email,
  Options,
  ProviderRejection,
  SendEvidence,
} from "./contracts.js";
import { carrierPolicy } from "./policy.js";
import type { Row, Statement } from "./post-sql.js";
import {
  recipientKey,
  recipientsOf,
  refuseReservedRecipients,
} from "./recipients.js";
import {
  beginPause,
  claimProbe,
  endPause,
  giveBack,
  offerNextNow,
  readPause,
  readStanding,
  readSuppressed,
  recordFeedback,
  releaseAddress,
  reserve,
  resumeSupplier,
  suppressOne,
  type StandingSql,
} from "./standing-sql.js";

const policy = carrierPolicy.standing;
const ids = defineIdFamily({
  family: "carrier-standing",
  version: 1,
  kinds: {
    send: { prefix: "carrier_send" },
    entry: { prefix: "carrier_standing_entry" },
  },
});

/** A hard bounce or a spam complaint, in no supplier's own words. */
export type EmailFeedback = Readonly<{
  /** Names the supplier the counts and the stop belong to. */
  supplier: string;
  /** The supplier's own event identity; a repeated one changes nothing. */
  id: string;
  kind: "bounce" | "complaint";
  /** False when the supplier only refused an address it had already listed. */
  counts: boolean;
  recipients: readonly string[];
}>;

/** Why Carrier no longer writes to an address. `supplier`: on the supplier's own list. */
export type SuppressionReason = "bounce" | "complaint" | "supplier";

/** Set below what the supplier allows, so its own limit is never reached. */
export type SendingLimits = Readonly<{
  /** Recipients in any 24 hours. */
  perDay: number;
  /** Recipients per second. */
  perSecond: number;
}>;

/**
 * Recipients in the last seven days, or since the last resume, and how many
 * different addresses bounced or complained for the first time.
 */
export type StandingCounts = Readonly<{
  sent: number;
  bounces: number;
  complaints: number;
}>;

/** What a supplier would hold against the account, and what we do about it. */
export type SupplierStanding = StandingCounts &
  Readonly<{
    /** All mail waits, since then and for that reason, until a person resumes. */
    stopped: Readonly<{
      reason: "bounce" | "complaint";
      since: number;
    }> | null;
    /** Mail to addresses that are not proven waits, for that reason. */
    held: "bounce" | "complaint" | null;
    /** Enough of these for a person to look; nothing waits for this alone. */
    warned: "bounce" | "complaint" | null;
    /** Recipients in the last 24 hours, and those of them who were new. */
    sentToday: number;
    newToday: number;
    /** The same counts over proven addresses alone; they decide a stop. */
    proven: StandingCounts;
  }>;

/** The supplier a guard stands in front of. */
export type GuardedSupplier = Readonly<{
  name: string;
  limits?: SendingLimits;
}>;

/** Whether mail to a new address goes out, or why it waits. */
export type NewAddresses = "open" | "held" | "limit";

/** Remembers that the supplier refuses every Email, across independent senders. */
export type StandingPause = Readonly<{
  /** Null while mail goes out; otherwise whether one may be tried now. */
  read: () => Promise<Readonly<{ code: string; probeDue: boolean }> | null>;
  /** Whether the caller may offer the supplier one Email now. */
  admit: () => Promise<boolean>;
  /** Remember what an answer says about the account. */
  observe: (evidence: SendEvidence) => Promise<void>;
  /** An admitted Email told us nothing about the account; the next may go now. */
  passOn: () => Promise<void>;
}>;

/** Everything that keeps an account welcome at its email supplier. */
export type EmailStanding = Readonly<{
  /**
   * Put this standing in front of a transport. A suppressed recipient is
   * refused whichever supplier is used. With `limits`, sends to `supplier` also
   * take turns. When too many bounce or complain, mail to addresses that are
   * not `proven` waits; when too many proven ones do, all mail waits. `limits`
   * need the `proven` option.
   */
  guard: (
    transport: Options["transport"],
    supplier: GuardedSupplier,
  ) => Options["transport"];
  /**
   * Record a hard bounce or complaint once, and count each address once.
   * `warned` while a person should look, `held` while mail to new addresses
   * waits because of such events, `stopped` when this one stopped all mail.
   */
  record: (feedback: EmailFeedback) => Promise<
    Readonly<{
      recorded: boolean;
      warned: boolean;
      held: boolean;
      stopped: boolean;
    }>
  >;
  /**
   * Whether mail to a new address goes out now. Tell everybody the same, or the
   * answer shows whose address is proven.
   */
  newAddresses: (supplier: GuardedSupplier) => Promise<NewAddresses>;
  /** Why this address is refused, or null when it is not. */
  suppression: (address: string) => Promise<SuppressionReason | null>;
  /** Write to this address again. Logged with `actor`; false when it was not listed. */
  release: (address: string, actor: string) => Promise<boolean>;
  /** The counts, hold and stop of one supplier, for an operator or an alert. */
  status: (supplier: string) => Promise<SupplierStanding>;
  /** End a stop, hold or warning and count afresh. Logged; false when there was none. */
  resume: (supplier: string, actor: string) => Promise<boolean>;
  pause: StandingPause;
}>;

const Reason = Schema.NullOr(Schema.Literals(["bounce", "complaint"]));
const Turn = Schema.Struct({
  reservation: Schema.NullOr(Schema.String),
  next_slot_at: Schema.Number,
  stopped_at: Schema.NullOr(Schema.Number),
  held: Reason,
  sent_today: Schema.Number,
  new_today: Schema.Number,
  had_enough: Schema.Number,
});
const decodeTurn = Schema.decodeUnknownSync(Turn);
const Standing = Schema.Struct({
  stopped_at: Schema.NullOr(Schema.Number),
  stop_reason: Reason,
  held: Reason,
  warned: Reason,
  sent_today: Schema.Number,
  new_today: Schema.Number,
  sent: Schema.Number,
  bounces: Schema.Number,
  complaints: Schema.Number,
  proven_sent: Schema.Number,
  proven_bounces: Schema.Number,
  proven_complaints: Schema.Number,
});
const decodeStanding = Schema.decodeUnknownSync(Standing);
const decodeReached = Schema.decodeUnknownSync(
  Schema.Struct({ held: Reason, warned: Reason }),
);
const decodeReason = Schema.decodeUnknownSync(
  Schema.Struct({
    reason: Schema.Literals(["bounce", "complaint", "supplier"]),
  }),
);
const decodePause = Schema.decodeUnknownSync(
  Schema.Struct({ code: Schema.String, probe_at: Schema.Number }),
);
const decodeChanged = Schema.decodeUnknownSync(
  Schema.Struct({ changed: Schema.Number }),
);
const isLimits = Schema.is(
  Schema.Struct({
    // New addresses get a part of it, so one a day cannot be shared out.
    perDay: Schema.Int.check(Schema.isGreaterThan(1)),
    perSecond: Schema.Number.check(
      Schema.isGreaterThan(0),
      Schema.isLessThanOrEqualTo(1_000),
    ),
  }),
);

/** An address is kept only as this digest. */
async function digestOf(address: string) {
  const digest = await crypto.subtle.digest(
    "SHA-256",
    new TextEncoder().encode(recipientKey(address)),
  );
  return Array.from(new Uint8Array(digest), (byte) =>
    byte.toString(16).padStart(2, "0"),
  ).join("");
}

const refusal = (
  code: string,
  rejection: ProviderRejection["class"],
): SendEvidence => ({ kind: "provider_rejected", code, class: rejection });

const reportFailure = (what: string, cause: unknown) => {
  // Database messages can quote an address; the class is enough to act on.
  console.error("Carrier standing storage failed", {
    what,
    cause: cause instanceof Error ? cause.name : "non_error_thrown",
  });
};

/** Construction inputs shared by the three databases. */
export type StandingOptions = Readonly<{
  /**
   * True only when mail to this address (trimmed, in lower case) demonstrably
   * worked: its owner used a code or link from it. That a supplier accepted
   * mail for it proves nothing. Anybody can name an address, so mail to the
   * others is what a hold keeps back. Needed with `limits`.
   */
  proven?: (address: string) => Promise<boolean>;
  /** Defaults to `Date.now`. */
  now?: () => number;
  /** Wait for a turn under the per-second limit; tests pass their own. */
  sleep?: (ms: number) => Promise<void>;
}>;

export function openStanding(
  sql: StandingSql,
  options: StandingOptions,
): EmailStanding {
  const now = options.now ?? Date.now;
  const sleep =
    options.sleep ??
    ((ms: number) =>
      new Promise<void>((resolve) => {
        setTimeout(resolve, ms);
      }));
  const one = async (statement: Statement): Promise<readonly Row[]> =>
    (await sql([statement]))[0] ?? [];
  const isSuppressed = async (digests: readonly string[]) =>
    (await one(readSuppressed(digests))).length > 0;

  /** The digests of those addresses whose owners have proven them. */
  const provenAmong = async (
    addresses: readonly string[],
    digests: readonly string[],
  ) => {
    const { proven } = options;
    if (proven === undefined) return [];
    const answers = await Promise.all(addresses.map((one) => proven(one)));
    return digests.filter((_, at) => answers[at] === true);
  };
  const newPerDay = (limits: SendingLimits) =>
    Math.floor(limits.perDay * policy.newAddressShare);

  type Admission =
    | Readonly<{ kind: "admitted"; id?: string; waitMs: number }>
    | Readonly<{ kind: "refused"; evidence: SendEvidence }>;
  const refuse = (evidence: SendEvidence): Admission => ({
    kind: "refused",
    evidence,
  });
  const suppressed = refuse(refusal("E_RECIPIENT_SUPPRESSED", "permanent"));

  const admit = async (
    addresses: readonly string[],
    digests: readonly string[],
    supplier: string,
    limits: SendingLimits | undefined,
  ): Promise<Admission> => {
    if (limits === undefined)
      return (await isSuppressed(digests))
        ? suppressed
        : { kind: "admitted", waitMs: 0 };
    const recipients = digests.length;
    const proven = new Set(await provenAmong(addresses, digests));
    const newDigests = digests.filter((digest) => !proven.has(digest));
    const fresh = newDigests.length;
    const newLimit = newPerDay(limits);
    if (recipients > limits.perDay || fresh > newLimit)
      return refuse(refusal("E_TOO_MANY_RECIPIENTS", "permanent"));
    const id = ids.send.generate();
    const at = now();
    const spacingMs = Math.ceil((recipients * 1_000) / limits.perSecond);
    const results = await sql(
      reserve({
        id,
        supplier,
        digests,
        newDigests,
        now: at,
        spacingMs,
        perDay: limits.perDay,
        newPerDay: newLimit,
      }),
    );
    if ((results[1] ?? []).length > 0) return suppressed;
    const turn = decodeTurn(results.at(-1)?.[0]);
    if (turn.reservation === id)
      return {
        kind: "admitted",
        id,
        waitMs: Math.max(0, turn.next_slot_at - spacingMs - at),
      };
    if (turn.stopped_at !== null)
      return refuse(refusal("E_SENDING_STOPPED", "paused"));
    if (turn.sent_today + recipients > limits.perDay)
      return refuse(refusal("E_DAILY_LIMIT_EXCEEDED", "paused"));
    if (fresh > 0 && turn.held !== null)
      return refuse(refusal("E_NEW_ADDRESS_HELD", "held"));
    if (fresh > 0 && turn.new_today + fresh > newLimit)
      return refuse(refusal("E_NEW_ADDRESS_LIMIT", "held"));
    // Nobody is told apart from any other wait: it would show who is known.
    if (turn.had_enough > 0)
      return refuse(refusal("E_NEW_ADDRESS_REPEATED", "held"));
    return refuse(refusal("E_SENDING_PACED", "held"));
  };

  /** What the answer teaches; the answer itself never depends on it. */
  const settle = async (
    evidence: SendEvidence,
    id: string | undefined,
    digests: readonly string[],
  ) => {
    if (evidence.kind !== "provider_rejected") return;
    const learned: Statement[] = [];
    if (id !== undefined) learned.push(...giveBack(id));
    const [only, ...others] = digests;
    if (
      evidence.code === "E_RECIPIENT_SUPPRESSED" &&
      only !== undefined &&
      others.length === 0
    )
      learned.push(suppressOne(only, "supplier", now()));
    if (learned.length === 0) return;
    try {
      await sql(learned);
    } catch (cause) {
      reportFailure("settle", cause);
    }
  };

  const guard: EmailStanding["guard"] = (transport, supplier) => {
    if (supplier.limits !== undefined && !isLimits(supplier.limits))
      throw new Error(
        "Email sending limits must be a whole daily number of at least two and a per-second number above zero",
      );
    if (supplier.limits !== undefined && options.proven === undefined)
      throw new Error(
        "Email sending limits need `proven`, to tell known addresses from new ones",
      );
    return refuseReservedRecipients(async (email: Email) => {
      let digests: readonly string[];
      let admission: Admission;
      try {
        const addresses = recipientsOf(email);
        digests = await Promise.all(addresses.map(digestOf));
        admission = await admit(
          addresses,
          digests,
          supplier.name,
          supplier.limits,
        );
      } catch (cause) {
        // Without the list nobody can say this address may be written to.
        reportFailure("admit", cause);
        return refusal("E_STANDING_UNAVAILABLE", "paused");
      }
      if (admission.kind === "refused") return admission.evidence;
      if (admission.waitMs > 0) await sleep(admission.waitMs);
      const evidence = await transport(email);
      await settle(evidence, admission.id, digests);
      return evidence;
    });
  };

  const pause: StandingPause = {
    read: async () => {
      const row = (await one(readPause))[0];
      if (row === undefined) return null;
      const held = decodePause(row);
      return { code: held.code, probeDue: held.probe_at <= now() };
    },
    passOn: async () => {
      await one(offerNextNow(now()));
    },
    admit: async () => {
      const held = await pause.read();
      if (held === null) return true;
      if (!held.probeDue) return false;
      const at = now();
      return (
        (await one(claimProbe(at, at + policy.probeIntervalMs))).length === 1
      );
    },
    observe: async (evidence) => {
      try {
        if (evidence.kind === "provider_accepted") await one(endPause);
        else if (evidence.kind === "outcome_unknown") return;
        else if (evidence.class === "paused")
          await one(
            beginPause(evidence.code, now(), now() + policy.probeIntervalMs),
          );
        else if (
          evidence.class === "held" ||
          (evidence.class === "permanent" &&
            // An edge refused it without asking the supplier.
            !evidence.code.startsWith("E_EDGE_"))
        )
          // This Email said nothing about the account: we kept it back, or it
          // was refused for good, so each bad one costs a single offer.
          await pause.passOn();
      } catch (cause) {
        // The supplier has answered; losing this note must not resend its mail.
        reportFailure("pause", cause);
      }
    },
  };

  const status = async (supplier: string): Promise<SupplierStanding> => {
    const row = (await one(readStanding(supplier, now())))[0];
    const nothing = { sent: 0, bounces: 0, complaints: 0 };
    if (row === undefined)
      return {
        ...nothing,
        stopped: null,
        held: null,
        warned: null,
        sentToday: 0,
        newToday: 0,
        proven: nothing,
      };
    const found = decodeStanding(row);
    return {
      stopped:
        found.stopped_at === null || found.stop_reason === null
          ? null
          : { reason: found.stop_reason, since: found.stopped_at },
      held: found.held,
      warned: found.warned,
      sentToday: found.sent_today,
      newToday: found.new_today,
      sent: found.sent,
      bounces: found.bounces,
      complaints: found.complaints,
      proven: {
        sent: found.proven_sent,
        bounces: found.proven_bounces,
        complaints: found.proven_complaints,
      },
    };
  };

  return {
    guard,
    pause,
    record: async (feedback) => {
      const addresses = [...new Set(feedback.recipients.map(recipientKey))];
      const digests = await Promise.all(addresses.map(digestOf));
      const results = await sql(
        recordFeedback({
          supplier: feedback.supplier,
          id: feedback.id,
          kind: feedback.kind,
          digests,
          counted: feedback.counts ? digests : [],
          proven: feedback.counts ? await provenAmong(addresses, digests) : [],
          attempt: ids.entry.generate(),
          now: now(),
        }),
      );
      const reached = decodeReached(results.at(-1)?.[0]);
      return {
        recorded: (results[2] ?? []).length > 0,
        stopped: (results.at(-2) ?? []).length > 0,
        held: reached.held !== null,
        warned: reached.warned !== null,
      };
    },
    suppression: async (address) => {
      const row = (await one(readSuppressed([await digestOf(address)])))[0];
      return row === undefined ? null : decodeReason(row).reason;
    },
    release: async (address, actor) => {
      const results = await sql(
        releaseAddress({
          id: ids.entry.generate(),
          actor,
          subject: await digestOf(address),
          now: now(),
        }),
      );
      return decodeChanged(results[0]?.[0]).changed > 0;
    },
    resume: async (supplier, actor) => {
      const results = await sql(
        resumeSupplier({
          id: ids.entry.generate(),
          actor,
          subject: supplier,
          now: now(),
        }),
      );
      return decodeChanged(results[1]?.[0]).changed > 0;
    },
    status,
    newAddresses: async ({ name, limits }) => {
      if (limits === undefined) return "open";
      const { held, newToday } = await status(name);
      if (held !== null) return "held";
      return newToday < newPerDay(limits) ? "open" : "limit";
    },
  };
}
