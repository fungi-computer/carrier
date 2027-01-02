import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import type { PostEnvelope, PostRegistryRoute, PostRow } from "../post.js";
import {
  PostDeliveryResultSchema,
  PostError,
  type PostDeliveryResult,
} from "./post-contract.js";

export type DeliveryEvidence = Readonly<{
  result: PostDeliveryResult | "unavailable";
  envelope: PostEnvelope | undefined;
  failure?: unknown;
  /** The receiver is still at work under its lease: slow, not failed. */
  running?: true;
}>;

export type Answer =
  | Readonly<{ ok: true; value: PostDeliveryResult }>
  | Readonly<{ ok: false; cause: unknown }>;

/**
 * The attempts one host has under way, by Post key. A try that finds one joins
 * it instead of delivering again. They end with their host.
 */
export type PostAttempts = Map<
  string,
  { until: number; readonly answer: Promise<Answer> }
>;

async function joinAttempt(
  input: Readonly<{
    key: string;
    attempts: PostAttempts;
    leaseMs: number;
    now: () => number;
    signal: AbortSignal;
    deliver: () => Promise<PostDeliveryResult>;
  }>,
): Promise<PostDeliveryResult> {
  const { key, attempts, now, signal } = input;
  let current = attempts.get(key);
  if (current === undefined || current.until <= now()) {
    const started = {
      until: now() + input.leaseMs,
      answer: input.deliver().then(
        (value): Answer => {
          started.until = Number.POSITIVE_INFINITY;
          return { ok: true, value };
        },
        (cause: unknown): Answer => {
          started.until = Number.POSITIVE_INFINITY;
          return { ok: false, cause };
        },
      ),
    };
    current = started;
    attempts.set(key, current);
  }
  const answer = await current.answer;
  // An answer nobody waited for any more is kept, however long, for the next try.
  if (!signal.aborted && attempts.get(key) === current) attempts.delete(key);
  if (!answer.ok) throw answer.cause;
  return answer.value;
}

/** The settlement a delivery attempt resolves to; internal to the Post backends. */
export type PostDisposition =
  | Readonly<{ state: "dead"; reason: "refused" | "exhausted" | "expired" }>
  | Readonly<{ state: "pending"; notBefore?: number }>
  | Readonly<{ state: "delivered"; cursor?: number }>
  | Readonly<{ state: "keep" }>;

/** Shared preparation, bounded receiver I/O and response decoding for every Post backend. */
export async function deliverPost(
  input: Readonly<{
    attempt: Extract<PostRow, { state: "pending" }>;
    signal?: AbortSignal | undefined;
    route: PostRegistryRoute;
    savePrepared: (envelope: PostEnvelope) => void | Promise<void>;
    /** Where the host keeps the attempts of routes that set `attemptLeaseMs`. */
    held?: Readonly<{ attempts: PostAttempts; now: () => number }>;
  }>,
): Promise<DeliveryEvidence> {
  const { attempt, route, held } = input;
  const { key } = attempt.envelope;
  let envelope = attempt.delivery;
  let rawResult: unknown;
  try {
    rawResult = await Effect.runPromise(
      Effect.tryPromise({
        try: async (signal) => {
          signal.throwIfAborted();
          if (envelope === undefined) {
            envelope =
              route.prepareEnvelope === undefined
                ? route.parseDelivery(attempt.envelope)
                : await route.prepareEnvelope(attempt.envelope, signal);
            signal.throwIfAborted();
            if (route.prepareEnvelope !== undefined)
              await input.savePrepared(envelope);
          } else envelope = route.parseDelivery(envelope);
          signal.throwIfAborted();
          const fact = envelope;
          const deliver = async () =>
            route.namespace.getByName(route.nameOf(fact)).deliver(fact);
          return route.attemptLeaseMs === undefined || held === undefined
            ? deliver()
            : joinAttempt({
                ...held,
                key,
                leaseMs: route.attemptLeaseMs,
                signal,
                deliver,
              });
        },
        catch: (cause) => cause,
      }).pipe(Effect.timeout("10 seconds")),
      { signal: input.signal },
    );
  } catch (failure) {
    const until = held?.attempts.get(key)?.until;
    return held !== undefined && until !== undefined && until > held.now()
      ? { result: "unavailable", envelope, failure, running: true }
      : { result: "unavailable", envelope, failure };
  }
  const decoded = Schema.decodeUnknownResult(PostDeliveryResultSchema)(
    rawResult,
  );
  if (decoded._tag === "Failure")
    return { result: "unavailable", envelope, failure: decoded.failure };
  return { result: decoded.success, envelope };
}

/** One settlement decision, shared by native storage adapters. */
export function postDisposition(
  evidence: DeliveryEvidence,
  route: PostRegistryRoute,
  attempts: number,
  maxAttempts: number,
  options: Readonly<{
    deadlineExpired?: boolean;
    retryUntilDeadline?: boolean;
  }> = {},
): PostDisposition {
  const { result, envelope } = evidence;
  if (result === "unavailable" && options.deadlineExpired === true)
    return { state: "dead", reason: "expired" };
  if (result === "unavailable")
    return !options.retryUntilDeadline && attempts >= maxAttempts
      ? ({ state: "dead", reason: "exhausted" } as const)
      : ({ state: "pending" } as const);
  if (envelope === undefined) throw new PostError("missing delivered fact");
  if (result === "refused")
    return { state: "dead", reason: "refused" } as const;
  if (result === "accepted" || result === "duplicate") {
    return route.recordCursor !== undefined
      ? ({ state: "keep" } as const)
      : ({ state: "delivered" } as const);
  }
  if (result.status === "retry") {
    if (options.deadlineExpired === true)
      return { state: "dead", reason: "expired" };
    if (!options.retryUntilDeadline && attempts >= maxAttempts)
      return { state: "dead", reason: "exhausted" };
    return { state: "pending", notBefore: result.notBefore };
  }
  if (result.status === "refused")
    return { state: "dead", reason: "refused" } as const;
  if ("cursor" in result)
    return { state: "delivered", cursor: result.cursor } as const;
  return route.recordCursor !== undefined
    ? ({ state: "keep" } as const)
    : ({ state: "delivered" } as const);
}

/** Durable provider/domain receipt data, separate from the staged event. */
export function deliveryReceipt(
  evidence: DeliveryEvidence,
): Schema.Json | undefined {
  const result = evidence.result;
  if (
    result === "accepted" ||
    result === "duplicate" ||
    result === "refused" ||
    result === "unavailable"
  )
    return undefined;
  return "receipt" in result ? result.receipt : undefined;
}
