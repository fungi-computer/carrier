import * as Effect from "effect/Effect";
import * as Cause from "effect/Cause";
import * as Exit from "effect/Exit";
import * as Option from "effect/Option";

import { openOwner } from "./internal/owner.js";
import type {
  Options,
  Receipt,
  SendingPause,
  Submission,
} from "./internal/contracts.js";
import { CarrierError } from "./internal/contracts.js";

export { CarrierError } from "./internal/contracts.js";
export { refuseReservedRecipients } from "./internal/recipients.js";
export { CarrierStatusSchema } from "./internal/receipt-schema.js";
export type {
  Address,
  Email,
  Host,
  Message,
  Options,
  ProviderRejection,
  Receipt,
  SendEvidence,
  SendingPause,
  Submission,
} from "./internal/contracts.js";

/** Durable email submission and its host-driven recovery door. */
export type Carrier = Readonly<{
  /** Commit an Email and its recipient Messages durably; identical IDs replay the receipt. */
  send: (submission: Submission) => Promise<Receipt>;
  /** Read dispatch evidence, or undefined when this owner has no such submission. */
  get: (id: string) => Promise<Receipt | undefined>;
  /**
   * Delete this Email's recipients. A queued Email is superseded first; one
   * being handed to the provider loses them when that ends and is not retried.
   * The rest of the receipt stays, `providerMessageId` included. Unknown IDs are
   * ignored.
   */
  forget: (id: string) => Promise<void>;
  /** Run one bounded dispatch/recovery step from the runtime's durable wake. */
  tick: () => Promise<void>;
  /** Report whether the runtime must retain a recovery wake. */
  hasPendingWork: () => Promise<boolean>;
  /** Earliest terminal-receipt expiry; hosts retain a wake even without pending dispatch. */
  nextRetentionAt: () => Promise<number | null>;
  /** The provider's stop on this account, or null while it accepts Emails. */
  sendingPause: () => Promise<SendingPause | null>;
}>;

const run = <A>(operation: Effect.Effect<A, CarrierError>): Promise<A> =>
  Effect.runPromiseExit(operation).then((exit) => {
    if (Exit.isSuccess(exit)) return exit.value;
    throw Option.getOrElse(
      Cause.findErrorOption(exit.cause),
      () => new CarrierError("unavailable"),
    );
  });

/**
 * Construct exactly one owner per store/runtime lifetime. A replacement may be
 * opened only after its predecessor has stopped; simultaneous owners of the
 * same store are unsupported. Native adapters supply their runtime ownership.
 */
export async function createCarrier(options: Options): Promise<Carrier> {
  const owner = openOwner(options);
  await run(owner.initialize);
  return {
    send: (submission) => run(owner.send(submission)),
    get: (id) => run(owner.get(id)),
    forget: (id) => run(owner.forget(id)),
    tick: () => run(owner.tick),
    hasPendingWork: () => run(owner.hasPendingWork),
    nextRetentionAt: () => run(owner.nextRetentionAt),
    sendingPause: () => run(owner.sendingPause),
  };
}
