import * as Schema from "effect/Schema";

/** Carrier's aggregate dispatch states at both storage and read boundaries. */
export const CarrierStatusSchema = Schema.Literals([
  "queued",
  "dispatching",
  "provider_accepted",
  "outcome_unknown",
  "rejected",
  "refused",
  "expired",
  "superseded",
]);

/**
 * Whether a refusal is final, worth retrying, a stop on the account, or
 * Carrier's own decision to keep the Email back for now.
 */
export const RejectionClassSchema = Schema.Literals([
  "permanent",
  "temporary",
  "paused",
  "held",
]);
