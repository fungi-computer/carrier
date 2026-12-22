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

/** Whether a provider refusal is final, worth retrying, or a stop on the account. */
export const RejectionClassSchema = Schema.Literals([
  "permanent",
  "temporary",
  "paused",
]);
