/** Bounces or complaints are too many once both numbers are reached. */
export type FeedbackLimit = Readonly<{ count: number; share: number }>;
export type FeedbackLimits = Readonly<{
  bounces: FeedbackLimit;
  complaints: FeedbackLimit;
}>;

/** Carrier's tunable delivery numbers. Every value here is policy, not provider law. */
/**
 * Launch defaults; decision pending. See
 * wiki/3-resources/decisions/adr-fungi-launch-live-email.md.
 *
 * `recipientCap`: at most `messages` accepted Emails per normalized recipient
 * address within a rolling `windowMs`, counted per Carrier store (one Durable
 * Object). Emails that never reached the provider (refused, rejected, expired,
 * superseded) do not count.
 *
 * `retry`: a temporary provider rejection is dispatched again after
 * `baseDelayMs * 2^(attempt-1)`, capped at `maxDelayMs`, until `maxAttempts`
 * provider invocations have been rejected; then the Email is `rejected`.
 *
 * `pause`: while the provider has paused the account, one Email is offered every
 * `probeIntervalMs`. Those refusals spend no attempt. An Email refused for
 * itself said nothing about the account, so the next is offered after only
 * `refusedProbeIntervalMs`: each such refusal is final, which bounds the offers
 * to one per queued Email and this pace.
 *
 * `held`: Carrier itself keeps an Email back, for its turn or because its
 * recipient is new. It is tried again every `retryMs` and spends no attempt.
 *
 * `standing`: our own limits, before a supplier's, over the last `windowMs` or
 * since a person last resumed. A limit is reached with both its count, in
 * different addresses, and its share of recipients. `alert` holds nothing: it
 * sits below the 2% hard bounces and 0.1% complaints Amazon asks for. At
 * `hold`, which lies above `alert`, mail to addresses that are not proven
 * waits. At `stop`, counted over proven addresses alone, all mail waits for a
 * person. Anyone can name an address that bounces, so new ones never reach
 * `stop`, get at most `newAddressShare` of the daily limit together, and
 * `newAddressPerDay` Emails each, whoever asks. A send waits at most
 * `maxPaceWaitMs` for its turn under the per-second limit. `probeIntervalMs` is
 * shorter than a sign-in code lives, so one held by a pause can still arrive in
 * time.
 */
export const carrierPolicy = {
  terminalRetentionMs: 30 * 24 * 60 * 60 * 1000,
  recipientCap: { messages: 5, windowMs: 60 * 60 * 1000 },
  retry: { maxAttempts: 6, baseDelayMs: 30_000, maxDelayMs: 15 * 60 * 1000 },
  pause: { probeIntervalMs: 15 * 60 * 1000, refusedProbeIntervalMs: 5_000 },
  held: { retryMs: 60_000 },
  standing: {
    windowMs: 7 * 24 * 60 * 60 * 1000,
    retentionMs: 30 * 24 * 60 * 60 * 1000,
    alert: {
      bounces: { count: 3, share: 0.015 },
      complaints: { count: 2, share: 0.0008 },
    },
    hold: {
      bounces: { count: 15, share: 0.03 },
      complaints: { count: 5, share: 0.005 },
    },
    stop: {
      bounces: { count: 10, share: 0.05 },
      complaints: { count: 5, share: 0.005 },
    },
    newAddressShare: 0.5,
    newAddressPerDay: 5,
    maxPaceWaitMs: 2_000,
    probeIntervalMs: 5 * 60 * 1000,
  },
} as const satisfies Readonly<{
  terminalRetentionMs: number;
  recipientCap: Readonly<{ messages: number; windowMs: number }>;
  retry: Readonly<{
    maxAttempts: number;
    baseDelayMs: number;
    maxDelayMs: number;
  }>;
  pause: Readonly<{ probeIntervalMs: number; refusedProbeIntervalMs: number }>;
  held: Readonly<{ retryMs: number }>;
  standing: Readonly<{
    windowMs: number;
    retentionMs: number;
    alert: FeedbackLimits;
    hold: FeedbackLimits;
    stop: FeedbackLimits;
    newAddressShare: number;
    newAddressPerDay: number;
    maxPaceWaitMs: number;
    probeIntervalMs: number;
  }>;
}>;
