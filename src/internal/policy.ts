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
 */
export const carrierPolicy = {
  terminalRetentionMs: 30 * 24 * 60 * 60 * 1000,
  recipientCap: { messages: 5, windowMs: 60 * 60 * 1000 },
  retry: { maxAttempts: 6, baseDelayMs: 30_000, maxDelayMs: 15 * 60 * 1000 },
  pause: { probeIntervalMs: 15 * 60 * 1000, refusedProbeIntervalMs: 5_000 },
} as const satisfies Readonly<{
  terminalRetentionMs: number;
  recipientCap: Readonly<{ messages: number; windowMs: number }>;
  retry: Readonly<{
    maxAttempts: number;
    baseDelayMs: number;
    maxDelayMs: number;
  }>;
  pause: Readonly<{ probeIntervalMs: number; refusedProbeIntervalMs: number }>;
}>;
