import type {
  DurableObjectStorage,
  EmailMessageBuilder,
  SendEmail,
} from "@cloudflare/workers-types";
import { DurableWakes } from "@fungi.computer/watchdog/cloudflare";
import type { WatchdogSqliteOwner } from "@fungi.computer/watchdog";

import { createCarrier, type Carrier, type Options } from "./index.js";
import { sendCloudflareEmail } from "./internal/cloudflare-send.js";
import { refuseReservedRecipients } from "./internal/recipients.js";

/** Native SQLite and alarms; the Cloudflare adapter owns their atomic composition. */
export type CloudflareCarrierStorage = WatchdogSqliteOwner &
  Pick<
    DurableObjectStorage,
    "transaction" | "getAlarm" | "setAlarm" | "deleteAlarm"
  >;

/** Native storage/wake composition with exactly one provider capability. */
export type CloudflareCarrierOptions = Readonly<{
  storage: CloudflareCarrierStorage;
  /** Return false only for a definitely obsolete source; throw when validity is unavailable. */
  canSend?: (emailId: string) => Promise<boolean>;
  /**
   * True for ids whose number the source itself bounds. The per-recipient cap
   * neither refuses them nor counts them against other Emails.
   */
  outsideRecipientCap?: (emailId: string) => boolean;
}> &
  (
    | Readonly<{ email: SendEmail; transport?: never }>
    | Readonly<{ transport: Options["transport"]; email?: never }>
  );

/** Ordinary submission operations and the native Durable Object alarm door. */
export type CloudflareCarrier = Pick<
  Carrier,
  "send" | "get" | "forget" | "sendingPause"
> &
  Readonly<{
    /** Forward the Durable Object's native alarm to dispatch and rearm pending work. */
    alarm: () => Promise<void>;
  }>;

/**
 * Construct one owner per Durable Object. Forward its native alarm to `alarm`.
 * Acceptance commits the Email, recipient Messages, Watchdog job and wake together.
 */
export async function createCloudflareCarrier(
  options: CloudflareCarrierOptions,
): Promise<CloudflareCarrier> {
  const storage = options.storage;
  const wakes = new DurableWakes({
    storage,
    sources: [
      {
        next: async () => {
          // While paused nothing can go before the next probe; an Email
          // accepted meanwhile brings its own wake.
          const due = (await carrier.hasPendingWork())
            ? ((await carrier.sendingPause())?.probeAt ?? Date.now() + 5_000)
            : await carrier.nextRetentionAt();
          return due === null
            ? null
            : {
                owner: "carrier",
                due: Math.max(Date.now() + 5_000, due),
              };
        },
        drain: async () => {
          // Persist recovery before provider I/O; Carrier retains claims and retries.
          await wakes.poke(Date.now() + 5_000);
          await carrier.tick();
        },
      },
    ],
  });
  const configuration: Options = {
    storage,
    now: Date.now,
    transport:
      options.email === undefined
        ? options.transport
        : cloudflareEmailTransport(options.email),
    host: {
      commit: (mutation) => wakes.commit(mutation, Date.now() + 5_000),
      requestWake: () => wakes.poke(Date.now() + 5_000),
    },
  };
  const carrier = await createCarrier({
    ...configuration,
    ...(options.canSend !== undefined && { canSend: options.canSend }),
    ...(options.outsideRecipientCap !== undefined && {
      outsideRecipientCap: options.outsideRecipientCap,
    }),
  });
  await wakes.repair();
  return {
    send: carrier.send,
    get: carrier.get,
    forget: carrier.forget,
    sendingPause: carrier.sendingPause,
    alarm: () => wakes.fire(),
  };
}

/**
 * The native binding as a Carrier transport. Exported so a host that holds the
 * binding elsewhere classifies sends identically. Mail to a reserved or test
 * domain is refused here, before the binding sees it.
 */
export function cloudflareEmailTransport(
  binding: SendEmail,
): Options["transport"] {
  return refuseReservedRecipients(({ to, cc, bcc, ...content }) => {
    const envelope: Partial<EmailMessageBuilder> & typeof content = {
      ...content,
    };
    if (to !== undefined) envelope.to = [...to];
    if (cc !== undefined) envelope.cc = [...cc];
    if (bcc !== undefined) envelope.bcc = [...bcc];
    if (to !== undefined)
      return sendCloudflareEmail(binding, { ...envelope, to: [...to] });
    if (cc !== undefined)
      return sendCloudflareEmail(binding, { ...envelope, cc: [...cc] });
    if (bcc !== undefined)
      return sendCloudflareEmail(binding, { ...envelope, bcc: [...bcc] });
    // Submission decoding rejects an absent recipient envelope before persistence.
    return Promise.resolve({ kind: "outcome_unknown" as const });
  });
}
