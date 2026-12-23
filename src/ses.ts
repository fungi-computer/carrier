import * as Option from "effect/Option";
import * as Schema from "effect/Schema";

import type { Options } from "./internal/contracts.js";
import {
  recipientKey,
  refuseReservedRecipients,
} from "./internal/recipients.js";
import {
  openSesTransport,
  type SesTransportOptions,
} from "./internal/ses-send.js";
import { openSnsVerifier, type SnsFetch } from "./internal/sns.js";
import type { EmailFeedback, EmailStanding } from "./standing.js";

export type { SesTransportOptions } from "./internal/ses-send.js";
export type { SnsFetch } from "./internal/sns.js";

/**
 * Amazon SES as a Carrier transport: one signed `SendEmail` request per call.
 * Throws at once when the region, configuration set or key is unusable.
 */
export function sesEmailTransport(
  options: SesTransportOptions,
): Options["transport"] {
  return refuseReservedRecipients(openSesTransport(options));
}

const Mail = Schema.Struct({
  messageId: Schema.NonEmptyString,
  destination: Schema.Array(Schema.String),
});
const Recipients = Schema.Array(Schema.Struct({ emailAddress: Schema.String }));
// Amazon's documented event publishing records, reduced to what is acted on.
const Event = Schema.Union([
  Schema.Struct({
    eventType: Schema.Literal("Bounce"),
    mail: Mail,
    bounce: Schema.Struct({
      feedbackId: Schema.NonEmptyString,
      bounceType: Schema.String,
      bounceSubType: Schema.String,
      bouncedRecipients: Recipients,
    }),
  }),
  Schema.Struct({
    eventType: Schema.Literal("Complaint"),
    mail: Mail,
    complaint: Schema.Struct({
      feedbackId: Schema.NonEmptyString,
      complaintSubType: Schema.optionalKey(Schema.NullOr(Schema.String)),
      complaintFeedbackType: Schema.optionalKey(Schema.NullOr(Schema.String)),
      complainedRecipients: Recipients,
    }),
  }),
]);
const decodeEvent = Schema.decodeUnknownOption(Schema.fromJsonString(Event));
const decodeEventType = Schema.decodeUnknownOption(
  Schema.fromJsonString(Schema.Struct({ eventType: Schema.String })),
);

// Amazon refused these itself because the address was already on a list. The
// address stays suppressed, but nothing bounced again.
const alreadyListed = new Set([
  "OnAccountSuppressionList",
  "OnTenantSuppressionList",
  "EmailValidationSuppressed",
]);

/**
 * Who the event is about. A mailbox provider may name a forwarding target we
 * never wrote to, or everyone at a domain; only our own recipients count.
 */
function affected(
  named: Schema.Schema.Type<typeof Recipients>,
  destination: readonly string[],
) {
  const ours = [...new Set(destination.map(recipientKey))];
  const reported = new Set(
    named.map(({ emailAddress }) => recipientKey(emailAddress)),
  );
  const matched = ours.filter((recipient) => reported.has(recipient));
  return matched.length === 0 && ours.length === 1 ? ours : matched;
}

function feedbackOf(
  event: Schema.Schema.Type<typeof Event>,
): EmailFeedback | undefined {
  if (event.eventType === "Bounce") {
    const { bounce, mail } = event;
    // A full mailbox or an unclear answer says nothing lasting.
    if (bounce.bounceType !== "Permanent") return undefined;
    return {
      supplier: "ses",
      id: bounce.feedbackId,
      kind: "bounce",
      counts: !alreadyListed.has(bounce.bounceSubType),
      recipients: affected(bounce.bouncedRecipients, mail.destination),
    };
  }
  const { complaint, mail } = event;
  if (complaint.complaintFeedbackType === "not-spam") return undefined;
  return {
    supplier: "ses",
    id: complaint.feedbackId,
    kind: "complaint",
    counts: !alreadyListed.has(complaint.complaintSubType ?? ""),
    recipients: affected(complaint.complainedRecipients, mail.destination),
  };
}

/**
 * What one call to the feedback door came to; never an address or a token.
 * `held` and `stopped` are recorded events after which mail waits; `warned` is
 * one after which a person should look, though nothing waits yet.
 */
export type SesFeedbackOutcome = Readonly<{
  kind:
    | "recorded"
    | "repeated"
    | "stopped"
    | "held"
    | "warned"
    | "ignored"
    | "subscribed"
    | "unsubscribed"
    | "refused"
    | "unavailable";
  detail?: string;
}>;

/** Configure the public door Amazon SNS posts SES events to. */
export type SesFeedbackOptions = Readonly<{
  /** The only topic whose messages, and whose subscription, are accepted. */
  topicArn: string;
  /** Where hard bounces and complaints are recorded. */
  standing: Pick<EmailStanding, "record">;
  /** Told about every call, for the host's own log and alerts. */
  observe?: (outcome: SesFeedbackOutcome) => void;
  /** Defaults to the runtime's `fetch`; tests pass a local fake. */
  fetch?: SnsFetch;
  /** Defaults to `Date.now`. */
  now?: () => number;
}>;

const maxBodyBytes = 256 * 1024;

/** Read at most the size SNS can send, whatever the caller claims to send. */
async function readBody(request: Request) {
  if (request.body === null) return "";
  const reader = request.body.getReader();
  const decoder = new TextDecoder();
  let text = "";
  let size = 0;
  for (;;) {
    const part = await reader.read();
    if (part.done) return text + decoder.decode();
    size += part.value.byteLength;
    if (size > maxBodyBytes) {
      await reader.cancel();
      return undefined;
    }
    text += decoder.decode(part.value, { stream: true });
  }
}

const statuses = {
  recorded: 200,
  repeated: 200,
  stopped: 200,
  held: 200,
  warned: 200,
  ignored: 200,
  subscribed: 200,
  unsubscribed: 200,
  refused: 403,
  // Amazon retries a server error, and only that.
  unavailable: 503,
} as const satisfies Record<SesFeedbackOutcome["kind"], number>;

/**
 * The handler for one public HTTPS route that receives SES bounces and
 * complaints through Amazon SNS. It accepts only messages Amazon signed for
 * `topicArn`, confirms that topic's subscription, and records each event once.
 */
export function createSesFeedback(
  options: SesFeedbackOptions,
): (request: Request) => Promise<Response> {
  const sns = openSnsVerifier({
    topicArn: options.topicArn,
    fetch: options.fetch ?? ((url, init) => fetch(url, init)),
    now: options.now ?? Date.now,
  });
  const receive = async (body: string): Promise<SesFeedbackOutcome> => {
    const verdict = await sns.verify(body);
    if (verdict.kind === "unavailable")
      return { kind: "unavailable", detail: "certificate" };
    if (verdict.kind === "refused")
      return { kind: "refused", detail: verdict.reason };
    const { envelope } = verdict;
    if (envelope.Type === "SubscriptionConfirmation") {
      await sns.confirm(envelope.Token);
      return { kind: "subscribed" };
    }
    if (envelope.Type === "UnsubscribeConfirmation")
      return { kind: "unsubscribed" };
    const event = Option.getOrUndefined(decodeEvent(envelope.Message));
    if (event === undefined) {
      const type = Option.getOrUndefined(decodeEventType(envelope.Message));
      return type === undefined ||
        type.eventType === "Bounce" ||
        type.eventType === "Complaint"
        ? { kind: "ignored", detail: "unreadable_event" }
        : { kind: "ignored", detail: "other_event" };
    }
    const feedback = feedbackOf(event);
    if (feedback === undefined)
      return { kind: "ignored", detail: "nothing_lasting" };
    if (feedback.recipients.length === 0)
      return { kind: "ignored", detail: "not_our_recipient" };
    const result = await options.standing.record(feedback);
    if (result.stopped) return { kind: "stopped", detail: feedback.kind };
    // Said for each new event while mail to new addresses waits.
    if (result.recorded && result.held)
      return { kind: "held", detail: feedback.kind };
    if (result.recorded && result.warned)
      return { kind: "warned", detail: feedback.kind };
    return {
      kind: result.recorded ? "recorded" : "repeated",
      detail: feedback.kind,
    };
  };
  return async (request) => {
    let outcome: SesFeedbackOutcome;
    try {
      const body =
        request.method === "POST" ? await readBody(request) : undefined;
      outcome =
        body === undefined
          ? { kind: "refused", detail: "not_an_sns_message" }
          : await receive(body);
    } catch (cause) {
      // Amazon posts it again; the feedback id keeps a second one harmless.
      console.error("Carrier could not record email feedback", {
        cause: cause instanceof Error ? cause.name : "non_error_thrown",
      });
      outcome = { kind: "unavailable", detail: "not_recorded" };
    }
    options.observe?.(outcome);
    return new Response(null, { status: statuses[outcome.kind] });
  };
}
