import { importX509 } from "jose";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";

/** How a feedback door reaches Amazon; tests pass a local fake. */
export type SnsFetch = (url: string, init: RequestInit) => Promise<Response>;

const topicPattern =
  /^arn:aws:sns:([a-z]{2}(?:-[a-z]+)+-\d{1,2}):\d{12}:[A-Za-z0-9_-]{1,256}$/u;
/** The region of a standard topic ARN, or undefined when it is not one. */
const topicRegion = (arn: string) => topicPattern.exec(arn)?.[1];

const Text = Schema.String;
const common = {
  MessageId: Schema.String.check(
    Schema.isMinLength(1),
    Schema.isMaxLength(100),
  ),
  TopicArn: Text,
  Message: Text,
  Timestamp: Text,
  SignatureVersion: Text,
  Signature: Text,
  SigningCertURL: Text,
};
const confirmation = {
  ...common,
  Token: Schema.String.check(Schema.isMinLength(1), Schema.isMaxLength(1_024)),
  SubscribeURL: Text,
};
// Amazon's documented HTTPS bodies. The signature covers exactly these fields.
const Envelope = Schema.Union([
  Schema.Struct({
    ...common,
    Type: Schema.Literal("Notification"),
    Subject: Schema.optionalKey(Text),
  }),
  Schema.Struct({
    ...confirmation,
    Type: Schema.Literal("SubscriptionConfirmation"),
  }),
  Schema.Struct({
    ...confirmation,
    Type: Schema.Literal("UnsubscribeConfirmation"),
  }),
]);
type SnsEnvelope = Schema.Schema.Type<typeof Envelope>;
const decodeEnvelope = Schema.decodeUnknownOption(
  Schema.fromJsonString(Envelope),
);

type SnsVerdict =
  | Readonly<{ kind: "genuine"; envelope: SnsEnvelope }>
  | Readonly<{ kind: "refused"; reason: string }>
  /** The certificate could not be read now; Amazon delivers the message again. */
  | Readonly<{ kind: "unavailable" }>;

const refused = (reason: string): SnsVerdict => ({ kind: "refused", reason });
const requestTimeoutMs = 10_000;
const maxCertificateBytes = 16_384;
/** Longer than Amazon's own delivery retries; the ledger outlives it. */
const maxAgeMs = 24 * 60 * 60 * 1000;
const maxAheadMs = 15 * 60 * 1000;

function stringToSign(envelope: SnsEnvelope) {
  const fields =
    envelope.Type === "Notification"
      ? ([
          ["Message", envelope.Message],
          ["MessageId", envelope.MessageId],
          ...(envelope.Subject === undefined
            ? []
            : [["Subject", envelope.Subject] as const]),
          ["Timestamp", envelope.Timestamp],
          ["TopicArn", envelope.TopicArn],
          ["Type", envelope.Type],
        ] as const)
      : ([
          ["Message", envelope.Message],
          ["MessageId", envelope.MessageId],
          ["SubscribeURL", envelope.SubscribeURL],
          ["Timestamp", envelope.Timestamp],
          ["Token", envelope.Token],
          ["TopicArn", envelope.TopicArn],
          ["Type", envelope.Type],
        ] as const);
  return fields.map(([name, value]) => `${name}\n${value}\n`).join("");
}

/** Only Amazon's own certificate host for the topic's region may name the key. */
function certificateUrl(value: string, region: string) {
  if (!URL.canParse(value)) return undefined;
  const url = new URL(value);
  return url.protocol === "https:" &&
    url.host === `sns.${region}.amazonaws.com` &&
    url.username === "" &&
    url.password === "" &&
    url.search === "" &&
    url.hash === "" &&
    /^\/SimpleNotificationService-[0-9a-f]{1,64}\.pem$/u.test(url.pathname)
    ? url.href
    : undefined;
}

const decodeSignature = Schema.decodeUnknownOption(Schema.Uint8ArrayFromBase64);

/** Admit only messages Amazon signed for one topic. */
export function openSnsVerifier(
  options: Readonly<{ topicArn: string; fetch: SnsFetch; now: () => number }>,
) {
  const region = topicRegion(options.topicArn);
  if (region === undefined)
    throw new Error("The SNS topic ARN is not a standard topic ARN");
  // Amazon rotates this rarely; one entry bounds the memory.
  let cached: Readonly<{ url: string; key: CryptoKey }> | undefined;
  const request = async (url: string) => {
    const response = await options.fetch(url, {
      redirect: "manual",
      signal: AbortSignal.timeout(requestTimeoutMs),
    });
    const body = await response.text();
    if (response.status !== 200)
      throw new Error("Amazon SNS did not answer the request");
    return body;
  };
  const signingKey = async (url: string) => {
    if (cached?.url === url) return cached.key;
    const pem = await request(url);
    if (pem.length > maxCertificateBytes)
      throw new Error("The SNS signing certificate is too large");
    const key = await importX509(pem, "RS256");
    cached = { url, key };
    return key;
  };
  return {
    verify: async (body: string): Promise<SnsVerdict> => {
      const envelope = Option.getOrUndefined(decodeEnvelope(body));
      if (envelope === undefined) return refused("not_an_sns_message");
      if (envelope.TopicArn !== options.topicArn) return refused("other_topic");
      // Version 1 is SHA-1; the topic is configured for version 2.
      if (envelope.SignatureVersion !== "2")
        return refused("signature_version_not_accepted");
      const age = options.now() - Date.parse(envelope.Timestamp);
      if (!(age <= maxAgeMs && age >= -maxAheadMs))
        return refused("outside_time_window");
      const url = certificateUrl(envelope.SigningCertURL, region);
      if (url === undefined) return refused("certificate_not_from_amazon");
      const signature = Option.getOrUndefined(
        decodeSignature(envelope.Signature),
      );
      if (signature === undefined) return refused("signature_not_valid");
      let key: CryptoKey;
      try {
        key = await signingKey(url);
      } catch (cause) {
        console.error("Carrier could not read the SNS signing certificate", {
          cause: cause instanceof Error ? cause.name : "non_error_thrown",
        });
        return { kind: "unavailable" };
      }
      const genuine = await crypto.subtle.verify(
        "RSASSA-PKCS1-v1_5",
        key,
        Uint8Array.from(signature),
        new TextEncoder().encode(stringToSign(envelope)),
      );
      return genuine
        ? { kind: "genuine", envelope }
        : refused("signature_not_valid");
    },
    /** Built here from our topic, never followed from the message. */
    confirm: async (token: string) => {
      const url = new URL(`https://sns.${region}.amazonaws.com/`);
      url.search = new URLSearchParams({
        Action: "ConfirmSubscription",
        TopicArn: options.topicArn,
        Token: token,
        Version: "2010-03-31",
      }).toString();
      await request(url.href);
    },
  };
}
