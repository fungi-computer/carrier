import { AwsV4Signer } from "aws4fetch";
import * as Option from "effect/Option";
import * as Predicate from "effect/Predicate";
import * as Schema from "effect/Schema";

import type {
  Address,
  Email,
  Options,
  ProviderRejection,
  SendEvidence,
} from "./contracts.js";
import { addressOf, recipientsOf } from "./recipients.js";

/** Where and as whom one Amazon SES account sends. */
export type SesTransportOptions = Readonly<{
  /** AWS region that holds the verified sending identity, such as `us-east-1`. */
  region: string;
  /** Every Email goes through it, so its bounces and complaints come back. */
  configurationSet: string;
  /** An IAM key that may only call `ses:SendEmail`. */
  accessKeyId: string;
  secretAccessKey: string;
  /** Defaults to the runtime's `fetch`; tests pass a local fake. */
  fetch?: (url: string, init: RequestInit) => Promise<Response>;
}>;

// With the longest wait for a turn this ends inside a Post attempt (10 seconds),
// so a slow answer is recorded as unknown and never tried a second time.
const requestTimeoutMs = 7_000;
const maxRecipients = 50;
const Region = Schema.String.check(
  Schema.isPattern(/^[a-z]{2}(?:-[a-z]+)+-\d{1,2}$/u),
);
const isRegion = Schema.is(Region);
const isConfigurationSet = Schema.is(
  Schema.String.check(Schema.isPattern(/^[A-Za-z0-9_-]{1,64}$/u)),
);
// One plain address. Anything a mail header could read as two addresses, a
// display name or a comment would slip past the checks made on this one.
const isPlainAddress = Schema.is(
  Schema.String.check(
    Schema.isPattern(/^[^\s\p{Cc}@,;:<>()[\]\\"]+@[a-z0-9.-]+$/iu),
  ),
);

const Accepted = Schema.fromJsonString(
  Schema.Struct({ MessageId: Schema.NonEmptyString }),
);
const decodeAccepted = Schema.decodeUnknownOption(Accepted);
const Refusal = Schema.fromJsonString(
  Schema.Struct({
    __type: Schema.optionalKey(Schema.String),
    message: Schema.optionalKey(Schema.String),
    Message: Schema.optionalKey(Schema.String),
  }),
);
const decodeRefusal = Schema.decodeUnknownOption(Refusal);

const refusal = (
  code: string,
  rejection: ProviderRejection["class"],
): SendEvidence => ({ kind: "provider_rejected", code, class: rejection });
const unknown = (cause: string): SendEvidence => ({
  kind: "outcome_unknown",
  cause,
});

// Documented SES v2 `SendEmail` errors and AWS common errors that name a
// refusal of the whole request. Amazon documents that a server error or a lost
// answer may follow acceptance, so those never appear here.
const refusals = new Map(
  Object.entries({
    AccountSuspendedException: refusal("E_ACCOUNT_SUSPENDED", "paused"),
    SendingPausedException: refusal("E_SENDING_PAUSED", "paused"),
    MailFromDomainNotVerifiedException: refusal(
      "E_SENDER_DOMAIN_NOT_CONFIGURED",
      "paused",
    ),
    // The only resource a send names is its configuration set.
    NotFoundException: refusal("E_CONFIGURATION_SET_MISSING", "paused"),
    ConfigurationSetDoesNotExistException: refusal(
      "E_CONFIGURATION_SET_MISSING",
      "paused",
    ),
    ConfigurationSetSendingPausedException: refusal(
      "E_SENDING_PAUSED",
      "paused",
    ),
    TooManyRequestsException: refusal("E_RATE_LIMIT_EXCEEDED", "temporary"),
    LimitExceededException: refusal("E_RATE_LIMIT_EXCEEDED", "temporary"),
    ThrottlingException: refusal("E_RATE_LIMIT_EXCEEDED", "temporary"),
    Throttling: refusal("E_RATE_LIMIT_EXCEEDED", "temporary"),
    AccessDeniedException: refusal("E_CREDENTIALS_REFUSED", "paused"),
    AccessDenied: refusal("E_CREDENTIALS_REFUSED", "paused"),
    ExpiredTokenException: refusal("E_CREDENTIALS_REFUSED", "paused"),
    IncompleteSignature: refusal("E_CREDENTIALS_REFUSED", "paused"),
    InvalidClientTokenId: refusal("E_CREDENTIALS_REFUSED", "paused"),
    InvalidSignatureException: refusal("E_CREDENTIALS_REFUSED", "paused"),
    MissingAuthenticationTokenException: refusal(
      "E_CREDENTIALS_REFUSED",
      "paused",
    ),
    NotAuthorized: refusal("E_CREDENTIALS_REFUSED", "paused"),
    OptInRequired: refusal("E_CREDENTIALS_REFUSED", "paused"),
    RequestExpired: refusal("E_CREDENTIALS_REFUSED", "paused"),
    SignatureDoesNotMatch: refusal("E_CREDENTIALS_REFUSED", "paused"),
    UnrecognizedClientException: refusal("E_CREDENTIALS_REFUSED", "paused"),
    BadRequestException: refusal("E_VALIDATION_ERROR", "permanent"),
    MalformedHttpRequestException: refusal("E_VALIDATION_ERROR", "permanent"),
    MessageRejected: refusal("E_MESSAGE_REJECTED", "permanent"),
    RequestEntityTooLargeException: refusal("E_CONTENT_TOO_LARGE", "permanent"),
    ValidationError: refusal("E_VALIDATION_ERROR", "permanent"),
    ValidationException: refusal("E_VALIDATION_ERROR", "permanent"),
  } satisfies Record<string, SendEvidence>),
);

const worded = (pattern: RegExp) =>
  Schema.is(Schema.String.check(Schema.isPattern(pattern)));
// One error name covers several states here: Amazon tells a spent day from a
// fast second, and a sandbox from a bad message, only in its documented wording.
const isDailyQuota = worded(/\bdaily message quota\b/iu);
const isAccountPaused = worded(/\baccount is paused\b|\bsending paused\b/iu);
const isUnverified = worded(/\bis not verified\b/iu);
const isMissingConfigurationSet = worded(
  /\bconfiguration set\b.*\bdoes not exist\b/iu,
);

/**
 * Amazon names the unverified identities. When ours is among them the sender is
 * not set up. When it is not, the account is still in the SES sandbox, which
 * refuses every ordinary recipient: that is the account's state, not this
 * Email's.
 */
function unverified(message: string, from: string): SendEvidence {
  const listed = message
    .slice(message.lastIndexOf(":") + 1)
    .toLowerCase()
    .split(/[\s,]+/u);
  const sender = from.toLowerCase();
  const domain = sender.slice(sender.lastIndexOf("@") + 1);
  return listed.some(
    (name) =>
      name === sender ||
      name === domain ||
      name.endsWith(`<${sender}>`) ||
      name.endsWith(`/${domain}`),
  )
    ? refusal("E_SENDER_NOT_VERIFIED", "paused")
    : refusal("E_ACCOUNT_SANDBOX", "paused");
}

function refused(response: Response, body: string, from: string): SendEvidence {
  const parsed = Option.getOrUndefined(decodeRefusal(body));
  const message = parsed?.message ?? parsed?.Message ?? "";
  // `x-amzn-errortype: Name:http://…`; a body `__type` may be `prefix#Name`.
  const name = (response.headers.get("x-amzn-errortype") ?? parsed?.__type)
    ?.split(":")[0]
    ?.split("#")
    .at(-1);
  if (response.status >= 500 || response.status === 408)
    return unknown("provider_unavailable");
  if (isDailyQuota(message))
    // Held rather than retried: attempts would run out before the day does.
    return refusal("E_DAILY_LIMIT_EXCEEDED", "paused");
  if (isAccountPaused(message)) return refusal("E_SENDING_PAUSED", "paused");
  if (isUnverified(message)) return unverified(message, from);
  if (isMissingConfigurationSet(message))
    return refusal("E_CONFIGURATION_SET_MISSING", "paused");
  const known = name === undefined ? undefined : refusals.get(name);
  if (known !== undefined) return known;
  if (response.status === 401 || response.status === 403)
    return refusal("E_CREDENTIALS_REFUSED", "paused");
  if (response.status === 429)
    return refusal("E_RATE_LIMIT_EXCEEDED", "temporary");
  return unknown("undocumented_refusal");
}

const encodedWord = (chunk: string) =>
  `=?UTF-8?B?${btoa(String.fromCharCode(...new TextEncoder().encode(chunk)))}?=`;

/** RFC 5322 mailbox; Amazon requires RFC 2047 for a name beyond ASCII. */
function mailbox(address: Address) {
  if (Predicate.isString(address)) return address;
  const name = address.name.replace(/\p{Cc}+/gu, " ").trim();
  if (name === "") return address.email;
  if (/^[\x20-\x7e]+$/u.test(name))
    return `"${name.replace(/["\\]/gu, "\\$&")}" <${address.email}>`;
  // At most 75 characters each: ten code points are at most 40 bytes.
  const points = Array.from(name);
  const words: string[] = [];
  for (let at = 0; at < points.length; at += 10)
    words.push(encodedWord(points.slice(at, at + 10).join("")));
  return `${words.join(" ")} <${address.email}>`;
}

const content = (value: string) => ({ Data: value, Charset: "UTF-8" });

function requestBody(email: Email, configurationSet: string) {
  const plain = (addresses: readonly Address[] | undefined) =>
    addresses?.map((address) => addressOf(address).trim());
  return JSON.stringify({
    FromEmailAddress: mailbox(email.from),
    Destination: {
      ToAddresses: plain(email.to),
      CcAddresses: plain(email.cc),
      BccAddresses: plain(email.bcc),
    },
    Content: {
      Simple: {
        Subject: content(email.subject),
        Body: {
          Text: email.text === undefined ? undefined : content(email.text),
          Html: email.html === undefined ? undefined : content(email.html),
        },
        Headers:
          email.headers === undefined
            ? undefined
            : Object.entries(email.headers).map(([Name, Value]) => ({
                Name,
                Value,
              })),
      },
    },
    ConfigurationSetName: configurationSet,
  });
}

/** One signed `SendEmail` request per call. This never retries. */
export function openSesTransport(
  options: SesTransportOptions,
): Options["transport"] {
  const { region, configurationSet, accessKeyId, secretAccessKey } = options;
  if (!isRegion(region)) throw new Error("The SES region is not an AWS region");
  if (!isConfigurationSet(configurationSet))
    throw new Error("The SES configuration set name is not valid");
  if (accessKeyId.trim() === "" || secretAccessKey.trim() === "")
    throw new Error("The SES access key is incomplete");
  const request = options.fetch ?? ((url, init) => fetch(url, init));
  return async (email) => {
    const recipients = recipientsOf(email);
    if (recipients.length > maxRecipients)
      return refusal("E_TOO_MANY_RECIPIENTS", "permanent");
    const from = addressOf(email.from);
    if (![from, ...recipients].every((address) => isPlainAddress(address)))
      return refusal("E_VALIDATION_ERROR", "permanent");
    const signed = await new AwsV4Signer({
      method: "POST",
      url: `https://email.${region}.amazonaws.com/v2/email/outbound-emails`,
      headers: { "content-type": "application/json" },
      body: requestBody(email, configurationSet),
      service: "ses",
      region,
      accessKeyId,
      secretAccessKey,
    }).sign();
    let response: Response;
    let body: string;
    try {
      response = await request(signed.url.href, {
        method: signed.method,
        headers: signed.headers,
        body: signed.body ?? null,
        redirect: "manual",
        signal: AbortSignal.timeout(requestTimeoutMs),
      });
      body = await response.text();
    } catch (cause) {
      // Amazon may have taken it before the answer was lost.
      return unknown(
        cause instanceof Error && cause.name === "TimeoutError"
          ? "provider_timeout"
          : "provider_answer_lost",
      );
    }
    if (response.status !== 200) return refused(response, body, from);
    return Option.match(decodeAccepted(body), {
      onNone: () => unknown("provider_answer_unreadable"),
      onSome: ({ MessageId }) => ({
        kind: "provider_accepted" as const,
        providerMessageId: MessageId,
      }),
    });
  };
}
