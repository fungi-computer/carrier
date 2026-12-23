import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";

import type { Email } from "../src/index.js";
import { sesEmailTransport } from "../src/ses.js";
import {
  fakeAmazon,
  fakeKey,
  region,
  sesError,
  type FakeAmazon,
} from "./amazon.fixture.js";

let amazon: FakeAmazon;
beforeAll(async () => {
  amazon = await fakeAmazon();
}, 30_000);
afterAll(() => amazon.close());
beforeEach(() => {
  amazon.calls.length = 0;
  amazon.replies.length = 0;
  amazon.requested.length = 0;
});

const options = {
  region,
  configurationSet: "transactional",
  ...fakeKey,
  fetch: (url: string, init: RequestInit) => amazon.fetch(url, init),
};
const send = (email: Partial<Email> = {}) =>
  sesEmailTransport(options)({
    from: { email: "noreply@sender-domain.dev", name: "Sender" },
    to: ["person@simulator.amazonses.com"],
    subject: "Your code",
    text: "123456",
    ...email,
  });

describe("one signed SendEmail request", () => {
  it("sends the documented body and returns Amazon's message id", async () => {
    // The fake recomputes the signature and refuses a wrong one.
    const evidence = await send({
      cc: [{ email: "copy@simulator.amazonses.com", name: "Copy" }],
      bcc: ["hidden@simulator.amazonses.com"],
      html: "<p>123456</p>",
      headers: { "X-Row-Id": "row-1" },
    });
    expect(evidence).toEqual({
      kind: "provider_accepted",
      providerMessageId: "ses-1",
    });
    expect(amazon.calls.map(({ body }) => body)).toEqual([
      {
        FromEmailAddress: '"Sender" <noreply@sender-domain.dev>',
        Destination: {
          ToAddresses: ["person@simulator.amazonses.com"],
          CcAddresses: ["copy@simulator.amazonses.com"],
          BccAddresses: ["hidden@simulator.amazonses.com"],
        },
        Content: {
          Simple: {
            Subject: { Data: "Your code", Charset: "UTF-8" },
            Body: {
              Text: { Data: "123456", Charset: "UTF-8" },
              Html: { Data: "<p>123456</p>", Charset: "UTF-8" },
            },
            Headers: [{ Name: "X-Row-Id", Value: "row-1" }],
          },
        },
        ConfigurationSetName: "transactional",
      },
    ]);
  });

  it.each([
    ['Ada "The" Sender', '"Ada \\"The\\" Sender" <a@simulator.amazonses.com>'],
    [
      "Line\r\nBcc: x@simulator.amazonses.com",
      '"Line Bcc: x@simulator.amazonses.com" <a@simulator.amazonses.com>',
    ],
    ["Zoë", "=?UTF-8?B?Wm/Dqw==?= <a@simulator.amazonses.com>"],
    ["", "a@simulator.amazonses.com"],
  ])("writes the sender name %j as one mailbox", async (name, expected) => {
    await send({ from: { email: "a@simulator.amazonses.com", name } });
    expect(amazon.calls[0]?.body).toMatchObject({ FromEmailAddress: expected });
  });

  it.each([
    "one@simulator.amazonses.com, two@simulator.amazonses.com",
    "one@simulator.amazonses.com;two@simulator.amazonses.com",
    "Name <one@simulator.amazonses.com>",
    "one two@simulator.amazonses.com",
    "one@simulator.amazonses.com\r\nBcc: two@simulator.amazonses.com",
  ])("refuses %j, which could name someone unchecked", async (recipient) => {
    expect(await send({ to: [recipient] })).toEqual({
      kind: "provider_rejected",
      code: "E_VALIDATION_ERROR",
      class: "permanent",
    });
    expect(amazon.requested).toEqual([]);
  });

  it("refuses a reserved domain before Amazon", async () => {
    expect(await send({ to: ["journey-1@example.com"] })).toMatchObject({
      code: "E_RECIPIENT_NOT_ALLOWED",
      class: "permanent",
    });
    expect(amazon.requested).toEqual([]);
  });

  it("refuses more recipients than one request may carry", async () => {
    const to = Array.from(
      { length: 51 },
      (_, at) => `p${String(at)}@simulator.amazonses.com`,
    );
    expect(await send({ to })).toMatchObject({ code: "E_TOO_MANY_RECIPIENTS" });
    expect(amazon.requested).toEqual([]);
  });
});

describe("what a refusal means", () => {
  const unverified = (who: string) =>
    `Email address is not verified. The following identities failed the check in region EU-WEST-1: ${who}`;
  it.each([
    [400, "AccountSuspendedException", "", "E_ACCOUNT_SUSPENDED", "paused"],
    [400, "SendingPausedException", "", "E_SENDING_PAUSED", "paused"],
    [400, "MessageRejected", "Account is paused", "E_SENDING_PAUSED", "paused"],
    [
      400,
      "MailFromDomainNotVerifiedException",
      "",
      "E_SENDER_DOMAIN_NOT_CONFIGURED",
      "paused",
    ],
    [
      400,
      "MessageRejected",
      unverified("person@simulator.amazonses.com"),
      "E_ACCOUNT_SANDBOX",
      "paused",
    ],
    [
      400,
      "MessageRejected",
      unverified("noreply@sender-domain.dev, person@simulator.amazonses.com"),
      "E_SENDER_NOT_VERIFIED",
      "paused",
    ],
    [
      400,
      "MessageRejected",
      unverified("Sender <noreply@sender-domain.dev>"),
      "E_SENDER_NOT_VERIFIED",
      "paused",
    ],
    [
      429,
      "TooManyRequestsException",
      "Daily message quota exceeded.",
      "E_DAILY_LIMIT_EXCEEDED",
      "paused",
    ],
    [
      429,
      "TooManyRequestsException",
      "Maximum sending rate exceeded.",
      "E_RATE_LIMIT_EXCEEDED",
      "temporary",
    ],
    [
      400,
      "ThrottlingException",
      "Rate exceeded",
      "E_RATE_LIMIT_EXCEEDED",
      "temporary",
    ],
    [
      404,
      "NotFoundException",
      "Configuration set <transactional> does not exist.",
      "E_CONFIGURATION_SET_MISSING",
      "paused",
    ],
    [
      403,
      "AccessDeniedException:http://internal.amazon.com/coral/",
      "User is not authorized to perform ses:SendEmail",
      "E_CREDENTIALS_REFUSED",
      "paused",
    ],
    [403, "SomethingNew", "", "E_CREDENTIALS_REFUSED", "paused"],
    [
      400,
      "BadRequestException",
      "Invalid header",
      "E_VALIDATION_ERROR",
      "permanent",
    ],
    [400, "MessageRejected", "Bad content", "E_MESSAGE_REJECTED", "permanent"],
  ])("%i %s %j is %s, %s", async (status, type, message, code, kind) => {
    amazon.replies.push(sesError(status, type, message));
    expect(await send()).toEqual({
      kind: "provider_rejected",
      code,
      class: kind,
    });
    expect(amazon.calls).toHaveLength(1);
  });

  it("reads the error name from the body when the header is absent", async () => {
    amazon.replies.push({
      status: 400,
      body: JSON.stringify({ __type: "com.amazonaws#SendingPausedException" }),
    });
    expect(await send()).toMatchObject({ code: "E_SENDING_PAUSED" });
  });

  it("refuses a key Amazon does not recognise, for the account", async () => {
    const wrong = sesEmailTransport({ ...options, secretAccessKey: "wrong" });
    expect(
      await wrong({
        from: "noreply@sender-domain.dev",
        to: ["person@simulator.amazonses.com"],
        subject: "s",
        text: "t",
      }),
    ).toMatchObject({ code: "E_CREDENTIALS_REFUSED", class: "paused" });
  });
});

describe("an answer that does not settle it", () => {
  it.each([
    ["a server error", sesError(500, "InternalFailure", "")],
    ["an outage", sesError(503, "ServiceUnavailable", "")],
    ["a request timeout", sesError(408, "RequestTimeoutException", "")],
    ["an undocumented refusal", sesError(400, "SomethingNew", "")],
    ["a success without an id", { status: 200, body: "{}" }],
    ["a redirect", { status: 302, body: "" }],
    ["a lost answer", { status: 200, body: "", hangUp: true }],
  ])("calls %s unknown and asks once", async (_, reply) => {
    amazon.replies.push(reply);
    expect(await send()).toMatchObject({ kind: "outcome_unknown" });
    expect(amazon.requested).toHaveLength(1);
  });
});

it.each([
  [{ region: "mars" }, "region"],
  [{ region: "us-east-1.attacker.dev/" }, "region"],
  [{ configurationSet: "" }, "configuration set"],
  [{ secretAccessKey: " " }, "access key"],
])("refuses unusable configuration %j at once", (change, reason) => {
  expect(() => sesEmailTransport({ ...options, ...change })).toThrow(reason);
});
