import { isString } from "effect/Predicate";
import { fromNodeSqlite } from "@fungi.computer/watchdog/node-sqlite";
import { DatabaseSync } from "node:sqlite";
import {
  afterAll,
  afterEach,
  beforeAll,
  beforeEach,
  describe,
  expect,
  it,
  vi,
} from "vitest";

import { createSesFeedback, type SesFeedbackOutcome } from "../src/ses.js";
import { createSqliteStanding, type EmailStanding } from "../src/standing.js";
import {
  bounceEvent,
  certificatePath,
  complaintEvent,
  fakeAmazon,
  topicArn,
  type FakeAmazon,
} from "./amazon.fixture.js";

let amazon: FakeAmazon;
let standing: EmailStanding;
let outcomes: SesFeedbackOutcome[];
let door: (request: Request) => Promise<Response>;

beforeAll(async () => {
  amazon = await fakeAmazon();
}, 30_000);
afterAll(() => amazon.close());
beforeEach(() => {
  amazon.confirmations.length = 0;
  amazon.requested.length = 0;
  amazon.state.certificateStatus = 200;
  standing = createSqliteStanding({
    storage: fromNodeSqlite(new DatabaseSync(":memory:")),
    proven: (address) => Promise.resolve(address.startsWith("known")),
  });
  outcomes = [];
  door = open(standing);
});
afterEach(() => {
  vi.restoreAllMocks();
});

const open = (target: Pick<EmailStanding, "record">) =>
  createSesFeedback({
    topicArn,
    standing: target,
    observe: (outcome) => outcomes.push(outcome),
    fetch: (url, init) => amazon.fetch(url, init),
  });
// Amazon posts JSON as text/plain.
const post = async (body: Record<string, string> | string, through = door) =>
  (
    await through(
      new Request("https://app.dev/email/feedback", {
        method: "POST",
        headers: { "content-type": "text/plain; charset=UTF-8" },
        body: isString(body) ? body : JSON.stringify(body),
      }),
    )
  ).status;
const person = "person@simulator.amazonses.com";

describe("who may post", () => {
  it.each<[string, () => Record<string, string> | string, string | undefined]>([
    [
      "another topic",
      () =>
        amazon.envelope("{}", {
          TopicArn: topicArn.replace("email-events", "other"),
        }),
      "other_topic",
    ],
    [
      "a stranger's signature",
      () => amazon.envelope("{}", {}, "stranger"),
      "signature_not_valid",
    ],
    [
      "a changed message",
      () => ({
        ...amazon.envelope("{}"),
        Message: bounceEvent({ id: "forged", to: [person] }),
      }),
      "signature_not_valid",
    ],
    [
      "a signature that is not base64",
      () => ({ ...amazon.envelope("{}"), Signature: "%%%" }),
      "signature_not_valid",
    ],
    [
      "the SHA-1 signature version",
      () => ({ ...amazon.envelope("{}"), SignatureVersion: "1" }),
      "signature_version_not_accepted",
    ],
    [
      "an old message",
      () => amazon.envelope("{}", { Timestamp: "2026-01-01T00:00:00.000Z" }),
      "outside_time_window",
    ],
    [
      "a message without a real time",
      () => amazon.envelope("{}", { Timestamp: "yesterday" }),
      "outside_time_window",
    ],
    ["text that is not JSON", () => "hello", "not_an_sns_message"],
    ["JSON of another shape", () => "[]", "not_an_sns_message"],
  ])("refuses %s and records nothing", async (_, body, detail) => {
    expect(await post(body())).toBe(403);
    expect(outcomes).toEqual([{ kind: "refused", detail }]);
    expect(await standing.suppression(person)).toBeNull();
  });

  it.each([
    `http://sns.us-east-1.amazonaws.com${certificatePath}`,
    `https://sns.us-east-1.amazonaws.com.attacker.dev${certificatePath}`,
    `https://sns.eu-west-1.amazonaws.com${certificatePath}`,
    `https://sns.us-east-1.amazonaws.com:8443${certificatePath}`,
    `https://user@sns.us-east-1.amazonaws.com${certificatePath}`,
    `https://sns.us-east-1.amazonaws.com${certificatePath}?next=1`,
    "https://sns.us-east-1.amazonaws.com/other.pem",
    "https://bucket.s3.amazonaws.com/SimpleNotificationService-0a.pem",
    "not a url",
  ])("never fetches a certificate from %s", async (SigningCertURL) => {
    expect(await post({ ...amazon.envelope("{}"), SigningCertURL })).toBe(403);
    expect(amazon.requested).toEqual([]);
    expect(outcomes).toEqual([
      { kind: "refused", detail: "certificate_not_from_amazon" },
    ]);
  });

  it("refuses more than SNS can send, and any other method", async () => {
    expect(await post("x".repeat(256 * 1024 + 1))).toBe(403);
    const read = await door(new Request("https://app.dev/email/feedback"));
    expect(read.status).toBe(403);
  });

  it("refuses to open for something that is not a topic", () => {
    expect(() =>
      createSesFeedback({ topicArn: "arn:aws:sqs:us-east-1:1:q", standing }),
    ).toThrow("topic ARN");
  });
});

describe("the subscription", () => {
  it("confirms our topic at Amazon, not at the address in the message", async () => {
    const body = amazon.envelope("You have chosen to subscribe", {
      Type: "SubscriptionConfirmation",
    });
    expect(await post(body)).toBe(200);
    expect(outcomes).toEqual([{ kind: "subscribed" }]);
    const [query = ""] = amazon.confirmations;
    expect(Object.fromEntries(new URLSearchParams(query))).toEqual({
      Action: "ConfirmSubscription",
      TopicArn: topicArn,
      Token: "2336412f37f",
      Version: "2010-03-31",
    });
    expect(amazon.requested.join()).not.toContain("attacker");
  });

  it("does not confirm another topic", async () => {
    const body = amazon.envelope("", {
      Type: "SubscriptionConfirmation",
      TopicArn: topicArn.replace("email-events", "other"),
    });
    expect(await post(body)).toBe(403);
    expect(amazon.confirmations).toEqual([]);
  });

  it("reports an end of the subscription without joining again", async () => {
    const body = amazon.envelope("", { Type: "UnsubscribeConfirmation" });
    expect(await post(body)).toBe(200);
    expect(outcomes).toEqual([{ kind: "unsubscribed" }]);
    expect(amazon.confirmations).toEqual([]);
  });
});

describe("what an event does", () => {
  const deliver = (message: string, changes?: Record<string, string>) =>
    post(amazon.envelope(message, changes));

  it("suppresses a hard bounce once, however often Amazon posts it", async () => {
    const message = bounceEvent({ id: "b1", to: [person] });
    expect(await deliver(message)).toBe(200);
    expect(await deliver(message, { Subject: "Amazon SES" })).toBe(200);
    expect(outcomes).toEqual([
      { kind: "recorded", detail: "bounce" },
      { kind: "repeated", detail: "bounce" },
    ]);
    expect(await standing.suppression(person)).toBe("bounce");
    expect((await standing.status("ses")).bounces).toBe(1);
    // One certificate serves both.
    expect(amazon.requested).toHaveLength(1);
  });

  it("suppresses a complaint, also one that carries no type", async () => {
    await deliver(complaintEvent({ id: "c1", to: [person] }));
    expect(await standing.suppression(person)).toBe("complaint");
    await deliver(
      complaintEvent({
        id: "c2",
        to: ["b@simulator.amazonses.com"],
        feedbackType: null,
      }),
    );
    expect(await standing.suppression("b@simulator.amazonses.com")).toBe(
      "complaint",
    );
  });

  it.each([
    ["a full mailbox", { type: "Transient", subType: "MailboxFull" }],
    ["an unclear answer", { type: "Undetermined", subType: "Undetermined" }],
  ])("ignores %s", async (_, kind) => {
    await deliver(bounceEvent({ id: "b1", to: [person], ...kind }));
    expect(outcomes).toEqual([{ kind: "ignored", detail: "nothing_lasting" }]);
    expect(await standing.suppression(person)).toBeNull();
  });

  it.each(["OnAccountSuppressionList", "EmailValidationSuppressed"])(
    "lists %s without counting it as a new bounce",
    async (subType) => {
      await deliver(bounceEvent({ id: "b1", to: [person], subType }));
      expect(await standing.suppression(person)).toBe("bounce");
      expect((await standing.status("ses")).bounces).toBe(0);
    },
  );

  it("counts Amazon's global list, as Amazon does", async () => {
    await deliver(
      bounceEvent({ id: "b1", to: [person], subType: "Suppressed" }),
    );
    expect((await standing.status("ses")).bounces).toBe(1);
  });

  it("does not suppress someone who said it was not spam", async () => {
    await deliver(
      complaintEvent({ id: "c1", to: [person], feedbackType: "not-spam" }),
    );
    expect(await standing.suppression(person)).toBeNull();
  });

  it("suppresses our recipient when the mail was forwarded", async () => {
    await deliver(
      bounceEvent({
        id: "b1",
        to: [person],
        bounced: ["new@simulator.amazonses.com"],
      }),
    );
    expect(await standing.suppression(person)).toBe("bounce");
    expect(
      await standing.suppression("new@simulator.amazonses.com"),
    ).toBeNull();
  });

  it("suppresses nobody when it cannot tell which recipient", async () => {
    await deliver(
      bounceEvent({
        id: "b1",
        to: [person, "b@simulator.amazonses.com"],
        bounced: ["new@simulator.amazonses.com"],
      }),
    );
    expect(outcomes).toEqual([
      { kind: "ignored", detail: "not_our_recipient" },
    ]);
  });

  it("says when a person should look, when mail to new addresses is held, and when all of it stops", async () => {
    for (let at = 0; at < 15; at++)
      await deliver(
        bounceEvent({
          id: `b${String(at)}`,
          to: [`b${String(at)}@simulator.amazonses.com`],
        }),
      );
    const held = { kind: "held", detail: "bounce" };
    expect(outcomes.map(({ kind }) => kind)).toEqual([
      ...Array.from({ length: 2 }, () => "recorded"),
      ...Array.from({ length: 12 }, () => "warned"),
      "held",
    ]);
    for (let at = 0; at < 10; at++)
      await deliver(
        bounceEvent({
          id: `k${String(at)}`,
          to: [`known${String(at)}@simulator.amazonses.com`],
        }),
      );
    expect(outcomes.slice(-2)).toEqual([
      held,
      { kind: "stopped", detail: "bounce" },
    ]);
  });

  it.each([
    [JSON.stringify({ eventType: "Delivery" }), "other_event"],
    [JSON.stringify({ eventType: "Bounce" }), "unreadable_event"],
    ["Successfully validated SNS topic", "unreadable_event"],
  ])("answers %j without asking for it again", async (message, detail) => {
    expect(await deliver(message)).toBe(200);
    expect(outcomes).toEqual([{ kind: "ignored", detail }]);
  });
});

describe("when it cannot be recorded now", () => {
  it("asks Amazon to post it again while storage is away", async () => {
    const errors = vi.spyOn(console, "error").mockReturnValue();
    const failing = open({
      record: () => Promise.reject(new Error(`lost ${person}`)),
    });
    const body = amazon.envelope(bounceEvent({ id: "b1", to: [person] }));
    expect(await post(body, failing)).toBe(503);
    expect(JSON.stringify(errors.mock.calls)).not.toContain(person);
  });

  it("asks again when the certificate cannot be read", async () => {
    vi.spyOn(console, "error").mockReturnValue();
    amazon.state.certificateStatus = 500;
    const body = amazon.envelope(bounceEvent({ id: "b1", to: [person] }));
    expect(await post(body)).toBe(503);
    amazon.state.certificateStatus = 200;
    expect(await post(body)).toBe(200);
    expect(await standing.suppression(person)).toBe("bounce");
  });
});
