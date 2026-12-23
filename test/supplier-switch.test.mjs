import {
  afterAll,
  afterEach,
  beforeAll,
  beforeEach,
  expect,
  it,
  vi,
} from "vitest";

import {
  cloudflareEmailTransport,
  createCloudflareCarrier,
} from "../src/cloudflare.js";
import { sesEmailTransport } from "../src/ses.js";
import { createSqliteStanding } from "../src/standing.js";
import { fakeAmazon, fakeKey, region, sesError } from "./amazon.fixture.ts";
import { durableObjectStorage } from "./durable-storage.fixture.mjs";

const minute = 60_000;
let amazon;
let storage;
let standing;
let suspended;
/** Addresses whose owners used what we sent. */
let proven;
let obsolete;
/** Every Email a supplier took, in order. */
let delivered;

beforeAll(async () => {
  amazon = await fakeAmazon();
}, 30_000);
afterAll(() => amazon.close());
beforeEach(() => {
  vi.useFakeTimers({ toFake: ["Date"] });
  vi.setSystemTime(Date.now());
  vi.spyOn(globalThis.console, "error").mockReturnValue();
  storage = durableObjectStorage();
  standing = createSqliteStanding({
    storage,
    proven: (address) => Promise.resolve(proven.has(address)),
    sleep: () => Promise.resolve(),
  });
  suspended = false;
  proven = new Set();
  obsolete = new Set();
  delivered = [];
});
afterEach(() => {
  storage.close();
  vi.restoreAllMocks();
  vi.useRealTimers();
});

const suppliers = {
  cloudflare: () =>
    standing.guard(
      cloudflareEmailTransport({
        send: async (message) => {
          if (suspended)
            throw Object.assign(new Error("suspended"), {
              code: "E_ACCOUNT_SUSPENDED",
            });
          delivered.push(`cloudflare ${message.subject}`);
          return { messageId: `cf-${delivered.length}` };
        },
      }),
      { name: "cloudflare" },
    ),
  ses: () => {
    const send = sesEmailTransport({
      region,
      configurationSet: "transactional",
      ...fakeKey,
      fetch: (url, init) => amazon.fetch(url, init),
    });
    return standing.guard(
      async (email) => {
        const evidence = await send(email);
        if (evidence.kind !== "provider_rejected")
          delivered.push(`ses ${email.subject}`);
        return evidence;
      },
      { name: "ses", limits: { perDay: 100, perSecond: 10 } },
    );
  },
};
/** The process starts again with the other supplier over the same queue. */
const start = (supplier) =>
  createCloudflareCarrier({
    storage,
    transport: suppliers[supplier](),
    canSend: async (id) => !obsolete.has(id),
  });
const accept = async (carrier, id, extra = {}) => {
  await carrier.send({
    id,
    from: "noreply@sender-domain.dev",
    to: [`${id}@simulator.amazonses.com`],
    subject: id,
    text: "Hello",
    ...extra,
  });
  vi.setSystemTime(Date.now() + 1_000);
};
const wake = async (carrier, times, step) => {
  for (let at = 0; at < times; at++) {
    vi.setSystemTime(Date.now() + step);
    await carrier.alarm();
  }
};
const statuses = async (carrier, ids) =>
  Object.fromEntries(
    await Promise.all(
      ids.map(async (id) => [id, (await carrier.get(id)).status]),
    ),
  );

it("moves waiting mail to SES and back, once each and none lost", async () => {
  suspended = true;
  let carrier = await start("cloudflare");
  await accept(carrier, "first");
  await accept(carrier, "bounced-before");
  await accept(carrier, "code", { sendBefore: Date.now() + 10 * minute });
  await accept(carrier, "withdrawn");
  await accept(carrier, "second");
  await wake(carrier, 4, minute);
  expect(delivered).toEqual([]);
  expect((await carrier.sendingPause()).code).toBe("E_ACCOUNT_SUSPENDED");

  // Cloudflare to SES, with five Emails waiting.
  await standing.record({
    supplier: "ses",
    id: "b1",
    kind: "bounce",
    counts: true,
    recipients: ["bounced-before@simulator.amazonses.com"],
  });
  obsolete.add("withdrawn");
  carrier = await start("ses");
  await wake(carrier, 12, 15 * minute);
  expect(
    await statuses(carrier, [
      "first",
      "bounced-before",
      "code",
      "withdrawn",
      "second",
    ]),
  ).toEqual({
    first: "provider_accepted",
    "bounced-before": "rejected",
    code: "expired",
    withdrawn: "superseded",
    second: "provider_accepted",
  });
  expect(delivered).toEqual(["ses first", "ses second"]);
  expect(await carrier.sendingPause()).toBeNull();

  // One answer is lost, then Amazon pauses the account.
  amazon.replies.push(
    { status: 503, body: "" },
    sesError(400, "SendingPausedException", "Account is paused"),
  );
  await accept(carrier, "maybe");
  await wake(carrier, 1, minute);
  await accept(carrier, "third");
  await accept(carrier, "fourth");
  await wake(carrier, 3, minute);
  expect(delivered).toEqual(["ses first", "ses second", "ses maybe"]);

  // SES to Cloudflare, with two waiting and one whose answer was lost.
  suspended = false;
  carrier = await start("cloudflare");
  await wake(carrier, 12, 15 * minute);
  await accept(carrier, "bounced-again", {
    to: ["bounced-before@simulator.amazonses.com"],
  });
  await wake(carrier, 3, minute);
  expect(delivered).toEqual([
    "ses first",
    "ses second",
    "ses maybe",
    "cloudflare third",
    "cloudflare fourth",
  ]);
  expect(
    await statuses(carrier, ["maybe", "third", "fourth", "bounced-again"]),
  ).toEqual({
    maybe: "outcome_unknown",
    third: "provider_accepted",
    fourth: "provider_accepted",
    "bounced-again": "rejected",
  });
});

const bounce = (id) =>
  standing.record({
    supplier: "ses",
    id,
    kind: "bounce",
    counts: true,
    recipients: [`${id}@simulator.amazonses.com`],
  });

it("keeps mail waiting while our own stop holds, and sends it after a resume", async () => {
  const carrier = await start("ses");
  for (let at = 0; at < 10; at++) {
    proven.add(`k${at}@simulator.amazonses.com`);
    await bounce(`k${at}`);
  }
  await accept(carrier, "waiting");
  await wake(carrier, 20, 15 * minute);
  expect(delivered).toEqual([]);
  expect(await carrier.get("waiting")).toMatchObject({
    status: "queued",
    providerRejection: { code: "E_SENDING_STOPPED", class: "paused" },
  });
  await standing.resume("ses", "operator");
  await wake(carrier, 3, 15 * minute);
  expect(delivered).toEqual(["ses waiting"]);
});

it("holds only mail to a new address, for as long as it takes", async () => {
  const carrier = await start("ses");
  for (let at = 0; at < 15; at++) await bounce(`b${String(at)}`);
  proven.add("known@simulator.amazonses.com");
  await accept(carrier, "new");
  await accept(carrier, "late", { sendBefore: Date.now() + 5 * minute });
  await accept(carrier, "known");
  // Far more tries than a rejected Email gets.
  await wake(carrier, 30, minute);
  expect(delivered).toEqual(["ses known"]);
  expect(await carrier.sendingPause()).toBeNull();
  expect(await carrier.get("new")).toMatchObject({
    status: "queued",
    providerRejection: { code: "E_NEW_ADDRESS_HELD", class: "held" },
  });
  expect((await carrier.get("late")).status).toBe("expired");
  await standing.resume("ses", "operator");
  await wake(carrier, 3, minute);
  expect(delivered).toEqual(["ses known", "ses new"]);
});
