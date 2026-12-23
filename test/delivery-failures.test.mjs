import { afterEach, beforeEach, expect, it, vi } from "vitest";

import { createCloudflareCarrier } from "../src/cloudflare.js";
import { carrierPolicy } from "../src/internal/policy.js";
import { durableObjectStorage } from "./durable-storage.fixture.mjs";

const providerError = (code) =>
  Object.assign(new Error(`Controlled provider refusal ${code}`), { code });

let storage;
let calls;
let replies;
let logged;
let carrier;

beforeEach(async () => {
  vi.useFakeTimers({ toFake: ["Date"] });
  vi.setSystemTime(Date.UTC(2026, 8, 25));
  logged = vi
    .spyOn(globalThis.console, "error")
    .mockImplementation(() => undefined);
  storage = durableObjectStorage();
  calls = 0;
  replies = [];
  carrier = await createCloudflareCarrier({
    storage,
    email: {
      send: async () => {
        calls++;
        const reply = replies.shift();
        if (reply instanceof Error) throw reply;
        return { messageId: `provider-${calls}` };
      },
    },
  });
});

afterEach(() => {
  storage.close();
  vi.restoreAllMocks();
  vi.useRealTimers();
});

const submission = (id, to = "person@simulator.amazonses.com") => ({
  id,
  from: "sender@example.com",
  to: [to],
  subject: "Controlled",
  text: "No live provider is contacted.",
});
// One alarm settles the current job; the next re-enqueues due work and runs it.
const drain = async () => {
  await carrier.alarm();
  await carrier.alarm();
};

it("does not dispatch a queued Email erased while source admission waits", async () => {
  storage.close();
  storage = durableObjectStorage();
  let entered;
  let release;
  const waiting = new Promise((resolve) => {
    entered = resolve;
  });
  const gate = new Promise((resolve) => {
    release = resolve;
  });
  carrier = await createCloudflareCarrier({
    storage,
    canSend: async () => {
      entered();
      await gate;
      return true;
    },
    email: {
      send: async () => {
        calls++;
        return { messageId: "should-not-send" };
      },
    },
  });
  await carrier.send(submission("erased-during-check"));
  const alarm = carrier.alarm();
  await waiting;
  storage.transactionSync(() => {
    storage.sql.exec(
      "DELETE FROM carrier_messages WHERE email_id=?",
      "erased-during-check",
    );
    storage.sql.exec(
      "DELETE FROM carrier_emails WHERE id=?",
      "erased-during-check",
    );
  });
  release();
  await alarm;
  expect(calls).toBe(0);
  expect(await carrier.get("erased-during-check")).toBeUndefined();
});

it("retries a temporary provider rejection after backoff under the same owner", async () => {
  replies.push(providerError("E_RATE_LIMIT_EXCEEDED"));
  await carrier.send(submission("temporary-1"));
  await drain();

  expect(await carrier.get("temporary-1")).toMatchObject({
    status: "queued",
    providerRejection: { code: "E_RATE_LIMIT_EXCEEDED", class: "temporary" },
  });
  expect(calls).toBe(1);
  expect(await storage.getAlarm()).not.toBeNull();
  expect(logged).toHaveBeenCalledExactlyOnceWith("Carrier delivery failed", {
    id: "temporary-1",
    class: "temporary",
    cause: "E_RATE_LIMIT_EXCEEDED",
    status: "queued",
    attempt: 1,
  });

  vi.advanceTimersByTime(carrierPolicy.retry.baseDelayMs - 1);
  await drain();
  expect(calls).toBe(1);

  vi.advanceTimersByTime(1);
  await drain();
  expect(calls).toBe(2);
  const sent = await carrier.get("temporary-1");
  expect(sent.status).toBe("provider_accepted");
  expect(sent.providerMessageId).toBe("provider-2");
  expect(await storage.getAlarm()).toBeGreaterThan(
    Date.now() +
      carrierPolicy.terminalRetentionMs -
      carrierPolicy.retry.maxDelayMs -
      1,
  );
});

it("finishes a permanent provider rejection without another invocation and logs it", async () => {
  replies.push(providerError("E_VALIDATION_ERROR"));
  await carrier.send(submission("permanent-1"));
  await drain();
  vi.advanceTimersByTime(carrierPolicy.retry.maxDelayMs);
  await drain();

  expect(await carrier.get("permanent-1")).toMatchObject({
    status: "rejected",
    providerRejection: { code: "E_VALIDATION_ERROR", class: "permanent" },
  });
  expect(calls).toBe(1);
  expect(await storage.getAlarm()).toBeGreaterThan(
    Date.now() +
      carrierPolicy.terminalRetentionMs -
      carrierPolicy.retry.maxDelayMs -
      1,
  );
  expect(logged).toHaveBeenCalledExactlyOnceWith("Carrier delivery failed", {
    id: "permanent-1",
    class: "permanent",
    cause: "E_VALIDATION_ERROR",
    status: "rejected",
    attempt: 1,
  });
  expect(JSON.stringify(logged.mock.calls)).not.toContain(
    "person@simulator.amazonses.com",
  );
});

it("rejects after the retry budget of temporary rejections is spent", async () => {
  const { maxAttempts, maxDelayMs } = carrierPolicy.retry;
  for (let attempt = 0; attempt < maxAttempts; attempt++)
    replies.push(providerError("E_DAILY_LIMIT_EXCEEDED"));
  await carrier.send(submission("exhausted-1"));
  for (let attempt = 0; attempt < maxAttempts + 1; attempt++) {
    await drain();
    vi.advanceTimersByTime(maxDelayMs);
  }

  expect(calls).toBe(maxAttempts);
  expect((await carrier.get("exhausted-1")).status).toBe("rejected");
  expect(logged).toHaveBeenLastCalledWith("Carrier delivery failed", {
    id: "exhausted-1",
    class: "temporary",
    cause: "E_DAILY_LIMIT_EXCEEDED",
    status: "rejected",
    attempt: maxAttempts,
  });
});

it("keeps an unclassified provider failure unknown and never resends it", async () => {
  replies.push(providerError("E_DELIVERY_FAILED"));
  await carrier.send(submission("unknown-1"));
  await drain();
  vi.advanceTimersByTime(carrierPolicy.retry.maxDelayMs);
  await drain();

  const receipt = await carrier.get("unknown-1");
  expect(receipt.status).toBe("outcome_unknown");
  expect(receipt).not.toHaveProperty("providerRejection");
  expect(calls).toBe(1);
  expect(logged).toHaveBeenCalledExactlyOnceWith("Carrier delivery failed", {
    id: "unknown-1",
    class: "unknown",
    cause: "E_DELIVERY_FAILED",
    status: "outcome_unknown",
  });
});

it("neither refuses nor counts Emails the host keeps outside the cap", async () => {
  const { messages } = carrierPolicy.recipientCap;
  carrier = await createCloudflareCarrier({
    storage,
    outsideRecipientCap: (id) => id.startsWith("outside-"),
    transport: async () => ({
      kind: "provider_accepted",
      providerMessageId: "accepted",
    }),
  });
  const status = async (id) => (await carrier.send(submission(id))).status;
  for (let index = 0; index <= messages; index++)
    expect(await status(`outside-${index}`)).toBe("queued");
  for (let index = 0; index < messages; index++)
    expect(await status(`cap-${index}`)).toBe("queued");
  expect(await status("cap-over")).toBe("refused");
  expect(await status("outside-late")).toBe("queued");
});

it("refuses a submission over the per-recipient cap without a provider attempt", async () => {
  const { messages, windowMs } = carrierPolicy.recipientCap;
  for (let index = 0; index < messages; index++)
    expect((await carrier.send(submission(`cap-${index}`))).status).toBe(
      "queued",
    );

  // Address spelling does not escape the cap.
  const refused = await carrier.send(
    submission("cap-over", " Person@Simulator.AmazonSES.com"),
  );
  expect(refused.status).toBe("refused");
  expect(
    await carrier.send(
      submission("cap-over", " Person@Simulator.AmazonSES.com"),
    ),
  ).toEqual(refused);
  expect(logged).toHaveBeenCalledExactlyOnceWith("Carrier delivery failed", {
    id: "cap-over",
    class: "recipient_cap",
    cause: "recipient_cap_reached",
    status: "refused",
  });
  for (let index = 0; index <= messages; index++) await carrier.alarm();
  expect(calls).toBe(messages);
  expect((await carrier.get("cap-over")).status).toBe("refused");

  // Another recipient is unaffected, and the window rolls forward.
  expect(
    (await carrier.send(submission("other-1", "other@simulator.amazonses.com")))
      .status,
  ).toBe("queued");
  vi.advanceTimersByTime(windowMs);
  expect((await carrier.send(submission("cap-later"))).status).toBe("queued");
});

it("retains an idle expiry alarm, prunes once due, and removes the alarm after the last receipt", async () => {
  await carrier.send(submission("idle-retention"));
  await drain();
  const expiry = Date.now() + carrierPolicy.terminalRetentionMs + 1;
  expect(await storage.getAlarm()).toBe(expiry);
  vi.setSystemTime(expiry - 1);
  await carrier.alarm();
  expect(await carrier.get("idle-retention")).toBeDefined();
  vi.setSystemTime(expiry);
  await carrier.alarm();
  expect(await carrier.get("idle-retention")).toBeUndefined();
  expect(await storage.getAlarm()).toBeNull();
  expect(calls).toBe(1);
});

it("rearms a bounded terminal backlog until every due batch is removed", async () => {
  for (let i = 0; i < 130; i++) {
    const id = `backlog-${String(i)}`;
    storage.sql.exec(
      "INSERT INTO carrier_emails(id,fingerprint,status,job_id,accepted_at,terminal_at) VALUES(?,?,'refused',?,1,?)",
      id,
      id,
      id,
      Date.now() - carrierPolicy.terminalRetentionMs - 1,
    );
  }
  for (const remaining of [66, 2, 0]) {
    await carrier.alarm();
    expect(
      storage.sql.exec("SELECT COUNT(*) AS n FROM carrier_emails").toArray(),
    ).toEqual([{ n: remaining }]);
    expect(await storage.getAlarm()).toBe(
      remaining === 0 ? null : Date.now() + 5_000,
    );
  }
  expect(calls).toBe(0);
});

const { probeIntervalMs } = carrierPolicy.pause;
const paused = () => providerError("E_ACCOUNT_SUSPENDED");
const drainAll = async (alarms = 12) => {
  for (let alarm = 0; alarm < alarms; alarm++) await carrier.alarm();
};

it("keeps every Email while the account is paused and releases them after one accepted probe", async () => {
  const since = Date.now();
  replies = [paused(), paused()];
  for (const id of ["one", "two", "three"])
    await carrier.send(submission(id, `${id}@simulator.amazonses.com`));
  expect(await carrier.sendingPause()).toBeNull();
  await drainAll();
  // One refusal is enough: the provider never sees the other two.
  expect(calls).toBe(1);
  expect(await carrier.sendingPause()).toEqual({
    code: "E_ACCOUNT_SUSPENDED",
    since,
    probeAt: since + probeIntervalMs,
  });
  for (const id of ["one", "two", "three"])
    expect(await carrier.get(id)).toMatchObject({
      status: "queued",
      providerRejection: { code: "E_ACCOUNT_SUSPENDED", class: "paused" },
    });
  // Nothing to do before the probe, so the store does not wake every 5 seconds.
  expect(await storage.getAlarm()).toBe(since + probeIntervalMs);

  vi.setSystemTime(since + probeIntervalMs);
  await drainAll();
  expect(calls).toBe(2);
  expect(await carrier.sendingPause()).toMatchObject({ since });

  vi.setSystemTime(since + 2 * probeIntervalMs);
  await drainAll();
  expect(calls).toBe(5);
  expect(await carrier.sendingPause()).toBeNull();
  for (const id of ["one", "two", "three"])
    expect((await carrier.get(id)).status).toBe("provider_accepted");
});

it("outlasts the retry budget while paused, and never sends an Email past its expiry", async () => {
  const start = Date.now();
  const probes = carrierPolicy.retry.maxAttempts + 3;
  replies = Array.from({ length: probes }, paused);
  await carrier.send(submission("keeps", "keeps@simulator.amazonses.com"));
  await carrier.send({
    ...submission("expires", "expires@simulator.amazonses.com"),
    sendBefore: start + probeIntervalMs + 1,
  });
  for (let probe = 0; probe < probes; probe++) {
    vi.setSystemTime(start + probe * probeIntervalMs);
    await drainAll();
  }
  expect(calls).toBe(probes);
  expect((await carrier.get("keeps")).status).toBe("queued");
  expect((await carrier.get("expires")).status).toBe("expired");
  vi.setSystemTime(start + probes * probeIntervalMs);
  await drainAll();
  expect((await carrier.get("keeps")).status).toBe("provider_accepted");
  expect(calls).toBe(probes + 1);
});

it("does not let refused addresses use up the probes once mail works again", async () => {
  const start = Date.now();
  const suppressed = () => providerError("E_RECIPIENT_SUPPRESSED");
  replies = [paused()];
  const bad = Array.from({ length: 10 }, (_, i) => `bad${i}`);
  for (const id of [...bad, "good"])
    await carrier.send(submission(id, `${id}@simulator.amazonses.com`));
  await drainAll();
  expect(calls).toBe(1);

  // Cloudflare lifts the pause; ten suppressed addresses are ahead of the good.
  replies = bad.map(suppressed);
  let last = calls;
  let now = start + probeIntervalMs;
  for (; (await carrier.get("good")).status === "queued"; now += 1000) {
    vi.setSystemTime(now);
    await drainAll(4);
    if ((await carrier.sendingPause()) !== null)
      expect(calls - last).toBeLessThanOrEqual(1);
    last = calls;
    expect(now).toBeLessThan(start + probeIntervalMs + 2 * 60_000);
  }
  for (const id of bad) expect((await carrier.get(id)).status).toBe("rejected");
  // One offer each, never a second one for a refused address.
  expect(calls).toBe(1 + bad.length + 1);
  expect(await carrier.sendingPause()).toBeNull();
});

it("keeps waiting mail, one offer per interval, while our own domain is refused", async () => {
  const start = Date.now();
  const domain = "E_SENDER_DOMAIN_NOT_CONFIGURED";
  // The account comes back, but Cloudflare no longer accepts our domain.
  replies = [paused(), providerError(domain), providerError(domain)];
  const ids = ["one", "two", "three"];
  for (const id of ids)
    await carrier.send(submission(id, `${id}@simulator.amazonses.com`));
  for (let probe = 0; probe < 3; probe++) {
    vi.setSystemTime(start + probe * probeIntervalMs);
    await drainAll();
    vi.setSystemTime(start + probe * probeIntervalMs + 60_000);
    await drainAll();
    expect(calls).toBe(probe + 1);
  }
  expect(await carrier.sendingPause()).toMatchObject({
    code: domain,
    since: start,
  });
  for (const id of ids)
    expect(await carrier.get(id)).toMatchObject({
      status: "queued",
      providerRejection: { code: domain, class: "paused" },
    });
  vi.setSystemTime(start + 3 * probeIntervalMs);
  await drainAll();
  for (const id of ids)
    expect((await carrier.get(id)).status).toBe("provider_accepted");
});

it("keeps the full interval when the edge refused the probe itself", async () => {
  const start = Date.now();
  replies = [paused()];
  await carrier.send(submission("first", "first@simulator.amazonses.com"));
  await drainAll();
  carrier = await createCloudflareCarrier({
    storage,
    transport: async () => ({
      kind: "provider_rejected",
      code: "E_EDGE_INVALID_REQUEST",
      class: "permanent",
    }),
  });
  vi.setSystemTime(start + probeIntervalMs);
  await drainAll();
  expect((await carrier.get("first")).status).toBe("rejected");
  expect(await carrier.sendingPause()).toMatchObject({
    probeAt: start + 2 * probeIntervalMs,
  });
});

it("keeps the pause and the queue across a restart", async () => {
  replies = [paused()];
  await carrier.send(submission("first", "first@simulator.amazonses.com"));
  await drainAll();
  carrier = await createCloudflareCarrier({
    storage,
    transport: async () => {
      calls++;
      return { kind: "provider_accepted", providerMessageId: "resumed" };
    },
  });
  await carrier.send(submission("second", "second@simulator.amazonses.com"));
  await drainAll();
  expect(calls).toBe(1);
  vi.setSystemTime(Date.now() + probeIntervalMs);
  await drainAll();
  expect(calls).toBe(3);
});

const kept = (id) =>
  JSON.stringify([
    storage.sql.exec("SELECT * FROM carrier_emails WHERE id=?", id).toArray(),
    storage.sql.exec("SELECT * FROM carrier_messages").toArray(),
    storage.sql.exec("SELECT * FROM watchdog_jobs").toArray(),
  ]);

it("forgets the recipient of a sent Email and keeps the provider's id", async () => {
  await carrier.send(submission("sent"));
  await drain();
  expect(kept("sent")).toContain("person@");
  await carrier.forget("sent");
  await carrier.forget("sent");
  expect(kept("sent")).not.toContain("person@");
  const receipt = await carrier.get("sent");
  expect(receipt).toEqual({
    id: "sent",
    status: "provider_accepted",
    providerMessageId: "provider-1",
    messages: [],
  });
  // The same submission again sends nothing and brings nothing back.
  expect(await carrier.send(submission("sent"))).toEqual(receipt);
  await drain();
  expect(calls).toBe(1);
  expect(kept("sent")).not.toContain("person@");
});

it("supersedes a waiting Email before it forgets the recipient", async () => {
  await carrier.send(submission("waiting"));
  await carrier.send(submission("other", "other@simulator.amazonses.com"));
  await carrier.forget("waiting");
  await carrier.forget("never-sent");
  expect(kept("waiting")).not.toContain("person@");
  await drain();
  await drain();
  expect(calls).toBe(1);
  expect(await carrier.get("waiting")).toEqual({
    id: "waiting",
    status: "superseded",
    messages: [],
  });
  expect((await carrier.get("other")).messages).toHaveLength(1);
});

it.each([
  ["accepted", undefined, "provider_accepted"],
  ["refused for now", "E_RATE_LIMIT_EXCEEDED", "superseded"],
  ["paused", "E_ACCOUNT_SUSPENDED", "superseded"],
  ["refused for good", "E_VALIDATION_ERROR", "rejected"],
  ["never answered", "E_DELIVERY_FAILED", "outcome_unknown"],
])(
  "forgets the recipient when an Email being handed over is %s",
  async (_, code, status) => {
    storage.close();
    storage = durableObjectStorage();
    let during;
    carrier = await createCloudflareCarrier({
      storage,
      email: {
        send: async () => {
          calls++;
          await carrier.forget("moving");
          during = await carrier.get("moving");
          if (code !== undefined) throw providerError(code);
          return { messageId: "provider-moving" };
        },
      },
    });
    await carrier.send(submission("moving"));
    await drain();
    // Not taken away under a send that is under way.
    expect(during).toMatchObject({
      status: "dispatching",
      messages: [{ recipient: "person@simulator.amazonses.com" }],
    });
    expect(await carrier.get("moving")).toMatchObject({ status, messages: [] });
    expect(kept("moving")).not.toContain("person@");
    vi.advanceTimersByTime(carrierPolicy.pause.probeIntervalMs);
    await drain();
    expect(calls).toBe(1);
  },
);

it("forgets the recipient when nobody could be asked for the hand-over", async () => {
  storage.close();
  storage = durableObjectStorage();
  carrier = await createCloudflareCarrier({
    storage,
    transport: async () => {
      calls++;
      await carrier.forget("moving");
      return {
        kind: "provider_rejected",
        class: "held",
        code: "E_NEW_ADDRESS_HELD",
      };
    },
  });
  await carrier.send(submission("moving"));
  await drain();
  expect(await carrier.get("moving")).toMatchObject({
    status: "superseded",
    messages: [],
  });
  expect(kept("moving")).not.toContain("person@");
  vi.advanceTimersByTime(carrierPolicy.held.retryMs);
  await drain();
  expect(calls).toBe(1);
});

it("forgets the recipient of a hand-over that a restart cut off", async () => {
  storage.close();
  storage = durableObjectStorage();
  let entered;
  const handed = new Promise((resolve) => {
    entered = resolve;
  });
  const open = (send) => createCloudflareCarrier({ storage, email: { send } });
  carrier = await open(() => {
    entered();
    return new Promise(() => undefined);
  });
  await carrier.send(submission("cut"));
  void carrier.alarm();
  await handed;
  await carrier.forget("cut");
  expect(kept("cut")).toContain("person@");
  // The process is gone; the next one finds the Email half handed over.
  carrier = await open(async () => {
    calls++;
    return { messageId: "again" };
  });
  await drain();
  await drain();
  expect(calls).toBe(0);
  expect(await carrier.get("cut")).toEqual({
    id: "cut",
    status: "outcome_unknown",
    messages: [],
  });
  expect(kept("cut")).not.toContain("person@");
});

it("offers waiting mail oldest first once a pause ends", async () => {
  replies = [providerError("E_ACCOUNT_SUSPENDED")];
  const order = ["z-first", "m-second", "a-third"];
  for (const id of order) {
    await carrier.send(submission(id, `${id}@simulator.amazonses.com`));
    vi.setSystemTime(Date.now() + 1_000);
  }
  await carrier.alarm();
  expect(calls).toBe(1);
  const accepted = [];
  for (let wake = 0; wake < 12; wake++) {
    vi.setSystemTime(Date.now() + carrierPolicy.pause.probeIntervalMs);
    const before = calls;
    await carrier.alarm();
    // Never a burst: at most one Email leaves per wake.
    expect(calls - before).toBeLessThanOrEqual(1);
    for (const id of order)
      if (
        !accepted.includes(id) &&
        (await carrier.get(id)).status === "provider_accepted"
      )
        accepted.push(id);
  }
  expect(accepted).toEqual(order);
});
