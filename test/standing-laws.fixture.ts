import { expect, it } from "vitest";

import type { Email, Options, SendEvidence } from "../src/index.js";
import { recipientsOf } from "../src/internal/recipients.js";
import type { EmailStanding, StandingOptions } from "../src/standing.js";

/** One empty database; the function it returns opens a standing on it. */
export type Database = () => Promise<
  (options: Required<StandingOptions>) => EmailStanding
>;

const day = 24 * 60 * 60 * 1000;
const accepted: SendEvidence = {
  kind: "provider_accepted",
  providerMessageId: "accepted",
};
const refusal = (
  code: string,
  kind: "permanent" | "temporary" | "paused" | "held",
): SendEvidence => ({ kind: "provider_rejected", code, class: kind });
const at = (name: string) => `${name}@simulator.amazonses.com`;
const heldBack = refusal("E_NEW_ADDRESS_HELD", "held");
const shareUsed = refusal("E_NEW_ADDRESS_LIMIT", "held");
const hadEnough = refusal("E_NEW_ADDRESS_REPEATED", "held");
const events = (count: number) =>
  Array.from({ length: count }, (_, n) => `e${String(n)}`);
const to = (...recipients: string[]): Email => ({
  from: "noreply@sender-domain.dev",
  to: recipients,
  subject: "Hello",
  text: "Hello",
});

/** What must hold on every database the standing can be kept in. */
export function standingLaws(database: Database) {
  const start = async () => {
    const clock = { now: Date.UTC(2026, 11, 22) };
    const slept: number[] = [];
    const proven = new Set<string>();
    const open = await database();
    const reopen = () =>
      open({
        now: () => clock.now,
        proven: (address) => Promise.resolve(proven.has(address)),
        sleep: (ms) => {
          slept.push(ms);
          return Promise.resolve();
        },
      });
    const standing = reopen();
    const sent: string[] = [];
    const answers: SendEvidence[] = [];
    const supplier: Options["transport"] = (email) => {
      sent.push(...recipientsOf(email));
      return Promise.resolve(answers.shift() ?? accepted);
    };
    const limited = (perDay = 1_000, perSecond = 1_000) =>
      standing.guard(supplier, {
        name: "ses",
        limits: { perDay, perSecond },
      });
    const event = (
      id: string,
      kind: "bounce" | "complaint",
      recipient: string,
      counts = true,
    ) =>
      standing.record({
        supplier: "ses",
        id,
        kind,
        counts,
        recipients: [recipient],
      });
    /** Addresses whose owners used what we sent. */
    const prove = (...names: string[]) => {
      for (const name of names) proven.add(at(name));
    };
    /** One hard bounce from each of so many different addresses. */
    const bounces = async (count: number) => {
      let last;
      for (const id of events(count)) last = await event(id, "bounce", at(id));
      return last;
    };
    return {
      clock,
      prove,
      bounces,
      slept,
      standing,
      reopen,
      sent,
      answers,
      supplier,
      limited,
      event,
    };
  };

  it("refuses a bounced or complaining address through every supplier", async () => {
    const f = await start();
    await f.event("b1", "bounce", " Gone@Simulator.AmazonSES.com ");
    const cloudflare = f.standing.guard(f.supplier, { name: "cloudflare" });
    for (const send of [f.limited(), cloudflare]) {
      expect(await send(to("gone@simulator.amazonses.com"))).toEqual(
        refusal("E_RECIPIENT_SUPPRESSED", "permanent"),
      );
      // One listed recipient refuses the whole Email, whatever its role.
      expect(
        await send({
          ...to("here@simulator.amazonses.com"),
          bcc: ["GONE@simulator.amazonses.com"],
        }),
      ).toEqual(refusal("E_RECIPIENT_SUPPRESSED", "permanent"));
      expect(await send(to("here@simulator.amazonses.com"))).toEqual(accepted);
    }
    expect(f.sent).toEqual([
      "here@simulator.amazonses.com",
      "here@simulator.amazonses.com",
    ]);
    expect(await f.standing.suppression("gone@simulator.amazonses.com")).toBe(
      "bounce",
    );
    // A complaint is the stronger reason, and a later bounce does not hide it.
    await f.event("c1", "complaint", "gone@simulator.amazonses.com");
    await f.event("b2", "bounce", "gone@simulator.amazonses.com");
    expect(await f.standing.suppression("gone@simulator.amazonses.com")).toBe(
      "complaint",
    );
  });

  it("records a repeated event once, and never after a release", async () => {
    const f = await start();
    expect(
      await f.event("b1", "bounce", "gone@simulator.amazonses.com"),
    ).toEqual({
      recorded: true,
      warned: false,
      held: false,
      stopped: false,
    });
    expect(
      await f.standing.release("GONE@simulator.amazonses.com", "levi"),
    ).toBe(true);
    expect(
      await f.event("b1", "bounce", "gone@simulator.amazonses.com"),
    ).toEqual({
      recorded: false,
      warned: false,
      held: false,
      stopped: false,
    });
    expect(
      await f.standing.suppression("gone@simulator.amazonses.com"),
    ).toBeNull();
    expect(
      await f.standing.release("gone@simulator.amazonses.com", "levi"),
    ).toBe(false);
    expect((await f.standing.status("ses")).bounces).toBe(1);
  });

  it("only warns at three wrong addresses, and a newcomer still gets mail", async () => {
    const f = await start();
    const send = f.limited();
    for (let n = 0; n < 200; n++) await send(to(at(`p${String(n)}`)));
    expect((await f.bounces(2))?.warned).toBe(false);
    // Three in 200 is exactly the share.
    expect(await f.event("e2", "bounce", at("e2"))).toEqual({
      recorded: true,
      warned: true,
      held: false,
      stopped: false,
    });
    expect(await f.standing.status("ses")).toMatchObject({
      stopped: null,
      held: null,
      warned: "bounce",
      sent: 200,
      bounces: 3,
      proven: { sent: 0, bounces: 0, complaints: 0 },
    });
    expect(await send(to(at("next")))).toEqual(accepted);
    // That one brought the share under the line.
    expect((await f.standing.status("ses")).warned).toBeNull();
  });

  it("warns at two complaints", async () => {
    const f = await start();
    await f.limited()(to(at("p")));
    expect((await f.event("c1", "complaint", at("p1"))).warned).toBe(false);
    expect(await f.event("c2", "complaint", at("p2"))).toMatchObject({
      warned: true,
      held: false,
    });
    expect((await f.standing.status("ses")).warned).toBe("complaint");
  });

  it.each([
    { kind: "bounce", count: 15, enough: 500 },
    { kind: "complaint", count: 5, enough: 1_000 },
  ] as const)(
    "holds only mail to new addresses at $count different $kind addresses in $enough",
    async ({ kind, count, enough }) => {
      const f = await start();
      f.prove(
        "known",
        ...Array.from({ length: 50 }, (_, n) => `m${String(n)}`),
      );
      const send = f.limited(5_000);
      const fifty = to(
        ...Array.from({ length: 50 }, (_, n) => at(`m${String(n)}`)),
      );
      for (let sent = 0; sent < enough; sent += 50) await send(fifty);
      const people = events(count);
      let last;
      for (const id of people) {
        expect(last?.held ?? false).toBe(false);
        last = await f.event(id, kind, at(id));
      }
      expect(last).toMatchObject({ held: true, stopped: false });
      expect(await send(to(at("next")))).toEqual(heldBack);
      // One new recipient holds the whole Email.
      expect(await send(to(at("known"), at("next")))).toEqual(heldBack);
      expect((await f.standing.status("ses")).held).toBe(kind);
      // Another supplier is not held by this one's record.
      const other = f.standing.guard(f.supplier, { name: "cloudflare" });
      expect(await other(to(at("next")))).toEqual(accepted);
      // A known person's mail goes on, and brings the share under the line.
      expect(await send(to(" Known@Simulator.AmazonSES.com "))).toEqual(
        accepted,
      );
      expect((await f.standing.status("ses")).held).toBeNull();
      expect(await send(to(at("next")))).toEqual(accepted);
    },
  );

  it("counts an address once, whatever happens to it", async () => {
    const f = await start();
    f.prove("one", "ten", "known");
    const send = f.limited();
    for (const id of events(5))
      expect(await f.event(id, "complaint", at("one"))).toMatchObject({
        recorded: true,
        warned: false,
        held: false,
        stopped: false,
      });
    for (const id of events(10))
      expect(await f.event(`b-${id}`, "bounce", at("ten"))).toMatchObject({
        recorded: true,
        warned: false,
        held: false,
        stopped: false,
      });
    expect(await f.standing.status("ses")).toMatchObject({
      bounces: 1,
      complaints: 1,
      proven: { bounces: 1, complaints: 1 },
    });
    expect(await send(to(at("known")))).toEqual(accepted);
    expect(await send(to(at("next")))).toEqual(accepted);
    // One event naming a listed address and another counts only the other.
    await f.standing.record({
      supplier: "ses",
      id: "both",
      kind: "bounce",
      counts: true,
      recipients: [at("one"), at("other")],
    });
    expect((await f.standing.status("ses")).bounces).toBe(2);
  });

  it("counts an address the supplier had refused before it bounced", async () => {
    const f = await start();
    f.answers.push(refusal("E_RECIPIENT_SUPPRESSED", "permanent"));
    await f.limited()(to(at("gone")));
    await f.event("b1", "bounce", at("gone"));
    expect((await f.standing.status("ses")).bounces).toBe(1);
  });

  it("counts an address once when its events arrive together", async () => {
    const f = await start();
    f.prove("one");
    await Promise.all(
      events(12).map((id) => f.event(id, "complaint", at("one"))),
    );
    expect(await f.standing.status("ses")).toMatchObject({
      stopped: null,
      complaints: 1,
    });
  });

  it("ends the hold by itself when its events are a week old", async () => {
    const f = await start();
    await f.bounces(15);
    f.clock.now += 6 * day;
    expect(await f.limited()(to(at("next")))).toEqual(heldBack);
    f.clock.now += day;
    expect(await f.limited()(to(at("next")))).toEqual(accepted);
    expect((await f.standing.status("ses")).held).toBeNull();
  });

  it("ends the hold when a person resumes, and counts afresh", async () => {
    const f = await start();
    await f.bounces(15);
    expect(await f.standing.resume("ses", "levi")).toBe(true);
    expect(await f.standing.resume("ses", "levi")).toBe(false);
    f.clock.now += 1;
    expect(await f.limited()(to(at("next")))).toEqual(accepted);
    // The fifteen old ones do not come back with the next one.
    expect(await f.event("again", "bounce", at("again"))).toMatchObject({
      warned: false,
      held: false,
    });
    expect((await f.standing.status("ses")).bounces).toBe(1);
  });

  it("ends a warning when a person resumes", async () => {
    const f = await start();
    await f.bounces(3);
    expect(await f.standing.resume("ses", "levi")).toBe(true);
    expect(await f.standing.status("ses")).toMatchObject({
      warned: null,
      bounces: 0,
    });
  });

  it("writes to a new address five times a day, and to a known one on", async () => {
    const f = await start();
    f.prove("known");
    const send = f.limited();
    const other = f.standing.guard(f.supplier, {
      name: "other",
      limits: { perDay: 100, perSecond: 1_000 },
    });
    for (let n = 0; n < 4; n++)
      expect(await send(to(at("new")))).toEqual(accepted);
    // A refused one is no mail; a changed supplier does not start again.
    f.answers.push(refusal("E_VALIDATION_ERROR", "permanent"));
    await send(to(at("new")));
    expect(await other(to(" New@Simulator.AmazonSES.com "))).toEqual(accepted);
    expect(await send(to(at("new")))).toEqual(hadEnough);
    expect(await send(to(at("next"), at("new")))).toEqual(hadEnough);
    expect(await send(to(at("next")))).toEqual(accepted);
    for (let n = 0; n < 8; n++)
      expect(await send(to(at("known")))).toEqual(accepted);
    // Once its owner used one of them, it is no longer new.
    f.prove("new");
    expect(await send(to(at("new")))).toEqual(accepted);
    f.clock.now += day;
    expect(await send(to(at("next")))).toEqual(accepted);
  });

  it("writes to a new address again a day later", async () => {
    const f = await start();
    const send = f.limited();
    const many = await Promise.all(
      Array.from({ length: 9 }, () => send(to(at("new")))),
    );
    expect(
      many.filter(({ kind }) => kind === "provider_accepted"),
    ).toHaveLength(5);
    f.clock.now += day;
    expect(await send(to(at("new")))).toEqual(accepted);
  });

  it("never stops for new addresses, however many bounce", async () => {
    const f = await start();
    f.prove("known");
    for (let n = 0; n < 40; n++) {
      const id = String(n);
      expect((await f.event(`b${id}`, "bounce", at(id))).stopped).toBe(false);
      expect((await f.event(`c${id}`, "complaint", at(id))).stopped).toBe(
        false,
      );
    }
    expect(await f.limited()(to(at("known")))).toEqual(accepted);
  });

  it.each([
    { kind: "bounce", count: 10, enough: 200 },
    { kind: "complaint", count: 5, enough: 1_000 },
  ] as const)(
    "stops everything at $count different proven $kind addresses in $enough",
    async ({ kind, count, enough }) => {
      const run = async (sends: number) => {
        const f = await start();
        const people = Array.from({ length: count }, (_, n) => `k${String(n)}`);
        f.prove("known", ...people);
        const send = f.limited(5_000);
        for (let n = 0; n < sends; n += 50)
          await send({
            ...to(at("known")),
            to: Array.from({ length: 50 }, (_, m) => {
              f.prove(`m${String(n + m)}`);
              return at(`m${String(n + m)}`);
            }),
          });
        // Mail to new addresses does not thin out the share.
        await send(
          to(...Array.from({ length: 400 }, (_, m) => at(`n${String(m)}`))),
        );
        let last;
        for (const person of people) {
          expect(last?.stopped ?? false).toBe(false);
          last = await f.event(person, kind, at(person));
        }
        return { f, send, last };
      };
      const below = await run(enough + 50);
      expect(below.last?.stopped).toBe(false);
      expect(await below.send(to(at("known")))).toEqual(accepted);
      const { f, send, last } = await run(enough);
      expect(last?.stopped).toBe(true);
      expect(await send(to(at("known")))).toEqual(
        refusal("E_SENDING_STOPPED", "paused"),
      );
      expect((await f.standing.status("ses")).stopped).toEqual({
        reason: kind,
        since: f.clock.now,
      });
    },
  );

  it("gives new addresses at most half the day, and known ones the rest", async () => {
    const f = await start();
    f.prove("known");
    const send = f.limited(7);
    for (const name of ["a", "b", "c"])
      expect(await send(to(at(name)))).toEqual(accepted);
    expect(await send(to(at("d")))).toEqual(shareUsed);
    for (let n = 0; n < 4; n++)
      expect(await send(to(at("known")))).toEqual(accepted);
    expect(await send(to(at("known")))).toEqual(
      refusal("E_DAILY_LIMIT_EXCEEDED", "paused"),
    );
    expect(await f.standing.status("ses")).toMatchObject({
      sentToday: 7,
      newToday: 3,
    });
    f.clock.now += day;
    expect(await send(to(at("d")))).toEqual(accepted);
  });

  it("says beforehand whether mail to a new address would wait", async () => {
    const f = await start();
    const ses = { name: "ses", limits: { perDay: 4, perSecond: 1_000 } };
    const send = f.standing.guard(f.supplier, ses);
    expect(await f.standing.newAddresses(ses)).toBe("open");
    await send(to(at("a")));
    await send(to(at("b")));
    expect(await f.standing.newAddresses(ses)).toBe("limit");
    await f.bounces(15);
    expect(await f.standing.newAddresses(ses)).toBe("held");
    // Without limits nothing is held.
    expect(await f.standing.newAddresses({ name: "ses" })).toBe("open");
  });

  it("does not count an address the supplier had already listed", async () => {
    const f = await start();
    for (const id of ["b1", "b2", "b3", "b4"])
      expect(
        (await f.event(id, "bounce", `${id}@simulator.amazonses.com`, false))
          .warned,
      ).toBe(false);
    expect(await f.standing.suppression("b4@simulator.amazonses.com")).toBe(
      "bounce",
    );
    expect((await f.standing.status("ses")).bounces).toBe(0);
  });

  it("stays stopped until a person resumes, then counts afresh", async () => {
    const f = await start();
    for (let n = 0; n < 10; n++) {
      f.prove(String(n));
      await f.event(`b${String(n)}`, "bounce", at(String(n)));
    }
    f.clock.now += 30 * day;
    const reopened = f.reopen();
    expect((await reopened.status("ses")).stopped).not.toBeNull();
    expect(await f.standing.resume("ses", "levi")).toBe(true);
    expect(await f.standing.resume("ses", "levi")).toBe(false);
    f.clock.now += 1;
    expect(await f.limited()(to(at("p")))).toEqual(accepted);
    expect((await f.event("again", "bounce", at("again"))).stopped).toBe(false);
    expect(await f.standing.status("ses")).toMatchObject({
      stopped: null,
      bounces: 1,
    });
  });

  it("holds mail at the daily limit and lets it go a day later", async () => {
    const f = await start();
    f.prove("a", "b", "c", "d");
    const send = f.limited(3);
    expect(
      await send(to("a@simulator.amazonses.com", "b@simulator.amazonses.com")),
    ).toEqual(accepted);
    expect(
      await send(to("c@simulator.amazonses.com", "d@simulator.amazonses.com")),
    ).toEqual(refusal("E_DAILY_LIMIT_EXCEEDED", "paused"));
    expect(await send(to("c@simulator.amazonses.com"))).toEqual(accepted);
    expect((await f.standing.status("ses")).sentToday).toBe(3);
    f.clock.now += day;
    expect(await send(to("d@simulator.amazonses.com"))).toEqual(accepted);
    expect(
      await send(
        to(
          "1@simulator.amazonses.com",
          "2@simulator.amazonses.com",
          "3@simulator.amazonses.com",
          "4@simulator.amazonses.com",
        ),
      ),
    ).toEqual(refusal("E_TOO_MANY_RECIPIENTS", "permanent"));
  });

  it("does not spend the day on mail the supplier refused", async () => {
    const f = await start();
    const send = f.limited(2);
    f.answers.push(refusal("E_VALIDATION_ERROR", "permanent"));
    await send(to("a@simulator.amazonses.com"));
    expect(await send(to("b@simulator.amazonses.com"))).toEqual(accepted);
    f.clock.now += day;
    // A lost answer may have been a send, so it is spent.
    f.answers.push({ kind: "outcome_unknown" });
    await send(to("c@simulator.amazonses.com"));
    expect(await send(to("d@simulator.amazonses.com"))).toEqual(shareUsed);
  });

  it("spaces concurrent sends and turns away what would wait too long", async () => {
    const f = await start();
    const send = f.limited(1_000, 2.5);
    const results = await Promise.all(
      Array.from({ length: 8 }, (_, at) =>
        send(to(`p${String(at)}@simulator.amazonses.com`)),
      ),
    );
    expect([...f.slept].sort((a, b) => a - b)).toEqual([
      400, 800, 1_200, 1_600, 2_000,
    ]);
    expect(f.sent).toHaveLength(6);
    expect(
      results.filter(
        (result) =>
          result.kind === "provider_rejected" &&
          result.code === "E_SENDING_PACED" &&
          result.class === "held",
      ),
    ).toHaveLength(2);
    expect((await f.standing.status("ses")).sentToday).toBe(6);
  });

  it("never exceeds the day, nor the new addresses' half, when many send at once", async () => {
    const f = await start();
    const send = f.limited(6);
    const many = (prefix: string) =>
      Promise.all(
        Array.from({ length: 12 }, (_, n) =>
          send(to(at(`${prefix}${String(n)}`))),
        ),
      );
    await many("new");
    expect(f.sent).toHaveLength(3);
    f.prove(...Array.from({ length: 12 }, (_, n) => `known${String(n)}`));
    await many("known");
    expect(f.sent).toHaveLength(6);
  });

  it("remembers an address the supplier itself refuses to write to", async () => {
    const f = await start();
    const cloudflare = f.standing.guard(f.supplier, { name: "cloudflare" });
    f.answers.push(refusal("E_RECIPIENT_SUPPRESSED", "permanent"));
    await cloudflare(to("gone@simulator.amazonses.com"));
    expect(await f.standing.suppression("gone@simulator.amazonses.com")).toBe(
      "supplier",
    );
    expect(await f.limited()(to("gone@simulator.amazonses.com"))).toMatchObject(
      {
        code: "E_RECIPIENT_SUPPRESSED",
      },
    );
    expect(f.sent).toHaveLength(1);
  });

  it("offers one mail per interval while the account is paused", async () => {
    const f = await start();
    const { pause } = f.standing;
    expect(await pause.read()).toBeNull();
    expect(await pause.admit()).toBe(true);
    await pause.observe(refusal("E_ACCOUNT_SUSPENDED", "paused"));
    expect(await pause.read()).toEqual({
      code: "E_ACCOUNT_SUSPENDED",
      probeDue: false,
    });
    expect(await pause.admit()).toBe(false);
    f.clock.now += 5 * 60_000;
    const admitted = await Promise.all([
      pause.admit(),
      pause.admit(),
      pause.admit(),
    ]);
    expect(admitted.filter(Boolean)).toHaveLength(1);
    await pause.observe(refusal("E_EDGE_RECIPIENT_NOT_ALLOWED", "permanent"));
    expect(await pause.admit()).toBe(false);
    await pause.observe(refusal("E_VALIDATION_ERROR", "permanent"));
    expect(await pause.admit()).toBe(true);
    // Carrier itself held this one, so nobody asked the supplier.
    await pause.observe(heldBack);
    expect(await pause.admit()).toBe(true);
    await pause.observe({ kind: "outcome_unknown" });
    expect(await pause.read()).not.toBeNull();
    await pause.observe(accepted);
    expect(await pause.read()).toBeNull();
  });
}
