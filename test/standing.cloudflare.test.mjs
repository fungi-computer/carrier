import { env, runInDurableObject } from "cloudflare:test";
import { describe, expect, it } from "vitest";

import { createD1Standing, standingD1Schema } from "../src/standing-d1.js";
import { createSqliteStanding } from "../src/standing.js";
import { standingLaws } from "./standing-laws.fixture.js";

describe("standing in D1", () => {
  standingLaws(async () => {
    const database = env.POST_DB;
    const tables = [
      "suppliers",
      "sends",
      "feedback",
      "suppressed",
      "pause",
      "log",
    ];
    await database.batch(
      tables.map((table) =>
        database.prepare(`DROP TABLE IF EXISTS carrier_standing_${table}`),
      ),
    );
    for (const statement of standingD1Schema)
      await database.prepare(statement).run();
    return (options) => createD1Standing({ ...options, database });
  });
});

it("shares a Durable Object's own SQLite", async () => {
  const stub = env.CARRIER.getByName("standing");
  await runInDurableObject(stub, async (_, state) => {
    const standing = createSqliteStanding({
      storage: state.storage,
      proven: () => Promise.resolve(false),
    });
    const send = standing.guard(
      () =>
        Promise.resolve({ kind: "provider_accepted", providerMessageId: "a" }),
      { name: "ses", limits: { perDay: 10, perSecond: 100 } },
    );
    const email = {
      from: "noreply@sender-domain.dev",
      to: ["person@simulator.amazonses.com"],
      subject: "Hello",
      text: "Hello",
    };
    expect(await send(email)).toMatchObject({ kind: "provider_accepted" });
    await standing.record({
      supplier: "ses",
      id: "c1",
      kind: "complaint",
      counts: true,
      recipients: email.to,
    });
    expect(await send(email)).toMatchObject({ code: "E_RECIPIENT_SUPPRESSED" });
    expect(await standing.status("ses")).toMatchObject({
      sent: 1,
      complaints: 1,
    });
  });
});
