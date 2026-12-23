import { afterAll, beforeAll, describe, expect, it } from "vitest";

import {
  createPostgresStanding,
  standingPostgresSchema,
} from "../src/standing-postgres.js";
import { startPostgres } from "./postgres.fixture.js";
import { standingLaws } from "./standing-laws.fixture.js";

let postgres: ReturnType<typeof startPostgres> | undefined;
beforeAll(() => {
  postgres = startPostgres();
}, 30_000);
afterAll(() => postgres?.stop());

async function database() {
  if (postgres === undefined)
    throw new Error("Postgres fixture was not started");
  const { pool } = postgres;
  await pool.query("DROP SCHEMA public CASCADE");
  await pool.query("CREATE SCHEMA public");
  for (const statement of standingPostgresSchema) await pool.query(statement);
  return pool;
}

describe("standing in PostgreSQL", () => {
  standingLaws(async () => {
    const pool = await database();
    return (options) => createPostgresStanding({ ...options, database: pool });
  });
});

it("logs who released an address and who resumed, without the address", async () => {
  const pool = await database();
  const standing = createPostgresStanding({ database: pool, now: () => 1_000 });
  await standing.record({
    supplier: "ses",
    id: "b1",
    kind: "bounce",
    counts: true,
    recipients: ["gone@simulator.amazonses.com"],
  });
  await standing.release("gone@simulator.amazonses.com", "levi");
  await standing.resume("ses", "levi");
  // SAFETY: Vitest types its asymmetric matchers as `any`.
  const hashed = expect.stringMatching(/^[0-9a-f]{64}$/u) as unknown;
  const { rows } = await pool.query(
    "SELECT actor,action,subject,changed,at FROM carrier_standing_log ORDER BY action",
  );
  expect(rows).toEqual([
    {
      actor: "levi",
      action: "release",
      subject: hashed,
      changed: 1,
      at: 1_000,
    },
    { actor: "levi", action: "resume", subject: "ses", changed: 0, at: 1_000 },
  ]);
});

it("rolls the whole change back when one statement fails", async () => {
  const pool = await database();
  const standing = createPostgresStanding({ database: pool });
  await pool.query("DROP TABLE carrier_standing_sends");
  await expect(
    standing.record({
      supplier: "ses",
      id: "b1",
      kind: "bounce",
      counts: true,
      recipients: ["gone@simulator.amazonses.com"],
    }),
  ).rejects.toThrow("carrier_standing_sends");
  expect(await standing.suppression("gone@simulator.amazonses.com")).toBeNull();
});
