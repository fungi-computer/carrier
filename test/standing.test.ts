import { fromNodeSqlite } from "@fungi.computer/watchdog/node-sqlite";
import { DatabaseSync } from "node:sqlite";
import { afterEach, describe, expect, it, vi } from "vitest";

import { createSqliteStanding } from "../src/standing.js";
import { standingLaws } from "./standing-laws.fixture.js";

afterEach(() => {
  vi.restoreAllMocks();
});

describe("standing in SQLite", () => {
  standingLaws(() => {
    const storage = fromNodeSqlite(new DatabaseSync(":memory:"));
    return Promise.resolve((options) =>
      createSqliteStanding({ ...options, storage }),
    );
  });
});

it("sends nothing, and says why, when the list cannot be read", async () => {
  const errors = vi.spyOn(console, "error").mockReturnValue();
  const database = new DatabaseSync(":memory:");
  const standing = createSqliteStanding({ storage: fromNodeSqlite(database) });
  const sent = vi.fn();
  const send = standing.guard(sent, { name: "ses" });
  database.close();
  expect(
    await send({
      from: "noreply@sender-domain.dev",
      to: ["person@simulator.amazonses.com"],
      subject: "s",
      text: "t",
    }),
  ).toEqual({
    kind: "provider_rejected",
    code: "E_STANDING_UNAVAILABLE",
    class: "paused",
  });
  expect(sent).not.toHaveBeenCalled();
  expect(JSON.stringify(errors.mock.calls)).not.toContain(
    "person@simulator.amazonses.com",
  );
});

it.each([
  { perDay: 0, perSecond: 1 },
  { perDay: 1, perSecond: 1 },
  { perDay: 1.5, perSecond: 1 },
  { perDay: 10, perSecond: 0 },
  { perDay: Number.NaN, perSecond: 1 },
])("refuses unusable limits %j at once", (limits) => {
  const database = new DatabaseSync(":memory:");
  const standing = createSqliteStanding({ storage: fromNodeSqlite(database) });
  expect(() => standing.guard(vi.fn(), { name: "ses", limits })).toThrow(
    "sending limits",
  );
  database.close();
});

it("refuses limits without a way to tell who is proven", () => {
  const database = new DatabaseSync(":memory:");
  const standing = createSqliteStanding({ storage: fromNodeSqlite(database) });
  expect(() =>
    standing.guard(vi.fn(), {
      name: "ses",
      limits: { perDay: 10, perSecond: 1 },
    }),
  ).toThrow("proven");
  database.close();
});
