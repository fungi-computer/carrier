import type { D1Database } from "@cloudflare/workers-types";

import type { Row } from "./internal/post-sql.js";
import {
  openStanding,
  type EmailStanding,
  type StandingOptions,
} from "./internal/standing.js";
import { sqliteStatement, standingSchema } from "./internal/standing-sql.js";

/** Carrier-owned D1 schema, applied by the deployment migration owner. */
export const standingD1Schema: readonly string[] = standingSchema;

/** Keep the standing in D1; each change is one atomic batch. */
export function createD1Standing(
  options: StandingOptions & Readonly<{ database: D1Database }>,
): EmailStanding {
  const { database } = options;
  return openStanding(async (statements) => {
    const results = await database.batch<Row>(
      statements.map((statement) => {
        const { text, values } = sqliteStatement(statement);
        return database.prepare(text).bind(...values);
      }),
    );
    return results.map((result) => result.results);
  }, options);
}
