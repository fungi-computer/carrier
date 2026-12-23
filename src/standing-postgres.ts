import type { Row } from "./internal/post-sql.js";
import {
  openStanding,
  type EmailStanding,
  type StandingOptions,
} from "./internal/standing.js";
import { standingSchema } from "./internal/standing-sql.js";

/** Carrier-owned PostgreSQL schema, applied by the deployment migration owner. */
export const standingPostgresSchema: readonly string[] = standingSchema;

/** Lends one client for one short transaction; a `pg` `Pool` is one. */
export type StandingPostgresDatabase = Readonly<{
  /** Borrow a client; it is released before the call that borrowed it answers. */
  connect: () => Promise<
    Readonly<{
      /** Run one statement with `$1`-style parameters. */
      query: (
        text: string,
        values?: (string | number | null)[],
      ) => Promise<Readonly<{ rows: readonly Row[] }>>;
      /** Called once; an error means the client must not be used again. */
      release: (error?: Error) => void;
    }>
  >;
}>;

/** Keep the standing in PostgreSQL; each change is one transaction. */
export function createPostgresStanding(
  options: StandingOptions & Readonly<{ database: StandingPostgresDatabase }>,
): EmailStanding {
  return openStanding(async (statements) => {
    const client = await options.database.connect();
    let failure: Error | undefined;
    try {
      await client.query("BEGIN");
      const results: (readonly Row[])[] = [];
      for (const { text, values } of statements)
        results.push((await client.query(text, [...values])).rows);
      await client.query("COMMIT");
      return results;
    } catch (cause) {
      // The client is dropped below, which also ends its transaction.
      failure = cause instanceof Error ? cause : new Error("Query failed");
      throw cause;
    } finally {
      client.release(failure);
    }
  }, options);
}
