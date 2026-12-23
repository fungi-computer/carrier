import type { WatchdogSqliteOwner } from "@fungi.computer/watchdog";
import * as Schema from "effect/Schema";

import {
  openStanding,
  type EmailStanding,
  type StandingOptions,
} from "./internal/standing.js";
import { sqliteStatement, standingSchema } from "./internal/standing-sql.js";

export type {
  EmailFeedback,
  EmailStanding,
  GuardedSupplier,
  NewAddresses,
  SendingLimits,
  StandingCounts,
  StandingOptions,
  StandingPause,
  SupplierStanding,
  SuppressionReason,
} from "./internal/standing.js";

const decodeRow = Schema.decodeUnknownSync(
  Schema.Record(
    Schema.String,
    Schema.Union([Schema.String, Schema.Number, Schema.Null]),
  ),
);

/**
 * Keep the standing in SQLite, such as a Durable Object's `ctx.storage`. It
 * creates its own tables, and may share the store with a Carrier.
 */
export function createSqliteStanding(
  options: StandingOptions & Readonly<{ storage: WatchdogSqliteOwner }>,
): EmailStanding {
  const { storage } = options;
  storage.transactionSync(() => {
    for (const statement of standingSchema) storage.sql.exec(statement);
  });
  return openStanding(
    (statements) =>
      Promise.resolve().then(() =>
        storage.transactionSync(() =>
          statements.map((statement) => {
            const { text, values } = sqliteStatement(statement);
            return storage.sql
              .exec(text, ...values)
              .toArray()
              .map((row) => decodeRow(row));
          }),
        ),
      ),
    options,
  );
}
