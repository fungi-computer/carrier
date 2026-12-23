import { fromNodeSqlite } from "@fungi.computer/watchdog/node-sqlite";
import { DatabaseSync } from "node:sqlite";

// Real in-memory SQLite and a stored alarm stand in for one Durable Object;
// the native fixture qualifies the runtime itself.
export function durableObjectStorage() {
  const database = new DatabaseSync(":memory:");
  let alarm = null;
  let depth = 0;
  const atomic = (operation) => {
    const name = `fixture_${depth++}`;
    database.exec(`SAVEPOINT ${name}`);
    const settle = (commit) => {
      depth--;
      if (!commit) database.exec(`ROLLBACK TO ${name}`);
      database.exec(`RELEASE ${name}`);
    };
    try {
      const result = operation();
      if (result instanceof Promise)
        return result.then(
          (value) => (settle(true), value),
          (error) => {
            settle(false);
            throw error;
          },
        );
      settle(true);
      return result;
    } catch (error) {
      settle(false);
      throw error;
    }
  };
  return {
    ...fromNodeSqlite(database),
    transaction: (operation) => atomic(operation),
    getAlarm: async () => alarm,
    setAlarm: async (when) => {
      alarm = Number(when);
    },
    deleteAlarm: async () => {
      alarm = null;
    },
    close: () => database.close(),
  };
}
