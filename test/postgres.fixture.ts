import { execFileSync } from "node:child_process";
import { existsSync, mkdirSync, mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { resolve } from "node:path";
import { Pool } from "pg";

const root = process.env.BOTANICAL_TEST_POSTGRES_ROOT ?? "/";
const bin = resolve(root, "usr/lib/postgresql/16/bin");
const quiet = { stdio: "ignore", timeout: 20_000 } as const;

/** An isolated PostgreSQL 16 on a private socket; `stop` always removes it. */
export function startPostgres() {
  const scratch = resolve("../../.botanical/carrier-post");
  mkdirSync(scratch, { recursive: true });
  const directory = mkdtempSync(`${scratch}/pg-`);
  const socketDirectory = mkdtempSync(resolve(tmpdir(), "carrier-post-"));
  const data = `${directory}/data`;
  const stopServer = () => {
    try {
      if (existsSync(`${data}/postmaster.pid`))
        execFileSync(
          `${bin}/pg_ctl`,
          ["-D", data, "-m", "fast", "-w", "stop"],
          quiet,
        );
    } finally {
      rmSync(directory, { recursive: true, force: true });
      rmSync(socketDirectory, { recursive: true, force: true });
    }
  };
  try {
    execFileSync(
      `${bin}/initdb`,
      [
        "-D",
        data,
        "-L",
        resolve(root, "usr/share/postgresql/16"),
        "-U",
        "postgres",
        "--auth=trust",
      ],
      quiet,
    );
    execFileSync(
      `${bin}/pg_ctl`,
      [
        "-D",
        data,
        "-l",
        `${directory}/server.log`,
        "-o",
        `-h '' -k ${socketDirectory}`,
        "-w",
        "start",
      ],
      quiet,
    );
  } catch (cause) {
    stopServer();
    throw cause;
  }
  const pool = new Pool({
    host: socketDirectory,
    user: "postgres",
    database: "postgres",
  });
  const poolErrors: Error[] = [];
  // Record, never ignore: an idle client dying is a test failure.
  pool.on("error", (error) => poolErrors.push(error));
  return {
    pool,
    stop: async () => {
      try {
        // End every client before the server goes away, so none is killed (57P01).
        await pool.end();
      } finally {
        stopServer();
      }
      const [firstError] = poolErrors;
      if (firstError !== undefined) throw firstError;
    },
  };
}
