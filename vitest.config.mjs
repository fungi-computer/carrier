import { hangLimits } from "../../tooling/repository/scripts/test-limits.mjs";
import { defineConfig } from "vitest/config";

export default defineConfig({
  test: {
    ...hangLimits,
    include: ["test/*.test.ts", "test/*.test.mjs"],
    exclude: ["test/*.cloudflare.test.mjs"],
  },
});
