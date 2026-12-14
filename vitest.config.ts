import { defineConfig } from "vitest/config";

// Each test file runs in a process of its own: the SDK's OpenTelemetry setup is per process, and
// one file runs a worker with it off.
export default defineConfig({
  test: {
    include: ["tests/**/*.test.ts"],
    isolate: true,
    maxWorkers: 2,
    pool: "forks",
  },
});
