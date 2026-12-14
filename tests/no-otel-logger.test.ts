// No worker in this file starts OpenTelemetry, so `@iii-dev/helpers` has no logger to give.
import { registerWorker } from "iii-sdk";
import { afterEach, describe, expect, it, vi } from "vitest";

import { createIIIDrain } from "../src/index.ts";
import { startFakeEngine } from "./fake-engine.ts";
import { makeContext, makeWideEvent } from "./support.ts";

afterEach(() => {
  vi.restoreAllMocks();
});

describe("createIIIDrain in opentelemetry mode without an OpenTelemetry logger", () => {
  it("warns once and sends nothing", async () => {
    const engine = await startFakeEngine();

    const client = registerWorker(engine.url, {
      enableMetricsReporting: false,
      otel: { enabled: false },
    });

    const warn = vi.spyOn(console, "warn");
    const error = vi.spyOn(console, "error");

    try {
      const drain = createIIIDrain(client, { mode: "opentelemetry" });

      await drain(makeContext(makeWideEvent()));
      await drain(makeContext(makeWideEvent()));

      expect(warn).toHaveBeenCalledTimes(1);
      expect(String(warn.mock.calls[0]?.[0])).toContain(
        "[evlog-iii] No OpenTelemetry logger"
      );
      expect(error).not.toHaveBeenCalled();
      expect(engine.engineLogs).toHaveLength(0);
      expect(engine.logRecords).toHaveLength(0);
    } finally {
      await client.shutdown();
      await engine.close();
    }
  });
});
