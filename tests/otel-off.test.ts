// The SDK starts no OpenTelemetry for this worker, so it registers no context manager and no
// logger: the default drain still reaches the engine through its log functions. A file of its
// own, so no other worker in this process has started OpenTelemetry.
import { initLogger } from "evlog";
import { registerWorker } from "iii-sdk";
import type { IIIClient } from "iii-sdk";
import { afterAll, beforeAll, describe, expect, it } from "vitest";

import { createIIIDrain, withEvlog } from "../src/index.ts";
import { startFakeEngine } from "./fake-engine.ts";
import type { FakeEngine } from "./fake-engine.ts";
import { defined, recordingDrain } from "./support.ts";

let engine: FakeEngine;
let client: IIIClient;

beforeAll(async () => {
  engine = await startFakeEngine();
  client = registerWorker(engine.url, {
    enableMetricsReporting: false,
    otel: { enabled: false },
  });
});

afterAll(async () => {
  await client.shutdown();
  await engine.close();
});

describe("createIIIDrain with OpenTelemetry off for the worker", () => {
  it("sends each event to engine::log, without trace ids", async () => {
    initLogger({ env: { service: "iii-test" }, pretty: false });
    const seen = recordingDrain();
    const toEngine = createIIIDrain(client);
    withEvlog(client, {
      drain: async (ctx) => {
        seen.drain(ctx);
        await toEngine(ctx);
      },
    }).registerFunction("orders::untraced", () => null);

    await engine.invoke("orders::untraced", {});

    const event = await seen.event((e) => e.path === "orders::untraced");
    expect(event).not.toHaveProperty("traceId");

    const logOf = () =>
      engine.engineLogs.find(
        (log) => log.payload.data.path === "orders::untraced"
      );

    await engine.when(() => logOf() !== undefined);
    const call = defined(logOf(), "the engine log call");
    expect(call.functionId).toBe("engine::log::info");
    expect(call.payload).not.toHaveProperty("trace_id");
  });
});
