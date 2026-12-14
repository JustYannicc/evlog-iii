// createIIIDrain on the real SDK, connected to a fake engine that keeps every `engine::log::*`
// call and every OpenTelemetry log record the worker sends.
import { createError, initLogger } from "evlog";
import type { DrainContext } from "evlog";
import { createDrainPipeline } from "evlog/pipeline";
import { composeDrains, OTEL_SEVERITY_NUMBER } from "evlog/toolkit";
import type { IIIClient, JsonValue } from "iii-sdk";
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";

import { createIIIDrain, useLogger, withEvlog } from "../src/index.ts";
import type { EvlogIIIOptions } from "../src/index.ts";
import type {
  EngineLogCall,
  FakeEngine,
  OtlpLogRecord,
} from "./fake-engine.ts";
import {
  defined,
  makeContext,
  makeWideEvent,
  recordingDrain,
} from "./support.ts";
import {
  PARENT_SPAN_ID,
  startTracedWorker,
  TRACE_ID,
  traceparent,
} from "./worker.ts";

let engine: FakeEngine;
let client: IIIClient;
let close: () => Promise<void>;

beforeAll(async () => {
  ({ client, close, engine } = await startTracedWorker());
});

afterAll(async () => {
  await close();
});

beforeEach(() => {
  initLogger({ env: { service: "iii-test" }, pretty: false });
});

const register = (
  functionId: string,
  handler: () => JsonValue,
  options: EvlogIIIOptions = {}
) =>
  withEvlog(client, { workerName: "orders", ...options }).registerFunction(
    functionId,
    handler
  );

const logsOf = (path: string): EngineLogCall[] =>
  engine.engineLogs.filter((log) => log.payload.data.path === path);

/** Wait for the first `engine::log::*` call `predicate` matches, and return it. */
const engineLog = async (predicate: (log: EngineLogCall) => boolean) => {
  await engine.when(() => engine.engineLogs.some(predicate));

  return defined(engine.engineLogs.find(predicate), "an engine log call");
};

const logOf = async (path: string) =>
  await engineLog((log) => log.payload.data.path === path);

/** Whether a record's body, the event's JSON, has `path`. */
const isRecordOf = (record: OtlpLogRecord, path: string) =>
  record.body.stringValue.includes(`"path":"${path}"`);

const recordsOf = (path: string) =>
  engine.logRecords.filter((record) => isRecordOf(record, path));

/** Wait for the first OpenTelemetry log record of `path`, and return it. */
const recordOf = async (path: string) => {
  await engine.when(() => recordsOf(path).length > 0);

  return defined(recordsOf(path)[0], "a log record");
};

const attributeKeys = (record: OtlpLogRecord) =>
  record.attributes.map((attribute) => attribute.key);

describe("createIIIDrain", () => {
  it("calls engine::log for the event level, in the event trace, with its timestamp and level in the data", async () => {
    const seen = recordingDrain();
    register(
      "orders::shipped",
      () => {
        useLogger().set({ shipment: { carrier: "post", tracking: undefined } });

        return null;
      },
      { drain: composeDrains([createIIIDrain(client), seen.drain]) }
    );

    await engine.invoke("orders::shipped", {}, { traceparent: traceparent() });

    const call = await logOf("orders::shipped");
    expect(call.functionId).toBe("engine::log::info");
    expect(call.payload).toMatchObject({
      message: "III orders::shipped",
      service_name: "iii-test",
      trace_id: TRACE_ID,
    });
    const event = await seen.event((e) => e.path === "orders::shipped");
    expect(call.payload.span_id).toBe(event.spanId);
    expect(call.payload.data.timestamp).toBe(event.timestamp);
    expect(call.payload.data).toMatchObject({
      level: "info",
      path: "orders::shipped",
      shipment: { carrier: "post" },
    });
    expect(call.payload.data.timestamp).toMatch(/^\d{4}-\d{2}-\d{2}T/u);
    expect(call.payload.data).not.toHaveProperty("traceId");
    expect(call.payload.data).not.toHaveProperty("spanId");
  });

  it("records a failed invocation with engine::log::error, its status in the message", async () => {
    register(
      "orders::refused",
      () => {
        throw createError({ message: "Out of stock", status: 409 });
      },
      { drain: createIIIDrain(client) }
    );

    await engine.invoke("orders::refused", {});

    const call = await logOf("orders::refused");
    expect(call.functionId).toBe("engine::log::error");
    expect(call.payload.message).toBe("III orders::refused (409)");
    expect(call.payload.data).toMatchObject({
      error: { message: "Out of stock" },
      level: "error",
      status: 409,
    });
  });

  it("records a fatal event with engine::log::error and keeps fatal in the data", async () => {
    await createIIIDrain(client)(
      makeContext(makeWideEvent({ level: "fatal", path: "orders::fatal" }))
    );

    const call = await logOf("orders::fatal");
    expect(call.functionId).toBe("engine::log::error");
    expect(call.payload.data.level).toBe("fatal");
  });

  it("sends a batch from a drain pipeline, each call in the trace of its own event", async () => {
    const drain = createDrainPipeline<DrainContext>({
      batch: { intervalMs: 600_000, size: 2 },
    })(createIIIDrain(client));

    register("orders::batched", () => null, { drain });

    // The batch is sent from inside the second invocation, so the first call only keeps its trace if the drain names it.
    await engine.invoke(
      "orders::batched",
      {},
      { traceparent: traceparent("1".repeat(32)) }
    );
    await engine.invoke(
      "orders::batched",
      {},
      { traceparent: traceparent("2".repeat(32)) }
    );

    await engine.when(() => logsOf("orders::batched").length === 2);
    expect(
      new Set(logsOf("orders::batched").map((log) => log.payload.trace_id))
    ).toEqual(new Set(["1".repeat(32), "2".repeat(32)]));
  });

  it("keeps a forked event in the trace of its invocation when another invocation flushes it", async () => {
    const seen = recordingDrain();

    const toEngine = createDrainPipeline<DrainContext>({
      batch: { intervalMs: 600_000, size: 3 },
    })(createIIIDrain(client));

    const drain = composeDrains([toEngine, seen.drain]);
    register(
      "orders::forking",
      () => {
        void defined(useLogger().fork, "fork")("notify", () => {
          useLogger().set({ notified: true });
        });

        return null;
      },
      { drain }
    );
    register("orders::later", () => null, { drain });

    await engine.invoke(
      "orders::forking",
      {},
      { traceparent: traceparent("3".repeat(32)) }
    );
    await seen.event((e) => e.operation === "notify");
    await engine.invoke(
      "orders::later",
      {},
      { traceparent: traceparent("4".repeat(32)) }
    );

    const forked = await engineLog(
      (log) => log.payload.data.operation === "notify"
    );

    expect(forked.payload.trace_id).toBe("3".repeat(32));
  });

  it("keeps a malformed trace id in the data and names no trace", async () => {
    await createIIIDrain(client)(
      makeContext(
        makeWideEvent({
          level: "warn",
          path: "orders::untraced",
          traceId: "not-a-trace-id",
        })
      )
    );

    const call = await logOf("orders::untraced");
    expect(call.functionId).toBe("engine::log::warn");
    expect(call.payload).not.toHaveProperty("trace_id");
    expect(call.payload.data.traceId).toBe("not-a-trace-id");
  });

  it("keeps a span id without a trace id in the data and names neither", async () => {
    await createIIIDrain(client)(
      makeContext(
        makeWideEvent({ path: "orders::traceless", spanId: PARENT_SPAN_ID })
      )
    );

    const call = await logOf("orders::traceless");
    expect(call.payload).not.toHaveProperty("trace_id");
    expect(call.payload).not.toHaveProperty("span_id");
    expect(call.payload.data.spanId).toBe(PARENT_SPAN_ID);
  });

  it("names the trace of an event that has a trace id but no span id", async () => {
    await createIIIDrain(client)(
      makeContext(
        makeWideEvent({ path: "orders::spanless", traceId: TRACE_ID })
      )
    );

    const call = await logOf("orders::spanless");
    expect(call.payload.trace_id).toBe(TRACE_ID);
    expect(call.payload).not.toHaveProperty("span_id");
    expect(call.payload.data).not.toHaveProperty("traceId");
  });
});

describe("createIIIDrain in opentelemetry mode", () => {
  it("keeps the event timestamp and a fatal severity on the record", async () => {
    const timestamp = "2026-12-11T08:00:00.000Z";
    await createIIIDrain(client, { mode: "opentelemetry" })(
      makeContext(
        makeWideEvent({ level: "fatal", path: "orders::otel-fatal", timestamp })
      )
    );

    const record = await recordOf("orders::otel-fatal");
    expect(record.severityText).toBe("FATAL");
    expect(record.severityNumber).toBe(OTEL_SEVERITY_NUMBER.fatal);
    expect(record.timeUnixNano).toBe(String(Date.parse(timestamp) * 1_000_000));
    expect(attributeKeys(record)).not.toContain("level");
    expect(attributeKeys(record)).not.toContain("timestamp");
  });

  it.each([
    {
      ids: { spanId: "b".repeat(16) },
      path: "orders::otel-span-id-without-trace-id",
    },
    {
      ids: { spanId: "c".repeat(16), traceId: "not-a-trace" },
      path: "orders::otel-malformed-trace-id",
    },
  ])(
    "keeps both ids as attributes and joins the active trace for $path",
    async ({ ids, path }) => {
      register(path, () => null, {
        drain: createIIIDrain(client, { mode: "opentelemetry" }),
        enrich: ({ event }) => {
          delete event.traceId;
          Object.assign(event, ids);
        },
      });

      await engine.invoke(path, {}, { traceparent: traceparent() });

      const record = await recordOf(path);
      expect(record.traceId).toBe(TRACE_ID);
      expect(record.spanId).not.toBe(ids.spanId);
      expect(attributeKeys(record)).toEqual(
        expect.arrayContaining(Object.keys(ids))
      );
    }
  );

  it("sends each event through the SDK logger as a record in the event trace", async () => {
    const seen = recordingDrain();
    register(
      "orders::otel",
      () => {
        useLogger().set({ shipment: { carrier: "post", tracking: undefined } });

        return null;
      },
      {
        drain: composeDrains([
          createIIIDrain(client, { mode: "opentelemetry" }),
          seen.drain,
        ]),
      }
    );

    await engine.invoke("orders::otel", {}, { traceparent: traceparent() });

    const record = await recordOf("orders::otel");
    const event = await seen.event((e) => e.path === "orders::otel");
    expect(record.traceId).toBe(TRACE_ID);
    expect(record.spanId).toBe(event.spanId);
    expect(record.severityText).toBe("INFO");
    expect(attributeKeys(record)).toEqual(
      expect.arrayContaining(["path", "iii", "shipment"])
    );
    expect(attributeKeys(record)).not.toContain("traceId");

    const shipment = defined(
      record.attributes.find((attribute) => attribute.key === "shipment"),
      "the shipment attribute"
    );

    expect(
      shipment.value.kvlistValue?.values.map((value) => value.key)
    ).toEqual(["carrier"]);
  });

  it("keeps each batched record in the trace of its own event", async () => {
    const drain = createDrainPipeline<DrainContext>({
      batch: { intervalMs: 600_000, size: 2 },
    })(createIIIDrain(client, { mode: "opentelemetry" }));

    register("orders::otel-batched", () => null, { drain });

    await engine.invoke(
      "orders::otel-batched",
      {},
      { traceparent: traceparent("5".repeat(32)) }
    );
    await engine.invoke(
      "orders::otel-batched",
      {},
      { traceparent: traceparent("6".repeat(32)) }
    );

    await engine.when(() => recordsOf("orders::otel-batched").length === 2);
    expect(
      new Set(recordsOf("orders::otel-batched").map((record) => record.traceId))
    ).toEqual(new Set(["5".repeat(32), "6".repeat(32)]));
  });
});
