// withEvlog on the real SDK, connected to a fake engine over a WebSocket.
import { createError, initLogger } from "evlog";
import type { DrainContext } from "evlog";
import { createDrainPipeline } from "evlog/pipeline";
import { registerWorker } from "iii-sdk";
import type { IIIClient, JsonValue } from "iii-sdk";
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";

import { createIIIDrain, useLogger, withEvlog } from "../src/index.ts";
import type { EvlogIIIOptions } from "../src/index.ts";
import { startFakeEngine } from "./fake-engine.ts";
import type { FakeEngine } from "./fake-engine.ts";
import { defined, recordingDrain } from "./support.ts";
import { startTracedWorker, TRACE_ID, traceparent } from "./worker.ts";

const TRACEPARENT = traceparent();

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

const register = <TInput>(
  functionId: string,
  handler: (data: TInput) => JsonValue | Promise<JsonValue>,
  options: EvlogIIIOptions = {}
) =>
  withEvlog(client, { workerName: "orders", ...options }).registerFunction(
    functionId,
    handler
  );

/** The `iii` object of an event, which an enrich may write into. */
interface WritableIII {
  touched?: boolean;
}

const isWritableIII = (value: unknown): value is WritableIII =>
  typeof value === "object" && value !== null;

/** What the tests throw: a number, an object with an error's fields, or a function. */
type Thrown = number | ThrownFields | (() => void);

interface ThrownFields {
  /** `null` in an object literal leaves it without a prototype. */
  __proto__?: null;
  message?: string;
  status?: number;
  why?: string;
}

/**
 * A handler that throws `reason` as it is, whatever it is: code that calls `throwIfAborted()`
 * throws its signal's reason unchanged, which is how a handler comes to throw what is not an Error.
 */
const throwing = (reason: Thrown) => (): JsonValue => {
  AbortSignal.abort(reason).throwIfAborted();

  return null;
};

/** Whether two reads of `currentInvocation` give the same function. */
const sameCurrentInvocation = (first: IIIClient, second: IIIClient) =>
  first.currentInvocation === second.currentInvocation;

describe("withEvlog", () => {
  it("emits one wide event per invocation with the function, invocation and caller", async () => {
    const seen = recordingDrain();
    register("orders::create", () => ({ ok: true }), { drain: seen.drain });

    const caller = {
      function_id: "api::checkout",
      invocation_id: "inv-parent",
      parent: {
        function_id: "http::on-request",
        invocation_id: "inv-root",
        worker_name: "gateway",
      },
      worker_id: "w-2",
      worker_name: "api",
    };

    const { result, invocationId } = await engine.invoke(
      "orders::create",
      {},
      { caller }
    );

    expect(result).toEqual({ ok: true });
    const event = await seen.event((e) => e.path === "orders::create");
    expect(seen.contexts).toHaveLength(1);
    expect(event).toMatchObject({
      iii: {
        caller: {
          functionId: "api::checkout",
          invocationId: "inv-parent",
          parent: {
            functionId: "http::on-request",
            invocationId: "inv-root",
            workerName: "gateway",
          },
          workerId: "w-2",
          workerName: "api",
        },
        worker: "orders",
      },
      level: "info",
      method: "III",
      path: "orders::create",
      requestId: invocationId,
    });
  });

  it.each([
    { dispatch: "auto" as const, routed: 0, where: "in-process" },
    { dispatch: "remote" as const, routed: 1, where: "through the engine" },
  ])(
    "puts a call between functions $where in one trace, with the caller on the callee",
    async ({ dispatch, routed }) => {
      const seen = recordingDrain();

      const iii = withEvlog(client, {
        drain: seen.drain,
        workerName: "orders",
      });

      iii.registerFunction(`orders::reserve-${dispatch}`, () => {
        useLogger().set({ stock: { reserved: true } });

        return { reserved: true };
      });
      iii.registerFunction(`orders::place-${dispatch}`, async () => {
        const reserved = await iii.call<JsonValue, JsonValue>({
          dispatch,
          function_id: `orders::reserve-${dispatch}`,
          payload: {},
        });

        useLogger().set({ order: { placed: true } });

        return reserved;
      });
      await engine.confirmed(`orders::reserve-${dispatch}`);
      const routedBefore = engine.routedCalls();

      const { result, invocationId } = await engine.invoke(
        `orders::place-${dispatch}`,
        {},
        { traceparent: TRACEPARENT }
      );

      expect(result).toEqual({ reserved: true });
      expect(engine.routedCalls() - routedBefore).toBe(routed);

      const place = await seen.event(
        (e) => e.path === `orders::place-${dispatch}`
      );

      const reserve = await seen.event(
        (e) => e.path === `orders::reserve-${dispatch}`
      );

      expect(reserve.traceId).toBe(TRACE_ID);
      expect(place.traceId).toBe(TRACE_ID);
      expect(reserve.spanId).not.toBe(place.spanId);
      expect(reserve.iii).toMatchObject({
        caller: { functionId: `orders::place-${dispatch}`, invocationId },
      });
      // Each invocation keeps its own fields, even when the callee runs in-process inside the caller.
      expect(reserve).toMatchObject({ stock: { reserved: true } });
      expect(reserve).not.toHaveProperty("order");
      expect(place).toMatchObject({ order: { placed: true } });
      expect(place).not.toHaveProperty("stock");
    }
  );

  it("records the observer activation an invocation belongs to", async () => {
    const seen = recordingDrain();
    register("orders::on-created", () => null, { drain: seen.drain });

    await engine.invoke(
      "orders::on-created",
      {},
      { activation: { activation_id: "act-1", observer_id: "obs-1" } }
    );

    const event = await seen.event((e) => e.path === "orders::on-created");
    expect(event.iii).toMatchObject({
      activation: { activationId: "act-1", observerId: "obs-1" },
    });
  });

  it("puts the event in the trace of the SDK execute span", async () => {
    const seen = recordingDrain();
    register("orders::traced", () => null, { drain: seen.drain });

    await engine.invoke("orders::traced", {}, { traceparent: TRACEPARENT });

    const event = await seen.event((e) => e.path === "orders::traced");
    expect(event.traceId).toBe(TRACE_ID);

    const executeSpan = () =>
      engine.spans.find((span) => span.name === "execute orders::traced");

    await engine.when(() => executeSpan() !== undefined);
    const execute = defined(executeSpan(), "the execute span");
    expect(execute.traceId).toBe(TRACE_ID);
    expect(event.spanId).toBe(execute.spanId);
  });

  it("returns the invocation logger from useLogger() across async boundaries", async () => {
    const seen = recordingDrain();
    register(
      "orders::lookup",
      async (input: { sku: string }) => {
        useLogger().set({ order: { sku: input.sku } });
        await Promise.resolve();
        useLogger().set({ order: { found: true } });

        return { found: true };
      },
      { drain: seen.drain }
    );

    await engine.invoke("orders::lookup", { sku: "sku_1" });

    const event = await seen.event((e) => e.path === "orders::lookup");
    expect(event.order).toEqual({ found: true, sku: "sku_1" });
  });

  it("throws from useLogger() outside an invocation", () => {
    expect(() => useLogger()).toThrow(
      "[evlog] useLogger() was called outside of an evlog iii function handler"
    );
  });

  it("records a thrown error on the event and still fails the invocation", async () => {
    const seen = recordingDrain();
    register(
      "orders::fail",
      () => {
        throw createError({
          message: "Out of stock",
          status: 409,
          why: "No units left",
        });
      },
      { drain: seen.drain }
    );

    const { error } = await engine.invoke("orders::fail", {});

    expect(defined(error, "the invocation's error").message).toContain(
      "Out of stock"
    );
    const event = await seen.event((e) => e.path === "orders::fail");
    expect(event.level).toBe("error");
    expect(event.status).toBe(409);
    expect(event.error).toMatchObject({
      message: "Out of stock",
      why: "No units left",
    });
  });

  it("gives each forked event its own iii fields", async () => {
    const seen = recordingDrain();
    register(
      "orders::two-forks",
      () => {
        const fork = defined(useLogger().fork, "fork");
        void fork("first", () => {});
        void fork("second", () => {});

        return null;
      },
      {
        drain: seen.drain,
        enrich: ({ event }) => {
          if (event.operation === "first" && isWritableIII(event.iii)) {
            event.iii.touched = true;
          }
        },
      }
    );

    await engine.invoke("orders::two-forks", {});

    await seen.event((e) => e.operation === "second");
    await seen.event((e) => e.operation === "first");
    expect(seen.find((e) => e.operation === "first")?.iii).toEqual({
      touched: true,
      worker: "orders",
    });
    expect(seen.find((e) => e.operation === "second")?.iii).toEqual({
      worker: "orders",
    });
  });

  it("records a thrown value that is not an Error as a failed invocation", async () => {
    const seen = recordingDrain();
    register("orders::reject", throwing(0), {
      drain: seen.drain,
    });

    const { error } = await engine.invoke("orders::reject", {});

    expect(error).toBeDefined();
    const event = await seen.event((e) => e.path === "orders::reject");
    expect(event.level).toBe("error");
    expect(event.error).toMatchObject({ message: "0" });
  });

  it("keeps the fields of a thrown error-like object", async () => {
    const seen = recordingDrain();
    register(
      "orders::refuse",
      throwing({
        message: "Out of stock",
        status: 409,
        why: "No units left",
      }),
      { drain: seen.drain }
    );

    await engine.invoke("orders::refuse", {});

    const event = await seen.event((e) => e.path === "orders::refuse");
    expect(event.level).toBe("error");
    expect(event.status).toBe(409);
    expect(event.error).toMatchObject({
      message: "Out of stock",
      why: "No units left",
    });
  });

  it("records a thrown object without a message, or without a prototype, with its fields", async () => {
    const seen = recordingDrain();
    register("orders::gone", throwing({ status: 404, why: "gone" }), {
      drain: seen.drain,
    });
    register("orders::bare", throwing({ __proto__: null, status: 410 }), {
      drain: seen.drain,
    });

    await engine.invoke("orders::gone", {});
    await engine.invoke("orders::bare", {});

    await seen.received(2);
    expect(seen.find((e) => e.path === "orders::gone")).toMatchObject({
      error: { why: "gone" },
      level: "error",
      status: 404,
    });
    expect(seen.find((e) => e.path === "orders::bare")).toMatchObject({
      level: "error",
      status: 410,
    });
  });

  it("records a thrown function without turning it into a string", async () => {
    const seen = recordingDrain();

    const thrown = Object.assign(() => {}, {
      [Symbol.toPrimitive]: () => {
        throw new Error("no primitive");
      },
    });

    register("orders::odd", throwing(thrown), {
      drain: seen.drain,
    });

    // What the caller receives is the SDK's account of the value; evlog-iii re-throws it unchanged.
    await engine.invoke("orders::odd", {});

    const event = await seen.event((e) => e.path === "orders::odd");
    expect(event).toMatchObject({ level: "error", status: 500 });
    expect(event.error).toBeDefined();
  });

  it("runs a function left out by exclude without an event", async () => {
    const seen = recordingDrain();
    let runs = 0;
    register(
      "orders::ping",
      () => {
        runs += 1;

        return "pong";
      },
      { drain: seen.drain, exclude: ["orders::ping"] }
    );

    const { result } = await engine.invoke("orders::ping", {});

    expect(result).toBe("pong");
    expect(runs).toBe(1);
    expect(seen.contexts).toHaveLength(0);
  });

  it("records an audit from a function left out by exclude", async () => {
    const seen = recordingDrain();
    register(
      "orders::refund",
      () => {
        useLogger().audit({
          action: "order.refund",
          actor: { id: "u_1", type: "user" },
          outcome: "success",
        });

        return null;
      },
      { drain: seen.drain, exclude: ["orders::refund"] }
    );

    await engine.invoke("orders::refund", {});

    const event = await seen.event((e) => e.path === "orders::refund");
    expect(event.audit).toMatchObject({
      action: "order.refund",
      outcome: "success",
    });
  });

  it("applies routes service overrides to function ids", async () => {
    const seen = recordingDrain();
    register("billing::charge", () => null, {
      drain: seen.drain,
      routes: { "billing::*": { service: "billing" } },
    });

    await engine.invoke("billing::charge", {});

    const event = await seen.event((e) => e.path === "billing::charge");
    expect(event.service).toBe("billing");
  });

  it("lets keep force an event that sampling drops, and runs enrich before drain", async () => {
    initLogger({
      env: { service: "iii-test" },
      pretty: false,
      sampling: { rates: { info: 0 } },
    });
    const seen = recordingDrain();
    const kept: string[] = [];

    const options: EvlogIIIOptions = {
      drain: seen.drain,
      enrich: ({ event }) => {
        event.enriched = true;
      },
      keep: (ctx) => {
        kept.push(`${ctx.method} ${ctx.path}`);

        if (ctx.path === "orders::kept") {
          ctx.shouldKeep = true;
        }
      },
    };

    register("orders::kept", () => null, options);
    register("orders::sampled-out", () => null, options);

    await engine.invoke("orders::sampled-out", {});
    await engine.invoke("orders::kept", {});

    await seen.received(1);
    expect(kept).toContain("III orders::kept");
    expect(seen.contexts).toHaveLength(1);
    expect(seen.find((e) => e.path === "orders::kept")?.enriched).toBe(true);
  });

  it("keeps the invocation result when the drain throws", async () => {
    let drained = 0;
    register("orders::resilient", () => "done", {
      drain: () => {
        drained += 1;
        throw new Error("drain down");
      },
    });

    const { result } = await engine.invoke("orders::resilient", {});

    expect(result).toBe("done");
    expect(drained).toBe(1);
  });

  it("exposes log.fork() for work that outlives the invocation", async () => {
    const seen = recordingDrain();
    register(
      "orders::forked",
      () => {
        void defined(useLogger().fork, "fork")("reindex", () => {
          useLogger().set({ reindexed: true });
        });

        return null;
      },
      { drain: seen.drain }
    );

    const { invocationId } = await engine.invoke("orders::forked", {});

    const child = await seen.event((e) => e.operation === "reindex");
    expect(child.reindexed).toBe(true);
    expect(child._parentRequestId).toBe(invocationId);
    expect(child.iii).toEqual({ worker: "orders" });
  });

  it("passes the caller metadata and the registration options through", async () => {
    withEvlog(client).registerFunction(
      "orders::metadata",
      (_data: JsonValue, metadata) => metadata ?? null,
      { description: "Echoes metadata" }
    );
    await engine.confirmed("orders::metadata");

    const { result } = await engine.invoke(
      "orders::metadata",
      {},
      { metadata: { tenant: "t1" } }
    );

    expect(result).toEqual({ tenant: "t1" });
    expect(engine.registration("orders::metadata")).toMatchObject({
      description: "Echoes metadata",
    });
  });

  it("passes other methods through to the client, one wrapper per method", async () => {
    const wrapped = withEvlog(client);
    wrapped.registerFunction(
      "orders::where",
      () => wrapped.currentInvocation()?.function_id ?? null
    );

    const { result } = await engine.invoke("orders::where", {});

    expect(result).toBe("orders::where");
    expect(wrapped.currentInvocation()).toBeUndefined();
    expect(sameCurrentInvocation(wrapped, wrapped)).toBe(true);
  });

  it("keeps a chained registerFunction on the wrapped client", async () => {
    const seen = recordingDrain();
    const wrapped = withEvlog(client, { drain: seen.drain });
    const chained = wrapped.onObserverAdded("orders::chained", () => {});
    expect(chained).toBe(wrapped);
    chained.registerFunction("orders::chained", () => null);

    await engine.invoke("orders::chained", {});

    const event = await seen.event((e) => e.path === "orders::chained");
    expect(event.path).toBe("orders::chained");
  });

  it("registers an HTTP invocation config unchanged", async () => {
    const config = { method: "POST" as const, url: "https://example.com/fn" };

    withEvlog(client).registerFunction("orders::external", config);
    await engine.confirmed("orders::external");

    expect(engine.registration("orders::external")).toMatchObject({
      invocation: config,
    });
  });
});

describe("withEvlog shutdown", () => {
  it("flushes the drain passed to withEvlog before the client shuts down", async () => {
    const shutdownEngine = await startFakeEngine();

    const worker = registerWorker(shutdownEngine.url, {
      enableMetricsReporting: false,
      otel: { enabled: false },
    });

    const sent = (path: string) =>
      shutdownEngine.engineLogs.filter((log) => log.payload.data.path === path);

    try {
      const iii = withEvlog(worker, {
        drain: createDrainPipeline<DrainContext>({
          batch: { intervalMs: 600_000, size: 100 },
        })(createIIIDrain(worker)),
      });

      iii.registerFunction("orders::buffered", () => null);

      await shutdownEngine.invoke("orders::buffered", {});
      expect(sent("orders::buffered")).toHaveLength(0);

      await iii.shutdown();

      // The batch can only reach the engine over the worker's connection, before it closes.
      await shutdownEngine.when(() => sent("orders::buffered").length === 1);
      expect(sent("orders::buffered")).toHaveLength(1);
    } finally {
      await shutdownEngine.close();
    }
  });
});
