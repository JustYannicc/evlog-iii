# evlog-iii

[evlog](https://www.evlog.dev) for workers on the plain [iii](https://iii.dev) SDK: `withEvlog(iii)` turns each invocation of a function registered on the worker into one wide event, and `createIIIDrain(iii)` sends that event back to the engine. It is built only on evlog's public entry points (`evlog`, `evlog/toolkit`, `evlog/toolkit/storage`), so it runs on evlog as published.

`withEvlog(iii)` wraps the client from `registerWorker`, so every `registerFunction` call through it opens a logger when an invocation starts and emits it when the handler returns or throws. The event carries the function id, the invocation id, the caller (worker, function and invocation that made the call) and the trace and span ids of the SDK's `execute` span. `createIIIDrain(iii)` sends each event to the engine through its `engine::log::*` functions, in that trace, so `engine::logs::list` returns it with the invocation's trace id.

iii is pre-1.0 and renames things between minor versions, so the package declares an `iii-sdk` peer range of the releases it is tested against (`>=0.27.1 <0.29.0`: CI runs 0.27.1 and 0.28.0), and the fields it writes may change with it.

## Install

```bash
pnpm add @justyannicc/evlog-iii evlog iii-sdk @iii-dev/helpers
```

`@justyannicc/evlog-iii` imports `@iii-dev/helpers`, so install it next to `iii-sdk`, at the version `iii-sdk` depends on (`pnpm view iii-sdk@<version> dependencies`): `mode: 'opentelemetry'` needs that exact copy.

## Quick start

Configure evlog once, in `evlog.config.ts`, with `defineEvlog` from `evlog`: sampling, `enrich`, function filters, and drains that need no client. `createIIIDrain()` takes the client, so it goes in the `withEvlog()` options; a `drain` there replaces one from the config, so combine them with `composeDrains` from `evlog/toolkit`. The iii client does not expose the worker's name, so pass it to `withEvlog()` too if you want it on the event as `iii.worker`. When `III_WORKER_NAME` is set, the SDK registers under that name instead, so pass the same value:

```ts
import { initLogger, toLoggerConfig, toMiddlewareOptions } from "evlog";
import { createIIIDrain, useLogger, withEvlog } from "@justyannicc/evlog-iii";
import { registerWorker } from "iii-sdk";

import config from "./evlog.config.ts";

initLogger(toLoggerConfig(config));

const worker = registerWorker(process.env.III_URL, { workerName: "orders" });
const iii = withEvlog(worker, {
  ...toMiddlewareOptions(config),
  drain: createIIIDrain(worker),
  workerName: "orders",
});

iii.registerFunction("orders::create", async ({ sku }: { sku: string }) => {
  useLogger().set({ order: { sku } });
  return { ok: true };
});
```

The wrapped client forwards to the client you pass, with `registerFunction` replaced, so `iii.call`, `iii.observe` and everything else work as before, and a chained call such as `iii.onObserverAdded(...).registerFunction(...)` stays on the wrapped client. Functions registered on the unwrapped client emit nothing.

## Shutdown

`await iii.shutdown()` flushes the `drain` passed to `withEvlog()` before the SDK closes its connection, when that drain has a `flush` method: a `createDrainPipeline(...)` drain does. Nothing else is flushed by it:

- a pipeline inside `composeDrains([...])`, since the composed drain has no `flush`;
- a drain set with `initLogger({ drain })` or anywhere else outside `withEvlog()`'s options.

evlog keeps its own list of every pipeline holding events and flushes them all, but that flush is internal to evlog and not exported, so this package cannot call it. evlog's own `SIGTERM`, `SIGINT` and `beforeExit` handlers still flush those pipelines when the process ends that way. A worker that shuts down any other way flushes its pipelines itself before `shutdown()`:

```ts
const toAxiom = createDrainPipeline<DrainContext>({ batch: { size: 50 } })(
  createAxiomDrain()
);
const iii = withEvlog(worker, {
  drain: composeDrains([createIIIDrain(worker), toAxiom]),
});

await toAxiom.flush();
await iii.shutdown();
```

## Configuration

`withEvlog(iii, options)` takes evlog's middleware options (`include`, `exclude`, `routes`, `drain`, `enrich`, `keep`, `redact`, `plugins`, `waitUntil`) and `workerName`. `createIIIDrain(iii, options)` takes `mode`: `'engine'` (the default) or `'opentelemetry'`.

## Wide events

Each invocation is one wide event. `method` is `III`, `path` is the function id and `requestId` is the invocation id, so everything that reads those fields (sampling, filters, drains) works on invocations. Fields you set with `useLogger().set()` merge into it:

```text
13:46:57.499 INFO [iii-example] III example::get-user in 1ms
  ├─ requestId: 82ed745f-eb09-4d03-a46a-1666db2c5547
  ├─ iii: worker=evlog-example caller={"workerId":"495afbb4-…","workerName":"evlog-example","functionId":"example::place-order","invocationId":"5d05574d-…"}
  ├─ traceId: 9462624707e5ab6b8e0c688b3546e0a2
  ├─ spanId: e8573f01e2b5455e
  └─ user: id=42 plan=pro
```

The event is emitted when the handler's promise settles, so work the handler leaves running, such as a stream it kept open with `keepOpen()`, is not part of the event or its duration.

With OpenTelemetry off for the worker, the SDK registers no context manager, so events carry no `traceId` or `spanId`. If your app registers its own OpenTelemetry context manager, they carry the random ids of a span the SDK makes up and never sends.

When one function calls another with `iii.call()`, both events share the trace id, and the callee's `iii.caller` names the function and invocation that called it. `iii.activation` is set when the invocation is an observer's activation.

## useLogger()

An iii handler receives its payload and the caller's metadata, and no context object to put a logger on, so `useLogger()` is how both the handler and the code underneath it reach the invocation's logger. It is backed by `AsyncLocalStorage` and follows the handler across `await`:

```ts
import { useLogger } from "@justyannicc/evlog-iii";

export const findUser = async (id: string) => {
  const user = await db.findUser(id);
  useLogger().set({ user: { id, plan: user.plan } });
  return user;
};
```

Outside an invocation, `useLogger()` throws.

## Background work (`log.fork`)

Work that outlives the invocation runs under its own wide event with `log.fork()`. That event carries `iii.worker` when `workerName` is set, and with OpenTelemetry on, the trace and span ids of the span active when `fork()` is called.

```ts
iii.registerFunction("orders::create", (input: { sku: string }) => {
  void useLogger().fork?.("reindex", async () => {
    await search.reindex(input.sku);
    useLogger().set({ reindexed: true });
  });
  return { ok: true };
});
```

## Errors

A handler that throws ends its event at `error` level with the error on it, and the error is re-thrown so the SDK reports it to the caller. A thrown object (or function) is recorded as it is, with its own fields; a thrown primitive is recorded as `new Error(String(value))`, so a falsy one (`0`, `''`, `null`) still reads as an error. Throw `createError()` from `evlog` to put `why`, `fix` and `link` on the event:

```ts
import { createError } from "evlog";

iii.registerFunction("orders::checkout", () => {
  throw createError({
    fix: "Try a different card or payment method",
    message: "Payment failed",
    status: 402,
    why: "Card declined by issuer",
  });
});
```

Only the message and the stack cross iii: the caller's `iii.call()` rejects with an `InvocationError` whose message is `invocation_failed: Payment failed`. The `status`, `why` and `fix` stay on the callee's wide event, which shares the caller's trace when OpenTelemetry is on.

## Send events to the engine

`createIIIDrain(iii)` calls the engine's `engine::log::*` function for each event's level through the client, without waiting for an answer. The record's message is a one-line summary such as `III orders::checkout (402)`, and its data holds the event's top-level fields. A valid trace id names the record's trace, with the span id when that is valid too, instead of staying in the data. A forked event takes the ids of the span active when `fork()` is called, which inside a handler is the invocation's. An event with no ids, such as an audit from a function `exclude` leaves out, joins the trace of whatever context sends it, which behind a batching pipeline can be another invocation's. Read records back by trace:

```sh
iii call engine::logs::list --json '{"trace_id":"9462624707e5ab6b8e0c688b3546e0a2"}'
```

What differs from the event:

- The engine stamps the record with the time it receives the call. The event's own `timestamp` stays in the data.
- The engine has no `fatal`, so a `fatal` event is recorded with `engine::log::error`. Its `level` stays `fatal` in the data.
- The engine stores the record only when its own logs are on (`logs_enabled` in the observability worker's config, on by default), and keeps the share `logs_sampling_ratio` sets (all of them by default). By default it keeps the newest 1000 records of the whole engine, its own logs included, for an hour (`logs_max_count`, `logs_retention_seconds` in the [observability worker's settings](https://iii.dev/registry/workers/iii-observability)), so list a busy worker's events soon or raise the limit.
- While the worker is disconnected, the SDK queues these calls, without a limit, and sends them when it reconnects. `shutdown()` does not send them, so a worker that shuts down while disconnected loses them.

Pass `{ mode: 'opentelemetry' }` to emit through the logger the SDK sets up for its own OpenTelemetry export instead. The record then keeps the event's timestamp and a `fatal` severity, and goes out in the SDK's export batches over its telemetry connection (`<engine>/otel`). Its service is the SDK's own (`otel.serviceName` or `OTEL_SERVICE_NAME`, `iii-node` when neither is set), not the event's `service`. It sends nothing, and warns once, when the worker runs with OpenTelemetry off (`otel: { enabled: false }` or `OTEL_ENABLED=false`), or when the app loads a different copy of `@iii-dev/helpers` from the one `iii-sdk` started: another version, or the CommonJS build, which a worker that `require`s `iii-sdk` starts while `evlog-iii` reads the ESM one. `await iii.shutdown()` exports what is left.

## Drains and enrichers

Any drain works. The drain and enrich run before the handler's result goes back to the caller, so an HTTP drain adds its request time to every invocation. Batch it with a pipeline from `evlog/pipeline` to keep that off the call path:

```ts
import type { DrainContext } from "evlog";
import { createIIIDrain, withEvlog } from "@justyannicc/evlog-iii";
import { createAxiomDrain } from "evlog/axiom";
import { createDrainPipeline } from "evlog/pipeline";
import { composeDrains } from "evlog/toolkit";

const toEngine = createIIIDrain(worker);
const toAxiom = createDrainPipeline<DrainContext>({
  batch: { intervalMs: 5000, size: 50 },
})(createAxiomDrain());

const iii = withEvlog(worker, {
  drain: composeDrains([toEngine, toAxiom]),
  enrich: (ctx) => {
    ctx.event.region = process.env.FLY_REGION;
  },
  workerName: "orders",
});
```

A pipeline inside `composeDrains` is not flushed by `iii.shutdown()` ([Shutdown](#shutdown)).

## Tail sampling

`keep` sees the function id as `path`:

```ts
const iii = withEvlog(worker, {
  keep: (ctx) => {
    if (ctx.path?.startsWith("payments::") || (ctx.duration ?? 0) > 2000) {
      ctx.shouldKeep = true;
    }
  },
});
```

## Function filtering

`include`, `exclude` and `routes` match function ids. `*` stops at `/`, which iii function ids usually do not contain, so `orders::*` matches every function under `orders::`:

```ts
const iii = withEvlog(worker, {
  exclude: ["orders::health"],
  routes: { "payments::*": { service: "payments" } },
});
```

A function left out runs with no wide event. `useLogger()` inside it still returns a logger: its fields go nowhere, and `log.audit()` still records. Leave out a function that observes `observability::on-log`: each event it sends to the engine is a new log record that can call it again.

## What evlog's public API does not give

- **Flushing every pending pipeline.** evlog keeps a process-wide set of pipelines holding events and flushes them on signals and when its own framework integrations close (`flushPendingDrains`, in evlog's `src/shared/shutdown.ts`). It is not exported, so `shutdown()` flushes only the drain passed to `withEvlog()` ([Shutdown](#shutdown)).

## Tests

`pnpm test` runs the real SDK against an engine stand-in in `tests/fake-engine.ts`: a WebSocket server speaking the engine's side of the worker protocol, which routes calls between functions, keeps every `engine::log::*` call, and reads the SDK's OpenTelemetry span and log frames.

## License

MIT
