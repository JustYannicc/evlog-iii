import {
  extractTraceparent,
  getLogger,
  SeverityNumber,
} from "@iii-dev/helpers/observability";
import type { LogLevel, WideEvent } from "evlog";
import type { DrainFn } from "evlog/toolkit";
import {
  defineDrain,
  formatEventSummary,
  OTEL_SEVERITY_NUMBER,
  OTEL_SEVERITY_TEXT,
} from "evlog/toolkit";
import type { IIIClient } from "iii-sdk";

import { toTraceContextId } from "./trace-context.ts";

/** How {@link createIIIDrain} reaches the engine. */
export interface EvlogIIIDrainOptions {
  /**
   * How events reach the engine. `engine` (the default) calls the engine's
   * `engine::log::*` functions through the client. `opentelemetry` emits
   * through the logger the SDK sets up for its own OpenTelemetry export, which
   * keeps the event's timestamp and `fatal` level on the record, but sends
   * nothing when the worker runs with OpenTelemetry off or loads a different
   * copy of `@iii-dev/helpers` from the one `iii-sdk` started.
   *
   * @default 'engine'
   */
  mode?: "engine" | "opentelemetry";
}

type IIILogger = NonNullable<ReturnType<typeof getLogger>>;

type OtelAttributes = NonNullable<
  Parameters<IIILogger["emit"]>[0]["attributes"]
>;

type EngineClient = Pick<IIIClient, "call">;

/** What an `engine::log::*` call carries. */
interface EngineLogPayload {
  message: string;
  data: WideEvent;
  service_name: string;
  trace_id?: string;
  span_id?: string;
}

/** The engine has no `fatal` log function: the event's own `level` stays in the record's data. */
const ENGINE_LOG_FUNCTION: Record<LogLevel, string> = {
  debug: "engine::log::debug",
  error: "engine::log::error",
  fatal: "engine::log::error",
  info: "engine::log::info",
  trace: "engine::log::trace",
  warn: "engine::log::warn",
};

/** Whether evlog's severity number is one OpenTelemetry names; evlog's are its standard ones. */
const isSeverityNumber = (value: number): value is SeverityNumber =>
  typeof SeverityNumber[value] === "string";

const severityNumberOf = (level: LogLevel): SeverityNumber => {
  const severity = OTEL_SEVERITY_NUMBER[level];

  return isSeverityNumber(severity) ? severity : SeverityNumber.UNSPECIFIED;
};

/**
 * Whether a value parsed from JSON is an object, so a map of attributes: every JSON value is an
 * OpenTelemetry attribute value.
 */
const isParsedObject = (parsed: unknown): parsed is OtelAttributes =>
  typeof parsed === "object" && parsed !== null && !Array.isArray(parsed);

/** The engine pairs a span id sent alone with the caller's trace, so the span id goes only with a valid trace id. */
const callEngineLog = async (
  iii: EngineClient,
  event: WideEvent
): Promise<void> => {
  const traceId = toTraceContextId(event, "traceId");

  const spanId =
    traceId === undefined ? undefined : toTraceContextId(event, "spanId");

  // The SDK serializes the payload, so a shallow copy is enough to take the ids out.
  const data = { ...event };

  const payload: EngineLogPayload = {
    data,
    message: formatEventSummary(event) || event.service,
    service_name: event.service,
  };

  if (traceId !== undefined) {
    delete data.traceId;
    payload.trace_id = traceId;
  }

  if (spanId !== undefined) {
    delete data.spanId;
    payload.span_id = spanId;
  }

  await iii.call<EngineLogPayload, null>({
    action: { type: "void" },
    function_id: ENGINE_LOG_FUNCTION[event.level],
    payload,
  });
};

/**
 * The OpenTelemetry record needs both ids for its trace context. Without a valid pair, both stay
 * ordinary attributes and the record joins the trace active where the drain runs.
 */
const emitOtelRecord = (logger: IIILogger, event: WideEvent) => {
  const body = JSON.stringify(event);
  // The event's top-level fields as JSON values: parsed back from its JSON, so they hold exactly
  // what serializing keeps.
  const parsed: unknown = JSON.parse(body);
  const attributes = isParsedObject(parsed) ? parsed : {};
  delete attributes.level;
  delete attributes.timestamp;

  const record: Parameters<IIILogger["emit"]>[0] = {
    attributes,
    body,
    severityNumber: severityNumberOf(event.level),
    severityText: OTEL_SEVERITY_TEXT[event.level],
    timestamp: new Date(event.timestamp),
  };

  const traceId = toTraceContextId(event, "traceId");
  const spanId = toTraceContextId(event, "spanId");

  if (traceId !== undefined && spanId !== undefined) {
    delete attributes.traceId;
    delete attributes.spanId;
    // The SDK registers the W3C propagator, so this context carries the event's own trace and span ids.
    record.context = extractTraceparent(`00-${traceId}-${spanId}-01`);
  }

  logger.emit(record);
};

const NO_LOGGER =
  "[evlog-iii] No OpenTelemetry logger from @iii-dev/helpers, so events are not sent to the engine. The worker runs with OpenTelemetry off, has not started or has shut down, or loads iii-sdk through CommonJS require or with a different @iii-dev/helpers version. The default `mode: 'engine'` does not use this logger.";

const createOtelDrain = (): DrainFn => {
  let warned = false;

  return defineDrain<IIILogger>({
    name: "iii",
    resolve: () => {
      const logger = getLogger();

      if (logger === null && !warned) {
        warned = true;
        console.warn(NO_LOGGER);
      }

      return logger;
    },
    send: async (events, logger) => {
      for (const event of events) {
        emitOtelRecord(logger, event);
      }

      await Promise.resolve();
    },
  });
};

/**
 * Create a drain that sends each wide event to the iii engine as a log record
 * in the event's trace (`traceId` / `spanId`), so `engine::logs::list` returns
 * it for that trace id.
 *
 * By default it calls the engine's `engine::log::*` function for the event's
 * level through `iii`, without waiting for an answer. The record's message is a
 * one-line summary (`III orders::create`), and its data holds the event's
 * top-level fields, including the event's own `timestamp` and `level`: the
 * engine stamps the record with the time it receives it, and records `fatal`
 * as `error`. An event without a valid trace id joins the trace of the context
 * the drain runs in.
 *
 * Pass `{ mode: 'opentelemetry' }` to emit through the SDK's OpenTelemetry
 * logger instead (see {@link EvlogIIIDrainOptions}).
 *
 * @example
 * ```ts
 * import { registerWorker } from 'iii-sdk'
 * import { createIIIDrain, withEvlog } from '@justyannicc/evlog-iii'
 *
 * const worker = registerWorker(process.env.III_URL, { workerName: 'orders' })
 * const iii = withEvlog(worker, {
 *   workerName: 'orders',
 *   drain: createIIIDrain(worker),
 * })
 * ```
 */
export const createIIIDrain = (
  iii: EngineClient,
  options: EvlogIIIDrainOptions = {}
): DrainFn => {
  if (options.mode === "opentelemetry") {
    return createOtelDrain();
  }

  return defineDrain<EngineClient>({
    name: "iii",
    resolve: () => iii,
    send: async (events, client) => {
      await Promise.all(
        events.map(async (event) => {
          await callEngineLog(client, event);
        })
      );
    },
  });
};
