// A real SDK worker named `orders`, connected to a fresh fake engine, with the SDK's
// OpenTelemetry on and flushing every 10 ms, so invocations carry trace and span ids and the
// engine receives the spans and log records soon after.
import { registerWorker } from "iii-sdk";

import { startFakeEngine } from "./fake-engine.ts";

export const TRACE_ID = "0af7651916cd43dd8448eb211c80319c";
export const PARENT_SPAN_ID = "b7ad6b7169203331";

/** A W3C `traceparent` for an invocation in `traceId`, from the parent span above. */
export const traceparent = (traceId: string = TRACE_ID) =>
  `00-${traceId}-${PARENT_SPAN_ID}-01`;

export const startTracedWorker = async () => {
  const engine = await startFakeEngine();

  const client = registerWorker(engine.url, {
    enableMetricsReporting: false,
    otel: {
      enabled: true,
      fetchInstrumentationEnabled: false,
      logsFlushIntervalMs: 10,
      metricsEnabled: false,
      spansFlushIntervalMs: 10,
    },
    workerName: "orders",
  });

  const close = async () => {
    await client.shutdown();
    await engine.close();
  };

  return { client, close, engine };
};
