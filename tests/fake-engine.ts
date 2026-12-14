// The engine's side of the worker protocol, enough to invoke a function: it accepts the worker
// and confirms each function it registers with local dispatch on, sends `invokefunction` and
// answers with the worker's `invocationresult`. A call the worker sends to the engine is routed
// back to the worker, with its trace and caller, and the callee's result returned to the caller.
// The SDK's OpenTelemetry exporters connect on `/otel`, and their span and `LOGS` frames are
// kept so the drain's records can be read back.
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import type { AddressInfo } from "node:net";

import type { WideEvent } from "evlog";
import type { CallerInfo, JsonValue } from "iii-sdk";
import { WebSocketServer } from "ws";
import type { WebSocket } from "ws";

import { changes, defined } from "./support.ts";

/** What the worker sent: the fields of the frames these tests read. */
interface WorkerMessage {
  type: string;
  id?: string;
  function_id?: string;
  invocation_id?: string;
  data?: JsonValue;
  result?: JsonValue;
  error?: Outcome["error"];
}

/** What an invocation came back with. */
interface Outcome {
  result?: JsonValue | undefined;
  error?: { code: string; message: string } | undefined;
}

/** What an invocation carries beside its data. */
export interface InvocationExtras {
  traceparent?: string;
  caller?: CallerInfo;
  activation?: { observer_id: string; activation_id?: string };
  metadata?: JsonValue;
}

/** A frame the engine sends to the worker. */
interface EngineFrame extends InvocationExtras {
  type: string;
  id?: string;
  local_dispatch?: boolean;
  observers?: string[];
  revision?: number;
  features?: string[];
  worker_id?: string;
  function_id?: string;
  invocation_id?: string;
  data?: JsonValue | undefined;
  result?: JsonValue | undefined;
  error?: Outcome["error"];
}

export interface InvocationResult extends Outcome {
  invocationId: string;
}

interface EngineLogPayload {
  message: string;
  data: WideEvent;
  service_name?: string;
  trace_id?: string;
  span_id?: string;
}

/** One `engine::log::*` call as the engine received it. */
export interface EngineLogCall {
  functionId: string;
  payload: EngineLogPayload;
}

export interface OtlpSpan {
  traceId: string;
  spanId: string;
  name: string;
}

export interface OtlpLogRecord {
  timeUnixNano?: string;
  traceId?: string;
  spanId?: string;
  severityNumber?: number;
  severityText: string;
  body: { stringValue: string };
  attributes: {
    key: string;
    value: { kvlistValue?: { values: { key: string }[] } };
  }[];
}

interface SpansFrame {
  resourceSpans: { scopeSpans: { spans: OtlpSpan[] }[] }[];
}

interface LogsFrame {
  resourceLogs: { scopeLogs: { logRecords: OtlpLogRecord[] }[] }[];
}

const isWorkerMessage = (parsed: unknown): parsed is WorkerMessage =>
  typeof parsed === "object" &&
  parsed !== null &&
  "type" in parsed &&
  typeof parsed.type === "string";

const isEngineLogPayload = (data: unknown): data is EngineLogPayload =>
  typeof data === "object" &&
  data !== null &&
  "message" in data &&
  "data" in data;

const isAddressInfo = (
  address: AddressInfo | string | null
): address is AddressInfo => typeof address === "object" && address !== null;

const isSpansFrame = (parsed: unknown): parsed is SpansFrame =>
  typeof parsed === "object" && parsed !== null && "resourceSpans" in parsed;

const isLogsFrame = (parsed: unknown): parsed is LogsFrame =>
  typeof parsed === "object" && parsed !== null && "resourceLogs" in parsed;

const FEATURES = [
  "observe.v1",
  "observe.v2",
  "observe.capture",
  "local-dispatch.v1",
];

export const startFakeEngine = async () => {
  const server = new WebSocketServer({ host: "127.0.0.1", port: 0 });
  await once(server, "listening");
  const logRecords: OtlpLogRecord[] = [];
  const spans: OtlpSpan[] = [];
  const engineLogs: EngineLogCall[] = [];
  const registered = new Map<string, WorkerMessage>();
  const pending = new Map<string, (outcome: Outcome) => void>();
  // A routed call's id, to the id the calling worker waits on.
  const routed = new Map<string, string>();
  let routedCalls = 0;
  let worker: WebSocket | undefined;
  const { notify, when } = changes();

  const send = (message: EngineFrame) => {
    defined(worker, "a connected worker").send(JSON.stringify(message));
  };

  const onInvoke = (message: WorkerMessage) => {
    const functionId = message.function_id ?? "";

    if (functionId.startsWith("engine::log::")) {
      if (!isEngineLogPayload(message.data)) {
        return;
      }

      engineLogs.push({ functionId, payload: message.data });

      return;
    }

    if (functionId.startsWith("engine::")) {
      // The engine answers its own functions. None of them matters to these tests.
      if (message.invocation_id !== undefined) {
        send({
          invocation_id: message.invocation_id,
          result: null,
          type: "invocationresult",
        });
      }

      return;
    }

    if (message.invocation_id === undefined) {
      return;
    }

    routedCalls += 1;
    const routedId = randomUUID();
    routed.set(routedId, message.invocation_id);
    send({ ...message, invocation_id: routedId });
  };

  const onResult = (message: WorkerMessage) => {
    const invocationId = message.invocation_id ?? "";
    const callerId = routed.get(invocationId);

    if (callerId !== undefined) {
      send({
        error: message.error,
        invocation_id: callerId,
        result: message.result,
        type: "invocationresult",
      });

      return;
    }

    pending.get(invocationId)?.({
      error: message.error,
      result: message.result,
    });
  };

  const onWorkerMessage = (raw: string) => {
    const message: unknown = JSON.parse(raw);

    if (!isWorkerMessage(message)) {
      return;
    }

    if (message.type === "registerfunction" && message.id !== undefined) {
      send({
        id: message.id,
        local_dispatch: true,
        observers: [],
        revision: 1,
        type: "functionregistered",
      });
      registered.set(message.id, message);
    } else if (message.type === "invokefunction") {
      onInvoke(message);
    } else if (message.type === "invocationresult") {
      onResult(message);
    }
  };

  const onTelemetry = (frame: Buffer) => {
    const prefix = frame.subarray(0, 4).toString();

    const parsed: unknown =
      prefix === "OTLP" || prefix === "LOGS"
        ? JSON.parse(frame.subarray(4).toString())
        : undefined;

    if (prefix === "OTLP" && isSpansFrame(parsed)) {
      for (const resource of parsed.resourceSpans) {
        for (const scope of resource.scopeSpans) {
          spans.push(...scope.spans);
        }
      }
    }

    if (prefix === "LOGS" && isLogsFrame(parsed)) {
      for (const resource of parsed.resourceLogs) {
        for (const scope of resource.scopeLogs) {
          logRecords.push(...scope.logRecords);
        }
      }
    }
  };

  server.on("connection", (socket, request) => {
    if (request.url?.startsWith("/otel") === true) {
      socket.on("message", (raw: Buffer) => {
        onTelemetry(raw);
        notify();
      });

      return;
    }

    worker = socket;
    send({
      features: FEATURES,
      type: "workerregistered",
      worker_id: "worker-1",
    });
    socket.on("message", (raw: Buffer) => {
      onWorkerMessage(raw.toString());
      notify();
    });
  });

  const address = server.address();

  if (!isAddressInfo(address)) {
    throw new Error("the fake engine has no port");
  }

  return {
    close: async () => {
      for (const client of server.clients) {
        client.terminate();
      }

      const closed = Promise.withResolvers<undefined>();
      server.close(() => {
        closed.resolve(undefined);
      });
      await closed.promise;
    },
    /** Wait until the worker has registered `functionId` and been told it may run calls to it in-process. */
    confirmed: async (functionId: string) => {
      await when(() => registered.has(functionId));
    },
    engineLogs,
    /** Invoke `functionId` on the worker, as the engine does, and wait for its outcome. */
    invoke: async (
      functionId: string,
      data: JsonValue,
      extra: InvocationExtras = {}
    ): Promise<InvocationResult> => {
      await when(() => registered.has(functionId));
      const invocationId = randomUUID();
      const outcome = Promise.withResolvers<Outcome>();
      pending.set(invocationId, outcome.resolve);
      send({
        data,
        function_id: functionId,
        invocation_id: invocationId,
        type: "invokefunction",
        ...extra,
      });

      return { ...(await outcome.promise), invocationId };
    },
    logRecords,
    /** The `registerfunction` frame the worker sent for `functionId`. */
    registration: (functionId: string) => registered.get(functionId),
    /** How many calls the engine has routed back to the worker. */
    routedCalls: () => routedCalls,
    spans,
    url: `ws://127.0.0.1:${address.port}`,
    /** Wait until `ready()` holds, checking after each frame the engine receives. */
    when,
  };
};

export type FakeEngine = Awaited<ReturnType<typeof startFakeEngine>>;
