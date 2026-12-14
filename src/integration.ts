import { currentSpanId, currentTraceId } from "@iii-dev/helpers/observability";
import { defineFrameworkIntegration } from "evlog/toolkit";
import type { ExtractedRequest } from "evlog/toolkit";
import { createLoggerStorage } from "evlog/toolkit/storage";
import type { CallerInfo, InvocationContext } from "iii-sdk";

const { storage, useLogger } = createLoggerStorage(
  "iii function handler. Register the function through the client returned by `withEvlog()` from @justyannicc/evlog-iii.",
  "evlog-iii"
);

export { useLogger };

/** What one invocation is: the function, the SDK's account of the call, the worker. */
export interface InvocationScope {
  functionId: string;
  invocation: InvocationContext | undefined;
  workerName: string | undefined;
}

/** A caller as the event records it: the SDK's fields that are set, in camelCase. */
interface CallerFields {
  workerId?: string;
  workerName?: string;
  functionId?: string;
  invocationId?: string;
  parent?: CallerFields;
}

/** What the event records of the invocation, under `iii`. */
interface IIIFields {
  worker?: string;
  caller?: CallerFields;
  activation?: { observerId: string; activationId?: string };
}

/** The fields {@link withEvlog} sets on every event. */
interface InvocationFields {
  iii?: IIIFields;
  traceId?: string;
  spanId?: string;
}

const callerFields = (caller: Omit<CallerInfo, "parent">): CallerFields => {
  const fields: CallerFields = {};

  if (caller.worker_id !== undefined) {
    fields.workerId = caller.worker_id;
  }

  if (caller.worker_name !== undefined) {
    fields.workerName = caller.worker_name;
  }

  if (caller.function_id !== undefined) {
    fields.functionId = caller.function_id;
  }

  if (caller.invocation_id !== undefined) {
    fields.invocationId = caller.invocation_id;
  }

  return fields;
};

/**
 * Whether a thrown value is recorded as it is: an object with its own fields, or a function,
 * which is never turned into a string. evlog reads an error by its fields (`message`, `status`,
 * `why`, …), so any object serves as one.
 */
const isRecordedAsThrown = (thrown: unknown): thrown is Error =>
  typeof thrown === "function" ||
  (typeof thrown === "object" && thrown !== null);

/**
 * What a handler threw, for the event. An object or a function is recorded as it is; a primitive
 * is wrapped, since a falsy one (`0`, `''`, `null`) would otherwise read as no error.
 */
export const toError = (cause: unknown): Error =>
  isRecordedAsThrown(cause) ? cause : new Error(String(cause));

/** The trace and span ids of the active span: the SDK's `execute` span inside a handler. */
const traceFields = (): InvocationFields => {
  const traceId = currentTraceId();
  const spanId = currentSpanId();

  if (
    traceId === undefined ||
    traceId === "" ||
    spanId === undefined ||
    spanId === ""
  ) {
    return {};
  }

  return { spanId, traceId };
};

const invocationFields = ({
  invocation,
  workerName,
}: InvocationScope): InvocationFields => {
  const iii: IIIFields = {};

  if (workerName !== undefined) {
    iii.worker = workerName;
  }

  const caller = invocation?.caller;

  if (caller !== undefined) {
    iii.caller = callerFields(caller);

    if (caller.parent !== undefined) {
      iii.caller.parent = callerFields(caller.parent);
    }
  }

  const activation = invocation?.activation;

  if (activation !== undefined) {
    iii.activation = { observerId: activation.observer_id };

    if (activation.activation_id !== undefined) {
      iii.activation.activationId = activation.activation_id;
    }
  }

  const fields = traceFields();

  if (Object.keys(iii).length > 0) {
    fields.iii = iii;
  }

  return fields;
};

/** The integration for one `withEvlog()` client: a fork names the worker, in a fresh object per fork. */
export const iiiIntegration = (workerName: string | undefined) =>
  defineFrameworkIntegration<InvocationScope>({
    attachLogger: (scope, logger) => {
      logger.set({ ...invocationFields(scope) });
    },
    extractRequest: ({ functionId, invocation }) => {
      const request: ExtractedRequest = { method: "III", path: functionId };

      if (invocation !== undefined) {
        request.requestId = invocation.invocation_id;
      }

      return request;
    },
    // A forked event names the worker and belongs to the invocation's trace, even when its drain
    // runs inside another invocation. Its own `iii` object, so a drain or enrich that writes into
    // one event's `iii` leaves the others alone.
    forkLifecycle: {
      onChildEnter: (child) => {
        const fields = traceFields();

        if (workerName !== undefined) {
          fields.iii = { worker: workerName };
        }

        child.set({ ...fields });
      },
    },
    name: "iii",
    storage,
  });
