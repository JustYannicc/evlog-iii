import type { WideEvent } from "evlog";

export const TRACE_ID_PATTERN = /^[\da-f]{32}$/iu;
export const SPAN_ID_PATTERN = /^[\da-f]{16}$/iu;
const ALL_ZEROS = /^0+$/u;

const PATTERN = { spanId: SPAN_ID_PATTERN, traceId: TRACE_ID_PATTERN };

/** Whether `value` is a W3C trace context id `pattern` matches, and not all zeros. */
const isTraceContextId = (value: unknown, pattern: RegExp): value is string =>
  typeof value === "string" && pattern.test(value) && !ALL_ZEROS.test(value);

/**
 * The event's trace or span id as a W3C trace context id in OTLP's lowercase hex form, or
 * `undefined` when it is missing, malformed or all zeros.
 */
export const toTraceContextId = (
  event: WideEvent,
  field: "traceId" | "spanId"
): string | undefined => {
  const value = event[field];

  return isTraceContextId(value, PATTERN[field])
    ? value.toLowerCase()
    : undefined;
};
