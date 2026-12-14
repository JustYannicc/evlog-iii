// What the tests share: a wait that checks again only when something changed, a drain that
// records what it is handed, and wide events built by hand for the drain's own tests.
import { once } from "node:events";

import type { DrainContext, WideEvent } from "evlog";

/** How long a test waits for the engine or a drain before it fails. */
const WAIT_MS = 5000;

/**
 * A change that tests can wait on: `notify()` after each change, and `when(ready)` resolves once
 * `ready()` holds, checking after each change, or fails after five seconds.
 */
export const changes = () => {
  const target = new EventTarget();

  const notify = () => {
    target.dispatchEvent(new Event("change"));
  };

  const waitFor = async (
    ready: () => boolean,
    signal: AbortSignal
  ): Promise<void> => {
    if (ready()) {
      return;
    }

    await once(target, "change", { signal });
    await waitFor(ready, signal);
  };

  const when = async (ready: () => boolean) => {
    await waitFor(ready, AbortSignal.timeout(WAIT_MS));
  };

  return { notify, when };
};

/** `value`, or a failure naming what was missing. */
export const defined = <T>(value: T | null | undefined, label: string): T => {
  if (value === null || value === undefined) {
    throw new Error(`expected ${label}`);
  }

  return value;
};

/** A drain that keeps every context it is handed, in order. */
export const recordingDrain = () => {
  const contexts: DrainContext[] = [];
  const { notify, when } = changes();

  const drain = (ctx: DrainContext) => {
    contexts.push(ctx);
    notify();
  };

  /** The first event `predicate` matches. */
  const find = (predicate: (event: WideEvent) => boolean) =>
    contexts.find((ctx) => predicate(ctx.event))?.event;

  /** Wait until the drain has been handed `count` events. */
  const received = async (count: number) => {
    await when(() => contexts.length >= count);
  };

  /** Wait for the first event `predicate` matches, and return it. */
  const event = async (predicate: (event: WideEvent) => boolean) => {
    await when(() => find(predicate) !== undefined);

    return defined(find(predicate), "a drained event");
  };

  return { contexts, drain, event, find, received };
};

/** A wide event with realistic defaults, for the drain's own tests. */
export const makeWideEvent = (
  overrides: Partial<WideEvent> = {}
): WideEvent => ({
  environment: "test",
  level: "info",
  service: "test-service",
  timestamp: "2024-01-01T12:00:00.000Z",
  ...overrides,
});

/** A wide event as a drain receives it. */
export const makeContext = (event: WideEvent): DrainContext => ({ event });
