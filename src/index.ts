import type { BaseEvlogOptions } from "evlog/toolkit";
import type { IIIClient } from "iii-sdk";

import { iiiIntegration, toError } from "./integration.ts";
import type { InvocationScope } from "./integration.ts";

export { createIIIDrain } from "./drain.ts";

export type { EvlogIIIDrainOptions } from "./drain.ts";

/**
 * Access the logger of the current invocation from anywhere in the handler's
 * async call stack. Requires the function to be registered through
 * {@link withEvlog}.
 */
export { useLogger } from "./integration.ts";

/** Options accepted by {@link withEvlog}. `include`, `exclude` and `routes` match function ids. */
export interface EvlogIIIOptions extends BaseEvlogOptions {
  /**
   * The worker's name, as passed to `registerWorker(url, { workerName })`.
   * The iii client does not expose it, so pass it here to record it on every event
   * as `iii.worker`. When `III_WORKER_NAME` is set, the SDK registers under
   * that name instead, so pass the same value.
   */
  workerName?: string;
}

/** The methods {@link withEvlog} calls. The client `registerWorker()` returns has them. */
export type IIIClientLike = Pick<
  IIIClient,
  "registerFunction" | "currentInvocation"
>;

/** What a method of the client returns, the client itself among it; the wrapper passes it on as it is. */
type MethodResult = ReturnType<IIIClient[keyof IIIClient]> | IIIClientLike;

/** A method of the client, called with what its caller passed. */
type Method = (...args: never[]) => MethodResult;

/** What `drain` has when it is a `createDrainPipeline(...)` drain. */
interface Flushable {
  flush: () => Promise<void>;
}

type Drain = NonNullable<BaseEvlogOptions["drain"]>;

const isMethod = (value: unknown): value is Method =>
  typeof value === "function";

const isProperty = <T extends object>(
  target: T,
  property: PropertyKey
): property is keyof T => property in target;

const isFlushable = (drain: Drain | undefined): drain is Drain & Flushable =>
  drain !== undefined && "flush" in drain && typeof drain.flush === "function";

/** A handler, as opposed to the deprecated HTTP invocation config, which is registered unchanged. */
const isHandler = <T>(
  registered: T
): registered is Extract<T, (...args: never[]) => void> =>
  typeof registered === "function";

/**
 * Wrap an iii client so every function registered through it emits one wide
 * event per invocation. Its `path` is the function id and its `requestId` the
 * invocation id. It carries the caller from `iii.currentInvocation()` and, when
 * the SDK's OpenTelemetry is on, the trace and span ids of its `execute` span.
 * It is emitted when the handler returns, or with the error when it throws. The
 * error is re-thrown so the caller still receives it.
 *
 * The returned client wraps the given one, with `registerFunction` replaced and
 * `shutdown()` flushing the `drain` passed here before the SDK shuts down, when
 * that drain has a `flush` method (a `createDrainPipeline(...)` drain does).
 * Drains set up anywhere else, such as `initLogger({ drain })` or a pipeline
 * inside `composeDrains`, are not reached: evlog does not export its own flush
 * of every pending pipeline. evlog flushes those itself on `SIGTERM`, `SIGINT`
 * and `beforeExit`; flush them yourself before calling `shutdown()` when the
 * process ends otherwise.
 *
 * Everything else passes through, and a method that returns the client returns
 * the wrapped one. Functions filtered out by `include` / `exclude` run with no
 * wide event. Inside a handler, `useLogger()` returns the invocation's logger.
 *
 * @example
 * ```ts
 * import { registerWorker } from 'iii-sdk'
 * import { initLogger } from 'evlog'
 * import { createIIIDrain, useLogger, withEvlog } from '@justyannicc/evlog-iii'
 *
 * initLogger({ env: { service: 'orders' } })
 *
 * const worker = registerWorker(process.env.III_URL, { workerName: 'orders' })
 * const iii = withEvlog(worker, {
 *   workerName: 'orders',
 *   drain: createIIIDrain(worker),
 * })
 *
 * iii.registerFunction('orders::create', async (input: { sku: string }) => {
 *   const log = useLogger()
 *   log.set({ order: { sku: input.sku } })
 *   return { ok: true }
 * })
 * ```
 */
export const withEvlog = <TClient extends IIIClientLike>(
  iii: TClient,
  options: EvlogIIIOptions = {}
): TClient => {
  const { workerName, ...middlewareOptions } = options;
  const integration = iiiIntegration(workerName);
  const { drain } = middlewareOptions;

  const registerFunction: IIIClient["registerFunction"] = (
    functionId,
    handler,
    registerOptions
  ) => {
    if (!isHandler(handler)) {
      return iii.registerFunction(functionId, handler, registerOptions);
    }

    return iii.registerFunction(
      functionId,
      async (data, metadata) => {
        const scope: InvocationScope = {
          functionId,
          invocation: iii.currentInvocation(),
          workerName,
        };

        const { skipped, finish, runWith } = integration.start(
          scope,
          middlewareOptions
        );

        if (skipped) {
          return await runWith(async () => await handler(data, metadata));
        }

        try {
          const result = await runWith(
            async () => await handler(data, metadata)
          );

          await finish();

          return result;
        } catch (error) {
          await finish({ error: toError(error) });
          throw error;
        }
      },
      registerOptions
    );
  };

  const shutdown =
    (method: Method) =>
    async (...args: never[]): Promise<MethodResult> => {
      if (isFlushable(drain)) {
        // A pipeline reports a failed send itself; the SDK shuts down whatever the flush did.
        await Promise.allSettled([drain.flush()]);
      }

      return await method.apply(iii, args);
    };

  // One wrapper per method, so `iii.call === iii.call` holds on the wrapped client too.
  const wrappers = new WeakMap<Method, Method>();

  const wrap = (property: PropertyKey, method: Method): Method => {
    if (property === "shutdown") {
      return shutdown(method);
    }

    return (...args: never[]): MethodResult => {
      const result = method.apply(iii, args);

      return result === iii ? wrapped : result;
    };
  };

  const wrapped: TClient = new Proxy(iii, {
    get: (target, property) => {
      if (property === "registerFunction") {
        return registerFunction;
      }

      if (!isProperty(target, property)) {
        return;
      }

      const value = target[property];

      if (!isMethod(value)) {
        return value;
      }

      const known = wrappers.get(value);

      if (known !== undefined) {
        return known;
      }

      const wrapper = wrap(property, value);
      wrappers.set(value, wrapper);

      return wrapper;
    },
  });

  return wrapped;
};
