import type { WebSocket as CfWebSocket } from '@cloudflare/workers-types';
import {
  createDshDurableObjectRuntime,
  type DshDurableObjectRuntime,
  type DshDurableObjectRuntimeOptions,
} from './do-harness.ts';
import {
  createDshDurableObjectFetchHandler,
  type DshDurableObjectFetchHandler,
  type DshDurableObjectFetchHandlerOptions,
} from './http-handler.ts';

export interface DshDurableObjectControllerOptions extends DshDurableObjectRuntimeOptions {
  readonly maxBodyBytes?: number;
  readonly authorize?: DshDurableObjectFetchHandlerOptions['authorize'];
  readonly createWebSocketPair?: DshDurableObjectFetchHandlerOptions['createWebSocketPair'];
  readonly createUpgradeResponse?: DshDurableObjectFetchHandlerOptions['createUpgradeResponse'];
  readonly onCustomFetch?: (request: Request, runtime: DshDurableObjectRuntime) => Promise<Response | undefined>;
}

export interface DshDurableObjectController {
  getRuntime(): Promise<DshDurableObjectRuntime>;
  fetch(request: Request): Promise<Response>;
  webSocketMessage(ws: CfWebSocket, message: string | ArrayBuffer): Promise<void>;
  webSocketClose(ws: CfWebSocket): Promise<void>;
  alarm(): Promise<void>;
  hibernate(options?: { readonly keepWakeup?: boolean }): Promise<void>;
}

interface BootedState {
  readonly runtime: DshDurableObjectRuntime;
  readonly handler: DshDurableObjectFetchHandler;
}

/**
 * Create a drop-in Cloudflare Durable Object lifecycle controller with retryable
 * lazy boot, HTTP/WebSocket control-plane routing, alarm dispatch, and clean hibernation.
 */
export function createDshDurableObjectController(
  options: DshDurableObjectControllerOptions,
): DshDurableObjectController {
  let bootPromise: Promise<BootedState> | undefined;
  let hibernatingPromise: Promise<void> | undefined;

  const boot = (): Promise<BootedState> => {
    if (!bootPromise) {
      const pending: Promise<BootedState> = (async () => {
        if (hibernatingPromise !== undefined) {
          await hibernatingPromise;
        }
        const runtime = await createDshDurableObjectRuntime(options);
        const handler = createDshDurableObjectFetchHandler({
          runtime,
          ...(options.maxBodyBytes !== undefined ? { maxBodyBytes: options.maxBodyBytes } : {}),
          ...(options.authorize !== undefined ? { authorize: options.authorize } : {}),
          ...(options.createWebSocketPair !== undefined
            ? { createWebSocketPair: options.createWebSocketPair }
            : {}),
          ...(options.createUpgradeResponse !== undefined
            ? { createUpgradeResponse: options.createUpgradeResponse }
            : {}),
        });
        return { runtime, handler };
      })().catch(error => {
        if (bootPromise === pending) {
          bootPromise = undefined;
        }
        throw error;
      });
      bootPromise = pending;
    }
    return bootPromise;
  };

  return {
    async getRuntime(): Promise<DshDurableObjectRuntime> {
      return (await boot()).runtime;
    },

    async fetch(request: Request): Promise<Response> {
      const { runtime, handler } = await boot();
      if (options.onCustomFetch !== undefined) {
        const custom = await options.onCustomFetch(request, runtime);
        if (custom !== undefined) {
          return custom;
        }
      }
      return handler(request);
    },

    async webSocketMessage(ws: CfWebSocket, message: string | ArrayBuffer): Promise<void> {
      const { runtime } = await boot();
      await runtime.websocketBridge?.handleWebSocketMessage(ws, message);
    },

    async webSocketClose(ws: CfWebSocket): Promise<void> {
      const { runtime } = await boot();
      runtime.websocketBridge?.handleWebSocketClose(ws);
    },

    async alarm(): Promise<void> {
      const { runtime } = await boot();
      runtime.harness.onAlarm();
      await runtime.scheduler.processDueTasks();
    },

    async hibernate(hibernateOptions?: { readonly keepWakeup?: boolean }): Promise<void> {
      if (hibernatingPromise !== undefined) {
        await hibernatingPromise;
      }
      if (!bootPromise) return;
      const current = bootPromise;
      bootPromise = undefined;
      const teardown = (async () => {
        let booted: BootedState | undefined;
        try {
          booted = await current;
        } catch {
          return;
        }
        await booted.runtime.hibernate(hibernateOptions);
      })().finally(() => {
        if (hibernatingPromise === teardown) {
          hibernatingPromise = undefined;
        }
      });
      hibernatingPromise = teardown;
      await teardown;
    },
  };
}
