import type { DurableObjectState, DurableObjectStorage } from '@cloudflare/workers-types';
import { Context } from '@deepseek-ai/cordis';
import { Storage } from '@deepseek-ai/dsh-storage';
import {
  DurableCredentials,
  DurablePolicyService,
  DurableScheduleClock,
  DurableSessionPersistence,
  DurableStorageBackend,
  createDurableHarness,
  createDurableToolApprovalLedger,
  type DurableHarness,
  type DurablePolicyConfig,
  type DurableToolApprovalLedger,
} from '@aiapp-dsh/dsh-durable-core';
import { adaptCloudflareDurableStorage } from './adapters.ts';

export interface DshDurableObjectHarnessOptions {
  readonly state: Pick<DurableObjectState, 'blockConcurrencyWhile' | 'waitUntil'>;
  readonly clock: DurableScheduleClock;
  readonly onFlush?: () => Promise<void>;
}

/**
 * Thin lifecycle coordinator for running `dsh-durable-core` inside a Cloudflare
 * Durable Object (concurrency gating, alarm firing, wakeup confirmation, flush).
 */
export class DshDurableObjectHarness {
  private readonly state: Pick<DurableObjectState, 'blockConcurrencyWhile' | 'waitUntil'>;
  private readonly clock: DurableScheduleClock;
  private readonly onFlush?: () => Promise<void>;

  constructor(options: DshDurableObjectHarnessOptions) {
    this.state = options.state;
    this.clock = options.clock;
    this.onFlush = options.onFlush;
  }

  blockConcurrencyWhile<T>(closure: () => Promise<T>): Promise<T> {
    return this.state.blockConcurrencyWhile(closure);
  }

  onAlarm(): void {
    this.clock.fire();
  }

  async confirmWakeup(): Promise<void> {
    await this.clock.confirmWakeup();
  }

  async flush(): Promise<void> {
    await this.clock.flush();
    if (this.onFlush) {
      await this.onFlush();
    }
  }
}

export interface DshDurableObjectRuntimeOptions {
  readonly state: Pick<DurableObjectState, 'blockConcurrencyWhile' | 'waitUntil'>;
  readonly storage: DurableObjectStorage;
  readonly backendName?: string;
  readonly policyConfig?: Partial<DurablePolicyConfig>;
  readonly now?: () => number;
}

export interface DshDurableObjectRuntime {
  readonly ctx: Context;
  readonly harness: DshDurableObjectHarness;
  readonly backend: DurableStorageBackend;
  readonly sessionPersistence: DurableSessionPersistence;
  readonly credentials: DurableCredentials;
  readonly policy: DurablePolicyService;
  readonly approvals: DurableToolApprovalLedger;
  readonly durableHarness: DurableHarness;
  readonly clock: DurableScheduleClock;
  hibernate(options?: { readonly keepWakeup?: boolean }): Promise<void>;
}

/**
 * Boot a complete Cordis-integrated Durable Object runtime over Cloudflare DO storage:
 * Storage hub + `DurableStorageBackend` + `DurableSessionPersistence` + `DurableCredentials`
 * + `DurablePolicyService` + `DurableToolApprovalLedger` + `DurableScheduleClock`.
 */
export async function createDshDurableObjectRuntime(
  options: DshDurableObjectRuntimeOptions,
): Promise<DshDurableObjectRuntime> {
  const backendName = options.backendName ?? 'durable';
  const adapted = adaptCloudflareDurableStorage(options.storage, work => options.state.waitUntil(work));
  let sessionPersistenceRef: DurableSessionPersistence | undefined;
  const harness = new DshDurableObjectHarness({
    state: options.state,
    clock: adapted.clock,
    onFlush: async () => {
      await sessionPersistenceRef?.flush();
    },
  });

  return harness.blockConcurrencyWhile(async () => {
    const ctx = new Context();
    await ctx.plugin(Storage);

    const backend = adapted.createStorageBackend();
    const unregisterBackend = ctx.storage.backend.register(backendName, backend);

    const sessionPersistence = adapted.createSessionPersistence(ctx);
    sessionPersistenceRef = sessionPersistence;
    const credentials = adapted.createCredentials(ctx);
    await ctx.plugin(DurablePolicyService, {
      backendName,
      defaultRetentionMs: options.policyConfig?.defaultRetentionMs ?? 24 * 60 * 60 * 1000,
      maxRequestIds: options.policyConfig?.maxRequestIds ?? 4096,
      unitName: options.policyConfig?.unitName ?? 'dsh_durable_policy',
    });

    const approvals = createDurableToolApprovalLedger(
      backend,
      options.now !== undefined ? { now: options.now } : {},
    );
    await approvals.open();

    let hibernated = false;
    const hibernate = async (hibernateOptions?: { readonly keepWakeup?: boolean }): Promise<void> => {
      if (hibernated) return;
      hibernated = true;
      let firstError: unknown;
      const step = async (fn: () => Promise<void> | void): Promise<void> => {
        try {
          await fn();
        } catch (error) {
          if (firstError === undefined) firstError = error;
        }
      };
      if (hibernateOptions?.keepWakeup === true) {
        await step(() => harness.confirmWakeup());
      }
      await step(() => harness.flush());
      await step(() => approvals.close());
      await step(() => ctx.fiber.dispose());
      await step(() => unregisterBackend());
      await step(() => backend.close());
      if (firstError !== undefined) throw firstError;
    };

    const durableHarness = createDurableHarness({
      sessionPersistence,
      policy: ctx.durablePolicy,
      approvals,
      ...(options.now !== undefined ? { now: options.now } : {}),
    });

    return {
      ctx,
      harness,
      backend,
      sessionPersistence,
      credentials,
      policy: ctx.durablePolicy,
      approvals,
      durableHarness,
      clock: adapted.clock,
      hibernate,
    };
  });
}
