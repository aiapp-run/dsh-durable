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
  type DurableAlarmHandle,
  type DurableHarness,
  type DurableKvHandle,
  type DurablePolicyConfig,
  type DurableToolApprovalLedger,
} from '@aiapp-dsh/dsh-durable-core';
import { createNodeSqliteHandle, createNodeSqliteKvHandle, type NodeSqliteHandle } from './sqlite-handle.ts';

export interface NodeDurableRuntimeOptions {
  readonly filename?: string;
  readonly backendName?: string;
  readonly policyConfig?: Partial<DurablePolicyConfig>;
  readonly now?: () => number;
}

export interface NodeDurableRuntime {
  readonly ctx: Context;
  readonly sql: NodeSqliteHandle;
  readonly kv: DurableKvHandle;
  readonly backend: DurableStorageBackend;
  readonly sessionPersistence: DurableSessionPersistence;
  readonly credentials: DurableCredentials;
  readonly policy: DurablePolicyService;
  readonly approvals: DurableToolApprovalLedger;
  readonly durableHarness: DurableHarness;
  readonly clock: DurableScheduleClock;
  shutdown(): Promise<void>;
}

const MAX_TIMEOUT_MS = 2_147_483_647;

function createNodeAlarmHandle(onFire: () => void): DurableAlarmHandle {
  let timer: ReturnType<typeof setTimeout> | undefined;
  let active = true;

  const arm = (targetMs: number): void => {
    if (!active) return;
    const remaining = targetMs - Date.now();
    if (remaining <= 0) {
      timer = undefined;
      onFire();
      return;
    }
    const chunk = Math.min(remaining, MAX_TIMEOUT_MS);
    timer = setTimeout(() => {
      timer = undefined;
      if (!active) return;
      if (Date.now() < targetMs) {
        arm(targetMs);
        return;
      }
      onFire();
    }, chunk);
    timer.unref?.();
  };

  return {
    async setAlarm(scheduledTime: number | Date) {
      if (timer !== undefined) {
        clearTimeout(timer);
        timer = undefined;
      }
      active = true;
      const targetMs = typeof scheduledTime === 'number' ? scheduledTime : scheduledTime.getTime();
      arm(targetMs);
    },
    async deleteAlarm() {
      active = false;
      if (timer !== undefined) {
        clearTimeout(timer);
        timer = undefined;
      }
    },
  };
}

/**
 * Boot a complete Node.js durable runtime backed by `node:sqlite` (WAL).
 */
export async function createNodeDurableRuntime(
  options: NodeDurableRuntimeOptions = {},
): Promise<NodeDurableRuntime> {
  const backendName = options.backendName ?? 'durable';
  const sql = createNodeSqliteHandle(options.filename !== undefined ? { filename: options.filename } : {});
  const kv = createNodeSqliteKvHandle(sql);

  let shutDown = false;
  let clockRef: DurableScheduleClock | undefined;
  const alarm = createNodeAlarmHandle(() => {
    if (!shutDown) {
      clockRef?.fire();
    }
  });
  const clock = new DurableScheduleClock(alarm, work => {
    void work.catch(() => undefined);
  });
  clockRef = clock;

  const ctx = new Context();
  let backend: DurableStorageBackend | undefined;
  let unregisterBackend: (() => void) | undefined;
  let approvals: DurableToolApprovalLedger | undefined;

  try {
    await ctx.plugin(Storage);

    backend = new DurableStorageBackend(sql);
    unregisterBackend = ctx.storage.backend.register(backendName, backend);
    const sessionPersistence = new DurableSessionPersistence(ctx, sql);
    const credentials = new DurableCredentials(ctx, kv);

    await ctx.plugin(DurablePolicyService, {
      backendName,
      defaultRetentionMs: options.policyConfig?.defaultRetentionMs ?? 24 * 60 * 60 * 1000,
      maxRequestIds: options.policyConfig?.maxRequestIds ?? 4096,
      unitName: options.policyConfig?.unitName ?? 'dsh_durable_policy',
    });

    approvals = createDurableToolApprovalLedger(
      backend,
      options.now !== undefined ? { now: options.now } : {},
    );
    await approvals.open();

    const bootedApprovals = approvals;
    const bootedBackend = backend;
    const bootedUnregister = unregisterBackend;

    const shutdown = async (): Promise<void> => {
      if (shutDown) return;
      shutDown = true;
      let firstError: unknown;
      const step = async (fn: () => Promise<void> | void): Promise<void> => {
        try {
          await fn();
        } catch (error) {
          if (firstError === undefined) firstError = error;
        }
      };
      await step(() => alarm.deleteAlarm());
      await step(() => sessionPersistence.flush());
      await step(() => clock.flush());
      await step(() => bootedApprovals.close());
      await step(() => ctx.fiber.dispose());
      await step(() => bootedUnregister());
      await step(() => bootedBackend.close());
      await step(() => sql.close());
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
      sql,
      kv,
      backend,
      sessionPersistence,
      credentials,
      policy: ctx.durablePolicy,
      approvals,
      durableHarness,
      clock,
      shutdown,
    };
  } catch (error) {
    shutDown = true;
    await alarm.deleteAlarm().catch(() => undefined);
    await approvals?.close().catch(() => undefined);
    await ctx.fiber.dispose().catch(() => undefined);
    try {
      unregisterBackend?.();
    } catch {
      // Ignore cleanup errors during partial boot rollback.
    }
    await backend?.close().catch(() => undefined);
    try {
      sql.close();
    } catch {
      // Ignore close errors during partial boot rollback.
    }
    throw error;
  }
}
