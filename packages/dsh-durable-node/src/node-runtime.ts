import { Context } from '@deepseek-ai/cordis';
import { Storage } from '@deepseek-ai/dsh-storage';
import {
  DurableCredentials,
  DurablePolicyService,
  DurableScheduleClock,
  DurableSessionPersistence,
  DurableStorageBackend,
  createDurableEntityStore,
  createDurableHarness,
  createDurableSubagentCoordinator,
  createDurableTaskScheduler,
  createDurableToolApprovalLedger,
  createDurableTurnRunner,
  type DurableAlarmHandle,
  type DurableEntityDefinition,
  type DurableEntityStore,
  type DurableHarness,
  type DurableKvHandle,
  type DurableObserver,
  type DurablePolicyConfig,
  type DurableScheduledTask,
  type DurableSubagentCoordinator,
  type DurableTaskScheduler,
  type DurableToolApprovalLedger,
  type DurableTurnApprovalDecider,
  type DurableTurnAutoCompactConfig,
  type DurableTurnModelAdapter,
  type DurableTurnRetryPolicy,
  type DurableTurnRunner,
  type DurableTurnToolExecutor,
  type DurableWorkingSetStats,
} from '@aiapp-dsh/dsh-durable-core';
import { createNodeSqliteHandle, createNodeSqliteKvHandle, type NodeSqliteHandle } from './sqlite-handle.ts';

export interface NodeDurableTurnsConfig {
  readonly model: DurableTurnModelAdapter;
  readonly tools: DurableTurnToolExecutor;
  readonly requireApproval?: DurableTurnApprovalDecider;
  readonly maxSteps?: number;
  readonly stepTimeoutMs?: number;
  readonly retryPolicy?: DurableTurnRetryPolicy;
  readonly autoCompact?: DurableTurnAutoCompactConfig;
  readonly retentionMs?: number;
  readonly maxHistoryRecords?: number;
  readonly unitName?: string;
}

export interface NodeDurableRuntimeOptions {
  readonly filename?: string;
  readonly backendName?: string;
  readonly policyConfig?: Partial<DurablePolicyConfig>;
  readonly schedulerConfig?: {
    readonly retentionMs?: number;
    readonly maxHistoryRecords?: number;
    readonly unitName?: string;
  };
  readonly subagentConfig?: {
    readonly maxDelegationDepth?: number;
    readonly retentionMs?: number;
    readonly maxHistoryRecords?: number;
    readonly unitName?: string;
  };
  readonly turns?: NodeDurableTurnsConfig;
  readonly entities?: readonly DurableEntityDefinition<unknown>[];
  readonly entityConfig?: {
    readonly maxChangelogEntries?: number;
    readonly changelogRetentionMs?: number;
  };
  readonly onScheduledTaskDue?: (task: DurableScheduledTask) => Promise<void> | void;
  readonly observer?: DurableObserver;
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
  readonly entityStore: DurableEntityStore;
  readonly durableHarness: DurableHarness;
  readonly scheduler: DurableTaskScheduler;
  readonly subagents: DurableSubagentCoordinator;
  readonly turnRunner?: DurableTurnRunner;
  readonly clock: DurableScheduleClock;
  readonly observer?: DurableObserver;
  getWorkingSetStats(): {
    readonly turns?: DurableWorkingSetStats;
    readonly tasks: DurableWorkingSetStats;
    readonly subagents: DurableWorkingSetStats;
  };
  shutdown(): Promise<void>;
}

const MAX_TIMEOUT_MS = 2_147_483_647;

function createNodeAlarmHandle(onFire: () => void, now: () => number = () => Date.now()): DurableAlarmHandle {
  let timer: ReturnType<typeof setTimeout> | undefined;
  let active = true;

  const arm = (targetMs: number): void => {
    if (!active) return;
    const remaining = targetMs - now();
    if (remaining <= 0) {
      timer = setTimeout(() => {
        timer = undefined;
        if (!active) return;
        onFire();
      }, 0);
      timer.unref?.();
      return;
    }
    const chunk = Math.min(remaining, MAX_TIMEOUT_MS);
    timer = setTimeout(() => {
      timer = undefined;
      if (!active) return;
      if (now() < targetMs) {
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

  const now = options.now ?? (() => Date.now());
  let shutDown = false;
  let clockRef: DurableScheduleClock | undefined;
  let schedulerRef: DurableTaskScheduler | undefined;
  const alarm = createNodeAlarmHandle(() => {
    if (!shutDown) {
      clockRef?.fire();
      void schedulerRef?.processDueTasks().catch(() => undefined);
    }
  }, now);
  const clock = new DurableScheduleClock(alarm, work => {
    void work.catch(() => undefined);
  });
  clockRef = clock;

  const ctx = new Context();
  let backend: DurableStorageBackend | undefined;
  let unregisterBackend: (() => void) | undefined;
  let approvals: DurableToolApprovalLedger | undefined;
  let scheduler: DurableTaskScheduler | undefined;
  let subagents: DurableSubagentCoordinator | undefined;
  let turnRunner: DurableTurnRunner | undefined;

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

    let durableHarnessRef: DurableHarness | undefined;
    const entityStore = createDurableEntityStore({
      storage: sql,
      ...(options.entities !== undefined ? { definitions: options.entities } : {}),
      ...(options.entityConfig?.maxChangelogEntries !== undefined
        ? { maxChangelogEntries: options.entityConfig.maxChangelogEntries }
        : {}),
      ...(options.entityConfig?.changelogRetentionMs !== undefined
        ? { changelogRetentionMs: options.entityConfig.changelogRetentionMs }
        : {}),
      isSessionWriteOwned: id => sessionPersistence.isWriteOwned(id),
      onSessionEvents: (sid, evs) => {
        durableHarnessRef?.events.publish(sid, evs);
      },
      onEntityChanges: changes => {
        for (const ch of changes) {
          durableHarnessRef?.events.publishEntityChange(ch);
        }
      },
      ...(options.now !== undefined ? { now: options.now } : {}),
    });

    const durableHarness = createDurableHarness({
      sessionPersistence,
      policy: ctx.durablePolicy,
      approvals,
      entityStore,
      ...(options.now !== undefined ? { now: options.now } : {}),
    });
    durableHarnessRef = durableHarness;

    scheduler = createDurableTaskScheduler({
      backend,
      alarm,
      onTaskDue: async task => {
        if (
          (task.kind === 'resume_turn' || task.kind === 'sleep' || task.kind === 'wait_for_event') &&
          turnRunner !== undefined
        ) {
          await turnRunner.resumeTurn(task.sessionId).catch(() => undefined);
        }
        await options.onScheduledTaskDue?.(task);
      },
      ...(options.schedulerConfig?.retentionMs !== undefined ? { retentionMs: options.schedulerConfig.retentionMs } : {}),
      ...(options.schedulerConfig?.maxHistoryRecords !== undefined
        ? { maxHistoryRecords: options.schedulerConfig.maxHistoryRecords }
        : {}),
      ...(options.schedulerConfig?.unitName !== undefined ? { unitName: options.schedulerConfig.unitName } : {}),
      ...(options.observer !== undefined ? { observer: options.observer } : {}),
      ...(options.now !== undefined ? { now: options.now } : {}),
    });
    schedulerRef = scheduler;
    await scheduler.open();

    subagents = createDurableSubagentCoordinator({
      backend,
      durableHarness,
      sessionPersistence,
      scheduler,
      ...(options.subagentConfig?.maxDelegationDepth !== undefined
        ? { maxDelegationDepth: options.subagentConfig.maxDelegationDepth }
        : {}),
      ...(options.subagentConfig?.retentionMs !== undefined ? { retentionMs: options.subagentConfig.retentionMs } : {}),
      ...(options.subagentConfig?.maxHistoryRecords !== undefined
        ? { maxHistoryRecords: options.subagentConfig.maxHistoryRecords }
        : {}),
      ...(options.subagentConfig?.unitName !== undefined ? { unitName: options.subagentConfig.unitName } : {}),
      ...(options.turns !== undefined
        ? {
            runChild: async record => {
              if (turnRunner === undefined) {
                throw new Error('TurnRunner is not initialized');
              }
              const outcome = await turnRunner.submitTurn({
                sessionId: record.childSessionId,
                requestId: `subagent:${record.id}`,
                prompt: record.prompt,
              });
              const readHandle = await sessionPersistence.open(record.childSessionId, 'read');
              try {
                const evs = (await readHandle.read(0)).events;
                let text: string | undefined;
                for (let i = evs.length - 1; i >= 0; i -= 1) {
                  const ev = evs[i];
                  if (ev?.type === 'assistant/message') {
                    const joined = ev.data.message.content
                      .map(block => (block.type === 'text' ? block.text : ''))
                      .join('');
                    if (joined.length > 0) {
                      text = joined;
                      break;
                    }
                  }
                }
                return { status: outcome.status, ...(text !== undefined ? { text } : {}) };
              } finally {
                await readHandle.close();
              }
            },
          }
        : {}),
      ...(options.observer !== undefined ? { observer: options.observer } : {}),
      ...(options.now !== undefined ? { now: options.now } : {}),
    });
    await subagents.open();

    if (options.turns !== undefined) {
      turnRunner = createDurableTurnRunner({
        backend,
        sessionPersistence,
        durableHarness,
        policy: ctx.durablePolicy,
        approvals,
        entityStore,
        model: options.turns.model,
        tools: options.turns.tools,
        clock,
        scheduler,
        ...(options.observer !== undefined ? { observer: options.observer } : {}),
        ...(options.turns.requireApproval !== undefined ? { requireApproval: options.turns.requireApproval } : {}),
        ...(options.turns.retryPolicy !== undefined ? { retryPolicy: options.turns.retryPolicy } : {}),
        ...(options.turns.autoCompact !== undefined ? { autoCompact: options.turns.autoCompact } : {}),
        ...(options.turns.maxSteps !== undefined ? { maxSteps: options.turns.maxSteps } : {}),
        ...(options.turns.stepTimeoutMs !== undefined ? { stepTimeoutMs: options.turns.stepTimeoutMs } : {}),
        ...(options.turns.retentionMs !== undefined ? { retentionMs: options.turns.retentionMs } : {}),
        ...(options.turns.maxHistoryRecords !== undefined
          ? { maxHistoryRecords: options.turns.maxHistoryRecords }
          : {}),
        ...(options.turns.unitName !== undefined ? { unitName: options.turns.unitName } : {}),
        ...(options.now !== undefined ? { now: options.now } : {}),
      });
      await turnRunner.open();
    }

    let earliestWakeAt: number | undefined;
    for (const task of scheduler.listPending()) {
      if (task.wakeAt !== null && (earliestWakeAt === undefined || task.wakeAt < earliestWakeAt)) {
        earliestWakeAt = task.wakeAt;
      }
    }
    if (earliestWakeAt !== undefined) {
      await alarm.setAlarm(earliestWakeAt);
    }

    const bootedApprovals = approvals;
    const bootedScheduler = scheduler;
    const bootedSubagents = subagents;
    const bootedTurnRunner = turnRunner;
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
      await step(() => bootedTurnRunner?.close());
      await step(() => bootedSubagents.close());
      await step(() => bootedScheduler.close());
      await step(() => sessionPersistence.flush());
      await step(() => clock.flush());
      await step(() => bootedApprovals.close());
      await step(() => ctx.fiber.dispose());
      await step(() => bootedUnregister());
      await step(() => bootedBackend.close());
      await step(() => sql.close());
      if (firstError !== undefined) throw firstError;
    };

    return {
      ctx,
      sql,
      kv,
      backend,
      sessionPersistence,
      credentials,
      policy: ctx.durablePolicy,
      approvals,
      entityStore,
      durableHarness,
      scheduler,
      subagents,
      ...(turnRunner !== undefined ? { turnRunner } : {}),
      clock,
      ...(options.observer !== undefined ? { observer: options.observer } : {}),
      getWorkingSetStats: () => ({
        ...(bootedTurnRunner !== undefined ? { turns: bootedTurnRunner.getWorkingSetStats() } : {}),
        tasks: bootedScheduler.getWorkingSetStats(),
        subagents: bootedSubagents.getWorkingSetStats(),
      }),
      shutdown,
    };
  } catch (error) {
    shutDown = true;
    await alarm.deleteAlarm().catch(() => undefined);
    await turnRunner?.close().catch(() => undefined);
    await subagents?.close().catch(() => undefined);
    await scheduler?.close().catch(() => undefined);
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
