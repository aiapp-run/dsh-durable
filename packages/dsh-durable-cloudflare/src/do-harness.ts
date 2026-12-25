import type { DurableObjectState, DurableObjectStorage } from '@cloudflare/workers-types';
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
  type DurableEntityDefinition,
  type DurableEntityStore,
  type DurableHarness,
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
import { adaptCloudflareDurableStorage } from './adapters.ts';
import { createHibernatableSessionBridge, type HibernatableSessionBridge } from './websocket-bridge.ts';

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

export interface DshDurableObjectTurnsConfig {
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

export interface DshDurableObjectRuntimeOptions {
  readonly state: Pick<DurableObjectState, 'blockConcurrencyWhile' | 'waitUntil'> &
    Partial<Pick<DurableObjectState, 'acceptWebSocket' | 'getWebSockets'>>;
  readonly storage: DurableObjectStorage;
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
  readonly turns?: DshDurableObjectTurnsConfig;
  readonly entities?: readonly DurableEntityDefinition<unknown>[];
  readonly entityConfig?: {
    readonly maxChangelogEntries?: number;
    readonly changelogRetentionMs?: number;
  };
  readonly onScheduledTaskDue?: (task: DurableScheduledTask) => Promise<void> | void;
  readonly observer?: DurableObserver;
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
  readonly entityStore: DurableEntityStore;
  readonly durableHarness: DurableHarness;
  readonly scheduler: DurableTaskScheduler;
  readonly subagents: DurableSubagentCoordinator;
  readonly turnRunner?: DurableTurnRunner;
  readonly websocketBridge?: HibernatableSessionBridge;
  readonly clock: DurableScheduleClock;
  readonly observer?: DurableObserver;
  getWorkingSetStats(): {
    readonly turns?: DurableWorkingSetStats;
    readonly tasks: DurableWorkingSetStats;
    readonly subagents: DurableWorkingSetStats;
  };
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
    let backend: DurableStorageBackend | undefined;
    let unregisterBackend: (() => void) | undefined;
    let approvals: DurableToolApprovalLedger | undefined;
    let scheduler: DurableTaskScheduler | undefined;
    let subagents: DurableSubagentCoordinator | undefined;
    let turnRunner: DurableTurnRunner | undefined;
    let websocketBridge: HibernatableSessionBridge | undefined;

    try {
      await ctx.plugin(Storage);

      backend = adapted.createStorageBackend();
      unregisterBackend = ctx.storage.backend.register(backendName, backend);

      const sessionPersistence = adapted.createSessionPersistence(ctx);
      sessionPersistenceRef = sessionPersistence;
      const credentials = adapted.createCredentials(ctx);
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
        storage: adapted.sql,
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
        alarm: adapted.alarm,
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
      await scheduler.open();

      subagents = createDurableSubagentCoordinator({
        backend,
        durableHarness,
        sessionPersistence,
        scheduler,
        keepAlive: work => options.state.waitUntil(work),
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
          clock: adapted.clock,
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

      const acceptWebSocket = options.state.acceptWebSocket;
      const getWebSockets = options.state.getWebSockets;
      websocketBridge =
        typeof acceptWebSocket === 'function' && typeof getWebSockets === 'function'
          ? createHibernatableSessionBridge({
              state: {
                acceptWebSocket: (ws, tags) => acceptWebSocket.call(options.state, ws, tags),
                getWebSockets: tag => getWebSockets.call(options.state, tag),
              },
              sessionPersistence,
              durableHarness,
              sessionStream: durableHarness.events,
              entityStore,
            })
          : undefined;

      const bootedApprovals = approvals;
      const bootedScheduler = scheduler;
      const bootedSubagents = subagents;
      const bootedTurnRunner = turnRunner;
      const bootedBackend = backend;
      const bootedUnregister = unregisterBackend;
      const bootedBridge = websocketBridge;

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
        await step(() => bootedBridge?.dispose());
        await step(() => harness.flush());
        await step(() => bootedTurnRunner?.close());
        await step(() => bootedSubagents.close());
        await step(() => bootedScheduler.close());
        await step(() => bootedApprovals.close());
        await step(() => ctx.fiber.dispose());
        await step(() => bootedUnregister());
        await step(() => bootedBackend.close());
        if (firstError !== undefined) throw firstError;
      };

      return {
        ctx,
        harness,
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
        ...(websocketBridge !== undefined ? { websocketBridge } : {}),
        clock: adapted.clock,
        ...(options.observer !== undefined ? { observer: options.observer } : {}),
        getWorkingSetStats: () => ({
          ...(bootedTurnRunner !== undefined ? { turns: bootedTurnRunner.getWorkingSetStats() } : {}),
          tasks: bootedScheduler.getWorkingSetStats(),
          subagents: bootedSubagents.getWorkingSetStats(),
        }),
        hibernate,
      };
    } catch (error) {
      await Promise.resolve().then(() => websocketBridge?.dispose()).catch(() => undefined);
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
      throw error;
    }
  });
}
