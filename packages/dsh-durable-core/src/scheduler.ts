import type { SessionId } from '@deepseek-ai/dsh-session';
import type { KvUnit, StorageBackend } from '@deepseek-ai/dsh-storage';
import type { DurableAlarmHandle, DurableWorkingSetStats } from './contracts.ts';
import { emitDurableTrace, type DurableObserver } from './observer.ts';
import { FORBIDDEN_PROTOTYPE_KEYS } from './payload-scan.ts';
import { isIndexedDurableStorageBackend } from './storage-backend.ts';

const TASKS_TABLE = 'tasks';
const EVENT_KEY_MAX_CHARS = 256;

export type DurableScheduledTaskKind = 'resume_turn' | 'sleep' | 'wait_for_event';

export type DurableScheduledTaskStatus = 'pending' | 'resolved' | 'timed_out' | 'cancelled';

export interface DurableScheduledTask {
  readonly id: string;
  readonly kind: DurableScheduledTaskKind;
  readonly sessionId: SessionId;
  readonly status: DurableScheduledTaskStatus;
  readonly wakeAt: number | null;
  readonly eventKey?: string;
  readonly payload?: unknown;
  readonly createdAt: number;
  readonly updatedAt: number;
}

export interface DurableTaskSchedulerOptions {
  readonly backend: StorageBackend;
  readonly alarm?: DurableAlarmHandle;
  readonly onTaskDue?: (task: DurableScheduledTask) => Promise<void> | void;
  readonly observer?: DurableObserver;
  readonly unitName?: string;
  readonly retentionMs?: number;
  readonly maxHistoryRecords?: number;
  readonly now?: () => number;
}

export interface DurableTaskScheduler {
  open(): Promise<void>;
  scheduleResumeTurn(sessionId: SessionId, delayMs?: number): Promise<DurableScheduledTask>;
  scheduleSleep(sessionId: SessionId, delayMs: number, payload?: unknown): Promise<DurableScheduledTask>;
  waitForEvent(
    sessionId: SessionId,
    eventKey: string,
    options?: { readonly timeoutMs?: number },
  ): Promise<DurableScheduledTask>;
  signalEvent(sessionId: SessionId, eventKey: string, payload?: unknown): Promise<readonly DurableScheduledTask[]>;
  cancelTask(taskId: string): Promise<boolean>;
  processDueTasks(): Promise<readonly DurableScheduledTask[]>;
  pruneHistory(): Promise<number>;
  purgeSession(sessionId: SessionId): Promise<number>;
  getTask(taskId: string): DurableScheduledTask | undefined;
  listPending(sessionId?: SessionId): readonly DurableScheduledTask[];
  listTasks(sessionId?: SessionId): readonly DurableScheduledTask[];
  getWorkingSetStats(): DurableWorkingSetStats;
  close(): Promise<void>;
}

function isPlainRecord(value: unknown): value is Record<string, unknown> {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) return false;
  for (const key of Object.getOwnPropertyNames(value)) {
    if (FORBIDDEN_PROTOTYPE_KEYS.has(key)) return false;
  }
  return true;
}

function isTaskKind(value: unknown): value is DurableScheduledTaskKind {
  return value === 'resume_turn' || value === 'sleep' || value === 'wait_for_event';
}

function isTaskStatus(value: unknown): value is DurableScheduledTaskStatus {
  return value === 'pending' || value === 'resolved' || value === 'timed_out' || value === 'cancelled';
}

function parseStoredTask(raw: unknown): DurableScheduledTask | undefined {
  if (!isPlainRecord(raw)) return undefined;
  const id = Reflect.get(raw, 'id');
  const kind = Reflect.get(raw, 'kind');
  const sessionId = Reflect.get(raw, 'sessionId');
  const status = Reflect.get(raw, 'status');
  const wakeAt = Reflect.get(raw, 'wakeAt');
  const createdAt = Reflect.get(raw, 'createdAt');
  const updatedAt = Reflect.get(raw, 'updatedAt');
  if (
    typeof id !== 'string' ||
    id.length === 0 ||
    !isTaskKind(kind) ||
    typeof sessionId !== 'string' ||
    sessionId.length === 0 ||
    !isTaskStatus(status) ||
    (wakeAt !== null && (typeof wakeAt !== 'number' || !Number.isSafeInteger(wakeAt) || wakeAt < 0)) ||
    typeof createdAt !== 'number' ||
    !Number.isSafeInteger(createdAt) ||
    typeof updatedAt !== 'number' ||
    !Number.isSafeInteger(updatedAt)
  ) {
    return undefined;
  }
  const eventKey = Reflect.get(raw, 'eventKey');
  const payload = Reflect.get(raw, 'payload');
  return {
    id,
    kind,
    sessionId: sessionId as SessionId,
    status,
    wakeAt,
    ...(typeof eventKey === 'string' && eventKey.length > 0 ? { eventKey } : {}),
    ...(payload !== undefined ? { payload } : {}),
    createdAt,
    updatedAt,
  };
}

function assertValidDelayMs(delayMs: number, label: string): number {
  if (typeof delayMs !== 'number' || !Number.isFinite(delayMs) || delayMs < 0) {
    throw new RangeError(`${label} must be a non-negative finite number`);
  }
  return Math.trunc(delayMs);
}

/**
 * Persistent alarm, `sleep`, and `waitForEvent` scheduler backed by {@link StorageBackend}.
 * Survives Cloudflare Durable Object cold eviction and re-arms the host alarm to the earliest pending deadline.
 */
export function createDurableTaskScheduler(options: DurableTaskSchedulerOptions): DurableTaskScheduler {
  const unitName = options.unitName ?? 'dsh_durable_scheduler';
  const retentionMs = options.retentionMs;
  const maxHistoryRecords = options.maxHistoryRecords;
  if (retentionMs !== undefined && (!Number.isSafeInteger(retentionMs) || retentionMs < 1)) {
    throw new RangeError(`retentionMs must be a positive safe integer, got ${String(retentionMs)}`);
  }
  if (maxHistoryRecords !== undefined && (!Number.isSafeInteger(maxHistoryRecords) || maxHistoryRecords < 0)) {
    throw new RangeError(`maxHistoryRecords must be a non-negative safe integer, got ${String(maxHistoryRecords)}`);
  }
  const now = options.now ?? (() => Date.now());

  let unit: KvUnit | undefined;
  let opening: Promise<void> | undefined;
  let closed = false;
  let tail: Promise<unknown> = Promise.resolve();
  const tasks = new Map<string, DurableScheduledTask>();
  const indexedBackend = isIndexedDurableStorageBackend(options.backend) ? options.backend : undefined;
  let coldBootMode: 'indexed-active' | 'full-scan' | undefined;
  let coldBootLoadedRows: number | undefined;

  const listAllPersistedTasks = (): DurableScheduledTask[] => {
    if (indexedBackend === undefined) {
      return [...tasks.values()];
    }
    const merged = new Map<string, DurableScheduledTask>();
    const rawMap = indexedBackend.listRecords(unitName, TASKS_TABLE);
    for (const raw of Object.values(rawMap)) {
      const parsed = parseStoredTask(raw);
      if (parsed !== undefined) {
        merged.set(parsed.id, parsed);
      }
    }
    for (const [id, active] of tasks) {
      merged.set(id, active);
    }
    return [...merged.values()];
  };

  const exclusive = <T>(operation: () => Promise<T>): Promise<T> => {
    const result = tail.then(operation);
    tail = result.catch(() => {});
    return result;
  };

  const assertOpen = (): KvUnit => {
    if (closed || unit === undefined) {
      throw new Error('DurableTaskScheduler is not open');
    }
    return unit;
  };

  const syncHostAlarm = async (): Promise<void> => {
    if (options.alarm === undefined) return;
    let earliest: number | undefined;
    for (const task of tasks.values()) {
      if (task.status === 'pending' && task.wakeAt !== null) {
        if (earliest === undefined || task.wakeAt < earliest) {
          earliest = task.wakeAt;
        }
      }
    }
    if (earliest !== undefined) {
      await options.alarm.setAlarm(earliest);
    } else {
      await options.alarm.deleteAlarm();
    }
  };

  const notifyDue = async (fired: readonly DurableScheduledTask[]): Promise<void> => {
    for (const task of fired) {
      if (task.status === 'resolved' || task.status === 'timed_out') {
        emitDurableTrace(options.observer, {
          kind: 'scheduler_wake',
          taskId: task.id,
          taskKind: task.kind,
          sessionId: task.sessionId,
          status: task.status,
          time: task.updatedAt,
        });
      }
    }
    if (options.onTaskDue === undefined) return;
    for (const task of fired) {
      try {
        await options.onTaskDue(task);
      } catch {
        // Isolate observer/handler faults across scheduled tasks.
      }
    }
  };

  const pruneHistoryLocked = async (kv: KvUnit, excludeIds?: ReadonlySet<string>): Promise<number> => {
    if (retentionMs === undefined && maxHistoryRecords === undefined) return 0;
    if (
      indexedBackend !== undefined &&
      retentionMs === undefined &&
      maxHistoryRecords !== undefined &&
      indexedBackend.countRecords(unitName, TASKS_TABLE) - tasks.size <= maxHistoryRecords
    ) {
      return 0;
    }
    const cutoff = retentionMs !== undefined ? now() - retentionMs : undefined;
    const toDelete = new Set<string>();
    const retainedTerminal: DurableScheduledTask[] = [];

    for (const task of listAllPersistedTasks()) {
      if (task.status === 'pending' || excludeIds?.has(task.id)) continue;
      if (cutoff !== undefined && task.updatedAt <= cutoff) {
        toDelete.add(task.id);
      } else {
        retainedTerminal.push(task);
      }
    }

    if (maxHistoryRecords !== undefined && retainedTerminal.length > maxHistoryRecords) {
      retainedTerminal.sort((a, b) => a.updatedAt - b.updatedAt || a.createdAt - b.createdAt);
      const excess = retainedTerminal.length - maxHistoryRecords;
      for (let i = 0; i < excess; i += 1) {
        toDelete.add(retainedTerminal[i]!.id);
      }
    }

    if (toDelete.size === 0) return 0;
    const ids = [...toDelete];
    await kv.deleteRecords(TASKS_TABLE, ids);
    for (const id of ids) {
      tasks.delete(id);
    }
    return ids.length;
  };

  return {
    open() {
      if (unit !== undefined) return Promise.resolve();
      if (opening !== undefined) return opening;
      opening = (async () => {
        if (options.backend.kv === undefined) {
          throw new Error('StorageBackend does not provide kv facet');
        }
        closed = false;
        const openedUnit = await options.backend.kv.open({
          name: unitName,
          version: 1,
          tables: [TASKS_TABLE],
          hasGlobal: false,
        });
        unit = openedUnit;
        if (indexedBackend !== undefined && indexedBackend.isActiveIndexInitialized(unitName, TASKS_TABLE)) {
          coldBootMode = 'indexed-active';
          const rawActive = indexedBackend.listActiveRecords(unitName, TASKS_TABLE);
          const entries = Object.entries(rawActive);
          coldBootLoadedRows = entries.length;
          for (const [key, raw] of entries) {
            const parsed = parseStoredTask(raw);
            if (parsed !== undefined && parsed.status === 'pending') {
              tasks.set(parsed.id, parsed);
            } else {
              indexedBackend.setRecordActive(unitName, TASKS_TABLE, key, false);
            }
          }
        } else {
          coldBootMode = 'full-scan';
          const snapshot = await openedUnit.loadAll();
          const rawTable = snapshot.tables[TASKS_TABLE] ?? {};
          coldBootLoadedRows = Object.keys(rawTable).length;
          for (const raw of Object.values(rawTable)) {
            const parsed = parseStoredTask(raw);
            if (parsed !== undefined && (indexedBackend === undefined || parsed.status === 'pending')) {
              tasks.set(parsed.id, parsed);
            }
          }
          if (indexedBackend !== undefined) {
            await indexedBackend.markActiveIndexInitialized(unitName, TASKS_TABLE, [...tasks.keys()]);
          }
        }
        await pruneHistoryLocked(openedUnit);
      })().finally(() => {
        opening = undefined;
      });
      return opening;
    },

    scheduleResumeTurn(sessionId: SessionId, delayMs = 0): Promise<DurableScheduledTask> {
      const safeDelay = assertValidDelayMs(delayMs, 'delayMs');
      return exclusive(async () => {
        const kv = assertOpen();
        const currentNow = now();
        const wakeAt = currentNow + safeDelay;
        for (const existing of tasks.values()) {
          if (existing.kind === 'resume_turn' && existing.sessionId === sessionId && existing.status === 'pending') {
            const nextWakeAt = existing.wakeAt !== null && existing.wakeAt < wakeAt ? existing.wakeAt : wakeAt;
            const updated: DurableScheduledTask = {
              ...existing,
              wakeAt: nextWakeAt,
              updatedAt: currentNow,
            };
            indexedBackend?.setRecordActive(unitName, TASKS_TABLE, updated.id, true);
            await kv.putRecord(TASKS_TABLE, updated.id, updated);
            tasks.set(updated.id, updated);
            await syncHostAlarm();
            return updated;
          }
        }
        const created: DurableScheduledTask = {
          id: crypto.randomUUID(),
          kind: 'resume_turn',
          sessionId,
          status: 'pending',
          wakeAt,
          createdAt: currentNow,
          updatedAt: currentNow,
        };
        indexedBackend?.setRecordActive(unitName, TASKS_TABLE, created.id, true);
        await kv.putRecord(TASKS_TABLE, created.id, created);
        tasks.set(created.id, created);
        await syncHostAlarm();
        return created;
      });
    },

    scheduleSleep(sessionId: SessionId, delayMs: number, payload?: unknown): Promise<DurableScheduledTask> {
      const safeDelay = assertValidDelayMs(delayMs, 'delayMs');
      return exclusive(async () => {
        const kv = assertOpen();
        const currentNow = now();
        const created: DurableScheduledTask = {
          id: crypto.randomUUID(),
          kind: 'sleep',
          sessionId,
          status: 'pending',
          wakeAt: currentNow + safeDelay,
          ...(payload !== undefined ? { payload } : {}),
          createdAt: currentNow,
          updatedAt: currentNow,
        };
        indexedBackend?.setRecordActive(unitName, TASKS_TABLE, created.id, true);
        await kv.putRecord(TASKS_TABLE, created.id, created);
        tasks.set(created.id, created);
        await syncHostAlarm();
        return created;
      });
    },

    waitForEvent(
      sessionId: SessionId,
      eventKey: string,
      waitOptions?: { readonly timeoutMs?: number },
    ): Promise<DurableScheduledTask> {
      if (typeof eventKey !== 'string' || eventKey.length === 0 || eventKey.length > EVENT_KEY_MAX_CHARS) {
        throw new TypeError(`eventKey must be a non-empty string of at most ${EVENT_KEY_MAX_CHARS} chars`);
      }
      const timeoutMs =
        waitOptions?.timeoutMs !== undefined ? assertValidDelayMs(waitOptions.timeoutMs, 'timeoutMs') : undefined;
      return exclusive(async () => {
        const kv = assertOpen();
        const currentNow = now();
        const created: DurableScheduledTask = {
          id: crypto.randomUUID(),
          kind: 'wait_for_event',
          sessionId,
          status: 'pending',
          wakeAt: timeoutMs !== undefined ? currentNow + timeoutMs : null,
          eventKey,
          createdAt: currentNow,
          updatedAt: currentNow,
        };
        indexedBackend?.setRecordActive(unitName, TASKS_TABLE, created.id, true);
        await kv.putRecord(TASKS_TABLE, created.id, created);
        tasks.set(created.id, created);
        await syncHostAlarm();
        return created;
      });
    },

    async signalEvent(sessionId: SessionId, eventKey: string, payload?: unknown): Promise<readonly DurableScheduledTask[]> {
      if (typeof eventKey !== 'string' || eventKey.length === 0 || eventKey.length > EVENT_KEY_MAX_CHARS) {
        throw new TypeError(`eventKey must be a non-empty string of at most ${EVENT_KEY_MAX_CHARS} chars`);
      }
      const resolved = await exclusive(async () => {
        const kv = assertOpen();
        const currentNow = now();
        const matches: DurableScheduledTask[] = [];
        for (const task of tasks.values()) {
          if (
            task.status === 'pending' &&
            task.kind === 'wait_for_event' &&
            task.sessionId === sessionId &&
            task.eventKey === eventKey
          ) {
            const updated: DurableScheduledTask = {
              ...task,
              status: 'resolved',
              ...(payload !== undefined ? { payload } : {}),
              updatedAt: currentNow,
            };
            await kv.putRecord(TASKS_TABLE, updated.id, updated);
            indexedBackend?.setRecordActive(unitName, TASKS_TABLE, updated.id, false);
            if (indexedBackend !== undefined) {
              tasks.delete(updated.id);
            } else {
              tasks.set(updated.id, updated);
            }
            matches.push(updated);
          }
        }
        if (matches.length > 0) {
          await syncHostAlarm();
          await pruneHistoryLocked(kv, new Set(matches.map(t => t.id)));
        }
        return matches;
      });
      await notifyDue(resolved);
      return resolved;
    },

    cancelTask(taskId: string): Promise<boolean> {
      return exclusive(async () => {
        const kv = assertOpen();
        const existing = tasks.get(taskId);
        if (existing === undefined || existing.status !== 'pending') {
          return false;
        }
        const updated: DurableScheduledTask = {
          ...existing,
          status: 'cancelled',
          updatedAt: now(),
        };
        await kv.putRecord(TASKS_TABLE, updated.id, updated);
        indexedBackend?.setRecordActive(unitName, TASKS_TABLE, updated.id, false);
        if (indexedBackend !== undefined) {
          tasks.delete(updated.id);
        } else {
          tasks.set(updated.id, updated);
        }
        await syncHostAlarm();
        await pruneHistoryLocked(kv);
        return true;
      });
    },

    async processDueTasks(): Promise<readonly DurableScheduledTask[]> {
      const due = await exclusive(async () => {
        const kv = assertOpen();
        const currentNow = now();
        const fired: DurableScheduledTask[] = [];
        let hasPendingAlarm = false;
        for (const task of tasks.values()) {
          if (task.status === 'pending' && task.wakeAt !== null) {
            if (task.wakeAt <= currentNow) {
              const nextStatus: DurableScheduledTaskStatus =
                task.kind === 'wait_for_event' ? 'timed_out' : 'resolved';
              const updated: DurableScheduledTask = {
                ...task,
                status: nextStatus,
                updatedAt: currentNow,
              };
              await kv.putRecord(TASKS_TABLE, updated.id, updated);
              indexedBackend?.setRecordActive(unitName, TASKS_TABLE, updated.id, false);
              if (indexedBackend !== undefined) {
                tasks.delete(updated.id);
              } else {
                tasks.set(updated.id, updated);
              }
              fired.push(updated);
            } else {
              hasPendingAlarm = true;
            }
          }
        }
        if (fired.length > 0 || hasPendingAlarm) {
          await syncHostAlarm();
        }
        if (fired.length > 0) {
          await pruneHistoryLocked(kv, new Set(fired.map(t => t.id)));
        }
        return fired;
      });
      await notifyDue(due);
      return due;
    },

    pruneHistory(): Promise<number> {
      return exclusive(async () => {
        const kv = assertOpen();
        return pruneHistoryLocked(kv);
      });
    },

    purgeSession(sessionId: SessionId): Promise<number> {
      return exclusive(async () => {
        const kv = assertOpen();
        const toDelete: string[] = [];
        for (const task of listAllPersistedTasks()) {
          if (task.sessionId === sessionId) {
            toDelete.push(task.id);
          }
        }
        if (toDelete.length > 0) {
          await kv.deleteRecords(TASKS_TABLE, toDelete);
          for (const taskId of toDelete) {
            tasks.delete(taskId);
          }
          await syncHostAlarm();
        }
        return toDelete.length;
      });
    },

    getTask(taskId: string): DurableScheduledTask | undefined {
      const active = tasks.get(taskId);
      if (active !== undefined) return active;
      if (indexedBackend === undefined) return undefined;
      const raw = indexedBackend.getRecord(unitName, TASKS_TABLE, taskId);
      return raw !== undefined ? parseStoredTask(raw) : undefined;
    },

    listPending(sessionId?: SessionId): readonly DurableScheduledTask[] {
      const out: DurableScheduledTask[] = [];
      for (const task of tasks.values()) {
        if (task.status === 'pending' && (sessionId === undefined || task.sessionId === sessionId)) {
          out.push(task);
        }
      }
      out.sort((a, b) => a.createdAt - b.createdAt);
      return out;
    },

    listTasks(sessionId?: SessionId): readonly DurableScheduledTask[] {
      const out: DurableScheduledTask[] = [];
      for (const task of listAllPersistedTasks()) {
        if (sessionId === undefined || task.sessionId === sessionId) {
          out.push(task);
        }
      }
      out.sort((a, b) => a.createdAt - b.createdAt);
      return out;
    },

    getWorkingSetStats(): DurableWorkingSetStats {
      return {
        activeCount: tasks.size,
        storedCount: indexedBackend !== undefined ? indexedBackend.countRecords(unitName, TASKS_TABLE) : tasks.size,
        ...(coldBootMode !== undefined ? { coldBootMode } : {}),
        ...(coldBootLoadedRows !== undefined ? { coldBootLoadedRows } : {}),
      };
    },

    close(): Promise<void> {
      return exclusive(async () => {
        await opening?.catch(() => undefined);
        if (closed) return;
        closed = true;
        await unit?.close();
        unit = undefined;
      });
    },
  };
}
