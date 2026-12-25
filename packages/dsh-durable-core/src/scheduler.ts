import type { SessionId } from '@deepseek-ai/dsh-session';
import type { KvUnit, StorageBackend } from '@deepseek-ai/dsh-storage';
import type { DurableAlarmHandle, DurableWorkingSetStats } from './contracts.ts';
import { emitDurableTrace, type DurableObserver } from './observer.ts';
import { FORBIDDEN_PROTOTYPE_KEYS } from './payload-scan.ts';
import { isIndexedDurableStorageBackend } from './storage-backend.ts';

const TASKS_TABLE = 'tasks';
const EVENT_KEY_MAX_CHARS = 256;
const CRON_EXPR_MAX_CHARS = 256;

export type DurableScheduledTaskKind = 'resume_turn' | 'sleep' | 'wait_for_event' | 'interval' | 'cron';

export type DurableScheduledTaskStatus = 'pending' | 'resolved' | 'timed_out' | 'cancelled';

export interface DurableScheduledTask {
  readonly id: string;
  readonly kind: DurableScheduledTaskKind;
  readonly sessionId: SessionId;
  readonly status: DurableScheduledTaskStatus;
  readonly wakeAt: number | null;
  readonly eventKey?: string;
  readonly scheduleKey?: string;
  readonly intervalMs?: number;
  readonly cron?: string;
  readonly runCount?: number;
  readonly maxRuns?: number;
  readonly lastRunAt?: number;
  readonly catchUpPolicy?: 'skip' | 'single';
  readonly payload?: unknown;
  readonly createdAt: number;
  readonly updatedAt: number;
}

export interface ParsedCronExpression {
  readonly minutes: readonly number[];
  readonly hours: readonly number[];
  readonly daysOfMonth: readonly number[];
  readonly months: readonly number[];
  readonly daysOfWeek: readonly number[];
  readonly domWildcard: boolean;
  readonly dowWildcard: boolean;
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
  scheduleInterval(
    sessionId: SessionId,
    input: {
      readonly key?: string;
      readonly intervalMs: number;
      readonly startAt?: number;
      readonly maxRuns?: number;
      readonly payload?: unknown;
      readonly catchUpPolicy?: 'skip' | 'single';
    },
  ): Promise<DurableScheduledTask>;
  scheduleCron(
    sessionId: SessionId,
    input: {
      readonly key?: string;
      readonly cron: string;
      readonly maxRuns?: number;
      readonly payload?: unknown;
    },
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
  return (
    value === 'resume_turn' ||
    value === 'sleep' ||
    value === 'wait_for_event' ||
    value === 'interval' ||
    value === 'cron'
  );
}

function isTaskStatus(value: unknown): value is DurableScheduledTaskStatus {
  return value === 'pending' || value === 'resolved' || value === 'timed_out' || value === 'cancelled';
}

function parseCronField(field: string, min: number, max: number, normalizeValue?: (n: number) => number): {
  readonly values: readonly number[];
  readonly isWildcard: boolean;
} {
  if (field === '*') {
    const all: number[] = [];
    for (let i = min; i <= max; i += 1) {
      all.push(normalizeValue ? normalizeValue(i) : i);
    }
    return { values: [...new Set(all)].sort((a, b) => a - b), isWildcard: true };
  }
  const result = new Set<number>();
  const parts = field.split(',');
  for (const part of parts) {
    if (part.length === 0) {
      throw new RangeError(`Empty cron field segment in "${field}"`);
    }
    const slashParts = part.split('/');
    if (slashParts.length > 2) {
      throw new RangeError(`Invalid cron step syntax in "${part}"`);
    }
    const rangeExpr = slashParts[0]!;
    let step = 1;
    if (slashParts.length === 2) {
      const stepRaw = slashParts[1]!;
      if (!/^[0-9]+$/.test(stepRaw)) {
        throw new RangeError(`Invalid cron step "${stepRaw}"`);
      }
      step = Number(stepRaw);
      if (!Number.isSafeInteger(step) || step < 1) {
        throw new RangeError(`Cron step must be >= 1, got "${stepRaw}"`);
      }
    }
    let start: number;
    let end: number;
    if (rangeExpr === '*') {
      start = min;
      end = max;
    } else if (rangeExpr.includes('-')) {
      const dashParts = rangeExpr.split('-');
      if (dashParts.length !== 2 || !/^[0-9]+$/.test(dashParts[0]!) || !/^[0-9]+$/.test(dashParts[1]!)) {
        throw new RangeError(`Invalid cron range "${rangeExpr}"`);
      }
      start = Number(dashParts[0]!);
      end = Number(dashParts[1]!);
      if (start < min || end > max || start > end) {
        throw new RangeError(`Cron range out of bounds [${min}, ${max}]: "${rangeExpr}"`);
      }
    } else {
      if (!/^[0-9]+$/.test(rangeExpr)) {
        throw new RangeError(`Invalid cron value "${rangeExpr}"`);
      }
      start = Number(rangeExpr);
      if (start < min || start > max) {
        throw new RangeError(`Cron value out of bounds [${min}, ${max}]: "${rangeExpr}"`);
      }
      end = slashParts.length === 2 ? max : start;
    }
    for (let v = start; v <= end; v += step) {
      result.add(normalizeValue ? normalizeValue(v) : v);
    }
  }
  return {
    values: [...result].sort((a, b) => a - b),
    isWildcard: false,
  };
}

/** Parse a standard 5-field UTC cron expression (`minute hour dom month dow`). */
export function parseCronExpression(expr: string): ParsedCronExpression {
  if (typeof expr !== 'string') {
    throw new RangeError('Cron expression must be a string');
  }
  if (expr.length === 0 || expr.length > CRON_EXPR_MAX_CHARS) {
    throw new RangeError(`Cron expression must be between 1 and ${CRON_EXPR_MAX_CHARS} chars`);
  }
  const fields = expr.trim().split(/\s+/);
  if (fields.length !== 5 || fields[0] === '') {
    throw new RangeError(`Cron expression must have exactly 5 fields, got "${expr}"`);
  }
  const minute = parseCronField(fields[0]!, 0, 59);
  const hour = parseCronField(fields[1]!, 0, 23);
  const dom = parseCronField(fields[2]!, 1, 31);
  const month = parseCronField(fields[3]!, 1, 12);
  const dow = parseCronField(fields[4]!, 0, 7, v => (v === 7 ? 0 : v));
  return {
    minutes: minute.values,
    hours: hour.values,
    daysOfMonth: dom.values,
    months: month.values,
    daysOfWeek: dow.values,
    domWildcard: dom.isWildcard,
    dowWildcard: dow.isWildcard,
  };
}

/** Compute the next UTC timestamp in ms strictly after `afterMs` matching `cron`. */
export function computeNextCronTime(cron: string | ParsedCronExpression, afterMs: number): number {
  if (typeof afterMs !== 'number' || !Number.isFinite(afterMs) || afterMs < 0) {
    throw new RangeError(`afterMs must be a non-negative finite number, got ${String(afterMs)}`);
  }
  const parsed = typeof cron === 'string' ? parseCronExpression(cron) : cron;
  const monthSet = new Set(parsed.months);
  const domSet = new Set(parsed.daysOfMonth);
  const dowSet = new Set(parsed.daysOfWeek);

  const startMs = Math.floor(afterMs / 60_000) * 60_000 + 60_000;
  const startDate = new Date(startMs);
  const startYear = startDate.getUTCFullYear();
  const maxYear = startYear + 8;

  let year = startYear;
  let month = startDate.getUTCMonth() + 1;
  let day = startDate.getUTCDate();
  let hourIdx = -1;
  let minIdx = -1;
  let isFirstDay = true;

  while (year <= maxYear) {
    if (!monthSet.has(month)) {
      month += 1;
      if (month > 12) {
        month = 1;
        year += 1;
      }
      day = 1;
      isFirstDay = false;
      continue;
    }

    const daysInMonth = new Date(Date.UTC(year, month, 0)).getUTCDate();
    if (day > daysInMonth) {
      month += 1;
      if (month > 12) {
        month = 1;
        year += 1;
      }
      day = 1;
      isFirstDay = false;
      continue;
    }

    const dow = new Date(Date.UTC(year, month - 1, day)).getUTCDay();
    const domMatch = domSet.has(day);
    const dowMatch = dowSet.has(dow);
    const dayMatches =
      !parsed.domWildcard && !parsed.dowWildcard ? domMatch || dowMatch : domMatch && dowMatch;

    if (!dayMatches) {
      day += 1;
      isFirstDay = false;
      continue;
    }

    const minHour = isFirstDay ? startDate.getUTCHours() : 0;
    const minMinute = isFirstDay ? startDate.getUTCMinutes() : 0;
    for (hourIdx = 0; hourIdx < parsed.hours.length; hourIdx += 1) {
      const h = parsed.hours[hourIdx]!;
      if (h < minHour) continue;
      for (minIdx = 0; minIdx < parsed.minutes.length; minIdx += 1) {
        const m = parsed.minutes[minIdx]!;
        if (h === minHour && m < minMinute) continue;
        return Date.UTC(year, month - 1, day, h, m, 0, 0);
      }
    }

    day += 1;
    isFirstDay = false;
  }

  throw new RangeError('Cron expression produced no matching UTC time within 8 years');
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
  const scheduleKey = Reflect.get(raw, 'scheduleKey');
  const intervalMs = Reflect.get(raw, 'intervalMs');
  const cron = Reflect.get(raw, 'cron');
  const runCount = Reflect.get(raw, 'runCount');
  const maxRuns = Reflect.get(raw, 'maxRuns');
  const lastRunAt = Reflect.get(raw, 'lastRunAt');
  const catchUpPolicy = Reflect.get(raw, 'catchUpPolicy');
  const payload = Reflect.get(raw, 'payload');
  if (kind === 'interval' && (typeof intervalMs !== 'number' || !Number.isSafeInteger(intervalMs) || intervalMs < 1)) {
    return undefined;
  }
  if (kind === 'cron') {
    if (typeof cron !== 'string' || cron.length === 0) {
      return undefined;
    }
    try {
      parseCronExpression(cron);
    } catch {
      return undefined;
    }
  }
  return {
    id,
    kind,
    sessionId: sessionId as SessionId,
    status,
    wakeAt,
    ...(typeof eventKey === 'string' && eventKey.length > 0 ? { eventKey } : {}),
    ...(typeof scheduleKey === 'string' && scheduleKey.length > 0 ? { scheduleKey } : {}),
    ...(typeof intervalMs === 'number' && Number.isSafeInteger(intervalMs) && intervalMs >= 1 ? { intervalMs } : {}),
    ...(typeof cron === 'string' && cron.length > 0 ? { cron } : {}),
    ...(typeof runCount === 'number' && Number.isSafeInteger(runCount) && runCount >= 0 ? { runCount } : {}),
    ...(typeof maxRuns === 'number' && Number.isSafeInteger(maxRuns) && maxRuns >= 1 ? { maxRuns } : {}),
    ...(typeof lastRunAt === 'number' && Number.isSafeInteger(lastRunAt) && lastRunAt >= 0 ? { lastRunAt } : {}),
    ...(catchUpPolicy === 'skip' || catchUpPolicy === 'single' ? { catchUpPolicy } : {}),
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

function assertSafeWakeAt(currentNow: number, delayMs: number, label: string): number {
  const wakeAt = currentNow + delayMs;
  if (!Number.isSafeInteger(wakeAt) || wakeAt < 0) {
    throw new RangeError(`${label} overflows safe integer timestamp`);
  }
  return wakeAt;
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
      if (task.status === 'pending' || task.status === 'resolved' || task.status === 'timed_out') {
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
        tasks.clear();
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
        const wakeAt = assertSafeWakeAt(currentNow, safeDelay, 'delayMs');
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
        const wakeAt = assertSafeWakeAt(currentNow, safeDelay, 'delayMs');
        const created: DurableScheduledTask = {
          id: crypto.randomUUID(),
          kind: 'sleep',
          sessionId,
          status: 'pending',
          wakeAt,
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
        const wakeAt = timeoutMs !== undefined ? assertSafeWakeAt(currentNow, timeoutMs, 'timeoutMs') : null;
        const created: DurableScheduledTask = {
          id: crypto.randomUUID(),
          kind: 'wait_for_event',
          sessionId,
          status: 'pending',
          wakeAt,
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

    scheduleInterval(
      sessionId: SessionId,
      input: {
        readonly key?: string;
        readonly intervalMs: number;
        readonly startAt?: number;
        readonly maxRuns?: number;
        readonly payload?: unknown;
        readonly catchUpPolicy?: 'skip' | 'single';
      },
    ): Promise<DurableScheduledTask> {
      if (typeof input.intervalMs !== 'number' || !Number.isSafeInteger(input.intervalMs) || input.intervalMs < 1) {
        throw new RangeError(`intervalMs must be a positive safe integer, got ${String(input.intervalMs)}`);
      }
      if (input.key !== undefined && (typeof input.key !== 'string' || input.key.length === 0 || input.key.length > EVENT_KEY_MAX_CHARS)) {
        throw new TypeError(`schedule key must be a non-empty string of at most ${EVENT_KEY_MAX_CHARS} chars`);
      }
      if (input.maxRuns !== undefined && (typeof input.maxRuns !== 'number' || !Number.isSafeInteger(input.maxRuns) || input.maxRuns < 1)) {
        throw new RangeError(`maxRuns must be a positive safe integer, got ${String(input.maxRuns)}`);
      }
      if (input.startAt !== undefined && (typeof input.startAt !== 'number' || !Number.isSafeInteger(input.startAt) || input.startAt < 0)) {
        throw new RangeError(`startAt must be a non-negative safe integer, got ${String(input.startAt)}`);
      }
      if (input.catchUpPolicy !== undefined && input.catchUpPolicy !== 'skip' && input.catchUpPolicy !== 'single') {
        throw new TypeError(`catchUpPolicy must be 'skip' or 'single'`);
      }
      return exclusive(async () => {
        const kv = assertOpen();
        const currentNow = now();
        const wakeAt = input.startAt ?? assertSafeWakeAt(currentNow, input.intervalMs, 'intervalMs');
        if (input.key !== undefined) {
          for (const existing of tasks.values()) {
            if (existing.kind === 'interval' && existing.sessionId === sessionId && existing.scheduleKey === input.key && existing.status === 'pending') {
              if (input.maxRuns !== undefined && (existing.runCount ?? 0) >= input.maxRuns) {
                throw new RangeError('maxRuns must be greater than current runCount');
              }
              const updated: DurableScheduledTask = {
                ...existing,
                intervalMs: input.intervalMs,
                wakeAt,
                ...(input.maxRuns !== undefined ? { maxRuns: input.maxRuns } : {}),
                ...(input.payload !== undefined ? { payload: input.payload } : {}),
                ...(input.catchUpPolicy !== undefined ? { catchUpPolicy: input.catchUpPolicy } : {}),
                updatedAt: currentNow,
              };
              indexedBackend?.setRecordActive(unitName, TASKS_TABLE, updated.id, true);
              await kv.putRecord(TASKS_TABLE, updated.id, updated);
              tasks.set(updated.id, updated);
              await syncHostAlarm();
              return updated;
            }
          }
        }
        const created: DurableScheduledTask = {
          id: crypto.randomUUID(),
          kind: 'interval',
          sessionId,
          status: 'pending',
          wakeAt,
          intervalMs: input.intervalMs,
          runCount: 0,
          catchUpPolicy: input.catchUpPolicy ?? 'skip',
          ...(input.key !== undefined ? { scheduleKey: input.key } : {}),
          ...(input.maxRuns !== undefined ? { maxRuns: input.maxRuns } : {}),
          ...(input.payload !== undefined ? { payload: input.payload } : {}),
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

    scheduleCron(
      sessionId: SessionId,
      input: {
        readonly key?: string;
        readonly cron: string;
        readonly maxRuns?: number;
        readonly payload?: unknown;
      },
    ): Promise<DurableScheduledTask> {
      const parsedCron = parseCronExpression(input.cron);
      if (input.key !== undefined && (typeof input.key !== 'string' || input.key.length === 0 || input.key.length > EVENT_KEY_MAX_CHARS)) {
        throw new TypeError(`schedule key must be a non-empty string of at most ${EVENT_KEY_MAX_CHARS} chars`);
      }
      if (input.maxRuns !== undefined && (typeof input.maxRuns !== 'number' || !Number.isSafeInteger(input.maxRuns) || input.maxRuns < 1)) {
        throw new RangeError(`maxRuns must be a positive safe integer, got ${String(input.maxRuns)}`);
      }
      return exclusive(async () => {
        const kv = assertOpen();
        const currentNow = now();
        const wakeAt = computeNextCronTime(parsedCron, currentNow);
        const normalizedCron = input.cron.trim();
        if (input.key !== undefined) {
          for (const existing of tasks.values()) {
            if (existing.kind === 'cron' && existing.sessionId === sessionId && existing.scheduleKey === input.key && existing.status === 'pending') {
              if (input.maxRuns !== undefined && (existing.runCount ?? 0) >= input.maxRuns) {
                throw new RangeError('maxRuns must be greater than current runCount');
              }
              const updated: DurableScheduledTask = {
                ...existing,
                cron: normalizedCron,
                wakeAt,
                ...(input.maxRuns !== undefined ? { maxRuns: input.maxRuns } : {}),
                ...(input.payload !== undefined ? { payload: input.payload } : {}),
                updatedAt: currentNow,
              };
              indexedBackend?.setRecordActive(unitName, TASKS_TABLE, updated.id, true);
              await kv.putRecord(TASKS_TABLE, updated.id, updated);
              tasks.set(updated.id, updated);
              await syncHostAlarm();
              return updated;
            }
          }
        }
        const created: DurableScheduledTask = {
          id: crypto.randomUUID(),
          kind: 'cron',
          sessionId,
          status: 'pending',
          wakeAt,
          cron: normalizedCron,
          runCount: 0,
          ...(input.key !== undefined ? { scheduleKey: input.key } : {}),
          ...(input.maxRuns !== undefined ? { maxRuns: input.maxRuns } : {}),
          ...(input.payload !== undefined ? { payload: input.payload } : {}),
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
        const terminalFiredIds = new Set<string>();
        let hasPendingAlarm = false;
        for (const task of [...tasks.values()]) {
          if (task.status === 'pending' && task.wakeAt !== null) {
            if (task.wakeAt <= currentNow) {
              if (task.kind === 'interval' || task.kind === 'cron') {
                const nextRunCount = (task.runCount ?? 0) + 1;
                if (task.maxRuns !== undefined && nextRunCount >= task.maxRuns) {
                  const completed: DurableScheduledTask = {
                    ...task,
                    status: 'resolved',
                    runCount: nextRunCount,
                    lastRunAt: currentNow,
                    updatedAt: currentNow,
                  };
                  await kv.putRecord(TASKS_TABLE, completed.id, completed);
                  indexedBackend?.setRecordActive(unitName, TASKS_TABLE, completed.id, false);
                  if (indexedBackend !== undefined) {
                    tasks.delete(completed.id);
                  } else {
                    tasks.set(completed.id, completed);
                  }
                  fired.push(completed);
                  terminalFiredIds.add(completed.id);
                } else {
                  let nextWakeAt: number | undefined;
                  if (task.kind === 'interval') {
                    nextWakeAt =
                      task.catchUpPolicy === 'single'
                        ? Math.max(currentNow + 1, task.wakeAt + (task.intervalMs ?? 1))
                        : currentNow + (task.intervalMs ?? 1);
                  } else {
                    try {
                      nextWakeAt = computeNextCronTime(task.cron!, currentNow);
                    } catch {
                      nextWakeAt = undefined;
                    }
                  }
                  if (nextWakeAt === undefined) {
                    const cancelled: DurableScheduledTask = {
                      ...task,
                      status: 'cancelled',
                      runCount: nextRunCount,
                      lastRunAt: currentNow,
                      updatedAt: currentNow,
                    };
                    await kv.putRecord(TASKS_TABLE, cancelled.id, cancelled);
                    indexedBackend?.setRecordActive(unitName, TASKS_TABLE, cancelled.id, false);
                    if (indexedBackend !== undefined) {
                      tasks.delete(cancelled.id);
                    } else {
                      tasks.set(cancelled.id, cancelled);
                    }
                    terminalFiredIds.add(cancelled.id);
                  } else {
                    const rescheduled: DurableScheduledTask = {
                      ...task,
                      status: 'pending',
                      wakeAt: nextWakeAt,
                      runCount: nextRunCount,
                      lastRunAt: currentNow,
                      updatedAt: currentNow,
                    };
                    await kv.putRecord(TASKS_TABLE, rescheduled.id, rescheduled);
                    tasks.set(rescheduled.id, rescheduled);
                    fired.push(rescheduled);
                    hasPendingAlarm = true;
                  }
                }
              } else {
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
                terminalFiredIds.add(updated.id);
              }
            } else {
              hasPendingAlarm = true;
            }
          }
        }
        if (fired.length > 0 || terminalFiredIds.size > 0 || hasPendingAlarm) {
          await syncHostAlarm();
        }
        if (terminalFiredIds.size > 0) {
          await pruneHistoryLocked(kv, terminalFiredIds);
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
