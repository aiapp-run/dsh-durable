import { SessionId, type SessionId as SessionIdType } from '@deepseek-ai/dsh-session';
import type { SessionPersistence } from '@deepseek-ai/dsh-session-persistence';
import type { KvUnit, StorageBackend } from '@deepseek-ai/dsh-storage';
import type { DurableWorkingSetStats } from './contracts.ts';
import type { DurableHarness } from './harness.ts';
import { emitDurableTrace, type DurableObserver } from './observer.ts';
import { FORBIDDEN_PROTOTYPE_KEYS } from './payload-scan.ts';
import type { DurableTaskScheduler } from './scheduler.ts';
import { isIndexedDurableStorageBackend } from './storage-backend.ts';

const SUBAGENTS_TABLE = 'subagents';
const SUBAGENT_KEY_MAX_CHARS = 256;
const DEFAULT_MAX_DELEGATION_DEPTH = 4;

export type DurableSubagentStatus = 'running' | 'completed' | 'failed' | 'cancelled';

export interface DurableSubagentRecord {
  readonly id: string;
  readonly subagentKey: string;
  readonly parentSessionId: SessionIdType;
  readonly childSessionId: SessionIdType;
  readonly prompt: string;
  readonly status: DurableSubagentStatus;
  readonly waitTaskId?: string;
  readonly result?: unknown;
  readonly error?: string;
  readonly createdAt: number;
  readonly updatedAt: number;
}

export interface DurableSubagentSpawnInput {
  readonly parentSessionId: SessionIdType;
  readonly subagentKey: string;
  readonly prompt: string;
  readonly childSessionId?: SessionIdType;
  readonly atSeq?: number;
  readonly waitTimeoutMs?: number;
  readonly registerWait?: boolean;
  readonly autoRun?: boolean;
}

export interface DurableSubagentSpawnResult {
  readonly record: DurableSubagentRecord;
  readonly reused: boolean;
  readonly waitTaskId?: string;
  readonly autoStarted?: boolean;
}

export interface DurableSubagentCoordinatorOptions {
  readonly backend: StorageBackend;
  readonly durableHarness: Pick<DurableHarness, 'forkSession'>;
  readonly sessionPersistence?: Pick<SessionPersistence, 'stat'>;
  readonly scheduler?: Pick<DurableTaskScheduler, 'waitForEvent' | 'signalEvent'> &
    Partial<Pick<DurableTaskScheduler, 'cancelTask'>>;
  readonly observer?: DurableObserver;
  readonly runChild?: (record: DurableSubagentRecord) => Promise<unknown>;
  readonly keepAlive?: (work: Promise<unknown>) => void;
  readonly maxDelegationDepth?: number;
  readonly retentionMs?: number;
  readonly maxHistoryRecords?: number;
  readonly unitName?: string;
  readonly now?: () => number;
}

export interface DurableSubagentCoordinator {
  open(): Promise<void>;
  spawn(input: DurableSubagentSpawnInput): Promise<DurableSubagentSpawnResult>;
  run(subagentId: string): Promise<DurableSubagentRecord>;
  complete(subagentId: string, result?: unknown): Promise<DurableSubagentRecord>;
  fail(subagentId: string, error: string): Promise<DurableSubagentRecord>;
  cancel(subagentId: string, reason?: string): Promise<DurableSubagentRecord>;
  pruneHistory(): Promise<number>;
  purgeSession(sessionId: SessionIdType): Promise<number>;
  get(subagentId: string): DurableSubagentRecord | undefined;
  listByParent(parentSessionId: SessionIdType): readonly DurableSubagentRecord[];
  listAll(): readonly DurableSubagentRecord[];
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

function isSubagentStatus(value: unknown): value is DurableSubagentStatus {
  return value === 'running' || value === 'completed' || value === 'failed' || value === 'cancelled';
}

function parseStoredSubagent(raw: unknown): DurableSubagentRecord | undefined {
  if (!isPlainRecord(raw)) return undefined;
  const id = Reflect.get(raw, 'id');
  const subagentKey = Reflect.get(raw, 'subagentKey');
  const parentSessionId = Reflect.get(raw, 'parentSessionId');
  const childSessionId = Reflect.get(raw, 'childSessionId');
  const prompt = Reflect.get(raw, 'prompt');
  const status = Reflect.get(raw, 'status');
  const createdAt = Reflect.get(raw, 'createdAt');
  const updatedAt = Reflect.get(raw, 'updatedAt');
  if (
    typeof id !== 'string' ||
    id.length === 0 ||
    typeof subagentKey !== 'string' ||
    subagentKey.length === 0 ||
    typeof parentSessionId !== 'string' ||
    parentSessionId.length === 0 ||
    typeof childSessionId !== 'string' ||
    childSessionId.length === 0 ||
    typeof prompt !== 'string' ||
    prompt.length === 0 ||
    !isSubagentStatus(status) ||
    typeof createdAt !== 'number' ||
    !Number.isSafeInteger(createdAt) ||
    typeof updatedAt !== 'number' ||
    !Number.isSafeInteger(updatedAt)
  ) {
    return undefined;
  }
  const waitTaskId = Reflect.get(raw, 'waitTaskId');
  const result = Reflect.get(raw, 'result');
  const error = Reflect.get(raw, 'error');
  return {
    id,
    subagentKey,
    parentSessionId: SessionId(parentSessionId),
    childSessionId: SessionId(childSessionId),
    prompt,
    status,
    ...(typeof waitTaskId === 'string' && waitTaskId.length > 0 ? { waitTaskId } : {}),
    ...(result !== undefined ? { result } : {}),
    ...(typeof error === 'string' ? { error } : {}),
    createdAt,
    updatedAt,
  };
}

function validateNonEmptyKey(value: string, label: string): void {
  if (typeof value !== 'string' || value.length === 0 || value.length > SUBAGENT_KEY_MAX_CHARS) {
    throw new TypeError(`${label} must be a non-empty string of at most ${SUBAGENT_KEY_MAX_CHARS} chars`);
  }
}

/**
 * Create a persistent subagent coordinator that idempotently forks child sessions
 * (`origin: 'subagent'`), tracks parent-child lineage across restarts/eviction,
 * and signals waiting parent sessions via {@link DurableTaskScheduler}.
 */
export function createDurableSubagentCoordinator(
  options: DurableSubagentCoordinatorOptions,
): DurableSubagentCoordinator {
  const unitName = options.unitName ?? 'dsh_durable_subagents';
  const maxDelegationDepth = options.maxDelegationDepth ?? DEFAULT_MAX_DELEGATION_DEPTH;
  const retentionMs = options.retentionMs;
  const maxHistoryRecords = options.maxHistoryRecords;
  if (!Number.isSafeInteger(maxDelegationDepth) || maxDelegationDepth < 1) {
    throw new RangeError(`maxDelegationDepth must be a positive safe integer, got ${String(maxDelegationDepth)}`);
  }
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
  const records = new Map<string, DurableSubagentRecord>();
  const inFlightRuns = new Map<string, Promise<DurableSubagentRecord>>();

  const indexedBackend = isIndexedDurableStorageBackend(options.backend) ? options.backend : undefined;
  let coldBootMode: 'indexed-active' | 'full-scan' | undefined;
  let coldBootLoadedRows: number | undefined;

  const exclusive = <T>(operation: () => Promise<T>): Promise<T> => {
    const result = tail.then(operation);
    tail = result.catch(() => {});
    return result;
  };

  const assertOpen = (): KvUnit => {
    if (closed || unit === undefined) {
      throw new Error('DurableSubagentCoordinator is not open');
    }
    return unit;
  };

  const readSubagent = (subagentId: string): DurableSubagentRecord | undefined => {
    const active = records.get(subagentId);
    if (active !== undefined) return active;
    if (indexedBackend === undefined) return undefined;
    const raw = indexedBackend.getRecord(unitName, SUBAGENTS_TABLE, subagentId);
    return raw !== undefined ? parseStoredSubagent(raw) : undefined;
  };

  const listAllSubagents = (): DurableSubagentRecord[] => {
    if (indexedBackend === undefined) {
      return [...records.values()];
    }
    const merged = new Map<string, DurableSubagentRecord>();
    const rawMap = indexedBackend.listRecords(unitName, SUBAGENTS_TABLE);
    for (const raw of Object.values(rawMap)) {
      const parsed = parseStoredSubagent(raw);
      if (parsed !== undefined) {
        merged.set(parsed.id, parsed);
      }
    }
    for (const [id, active] of records) {
      merged.set(id, active);
    }
    return [...merged.values()];
  };

  const findByParentAndKey = (parentSessionId: SessionIdType, subagentKey: string): DurableSubagentRecord | undefined => {
    for (const record of records.values()) {
      if (record.parentSessionId === parentSessionId && record.subagentKey === subagentKey) {
        return record;
      }
    }
    if (indexedBackend !== undefined) {
      const rawMap = indexedBackend.listRecords(unitName, SUBAGENTS_TABLE);
      for (const raw of Object.values(rawMap)) {
        const parsed = parseStoredSubagent(raw);
        if (parsed !== undefined && parsed.parentSessionId === parentSessionId && parsed.subagentKey === subagentKey) {
          return parsed;
        }
      }
    }
    return undefined;
  };

  const pruneHistoryLocked = async (kv: KvUnit): Promise<number> => {
    if (retentionMs === undefined && maxHistoryRecords === undefined) return 0;
    if (
      indexedBackend !== undefined &&
      retentionMs === undefined &&
      maxHistoryRecords !== undefined &&
      indexedBackend.countRecords(unitName, SUBAGENTS_TABLE) - records.size <= maxHistoryRecords
    ) {
      return 0;
    }
    const cutoff = retentionMs !== undefined ? now() - retentionMs : undefined;
    const toDelete = new Set<string>();
    const retainedTerminal: DurableSubagentRecord[] = [];

    for (const record of listAllSubagents()) {
      if (record.status === 'running') continue;
      if (cutoff !== undefined && record.updatedAt <= cutoff) {
        toDelete.add(record.id);
      } else {
        retainedTerminal.push(record);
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
    await kv.deleteRecords(SUBAGENTS_TABLE, ids);
    for (const id of ids) {
      records.delete(id);
    }
    return ids.length;
  };

  const transition = async (
    subagentId: string,
    nextStatus: 'completed' | 'failed' | 'cancelled',
    extras: { readonly result?: unknown; readonly error?: string },
  ): Promise<DurableSubagentRecord> => {
    const updated = await exclusive(async () => {
      const kv = assertOpen();
      const existing = readSubagent(subagentId);
      if (existing === undefined) {
        throw new RangeError(`Unknown subagent "${subagentId}"`);
      }
      if (existing.status !== 'running') {
        throw new RangeError(`Subagent "${subagentId}" is already in terminal status "${existing.status}"`);
      }
      const next: DurableSubagentRecord = {
        ...existing,
        status: nextStatus,
        ...(extras.result !== undefined ? { result: extras.result } : {}),
        ...(extras.error !== undefined ? { error: extras.error } : {}),
        updatedAt: now(),
      };
      await kv.putRecord(SUBAGENTS_TABLE, next.id, next);
      indexedBackend?.setRecordActive(unitName, SUBAGENTS_TABLE, next.id, false);
      if (indexedBackend !== undefined) {
        records.delete(next.id);
      } else {
        records.set(next.id, next);
      }
      await pruneHistoryLocked(kv);
      return next;
    });

    if (options.scheduler !== undefined) {
      await options.scheduler
        .signalEvent(updated.parentSessionId, `subagent:${updated.id}`, {
          subagentId: updated.id,
          childSessionId: updated.childSessionId,
          status: updated.status,
          ...(updated.result !== undefined ? { result: updated.result } : {}),
          ...(updated.error !== undefined ? { error: updated.error } : {}),
        })
        .catch(() => undefined);
    }

    emitDurableTrace(options.observer, {
      kind: 'subagent_complete',
      subagentId: updated.id,
      parentSessionId: updated.parentSessionId,
      childSessionId: updated.childSessionId,
      status: nextStatus,
      time: updated.updatedAt,
    });

    return updated;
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
          tables: [SUBAGENTS_TABLE],
          hasGlobal: false,
        });
        unit = openedUnit;
        records.clear();
        if (indexedBackend !== undefined && indexedBackend.isActiveIndexInitialized(unitName, SUBAGENTS_TABLE)) {
          coldBootMode = 'indexed-active';
          const rawActive = indexedBackend.listActiveRecords(unitName, SUBAGENTS_TABLE);
          const entries = Object.entries(rawActive);
          coldBootLoadedRows = entries.length;
          for (const [key, raw] of entries) {
            const parsed = parseStoredSubagent(raw);
            if (parsed !== undefined && parsed.status === 'running') {
              records.set(parsed.id, parsed);
            } else {
              indexedBackend.setRecordActive(unitName, SUBAGENTS_TABLE, key, false);
            }
          }
        } else {
          coldBootMode = 'full-scan';
          const snapshot = await openedUnit.loadAll();
          const rawTable = snapshot.tables[SUBAGENTS_TABLE] ?? {};
          coldBootLoadedRows = Object.keys(rawTable).length;
          for (const raw of Object.values(rawTable)) {
            const parsed = parseStoredSubagent(raw);
            if (parsed !== undefined && (indexedBackend === undefined || parsed.status === 'running')) {
              records.set(parsed.id, parsed);
            }
          }
          if (indexedBackend !== undefined) {
            await indexedBackend.markActiveIndexInitialized(unitName, SUBAGENTS_TABLE, [...records.keys()]);
          }
        }
        await pruneHistoryLocked(openedUnit);
      })().finally(() => {
        opening = undefined;
      });
      return opening;
    },

    async spawn(input: DurableSubagentSpawnInput): Promise<DurableSubagentSpawnResult> {
      validateNonEmptyKey(input.subagentKey, 'subagentKey');
      if (typeof input.prompt !== 'string' || input.prompt.length === 0) {
        throw new TypeError('prompt must be a non-empty string');
      }
      const spawned = await exclusive(async () => {
        const kv = assertOpen();
        const existing = findByParentAndKey(input.parentSessionId, input.subagentKey);
        if (existing !== undefined) {
          emitDurableTrace(options.observer, {
            kind: 'subagent_spawn',
            subagentId: existing.id,
            parentSessionId: existing.parentSessionId,
            childSessionId: existing.childSessionId,
            subagentKey: existing.subagentKey,
            reused: true,
            time: now(),
          });
          return {
            record: existing,
            reused: true,
            ...(existing.waitTaskId !== undefined ? { waitTaskId: existing.waitTaskId } : {}),
          };
        }

        if (options.sessionPersistence !== undefined) {
          const parentStat = await options.sessionPersistence.stat(input.parentSessionId);
          const parentDepth = parentStat?.header.delegationDepth ?? 0;
          if (parentDepth >= maxDelegationDepth) {
            throw new RangeError(
              `Subagent delegation depth limit exceeded (parent depth ${parentDepth} >= max ${maxDelegationDepth})`,
            );
          }
        }

        const id = crypto.randomUUID();
        const childSessionId =
          input.childSessionId ?? SessionId(`${input.parentSessionId}:sub:${id}`);
        const createdAt = now();

        const forked = await options.durableHarness.forkSession({
          sourceSessionId: input.parentSessionId,
          newSessionId: childSessionId,
          origin: 'subagent',
          createdAt,
          ...(input.atSeq !== undefined ? { atSeq: input.atSeq } : {}),
        });
        await forked.handle.close();

        let waitTaskId: string | undefined;
        if (input.registerWait !== false && options.scheduler !== undefined) {
          const waitTask = await options.scheduler.waitForEvent(
            input.parentSessionId,
            `subagent:${id}`,
            input.waitTimeoutMs !== undefined ? { timeoutMs: input.waitTimeoutMs } : undefined,
          );
          waitTaskId = waitTask.id;
        }

        const record: DurableSubagentRecord = {
          id,
          subagentKey: input.subagentKey,
          parentSessionId: input.parentSessionId,
          childSessionId,
          prompt: input.prompt,
          status: 'running',
          ...(waitTaskId !== undefined ? { waitTaskId } : {}),
          createdAt,
          updatedAt: createdAt,
        };
        indexedBackend?.setRecordActive(unitName, SUBAGENTS_TABLE, record.id, true);
        try {
          await kv.putRecord(SUBAGENTS_TABLE, record.id, record);
        } catch (error) {
          indexedBackend?.setRecordActive(unitName, SUBAGENTS_TABLE, record.id, false);
          if (waitTaskId !== undefined) {
            await options.scheduler?.cancelTask?.(waitTaskId).catch(() => undefined);
          }
          throw error;
        }
        records.set(record.id, record);

        emitDurableTrace(options.observer, {
          kind: 'subagent_spawn',
          subagentId: record.id,
          parentSessionId: record.parentSessionId,
          childSessionId: record.childSessionId,
          subagentKey: record.subagentKey,
          reused: false,
          time: createdAt,
        });

        return {
          record,
          reused: false,
          ...(waitTaskId !== undefined ? { waitTaskId } : {}),
        };
      });

      if (input.autoRun === true && spawned.record.status === 'running' && options.runChild !== undefined) {
        const bg = this.run(spawned.record.id).catch(() => undefined);
        options.keepAlive?.(bg);
        return { ...spawned, autoStarted: true };
      }
      return spawned;
    },

    run(subagentId: string): Promise<DurableSubagentRecord> {
      assertOpen();
      const existing = readSubagent(subagentId);
      if (existing === undefined) {
        throw new RangeError(`Unknown subagent "${subagentId}"`);
      }
      if (existing.status !== 'running') {
        return Promise.resolve(existing);
      }
      if (options.runChild === undefined) {
        throw new Error('Subagent auto-execution requires DurableSubagentCoordinatorOptions.runChild');
      }
      const inFlight = inFlightRuns.get(subagentId);
      if (inFlight !== undefined) {
        return inFlight;
      }
      const runChild = options.runChild;
      const promise = (async () => {
        try {
          const result = await runChild(existing);
          const latest = readSubagent(subagentId);
          if (latest === undefined || latest.status !== 'running') {
            return latest ?? existing;
          }
          return await transition(subagentId, 'completed', result !== undefined ? { result } : {});
        } catch (error) {
          const latest = readSubagent(subagentId);
          if (latest === undefined || latest.status !== 'running') {
            return latest ?? existing;
          }
          const message = error instanceof Error && error.message.length > 0 ? error.message : 'subagent_run_failed';
          return await transition(subagentId, 'failed', { error: message });
        } finally {
          inFlightRuns.delete(subagentId);
        }
      })();
      inFlightRuns.set(subagentId, promise);
      return promise;
    },

    pruneHistory(): Promise<number> {
      return exclusive(async () => {
        const kv = assertOpen();
        return pruneHistoryLocked(kv);
      });
    },

    complete(subagentId: string, result?: unknown): Promise<DurableSubagentRecord> {
      return transition(subagentId, 'completed', result !== undefined ? { result } : {});
    },

    fail(subagentId: string, error: string): Promise<DurableSubagentRecord> {
      if (typeof error !== 'string' || error.length === 0) {
        throw new TypeError('fail requires a non-empty error string');
      }
      return transition(subagentId, 'failed', { error });
    },

    cancel(subagentId: string, reason = 'cancelled'): Promise<DurableSubagentRecord> {
      return transition(subagentId, 'cancelled', { error: reason });
    },

    get(subagentId: string): DurableSubagentRecord | undefined {
      return readSubagent(subagentId);
    },

    listByParent(parentSessionId: SessionIdType): readonly DurableSubagentRecord[] {
      const out: DurableSubagentRecord[] = [];
      for (const record of listAllSubagents()) {
        if (record.parentSessionId === parentSessionId) {
          out.push(record);
        }
      }
      out.sort((a, b) => a.createdAt - b.createdAt);
      return out;
    },

    listAll(): readonly DurableSubagentRecord[] {
      const out = listAllSubagents();
      out.sort((a, b) => a.createdAt - b.createdAt);
      return out;
    },

    getWorkingSetStats(): DurableWorkingSetStats {
      return {
        activeCount: records.size,
        storedCount: indexedBackend !== undefined ? indexedBackend.countRecords(unitName, SUBAGENTS_TABLE) : records.size,
        ...(coldBootMode !== undefined ? { coldBootMode } : {}),
        ...(coldBootLoadedRows !== undefined ? { coldBootLoadedRows } : {}),
      };
    },

    purgeSession(sessionId: SessionIdType): Promise<number> {
      return exclusive(async () => {
        const kv = assertOpen();
        const toDelete: string[] = [];
        for (const record of listAllSubagents()) {
          if (record.parentSessionId === sessionId || record.childSessionId === sessionId) {
            toDelete.push(record.id);
          }
        }
        if (toDelete.length > 0) {
          await kv.deleteRecords(SUBAGENTS_TABLE, toDelete);
          for (const id of toDelete) {
            records.delete(id);
          }
        }
        return toDelete.length;
      });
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
