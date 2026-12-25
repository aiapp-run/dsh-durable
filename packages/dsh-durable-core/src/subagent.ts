import { SessionId, type SessionId as SessionIdType } from '@deepseek-ai/dsh-session';
import type { KvUnit, StorageBackend } from '@deepseek-ai/dsh-storage';
import type { DurableHarness } from './harness.ts';
import { emitDurableTrace, type DurableObserver } from './observer.ts';
import { FORBIDDEN_PROTOTYPE_KEYS } from './payload-scan.ts';
import type { DurableTaskScheduler } from './scheduler.ts';

const SUBAGENTS_TABLE = 'subagents';
const SUBAGENT_KEY_MAX_CHARS = 256;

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
}

export interface DurableSubagentSpawnResult {
  readonly record: DurableSubagentRecord;
  readonly reused: boolean;
  readonly waitTaskId?: string;
}

export interface DurableSubagentCoordinatorOptions {
  readonly backend: StorageBackend;
  readonly durableHarness: Pick<DurableHarness, 'forkSession'>;
  readonly scheduler?: Pick<DurableTaskScheduler, 'waitForEvent' | 'signalEvent'>;
  readonly observer?: DurableObserver;
  readonly unitName?: string;
  readonly now?: () => number;
}

export interface DurableSubagentCoordinator {
  open(): Promise<void>;
  spawn(input: DurableSubagentSpawnInput): Promise<DurableSubagentSpawnResult>;
  complete(subagentId: string, result?: unknown): Promise<DurableSubagentRecord>;
  fail(subagentId: string, error: string): Promise<DurableSubagentRecord>;
  cancel(subagentId: string, reason?: string): Promise<DurableSubagentRecord>;
  get(subagentId: string): DurableSubagentRecord | undefined;
  listByParent(parentSessionId: SessionIdType): readonly DurableSubagentRecord[];
  listAll(): readonly DurableSubagentRecord[];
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
  const now = options.now ?? (() => Date.now());

  let unit: KvUnit | undefined;
  let opening: Promise<void> | undefined;
  let closed = false;
  let tail: Promise<unknown> = Promise.resolve();
  const records = new Map<string, DurableSubagentRecord>();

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

  const findByParentAndKey = (parentSessionId: SessionIdType, subagentKey: string): DurableSubagentRecord | undefined => {
    for (const record of records.values()) {
      if (record.parentSessionId === parentSessionId && record.subagentKey === subagentKey) {
        return record;
      }
    }
    return undefined;
  };

  const transition = async (
    subagentId: string,
    nextStatus: 'completed' | 'failed' | 'cancelled',
    extras: { readonly result?: unknown; readonly error?: string },
  ): Promise<DurableSubagentRecord> => {
    const updated = await exclusive(async () => {
      const kv = assertOpen();
      const existing = records.get(subagentId);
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
      records.set(next.id, next);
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
        const snapshot = await openedUnit.loadAll();
        const rawTable = snapshot.tables[SUBAGENTS_TABLE] ?? {};
        for (const raw of Object.values(rawTable)) {
          const parsed = parseStoredSubagent(raw);
          if (parsed !== undefined) {
            records.set(parsed.id, parsed);
          }
        }
      })().finally(() => {
        opening = undefined;
      });
      return opening;
    },

    spawn(input: DurableSubagentSpawnInput): Promise<DurableSubagentSpawnResult> {
      validateNonEmptyKey(input.subagentKey, 'subagentKey');
      if (typeof input.prompt !== 'string' || input.prompt.length === 0) {
        throw new TypeError('prompt must be a non-empty string');
      }
      return exclusive(async () => {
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
        await kv.putRecord(SUBAGENTS_TABLE, record.id, record);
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
      return records.get(subagentId);
    },

    listByParent(parentSessionId: SessionIdType): readonly DurableSubagentRecord[] {
      const out: DurableSubagentRecord[] = [];
      for (const record of records.values()) {
        if (record.parentSessionId === parentSessionId) {
          out.push(record);
        }
      }
      out.sort((a, b) => a.createdAt - b.createdAt);
      return out;
    },

    listAll(): readonly DurableSubagentRecord[] {
      const out = [...records.values()];
      out.sort((a, b) => a.createdAt - b.createdAt);
      return out;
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
