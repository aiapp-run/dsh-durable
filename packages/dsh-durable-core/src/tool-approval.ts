import type { KvUnit, StorageBackend } from '@deepseek-ai/dsh-storage';
import { FORBIDDEN_PROTOTYPE_KEYS } from './payload-scan.ts';

export const TOOL_APPROVAL_PROTOCOL_VERSION = 1;

export type ToolApprovalToken = symbol;

export interface ToolCapability {
  readonly v: typeof TOOL_APPROVAL_PROTOCOL_VERSION;
  readonly kind: 'directory-mount';
  readonly mountId: string;
}

export interface ToolApprovalRequest {
  readonly v: typeof TOOL_APPROVAL_PROTOCOL_VERSION;
  readonly tool: string;
  readonly capability?: ToolCapability;
  readonly ttlMs?: number;
  readonly sessionId?: string;
}

export type ToolApprovalStatus = 'pending' | 'approved' | 'denied' | 'cancelled' | 'expired' | 'consumed';

export type ToolApprovalOutcome =
  | { readonly status: 'approved' }
  | { readonly status: 'denied' }
  | { readonly status: 'cancelled' }
  | { readonly status: 'expired' };

export type ToolApprovalReason =
  | 'invalid-request'
  | 'unknown-approval'
  | 'token-mismatch'
  | 'invalid-transition'
  | 'not-redeemable'
  | 'already-consumed'
  | 'ledger-at-capacity';

export class ToolApprovalError extends Error {
  readonly reason: ToolApprovalReason;

  constructor(reason: ToolApprovalReason, message: string) {
    super(message);
    this.name = 'ToolApprovalError';
    this.reason = reason;
  }
}

export interface ToolApprovalGrant {
  readonly id: string;
  readonly token: ToolApprovalToken;
  readonly request: ToolApprovalRequest;
}

export interface ToolApprovalLedger {
  issue(request: unknown): ToolApprovalGrant;
  decide(id: string, token: ToolApprovalToken, decision: 'approve' | 'deny'): void;
  cancel(id: string, token: ToolApprovalToken): void;
  redeem(id: string, token: ToolApprovalToken): ToolApprovalGrant;
  wait(id: string, token: ToolApprovalToken): Promise<ToolApprovalOutcome>;
  dispose(): void;
}

const TRANSITIONS: Readonly<{
  approve: Partial<Record<ToolApprovalStatus, 'approved'>>;
  deny: Partial<Record<ToolApprovalStatus, 'denied'>>;
  cancel: Partial<Record<ToolApprovalStatus, 'cancelled'>>;
  expire: Partial<Record<ToolApprovalStatus, 'expired'>>;
  redeem: Partial<Record<ToolApprovalStatus, 'consumed'>>;
}> = {
  approve: { pending: 'approved' },
  deny: { pending: 'denied' },
  cancel: { pending: 'cancelled' },
  expire: { pending: 'expired' },
  redeem: { approved: 'consumed' },
};

const WAIT_OUTCOMES: Readonly<Record<Exclude<ToolApprovalStatus, 'pending'>, ToolApprovalOutcome>> = {
  approved: { status: 'approved' },
  consumed: { status: 'approved' },
  denied: { status: 'denied' },
  cancelled: { status: 'cancelled' },
  expired: { status: 'expired' },
};

const REQUEST_KEYS = new Set(['v', 'tool', 'capability', 'ttlMs', 'sessionId']);
const CAPABILITY_KEYS = new Set(['v', 'kind', 'mountId']);
const TOOL_MAX_LENGTH = 256;
const TTL_MS_MAX = 86_400_000;

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function hasForbiddenKey(value: object): boolean {
  for (const key of Object.getOwnPropertyNames(value)) {
    if (FORBIDDEN_PROTOTYPE_KEYS.has(key)) return true;
  }
  return false;
}

function hasOnlyKnownKeys(value: Record<string, unknown>, known: ReadonlySet<string>): boolean {
  for (const key of Object.getOwnPropertyNames(value)) {
    if (!known.has(key)) return false;
  }
  return true;
}

function invalidRequest(message: string): ToolApprovalError {
  return new ToolApprovalError('invalid-request', message);
}

export function parseToolCapability(value: unknown): ToolCapability {
  if (!isRecord(value) || hasForbiddenKey(value) || !hasOnlyKnownKeys(value, CAPABILITY_KEYS)) {
    throw invalidRequest('Tool capability does not match the declared capability schema');
  }
  if (value.v !== TOOL_APPROVAL_PROTOCOL_VERSION) {
    throw invalidRequest('Tool capability protocol major version is unknown');
  }
  if (value.kind !== 'directory-mount') {
    throw invalidRequest('Tool capability kind is not declared');
  }
  const mountId = value.mountId;
  if (typeof mountId !== 'string' || mountId.length === 0 || mountId.length > TOOL_MAX_LENGTH) {
    throw invalidRequest('Tool capability mount id is not a bounded string');
  }
  return { v: TOOL_APPROVAL_PROTOCOL_VERSION, kind: 'directory-mount', mountId };
}

export function parseToolApprovalRequest(value: unknown): ToolApprovalRequest {
  if (!isRecord(value) || hasForbiddenKey(value) || !hasOnlyKnownKeys(value, REQUEST_KEYS)) {
    throw invalidRequest('Tool approval request does not match the declared request schema');
  }
  if (value.v !== TOOL_APPROVAL_PROTOCOL_VERSION) {
    throw invalidRequest('Tool approval protocol major version is unknown');
  }
  const tool = value.tool;
  if (typeof tool !== 'string' || tool.length === 0 || tool.length > TOOL_MAX_LENGTH) {
    throw invalidRequest('Tool approval tool name is not a bounded string');
  }
  const ttlMs = value.ttlMs;
  if (
    ttlMs !== undefined &&
    (typeof ttlMs !== 'number' || !Number.isSafeInteger(ttlMs) || ttlMs < 1 || ttlMs > TTL_MS_MAX)
  ) {
    throw invalidRequest('Tool approval ttl is not a bounded positive safe integer');
  }
  const capability = value.capability === undefined ? undefined : parseToolCapability(value.capability);
  const sessionId = value.sessionId;
  if (sessionId !== undefined && (typeof sessionId !== 'string' || sessionId.length === 0 || sessionId.length > TOOL_MAX_LENGTH)) {
    throw invalidRequest('Tool approval sessionId is not a bounded string');
  }
  return {
    v: TOOL_APPROVAL_PROTOCOL_VERSION,
    tool,
    ...(capability === undefined ? {} : { capability }),
    ...(ttlMs === undefined ? {} : { ttlMs }),
    ...(sessionId === undefined ? {} : { sessionId }),
  };
}

interface ApprovalEntry {
  readonly id: string;
  readonly token: ToolApprovalToken;
  readonly request: ToolApprovalRequest;
  status: ToolApprovalStatus;
  timer: ReturnType<typeof setTimeout> | undefined;
  waiters: ((outcome: ToolApprovalOutcome) => void)[];
}

const TOOL_APPROVAL_TRACKING_CAP = 4096;

function tryUnrefTimer(timer: unknown): void {
  if (typeof timer === 'object' && timer !== null) {
    const unref: unknown = Reflect.get(timer, 'unref');
    if (typeof unref === 'function') {
      Reflect.apply(unref, timer, []);
    }
  }
}

export function createToolApprovalLedger(
  options: { readonly now?: () => number; readonly maxTracked?: number } = {},
): ToolApprovalLedger {
  const maxTracked = options.maxTracked ?? TOOL_APPROVAL_TRACKING_CAP;
  if (!Number.isSafeInteger(maxTracked) || maxTracked < 1) {
    throw new RangeError('Approval ledger tracking capacity must be a positive safe integer');
  }
  const approvals = new Map<string, ApprovalEntry>();
  let disposed = false;

  function entryFor(id: string, token: ToolApprovalToken): ApprovalEntry {
    const entry = approvals.get(id);
    if (!entry) throw new ToolApprovalError('unknown-approval', 'No approval is tracked for the supplied id');
    if (entry.token !== token) throw new ToolApprovalError('token-mismatch', 'The supplied token does not match the issued approval token');
    return entry;
  }

  function clearTimer(entry: ApprovalEntry): void {
    if (entry.timer !== undefined) {
      clearTimeout(entry.timer);
      entry.timer = undefined;
    }
  }

  function wake(entry: ApprovalEntry, outcome: ToolApprovalOutcome): void {
    const waiters = entry.waiters;
    entry.waiters = [];
    for (const waiter of waiters) waiter(outcome);
  }

  function terminal(entry: ApprovalEntry, next: 'approved' | 'denied' | 'cancelled' | 'expired'): void {
    entry.status = next;
    clearTimer(entry);
    wake(entry, WAIT_OUTCOMES[next]);
  }

  function reclaimExpiredForCapacity(): void {
    for (const [id, entry] of approvals) {
      if (entry.status === 'expired') approvals.delete(id);
    }
  }

  function issue(request: unknown): ToolApprovalGrant {
    if (disposed) throw new ToolApprovalError('unknown-approval', 'The approval ledger is disposed');
    if (approvals.size >= maxTracked) {
      reclaimExpiredForCapacity();
      if (approvals.size >= maxTracked) {
        throw new ToolApprovalError('ledger-at-capacity', 'The approval ledger is at tracking capacity');
      }
    }
    const parsed = parseToolApprovalRequest(request);
    const id = crypto.randomUUID();
    const token: ToolApprovalToken = Symbol('tool-approval-token');
    const entry: ApprovalEntry = { id, token, request: parsed, status: 'pending', timer: undefined, waiters: [] };
    if (parsed.ttlMs !== undefined) {
      entry.timer = setTimeout(() => {
        const next = TRANSITIONS.expire[entry.status];
        if (next !== undefined) terminal(entry, next);
      }, parsed.ttlMs);
      tryUnrefTimer(entry.timer);
    }
    approvals.set(id, entry);
    return { id, token, request: parsed };
  }

  function decide(id: string, token: ToolApprovalToken, decision: 'approve' | 'deny'): void {
    const entry = entryFor(id, token);
    const next = decision === 'approve' ? TRANSITIONS.approve[entry.status] : TRANSITIONS.deny[entry.status];
    if (next === undefined) throw new ToolApprovalError('invalid-transition', 'The approval decision was already taken');
    terminal(entry, next);
  }

  function cancel(id: string, token: ToolApprovalToken): void {
    const entry = entryFor(id, token);
    const next = TRANSITIONS.cancel[entry.status];
    if (next === undefined) throw new ToolApprovalError('invalid-transition', 'The approval is no longer pending');
    terminal(entry, next);
  }

  function redeem(id: string, token: ToolApprovalToken): ToolApprovalGrant {
    const entry = entryFor(id, token);
    const next = TRANSITIONS.redeem[entry.status];
    if (next === undefined) {
      throw new ToolApprovalError(
        entry.status === 'consumed' ? 'already-consumed' : 'not-redeemable',
        'Only an approved, unredeemed approval can be redeemed',
      );
    }
    entry.status = next;
    clearTimer(entry);
    return { id: entry.id, token: entry.token, request: entry.request };
  }

  function wait(id: string, token: ToolApprovalToken): Promise<ToolApprovalOutcome> {
    if (disposed) return Promise.resolve({ status: 'cancelled' });
    const entry = entryFor(id, token);
    if (entry.status !== 'pending') return Promise.resolve(WAIT_OUTCOMES[entry.status]);
    return new Promise(resolve => {
      entry.waiters.push(resolve);
    });
  }

  function dispose(): void {
    disposed = true;
    for (const entry of approvals.values()) {
      const next = TRANSITIONS.cancel[entry.status];
      if (next !== undefined) terminal(entry, next);
      else clearTimer(entry);
    }
    approvals.clear();
  }

  return { issue, decide, cancel, redeem, wait, dispose };
}

/** Serializable approval grant stored across hibernation or process restarts. */
export interface DurableToolApprovalGrant {
  readonly id: string;
  readonly token: string;
  readonly request: ToolApprovalRequest;
  readonly status: ToolApprovalStatus;
  readonly createdAt: number;
  readonly expiresAt: number | null;
}

export interface DurableToolApprovalLedger {
  open(): Promise<void>;
  issue(request: unknown): Promise<DurableToolApprovalGrant>;
  decide(id: string, token: string, decision: 'approve' | 'deny'): Promise<DurableToolApprovalGrant>;
  cancel(id: string, token: string): Promise<DurableToolApprovalGrant>;
  redeem(id: string, token: string): Promise<DurableToolApprovalGrant>;
  get(id: string): DurableToolApprovalGrant | undefined;
  listPending(sessionId?: string): readonly DurableToolApprovalGrant[];
  purgeSession(sessionId: string): Promise<number>;
  wait(id: string, token: string): Promise<ToolApprovalOutcome>;
  close(): Promise<void>;
}

const APPROVALS_TABLE = 'approvals';

function isApprovalStatus(value: unknown): value is ToolApprovalStatus {
  return (
    value === 'pending' ||
    value === 'approved' ||
    value === 'denied' ||
    value === 'cancelled' ||
    value === 'expired' ||
    value === 'consumed'
  );
}

function parseStoredGrant(raw: unknown): DurableToolApprovalGrant | undefined {
  if (!isRecord(raw) || hasForbiddenKey(raw)) return undefined;
  const id = Reflect.get(raw, 'id');
  const token = Reflect.get(raw, 'token');
  const status = Reflect.get(raw, 'status');
  const createdAt = Reflect.get(raw, 'createdAt');
  const expiresAt = Reflect.get(raw, 'expiresAt');
  if (
    typeof id !== 'string' ||
    id.length === 0 ||
    typeof token !== 'string' ||
    token.length === 0 ||
    !isApprovalStatus(status) ||
    typeof createdAt !== 'number' ||
    !Number.isSafeInteger(createdAt) ||
    createdAt < 0 ||
    (expiresAt !== null && (typeof expiresAt !== 'number' || !Number.isSafeInteger(expiresAt) || expiresAt < 0))
  ) {
    return undefined;
  }
  try {
    const request = parseToolApprovalRequest(Reflect.get(raw, 'request'));
    return { id, token, request, status, createdAt, expiresAt };
  } catch {
    return undefined;
  }
}

/**
 * Create a hibernation-safe approval ledger backed by {@link StorageBackend}.
 * Pending, approved, and consumed grants survive process restarts and DO hibernation.
 */
export function createDurableToolApprovalLedger(
  backend: StorageBackend,
  options: { readonly now?: () => number; readonly maxTracked?: number; readonly unitName?: string } = {},
): DurableToolApprovalLedger {
  const now = options.now ?? (() => Date.now());
  const maxTracked = options.maxTracked ?? TOOL_APPROVAL_TRACKING_CAP;
  const unitName = options.unitName ?? 'dsh_durable_tool_approvals';
  if (!Number.isSafeInteger(maxTracked) || maxTracked < 1) {
    throw new RangeError('Approval ledger tracking capacity must be a positive safe integer');
  }

  let unit: KvUnit | undefined;
  let opening: Promise<void> | undefined;
  let closed = false;
  let tail: Promise<unknown> = Promise.resolve();
  const entries = new Map<string, DurableToolApprovalGrant>();
  const waiters = new Map<string, Array<(outcome: ToolApprovalOutcome) => void>>();

  const exclusive = <T>(operation: () => Promise<T>): Promise<T> => {
    const result = tail.then(operation);
    tail = result.catch(() => {});
    return result;
  };

  const assertOpen = (): KvUnit => {
    if (closed || unit === undefined) {
      throw new ToolApprovalError('unknown-approval', 'Durable approval ledger is not open');
    }
    return unit;
  };

  const notifyWaiters = (id: string, outcome: ToolApprovalOutcome): void => {
    const list = waiters.get(id);
    if (!list) return;
    waiters.delete(id);
    for (const resolve of list) resolve(outcome);
  };

  const sweepExpired = async (kv: KvUnit): Promise<void> => {
    const currentNow = now();
    for (const [id, entry] of entries) {
      if (entry.status === 'pending' && entry.expiresAt !== null && entry.expiresAt <= currentNow) {
        const next: DurableToolApprovalGrant = { ...entry, status: 'expired' };
        await kv.putRecord(APPROVALS_TABLE, id, next);
        entries.set(id, next);
        notifyWaiters(id, WAIT_OUTCOMES.expired);
      }
    }
  };

  const entryFor = async (id: string, token: string): Promise<{ kv: KvUnit; entry: DurableToolApprovalGrant }> => {
    const kv = assertOpen();
    await sweepExpired(kv);
    const entry = entries.get(id);
    if (!entry) throw new ToolApprovalError('unknown-approval', 'No approval is tracked for the supplied id');
    if (entry.token !== token) throw new ToolApprovalError('token-mismatch', 'The supplied token does not match the issued approval token');
    return { kv, entry };
  };

  return {
    open() {
      if (unit !== undefined) return Promise.resolve();
      if (opening !== undefined) return opening;
      opening = (async () => {
        if (backend.kv === undefined) {
          throw new Error('StorageBackend does not provide kv facet');
        }
        closed = false;
        const openedUnit = await backend.kv.open({
          name: unitName,
          version: 1,
          tables: [APPROVALS_TABLE],
          hasGlobal: false,
        });
        unit = openedUnit;
        const snapshot = await openedUnit.loadAll();
        const rawTable = snapshot.tables[APPROVALS_TABLE] ?? {};
        for (const [id, raw] of Object.entries(rawTable)) {
          const parsed = parseStoredGrant(raw);
          if (parsed !== undefined) {
            entries.set(id, parsed);
          }
        }
        await sweepExpired(openedUnit);
      })().finally(() => {
        opening = undefined;
      });
      return opening;
    },

    issue(request: unknown) {
      return exclusive(async () => {
        const kv = assertOpen();
        await sweepExpired(kv);
        if (entries.size >= maxTracked) {
          const expiredIds: string[] = [];
          for (const [id, entry] of entries) {
            if (entry.status === 'expired') expiredIds.push(id);
          }
          if (expiredIds.length > 0) {
            await kv.deleteRecords(APPROVALS_TABLE, expiredIds);
            for (const id of expiredIds) entries.delete(id);
          }
          if (entries.size >= maxTracked) {
            throw new ToolApprovalError('ledger-at-capacity', 'The approval ledger is at tracking capacity');
          }
        }
        const parsed = parseToolApprovalRequest(request);
        const id = crypto.randomUUID();
        const token = crypto.randomUUID();
        const createdAt = now();
        const expiresAt = parsed.ttlMs === undefined ? null : createdAt + parsed.ttlMs;
        const grant: DurableToolApprovalGrant = {
          id,
          token,
          request: parsed,
          status: 'pending',
          createdAt,
          expiresAt,
        };
        await kv.putRecord(APPROVALS_TABLE, id, grant);
        entries.set(id, grant);
        return grant;
      });
    },

    decide(id: string, token: string, decision: 'approve' | 'deny') {
      return exclusive(async () => {
        const { kv, entry } = await entryFor(id, token);
        const nextStatus = decision === 'approve' ? TRANSITIONS.approve[entry.status] : TRANSITIONS.deny[entry.status];
        if (nextStatus === undefined) {
          throw new ToolApprovalError('invalid-transition', 'The approval decision was already taken');
        }
        const updated: DurableToolApprovalGrant = { ...entry, status: nextStatus };
        await kv.putRecord(APPROVALS_TABLE, id, updated);
        entries.set(id, updated);
        notifyWaiters(id, WAIT_OUTCOMES[nextStatus]);
        return updated;
      });
    },

    cancel(id: string, token: string) {
      return exclusive(async () => {
        const { kv, entry } = await entryFor(id, token);
        const nextStatus = TRANSITIONS.cancel[entry.status];
        if (nextStatus === undefined) {
          throw new ToolApprovalError('invalid-transition', 'The approval is no longer pending');
        }
        const updated: DurableToolApprovalGrant = { ...entry, status: nextStatus };
        await kv.putRecord(APPROVALS_TABLE, id, updated);
        entries.set(id, updated);
        notifyWaiters(id, WAIT_OUTCOMES[nextStatus]);
        return updated;
      });
    },

    redeem(id: string, token: string) {
      return exclusive(async () => {
        const { kv, entry } = await entryFor(id, token);
        const nextStatus = TRANSITIONS.redeem[entry.status];
        if (nextStatus === undefined) {
          throw new ToolApprovalError(
            entry.status === 'consumed' ? 'already-consumed' : 'not-redeemable',
            'Only an approved, unredeemed approval can be redeemed',
          );
        }
        const updated: DurableToolApprovalGrant = { ...entry, status: nextStatus };
        await kv.putRecord(APPROVALS_TABLE, id, updated);
        entries.set(id, updated);
        return updated;
      });
    },

    get(id: string) {
      return entries.get(id);
    },

    listPending(sessionId?: string) {
      const currentNow = now();
      const pending: DurableToolApprovalGrant[] = [];
      for (const entry of entries.values()) {
        if (
          entry.status === 'pending' &&
          (entry.expiresAt === null || entry.expiresAt > currentNow) &&
          (sessionId === undefined || entry.request.sessionId === sessionId)
        ) {
          pending.push(entry);
        }
      }
      return pending;
    },

    purgeSession(sessionId: string): Promise<number> {
      return exclusive(async () => {
        const kv = assertOpen();
        const toDelete: string[] = [];
        for (const entry of entries.values()) {
          if (entry.request.sessionId === sessionId) {
            toDelete.push(entry.id);
          }
        }
        if (toDelete.length > 0) {
          await kv.deleteRecords(APPROVALS_TABLE, toDelete);
          for (const id of toDelete) {
            notifyWaiters(id, { status: 'cancelled' });
            entries.delete(id);
          }
        }
        return toDelete.length;
      });
    },

    wait(id: string, token: string) {
      let waitPromise: Promise<ToolApprovalOutcome> | undefined;
      return exclusive(async () => {
        if (closed) return { status: 'cancelled' as const };
        const { entry } = await entryFor(id, token);
        if (entry.status !== 'pending') {
          return WAIT_OUTCOMES[entry.status];
        }
        waitPromise = new Promise<ToolApprovalOutcome>(resolve => {
          const list = waiters.get(id) ?? [];
          list.push(resolve);
          waiters.set(id, list);
        });
        return undefined;
      }).then(immediate => (immediate !== undefined ? immediate : waitPromise!));
    },

    close() {
      return exclusive(async () => {
        await opening?.catch(() => undefined);
        if (closed) return;
        closed = true;
        for (const [id] of waiters) {
          notifyWaiters(id, { status: 'cancelled' });
        }
        await unit?.close();
        unit = undefined;
      });
    },
  };
}
