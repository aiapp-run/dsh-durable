import { FORBIDDEN_PROTOTYPE_KEYS } from './payload-scan.ts';

export const name = 'dsh-plugins-reliability';

export interface HostUser {
  readonly id: string;
  readonly displayName?: string;
}

export interface HostCallContext {
  readonly user: HostUser | null;
  readonly caller: { readonly appId: string; readonly releaseId: string } | null;
  readonly provider: { readonly appId: string; readonly environment: string; readonly releaseId: string };
}

interface CordisContextLike {
  provide: (serviceName: string, value: unknown) => void;
}

export type RpcGatePhase = 'live' | 'draining' | 'closed';

export type RpcRefusal = { readonly ok: false; readonly error: string };

export type HostMethodHandler = (input: unknown, callContext?: HostCallContext) => Promise<unknown>;

export interface RpcMethodGate {
  readonly services: Record<string, HostMethodHandler>;
  registerMethod(methodName: string, handler: HostMethodHandler): RpcRefusal | { readonly ok: true };
  revokeMethod(methodName: string): boolean;
  onCleanup(step: () => void): boolean;
  phase(): RpcGatePhase;
  pendingCalls(): number;
  methodCount(): number;
  cleanupCount(): number;
  call(methodName: string, input: unknown, callContext?: HostCallContext): Promise<unknown>;
  dispose(): void;
}

export const RELIABILITY_EVENT_KINDS = [
  'connection_degraded',
  'connection_restored',
  'turn_interrupted',
  'turn_resumed',
  'draft_retry_armed',
  'draft_retry_sent',
  'completion_reached',
] as const;

export type ReliabilityEventKind = (typeof RELIABILITY_EVENT_KINDS)[number];

export interface ReliabilityEventRecord {
  readonly seq: number;
  readonly kind: ReliabilityEventKind;
  readonly sessionId: string | null;
  readonly at: string;
}

export const RELIABILITY_RETENTION_MS = 24 * 60 * 60 * 1000;
export const RELIABILITY_JOURNAL_CAPACITY = 64;
export const RELIABILITY_MAX_BATCH_EVENTS = 16;
export const RELIABILITY_MAX_JOURNAL_USERS = 1024;
const MAX_SESSION_ID_CHARS = 128;
const RPC_METHOD_NAME_PATTERN = /^[A-Za-z][A-Za-z0-9_]*$/;
export const RPC_METHOD_NAME_MAX_CHARS = 64;

interface RpcPayloadBudget {
  readonly maxDepth: number;
  readonly maxNodes: number;
  readonly maxStringBytes: number;
}

const RPC_PAYLOAD_BUDGET: RpcPayloadBudget = { maxDepth: 64, maxNodes: 20_000, maxStringBytes: 1_048_576 };

type RpcPayloadViolationFace = 'forbidden-key' | 'depth' | 'nodes' | 'bytes';

interface RpcPayloadViolation {
  readonly face: RpcPayloadViolationFace;
  readonly limit: number;
}

interface ScanFrame {
  readonly value: object;
  readonly isArray: boolean;
  readonly depth: number;
  readonly keys: readonly string[];
}

function scanRpcPayload(value: unknown, budget: RpcPayloadBudget): RpcPayloadViolation | undefined {
  const seen = new Set<object>();
  let nodes = 0;
  let stringBytes = 0;
  const stack: ScanFrame[] = [];
  const admit = (candidate: unknown, depth: number): RpcPayloadViolation | undefined => {
    if (typeof candidate === 'string') {
      stringBytes += candidate.length;
      return stringBytes > budget.maxStringBytes ? { face: 'bytes', limit: budget.maxStringBytes } : undefined;
    }
    if (typeof candidate !== 'object' || candidate === null || seen.has(candidate)) return undefined;
    seen.add(candidate);
    nodes += 1;
    if (depth > budget.maxDepth) return { face: 'depth', limit: budget.maxDepth };
    if (nodes > budget.maxNodes) return { face: 'nodes', limit: budget.maxNodes };
    stack.push({ value: candidate, isArray: Array.isArray(candidate), depth, keys: Object.getOwnPropertyNames(candidate) });
    return undefined;
  };

  let violation = admit(value, 1);
  while (violation === undefined && stack.length > 0) {
    const frame = stack.pop();
    if (frame === undefined) break;
    for (const key of frame.keys) {
      if (!frame.isArray && FORBIDDEN_PROTOTYPE_KEYS.has(key)) {
        return { face: 'forbidden-key', limit: budget.maxDepth };
      }
      violation = admit(Reflect.get(frame.value, key, frame.value), frame.depth + 1);
      if (violation !== undefined) return violation;
    }
  }
  return violation;
}

function payloadRefusal(violation: RpcPayloadViolation): RpcRefusal {
  return violation.face === 'forbidden-key'
    ? { ok: false, error: 'invalid_input' }
    : { ok: false, error: 'invalid_payload' };
}

function methodNameRefusal(methodName: unknown): RpcRefusal | undefined {
  if (
    typeof methodName !== 'string' ||
    methodName.length > RPC_METHOD_NAME_MAX_CHARS ||
    !RPC_METHOD_NAME_PATTERN.test(methodName) ||
    FORBIDDEN_PROTOTYPE_KEYS.has(methodName)
  ) {
    return { ok: false, error: 'invalid_method_name' };
  }
  return undefined;
}

export function createHostMethodGate(): RpcMethodGate {
  const services: Record<string, HostMethodHandler> = Object.create(null);
  const cleanupSteps: Array<() => void> = [];
  let phase: RpcGatePhase = 'live';
  let pending = 0;
  let settled = false;

  const settleIfDrained = (): void => {
    if (phase !== 'draining' || pending !== 0 || settled) return;
    settled = true;
    const due = cleanupSteps.splice(0);
    for (const step of due) {
      try {
        step();
      } catch {
        // Isolated cleanup steps must not block remaining cleanups.
      }
    }
    phase = 'closed';
  };

  const guard = (handler: HostMethodHandler): HostMethodHandler => {
    return async (input, callContext) => {
      if (phase !== 'live') {
        return { ok: false, error: 'service_unavailable' };
      }
      const violation = scanRpcPayload(input, RPC_PAYLOAD_BUDGET);
      if (violation !== undefined) {
        return payloadRefusal(violation);
      }
      pending += 1;
      try {
        return await handler(input, callContext);
      } catch {
        return { ok: false, error: 'handler_failed' };
      } finally {
        pending -= 1;
        settleIfDrained();
      }
    };
  };

  return {
    services,
    registerMethod(methodName, handler) {
      if (phase !== 'live') {
        return { ok: false, error: 'service_unavailable' };
      }
      const nameRefusal = methodNameRefusal(methodName);
      if (nameRefusal !== undefined) {
        return nameRefusal;
      }
      if (Object.hasOwn(services, methodName)) {
        return { ok: false, error: 'duplicate_method' };
      }
      services[methodName] = guard(handler);
      return { ok: true };
    },
    revokeMethod(methodName) {
      if (phase !== 'live' || !Object.hasOwn(services, methodName)) {
        return false;
      }
      delete services[methodName];
      return true;
    },
    onCleanup(step) {
      if (phase !== 'live') {
        return false;
      }
      cleanupSteps.push(step);
      return true;
    },
    phase: () => phase,
    pendingCalls: () => pending,
    methodCount: () => Object.getOwnPropertyNames(services).length,
    cleanupCount: () => cleanupSteps.length,
    async call(methodName, input, callContext) {
      if (phase !== 'live') {
        return { ok: false, error: 'service_unavailable' };
      }
      const nameRefusal = methodNameRefusal(methodName);
      if (nameRefusal !== undefined) {
        return nameRefusal;
      }
      const handler = Object.hasOwn(services, methodName) ? services[methodName] : undefined;
      if (handler === undefined) {
        return { ok: false, error: 'unknown_method' };
      }
      return await handler(input, callContext);
    },
    dispose() {
      if (phase !== 'live') {
        return;
      }
      phase = 'draining';
      for (const own of Object.getOwnPropertyNames(services)) {
        delete services[own];
      }
      settleIfDrained();
    },
  };
}

function readOwnProp(input: object, key: string): unknown {
  return Object.hasOwn(input, key) ? Reflect.get(input, key) : undefined;
}

type OptionalSessionId =
  | { readonly state: 'absent' }
  | { readonly state: 'invalid' }
  | { readonly state: 'ok'; readonly id: string };

function parseOptionalSessionId(input: unknown): OptionalSessionId {
  if (typeof input !== 'object' || input === null || Array.isArray(input)) {
    return { state: 'absent' };
  }
  const raw = readOwnProp(input, 'sessionId');
  if (raw === undefined) {
    return { state: 'absent' };
  }
  if (typeof raw !== 'string') {
    return { state: 'invalid' };
  }
  const trimmed = raw.trim();
  if (trimmed.length === 0 || trimmed.length > MAX_SESSION_ID_CHARS) {
    return { state: 'invalid' };
  }
  return { state: 'ok', id: trimmed };
}

function parseBatchEntries(input: unknown): readonly unknown[] | null {
  if (typeof input !== 'object' || input === null || Array.isArray(input)) {
    return null;
  }
  const raw = readOwnProp(input, 'events');
  if (!Array.isArray(raw) || raw.length === 0 || raw.length > RELIABILITY_MAX_BATCH_EVENTS) {
    return null;
  }
  const entries: unknown[] = raw;
  return entries;
}

function parseEventKind(value: unknown): ReliabilityEventKind | null {
  if (typeof value !== 'string') {
    return null;
  }
  const match = RELIABILITY_EVENT_KINDS.find((kind) => kind === value);
  return match ?? null;
}

function parseEventEntry(entry: unknown): { kind: ReliabilityEventKind; sessionId: string | null } | null {
  if (typeof entry !== 'object' || entry === null || Array.isArray(entry)) {
    return null;
  }
  const kind = parseEventKind(readOwnProp(entry, 'kind'));
  if (kind === null) {
    return null;
  }
  const sessionId = parseOptionalSessionId(entry);
  if (sessionId.state === 'invalid') {
    return null;
  }
  return { kind, sessionId: sessionId.state === 'ok' ? sessionId.id : null };
}

export function purgeExpiredReliabilityRecords(
  records: readonly ReliabilityEventRecord[],
  now: number,
  retentionMs: number = RELIABILITY_RETENTION_MS,
): ReliabilityEventRecord[] {
  return records.filter((record) => {
    const at = Date.parse(record.at);
    return Number.isFinite(at) && at >= now - retentionMs;
  });
}

function appendReliabilityRecords(
  records: ReliabilityEventRecord[],
  entries: readonly { kind: ReliabilityEventKind; sessionId: string | null }[],
  nextSeq: { value: number },
): number {
  const nowIso = new Date().toISOString();
  for (const entry of entries) {
    records.push({ seq: nextSeq.value, kind: entry.kind, sessionId: entry.sessionId, at: nowIso });
    nextSeq.value += 1;
  }
  if (records.length > RELIABILITY_JOURNAL_CAPACITY) {
    records.splice(0, records.length - RELIABILITY_JOURNAL_CAPACITY);
  }
  return readLatestSeq(records);
}

function parseSinceSeq(input: unknown): { ok: true; sinceSeq: number } | { ok: false; error: string } {
  if (typeof input !== 'object' || input === null || Array.isArray(input)) {
    return { ok: false, error: 'invalid_since_seq' };
  }
  const raw = readOwnProp(input, 'sinceSeq');
  if (raw === undefined) {
    return { ok: true, sinceSeq: 0 };
  }
  if (typeof raw !== 'number' || !Number.isSafeInteger(raw) || raw < 0) {
    return { ok: false, error: 'invalid_since_seq' };
  }
  return { ok: true, sinceSeq: raw };
}

function readLatestSeq(records: readonly ReliabilityEventRecord[]): number {
  const last = records[records.length - 1];
  return last === undefined ? 0 : last.seq;
}

function requireUser(callContext?: HostCallContext): { ok: true; user: HostUser } | { ok: false; error: string } {
  const user = callContext?.user ?? null;
  if (user === null) {
    return { ok: false, error: 'unauthorized' };
  }
  return { ok: true, user };
}

export function apply(ctx: CordisContextLike): () => void {
  const journalByUser = new Map<string, ReliabilityEventRecord[]>();
  const nextSeq = { value: 1 };
  const gate = createHostMethodGate();

  gate.registerMethod('recordReliabilityEvents', async (input: unknown, callContext?: HostCallContext) => {
    const auth = requireUser(callContext);
    if (auth.ok === false) {
      return { ok: false, error: auth.error };
    }
    const subject = auth.user;
    const batch = parseBatchEntries(input);
    if (batch === null) {
      return { ok: false, error: 'invalid_events' };
    }
    const entries: { kind: ReliabilityEventKind; sessionId: string | null }[] = [];
    for (const item of batch) {
      const parsed = parseEventEntry(item);
      if (parsed === null) {
        return { ok: false, error: 'invalid_events' };
      }
      entries.push(parsed);
    }
    let records = journalByUser.get(subject.id);
    if (records === undefined) {
      if (journalByUser.size >= RELIABILITY_MAX_JOURNAL_USERS) {
        const oldestKey = journalByUser.keys().next().value;
        if (oldestKey !== undefined) {
          journalByUser.delete(oldestKey);
        }
      }
      records = [];
      journalByUser.set(subject.id, records);
    } else {
      journalByUser.delete(subject.id);
      journalByUser.set(subject.id, records);
    }
    const cursor = appendReliabilityRecords(records, entries, nextSeq);
    return {
      ok: true,
      userId: subject.id,
      recorded: entries.length,
      cursor,
    };
  });

  gate.registerMethod('listReliabilityEvents', async (input: unknown, callContext?: HostCallContext) => {
    const auth = requireUser(callContext);
    if (auth.ok === false) {
      return { ok: false, error: auth.error };
    }
    const subject = auth.user;
    const since = parseSinceSeq(input);
    if (since.ok === false) {
      return { ok: false, error: since.error };
    }
    const { sinceSeq } = since;
    const existing = journalByUser.get(subject.id);
    const records = existing === undefined
      ? []
      : purgeExpiredReliabilityRecords(existing, Date.now());
    if (records.length === 0) {
      journalByUser.delete(subject.id);
    } else {
      journalByUser.set(subject.id, records);
    }
    const events = records.filter((record) => record.seq > sinceSeq);
    return {
      ok: true,
      userId: subject.id,
      events,
      cursor: readLatestSeq(records),
    };
  });

  gate.registerMethod('clearReliabilityEvents', async (_input: unknown, callContext?: HostCallContext) => {
    const auth = requireUser(callContext);
    if (auth.ok === false) {
      return { ok: false, error: auth.error };
    }
    const subject = auth.user;
    const cleared = journalByUser.delete(subject.id);
    return {
      ok: true,
      userId: subject.id,
      cleared,
    };
  });

  ctx.provide('aiappHost', { services: gate.services });
  gate.onCleanup(() => {
    journalByUser.clear();
    nextSeq.value = 1;
  });
  return () => {
    gate.dispose();
  };
}
