import type { Context } from '@deepseek-ai/cordis';
import Schema from '@deepseek-ai/schemastery';
import type { KvUnit, StorageBackend } from '@deepseek-ai/dsh-storage';
import type { ToolExecutionResult, ToolExecutionSuccess } from '@deepseek-ai/dsh-tools';

type JsonValue = ToolExecutionSuccess['value'];
import type {
  DurableToolReplayPolicy,
  DurableToolSideEffect,
  ExternalOperationReconcileResult,
  ExternalOperationReconciler,
} from './contracts.ts';
import { FORBIDDEN_PROTOTYPE_KEYS } from './payload-scan.ts';

export const name = 'dsh-durable-policy';
export const TOOL_REPLAY_BLOCKED_CODE = 'TOOL_REPLAY_BLOCKED';

export interface DurablePolicyConfig {
  readonly defaultRetentionMs: number;
  readonly maxRequestIds: number;
  readonly unitName: string;
}

export const Config: Schema<DurablePolicyConfig> = Schema.object({
  defaultRetentionMs: Schema.natural().default(24 * 60 * 60 * 1000),
  maxRequestIds: Schema.natural().min(1).default(4096),
  unitName: Schema.string().default('dsh_durable_policy'),
});

const REQUESTS_TABLE = 'requests';
const TOOL_CALLS_TABLE = 'tool_calls';

export type RequestBeginResult =
  | { readonly kind: 'admitted' }
  | { readonly kind: 'duplicate'; readonly status: 'in-flight' }
  | { readonly kind: 'duplicate'; readonly status: 'completed'; readonly result: unknown }
  | { readonly kind: 'duplicate'; readonly status: 'failed'; readonly errorCode: string }
  | { readonly kind: 'conflict'; readonly reason: 'fingerprint_mismatch' };

interface StoredRequestEntry {
  readonly requestId: string;
  readonly fingerprint: string;
  readonly status: 'in-flight' | 'completed' | 'failed';
  readonly createdAt: number;
  readonly updatedAt: number;
  readonly result?: unknown;
  readonly errorCode?: string;
}

function isPlainRecord(value: unknown): value is Record<string, unknown> {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) return false;
  for (const key of Object.getOwnPropertyNames(value)) {
    if (FORBIDDEN_PROTOTYPE_KEYS.has(key)) return false;
  }
  return true;
}

function parseStoredRequestEntry(raw: unknown): StoredRequestEntry | undefined {
  if (!isPlainRecord(raw)) return undefined;
  const requestId = Reflect.get(raw, 'requestId');
  const fingerprint = Reflect.get(raw, 'fingerprint');
  const status = Reflect.get(raw, 'status');
  const createdAt = Reflect.get(raw, 'createdAt');
  const updatedAt = Reflect.get(raw, 'updatedAt');
  if (
    typeof requestId !== 'string' ||
    requestId.length === 0 ||
    typeof fingerprint !== 'string' ||
    (status !== 'in-flight' && status !== 'completed' && status !== 'failed') ||
    typeof createdAt !== 'number' ||
    !Number.isSafeInteger(createdAt) ||
    typeof updatedAt !== 'number' ||
    !Number.isSafeInteger(updatedAt)
  ) {
    return undefined;
  }
  const result = Reflect.get(raw, 'result');
  const errorCode = Reflect.get(raw, 'errorCode');
  return {
    requestId,
    fingerprint,
    status,
    createdAt,
    updatedAt,
    ...(result !== undefined ? { result } : {}),
    ...(typeof errorCode === 'string' ? { errorCode } : {}),
  };
}

/**
 * Durable request-level idempotency ledger backed by {@link KvUnit}.
 * Deduplicates retried client submissions across process crashes or hibernation.
 */
export class RequestIdempotencyStore {
  private readonly entries = new Map<string, StoredRequestEntry>();

  constructor(
    private readonly unit: KvUnit,
    private readonly options: { readonly retentionMs?: number; readonly maxEntries?: number; readonly now?: () => number } = {},
  ) {}

  loadFromSnapshot(tableRows: Readonly<Record<string, unknown>>): void {
    for (const [key, raw] of Object.entries(tableRows)) {
      const parsed = parseStoredRequestEntry(raw);
      if (parsed !== undefined) {
        this.entries.set(key, parsed);
      }
    }
  }

  private now(): number {
    return this.options.now ? this.options.now() : Date.now();
  }

  async begin(requestId: string, fingerprint: string): Promise<RequestBeginResult> {
    if (!requestId) {
      throw new TypeError('requestId must be a non-empty string');
    }
    const currentNow = this.now();
    const retentionMs = this.options.retentionMs ?? 24 * 60 * 60 * 1000;
    const maxEntries = this.options.maxEntries ?? 4096;

    const existing = this.entries.get(requestId);
    if (existing !== undefined) {
      if (existing.createdAt + retentionMs > currentNow) {
        if (existing.fingerprint !== fingerprint) {
          return { kind: 'conflict', reason: 'fingerprint_mismatch' };
        }
        if (existing.status === 'in-flight') {
          return { kind: 'duplicate', status: 'in-flight' };
        }
        if (existing.status === 'completed') {
          return { kind: 'duplicate', status: 'completed', result: existing.result };
        }
        return { kind: 'duplicate', status: 'failed', errorCode: existing.errorCode ?? 'failed' };
      }
    }

    if (this.entries.size >= maxEntries) {
      const expired: string[] = [];
      for (const [id, entry] of this.entries) {
        if (entry.createdAt + retentionMs <= currentNow) {
          expired.push(id);
        }
      }
      if (expired.length > 0) {
        await this.unit.deleteRecords(REQUESTS_TABLE, expired);
        for (const id of expired) this.entries.delete(id);
      } else {
        const oldestKey = this.entries.keys().next().value;
        if (oldestKey !== undefined) {
          await this.unit.deleteRecord(REQUESTS_TABLE, oldestKey);
          this.entries.delete(oldestKey);
        }
      }
    }

    const created: StoredRequestEntry = {
      requestId,
      fingerprint,
      status: 'in-flight',
      createdAt: currentNow,
      updatedAt: currentNow,
    };
    await this.unit.putRecord(REQUESTS_TABLE, requestId, created);
    this.entries.set(requestId, created);
    return { kind: 'admitted' };
  }

  async complete(requestId: string, result: unknown): Promise<void> {
    const existing = this.entries.get(requestId);
    if (existing === undefined) {
      throw new Error(`Cannot complete unknown requestId: ${requestId}`);
    }
    const updated: StoredRequestEntry = {
      ...existing,
      status: 'completed',
      updatedAt: this.now(),
      result,
    };
    await this.unit.putRecord(REQUESTS_TABLE, requestId, updated);
    this.entries.set(requestId, updated);
  }

  async fail(requestId: string, errorCode: string): Promise<void> {
    const existing = this.entries.get(requestId);
    if (existing === undefined) {
      throw new Error(`Cannot fail unknown requestId: ${requestId}`);
    }
    const updated: StoredRequestEntry = {
      ...existing,
      status: 'failed',
      updatedAt: this.now(),
      errorCode,
    };
    await this.unit.putRecord(REQUESTS_TABLE, requestId, updated);
    this.entries.set(requestId, updated);
  }
}

export function defaultReplayPolicyForSideEffect(sideEffect: DurableToolSideEffect): DurableToolReplayPolicy {
  switch (sideEffect) {
    case 'read':
      return 'auto';
    case 'write':
      return 'verify';
    case 'destructive':
    case 'billing':
      return 'never';
  }
}

export interface ToolPolicyDeclaration {
  readonly sideEffect: DurableToolSideEffect;
  readonly replay?: DurableToolReplayPolicy;
}

interface StoredToolCallEntry {
  readonly callId: string;
  readonly toolName: string;
  readonly sideEffect: DurableToolSideEffect;
  readonly replay: DurableToolReplayPolicy;
  readonly status: 'in-flight' | 'completed' | 'failed' | 'reconciled';
  readonly result?: ToolExecutionResult;
  readonly receipt?: JsonValue;
  readonly updatedAt: number;
}

export type ToolReplayEvaluation =
  | { readonly action: 'execute' }
  | { readonly action: 'return_recorded'; readonly result: ToolExecutionResult }
  | { readonly action: 'return_reconciled'; readonly receipt: JsonValue }
  | {
      readonly action: 'block';
      readonly reason: 'requires_reconciliation';
      readonly sideEffect: DurableToolSideEffect;
      readonly replay: DurableToolReplayPolicy;
    };

function parseStoredToolCall(raw: unknown): StoredToolCallEntry | undefined {
  if (!isPlainRecord(raw)) return undefined;
  const callId = Reflect.get(raw, 'callId');
  const toolName = Reflect.get(raw, 'toolName');
  const sideEffect = Reflect.get(raw, 'sideEffect');
  const replay = Reflect.get(raw, 'replay');
  const status = Reflect.get(raw, 'status');
  const updatedAt = Reflect.get(raw, 'updatedAt');
  if (
    typeof callId !== 'string' ||
    callId.length === 0 ||
    typeof toolName !== 'string' ||
    (sideEffect !== 'read' && sideEffect !== 'write' && sideEffect !== 'destructive' && sideEffect !== 'billing') ||
    (replay !== 'auto' && replay !== 'verify' && replay !== 'never') ||
    (status !== 'in-flight' && status !== 'completed' && status !== 'failed' && status !== 'reconciled') ||
    typeof updatedAt !== 'number' ||
    !Number.isSafeInteger(updatedAt)
  ) {
    return undefined;
  }
  const result = Reflect.get(raw, 'result') as ToolExecutionResult | undefined;
  const receipt = Reflect.get(raw, 'receipt') as JsonValue | undefined;
  return {
    callId,
    toolName,
    sideEffect,
    replay,
    status,
    updatedAt,
    ...(result !== undefined ? { result } : {}),
    ...(receipt !== undefined ? { receipt } : {}),
  };
}

/**
 * Tracks tool side-effect declarations and per-`callId` durable execution state.
 * Prevents blind re-execution of interrupted `write`, `destructive`, and `billing` tools.
 */
export class ToolReplayPolicyRegistry {
  private readonly policies = new Map<string, { sideEffect: DurableToolSideEffect; replay: DurableToolReplayPolicy }>();
  private readonly calls = new Map<string, StoredToolCallEntry>();

  constructor(private readonly unit: KvUnit) {}

  loadFromSnapshot(tableRows: Readonly<Record<string, unknown>>): void {
    for (const [key, raw] of Object.entries(tableRows)) {
      const parsed = parseStoredToolCall(raw);
      if (parsed !== undefined) {
        this.calls.set(key, parsed);
      }
    }
  }

  registerToolPolicy(toolName: string, declaration: ToolPolicyDeclaration): void {
    const replay = declaration.replay ?? defaultReplayPolicyForSideEffect(declaration.sideEffect);
    this.policies.set(toolName, { sideEffect: declaration.sideEffect, replay });
  }

  getToolPolicy(toolName: string): { sideEffect: DurableToolSideEffect; replay: DurableToolReplayPolicy } {
    return this.policies.get(toolName) ?? { sideEffect: 'write', replay: 'verify' };
  }

  async prepareExecution(callId: string, toolName: string): Promise<ToolReplayEvaluation> {
    const policy = this.getToolPolicy(toolName);
    const existing = this.calls.get(callId);
    if (existing !== undefined) {
      if (existing.status === 'completed' && existing.result !== undefined) {
        return { action: 'return_recorded', result: existing.result };
      }
      if (existing.status === 'reconciled') {
        return { action: 'return_reconciled', receipt: existing.receipt ?? { reconciled: true } };
      }
      if (existing.status === 'in-flight') {
        if (existing.replay !== 'auto') {
          return {
            action: 'block',
            reason: 'requires_reconciliation',
            sideEffect: existing.sideEffect,
            replay: existing.replay,
          };
        }
      }
    }

    const entry: StoredToolCallEntry = {
      callId,
      toolName,
      sideEffect: policy.sideEffect,
      replay: policy.replay,
      status: 'in-flight',
      updatedAt: Date.now(),
    };
    await this.unit.putRecord(TOOL_CALLS_TABLE, callId, entry);
    this.calls.set(callId, entry);
    return { action: 'execute' };
  }

  async recordResult(callId: string, result: ToolExecutionResult): Promise<void> {
    const existing = this.calls.get(callId);
    if (existing === undefined) return;
    const updated: StoredToolCallEntry = {
      ...existing,
      status: result.isError ? 'failed' : 'completed',
      result,
      updatedAt: Date.now(),
    };
    await this.unit.putRecord(TOOL_CALLS_TABLE, callId, updated);
    this.calls.set(callId, updated);
  }

  async markReconciled(callId: string, receipt: JsonValue): Promise<void> {
    const existing = this.calls.get(callId);
    if (existing === undefined) {
      throw new Error(`Cannot reconcile unknown tool callId: ${callId}`);
    }
    const updated: StoredToolCallEntry = {
      ...existing,
      status: 'reconciled',
      receipt,
      updatedAt: Date.now(),
    };
    await this.unit.putRecord(TOOL_CALLS_TABLE, callId, updated);
    this.calls.set(callId, updated);
  }
}

/** Registry for domain-provided external async operation reconcilers. */
export class ExternalOperationReconcilerRegistry {
  private readonly reconcilers = new Map<string, ExternalOperationReconciler>();

  register(reconciler: ExternalOperationReconciler): () => void {
    this.reconcilers.set(reconciler.kind, reconciler);
    return () => {
      if (this.reconcilers.get(reconciler.kind) === reconciler) {
        this.reconcilers.delete(reconciler.kind);
      }
    };
  }

  async reconcile(kind: string, operationId: string, context?: unknown): Promise<ExternalOperationReconcileResult> {
    const reconciler = this.reconcilers.get(kind);
    if (reconciler === undefined) {
      return { ok: false, status: 'unknown', detail: `no reconciler registered for kind "${kind}"` };
    }
    return reconciler.reconcile(operationId, context);
  }
}

export interface DurablePolicyRuntime {
  readonly requests: RequestIdempotencyStore;
  readonly toolReplay: ToolReplayPolicyRegistry;
  readonly reconcilers: ExternalOperationReconcilerRegistry;
  close(): Promise<void>;
}

/** Open a {@link DurablePolicyRuntime} backed by {@link StorageBackend}. */
export async function openDurablePolicyRuntime(
  backend: StorageBackend,
  config: Partial<DurablePolicyConfig> = {},
): Promise<DurablePolicyRuntime> {
  if (backend.kv === undefined) {
    throw new Error('StorageBackend does not provide kv facet');
  }
  const unitName = config.unitName ?? 'dsh_durable_policy';
  const unit = await backend.kv.open({
    name: unitName,
    version: 1,
    tables: [REQUESTS_TABLE, TOOL_CALLS_TABLE],
    hasGlobal: false,
  });
  const snapshot = await unit.loadAll();
  const requests = new RequestIdempotencyStore(unit, {
    ...(config.defaultRetentionMs !== undefined ? { retentionMs: config.defaultRetentionMs } : {}),
    ...(config.maxRequestIds !== undefined ? { maxEntries: config.maxRequestIds } : {}),
  });
  requests.loadFromSnapshot(snapshot.tables[REQUESTS_TABLE] ?? {});

  const toolReplay = new ToolReplayPolicyRegistry(unit);
  toolReplay.loadFromSnapshot(snapshot.tables[TOOL_CALLS_TABLE] ?? {});

  const reconcilers = new ExternalOperationReconcilerRegistry();
  return {
    requests,
    toolReplay,
    reconcilers,
    close: () => unit.close(),
  };
}

/**
 * Cordis plugin attaching durable tool replay-safety enforcement on `tools/execute`.
 * Expects `runtime` (or `ctx.storageBackend` in future host wiring) to be supplied or attached.
 */
export function applyDurableToolReplayHook(
  ctx: Pick<Context, 'on'>,
  toolReplay: ToolReplayPolicyRegistry,
): () => void {
  return ctx.on('tools/execute', async (exec, next): Promise<ToolExecutionResult> => {
    const callId = exec.callId;
    const toolName = exec.name;
    const verdict = await toolReplay.prepareExecution(callId, toolName);
    if (verdict.action === 'return_recorded') {
      return verdict.result;
    }
    if (verdict.action === 'return_reconciled') {
      return {
        value: verdict.receipt,
        content: [{ type: 'text', text: JSON.stringify(verdict.receipt) }],
        isError: false,
      };
    }
    if (verdict.action === 'block') {
      return {
        content: [
          {
            type: 'text',
            text: `Error: tool "${toolName}" (sideEffect=${verdict.sideEffect}, replay=${verdict.replay}) was interrupted mid-flight and cannot be auto-replayed without reconciliation.`,
          },
        ],
        isError: true,
        error: {
          message: `Tool replay blocked for ${toolName}`,
          info: { name: 'ToolReplayBlockedError', code: TOOL_REPLAY_BLOCKED_CODE },
        },
      };
    }
    const result = await next();
    await toolReplay.recordResult(callId, result);
    return result;
  });
}
