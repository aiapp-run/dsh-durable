import { Service, type Context } from '@deepseek-ai/cordis';
import Schema from '@deepseek-ai/schemastery';
import type { KvUnit, StorageBackend } from '@deepseek-ai/dsh-storage';
import type {} from '@deepseek-ai/dsh-storage';
import type { ToolExecutionResult, ToolExecutionSuccess } from '@deepseek-ai/dsh-tools';
import type {
  DurableToolReplayPolicy,
  DurableToolSideEffect,
  ExternalOperationReconcileResult,
  ExternalOperationReconciler,
} from './contracts.ts';
import { FORBIDDEN_PROTOTYPE_KEYS } from './payload-scan.ts';

type JsonValue = ToolExecutionSuccess['value'];

export const name = 'dsh-durable-policy';
export const TOOL_REPLAY_BLOCKED_CODE = 'TOOL_REPLAY_BLOCKED';

export class UnknownToolCallError extends Error {
  readonly callId: string;

  constructor(callId: string) {
    super(`Cannot reconcile unknown tool callId: ${callId}`);
    this.name = 'UnknownToolCallError';
    this.callId = callId;
  }
}

export interface DurablePolicyConfig {
  readonly backendName: string;
  readonly defaultRetentionMs: number;
  readonly maxRequestIds: number;
  readonly unitName: string;
}

export const Config: Schema<DurablePolicyConfig> = Schema.object({
  backendName: Schema.string().default('durable'),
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

function isJsonValue(value: unknown, seen = new Set<object>()): value is JsonValue {
  if (value === null || typeof value === 'string' || typeof value === 'boolean') return true;
  if (typeof value === 'number') return Number.isFinite(value);
  if (typeof value !== 'object' || seen.has(value)) return false;
  seen.add(value);
  if (Array.isArray(value)) {
    return value.every(item => isJsonValue(item, seen));
  }
  if (!isPlainRecord(value)) return false;
  return Object.getOwnPropertyNames(value).every(key => isJsonValue(Reflect.get(value, key), seen));
}

function parseStoredToolResult(raw: unknown): ToolExecutionResult | undefined {
  if (!isPlainRecord(raw)) return undefined;
  const isError = Reflect.get(raw, 'isError');
  const content = Reflect.get(raw, 'content');
  if (typeof isError !== 'boolean' || !Array.isArray(content)) return undefined;
  if (!isError) {
    const value = Reflect.get(raw, 'value');
    if (!isJsonValue(value)) return undefined;
    return {
      isError: false,
      value,
      content: content as ToolExecutionSuccess['content'],
    };
  }
  const errorObj = Reflect.get(raw, 'error');
  if (!isPlainRecord(errorObj)) return undefined;
  const errorMessage = Reflect.get(errorObj, 'message');
  if (typeof errorMessage !== 'string') return undefined;
  const errorInfo = Reflect.get(errorObj, 'info');
  const errorInfoName = isPlainRecord(errorInfo) ? Reflect.get(errorInfo, 'name') : undefined;
  const errorInfoCode = isPlainRecord(errorInfo) ? Reflect.get(errorInfo, 'code') : undefined;
  const parsedInfo =
    isPlainRecord(errorInfo) &&
    isJsonValue(errorInfo) &&
    typeof errorInfoName === 'string' &&
    typeof errorInfoCode === 'string'
      ? { ...errorInfo, name: errorInfoName, code: errorInfoCode }
      : undefined;
  return {
    isError: true,
    content: content as ToolExecutionSuccess['content'],
    error: {
      message: errorMessage,
      ...(parsedInfo !== undefined ? { info: parsedInfo } : {}),
    },
  };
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
    if (existing !== undefined && existing.createdAt + retentionMs > currentNow) {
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

    const created: StoredRequestEntry = {
      requestId,
      fingerprint,
      status: 'in-flight',
      createdAt: currentNow,
      updatedAt: currentNow,
    };
    // Claim synchronously BEFORE awaiting storage so concurrent begin() calls deduplicate deterministically.
    this.entries.set(requestId, created);

    try {
      if (this.entries.size > maxEntries) {
        const expired: string[] = [];
        for (const [id, entry] of this.entries) {
          if (id !== requestId && entry.createdAt + retentionMs <= currentNow) {
            expired.push(id);
          }
        }
        if (expired.length > 0) {
          await this.unit.deleteRecords(REQUESTS_TABLE, expired);
          for (const id of expired) this.entries.delete(id);
        } else {
          let evictKey: string | undefined;
          for (const [id, entry] of this.entries) {
            if (id !== requestId && entry.status !== 'in-flight') {
              evictKey = id;
              break;
            }
          }
          if (evictKey === undefined) {
            for (const id of this.entries.keys()) {
              if (id !== requestId) {
                evictKey = id;
                break;
              }
            }
          }
          if (evictKey !== undefined) {
            await this.unit.deleteRecord(REQUESTS_TABLE, evictKey);
            this.entries.delete(evictKey);
          }
        }
      }
      await this.unit.putRecord(REQUESTS_TABLE, requestId, created);
      return { kind: 'admitted' };
    } catch (error) {
      if (this.entries.get(requestId) === created) {
        if (existing !== undefined) {
          this.entries.set(requestId, existing);
        } else {
          this.entries.delete(requestId);
        }
      }
      throw error;
    }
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
  readonly sessionId?: string;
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
  const rawSessionId = Reflect.get(raw, 'sessionId');
  const parsedSessionId = typeof rawSessionId === 'string' && rawSessionId.length > 0 ? rawSessionId : undefined;
  const rawResult = Reflect.get(raw, 'result');
  const parsedResult = rawResult !== undefined ? parseStoredToolResult(rawResult) : undefined;
  const rawReceipt = Reflect.get(raw, 'receipt');
  const parsedReceipt = rawReceipt !== undefined && isJsonValue(rawReceipt) ? rawReceipt : undefined;
  return {
    callId,
    ...(parsedSessionId !== undefined ? { sessionId: parsedSessionId } : {}),
    toolName,
    sideEffect,
    replay,
    status,
    updatedAt,
    ...(parsedResult !== undefined ? { result: parsedResult } : {}),
    ...(parsedReceipt !== undefined ? { receipt: parsedReceipt } : {}),
  };
}

/**
 * Tracks tool side-effect declarations and per-`callId` durable execution state.
 * Prevents blind re-execution of interrupted or failed `write`, `destructive`, and `billing` tools.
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

  hasCall(callId: string): boolean {
    return this.calls.has(callId);
  }

  getCallSessionId(callId: string): string | undefined {
    return this.calls.get(callId)?.sessionId;
  }

  async prepareExecution(callId: string, toolName: string, sessionId?: string): Promise<ToolReplayEvaluation> {
    if (!callId) {
      throw new TypeError('callId must be a non-empty string');
    }
    const policy = this.getToolPolicy(toolName);
    const existing = this.calls.get(callId);
    if (existing !== undefined) {
      if (existing.status === 'completed') {
        if (existing.result !== undefined) {
          return { action: 'return_recorded', result: existing.result };
        }
        if (existing.replay !== 'auto') {
          return {
            action: 'block',
            reason: 'requires_reconciliation',
            sideEffect: existing.sideEffect,
            replay: existing.replay,
          };
        }
      }
      if (existing.status === 'reconciled') {
        return { action: 'return_reconciled', receipt: existing.receipt ?? { reconciled: true } };
      }
      if (existing.status === 'in-flight' || existing.status === 'failed') {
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
      ...(sessionId !== undefined && sessionId.length > 0 ? { sessionId } : {}),
      toolName,
      sideEffect: policy.sideEffect,
      replay: policy.replay,
      status: 'in-flight',
      updatedAt: Date.now(),
    };
    // Claim synchronously BEFORE awaiting storage so concurrent prepareExecution calls see in-flight state.
    this.calls.set(callId, entry);
    try {
      await this.unit.putRecord(TOOL_CALLS_TABLE, callId, entry);
      return { action: 'execute' };
    } catch (error) {
      if (this.calls.get(callId) === entry) {
        if (existing !== undefined) {
          this.calls.set(callId, existing);
        } else {
          this.calls.delete(callId);
        }
      }
      throw error;
    }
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
      throw new UnknownToolCallError(callId);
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

  async purgeSession(sessionId: string): Promise<number> {
    const toDelete: string[] = [];
    for (const [callId, entry] of this.calls) {
      if (entry.sessionId === sessionId) {
        toDelete.push(callId);
      }
    }
    if (toDelete.length === 0) return 0;
    await this.unit.deleteRecords(TOOL_CALLS_TABLE, toDelete);
    for (const callId of toDelete) {
      this.calls.delete(callId);
    }
    return toDelete.length;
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
  reconcileToolCall(
    callId: string,
    kind: string,
    operationId: string,
    context?: unknown,
  ): Promise<ExternalOperationReconcileResult>;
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
  const reconcileToolCall = async (
    callId: string,
    kind: string,
    operationId: string,
    context?: unknown,
  ): Promise<ExternalOperationReconcileResult> => {
    if (!toolReplay.hasCall(callId)) {
      throw new UnknownToolCallError(callId);
    }
    const res = await reconcilers.reconcile(kind, operationId, context);
    if (res.ok && res.status === 'completed') {
      const receipt: JsonValue = res.receipt !== undefined && isJsonValue(res.receipt)
        ? res.receipt
        : { reconciled: true, operationId };
      await toolReplay.markReconciled(callId, receipt);
    }
    return res;
  };
  return {
    requests,
    toolReplay,
    reconcilers,
    reconcileToolCall,
    close: () => unit.close(),
  };
}

/**
 * Attach durable tool replay-safety enforcement on Cordis `tools/execute`.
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
            text: `Error: tool "${toolName}" (sideEffect=${verdict.sideEffect}, replay=${verdict.replay}) was interrupted or failed and cannot be auto-replayed without reconciliation.`,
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

declare module '@deepseek-ai/cordis' {
  interface Context {
    durablePolicy: DurablePolicyService;
  }
}

/**
 * YAML-configurable Cordis Service providing `ctx.durablePolicy`
 * (request idempotency, tool replay safety, and external operation reconcilers).
 */
export class DurablePolicyService extends Service {
  static inject = ['storage'];
  static Config: Schema<DurablePolicyConfig> = Config;

  private runtime: DurablePolicyRuntime | undefined;

  constructor(ctx: Context, public readonly config: DurablePolicyConfig) {
    super(ctx, 'durablePolicy');
  }

  private assertRuntime(): DurablePolicyRuntime {
    if (this.runtime === undefined) {
      throw new Error('DurablePolicyService is not initialized');
    }
    return this.runtime;
  }

  get requests(): RequestIdempotencyStore {
    return this.assertRuntime().requests;
  }

  get toolReplay(): ToolReplayPolicyRegistry {
    return this.assertRuntime().toolReplay;
  }

  get reconcilers(): ExternalOperationReconcilerRegistry {
    return this.assertRuntime().reconcilers;
  }

  reconcileToolCall(
    callId: string,
    kind: string,
    operationId: string,
    context?: unknown,
  ): Promise<ExternalOperationReconcileResult> {
    return this.assertRuntime().reconcileToolCall(callId, kind, operationId, context);
  }

  protected async [Service.init](): Promise<void> {
    const backend = this.ctx.storage.backend.get(this.config.backendName);
    const runtime = await openDurablePolicyRuntime(backend, this.config);
    this.runtime = runtime;
    const disposeHook = applyDurableToolReplayHook(this.ctx, runtime.toolReplay);
    this.ctx.effect(() => async () => {
      disposeHook();
      this.runtime = undefined;
      await runtime.close();
    }, 'dsh-durable-policy');
  }
}

export default DurablePolicyService;
