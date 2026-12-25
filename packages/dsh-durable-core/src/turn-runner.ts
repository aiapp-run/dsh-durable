import {
  SessionSeq,
  type SessionEvent,
  type SessionId,
} from '@deepseek-ai/dsh-session';
import {
  SessionAlreadyOwnedError,
  SessionPersistenceNotFoundError,
  type SessionHandle,
  type SessionPersistence,
} from '@deepseek-ai/dsh-session-persistence';
import type { KvUnit, StorageBackend } from '@deepseek-ai/dsh-storage';
import type { ToolExecutionResult } from '@deepseek-ai/dsh-tools';

type JsonValue = Exclude<ToolExecutionResult['value'], undefined>;
import { compactOpenSessionHandle, computeActiveSurfaceSeqs } from './compaction.ts';
import type { DurableToolReplayPolicy, DurableToolSideEffect, DurableWorkingSetStats } from './contracts.ts';
import type { DurablePolicyRuntime, RequestBeginResult } from './durable-policy-plugin.ts';
import type { DurableEntityStore, DurableEntityTx } from './entities.ts';
import type { DurableHarness } from './harness.ts';
import { emitDurableTrace, type DurableObserver } from './observer.ts';
import { FORBIDDEN_PROTOTYPE_KEYS } from './payload-scan.ts';
import type { DurableScheduleClock } from './schedule-clock.ts';
import type { DurableTaskScheduler } from './scheduler.ts';
import { isIndexedDurableStorageBackend } from './storage-backend.ts';
import type {
  DurableToolApprovalLedger,
  ToolApprovalRequest,
} from './tool-approval.ts';

type UserMessageData = SessionEvent<'user/message'>['data'];
type MessageIdType = UserMessageData['id'];
type ToolCallIdType = SessionEvent<'tool/call'>['data']['callId'];

const TURNS_TABLE = 'turns';
const QUEUE_TABLE = 'queue';
const DEFAULT_MAX_STEPS = 16;
const MAX_QUEUE_PER_SESSION = 64;

export class TurnAlreadyActiveError extends Error {
  readonly sessionId: SessionId;

  constructor(sessionId: SessionId) {
    super(`Turn execution is already active for session "${sessionId}"`);
    this.name = 'TurnAlreadyActiveError';
    this.sessionId = sessionId;
  }
}

export class NoResumableTurnError extends Error {
  readonly sessionId: SessionId;

  constructor(sessionId: SessionId) {
    super(`No resumable turn found for session "${sessionId}"`);
    this.name = 'NoResumableTurnError';
    this.sessionId = sessionId;
  }
}

export class TurnStepTimeoutError extends Error {
  readonly timeoutMs: number;

  constructor(timeoutMs: number) {
    super(`Turn step timed out after ${timeoutMs}ms`);
    this.name = 'TurnStepTimeoutError';
    this.timeoutMs = timeoutMs;
  }
}

export class RetryableModelError extends Error {
  readonly code: string;
  readonly status?: number;
  readonly retryAfterMs?: number;

  constructor(
    message: string,
    options: { readonly code?: string; readonly status?: number; readonly retryAfterMs?: number; readonly cause?: unknown } = {},
  ) {
    super(message, options.cause !== undefined ? { cause: options.cause } : undefined);
    this.name = 'RetryableModelError';
    this.code = options.code ?? 'RATE_LIMIT';
    if (options.status !== undefined) this.status = options.status;
    if (options.retryAfterMs !== undefined) this.retryAfterMs = options.retryAfterMs;
  }
}

export interface DurableTurnModelToolCall {
  readonly callId: string;
  readonly name: string;
  readonly arguments: string;
}

export interface DurableTurnModelStepResult {
  readonly text?: string;
  readonly reasoning?: string;
  readonly usage?: SessionEvent<'assistant/message'>['data']['usage'];
  readonly toolCalls?: readonly DurableTurnModelToolCall[];
  readonly provider?: string;
  readonly model?: string;
  readonly stopReason?: 'completed' | 'max-tokens';
}

export interface DurableTurnModelAdapter {
  generateStep(input: {
    readonly sessionId: SessionId;
    readonly turn: number;
    readonly step: number;
    readonly events: readonly SessionEvent[];
    readonly signal?: AbortSignal;
    readonly onDelta?: (delta: { readonly channel: 'text' | 'reasoning'; readonly delta: string }) => void;
  }): Promise<DurableTurnModelStepResult>;
}

export type DurableTurnToolSuspension =
  | { readonly kind: 'sleep'; readonly delayMs: number; readonly payload?: unknown }
  | { readonly kind: 'wait_for_event'; readonly eventKey: string; readonly timeoutMs?: number; readonly taskId?: string };

export type DurableTurnToolExecuteOutcome =
  | (ToolExecutionResult & { readonly applyEntities?: (tx: DurableEntityTx) => void })
  | { readonly suspended: true; readonly suspension: DurableTurnToolSuspension };

export interface DurableTurnToolExecutor {
  execute(input: {
    readonly sessionId: SessionId;
    readonly turn: number;
    readonly step: number;
    readonly callId: string;
    readonly name: string;
    readonly arguments: string;
    readonly signal?: AbortSignal;
  }): Promise<DurableTurnToolExecuteOutcome>;
}

export function isSuspendedToolOutcome(
  outcome: DurableTurnToolExecuteOutcome,
): outcome is { readonly suspended: true; readonly suspension: DurableTurnToolSuspension } {
  return typeof outcome === 'object' && outcome !== null && Reflect.get(outcome, 'suspended') === true;
}

export type DurableTurnApprovalDecider = (
  call: DurableTurnModelToolCall,
  policy: { readonly sideEffect: DurableToolSideEffect; readonly replay: DurableToolReplayPolicy },
) => ToolApprovalRequest | undefined;

export type DurableTurnStatus =
  | 'running'
  | 'awaiting_approval'
  | 'blocked_reconciliation'
  | 'sleeping'
  | 'waiting_for_event'
  | 'retrying'
  | 'completed'
  | 'cancelled'
  | 'failed';

export type DurableQueuedInputMode = 'follow_up' | 'steer';

export interface DurableQueuedInput {
  readonly id: string;
  readonly sessionId: SessionId;
  readonly requestId: string;
  readonly prompt: string;
  readonly mode: DurableQueuedInputMode;
  readonly createdAt: number;
}

export interface DurableTurnPendingApproval {
  readonly approvalId: string;
  readonly callId: string;
  readonly toolName: string;
}

export interface DurableTurnPendingSuspension {
  readonly taskId: string;
  readonly kind: 'sleep' | 'wait_for_event';
  readonly callId: string;
  readonly toolName: string;
  readonly wakeAt: number | null;
  readonly eventKey?: string;
}

export interface DurableTurnState {
  readonly turnId: string;
  readonly requestId: string;
  readonly sessionId: SessionId;
  readonly turn: number;
  readonly step: number;
  readonly status: DurableTurnStatus;
  readonly prompt: string;
  readonly pendingApproval?: DurableTurnPendingApproval;
  readonly pendingSuspension?: DurableTurnPendingSuspension;
  readonly blockedCallId?: string;
  readonly errorCode?: string;
  readonly retryAttempt?: number;
  readonly nextRetryAt?: number;
  readonly pendingRetryTaskId?: string;
  readonly createdAt: number;
  readonly updatedAt: number;
}

interface StoredTurnRecord extends DurableTurnState {
  readonly pendingApprovalToken?: string;
  readonly pendingArguments?: string;
}

export interface DurableTurnSubmitInput {
  readonly sessionId: SessionId;
  readonly requestId: string;
  readonly prompt: string;
  readonly fingerprint?: string;
  readonly signal?: AbortSignal;
}

export type DurableTurnRunOutcome =
  | { readonly status: 'completed'; readonly state: DurableTurnState }
  | { readonly status: 'cancelled'; readonly state: DurableTurnState }
  | { readonly status: 'awaiting_approval'; readonly state: DurableTurnState; readonly approvalId: string }
  | { readonly status: 'blocked_reconciliation'; readonly state: DurableTurnState; readonly callId: string }
  | { readonly status: 'sleeping'; readonly state: DurableTurnState; readonly taskId: string }
  | { readonly status: 'waiting_for_event'; readonly state: DurableTurnState; readonly taskId: string; readonly eventKey: string }
  | {
      readonly status: 'retrying';
      readonly state: DurableTurnState;
      readonly taskId: string;
      readonly retryAttempt: number;
      readonly retryAt: number;
    }
  | { readonly status: 'duplicate'; readonly duplicate: Exclude<RequestBeginResult, { kind: 'admitted' }> };

export interface DurableTurnRetryPolicy {
  readonly maxRetries: number;
  readonly initialDelayMs: number;
  readonly maxDelayMs: number;
  readonly backoffFactor?: number;
}

export interface DurableTurnAutoCompactConfig {
  readonly maxSurfaceEvents?: number;
  readonly maxSurfaceChars?: number;
  readonly keepRecent?: number;
  readonly summarize: (events: readonly SessionEvent[]) => Promise<string> | string;
}

export interface DurableTurnRunnerOptions {
  readonly backend: StorageBackend;
  readonly sessionPersistence: SessionPersistence;
  readonly durableHarness: DurableHarness;
  readonly policy: Pick<DurablePolicyRuntime, 'requests' | 'toolReplay' | 'reconcilers' | 'reconcileToolCall'>;
  readonly approvals: DurableToolApprovalLedger;
  readonly entityStore?: DurableEntityStore;
  readonly model: DurableTurnModelAdapter;
  readonly tools: DurableTurnToolExecutor;
  readonly requireApproval?: DurableTurnApprovalDecider;
  readonly clock?: DurableScheduleClock;
  readonly scheduler?: Pick<
    DurableTaskScheduler,
    'scheduleResumeTurn' | 'scheduleSleep' | 'waitForEvent' | 'getTask' | 'cancelTask'
  >;
  readonly observer?: DurableObserver;
  readonly retryPolicy?: DurableTurnRetryPolicy;
  readonly autoCompact?: DurableTurnAutoCompactConfig;
  readonly maxSteps?: number;
  readonly stepTimeoutMs?: number;
  readonly retentionMs?: number;
  readonly maxHistoryRecords?: number;
  readonly unitName?: string;
  readonly now?: () => number;
}

export interface DurableTurnRunner {
  open(): Promise<void>;
  submitTurn(input: DurableTurnSubmitInput): Promise<DurableTurnRunOutcome>;
  resumeTurn(sessionId: SessionId, options?: { readonly signal?: AbortSignal }): Promise<DurableTurnRunOutcome>;
  cancelTurn(sessionId: SessionId, reason?: string): Promise<{ readonly cancelled: boolean; readonly state?: DurableTurnState }>;
  enqueueInput(input: {
    readonly sessionId: SessionId;
    readonly requestId: string;
    readonly prompt: string;
    readonly mode?: DurableQueuedInputMode;
  }): Promise<DurableQueuedInput>;
  listQueue(sessionId: SessionId): readonly DurableQueuedInput[];
  scheduleResume(sessionId: SessionId, delayMs?: number): () => void;
  pruneHistory(): Promise<number>;
  purgeSession(sessionId: SessionId): Promise<void>;
  getTurnState(sessionId: SessionId): DurableTurnState | undefined;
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

function isTurnStatus(value: unknown): value is DurableTurnStatus {
  return (
    value === 'running' ||
    value === 'awaiting_approval' ||
    value === 'blocked_reconciliation' ||
    value === 'sleeping' ||
    value === 'waiting_for_event' ||
    value === 'retrying' ||
    value === 'completed' ||
    value === 'cancelled' ||
    value === 'failed'
  );
}

function parseQueuedInput(raw: unknown): DurableQueuedInput | undefined {
  if (!isPlainRecord(raw)) return undefined;
  const id = Reflect.get(raw, 'id');
  const sessionId = Reflect.get(raw, 'sessionId');
  const requestId = Reflect.get(raw, 'requestId');
  const prompt = Reflect.get(raw, 'prompt');
  const mode = Reflect.get(raw, 'mode');
  const createdAt = Reflect.get(raw, 'createdAt');
  if (
    typeof id !== 'string' ||
    id.length === 0 ||
    typeof sessionId !== 'string' ||
    sessionId.length === 0 ||
    typeof requestId !== 'string' ||
    requestId.length === 0 ||
    typeof prompt !== 'string' ||
    prompt.length === 0 ||
    (mode !== 'follow_up' && mode !== 'steer') ||
    typeof createdAt !== 'number' ||
    !Number.isSafeInteger(createdAt)
  ) {
    return undefined;
  }
  return {
    id,
    sessionId: sessionId as SessionId,
    requestId,
    prompt,
    mode,
    createdAt,
  };
}

interface AbortControllerHandle {
  readonly signal?: AbortSignal;
  abort(reason?: unknown): void;
  dispose(): void;
}

function createChainedAbortController(parentSignal?: AbortSignal): AbortControllerHandle {
  const ctor: unknown = Reflect.get(globalThis, 'AbortController');
  if (typeof ctor !== 'function') {
    return {
      ...(parentSignal !== undefined ? { signal: parentSignal } : {}),
      abort() {},
      dispose() {},
    };
  }
  const instance: unknown = Reflect.construct(ctor, []);
  const signal = Reflect.get(instance as object, 'signal') as AbortSignal;
  const abortFn = Reflect.get(instance as object, 'abort') as (reason?: unknown) => void;
  const onParentAbort = (): void => {
    abortFn.call(instance, parentSignal?.reason);
  };
  if (parentSignal !== undefined) {
    if (parentSignal.aborted) {
      abortFn.call(instance, parentSignal.reason);
    } else {
      parentSignal.addEventListener('abort', onParentAbort, { once: true });
    }
  }
  return {
    signal,
    abort(reason?: unknown) {
      abortFn.call(instance, reason);
    },
    dispose() {
      parentSignal?.removeEventListener('abort', onParentAbort);
    },
  };
}

function tryUnrefTimer(timer: unknown): void {
  if (typeof timer === 'object' && timer !== null) {
    const unref: unknown = Reflect.get(timer, 'unref');
    if (typeof unref === 'function') {
      Reflect.apply(unref, timer, []);
    }
  }
}

async function runWithStepTimeout<T>(
  timeoutMs: number | undefined,
  parentSignal: AbortSignal | undefined,
  fn: (stepSignal: AbortSignal | undefined) => Promise<T>,
): Promise<T> {
  if (timeoutMs === undefined) {
    return fn(parentSignal);
  }
  const handle = createChainedAbortController(parentSignal);
  let timer: ReturnType<typeof setTimeout> | undefined;
  const timeoutPromise = new Promise<never>((_resolve, reject) => {
    timer = setTimeout(() => {
      const timeoutErr = new TurnStepTimeoutError(timeoutMs);
      handle.abort(timeoutErr);
      reject(timeoutErr);
    }, timeoutMs);
    tryUnrefTimer(timer);
  });
  try {
    const workPromise = fn(handle.signal);
    workPromise.catch(() => undefined);
    return await Promise.race([workPromise, timeoutPromise]);
  } finally {
    if (timer !== undefined) {
      clearTimeout(timer);
      timer = undefined;
    }
    handle.dispose();
  }
}

function parseStoredTurnRecord(raw: unknown): StoredTurnRecord | undefined {
  if (!isPlainRecord(raw)) return undefined;
  const turnId = Reflect.get(raw, 'turnId');
  const requestId = Reflect.get(raw, 'requestId');
  const sessionId = Reflect.get(raw, 'sessionId');
  const turn = Reflect.get(raw, 'turn');
  const step = Reflect.get(raw, 'step');
  const status = Reflect.get(raw, 'status');
  const prompt = Reflect.get(raw, 'prompt');
  const createdAt = Reflect.get(raw, 'createdAt');
  const updatedAt = Reflect.get(raw, 'updatedAt');
  if (
    typeof turnId !== 'string' ||
    turnId.length === 0 ||
    typeof requestId !== 'string' ||
    requestId.length === 0 ||
    typeof sessionId !== 'string' ||
    sessionId.length === 0 ||
    typeof turn !== 'number' ||
    !Number.isSafeInteger(turn) ||
    turn < 1 ||
    typeof step !== 'number' ||
    !Number.isSafeInteger(step) ||
    step < 1 ||
    !isTurnStatus(status) ||
    typeof prompt !== 'string' ||
    typeof createdAt !== 'number' ||
    !Number.isSafeInteger(createdAt) ||
    typeof updatedAt !== 'number' ||
    !Number.isSafeInteger(updatedAt)
  ) {
    return undefined;
  }
  const pendingApprovalRaw = Reflect.get(raw, 'pendingApproval');
  let pendingApproval: DurableTurnPendingApproval | undefined;
  if (pendingApprovalRaw !== undefined) {
    if (!isPlainRecord(pendingApprovalRaw)) return undefined;
    const approvalId = Reflect.get(pendingApprovalRaw, 'approvalId');
    const callId = Reflect.get(pendingApprovalRaw, 'callId');
    const toolName = Reflect.get(pendingApprovalRaw, 'toolName');
    if (
      typeof approvalId !== 'string' ||
      approvalId.length === 0 ||
      typeof callId !== 'string' ||
      callId.length === 0 ||
      typeof toolName !== 'string' ||
      toolName.length === 0
    ) {
      return undefined;
    }
    pendingApproval = { approvalId, callId, toolName };
  }
  const pendingSuspensionRaw = Reflect.get(raw, 'pendingSuspension');
  let pendingSuspension: DurableTurnPendingSuspension | undefined;
  if (pendingSuspensionRaw !== undefined) {
    if (!isPlainRecord(pendingSuspensionRaw)) return undefined;
    const taskId = Reflect.get(pendingSuspensionRaw, 'taskId');
    const kind = Reflect.get(pendingSuspensionRaw, 'kind');
    const callId = Reflect.get(pendingSuspensionRaw, 'callId');
    const toolName = Reflect.get(pendingSuspensionRaw, 'toolName');
    const wakeAt = Reflect.get(pendingSuspensionRaw, 'wakeAt');
    const eventKey = Reflect.get(pendingSuspensionRaw, 'eventKey');
    if (
      typeof taskId !== 'string' ||
      taskId.length === 0 ||
      (kind !== 'sleep' && kind !== 'wait_for_event') ||
      typeof callId !== 'string' ||
      callId.length === 0 ||
      typeof toolName !== 'string' ||
      toolName.length === 0 ||
      (wakeAt !== null && (typeof wakeAt !== 'number' || !Number.isSafeInteger(wakeAt) || wakeAt < 0))
    ) {
      return undefined;
    }
    pendingSuspension = {
      taskId,
      kind,
      callId,
      toolName,
      wakeAt,
      ...(typeof eventKey === 'string' && eventKey.length > 0 ? { eventKey } : {}),
    };
  }
  const pendingApprovalToken = Reflect.get(raw, 'pendingApprovalToken');
  const pendingArguments = Reflect.get(raw, 'pendingArguments');
  const blockedCallId = Reflect.get(raw, 'blockedCallId');
  const errorCode = Reflect.get(raw, 'errorCode');
  const retryAttempt = Reflect.get(raw, 'retryAttempt');
  const nextRetryAt = Reflect.get(raw, 'nextRetryAt');
  const pendingRetryTaskId = Reflect.get(raw, 'pendingRetryTaskId');
  return {
    turnId,
    requestId,
    sessionId: sessionId as SessionId,
    turn,
    step,
    status,
    prompt,
    createdAt,
    updatedAt,
    ...(pendingApproval !== undefined ? { pendingApproval } : {}),
    ...(pendingSuspension !== undefined ? { pendingSuspension } : {}),
    ...(typeof pendingApprovalToken === 'string' ? { pendingApprovalToken } : {}),
    ...(typeof pendingArguments === 'string' ? { pendingArguments } : {}),
    ...(typeof blockedCallId === 'string' ? { blockedCallId } : {}),
    ...(typeof errorCode === 'string' ? { errorCode } : {}),
    ...(typeof retryAttempt === 'number' && Number.isSafeInteger(retryAttempt) && retryAttempt >= 0 ? { retryAttempt } : {}),
    ...(typeof nextRetryAt === 'number' && Number.isSafeInteger(nextRetryAt) && nextRetryAt >= 0 ? { nextRetryAt } : {}),
    ...(typeof pendingRetryTaskId === 'string' && pendingRetryTaskId.length > 0 ? { pendingRetryTaskId } : {}),
  };
}

function redactTurnState(record: StoredTurnRecord): DurableTurnState {
  return {
    turnId: record.turnId,
    requestId: record.requestId,
    sessionId: record.sessionId,
    turn: record.turn,
    step: record.step,
    status: record.status,
    prompt: record.prompt,
    ...(record.pendingApproval !== undefined ? { pendingApproval: record.pendingApproval } : {}),
    ...(record.pendingSuspension !== undefined ? { pendingSuspension: record.pendingSuspension } : {}),
    ...(record.blockedCallId !== undefined ? { blockedCallId: record.blockedCallId } : {}),
    ...(record.errorCode !== undefined ? { errorCode: record.errorCode } : {}),
    ...(record.retryAttempt !== undefined ? { retryAttempt: record.retryAttempt } : {}),
    ...(record.nextRetryAt !== undefined ? { nextRetryAt: record.nextRetryAt } : {}),
    ...(record.pendingRetryTaskId !== undefined ? { pendingRetryTaskId: record.pendingRetryTaskId } : {}),
    createdAt: record.createdAt,
    updatedAt: record.updatedAt,
  };
}

function estimateContentChars(content: unknown): number {
  if (!Array.isArray(content)) return 0;
  let total = 0;
  for (const block of content) {
    if (typeof block !== 'object' || block === null) continue;
    const text = Reflect.get(block, 'text');
    if (typeof text === 'string') total += text.length;
    const args = Reflect.get(block, 'arguments');
    if (typeof args === 'string') total += args.length;
    const name = Reflect.get(block, 'name');
    if (typeof name === 'string') total += name.length;
  }
  return total;
}

function estimateEventContentChars(event: SessionEvent): number {
  switch (event.type) {
    case 'user/message':
      return estimateContentChars(event.data.content);
    case 'assistant/message':
    case 'tool/result':
    case 'system/message':
    case 'developer/message':
      return estimateContentChars(event.data.message.content);
    default:
      return 0;
  }
}

const RETRYABLE_FAILURE_CODES = new Set([
  'RATE_LIMIT',
  'SERVER',
  'TIMEOUT',
  'TRANSPORT',
  'STREAM_CLOSED',
  'EMPTY_RESPONSE',
  'QUOTA',
]);

export function isRetryableModelError(
  error: unknown,
): { readonly code: string; readonly retryAfterMs?: number } | undefined {
  if (error instanceof RetryableModelError) {
    return {
      code: error.code,
      ...(error.retryAfterMs !== undefined ? { retryAfterMs: error.retryAfterMs } : {}),
    };
  }
  if (typeof error !== 'object' || error === null) return undefined;
  const code = Reflect.get(error, 'code');
  const status = Reflect.get(error, 'status');
  const retryAfterMs = Reflect.get(error, 'providerRetryAfterMs') ?? Reflect.get(error, 'retryAfterMs');
  const safeRetryAfter =
    typeof retryAfterMs === 'number' && Number.isFinite(retryAfterMs) && retryAfterMs >= 0
      ? Math.trunc(retryAfterMs)
      : undefined;
  if (typeof status === 'number' && (status === 429 || (status >= 500 && status < 600))) {
    return {
      code: typeof code === 'string' && code.length > 0 ? code : `HTTP_${status}`,
      ...(safeRetryAfter !== undefined ? { retryAfterMs: safeRetryAfter } : {}),
    };
  }
  if (typeof code === 'string' && RETRYABLE_FAILURE_CODES.has(code)) {
    return {
      code,
      ...(safeRetryAfter !== undefined ? { retryAfterMs: safeRetryAfter } : {}),
    };
  }
  return undefined;
}

function toJsonValue(value: unknown): JsonValue {
  if (value === null || typeof value === 'boolean' || typeof value === 'string') {
    return value;
  }
  if (typeof value === 'number') {
    return Number.isFinite(value) ? value : null;
  }
  if (Array.isArray(value)) {
    return value.map(item => toJsonValue(item));
  }
  if (typeof value === 'object') {
    const out: { [key: string]: JsonValue } = {};
    for (const key of Object.keys(value)) {
      if (!FORBIDDEN_PROTOTYPE_KEYS.has(key)) {
        const prop = Reflect.get(value, key);
        if (prop !== undefined && typeof prop !== 'function' && typeof prop !== 'symbol') {
          out[key] = toJsonValue(prop);
        }
      }
    }
    return out;
  }
  return null;
}

function makeMessageId(): MessageIdType {
  return crypto.randomUUID() as MessageIdType;
}

function buildToolResultEvent(
  seq: number,
  time: number,
  turn: number,
  step: number,
  callId: string,
  result: ToolExecutionResult,
): SessionEvent<'tool/result'> {
  const brandedCallId = callId as ToolCallIdType;
  return {
    type: 'tool/result',
    seq: SessionSeq(seq),
    time,
    surfaceOp: 'append',
    data: {
      turn,
      step,
      message: {
        id: makeMessageId(),
        role: 'tool',
        toolCallId: brandedCallId,
        content: [...result.content],
        source: { kind: 'tool', callId: brandedCallId },
        ...(result.isError ? { isError: true } : {}),
      },
      ...(result.isError
        ? {
            error: {
              name: result.error.info?.name ?? 'ToolExecutionError',
              code: result.error.info?.code ?? 'TOOL_EXECUTION_FAILED',
              reason: result.error.message,
            },
          }
        : {}),
    },
  };
}

function analyzeOpenLog(events: readonly SessionEvent[]): {
  readonly highestTurn: number;
  readonly openTurn: number | null;
  readonly openStep: number | null;
  readonly hasAssistantInOpenStep: boolean;
  readonly unansweredCalls: readonly DurableTurnModelToolCall[];
} {
  let highestTurn = 0;
  let openTurn: number | null = null;
  let openStep: number | null = null;
  let hasAssistantInOpenStep = false;
  const openStepCalls: DurableTurnModelToolCall[] = [];
  const answeredCallIds = new Set<string>();

  for (const event of events) {
    switch (event.type) {
      case 'turn/start':
        if (event.data.turn > highestTurn) highestTurn = event.data.turn;
        openTurn = event.data.turn;
        openStep = null;
        hasAssistantInOpenStep = false;
        openStepCalls.length = 0;
        answeredCallIds.clear();
        break;
      case 'turn/end':
        openTurn = null;
        openStep = null;
        hasAssistantInOpenStep = false;
        openStepCalls.length = 0;
        answeredCallIds.clear();
        break;
      case 'step/start':
        openStep = event.data.step;
        hasAssistantInOpenStep = false;
        openStepCalls.length = 0;
        answeredCallIds.clear();
        break;
      case 'step/end':
        openStep = null;
        hasAssistantInOpenStep = false;
        openStepCalls.length = 0;
        answeredCallIds.clear();
        break;
      case 'assistant/message':
        if (openStep !== null && event.data.step === openStep) {
          hasAssistantInOpenStep = true;
        }
        break;
      case 'tool/call':
        if (openStep !== null && event.data.step === openStep) {
          openStepCalls.push({
            callId: event.data.callId,
            name: event.data.name,
            arguments: event.data.arguments,
          });
        }
        break;
      case 'tool/result':
        answeredCallIds.add(event.data.message.toolCallId);
        break;
      default:
        break;
    }
  }

  return {
    highestTurn,
    openTurn,
    openStep,
    hasAssistantInOpenStep,
    unansweredCalls: openStepCalls.filter(call => !answeredCallIds.has(call.callId)),
  };
}

/**
 * Create a runtime-agnostic `DurableTurnRunner` coordinating idempotent turn
 * submission, streaming event persistence, tool replay & approval pauses, and
 * crash/hibernation resumption.
 */
export function createDurableTurnRunner(options: DurableTurnRunnerOptions): DurableTurnRunner {
  const maxSteps = options.maxSteps ?? DEFAULT_MAX_STEPS;
  if (!Number.isSafeInteger(maxSteps) || maxSteps < 1) {
    throw new RangeError(`maxSteps must be a positive safe integer, got ${String(maxSteps)}`);
  }
  const stepTimeoutMs = options.stepTimeoutMs;
  if (stepTimeoutMs !== undefined && (!Number.isSafeInteger(stepTimeoutMs) || stepTimeoutMs < 1)) {
    throw new RangeError(`stepTimeoutMs must be a positive safe integer, got ${String(stepTimeoutMs)}`);
  }
  const retentionMs = options.retentionMs;
  const maxHistoryRecords = options.maxHistoryRecords;
  if (retentionMs !== undefined && (!Number.isSafeInteger(retentionMs) || retentionMs < 1)) {
    throw new RangeError(`retentionMs must be a positive safe integer, got ${String(retentionMs)}`);
  }
  if (maxHistoryRecords !== undefined && (!Number.isSafeInteger(maxHistoryRecords) || maxHistoryRecords < 0)) {
    throw new RangeError(`maxHistoryRecords must be a non-negative safe integer, got ${String(maxHistoryRecords)}`);
  }
  if (options.autoCompact !== undefined) {
    const { maxSurfaceEvents, maxSurfaceChars } = options.autoCompact;
    if (maxSurfaceEvents === undefined && maxSurfaceChars === undefined) {
      throw new RangeError('autoCompact requires maxSurfaceEvents or maxSurfaceChars');
    }
    if (maxSurfaceEvents !== undefined && (!Number.isSafeInteger(maxSurfaceEvents) || maxSurfaceEvents < 1)) {
      throw new RangeError(`autoCompact.maxSurfaceEvents must be a positive safe integer, got ${String(maxSurfaceEvents)}`);
    }
    if (maxSurfaceChars !== undefined && (!Number.isSafeInteger(maxSurfaceChars) || maxSurfaceChars < 1)) {
      throw new RangeError(`autoCompact.maxSurfaceChars must be a positive safe integer, got ${String(maxSurfaceChars)}`);
    }
  }
  const unitName = options.unitName ?? 'dsh_durable_turns';
  const now = options.now ?? (() => Date.now());

  let unit: KvUnit | undefined;
  let opening: Promise<void> | undefined;
  let closed = false;
  let queueTail: Promise<unknown> = Promise.resolve();
  const records = new Map<SessionId, StoredTurnRecord>();
  const queuedBySession = new Map<SessionId, DurableQueuedInput[]>();
  const activeSessions = new Set<SessionId>();
  const purgingSessions = new Set<SessionId>();
  const activeSettlements = new Map<SessionId, Promise<void>>();
  const activeCancels = new Map<
    SessionId,
    {
      cancel(reason: string): void;
      isCancelled(): boolean;
    }
  >();
  const scheduledTimers = new Set<() => void>();

  const exclusiveQueue = <T>(operation: () => Promise<T>): Promise<T> => {
    const result = queueTail.then(operation);
    queueTail = result.catch(() => {});
    return result;
  };

  const getSessionQueue = (sessionId: SessionId): DurableQueuedInput[] => {
    let list = queuedBySession.get(sessionId);
    if (!list) {
      list = [];
      queuedBySession.set(sessionId, list);
    }
    return list;
  };

  const popQueueItems = (
    sessionId: SessionId,
    mode: DurableQueuedInputMode,
    maxCount: number,
  ): Promise<DurableQueuedInput[]> =>
    exclusiveQueue(async () => {
      const kv = assertOpen();
      const list = queuedBySession.get(sessionId);
      if (!list || list.length === 0) return [];
      const popped: DurableQueuedInput[] = [];
      const remaining: DurableQueuedInput[] = [];
      for (const item of list) {
        if (item.mode === mode && popped.length < maxCount) {
          popped.push(item);
        } else {
          remaining.push(item);
        }
      }
      if (popped.length === 0) return [];
      if (remaining.length === 0) {
        queuedBySession.delete(sessionId);
      } else {
        queuedBySession.set(sessionId, remaining);
      }
      await kv.deleteRecords(
        QUEUE_TABLE,
        popped.map(item => item.id),
      );
      return popped;
    });

  const assertOpen = (): KvUnit => {
    if (closed || unit === undefined) {
      throw new Error('DurableTurnRunner is not open');
    }
    return unit;
  };

  const indexedBackend = isIndexedDurableStorageBackend(options.backend) ? options.backend : undefined;
  let coldBootMode: 'indexed-active' | 'full-scan' | undefined;
  let coldBootLoadedRows: number | undefined;

  const isTerminalTurnStatus = (status: DurableTurnStatus): boolean =>
    status === 'completed' || status === 'failed' || status === 'cancelled';

  const readStoredRecord = (sessionId: SessionId): StoredTurnRecord | undefined => {
    const active = records.get(sessionId);
    if (active !== undefined) return active;
    if (indexedBackend === undefined) return undefined;
    const raw = indexedBackend.getRecord(unitName, TURNS_TABLE, sessionId);
    return raw !== undefined ? parseStoredTurnRecord(raw) : undefined;
  };

  const saveRecord = async (record: StoredTurnRecord): Promise<StoredTurnRecord> => {
    const kv = assertOpen();
    const terminal = isTerminalTurnStatus(record.status);
    if (!terminal) {
      indexedBackend?.setRecordActive(unitName, TURNS_TABLE, record.sessionId, true);
    }
    await kv.putRecord(TURNS_TABLE, record.sessionId, record);
    if (terminal) {
      indexedBackend?.setRecordActive(unitName, TURNS_TABLE, record.sessionId, false);
    }
    if (indexedBackend !== undefined && terminal) {
      records.delete(record.sessionId);
    } else {
      records.set(record.sessionId, record);
    }
    return record;
  };

  const pruneHistoryLocked = async (kv: KvUnit): Promise<number> => {
    if (retentionMs === undefined && maxHistoryRecords === undefined) return 0;
    if (
      indexedBackend !== undefined &&
      retentionMs === undefined &&
      maxHistoryRecords !== undefined &&
      indexedBackend.countRecords(unitName, TURNS_TABLE) - records.size <= maxHistoryRecords
    ) {
      return 0;
    }
    const cutoff = retentionMs !== undefined ? now() - retentionMs : undefined;
    const toDelete = new Set<SessionId>();
    const retainedTerminal: StoredTurnRecord[] = [];
    const candidates: StoredTurnRecord[] = [];
    if (indexedBackend !== undefined) {
      for (const raw of Object.values(indexedBackend.listRecords(unitName, TURNS_TABLE))) {
        const parsed = parseStoredTurnRecord(raw);
        if (parsed !== undefined) candidates.push(parsed);
      }
    } else {
      candidates.push(...records.values());
    }

    for (const record of candidates) {
      if (record.status !== 'completed' && record.status !== 'cancelled' && record.status !== 'failed') continue;
      if (activeSessions.has(record.sessionId)) continue;
      if ((queuedBySession.get(record.sessionId)?.length ?? 0) > 0) continue;
      if (cutoff !== undefined && record.updatedAt <= cutoff) {
        toDelete.add(record.sessionId);
      } else {
        retainedTerminal.push(record);
      }
    }

    if (maxHistoryRecords !== undefined && retainedTerminal.length > maxHistoryRecords) {
      retainedTerminal.sort((a, b) => a.updatedAt - b.updatedAt || a.createdAt - b.createdAt);
      const excess = retainedTerminal.length - maxHistoryRecords;
      for (let i = 0; i < excess; i += 1) {
        toDelete.add(retainedTerminal[i]!.sessionId);
      }
    }

    if (toDelete.size === 0) return 0;
    const ids = [...toDelete];
    await kv.deleteRecords(TURNS_TABLE, ids);
    for (const id of ids) {
      records.delete(id);
    }
    return ids.length;
  };

  const appendAndFlush = async (handle: SessionHandle, batch: readonly SessionEvent[]): Promise<void> => {
    if (batch.length === 0) return;
    await options.durableHarness.events.appendAndPublish(handle, batch);
    await handle.flush();
  };

  const executeToolCallsInStep = async (
    handle: SessionHandle,
    sessionId: SessionId,
    record: StoredTurnRecord,
    calls: readonly DurableTurnModelToolCall[],
    seqRef: { value: number },
    signal: AbortSignal | undefined,
    approvedCallIds?: ReadonlySet<string>,
  ): Promise<
    | { readonly kind: 'done'; readonly record: StoredTurnRecord }
    | { readonly kind: 'paused'; readonly outcome: DurableTurnRunOutcome }
  > => {
    let current = record;
    for (const call of calls) {
      signal?.throwIfAborted();
      if (!approvedCallIds?.has(call.callId) && !options.policy.toolReplay.hasCall(call.callId) && options.requireApproval !== undefined) {
        const approvalReq = options.requireApproval(call, options.policy.toolReplay.getToolPolicy(call.name));
        if (approvalReq !== undefined) {
          const grant = await options.approvals.issue({
            ...approvalReq,
            sessionId: approvalReq.sessionId ?? sessionId,
          });
          current = await saveRecord({
            ...current,
            status: 'awaiting_approval',
            pendingApproval: {
              approvalId: grant.id,
              callId: call.callId,
              toolName: call.name,
            },
            pendingApprovalToken: grant.token,
            pendingArguments: call.arguments,
            blockedCallId: undefined,
            updatedAt: now(),
          });
          emitDurableTrace(options.observer, {
            kind: 'tool_blocked',
            sessionId,
            turn: current.turn,
            step: current.step,
            callId: call.callId,
            toolName: call.name,
            reason: 'approval',
            approvalId: grant.id,
            time: current.updatedAt,
          });
          emitDurableTrace(options.observer, {
            kind: 'turn_end',
            sessionId,
            turnId: current.turnId,
            turn: current.turn,
            status: 'awaiting_approval',
            durationMs: Math.max(0, current.updatedAt - current.createdAt),
            time: current.updatedAt,
          });
          return {
            kind: 'paused',
            outcome: {
              status: 'awaiting_approval',
              state: redactTurnState(current),
              approvalId: grant.id,
            },
          };
        }
      }

      const verdict = await options.policy.toolReplay.prepareExecution(call.callId, call.name, sessionId);
      if (verdict.action === 'return_recorded') {
        const replayedAt = now();
        const ev = buildToolResultEvent(seqRef.value++, replayedAt, current.turn, current.step, call.callId, verdict.result);
        await appendAndFlush(handle, [ev]);
        emitDurableTrace(options.observer, {
          kind: 'tool_execute',
          sessionId,
          turn: current.turn,
          step: current.step,
          callId: call.callId,
          toolName: call.name,
          durationMs: 0,
          isError: verdict.result.isError,
          source: 'replayed',
          time: replayedAt,
        });
        continue;
      }
      if (verdict.action === 'return_reconciled') {
        const reconciledAt = now();
        const result: ToolExecutionResult = {
          value: verdict.receipt,
          content: [{ type: 'text', text: JSON.stringify(verdict.receipt) }],
          isError: false,
        };
        const ev = buildToolResultEvent(seqRef.value++, reconciledAt, current.turn, current.step, call.callId, result);
        await appendAndFlush(handle, [ev]);
        emitDurableTrace(options.observer, {
          kind: 'tool_execute',
          sessionId,
          turn: current.turn,
          step: current.step,
          callId: call.callId,
          toolName: call.name,
          durationMs: 0,
          isError: false,
          source: 'reconciled',
          time: reconciledAt,
        });
        continue;
      }
      if (verdict.action === 'block') {
        current = await saveRecord({
          ...current,
          status: 'blocked_reconciliation',
          blockedCallId: call.callId,
          updatedAt: now(),
        });
        emitDurableTrace(options.observer, {
          kind: 'tool_blocked',
          sessionId,
          turn: current.turn,
          step: current.step,
          callId: call.callId,
          toolName: call.name,
          reason: 'reconciliation',
          time: current.updatedAt,
        });
        emitDurableTrace(options.observer, {
          kind: 'turn_end',
          sessionId,
          turnId: current.turnId,
          turn: current.turn,
          status: 'blocked_reconciliation',
          durationMs: Math.max(0, current.updatedAt - current.createdAt),
          time: current.updatedAt,
        });
        return {
          kind: 'paused',
          outcome: {
            status: 'blocked_reconciliation',
            state: redactTurnState(current),
            callId: call.callId,
          },
        };
      }

      const toolStart = now();
      const execOutcome = await runWithStepTimeout(stepTimeoutMs, signal, stepSignal =>
        options.tools.execute({
          sessionId,
          turn: current.turn,
          step: current.step,
          callId: call.callId,
          name: call.name,
          arguments: call.arguments,
          ...(stepSignal !== undefined ? { signal: stepSignal } : {}),
        }),
      );
      if (isSuspendedToolOutcome(execOutcome)) {
        if (options.scheduler === undefined) {
          throw new Error('Tool suspension requires DurableTurnRunnerOptions.scheduler');
        }
        const susp = execOutcome.suspension;
        const existingTask =
          susp.kind === 'wait_for_event' && susp.taskId !== undefined
            ? options.scheduler.getTask(susp.taskId)
            : undefined;
        if (
          existingTask !== undefined &&
          (existingTask.status === 'resolved' || existingTask.status === 'timed_out')
        ) {
          const wakePayload: { [key: string]: JsonValue } = {
            kind: existingTask.kind,
            status: existingTask.status,
            timedOut: existingTask.status === 'timed_out',
            ...(existingTask.eventKey !== undefined ? { eventKey: existingTask.eventKey } : {}),
            ...(existingTask.payload !== undefined ? { payload: toJsonValue(existingTask.payload) } : {}),
          };
          const wakeResult: ToolExecutionResult = {
            isError: false,
            value: wakePayload,
            content: [{ type: 'text', text: JSON.stringify(wakePayload) }],
          };
          const completedAt = now();
          await options.policy.toolReplay.recordResult(call.callId, wakeResult).catch(() => undefined);
          await appendAndFlush(handle, [
            buildToolResultEvent(seqRef.value++, completedAt, current.turn, current.step, call.callId, wakeResult),
          ]);
          emitDurableTrace(options.observer, {
            kind: 'tool_execute',
            sessionId,
            turn: current.turn,
            step: current.step,
            callId: call.callId,
            toolName: call.name,
            durationMs: Math.max(0, completedAt - toolStart),
            isError: false,
            source: 'executed',
            time: completedAt,
          });
          continue;
        }
        const task =
          existingTask !== undefined
            ? existingTask
            : susp.kind === 'sleep'
              ? await options.scheduler.scheduleSleep(sessionId, susp.delayMs, susp.payload)
              : await options.scheduler.waitForEvent(
                  sessionId,
                  susp.eventKey,
                  susp.timeoutMs !== undefined ? { timeoutMs: susp.timeoutMs } : undefined,
                );
        const suspendedAt = now();
        const nextStatus: DurableTurnStatus = susp.kind === 'sleep' ? 'sleeping' : 'waiting_for_event';
        current = await saveRecord({
          ...current,
          status: nextStatus,
          pendingApproval: undefined,
          pendingApprovalToken: undefined,
          pendingArguments: undefined,
          blockedCallId: undefined,
          pendingSuspension: {
            taskId: task.id,
            kind: susp.kind,
            callId: call.callId,
            toolName: call.name,
            wakeAt: task.wakeAt,
            ...(task.eventKey !== undefined ? { eventKey: task.eventKey } : {}),
          },
          updatedAt: suspendedAt,
        });
        emitDurableTrace(options.observer, {
          kind: 'turn_end',
          sessionId,
          turnId: current.turnId,
          turn: current.turn,
          status: nextStatus,
          durationMs: Math.max(0, suspendedAt - current.createdAt),
          time: suspendedAt,
        });
        if (susp.kind === 'sleep') {
          return {
            kind: 'paused',
            outcome: { status: 'sleeping', state: redactTurnState(current), taskId: task.id },
          };
        }
        return {
          kind: 'paused',
          outcome: {
            status: 'waiting_for_event',
            state: redactTurnState(current),
            taskId: task.id,
            eventKey: susp.eventKey,
          },
        };
      }
      const { applyEntities, ...cleanResult } = execOutcome;
      const toolEnd = now();
      if (applyEntities !== undefined && options.entityStore !== undefined) {
        const evTemplate = buildToolResultEvent(seqRef.value, toolEnd, current.turn, current.step, call.callId, cleanResult);
        const committed = await options.entityStore.commit(
          { sessionId, allowActiveWriteHandle: true, emitSessionEvents: false },
          tx => {
            applyEntities(tx);
            tx.appendSessionEvents([['tool/result', evTemplate.data, { surfaceOp: 'append' }]]);
          },
        );
        const lastCommitted = committed.committedEvents[committed.committedEvents.length - 1];
        if (lastCommitted !== undefined) {
          seqRef.value = lastCommitted.seq + 1;
        }
        await options.policy.toolReplay.recordResult(call.callId, cleanResult);
        options.durableHarness.events.publish(sessionId, committed.committedEvents as readonly SessionEvent[]);
      } else {
        await options.policy.toolReplay.recordResult(call.callId, cleanResult);
        const ev = buildToolResultEvent(seqRef.value++, toolEnd, current.turn, current.step, call.callId, cleanResult);
        await appendAndFlush(handle, [ev]);
      }
      emitDurableTrace(options.observer, {
        kind: 'tool_execute',
        sessionId,
        turn: current.turn,
        step: current.step,
        callId: call.callId,
        toolName: call.name,
        durationMs: Math.max(0, toolEnd - toolStart),
        isError: cleanResult.isError,
        source: 'executed',
        time: toolEnd,
      });
      signal?.throwIfAborted();
    }
    return { kind: 'done', record: current };
  };

  const runStepsFrom = async (
    handle: SessionHandle,
    sessionId: SessionId,
    initialRecord: StoredTurnRecord,
    startStep: number,
    stepAlreadyOpen: boolean,
    seqRef: { value: number },
    signal: AbortSignal | undefined,
  ): Promise<DurableTurnRunOutcome> => {
    let current = initialRecord;
    let step = startStep;
    let isStepOpen = stepAlreadyOpen;

    while (step <= maxSteps) {
      signal?.throwIfAborted();
      current = await saveRecord({
        ...current,
        step,
        status: 'running',
        blockedCallId: undefined,
        pendingApproval: undefined,
        pendingApprovalToken: undefined,
        pendingArguments: undefined,
        updatedAt: now(),
      });

      if (!isStepOpen) {
        await appendAndFlush(handle, [
          { type: 'step/start', seq: SessionSeq(seqRef.value++), time: now(), data: { turn: current.turn, step } },
        ]);
      }
      isStepOpen = false;

      if (step > 1) {
        const steers = await popQueueItems(sessionId, 'steer', MAX_QUEUE_PER_SESSION);
        if (steers.length > 0) {
          const steerEvents: SessionEvent[] = steers.map(item => ({
            type: 'user/message',
            seq: SessionSeq(seqRef.value++),
            time: now(),
            surfaceOp: 'append',
            data: {
              id: makeMessageId(),
              role: 'user',
              content: [{ type: 'text', text: item.prompt }],
              source: { kind: 'user' },
            },
          }));
          await appendAndFlush(handle, steerEvents);
        }
      }

      let history = (await handle.read(0)).events;
      if (options.autoCompact !== undefined) {
        const activeSurface = computeActiveSurfaceSeqs(history).filter(
          seq => history[seq]?.type !== 'system/message',
        );
        const activeCount = activeSurface.length;
        let activeChars = 0;
        if (options.autoCompact.maxSurfaceChars !== undefined) {
          for (const seq of activeSurface) {
            const ev = history[seq];
            if (ev !== undefined) {
              activeChars += estimateEventContentChars(ev);
            }
          }
        }
        const hitCount =
          options.autoCompact.maxSurfaceEvents !== undefined && activeCount >= options.autoCompact.maxSurfaceEvents;
        const hitChars =
          options.autoCompact.maxSurfaceChars !== undefined && activeChars >= options.autoCompact.maxSurfaceChars;
        if (hitCount || hitChars) {
          try {
            const compacted = await compactOpenSessionHandle({
              handle,
              durableHarness: options.durableHarness,
              sessionId,
              keepRecent: options.autoCompact.keepRecent ?? 2,
              summarize: options.autoCompact.summarize,
              observer: options.observer,
              now,
            });
            history = (await handle.read(0)).events;
            seqRef.value = compacted.totalEventCount;
          } catch {
            // Degrade gracefully when auto-compaction cannot summarize or range is ineligible.
          }
        }
      }

      const modelStart = now();
      let modelResult: DurableTurnModelStepResult;
      try {
        modelResult = await runWithStepTimeout(stepTimeoutMs, signal, stepSignal =>
          options.model.generateStep({
            sessionId,
            turn: current.turn,
            step,
            events: history,
            ...(stepSignal !== undefined ? { signal: stepSignal } : {}),
            onDelta(delta) {
              options.durableHarness.events.publishDelta({
                sessionId,
                turn: current.turn,
                step,
                channel: delta.channel,
                delta: delta.delta,
              });
            },
          }),
        );
      } catch (error) {
        const retryInfo = !signal?.aborted ? isRetryableModelError(error) : undefined;
        const currentAttempt = current.retryAttempt ?? 0;
        if (
          retryInfo !== undefined &&
          options.retryPolicy !== undefined &&
          options.scheduler !== undefined &&
          currentAttempt < options.retryPolicy.maxRetries
        ) {
          const factor = options.retryPolicy.backoffFactor ?? 2;
          const computed = Math.round(options.retryPolicy.initialDelayMs * Math.pow(factor, currentAttempt));
          const bounded = Math.min(options.retryPolicy.maxDelayMs, Math.max(0, computed));
          const delayMs =
            retryInfo.retryAfterMs !== undefined
              ? Math.min(options.retryPolicy.maxDelayMs, Math.max(bounded, retryInfo.retryAfterMs))
              : bounded;
          const task = await options.scheduler.scheduleResumeTurn(sessionId, delayMs);
          const retryAttempt = currentAttempt + 1;
          const retryAt = task.wakeAt ?? now() + delayMs;
          const pausedAt = now();
          current = await saveRecord({
            ...current,
            status: 'retrying',
            retryAttempt,
            nextRetryAt: retryAt,
            pendingRetryTaskId: task.id,
            errorCode: retryInfo.code,
            updatedAt: pausedAt,
          });
          emitDurableTrace(options.observer, {
            kind: 'turn_end',
            sessionId,
            turnId: current.turnId,
            turn: current.turn,
            status: 'retrying',
            durationMs: Math.max(0, pausedAt - current.createdAt),
            errorCode: retryInfo.code,
            time: pausedAt,
          });
          return {
            status: 'retrying',
            state: redactTurnState(current),
            taskId: task.id,
            retryAttempt,
            retryAt,
          };
        }
        throw error;
      }
      const modelEnd = now();
      signal?.throwIfAborted();
      if (
        current.retryAttempt !== undefined ||
        current.nextRetryAt !== undefined ||
        current.pendingRetryTaskId !== undefined
      ) {
        current = await saveRecord({
          ...current,
          retryAttempt: 0,
          nextRetryAt: undefined,
          pendingRetryTaskId: undefined,
          errorCode: undefined,
          updatedAt: modelEnd,
        });
      }

      const toolCalls = modelResult.toolCalls ?? [];
      emitDurableTrace(options.observer, {
        kind: 'model_step',
        sessionId,
        turn: current.turn,
        step,
        durationMs: Math.max(0, modelEnd - modelStart),
        toolCallCount: toolCalls.length,
        time: modelEnd,
      });
      const content: Array<
        | { readonly type: 'reasoning'; readonly text: string }
        | { readonly type: 'text'; readonly text: string }
        | { readonly type: 'tool-call'; readonly id: ToolCallIdType; readonly name: string; readonly arguments: string }
      > = [];
      if (modelResult.reasoning !== undefined && modelResult.reasoning.length > 0) {
        content.push({ type: 'reasoning', text: modelResult.reasoning });
      }
      if (modelResult.text !== undefined && modelResult.text.length > 0) {
        content.push({ type: 'text', text: modelResult.text });
      }
      for (const call of toolCalls) {
        content.push({
          type: 'tool-call',
          id: call.callId as ToolCallIdType,
          name: call.name,
          arguments: call.arguments,
        });
      }

      const stepTime = now();
      const stepEvents: SessionEvent[] = [
        {
          type: 'assistant/message',
          seq: SessionSeq(seqRef.value++),
          time: stepTime,
          surfaceOp: 'append',
          data: {
            turn: current.turn,
            step,
            stream: [],
            ...(modelResult.usage !== undefined ? { usage: modelResult.usage } : {}),
            message: {
              id: makeMessageId(),
              role: 'assistant',
              content,
              source: {
                kind: 'model',
                provider: modelResult.provider ?? 'durable',
                model: modelResult.model ?? 'default',
              },
            },
          },
        },
        ...toolCalls.map(call => ({
          type: 'tool/call' as const,
          seq: SessionSeq(seqRef.value++),
          time: stepTime,
          data: {
            turn: current.turn,
            step,
            callId: call.callId as ToolCallIdType,
            name: call.name,
            arguments: call.arguments,
          },
        })),
      ];
      await appendAndFlush(handle, stepEvents);

      if (toolCalls.length === 0) {
        const endTime = now();
        await appendAndFlush(handle, [
          { type: 'step/end', seq: SessionSeq(seqRef.value++), time: endTime, data: { turn: current.turn, step } },
          {
            type: 'turn/end',
            seq: SessionSeq(seqRef.value++),
            time: endTime,
            data: { turn: current.turn, reason: { kind: modelResult.stopReason ?? 'completed' } },
          },
        ]);
        current = await saveRecord({
          ...current,
          status: 'completed',
          updatedAt: endTime,
        });
        await options.policy.requests.complete(current.requestId, {
          turnId: current.turnId,
          turn: current.turn,
          status: 'completed',
        });
        emitDurableTrace(options.observer, {
          kind: 'turn_end',
          sessionId,
          turnId: current.turnId,
          turn: current.turn,
          status: 'completed',
          durationMs: Math.max(0, endTime - current.createdAt),
          time: endTime,
        });
        return { status: 'completed', state: redactTurnState(current) };
      }

      const stepExec = await executeToolCallsInStep(handle, sessionId, current, toolCalls, seqRef, signal);
      if (stepExec.kind === 'paused') {
        return stepExec.outcome;
      }
      current = stepExec.record;
      await appendAndFlush(handle, [
        { type: 'step/end', seq: SessionSeq(seqRef.value++), time: now(), data: { turn: current.turn, step } },
      ]);
      step += 1;
    }

    const endTime = now();
    await appendAndFlush(handle, [
      {
        type: 'turn/end',
        seq: SessionSeq(seqRef.value++),
        time: endTime,
        data: { turn: current.turn, reason: { kind: 'max-tokens' } },
      },
    ]);
    current = await saveRecord({
      ...current,
      status: 'completed',
      updatedAt: endTime,
    });
    await options.policy.requests.complete(current.requestId, {
      turnId: current.turnId,
      turn: current.turn,
      status: 'completed',
    });
    emitDurableTrace(options.observer, {
      kind: 'turn_end',
      sessionId,
      turnId: current.turnId,
      turn: current.turn,
      status: 'completed',
      durationMs: Math.max(0, endTime - current.createdAt),
      time: endTime,
    });
    return { status: 'completed', state: redactTurnState(current) };
  };

  const abortOpenTurn = async (
    handle: SessionHandle,
    record: StoredTurnRecord,
  ): Promise<StoredTurnRecord> => {
    const events = (await handle.read(0)).events;
    const analysis = analyzeOpenLog(events);
    let seq = events.length;
    const endTime = now();
    const closers: SessionEvent[] = [];
    if (analysis.openStep !== null) {
      for (const call of analysis.unansweredCalls) {
        const cancelledResult: ToolExecutionResult = {
          isError: true,
          content: [{ type: 'text', text: `Tool call ${call.name} cancelled by user before completion.` }],
          error: {
            message: `Tool call ${call.name} cancelled`,
            info: { name: 'TurnCancelledError', code: 'TURN_CANCELLED' },
          },
        };
        closers.push(buildToolResultEvent(seq++, endTime, record.turn, analysis.openStep, call.callId, cancelledResult));
      }
      closers.push({
        type: 'step/end',
        seq: SessionSeq(seq++),
        time: endTime,
        data: { turn: record.turn, step: analysis.openStep },
      });
    }
    if (analysis.openTurn !== null) {
      closers.push({
        type: 'turn/end',
        seq: SessionSeq(seq++),
        time: endTime,
        data: { turn: analysis.openTurn, reason: { kind: 'aborted', reason: { kind: 'user' } } },
      });
    }
    if (closers.length > 0) {
      await appendAndFlush(handle, closers);
    }
    const cancelledRecord = await saveRecord({
      ...record,
      status: 'cancelled',
      pendingApproval: undefined,
      pendingApprovalToken: undefined,
      pendingArguments: undefined,
      pendingSuspension: undefined,
      pendingRetryTaskId: undefined,
      retryAttempt: undefined,
      nextRetryAt: undefined,
      blockedCallId: undefined,
      updatedAt: endTime,
    });
    await options.policy.requests.fail(record.requestId, 'turn_cancelled').catch(() => undefined);
    emitDurableTrace(options.observer, {
      kind: 'turn_end',
      sessionId: record.sessionId,
      turnId: record.turnId,
      turn: record.turn,
      status: 'cancelled',
      durationMs: Math.max(0, endTime - record.createdAt),
      time: endTime,
    });
    return cancelledRecord;
  };

  const closeFailedOpenTurn = async (
    handle: SessionHandle,
    record: StoredTurnRecord,
    error: unknown,
    errorCode: string,
  ): Promise<void> => {
    const events = (await handle.read(0)).events;
    const analysis = analyzeOpenLog(events);
    if (analysis.openTurn === null && analysis.openStep === null) {
      return;
    }
    let seq = events.length;
    const endTime = now();
    const errorMessage = error instanceof Error && error.message.length > 0 ? error.message : errorCode;
    const closers: SessionEvent[] = [];
    if (analysis.openStep !== null) {
      for (const call of analysis.unansweredCalls) {
        const failedResult: ToolExecutionResult = {
          isError: true,
          content: [{ type: 'text', text: `Tool call ${call.name} failed before completion (${errorCode}).` }],
          error: {
            message: errorMessage,
            info: { name: errorCode, code: errorCode },
          },
        };
        closers.push(buildToolResultEvent(seq++, endTime, record.turn, analysis.openStep, call.callId, failedResult));
      }
      closers.push({
        type: 'step/end',
        seq: SessionSeq(seq++),
        time: endTime,
        data: { turn: record.turn, step: analysis.openStep },
      });
    }
    if (analysis.openTurn !== null) {
      closers.push({
        type: 'turn/end',
        seq: SessionSeq(seq++),
        time: endTime,
        data: { turn: analysis.openTurn, reason: { kind: 'error', error: { message: errorMessage, code: errorCode } } },
      });
    }
    if (closers.length > 0) {
      await appendAndFlush(handle, closers);
    }
  };

  const runSingleTurn = async (input: DurableTurnSubmitInput): Promise<DurableTurnRunOutcome> => {
      assertOpen();
      if (typeof input.requestId !== 'string' || input.requestId.length === 0) {
        throw new TypeError('submitTurn requires a non-empty requestId');
      }
      if (typeof input.prompt !== 'string' || input.prompt.length === 0) {
        throw new TypeError('submitTurn requires a non-empty prompt');
      }
      const stat = await options.sessionPersistence.stat(input.sessionId);
      if (stat === undefined) {
        throw new SessionPersistenceNotFoundError(input.sessionId);
      }

      if (activeSessions.has(input.sessionId)) {
        throw new TurnAlreadyActiveError(input.sessionId);
      }
      const priorRecord = readStoredRecord(input.sessionId);
      if (
        priorRecord !== undefined &&
        priorRecord.status !== 'completed' &&
        priorRecord.status !== 'failed' &&
        priorRecord.status !== 'cancelled'
      ) {
        throw new TurnAlreadyActiveError(input.sessionId);
      }

      const begin = await options.policy.requests.begin(input.requestId, input.fingerprint ?? input.prompt);
      if (begin.kind !== 'admitted') {
        return { status: 'duplicate', duplicate: begin };
      }

      if (activeSessions.has(input.sessionId)) {
        await options.policy.requests.fail(input.requestId, 'TurnAlreadyActiveError').catch(() => undefined);
        throw new TurnAlreadyActiveError(input.sessionId);
      }
      activeSessions.add(input.sessionId);
      let resolveSettlement!: () => void;
      activeSettlements.set(
        input.sessionId,
        new Promise<void>(resolve => {
          resolveSettlement = resolve;
        }),
      );

      const abortHandle = createChainedAbortController(input.signal);
      let cancelledByUser = false;
      activeCancels.set(input.sessionId, {
        cancel(reason: string) {
          cancelledByUser = true;
          abortHandle.abort(new Error(reason));
        },
        isCancelled: () => cancelledByUser,
      });

      const signal = abortHandle.signal;
      let handle: SessionHandle | undefined;
      let currentRecord: StoredTurnRecord | undefined;
      try {
        handle = await options.sessionPersistence.open(
          input.sessionId,
          'write',
          signal !== undefined ? { signal } : undefined,
        );
        const existing = (await handle.read(0, undefined, signal !== undefined ? { signal } : undefined)).events;
        const analysis = analyzeOpenLog(existing);
        if (analysis.openTurn !== null) {
          throw new TurnAlreadyActiveError(input.sessionId);
        }
        const turnNumber = analysis.highestTurn + 1;
        const seqRef = { value: existing.length };
        const startedAt = now();

        currentRecord = await saveRecord({
          turnId: crypto.randomUUID(),
          requestId: input.requestId,
          sessionId: input.sessionId,
          turn: turnNumber,
          step: 1,
          status: 'running',
          prompt: input.prompt,
          createdAt: startedAt,
          updatedAt: startedAt,
        });
        emitDurableTrace(options.observer, {
          kind: 'turn_start',
          sessionId: input.sessionId,
          turnId: currentRecord.turnId,
          requestId: input.requestId,
          turn: turnNumber,
          time: startedAt,
        });

        await appendAndFlush(handle, [
          { type: 'turn/start', seq: SessionSeq(seqRef.value++), time: startedAt, data: { turn: turnNumber } },
          {
            type: 'user/message',
            seq: SessionSeq(seqRef.value++),
            time: startedAt,
            surfaceOp: 'append',
            data: {
              id: makeMessageId(),
              role: 'user',
              content: [{ type: 'text', text: input.prompt }],
              source: { kind: 'user' },
            },
          },
        ]);

        return await runStepsFrom(handle, input.sessionId, currentRecord, 1, false, seqRef, signal);
      } catch (error) {
        if (cancelledByUser && handle !== undefined && currentRecord !== undefined) {
          const cancelled = await abortOpenTurn(handle, currentRecord);
          return { status: 'cancelled', state: redactTurnState(cancelled) };
        }
        const errorCode =
          error instanceof Error && error.name.length > 0 ? error.name : 'turn_execution_failed';
        if (
          currentRecord !== undefined &&
          !(error instanceof SessionAlreadyOwnedError) &&
          !(error instanceof TurnAlreadyActiveError)
        ) {
          if (handle !== undefined) {
            await closeFailedOpenTurn(handle, currentRecord, error, errorCode).catch(() => undefined);
          }
          const failedAt = now();
          await saveRecord({
            ...currentRecord,
            status: 'failed',
            pendingApproval: undefined,
            pendingApprovalToken: undefined,
            pendingArguments: undefined,
            pendingSuspension: undefined,
            pendingRetryTaskId: undefined,
            nextRetryAt: undefined,
            blockedCallId: undefined,
            errorCode,
            updatedAt: failedAt,
          }).catch(() => undefined);
          emitDurableTrace(options.observer, {
            kind: 'turn_end',
            sessionId: input.sessionId,
            turnId: currentRecord.turnId,
            turn: currentRecord.turn,
            status: 'failed',
            durationMs: Math.max(0, failedAt - currentRecord.createdAt),
            errorCode,
            time: failedAt,
          });
        }
        await options.policy.requests.fail(input.requestId, errorCode).catch(() => undefined);
        throw error;
      } finally {
        activeCancels.delete(input.sessionId);
        abortHandle.dispose();
        await handle?.close().catch(() => undefined);
        activeSessions.delete(input.sessionId);
        activeSettlements.delete(input.sessionId);
        resolveSettlement();
      }
  };

  const runSingleResume = async (
    sessionId: SessionId,
    resumeOptions?: { readonly signal?: AbortSignal },
  ): Promise<DurableTurnRunOutcome> => {
      assertOpen();
      const stored = readStoredRecord(sessionId);
      if (
        stored === undefined ||
        stored.status === 'completed' ||
        stored.status === 'failed' ||
        stored.status === 'cancelled'
      ) {
        throw new NoResumableTurnError(sessionId);
      }
      if (activeSessions.has(sessionId)) {
        throw new TurnAlreadyActiveError(sessionId);
      }
      activeSessions.add(sessionId);
      let resolveSettlement!: () => void;
      activeSettlements.set(
        sessionId,
        new Promise<void>(resolve => {
          resolveSettlement = resolve;
        }),
      );

      const abortHandle = createChainedAbortController(resumeOptions?.signal);
      let cancelledByUser = false;
      activeCancels.set(sessionId, {
        cancel(reason: string) {
          cancelledByUser = true;
          abortHandle.abort(new Error(reason));
        },
        isCancelled: () => cancelledByUser,
      });

      const signal = abortHandle.signal;
      let handle: SessionHandle | undefined;
      let currentRecord: StoredTurnRecord = stored;
      try {
        handle = await options.sessionPersistence.open(
          sessionId,
          'write',
          signal !== undefined ? { signal } : undefined,
        );
        const events = (await handle.read(0, undefined, signal !== undefined ? { signal } : undefined)).events;
        const seqRef = { value: events.length };
        const analysis = analyzeOpenLog(events);
        const currentStep = analysis.openStep ?? stored.step;
        let remainingCalls = [...analysis.unansweredCalls];
        const approvedCallIds = new Set<string>();

        if (stored.status === 'awaiting_approval' && stored.pendingApproval !== undefined) {
          const approvalId = stored.pendingApproval.approvalId;
          const pendingCallId = stored.pendingApproval.callId;
          const grant = options.approvals.get(approvalId);
          const isExpired =
            grant !== undefined &&
            grant.status === 'pending' &&
            grant.expiresAt !== null &&
            grant.expiresAt <= now();
          if (grant !== undefined && grant.status === 'pending' && !isExpired) {
            return {
              status: 'awaiting_approval',
              state: redactTurnState(stored),
              approvalId,
            };
          }
          if (grant !== undefined && grant.status === 'approved' && stored.pendingApprovalToken !== undefined) {
            await options.approvals.redeem(approvalId, stored.pendingApprovalToken);
            approvedCallIds.add(pendingCallId);
            currentRecord = await saveRecord({
              ...stored,
              status: 'running',
              pendingApproval: undefined,
              pendingApprovalToken: undefined,
              pendingArguments: undefined,
              updatedAt: now(),
            });
          } else {
            const denialReason = isExpired
              ? 'APPROVAL_EXPIRED'
              : grant
                ? `APPROVAL_${grant.status.toUpperCase()}`
                : 'APPROVAL_MISSING';
            const deniedResult: ToolExecutionResult = {
              isError: true,
              content: [{ type: 'text', text: `Tool call ${stored.pendingApproval.toolName} rejected (${denialReason}).` }],
              error: {
                message: `Tool approval ${denialReason}`,
                info: { name: 'ToolApprovalRejectedError', code: denialReason },
              },
            };
            await appendAndFlush(handle, [
              buildToolResultEvent(seqRef.value++, now(), stored.turn, currentStep, pendingCallId, deniedResult),
            ]);
            remainingCalls = remainingCalls.filter(call => call.callId !== pendingCallId);
            currentRecord = await saveRecord({
              ...stored,
              status: 'running',
              pendingApproval: undefined,
              pendingApprovalToken: undefined,
              pendingArguments: undefined,
              updatedAt: now(),
            });
          }
        }

        if (
          (stored.status === 'sleeping' || stored.status === 'waiting_for_event') &&
          stored.pendingSuspension !== undefined
        ) {
          const susp = stored.pendingSuspension;
          const task = options.scheduler?.getTask(susp.taskId);
          if (task === undefined || task.status === 'pending') {
            if (stored.status === 'sleeping') {
              return { status: 'sleeping', state: redactTurnState(stored), taskId: susp.taskId };
            }
            return {
              status: 'waiting_for_event',
              state: redactTurnState(stored),
              taskId: susp.taskId,
              eventKey: susp.eventKey ?? '',
            };
          }
          if (task.status === 'cancelled') {
            const cancelled = await abortOpenTurn(handle, stored);
            return { status: 'cancelled', state: redactTurnState(cancelled) };
          }
          const wakePayload: { [key: string]: JsonValue } = {
            kind: task.kind,
            status: task.status,
            timedOut: task.status === 'timed_out',
            ...(task.eventKey !== undefined ? { eventKey: task.eventKey } : {}),
            ...(task.payload !== undefined ? { payload: toJsonValue(task.payload) } : {}),
          };
          const wakeResult: ToolExecutionResult = {
            isError: false,
            value: wakePayload,
            content: [{ type: 'text', text: JSON.stringify(wakePayload) }],
          };
          await options.policy.toolReplay.recordResult(susp.callId, wakeResult).catch(() => undefined);
          await appendAndFlush(handle, [
            buildToolResultEvent(seqRef.value++, now(), stored.turn, currentStep, susp.callId, wakeResult),
          ]);
          remainingCalls = remainingCalls.filter(call => call.callId !== susp.callId);
          currentRecord = await saveRecord({
            ...stored,
            status: 'running',
            pendingSuspension: undefined,
            updatedAt: now(),
          });
        }

        if (analysis.hasAssistantInOpenStep) {
          if (remainingCalls.length > 0) {
            const stepExec = await executeToolCallsInStep(
              handle,
              sessionId,
              currentRecord,
              remainingCalls,
              seqRef,
              signal,
              approvedCallIds,
            );
            if (stepExec.kind === 'paused') {
              return stepExec.outcome;
            }
            currentRecord = stepExec.record;
          }
          await appendAndFlush(handle, [
            { type: 'step/end', seq: SessionSeq(seqRef.value++), time: now(), data: { turn: currentRecord.turn, step: currentStep } },
          ]);
          return await runStepsFrom(handle, sessionId, currentRecord, currentStep + 1, false, seqRef, signal);
        }

        return await runStepsFrom(
          handle,
          sessionId,
          currentRecord,
          currentStep,
          analysis.openStep !== null,
          seqRef,
          signal,
        );
      } catch (error) {
        if (cancelledByUser && handle !== undefined) {
          const cancelled = await abortOpenTurn(handle, currentRecord);
          return { status: 'cancelled', state: redactTurnState(cancelled) };
        }
        if (error instanceof SessionAlreadyOwnedError || error instanceof TurnAlreadyActiveError) {
          throw error;
        }
        const errorCode =
          error instanceof Error && error.name.length > 0 ? error.name : 'turn_resume_failed';
        if (handle !== undefined) {
          await closeFailedOpenTurn(handle, currentRecord, error, errorCode).catch(() => undefined);
        }
        const failedAt = now();
        currentRecord = await saveRecord({
          ...currentRecord,
          status: 'failed',
          pendingApproval: undefined,
          pendingApprovalToken: undefined,
          pendingArguments: undefined,
          pendingSuspension: undefined,
          pendingRetryTaskId: undefined,
          nextRetryAt: undefined,
          blockedCallId: undefined,
          errorCode,
          updatedAt: failedAt,
        }).catch(() => currentRecord);
        emitDurableTrace(options.observer, {
          kind: 'turn_end',
          sessionId,
          turnId: currentRecord.turnId,
          turn: currentRecord.turn,
          status: 'failed',
          durationMs: Math.max(0, failedAt - currentRecord.createdAt),
          errorCode,
          time: failedAt,
        });
        await options.policy.requests.fail(currentRecord.requestId, errorCode).catch(() => undefined);
        throw error;
      } finally {
        activeCancels.delete(sessionId);
        abortHandle.dispose();
        await handle?.close().catch(() => undefined);
        activeSessions.delete(sessionId);
        activeSettlements.delete(sessionId);
        resolveSettlement();
      }
  };

  const drainFollowUps = async (sessionId: SessionId, initialOutcome: DurableTurnRunOutcome): Promise<DurableTurnRunOutcome> => {
    let outcome = initialOutcome;
    while (outcome.status === 'completed' && !purgingSessions.has(sessionId)) {
      const nextFollowUps = await popQueueItems(sessionId, 'follow_up', 1);
      const next = nextFollowUps[0];
      if (next === undefined) break;
      outcome = await runSingleTurn({
        sessionId,
        requestId: next.requestId,
        prompt: next.prompt,
      });
    }
    return outcome;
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
          tables: [TURNS_TABLE, QUEUE_TABLE],
          hasGlobal: false,
        });
        unit = openedUnit;
        records.clear();
        queuedBySession.clear();
        let rawQueue: Readonly<Record<string, unknown>>;
        if (indexedBackend !== undefined && indexedBackend.isActiveIndexInitialized(unitName, TURNS_TABLE)) {
          coldBootMode = 'indexed-active';
          const rawActive = indexedBackend.listActiveRecords(unitName, TURNS_TABLE);
          const entries = Object.entries(rawActive);
          coldBootLoadedRows = entries.length;
          for (const [key, raw] of entries) {
            const parsed = parseStoredTurnRecord(raw);
            if (parsed !== undefined && !isTerminalTurnStatus(parsed.status)) {
              records.set(parsed.sessionId, parsed);
            } else {
              indexedBackend.setRecordActive(unitName, TURNS_TABLE, key, false);
            }
          }
          rawQueue = indexedBackend.listRecords(unitName, QUEUE_TABLE);
        } else {
          coldBootMode = 'full-scan';
          const snapshot = await openedUnit.loadAll();
          const rawTable = snapshot.tables[TURNS_TABLE] ?? {};
          coldBootLoadedRows = Object.keys(rawTable).length;
          for (const raw of Object.values(rawTable)) {
            const parsed = parseStoredTurnRecord(raw);
            if (parsed !== undefined && (indexedBackend === undefined || !isTerminalTurnStatus(parsed.status))) {
              records.set(parsed.sessionId, parsed);
            }
          }
          if (indexedBackend !== undefined) {
            await indexedBackend.markActiveIndexInitialized(unitName, TURNS_TABLE, [...records.keys()]);
          }
          rawQueue = snapshot.tables[QUEUE_TABLE] ?? {};
        }
        for (const raw of Object.values(rawQueue)) {
          const parsed = parseQueuedInput(raw);
          if (parsed !== undefined) {
            getSessionQueue(parsed.sessionId).push(parsed);
          }
        }
        for (const list of queuedBySession.values()) {
          list.sort((a, b) => a.createdAt - b.createdAt);
        }
        await pruneHistoryLocked(openedUnit);
      })().finally(() => {
        opening = undefined;
      });
      return opening;
    },

    async submitTurn(input: DurableTurnSubmitInput): Promise<DurableTurnRunOutcome> {
      const outcome = await runSingleTurn(input);
      const finalOutcome = await drainFollowUps(input.sessionId, outcome);
      if (unit !== undefined) {
        await pruneHistoryLocked(unit).catch(() => undefined);
      }
      return finalOutcome;
    },

    async resumeTurn(sessionId: SessionId, resumeOptions?: { readonly signal?: AbortSignal }): Promise<DurableTurnRunOutcome> {
      const outcome = await runSingleResume(sessionId, resumeOptions);
      const finalOutcome = await drainFollowUps(sessionId, outcome);
      if (unit !== undefined) {
        await pruneHistoryLocked(unit).catch(() => undefined);
      }
      return finalOutcome;
    },

    async cancelTurn(sessionId: SessionId, reason = 'user'): Promise<{ readonly cancelled: boolean; readonly state?: DurableTurnState }> {
      assertOpen();
      const active = activeCancels.get(sessionId);
      if (active !== undefined) {
        active.cancel(reason);
        const current = records.get(sessionId);
        return { cancelled: true, ...(current !== undefined ? { state: redactTurnState(current) } : {}) };
      }
      const stored = readStoredRecord(sessionId);
      if (
        stored === undefined ||
        stored.status === 'completed' ||
        stored.status === 'failed' ||
        stored.status === 'cancelled'
      ) {
        return { cancelled: false };
      }
      if (stored.status === 'awaiting_approval' && stored.pendingApproval !== undefined && stored.pendingApprovalToken !== undefined) {
        await options.approvals.cancel(stored.pendingApproval.approvalId, stored.pendingApprovalToken).catch(() => undefined);
      }
      if (
        (stored.status === 'sleeping' || stored.status === 'waiting_for_event') &&
        stored.pendingSuspension !== undefined
      ) {
        await options.scheduler?.cancelTask(stored.pendingSuspension.taskId).catch(() => undefined);
      }
      if (stored.status === 'retrying' && stored.pendingRetryTaskId !== undefined) {
        await options.scheduler?.cancelTask(stored.pendingRetryTaskId).catch(() => undefined);
      }
      const handle = await options.sessionPersistence.open(sessionId, 'write');
      try {
        const cancelled = await abortOpenTurn(handle, stored);
        return { cancelled: true, state: redactTurnState(cancelled) };
      } finally {
        await handle.close();
      }
    },

    enqueueInput(input: {
      readonly sessionId: SessionId;
      readonly requestId: string;
      readonly prompt: string;
      readonly mode?: DurableQueuedInputMode;
    }): Promise<DurableQueuedInput> {
      return exclusiveQueue(async () => {
        const kv = assertOpen();
        if (typeof input.requestId !== 'string' || input.requestId.length === 0) {
          throw new TypeError('enqueueInput requires a non-empty requestId');
        }
        if (typeof input.prompt !== 'string' || input.prompt.length === 0) {
          throw new TypeError('enqueueInput requires a non-empty prompt');
        }
        const mode: DurableQueuedInputMode = input.mode ?? 'follow_up';
        const list = getSessionQueue(input.sessionId);
        if (list.length >= MAX_QUEUE_PER_SESSION) {
          throw new RangeError(`Session input queue is at capacity (${MAX_QUEUE_PER_SESSION})`);
        }
        const item: DurableQueuedInput = {
          id: crypto.randomUUID(),
          sessionId: input.sessionId,
          requestId: input.requestId,
          prompt: input.prompt,
          mode,
          createdAt: now(),
        };
        await kv.putRecord(QUEUE_TABLE, item.id, item);
        list.push(item);
        return item;
      });
    },

    listQueue(sessionId: SessionId): readonly DurableQueuedInput[] {
      return [...(queuedBySession.get(sessionId) ?? [])];
    },

    scheduleResume(sessionId: SessionId, delayMs = 0): () => void {
      if (options.scheduler !== undefined) {
        const scheduler = options.scheduler;
        let cancelled = false;
        let taskId: string | undefined;
        void scheduler
          .scheduleResumeTurn(sessionId, delayMs)
          .then(task => {
            taskId = task.id;
            if (cancelled) {
              void scheduler.cancelTask(task.id).catch(() => undefined);
            }
          })
          .catch(() => undefined);
        return () => {
          cancelled = true;
          if (taskId !== undefined) {
            void scheduler.cancelTask(taskId).catch(() => undefined);
          }
        };
      }
      if (options.clock === undefined) {
        throw new Error('scheduleResume requires DurableTurnRunnerOptions.scheduler or DurableTurnRunnerOptions.clock');
      }
      let cancelTimer: (() => void) | undefined;
      const wrappedCancel = (): void => {
        scheduledTimers.delete(wrappedCancel);
        cancelTimer?.();
      };
      cancelTimer = options.clock.createTimer(() => {
        scheduledTimers.delete(wrappedCancel);
        void this.resumeTurn(sessionId).catch(() => undefined);
      }, delayMs);
      scheduledTimers.add(wrappedCancel);
      return wrappedCancel;
    },

    async pruneHistory(): Promise<number> {
      const kv = assertOpen();
      return pruneHistoryLocked(kv);
    },

    async purgeSession(sessionId: SessionId): Promise<void> {
      const kv = assertOpen();
      purgingSessions.add(sessionId);
      try {
        const active = activeCancels.get(sessionId);
        const settlement = activeSettlements.get(sessionId);
        if (active !== undefined) {
          active.cancel('session_deleted');
        }
        if (settlement !== undefined) {
          await settlement.catch(() => undefined);
        }
        const stored = readStoredRecord(sessionId);
        if (stored !== undefined) {
          if (
            stored.status === 'awaiting_approval' &&
            stored.pendingApproval !== undefined &&
            stored.pendingApprovalToken !== undefined
          ) {
            await options.approvals.cancel(stored.pendingApproval.approvalId, stored.pendingApprovalToken).catch(() => undefined);
          }
          if (
            (stored.status === 'sleeping' || stored.status === 'waiting_for_event') &&
            stored.pendingSuspension !== undefined
          ) {
            await options.scheduler?.cancelTask(stored.pendingSuspension.taskId).catch(() => undefined);
          }
          if (stored.status === 'retrying' && stored.pendingRetryTaskId !== undefined) {
            await options.scheduler?.cancelTask(stored.pendingRetryTaskId).catch(() => undefined);
          }
          await kv.deleteRecord(TURNS_TABLE, sessionId);
          records.delete(sessionId);
        }
        await exclusiveQueue(async () => {
          const list = queuedBySession.get(sessionId);
          if (list !== undefined) {
            if (list.length > 0) {
              await kv.deleteRecords(QUEUE_TABLE, list.map(item => item.id));
            }
            queuedBySession.delete(sessionId);
          }
        });
      } finally {
        purgingSessions.delete(sessionId);
      }
    },

    getTurnState(sessionId: SessionId): DurableTurnState | undefined {
      const record = readStoredRecord(sessionId);
      return record === undefined ? undefined : redactTurnState(record);
    },

    getWorkingSetStats(): DurableWorkingSetStats {
      return {
        activeCount: records.size,
        storedCount: indexedBackend !== undefined ? indexedBackend.countRecords(unitName, TURNS_TABLE) : records.size,
        ...(coldBootMode !== undefined ? { coldBootMode } : {}),
        ...(coldBootLoadedRows !== undefined ? { coldBootLoadedRows } : {}),
      };
    },

    async close(): Promise<void> {
      await opening?.catch(() => undefined);
      if (closed) return;
      closed = true;
      for (const cancel of [...scheduledTimers]) {
        cancel();
      }
      scheduledTimers.clear();
      await unit?.close();
      unit = undefined;
    },
  };
}
