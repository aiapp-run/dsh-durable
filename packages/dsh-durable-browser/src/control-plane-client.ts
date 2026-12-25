import {
  STORAGE_PAYLOAD_BUDGET,
  readBoundedJsonResponse,
} from '@aiapp-dsh/dsh-durable-core/payload-scan';
import {
  createDurableSessionClient,
  type DurableSessionClient,
  type DurableSessionClientOptions,
} from './session-client.ts';
import {
  createDurableSseClient,
  type DurableSseClient,
  type DurableSseClientOptions,
} from './sse-client.ts';

export class DurableControlPlaneHttpError extends Error {
  readonly status: number;
  readonly code: string;
  readonly body?: unknown;

  constructor(status: number, code: string, body?: unknown) {
    super(`Durable control-plane request failed (${status}: ${code})`);
    this.name = 'DurableControlPlaneHttpError';
    this.status = status;
    this.code = code;
    if (body !== undefined) {
      this.body = body;
    }
  }
}

export interface DurableControlPlaneSubscription {
  getState(): string;
  getLastSeq(): number;
  getLastEntitySeq?(): number | undefined;
  close(): void;
}

export type DurableControlPlaneSubscribeOptions =
  | ({
      readonly transport?: 'ws';
      readonly afterSeq?: number;
      readonly afterEntitySeq?: number;
      readonly wsToken?: string;
    } & Omit<DurableSessionClientOptions, 'url' | 'initialAfterSeq' | 'initialAfterEntitySeq'>)
  | ({
      readonly transport: 'sse';
      readonly afterSeq?: number;
      readonly afterEntitySeq?: number;
    } & Omit<DurableSseClientOptions, 'url' | 'initialAfterSeq' | 'initialAfterEntitySeq'>);

export interface DurableControlPlaneClientOptions {
  readonly baseUrl: string;
  readonly fetch?: typeof globalThis.fetch;
  readonly headers?:
    | Readonly<Record<string, string>>
    | (() => Readonly<Record<string, string>> | Promise<Readonly<Record<string, string>>>);
  readonly maxResponseBytes?: number;
}

export interface DurableControlPlaneCallOptions {
  readonly signal?: AbortSignal;
  readonly headers?: Readonly<Record<string, string>>;
}

export interface DurableControlPlaneClient {
  health(options?: DurableControlPlaneCallOptions): Promise<{ readonly ok: boolean }>;
  listSessions(options?: DurableControlPlaneCallOptions): Promise<{ readonly sessions: readonly unknown[] }>;
  createSession(
    input: { readonly id: string; readonly createdAt?: number; readonly cwd?: string; readonly agentPreset?: string },
    options?: DurableControlPlaneCallOptions,
  ): Promise<{ readonly id: string; readonly createdAt: number }>;
  getSession(
    sessionId: string,
    query?: { readonly afterSeq?: number; readonly limit?: number },
    options?: DurableControlPlaneCallOptions,
  ): Promise<{ readonly snapshot: unknown; readonly events: readonly unknown[] }>;
  deleteSession(
    sessionId: string,
    options?: DurableControlPlaneCallOptions,
  ): Promise<{ readonly deleted: boolean; readonly sessionId: string }>;
  listEntities(
    sessionId: string,
    entityType: string,
    query?: { readonly limit?: number; readonly index?: string; readonly value?: string | number | boolean },
    options?: DurableControlPlaneCallOptions,
  ): Promise<{ readonly entities: readonly Record<string, unknown>[] }>;
  getEntity(
    sessionId: string,
    entityType: string,
    entityId: string,
    options?: DurableControlPlaneCallOptions,
  ): Promise<{ readonly entity: Record<string, unknown> }>;
  putEntity(
    sessionId: string,
    entityType: string,
    entityId: string,
    input: {
      readonly value: unknown;
      readonly expectedRev?: number;
      readonly pluginEvent?: { readonly type: string; readonly data: unknown };
    },
    options?: DurableControlPlaneCallOptions,
  ): Promise<{ readonly entity: Record<string, unknown>; readonly committedEvents: readonly unknown[] }>;
  deleteEntity(
    sessionId: string,
    entityType: string,
    entityId: string,
    query?: { readonly expectedRev?: number },
    options?: DurableControlPlaneCallOptions,
  ): Promise<{ readonly deleted: boolean; readonly entityType: string; readonly entityId: string }>;
  listGlobalEntities(
    entityType: string,
    query?: { readonly limit?: number; readonly index?: string; readonly value?: string | number | boolean },
    options?: DurableControlPlaneCallOptions,
  ): Promise<{ readonly entities: readonly Record<string, unknown>[] }>;
  getGlobalEntity(
    entityType: string,
    entityId: string,
    options?: DurableControlPlaneCallOptions,
  ): Promise<{ readonly entity: Record<string, unknown> }>;
  putGlobalEntity(
    entityType: string,
    entityId: string,
    input: {
      readonly value: unknown;
      readonly expectedRev?: number;
    },
    options?: DurableControlPlaneCallOptions,
  ): Promise<{ readonly entity: Record<string, unknown>; readonly committedEvents: readonly unknown[] }>;
  deleteGlobalEntity(
    entityType: string,
    entityId: string,
    query?: { readonly expectedRev?: number },
    options?: DurableControlPlaneCallOptions,
  ): Promise<{ readonly deleted: boolean; readonly entityType: string; readonly entityId: string }>;
  listEntityChanges(
    sessionId: string,
    query?: { readonly afterEntitySeq?: number; readonly limit?: number },
    options?: DurableControlPlaneCallOptions,
  ): Promise<{
    readonly changes: readonly Record<string, unknown>[];
    readonly nextEntitySeq: number;
    readonly hasMore: boolean;
    readonly truncated: boolean;
  }>;
  listGlobalEntityChanges(
    query?: { readonly afterEntitySeq?: number; readonly limit?: number },
    options?: DurableControlPlaneCallOptions,
  ): Promise<{
    readonly changes: readonly Record<string, unknown>[];
    readonly nextEntitySeq: number;
    readonly hasMore: boolean;
    readonly truncated: boolean;
  }>;
  forkSession(
    sessionId: string,
    input: { readonly newSessionId: string; readonly atSeq?: number; readonly origin?: 'subagent' | 'side' | 'rewind' },
    options?: DurableControlPlaneCallOptions,
  ): Promise<{ readonly newSessionId: string; readonly inheritedEventCount: number; readonly repairedToolCalls: number }>;
  recoverSession(
    sessionId: string,
    options?: DurableControlPlaneCallOptions,
  ): Promise<{ readonly sessionId: string; readonly interruptedToolCalls: number; readonly repaired: boolean }>;
  submitTurn(
    sessionId: string,
    input: { readonly requestId: string; readonly prompt: string; readonly fingerprint?: string },
    options?: DurableControlPlaneCallOptions,
  ): Promise<{ readonly outcome: Record<string, unknown> }>;
  getTurn(
    sessionId: string,
    options?: DurableControlPlaneCallOptions,
  ): Promise<{ readonly turn: Record<string, unknown> | null }>;
  resumeTurn(
    sessionId: string,
    options?: DurableControlPlaneCallOptions,
  ): Promise<{ readonly outcome: Record<string, unknown> }>;
  cancelTurn(
    sessionId: string,
    input?: { readonly reason?: string },
    options?: DurableControlPlaneCallOptions,
  ): Promise<{ readonly cancelled: boolean; readonly state?: Record<string, unknown> }>;
  enqueueInput(
    sessionId: string,
    input: { readonly requestId: string; readonly prompt: string; readonly mode?: 'follow_up' | 'steer' },
    options?: DurableControlPlaneCallOptions,
  ): Promise<{ readonly item: Record<string, unknown> }>;
  listQueue(
    sessionId: string,
    options?: DurableControlPlaneCallOptions,
  ): Promise<{ readonly queue: readonly Record<string, unknown>[] }>;
  signalEvent(
    sessionId: string,
    input: { readonly eventKey: string; readonly payload?: unknown },
    options?: DurableControlPlaneCallOptions,
  ): Promise<{ readonly resolvedCount: number; readonly tasks: readonly Record<string, unknown>[] }>;
  listTasks(
    sessionId: string,
    options?: DurableControlPlaneCallOptions,
  ): Promise<{ readonly tasks: readonly Record<string, unknown>[] }>;
  listSchedules(
    sessionId: string,
    options?: DurableControlPlaneCallOptions,
  ): Promise<{ readonly schedules: readonly Record<string, unknown>[] }>;
  createSchedule(
    sessionId: string,
    input:
      | {
          readonly kind: 'interval';
          readonly key?: string;
          readonly intervalMs: number;
          readonly startAt?: number;
          readonly maxRuns?: number;
          readonly payload?: unknown;
          readonly catchUpPolicy?: 'skip' | 'single';
        }
      | {
          readonly kind: 'cron';
          readonly key?: string;
          readonly cron: string;
          readonly maxRuns?: number;
          readonly payload?: unknown;
        },
    options?: DurableControlPlaneCallOptions,
  ): Promise<{ readonly task: Record<string, unknown> }>;
  cancelSchedule(
    sessionId: string,
    taskId: string,
    options?: DurableControlPlaneCallOptions,
  ): Promise<{ readonly cancelled: boolean; readonly taskId: string }>;
  spawnSubagent(
    sessionId: string,
    input: {
      readonly subagentKey: string;
      readonly prompt: string;
      readonly childSessionId?: string;
      readonly atSeq?: number;
      readonly waitTimeoutMs?: number;
      readonly registerWait?: boolean;
      readonly autoRun?: boolean;
    },
    options?: DurableControlPlaneCallOptions,
  ): Promise<{
    readonly subagent: Record<string, unknown>;
    readonly reused: boolean;
    readonly waitTaskId?: string;
    readonly autoStarted?: boolean;
  }>;
  listSubagents(
    sessionId: string,
    options?: DurableControlPlaneCallOptions,
  ): Promise<{ readonly subagents: readonly Record<string, unknown>[] }>;
  completeSubagent(
    subagentId: string,
    input?: { readonly result?: unknown },
    options?: DurableControlPlaneCallOptions,
  ): Promise<{ readonly subagent: Record<string, unknown> }>;
  failSubagent(
    subagentId: string,
    input: { readonly error: string },
    options?: DurableControlPlaneCallOptions,
  ): Promise<{ readonly subagent: Record<string, unknown> }>;
  compactSession(
    sessionId: string,
    input: { readonly summary: string; readonly startSeq?: number; readonly endSeq?: number; readonly keepRecent?: number },
    options?: DurableControlPlaneCallOptions,
  ): Promise<{ readonly compaction: Record<string, unknown> }>;
  introspect(
    sessionId: string,
    options?: DurableControlPlaneCallOptions,
  ): Promise<{
    readonly session: Record<string, unknown>;
    readonly turn: Record<string, unknown> | null;
    readonly queue: readonly Record<string, unknown>[];
    readonly pendingApprovals: readonly Record<string, unknown>[];
    readonly pendingTasks: readonly Record<string, unknown>[];
    readonly subagents: readonly Record<string, unknown>[];
  }>;
  listPendingApprovals(
    options?: DurableControlPlaneCallOptions,
  ): Promise<{ readonly pending: readonly Record<string, unknown>[] }>;
  decideApproval(
    approvalId: string,
    input: { readonly token: string; readonly decision: 'approve' | 'deny' },
    options?: DurableControlPlaneCallOptions,
  ): Promise<{ readonly id: string; readonly status: string }>;
  cancelApproval(
    approvalId: string,
    input: { readonly token: string },
    options?: DurableControlPlaneCallOptions,
  ): Promise<{ readonly id: string; readonly status: string }>;
  reconcileToolCall(
    input: { readonly callId: string; readonly kind: string; readonly operationId: string; readonly context?: unknown },
    options?: DurableControlPlaneCallOptions,
  ): Promise<{ readonly result: unknown }>;
  connectSession(
    sessionId: string,
    options: Omit<DurableSessionClientOptions, 'url' | 'initialAfterSeq' | 'initialAfterEntitySeq'> & {
      readonly afterSeq?: number;
      readonly afterEntitySeq?: number;
      readonly wsToken?: string;
    },
  ): DurableSessionClient;
  connectSessionSse(
    sessionId: string,
    options?: Omit<DurableSseClientOptions, 'url' | 'initialAfterSeq' | 'initialAfterEntitySeq'> & {
      readonly afterSeq?: number;
      readonly afterEntitySeq?: number;
    },
  ): DurableSseClient;
  subscribeSession(
    sessionId: string,
    options?: DurableControlPlaneSubscribeOptions,
  ): DurableControlPlaneSubscription;
}

function normalizeBaseUrl(raw: string): string {
  const trimmed = raw.trim().replace(/\/+$/, '');
  const parsed = new URL(trimmed);
  if (parsed.protocol !== 'http:' && parsed.protocol !== 'https:') {
    throw new TypeError(`baseUrl must use http: or https:, got "${parsed.protocol}"`);
  }
  return trimmed;
}

function extractErrorCode(status: number, body: unknown): string {
  if (typeof body === 'object' && body !== null) {
    const errField = Reflect.get(body, 'error');
    if (typeof errField === 'string' && errField.length > 0) {
      return errField;
    }
  }
  return `http_${status}`;
}

/**
 * Create a browser-safe HTTP + WebSocket control-plane SDK client targeting
 * `@aiapp-dsh/dsh-durable-cloudflare` or `@aiapp-dsh/dsh-durable-node`.
 */
export function createDurableControlPlaneClient(
  options: DurableControlPlaneClientOptions,
): DurableControlPlaneClient {
  const baseUrl = normalizeBaseUrl(options.baseUrl);
  const fetchImpl = options.fetch ?? globalThis.fetch;
  if (typeof fetchImpl !== 'function') {
    throw new Error('fetch is unavailable; pass DurableControlPlaneClientOptions.fetch');
  }
  const maxResponseBytes = options.maxResponseBytes ?? STORAGE_PAYLOAD_BUDGET.maxStringBytes;
  if (!Number.isSafeInteger(maxResponseBytes) || maxResponseBytes < 1) {
    throw new RangeError(`maxResponseBytes must be a positive safe integer, got ${String(maxResponseBytes)}`);
  }

  const resolveHeaders = async (
    extra?: Readonly<Record<string, string>>,
    hasBody = false,
  ): Promise<Record<string, string>> => {
    const base =
      typeof options.headers === 'function'
        ? await options.headers()
        : (options.headers ?? {});
    return {
      ...base,
      ...(hasBody ? { 'content-type': 'application/json' } : {}),
      ...(extra ?? {}),
    };
  };

  const requestJson = async <T>(
    method: string,
    path: string,
    body: unknown,
    callOptions?: DurableControlPlaneCallOptions,
  ): Promise<T> => {
    const hasBody = body !== undefined;
    const headers = await resolveHeaders(callOptions?.headers, hasBody);
    const response = await fetchImpl(`${baseUrl}${path}`, {
      method,
      headers,
      ...(hasBody ? { body: JSON.stringify(body) } : {}),
      ...(callOptions?.signal !== undefined ? { signal: callOptions.signal } : {}),
    });
    const parsed = await readBoundedJsonResponse(response, maxResponseBytes);
    if (!response.ok) {
      throw new DurableControlPlaneHttpError(response.status, extractErrorCode(response.status, parsed), parsed);
    }
    return parsed as T;
  };

  const enc = (segment: string): string => encodeURIComponent(segment);

  return {
    health(callOptions) {
      return requestJson('GET', '/health', undefined, callOptions);
    },
    listSessions(callOptions) {
      return requestJson('GET', '/sessions', undefined, callOptions);
    },
    createSession(input, callOptions) {
      return requestJson('POST', '/sessions', input, callOptions);
    },
    getSession(sessionId, query, callOptions) {
      const params = new URLSearchParams();
      if (query?.afterSeq !== undefined) params.set('afterSeq', String(query.afterSeq));
      if (query?.limit !== undefined) params.set('limit', String(query.limit));
      const qs = params.toString();
      return requestJson('GET', `/sessions/${enc(sessionId)}${qs.length > 0 ? `?${qs}` : ''}`, undefined, callOptions);
    },
    deleteSession(sessionId, callOptions) {
      return requestJson('DELETE', `/sessions/${enc(sessionId)}`, undefined, callOptions);
    },
    listEntities(sessionId, entityType, query, callOptions) {
      const params = new URLSearchParams();
      if (query?.limit !== undefined) params.set('limit', String(query.limit));
      if (query?.index !== undefined) params.set('index', query.index);
      if (query?.value !== undefined) params.set('value', String(query.value));
      const qs = params.toString();
      return requestJson(
        'GET',
        `/sessions/${enc(sessionId)}/entities/${enc(entityType)}${qs.length > 0 ? `?${qs}` : ''}`,
        undefined,
        callOptions,
      );
    },
    getEntity(sessionId, entityType, entityId, callOptions) {
      return requestJson(
        'GET',
        `/sessions/${enc(sessionId)}/entities/${enc(entityType)}/${enc(entityId)}`,
        undefined,
        callOptions,
      );
    },
    putEntity(sessionId, entityType, entityId, input, callOptions) {
      return requestJson(
        'PUT',
        `/sessions/${enc(sessionId)}/entities/${enc(entityType)}/${enc(entityId)}`,
        input,
        callOptions,
      );
    },
    deleteEntity(sessionId, entityType, entityId, query, callOptions) {
      const params = new URLSearchParams();
      if (query?.expectedRev !== undefined) params.set('expectedRev', String(query.expectedRev));
      const qs = params.toString();
      return requestJson(
        'DELETE',
        `/sessions/${enc(sessionId)}/entities/${enc(entityType)}/${enc(entityId)}${qs.length > 0 ? `?${qs}` : ''}`,
        undefined,
        callOptions,
      );
    },
    listGlobalEntities(entityType, query, callOptions) {
      const params = new URLSearchParams();
      if (query?.limit !== undefined) params.set('limit', String(query.limit));
      if (query?.index !== undefined) params.set('index', query.index);
      if (query?.value !== undefined) params.set('value', String(query.value));
      const qs = params.toString();
      return requestJson(
        'GET',
        `/entities/${enc(entityType)}${qs.length > 0 ? `?${qs}` : ''}`,
        undefined,
        callOptions,
      );
    },
    getGlobalEntity(entityType, entityId, callOptions) {
      return requestJson(
        'GET',
        `/entities/${enc(entityType)}/${enc(entityId)}`,
        undefined,
        callOptions,
      );
    },
    putGlobalEntity(entityType, entityId, input, callOptions) {
      return requestJson(
        'PUT',
        `/entities/${enc(entityType)}/${enc(entityId)}`,
        input,
        callOptions,
      );
    },
    deleteGlobalEntity(entityType, entityId, query, callOptions) {
      const params = new URLSearchParams();
      if (query?.expectedRev !== undefined) params.set('expectedRev', String(query.expectedRev));
      const qs = params.toString();
      return requestJson(
        'DELETE',
        `/entities/${enc(entityType)}/${enc(entityId)}${qs.length > 0 ? `?${qs}` : ''}`,
        undefined,
        callOptions,
      );
    },
    listEntityChanges(sessionId, query, callOptions) {
      const params = new URLSearchParams();
      if (query?.afterEntitySeq !== undefined) params.set('afterEntitySeq', String(query.afterEntitySeq));
      if (query?.limit !== undefined) params.set('limit', String(query.limit));
      const qs = params.toString();
      return requestJson(
        'GET',
        `/sessions/${enc(sessionId)}/entity-changes${qs.length > 0 ? `?${qs}` : ''}`,
        undefined,
        callOptions,
      );
    },
    listGlobalEntityChanges(query, callOptions) {
      const params = new URLSearchParams();
      if (query?.afterEntitySeq !== undefined) params.set('afterEntitySeq', String(query.afterEntitySeq));
      if (query?.limit !== undefined) params.set('limit', String(query.limit));
      const qs = params.toString();
      return requestJson(
        'GET',
        `/entity-changes${qs.length > 0 ? `?${qs}` : ''}`,
        undefined,
        callOptions,
      );
    },
    forkSession(sessionId, input, callOptions) {
      return requestJson('POST', `/sessions/${enc(sessionId)}/fork`, input, callOptions);
    },
    recoverSession(sessionId, callOptions) {
      return requestJson('POST', `/sessions/${enc(sessionId)}/recover`, {}, callOptions);
    },
    submitTurn(sessionId, input, callOptions) {
      return requestJson('POST', `/sessions/${enc(sessionId)}/turns`, input, callOptions);
    },
    getTurn(sessionId, callOptions) {
      return requestJson('GET', `/sessions/${enc(sessionId)}/turn`, undefined, callOptions);
    },
    resumeTurn(sessionId, callOptions) {
      return requestJson('POST', `/sessions/${enc(sessionId)}/turns/resume`, {}, callOptions);
    },
    cancelTurn(sessionId, input, callOptions) {
      return requestJson('POST', `/sessions/${enc(sessionId)}/turns/cancel`, input ?? {}, callOptions);
    },
    enqueueInput(sessionId, input, callOptions) {
      return requestJson('POST', `/sessions/${enc(sessionId)}/queue`, input, callOptions);
    },
    listQueue(sessionId, callOptions) {
      return requestJson('GET', `/sessions/${enc(sessionId)}/queue`, undefined, callOptions);
    },
    signalEvent(sessionId, input, callOptions) {
      return requestJson('POST', `/sessions/${enc(sessionId)}/events/signal`, input, callOptions);
    },
    listTasks(sessionId, callOptions) {
      return requestJson('GET', `/sessions/${enc(sessionId)}/tasks`, undefined, callOptions);
    },
    listSchedules(sessionId, callOptions) {
      return requestJson('GET', `/sessions/${enc(sessionId)}/schedules`, undefined, callOptions);
    },
    createSchedule(sessionId, input, callOptions) {
      return requestJson('POST', `/sessions/${enc(sessionId)}/schedules`, input, callOptions);
    },
    cancelSchedule(sessionId, taskId, callOptions) {
      return requestJson('DELETE', `/sessions/${enc(sessionId)}/schedules/${enc(taskId)}`, undefined, callOptions);
    },
    spawnSubagent(sessionId, input, callOptions) {
      return requestJson('POST', `/sessions/${enc(sessionId)}/subagents`, input, callOptions);
    },
    listSubagents(sessionId, callOptions) {
      return requestJson('GET', `/sessions/${enc(sessionId)}/subagents`, undefined, callOptions);
    },
    completeSubagent(subagentId, input, callOptions) {
      return requestJson('POST', `/subagents/${enc(subagentId)}/complete`, input ?? {}, callOptions);
    },
    failSubagent(subagentId, input, callOptions) {
      return requestJson('POST', `/subagents/${enc(subagentId)}/fail`, input, callOptions);
    },
    compactSession(sessionId, input, callOptions) {
      return requestJson('POST', `/sessions/${enc(sessionId)}/compact`, input, callOptions);
    },
    introspect(sessionId, callOptions) {
      return requestJson('GET', `/sessions/${enc(sessionId)}/introspect`, undefined, callOptions);
    },
    listPendingApprovals(callOptions) {
      return requestJson('GET', '/approvals/pending', undefined, callOptions);
    },
    decideApproval(approvalId, input, callOptions) {
      return requestJson('POST', `/approvals/${enc(approvalId)}/decide`, input, callOptions);
    },
    cancelApproval(approvalId, input, callOptions) {
      return requestJson('POST', `/approvals/${enc(approvalId)}/cancel`, input, callOptions);
    },
    reconcileToolCall(input, callOptions) {
      return requestJson('POST', '/policy/reconcile', input, callOptions);
    },
    connectSession(sessionId, wsOptions) {
      const { afterSeq, afterEntitySeq, wsToken, ...sessionOptions } = wsOptions;
      const buildWsUrl = (nextSeq: number, nextEntitySeq?: number): string => {
        const wsUrl = new URL(`${baseUrl}/sessions/${enc(sessionId)}/ws`);
        wsUrl.protocol = wsUrl.protocol === 'https:' ? 'wss:' : 'ws:';
        wsUrl.searchParams.set('afterSeq', String(nextSeq));
        if (nextEntitySeq !== undefined) {
          wsUrl.searchParams.set('afterEntitySeq', String(nextEntitySeq));
        }
        if (wsToken !== undefined && wsToken.length > 0) {
          wsUrl.searchParams.set('token', wsToken);
        }
        return wsUrl.toString();
      };
      return createDurableSessionClient({
        ...sessionOptions,
        ...(afterSeq !== undefined ? { initialAfterSeq: afterSeq } : {}),
        ...(afterEntitySeq !== undefined ? { initialAfterEntitySeq: afterEntitySeq } : {}),
        url: buildWsUrl,
      });
    },
    connectSessionSse(sessionId, sseOptions = {}) {
      const { afterSeq, afterEntitySeq, ...rest } = sseOptions;
      const buildSseUrl = (nextSeq: number, nextEntitySeq?: number): string => {
        const sseUrl = new URL(`${baseUrl}/sessions/${enc(sessionId)}/events`);
        sseUrl.searchParams.set('afterSeq', String(nextSeq));
        if (nextEntitySeq !== undefined) {
          sseUrl.searchParams.set('afterEntitySeq', String(nextEntitySeq));
        }
        return sseUrl.toString();
      };
      return createDurableSseClient({
        ...rest,
        fetch: rest.fetch ?? fetchImpl,
        headers: rest.headers ?? options.headers,
        ...(afterSeq !== undefined ? { initialAfterSeq: afterSeq } : {}),
        ...(afterEntitySeq !== undefined ? { initialAfterEntitySeq: afterEntitySeq } : {}),
        url: buildSseUrl,
      });
    },
    subscribeSession(sessionId, subOptions = {}) {
      if (subOptions.transport === 'sse') {
        const { transport: _t, ...sseOpts } = subOptions;
        const sse = this.connectSessionSse(sessionId, sseOpts);
        return {
          getState: () => sse.state,
          getLastSeq: () => sse.nextSeq,
          getLastEntitySeq: () => sse.nextEntitySeq,
          close: () => sse.close(),
        };
      }
      const { transport: _t, ...wsOpts } = subOptions;
      const ws = this.connectSession(sessionId, wsOpts);
      return {
        getState: () => ws.state,
        getLastSeq: () => ws.nextSeq,
        getLastEntitySeq: () => ws.nextEntitySeq,
        close: () => ws.close(),
      };
    },
  };
}
