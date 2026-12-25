import type { WebSocket as CfWebSocket } from '@cloudflare/workers-types';
import {
  FORBIDDEN_PROTOTYPE_KEYS,
  compactSession,
  decodeRouteSegment,
  dispatchControlPlaneRequest,
  isSessionAuthorized,
  parseNonNegativeSafeIntParam,
  parseSafeJson,
  type ControlPlaneAuthResult,
  type ControlPlaneAuthScope,
  type ControlPlaneBodyResult,
  type DurableEntityStore,
  type DurableObserver,
  type DurablePolicyRuntime,
  type DurableSubagentCoordinator,
  type DurableTaskScheduler,
  type DurableToolApprovalLedger,
  type DurableTurnRunner,
  type SessionEventStream,
} from '@aiapp-dsh/dsh-durable-core';
import type { DshDurableObjectRuntime } from './do-harness.ts';

type SessionId = Parameters<SessionEventStream['publish']>[0];

export interface DshDurableObjectFetchHandlerOptions {
  readonly runtime: Pick<DshDurableObjectRuntime, 'sessionPersistence' | 'durableHarness' | 'websocketBridge'> & {
    readonly approvals?: {
      get?: DurableToolApprovalLedger['get'];
      listPending(sessionId?: string): ReturnType<DurableToolApprovalLedger['listPending']>;
      decide: DurableToolApprovalLedger['decide'];
      cancel: DurableToolApprovalLedger['cancel'];
      purgeSession?: DurableToolApprovalLedger['purgeSession'];
    };
    readonly policy?: Pick<DurablePolicyRuntime, 'reconcileToolCall'> & {
      readonly toolReplay?: Pick<DurablePolicyRuntime['toolReplay'], 'getCallSessionId'>;
    };
    readonly scheduler?: Pick<DurableTaskScheduler, 'signalEvent' | 'listPending' | 'listTasks'> & {
      purgeSession?: DurableTaskScheduler['purgeSession'];
    };
    readonly subagents?: Pick<DurableSubagentCoordinator, 'spawn' | 'complete' | 'fail' | 'cancel' | 'get' | 'listByParent'> & {
      purgeSession?: DurableSubagentCoordinator['purgeSession'];
    };
    readonly entityStore?: DurableEntityStore;
    readonly observer?: DurableObserver;
    readonly turnRunner?: Pick<
      DurableTurnRunner,
      'submitTurn' | 'resumeTurn' | 'cancelTurn' | 'enqueueInput' | 'listQueue' | 'getTurnState'
    > & {
      purgeSession?: DurableTurnRunner['purgeSession'];
    };
  };
  readonly maxBodyBytes?: number;
  readonly authorize?: (request: Request) => Promise<ControlPlaneAuthResult> | ControlPlaneAuthResult;
  readonly createWebSocketPair?: () => { readonly client: CfWebSocket; readonly server: CfWebSocket };
  readonly createUpgradeResponse?: (client: CfWebSocket) => Response;
}

export type DshDurableObjectFetchHandler = (request: Request) => Promise<Response>;

const DEFAULT_MAX_BODY_BYTES = 65_536;
const utf8Decoder = new TextDecoder('utf-8', { fatal: true, ignoreBOM: false });

function jsonResponse(status: number, body: unknown): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: {
      'content-type': 'application/json; charset=utf-8',
      'cache-control': 'no-store',
      'x-content-type-options': 'nosniff',
    },
  });
}

function isPlainRecord(value: unknown): value is Record<string, unknown> {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) return false;
  for (const key of Object.getOwnPropertyNames(value)) {
    if (FORBIDDEN_PROTOTYPE_KEYS.has(key)) return false;
  }
  return true;
}

async function readBoundedRequestJson(request: Request, maxBodyBytes: number): Promise<ControlPlaneBodyResult> {
  const declared = request.headers.get('content-length')?.trim();
  if (declared !== undefined) {
    if (!/^[0-9]+$/.test(declared)) {
      await request.body?.cancel().catch(() => undefined);
      return { ok: false, status: 400, error: 'malformed_content_length' };
    }
    const declaredBytes = Number(declared);
    if (!Number.isSafeInteger(declaredBytes) || declaredBytes > maxBodyBytes) {
      await request.body?.cancel().catch(() => undefined);
      return { ok: false, status: 413, error: 'payload_too_large' };
    }
  }

  if (request.body === null) {
    return { ok: true, value: {} };
  }

  const reader = request.body.getReader();
  const chunks: Uint8Array[] = [];
  let total = 0;
  try {
    for (;;) {
      const next = await reader.read();
      if (next.done) break;
      total += next.value.byteLength;
      if (total > maxBodyBytes) {
        await reader.cancel().catch(() => undefined);
        return { ok: false, status: 413, error: 'payload_too_large' };
      }
      chunks.push(next.value);
    }
  } catch {
    await reader.cancel().catch(() => undefined);
    return { ok: false, status: 400, error: 'body_read_failed' };
  } finally {
    reader.releaseLock();
  }

  if (total === 0) {
    return { ok: true, value: {} };
  }

  const merged = new Uint8Array(total);
  let offset = 0;
  for (const chunk of chunks) {
    merged.set(chunk, offset);
    offset += chunk.byteLength;
  }

  let text: string;
  try {
    text = utf8Decoder.decode(merged);
  } catch {
    return { ok: false, status: 400, error: 'invalid_utf8' };
  }

  let parsed: unknown;
  try {
    parsed = parseSafeJson(text);
  } catch {
    return { ok: false, status: 400, error: 'invalid_json' };
  }

  if (!isPlainRecord(parsed)) {
    return { ok: false, status: 400, error: 'expected_json_object' };
  }

  return { ok: true, value: parsed };
}

/**
 * Create a Cloudflare Durable Object HTTP/WebSocket control-plane handler over
 * {@link DshDurableObjectRuntime} for session lifecycle, WebSocket attach/resume
 * upgrades, checkpoint forking, crash recovery, approvals, and policy reconciliation.
 */
export function createDshDurableObjectFetchHandler(
  options: DshDurableObjectFetchHandlerOptions,
): DshDurableObjectFetchHandler {
  const maxBodyBytes = options.maxBodyBytes ?? DEFAULT_MAX_BODY_BYTES;
  if (!Number.isSafeInteger(maxBodyBytes) || maxBodyBytes < 1) {
    throw new RangeError(`maxBodyBytes must be a positive safe integer, got ${String(maxBodyBytes)}`);
  }

  const createPair =
    options.createWebSocketPair ??
    (() => {
      const pairCtor: unknown = Reflect.get(globalThis, 'WebSocketPair');
      if (typeof pairCtor !== 'function') {
        throw new Error('Global WebSocketPair is unavailable; pass options.createWebSocketPair');
      }
      const pair: unknown = Reflect.construct(pairCtor, []);
      const client = Reflect.get(pair as object, '0') as CfWebSocket;
      const server = Reflect.get(pair as object, '1') as CfWebSocket;
      return { client, server };
    });

  const createUpgrade =
    options.createUpgradeResponse ??
    ((client: CfWebSocket) => new Response(null, Object.assign({ status: 101 }, { webSocket: client })));

  const { sessionPersistence, durableHarness, websocketBridge, approvals, policy, scheduler, subagents, entityStore, observer, turnRunner } = options.runtime;

  return async (request: Request): Promise<Response> => {
    let authScope: ControlPlaneAuthScope | undefined;
    if (options.authorize !== undefined) {
      let authDecision: ControlPlaneAuthResult;
      try {
        authDecision = await options.authorize(request);
      } catch {
        return jsonResponse(403, { error: 'authorization_failed' });
      }
      if (!authDecision.ok) {
        return jsonResponse(authDecision.status ?? 403, { error: authDecision.error ?? 'unauthorized' });
      }
      authScope = authDecision;
    }
    let url: URL;
    try {
      url = new URL(request.url);
    } catch {
      return jsonResponse(400, { error: 'invalid_url' });
    }
    const segments = url.pathname.split('/').filter(Boolean);
    const method = request.method.toUpperCase();

    if (segments.length === 3 && segments[0] === 'sessions' && segments[2] === 'ws') {
      if (method !== 'GET') return jsonResponse(405, { error: 'method_not_allowed' });
      const rawSessionId = decodeRouteSegment(segments[1]!);
      if (rawSessionId === undefined) return jsonResponse(400, { error: 'invalid_session_id' });
      if (!isSessionAuthorized(authScope, rawSessionId)) {
        return jsonResponse(403, { error: 'forbidden' });
      }
      const upgrade = request.headers.get('upgrade');
      if (upgrade === null || upgrade.trim().toLowerCase() !== 'websocket') {
        return jsonResponse(426, { error: 'upgrade_required' });
      }
      if (websocketBridge === undefined) {
        return jsonResponse(501, { error: 'websocket_bridge_unavailable' });
      }
      const afterSeq = parseNonNegativeSafeIntParam(url.searchParams.get('afterSeq'), 0);
      if (afterSeq === undefined) {
        return jsonResponse(400, { error: 'invalid_after_seq' });
      }
      const rawAfterEntitySeq = url.searchParams.get('afterEntitySeq');
      let afterEntitySeq: number | undefined;
      if (rawAfterEntitySeq !== null) {
        afterEntitySeq = parseNonNegativeSafeIntParam(rawAfterEntitySeq, 0);
        if (afterEntitySeq === undefined) {
          return jsonResponse(400, { error: 'invalid_after_entity_seq' });
        }
      }
      const sessionId = rawSessionId as SessionId;
      const snapshot = await sessionPersistence.stat(sessionId);
      if (snapshot === undefined) {
        return jsonResponse(404, { error: 'session_not_found' });
      }
      const pair = createPair();
      try {
        await websocketBridge.attachSocket(pair.server, sessionId, afterSeq, afterEntitySeq);
      } catch (error) {
        try {
          pair.server.close(1011, 'attach_failed');
        } catch {
          // Ignore close errors if socket is already closed.
        }
        throw error;
      }
      return createUpgrade(pair.client);
    }

    const query: Record<string, string | undefined> = Object.create(null);
    for (const [key, val] of url.searchParams.entries()) {
      if (!FORBIDDEN_PROTOTYPE_KEYS.has(key)) {
        query[key] = val;
      }
    }

    const result = await dispatchControlPlaneRequest(
      {
        sessionPersistence,
        durableHarness,
        ...(approvals !== undefined ? { approvals } : {}),
        ...(policy !== undefined ? { policy } : {}),
        ...(scheduler !== undefined ? { scheduler } : {}),
        ...(subagents !== undefined ? { subagents } : {}),
        ...(entityStore !== undefined ? { entities: entityStore } : {}),
        compact: compactInput =>
          compactSession({
            sessionPersistence,
            durableHarness,
            ...(observer !== undefined ? { observer } : {}),
            ...compactInput,
          }),
        ...(turnRunner !== undefined ? { turns: turnRunner } : {}),
      },
      {
        method,
        pathname: url.pathname,
        query,
        ...(authScope !== undefined ? { auth: authScope } : {}),
        readJsonBody: () => readBoundedRequestJson(request, maxBodyBytes),
      },
    );
    return jsonResponse(result.status, result.body);
  };
}
