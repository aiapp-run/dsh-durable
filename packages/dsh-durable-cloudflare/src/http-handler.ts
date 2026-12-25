import type { WebSocket as CfWebSocket } from '@cloudflare/workers-types';
import {
  FORBIDDEN_PROTOTYPE_KEYS,
  ToolApprovalError,
  parseSafeJson,
  type DurablePolicyRuntime,
  type DurableToolApprovalLedger,
  type SessionEventStream,
} from '@aiapp-dsh/dsh-durable-core';
import {
  SessionAlreadyExistsError,
  SessionAlreadyOwnedError,
  SessionPersistenceNotFoundError,
} from '@deepseek-ai/dsh-session-persistence';
import type { DshDurableObjectRuntime } from './do-harness.ts';

type SessionId = Parameters<SessionEventStream['publish']>[0];

export interface DshDurableObjectFetchHandlerOptions {
  readonly runtime: Pick<DshDurableObjectRuntime, 'sessionPersistence' | 'durableHarness' | 'websocketBridge'> & {
    readonly approvals?: Pick<DurableToolApprovalLedger, 'listPending' | 'decide' | 'cancel'>;
    readonly policy?: Pick<DurablePolicyRuntime, 'reconcileToolCall'>;
  };
  readonly maxBodyBytes?: number;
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

function parseNonNegativeSafeIntParam(raw: string | null, fallback: number): number | undefined {
  if (raw === null) return fallback;
  if (!/^[0-9]+$/.test(raw)) return undefined;
  const num = Number(raw);
  return Number.isSafeInteger(num) && num >= 0 ? num : undefined;
}

function decodeSegment(segment: string): string | undefined {
  try {
    const decoded = decodeURIComponent(segment);
    return decoded.length > 0 ? decoded : undefined;
  } catch {
    return undefined;
  }
}

async function readBoundedRequestJson(
  request: Request,
  maxBodyBytes: number,
): Promise<
  | { readonly ok: true; readonly value: Record<string, unknown> }
  | { readonly ok: false; readonly status: number; readonly error: string }
> {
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
 * {@link DshDurableObjectRuntime} for session listing, inspection, WebSocket
 * attach/resume upgrades, checkpoint forking, and crash recovery.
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

  const { sessionPersistence, durableHarness, websocketBridge, approvals, policy } = options.runtime;

  const mapApprovalError = (error: ToolApprovalError): Response => {
    switch (error.reason) {
      case 'unknown-approval':
        return jsonResponse(404, { error: error.reason });
      case 'token-mismatch':
        return jsonResponse(403, { error: error.reason });
      case 'invalid-transition':
      case 'already-consumed':
      case 'not-redeemable':
        return jsonResponse(409, { error: error.reason });
      case 'invalid-request':
      case 'ledger-at-capacity':
        return jsonResponse(400, { error: error.reason });
    }
  };

  return async (request: Request): Promise<Response> => {
    let url: URL;
    try {
      url = new URL(request.url);
    } catch {
      return jsonResponse(400, { error: 'invalid_url' });
    }
    const segments = url.pathname.split('/').filter(Boolean);
    const method = request.method.toUpperCase();

    if (segments.length === 1 && segments[0] === 'health') {
      if (method !== 'GET') return jsonResponse(405, { error: 'method_not_allowed' });
      return jsonResponse(200, { ok: true });
    }

    if (segments.length === 1 && segments[0] === 'sessions') {
      if (method === 'GET') {
        const sessions = await sessionPersistence.list();
        return jsonResponse(200, { sessions });
      }
      if (method === 'POST') {
        const body = await readBoundedRequestJson(request, maxBodyBytes);
        if (!body.ok) {
          return jsonResponse(body.status, { error: body.error });
        }
        const idRaw = Reflect.get(body.value, 'id');
        if (typeof idRaw !== 'string' || idRaw.length === 0) {
          return jsonResponse(400, { error: 'invalid_session_id' });
        }
        const createdAtRaw = Reflect.get(body.value, 'createdAt');
        if (
          createdAtRaw !== undefined &&
          (typeof createdAtRaw !== 'number' || !Number.isSafeInteger(createdAtRaw) || createdAtRaw < 0)
        ) {
          return jsonResponse(400, { error: 'invalid_created_at' });
        }
        const cwdRaw = Reflect.get(body.value, 'cwd');
        if (cwdRaw !== undefined && typeof cwdRaw !== 'string') {
          return jsonResponse(400, { error: 'invalid_cwd' });
        }
        const agentPresetRaw = Reflect.get(body.value, 'agentPreset');
        if (agentPresetRaw !== undefined && typeof agentPresetRaw !== 'string') {
          return jsonResponse(400, { error: 'invalid_agent_preset' });
        }

        const createdAt = createdAtRaw ?? Date.now();
        try {
          const handle = await sessionPersistence.create({
            version: 4,
            id: idRaw as SessionId,
            createdAt,
            isSeeded: false,
            ...(cwdRaw !== undefined ? { cwd: cwdRaw } : {}),
            ...(agentPresetRaw !== undefined ? { agentPreset: agentPresetRaw } : {}),
          });
          await handle.close();
          return jsonResponse(201, { id: idRaw, createdAt });
        } catch (error) {
          if (error instanceof SessionAlreadyExistsError) {
            return jsonResponse(409, { error: 'session_already_exists' });
          }
          if (error instanceof TypeError || error instanceof RangeError) {
            return jsonResponse(400, { error: error.message });
          }
          throw error;
        }
      }
      return jsonResponse(405, { error: 'method_not_allowed' });
    }

    if (segments.length >= 2 && segments[0] === 'sessions') {
      const rawSessionId = decodeSegment(segments[1]!);
      if (rawSessionId === undefined) {
        return jsonResponse(400, { error: 'invalid_session_id' });
      }
      const sessionId = rawSessionId as SessionId;

      if (segments.length === 2) {
        if (method !== 'GET') return jsonResponse(405, { error: 'method_not_allowed' });
        const afterSeq = parseNonNegativeSafeIntParam(url.searchParams.get('afterSeq'), 0);
        if (afterSeq === undefined) {
          return jsonResponse(400, { error: 'invalid_after_seq' });
        }
        const snapshot = await sessionPersistence.stat(sessionId);
        if (snapshot === undefined) {
          return jsonResponse(404, { error: 'session_not_found' });
        }
        const handle = await sessionPersistence.open(sessionId, 'read');
        try {
          const slice = await handle.read(afterSeq);
          return jsonResponse(200, { snapshot, events: slice.events });
        } finally {
          await handle.close();
        }
      }

      if (segments.length === 3 && segments[2] === 'ws') {
        if (method !== 'GET') return jsonResponse(405, { error: 'method_not_allowed' });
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
        const snapshot = await sessionPersistence.stat(sessionId);
        if (snapshot === undefined) {
          return jsonResponse(404, { error: 'session_not_found' });
        }
        const pair = createPair();
        await websocketBridge.attachSocket(pair.server, sessionId, afterSeq);
        return createUpgrade(pair.client);
      }

      if (segments.length === 3 && segments[2] === 'fork') {
        if (method !== 'POST') return jsonResponse(405, { error: 'method_not_allowed' });
        const body = await readBoundedRequestJson(request, maxBodyBytes);
        if (!body.ok) {
          return jsonResponse(body.status, { error: body.error });
        }
        const newSessionIdRaw = Reflect.get(body.value, 'newSessionId');
        if (typeof newSessionIdRaw !== 'string' || newSessionIdRaw.length === 0) {
          return jsonResponse(400, { error: 'invalid_new_session_id' });
        }
        const atSeqRaw = Reflect.get(body.value, 'atSeq');
        if (atSeqRaw !== undefined && (typeof atSeqRaw !== 'number' || !Number.isSafeInteger(atSeqRaw) || atSeqRaw < 0)) {
          return jsonResponse(400, { error: 'invalid_at_seq' });
        }
        const originRaw = Reflect.get(body.value, 'origin');
        if (originRaw !== undefined && originRaw !== 'subagent' && originRaw !== 'side' && originRaw !== 'rewind') {
          return jsonResponse(400, { error: 'invalid_origin' });
        }

        try {
          const forked = await durableHarness.forkSession({
            sourceSessionId: sessionId,
            newSessionId: newSessionIdRaw as SessionId,
            ...(atSeqRaw !== undefined ? { atSeq: atSeqRaw } : {}),
            ...(originRaw !== undefined ? { origin: originRaw } : {}),
          });
          try {
            return jsonResponse(201, {
              newSessionId: newSessionIdRaw,
              inheritedEventCount: forked.inheritedEventCount,
              repairedToolCalls: forked.repairedToolCalls,
            });
          } finally {
            await forked.handle.close();
          }
        } catch (error) {
          if (error instanceof SessionPersistenceNotFoundError) {
            return jsonResponse(404, { error: 'session_not_found' });
          }
          if (error instanceof SessionAlreadyExistsError) {
            return jsonResponse(409, { error: 'session_already_exists' });
          }
          if (error instanceof RangeError) {
            return jsonResponse(400, { error: error.message });
          }
          throw error;
        }
      }

      if (segments.length === 3 && segments[2] === 'recover') {
        if (method !== 'POST') return jsonResponse(405, { error: 'method_not_allowed' });
        try {
          const recovered = await durableHarness.recoverSession(sessionId);
          try {
            await recovered.applyRepair();
            return jsonResponse(200, {
              sessionId,
              interruptedToolCalls: recovered.interruptedToolCalls,
              repaired: recovered.repairClosers.length > 0,
            });
          } finally {
            await recovered.handle.close();
          }
        } catch (error) {
          if (error instanceof SessionPersistenceNotFoundError) {
            return jsonResponse(404, { error: 'session_not_found' });
          }
          if (error instanceof SessionAlreadyOwnedError) {
            return jsonResponse(409, { error: 'session_already_owned' });
          }
          throw error;
        }
      }
    }

    if (segments.length === 2 && segments[0] === 'approvals' && segments[1] === 'pending') {
      if (method !== 'GET') return jsonResponse(405, { error: 'method_not_allowed' });
      if (approvals === undefined) return jsonResponse(501, { error: 'approvals_unavailable' });
      const pending = approvals.listPending().map(grant => ({
        id: grant.id,
        request: grant.request,
        status: grant.status,
        createdAt: grant.createdAt,
        expiresAt: grant.expiresAt,
      }));
      return jsonResponse(200, { pending });
    }

    if (segments.length === 3 && segments[0] === 'approvals' && (segments[2] === 'decide' || segments[2] === 'cancel')) {
      if (method !== 'POST') return jsonResponse(405, { error: 'method_not_allowed' });
      if (approvals === undefined) return jsonResponse(501, { error: 'approvals_unavailable' });
      const approvalId = decodeSegment(segments[1]!);
      if (approvalId === undefined) return jsonResponse(400, { error: 'invalid_approval_id' });

      const body = await readBoundedRequestJson(request, maxBodyBytes);
      if (!body.ok) return jsonResponse(body.status, { error: body.error });
      const tokenRaw = Reflect.get(body.value, 'token');
      if (typeof tokenRaw !== 'string' || tokenRaw.length === 0) {
        return jsonResponse(400, { error: 'invalid_token' });
      }

      if (segments[2] === 'decide') {
        const decisionRaw = Reflect.get(body.value, 'decision');
        if (decisionRaw !== 'approve' && decisionRaw !== 'deny') {
          return jsonResponse(400, { error: 'invalid_decision' });
        }
        try {
          const updated = await approvals.decide(approvalId, tokenRaw, decisionRaw);
          return jsonResponse(200, { id: updated.id, status: updated.status });
        } catch (error) {
          if (error instanceof ToolApprovalError) return mapApprovalError(error);
          throw error;
        }
      }

      try {
        const updated = await approvals.cancel(approvalId, tokenRaw);
        return jsonResponse(200, { id: updated.id, status: updated.status });
      } catch (error) {
        if (error instanceof ToolApprovalError) return mapApprovalError(error);
        throw error;
      }
    }

    if (segments.length === 2 && segments[0] === 'policy' && segments[1] === 'reconcile') {
      if (method !== 'POST') return jsonResponse(405, { error: 'method_not_allowed' });
      if (policy === undefined) return jsonResponse(501, { error: 'policy_unavailable' });
      const body = await readBoundedRequestJson(request, maxBodyBytes);
      if (!body.ok) return jsonResponse(body.status, { error: body.error });

      const callIdRaw = Reflect.get(body.value, 'callId');
      const kindRaw = Reflect.get(body.value, 'kind');
      const operationIdRaw = Reflect.get(body.value, 'operationId');
      if (
        typeof callIdRaw !== 'string' ||
        callIdRaw.length === 0 ||
        typeof kindRaw !== 'string' ||
        kindRaw.length === 0 ||
        typeof operationIdRaw !== 'string' ||
        operationIdRaw.length === 0
      ) {
        return jsonResponse(400, { error: 'invalid_reconcile_payload' });
      }
      const contextRaw = Reflect.get(body.value, 'context');
      try {
        const result = await policy.reconcileToolCall(callIdRaw, kindRaw, operationIdRaw, contextRaw);
        return jsonResponse(200, { result });
      } catch (error) {
        if (error instanceof Error && error.message.startsWith('Cannot reconcile unknown tool callId:')) {
          return jsonResponse(404, { error: 'unknown_tool_call' });
        }
        throw error;
      }
    }

    return jsonResponse(404, { error: 'not_found' });
  };
}
