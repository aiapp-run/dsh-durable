import { createServer, type IncomingMessage, type Server, type ServerResponse } from 'node:http';
import type { AddressInfo } from 'node:net';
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
import type { NodeDurableRuntime } from './node-runtime.ts';

type SessionId = Parameters<SessionEventStream['publish']>[0];

export interface NodeDurableHttpServerOptions {
  readonly runtime: Pick<NodeDurableRuntime, 'sessionPersistence' | 'durableHarness'> & {
    readonly approvals?: Pick<DurableToolApprovalLedger, 'listPending' | 'decide' | 'cancel'>;
    readonly policy?: Pick<DurablePolicyRuntime, 'reconcileToolCall'>;
  };
  readonly maxBodyBytes?: number;
}

export interface NodeDurableHttpServer {
  readonly server: Server;
  listen(port?: number, host?: string): Promise<{ readonly port: number; readonly host: string; readonly url: string }>;
  close(): Promise<void>;
}

const DEFAULT_MAX_BODY_BYTES = 65_536;
const utf8Decoder = new TextDecoder('utf-8', { fatal: true, ignoreBOM: false });

function sendJson(res: ServerResponse, status: number, body: unknown): void {
  if (res.headersSent || res.writableEnded) return;
  res.writeHead(status, {
    'content-type': 'application/json; charset=utf-8',
    'cache-control': 'no-store',
  });
  res.end(JSON.stringify(body));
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

async function readBoundedIncomingJson(
  req: IncomingMessage,
  maxBodyBytes: number,
): Promise<
  | { readonly ok: true; readonly value: Record<string, unknown> }
  | { readonly ok: false; readonly status: number; readonly error: string }
> {
  const headerRaw = req.headers['content-length'];
  if (headerRaw !== undefined) {
    const headerVal = Array.isArray(headerRaw) ? headerRaw[0] : headerRaw;
    const trimmed = headerVal?.trim() ?? '';
    if (!/^[0-9]+$/.test(trimmed)) {
      req.resume();
      return { ok: false, status: 400, error: 'malformed_content_length' };
    }
    const declared = Number(trimmed);
    if (!Number.isSafeInteger(declared) || declared > maxBodyBytes) {
      req.resume();
      return { ok: false, status: 413, error: 'payload_too_large' };
    }
  }

  return new Promise(resolve => {
    const chunks: Buffer[] = [];
    let total = 0;
    let settled = false;

    const finish = (
      result:
        | { readonly ok: true; readonly value: Record<string, unknown> }
        | { readonly ok: false; readonly status: number; readonly error: string },
    ): void => {
      if (settled) return;
      settled = true;
      resolve(result);
    };

    req.on('data', (chunk: Buffer | string) => {
      if (settled) return;
      const buf = typeof chunk === 'string' ? Buffer.from(chunk, 'utf8') : chunk;
      total += buf.byteLength;
      if (total > maxBodyBytes) {
        req.destroy();
        finish({ ok: false, status: 413, error: 'payload_too_large' });
        return;
      }
      chunks.push(buf);
    });

    req.on('error', () => {
      finish({ ok: false, status: 400, error: 'body_read_failed' });
    });

    req.on('end', () => {
      if (settled) return;
      if (total === 0) {
        finish({ ok: true, value: {} });
        return;
      }
      let text: string;
      try {
        text = utf8Decoder.decode(Buffer.concat(chunks, total));
      } catch {
        finish({ ok: false, status: 400, error: 'invalid_utf8' });
        return;
      }
      let parsed: unknown;
      try {
        parsed = parseSafeJson(text);
      } catch {
        finish({ ok: false, status: 400, error: 'invalid_json' });
        return;
      }
      if (!isPlainRecord(parsed)) {
        finish({ ok: false, status: 400, error: 'expected_json_object' });
        return;
      }
      finish({ ok: true, value: parsed });
    });
  });
}

/**
 * Create a local Node.js HTTP + SSE control-plane server over {@link NodeDurableRuntime}.
 */
export function createNodeDurableHttpServer(options: NodeDurableHttpServerOptions): NodeDurableHttpServer {
  const maxBodyBytes = options.maxBodyBytes ?? DEFAULT_MAX_BODY_BYTES;
  if (!Number.isSafeInteger(maxBodyBytes) || maxBodyBytes < 1) {
    throw new RangeError(`maxBodyBytes must be a positive safe integer, got ${String(maxBodyBytes)}`);
  }

  const { sessionPersistence, durableHarness, approvals, policy } = options.runtime;
  const activeSse = new Set<{ readonly controller: AbortController; readonly res: ServerResponse }>();

  const sendApprovalError = (res: ServerResponse, error: ToolApprovalError): void => {
    switch (error.reason) {
      case 'unknown-approval':
        sendJson(res, 404, { error: error.reason });
        return;
      case 'token-mismatch':
        sendJson(res, 403, { error: error.reason });
        return;
      case 'invalid-transition':
      case 'already-consumed':
      case 'not-redeemable':
        sendJson(res, 409, { error: error.reason });
        return;
      case 'invalid-request':
      case 'ledger-at-capacity':
        sendJson(res, 400, { error: error.reason });
        return;
    }
  };

  const handleRequest = async (req: IncomingMessage, res: ServerResponse): Promise<void> => {
    let url: URL;
    try {
      url = new URL(req.url ?? '/', 'http://127.0.0.1');
    } catch {
      sendJson(res, 400, { error: 'invalid_url' });
      return;
    }

    const segments = url.pathname.split('/').filter(Boolean);
    const method = (req.method ?? 'GET').toUpperCase();

    if (segments.length === 1 && segments[0] === 'health') {
      if (method !== 'GET') {
        sendJson(res, 405, { error: 'method_not_allowed' });
        return;
      }
      sendJson(res, 200, { ok: true });
      return;
    }

    if (segments.length === 1 && segments[0] === 'sessions') {
      if (method === 'GET') {
        const sessions = await sessionPersistence.list();
        sendJson(res, 200, { sessions });
        return;
      }
      if (method === 'POST') {
        const body = await readBoundedIncomingJson(req, maxBodyBytes);
        if (!body.ok) {
          sendJson(res, body.status, { error: body.error });
          return;
        }
        const idRaw = Reflect.get(body.value, 'id');
        if (typeof idRaw !== 'string' || idRaw.length === 0) {
          sendJson(res, 400, { error: 'invalid_session_id' });
          return;
        }
        const createdAtRaw = Reflect.get(body.value, 'createdAt');
        if (
          createdAtRaw !== undefined &&
          (typeof createdAtRaw !== 'number' || !Number.isSafeInteger(createdAtRaw) || createdAtRaw < 0)
        ) {
          sendJson(res, 400, { error: 'invalid_created_at' });
          return;
        }
        const cwdRaw = Reflect.get(body.value, 'cwd');
        if (cwdRaw !== undefined && typeof cwdRaw !== 'string') {
          sendJson(res, 400, { error: 'invalid_cwd' });
          return;
        }
        const agentPresetRaw = Reflect.get(body.value, 'agentPreset');
        if (agentPresetRaw !== undefined && typeof agentPresetRaw !== 'string') {
          sendJson(res, 400, { error: 'invalid_agent_preset' });
          return;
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
          sendJson(res, 201, { id: idRaw, createdAt });
          return;
        } catch (error) {
          if (error instanceof SessionAlreadyExistsError) {
            sendJson(res, 409, { error: 'session_already_exists' });
            return;
          }
          if (error instanceof TypeError || error instanceof RangeError) {
            sendJson(res, 400, { error: error.message });
            return;
          }
          throw error;
        }
      }
      sendJson(res, 405, { error: 'method_not_allowed' });
      return;
    }

    if (segments.length >= 2 && segments[0] === 'sessions') {
      const rawSessionId = decodeSegment(segments[1]!);
      if (rawSessionId === undefined) {
        sendJson(res, 400, { error: 'invalid_session_id' });
        return;
      }
      const sessionId = rawSessionId as SessionId;

      if (segments.length === 2) {
        if (method !== 'GET') {
          sendJson(res, 405, { error: 'method_not_allowed' });
          return;
        }
        const afterSeq = parseNonNegativeSafeIntParam(url.searchParams.get('afterSeq'), 0);
        if (afterSeq === undefined) {
          sendJson(res, 400, { error: 'invalid_after_seq' });
          return;
        }
        const snapshot = await sessionPersistence.stat(sessionId);
        if (snapshot === undefined) {
          sendJson(res, 404, { error: 'session_not_found' });
          return;
        }
        const handle = await sessionPersistence.open(sessionId, 'read');
        try {
          const slice = await handle.read(afterSeq);
          sendJson(res, 200, { snapshot, events: slice.events });
        } finally {
          await handle.close();
        }
        return;
      }

      if (segments.length === 3 && segments[2] === 'events') {
        if (method !== 'GET') {
          sendJson(res, 405, { error: 'method_not_allowed' });
          return;
        }
        const afterSeq = parseNonNegativeSafeIntParam(url.searchParams.get('afterSeq'), 0);
        if (afterSeq === undefined) {
          sendJson(res, 400, { error: 'invalid_after_seq' });
          return;
        }
        const snapshot = await sessionPersistence.stat(sessionId);
        if (snapshot === undefined) {
          sendJson(res, 404, { error: 'session_not_found' });
          return;
        }

        const controller = new AbortController();
        const sseEntry = { controller, res };
        activeSse.add(sseEntry);

        res.writeHead(200, {
          'content-type': 'text/event-stream; charset=utf-8',
          'cache-control': 'no-cache, no-store',
          connection: 'keep-alive',
        });

        const writeSse = (eventName: string, data: unknown): void => {
          if (controller.signal.aborted || res.writableEnded) return;
          res.write(`event: ${eventName}\ndata: ${JSON.stringify(data)}\n\n`);
        };

        let unsubscribe: (() => void) | undefined;
        const cleanup = (): void => {
          if (!controller.signal.aborted) {
            controller.abort();
          }
          unsubscribe?.();
          unsubscribe = undefined;
          activeSse.delete(sseEntry);
          if (!res.writableEnded) {
            res.end();
          }
        };

        req.on('close', cleanup);
        controller.signal.addEventListener('abort', cleanup, { once: true });

        try {
          unsubscribe = await durableHarness.events.subscribeWithCatchUp(sessionId, {
            afterSeq,
            signal: controller.signal,
            onEvent(event) {
              writeSse('session/event', { sessionId, event });
            },
            onCatchUpComplete(nextSeq) {
              writeSse('session/caught_up', { sessionId, nextSeq });
            },
          });
          if (controller.signal.aborted) {
            cleanup();
          }
        } catch {
          cleanup();
        }
        return;
      }

      if (segments.length === 3 && segments[2] === 'fork') {
        if (method !== 'POST') {
          sendJson(res, 405, { error: 'method_not_allowed' });
          return;
        }
        const body = await readBoundedIncomingJson(req, maxBodyBytes);
        if (!body.ok) {
          sendJson(res, body.status, { error: body.error });
          return;
        }
        const newSessionIdRaw = Reflect.get(body.value, 'newSessionId');
        if (typeof newSessionIdRaw !== 'string' || newSessionIdRaw.length === 0) {
          sendJson(res, 400, { error: 'invalid_new_session_id' });
          return;
        }
        const atSeqRaw = Reflect.get(body.value, 'atSeq');
        if (atSeqRaw !== undefined && (typeof atSeqRaw !== 'number' || !Number.isSafeInteger(atSeqRaw) || atSeqRaw < 0)) {
          sendJson(res, 400, { error: 'invalid_at_seq' });
          return;
        }
        const originRaw = Reflect.get(body.value, 'origin');
        if (originRaw !== undefined && originRaw !== 'subagent' && originRaw !== 'side' && originRaw !== 'rewind') {
          sendJson(res, 400, { error: 'invalid_origin' });
          return;
        }

        try {
          const forked = await durableHarness.forkSession({
            sourceSessionId: sessionId,
            newSessionId: newSessionIdRaw as SessionId,
            ...(atSeqRaw !== undefined ? { atSeq: atSeqRaw } : {}),
            ...(originRaw !== undefined ? { origin: originRaw } : {}),
          });
          try {
            sendJson(res, 201, {
              newSessionId: newSessionIdRaw,
              inheritedEventCount: forked.inheritedEventCount,
              repairedToolCalls: forked.repairedToolCalls,
            });
          } finally {
            await forked.handle.close();
          }
          return;
        } catch (error) {
          if (error instanceof SessionPersistenceNotFoundError) {
            sendJson(res, 404, { error: 'session_not_found' });
            return;
          }
          if (error instanceof SessionAlreadyExistsError) {
            sendJson(res, 409, { error: 'session_already_exists' });
            return;
          }
          if (error instanceof RangeError) {
            sendJson(res, 400, { error: error.message });
            return;
          }
          throw error;
        }
      }

      if (segments.length === 3 && segments[2] === 'recover') {
        if (method !== 'POST') {
          sendJson(res, 405, { error: 'method_not_allowed' });
          return;
        }
        try {
          const recovered = await durableHarness.recoverSession(sessionId);
          try {
            await recovered.applyRepair();
            sendJson(res, 200, {
              sessionId,
              interruptedToolCalls: recovered.interruptedToolCalls,
              repaired: recovered.repairClosers.length > 0,
            });
          } finally {
            await recovered.handle.close();
          }
          return;
        } catch (error) {
          if (error instanceof SessionPersistenceNotFoundError) {
            sendJson(res, 404, { error: 'session_not_found' });
            return;
          }
          if (error instanceof SessionAlreadyOwnedError) {
            sendJson(res, 409, { error: 'session_already_owned' });
            return;
          }
          throw error;
        }
      }
    }

    if (segments.length === 2 && segments[0] === 'approvals' && segments[1] === 'pending') {
      if (method !== 'GET') {
        sendJson(res, 405, { error: 'method_not_allowed' });
        return;
      }
      if (approvals === undefined) {
        sendJson(res, 501, { error: 'approvals_unavailable' });
        return;
      }
      const pending = approvals.listPending().map(grant => ({
        id: grant.id,
        request: grant.request,
        status: grant.status,
        createdAt: grant.createdAt,
        expiresAt: grant.expiresAt,
      }));
      sendJson(res, 200, { pending });
      return;
    }

    if (segments.length === 3 && segments[0] === 'approvals' && (segments[2] === 'decide' || segments[2] === 'cancel')) {
      if (method !== 'POST') {
        sendJson(res, 405, { error: 'method_not_allowed' });
        return;
      }
      if (approvals === undefined) {
        sendJson(res, 501, { error: 'approvals_unavailable' });
        return;
      }
      const approvalId = decodeSegment(segments[1]!);
      if (approvalId === undefined) {
        sendJson(res, 400, { error: 'invalid_approval_id' });
        return;
      }
      const body = await readBoundedIncomingJson(req, maxBodyBytes);
      if (!body.ok) {
        sendJson(res, body.status, { error: body.error });
        return;
      }
      const tokenRaw = Reflect.get(body.value, 'token');
      if (typeof tokenRaw !== 'string' || tokenRaw.length === 0) {
        sendJson(res, 400, { error: 'invalid_token' });
        return;
      }
      if (segments[2] === 'decide') {
        const decisionRaw = Reflect.get(body.value, 'decision');
        if (decisionRaw !== 'approve' && decisionRaw !== 'deny') {
          sendJson(res, 400, { error: 'invalid_decision' });
          return;
        }
        try {
          const updated = await approvals.decide(approvalId, tokenRaw, decisionRaw);
          sendJson(res, 200, { id: updated.id, status: updated.status });
        } catch (error) {
          if (error instanceof ToolApprovalError) {
            sendApprovalError(res, error);
            return;
          }
          throw error;
        }
        return;
      }
      try {
        const updated = await approvals.cancel(approvalId, tokenRaw);
        sendJson(res, 200, { id: updated.id, status: updated.status });
      } catch (error) {
        if (error instanceof ToolApprovalError) {
          sendApprovalError(res, error);
          return;
        }
        throw error;
      }
      return;
    }

    if (segments.length === 2 && segments[0] === 'policy' && segments[1] === 'reconcile') {
      if (method !== 'POST') {
        sendJson(res, 405, { error: 'method_not_allowed' });
        return;
      }
      if (policy === undefined) {
        sendJson(res, 501, { error: 'policy_unavailable' });
        return;
      }
      const body = await readBoundedIncomingJson(req, maxBodyBytes);
      if (!body.ok) {
        sendJson(res, body.status, { error: body.error });
        return;
      }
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
        sendJson(res, 400, { error: 'invalid_reconcile_payload' });
        return;
      }
      const contextRaw = Reflect.get(body.value, 'context');
      try {
        const result = await policy.reconcileToolCall(callIdRaw, kindRaw, operationIdRaw, contextRaw);
        sendJson(res, 200, { result });
      } catch (error) {
        if (error instanceof Error && error.message.startsWith('Cannot reconcile unknown tool callId:')) {
          sendJson(res, 404, { error: 'unknown_tool_call' });
          return;
        }
        throw error;
      }
      return;
    }

    sendJson(res, 404, { error: 'not_found' });
  };

  const server = createServer((req, res) => {
    void handleRequest(req, res).catch(() => {
      sendJson(res, 500, { error: 'internal_error' });
    });
  });

  return {
    server,
    listen(port = 0, host = '127.0.0.1') {
      return new Promise((resolve, reject) => {
        const onError = (err: Error): void => {
          server.off('listening', onListening);
          reject(err);
        };
        const onListening = (): void => {
          server.off('error', onError);
          const addr = server.address() as AddressInfo;
          resolve({
            port: addr.port,
            host,
            url: `http://${host}:${addr.port}`,
          });
        };
        server.once('error', onError);
        server.once('listening', onListening);
        server.listen(port, host);
      });
    },
    close() {
      for (const entry of [...activeSse]) {
        entry.controller.abort();
        if (!entry.res.writableEnded) {
          entry.res.end();
        }
      }
      activeSse.clear();
      if (!server.listening) {
        return Promise.resolve();
      }
      return new Promise<void>((resolve, reject) => {
        server.close(err => {
          if (err) reject(err);
          else resolve();
        });
        server.closeIdleConnections?.();
      });
    },
  };
}
