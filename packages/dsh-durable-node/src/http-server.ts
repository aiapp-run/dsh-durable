import { createServer, type IncomingMessage, type Server, type ServerResponse } from 'node:http';
import type { AddressInfo } from 'node:net';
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
import type { NodeDurableRuntime } from './node-runtime.ts';

type SessionId = Parameters<SessionEventStream['publish']>[0];

export interface NodeDurableHttpServerOptions {
  readonly runtime: Pick<NodeDurableRuntime, 'sessionPersistence' | 'durableHarness'> & {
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
  readonly authorize?: (req: IncomingMessage, url: URL) => Promise<ControlPlaneAuthResult> | ControlPlaneAuthResult;
  readonly sseHeartbeatMs?: number;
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
    'x-content-type-options': 'nosniff',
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

async function readBoundedIncomingJson(req: IncomingMessage, maxBodyBytes: number): Promise<ControlPlaneBodyResult> {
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

    const finish = (result: ControlPlaneBodyResult): void => {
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
  const sseHeartbeatMs = options.sseHeartbeatMs;
  if (sseHeartbeatMs !== undefined && (!Number.isSafeInteger(sseHeartbeatMs) || sseHeartbeatMs < 1)) {
    throw new RangeError(`sseHeartbeatMs must be a positive safe integer, got ${String(sseHeartbeatMs)}`);
  }

  const { sessionPersistence, durableHarness, approvals, policy, scheduler, subagents, entityStore, observer, turnRunner } = options.runtime;
  const activeSse = new Set<{ readonly controller: AbortController; readonly res: ServerResponse }>();

  const handleRequest = async (req: IncomingMessage, res: ServerResponse): Promise<void> => {
    let url: URL;
    try {
      url = new URL(req.url ?? '/', 'http://127.0.0.1');
    } catch {
      sendJson(res, 400, { error: 'invalid_url' });
      return;
    }

    let authScope: ControlPlaneAuthScope | undefined;
    if (options.authorize !== undefined) {
      let authDecision: ControlPlaneAuthResult;
      try {
        authDecision = await options.authorize(req, url);
      } catch {
        sendJson(res, 403, { error: 'authorization_failed' });
        return;
      }
      if (!authDecision.ok) {
        sendJson(res, authDecision.status ?? 403, { error: authDecision.error ?? 'unauthorized' });
        return;
      }
      authScope = authDecision;
    }

    const segments = url.pathname.split('/').filter(Boolean);
    const method = (req.method ?? 'GET').toUpperCase();

    if (segments.length === 3 && segments[0] === 'sessions' && segments[2] === 'events') {
      if (method !== 'GET') {
        sendJson(res, 405, { error: 'method_not_allowed' });
        return;
      }
      const rawSessionId = decodeRouteSegment(segments[1]!);
      if (rawSessionId === undefined) {
        sendJson(res, 400, { error: 'invalid_session_id' });
        return;
      }
      if (!isSessionAuthorized(authScope, rawSessionId)) {
        sendJson(res, 403, { error: 'forbidden' });
        return;
      }
      const afterSeq = parseNonNegativeSafeIntParam(url.searchParams.get('afterSeq'), 0);
      if (afterSeq === undefined) {
        sendJson(res, 400, { error: 'invalid_after_seq' });
        return;
      }
      const sessionId = rawSessionId as SessionId;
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

      let unsubscribe: (() => void) | undefined;
      let unsubscribeDeltas: (() => void) | undefined;
      let unsubscribeEntities: (() => void) | undefined;
      let heartbeatTimer: ReturnType<typeof setInterval> | undefined;
      const cleanup = (): void => {
        if (heartbeatTimer !== undefined) {
          clearInterval(heartbeatTimer);
          heartbeatTimer = undefined;
        }
        if (!controller.signal.aborted) {
          controller.abort();
        }
        unsubscribe?.();
        unsubscribe = undefined;
        unsubscribeDeltas?.();
        unsubscribeDeltas = undefined;
        unsubscribeEntities?.();
        unsubscribeEntities = undefined;
        activeSse.delete(sseEntry);
        if (!res.writableEnded) {
          res.end();
        }
      };

      const writeSse = (eventName: string, data: unknown): void => {
        if (controller.signal.aborted || res.writableEnded) return;
        try {
          res.write(`event: ${eventName}\ndata: ${JSON.stringify(data)}\n\n`);
        } catch {
          cleanup();
        }
      };

      if (sseHeartbeatMs !== undefined) {
        heartbeatTimer = setInterval(() => {
          if (controller.signal.aborted || res.writableEnded) return;
          try {
            res.write(': ping\n\n');
          } catch {
            cleanup();
          }
        }, sseHeartbeatMs);
        heartbeatTimer.unref?.();
      }

      res.on('close', cleanup);
      res.on('error', cleanup);
      controller.signal.addEventListener('abort', cleanup, { once: true });

      try {
        unsubscribeDeltas = durableHarness.events.subscribeDeltas(sessionId, delta => {
          writeSse('session/delta', delta);
        });
        unsubscribeEntities = durableHarness.events.subscribeEntityChanges(sessionId, change => {
          writeSse('entity/update', {
            sessionId,
            entityType: change.entityType,
            entityId: change.entityId,
            op: change.op,
            rev: change.rev,
            ...(change.value !== undefined ? { value: change.value } : {}),
          });
        });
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
        readJsonBody: () => readBoundedIncomingJson(req, maxBodyBytes),
      },
    );
    sendJson(res, result.status, result.body);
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
