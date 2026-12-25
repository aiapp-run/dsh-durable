import type { DurableObjectState, WebSocket } from '@cloudflare/workers-types';
import {
  FORBIDDEN_PROTOTYPE_KEYS,
  parseSafeJson,
  type DurableHarness,
  type DurableHarnessEvent,
  type SessionEventStream,
} from '@aiapp-dsh/dsh-durable-core';
import type { SessionPersistence } from '@deepseek-ai/dsh-session-persistence';

type SessionId = Parameters<SessionEventStream['publish']>[0];
type SessionEvent = Parameters<SessionEventStream['publish']>[1][number];

export interface HibernatableSessionAttachment {
  readonly v: 1;
  readonly sessionId: SessionId;
  readonly lastSentSeq: number;
}

export interface HibernatableSessionBridgeOptions {
  readonly state: Pick<DurableObjectState, 'acceptWebSocket' | 'getWebSockets'>;
  readonly sessionPersistence: SessionPersistence;
  readonly durableHarness?: Pick<DurableHarness, 'subscribe'>;
  readonly sessionStream?: Pick<SessionEventStream, 'subscribeAll'>;
  readonly maxFrameBytes?: number;
}

export interface HibernatableSessionBridge {
  attachSocket(ws: WebSocket, sessionId: SessionId, afterSeq?: number): Promise<{ readonly nextSeq: number }>;
  broadcastSessionEvents(sessionId: SessionId, events: readonly SessionEvent[]): number;
  broadcastHarnessEvent(event: DurableHarnessEvent): number;
  handleWebSocketMessage(ws: WebSocket, message: string | ArrayBuffer): Promise<void>;
  dispose(): void;
}

const DEFAULT_MAX_FRAME_BYTES = 65_536;
const utf8Decoder = new TextDecoder('utf-8', { fatal: true, ignoreBOM: false });
const utf8Encoder = new TextEncoder();

function sessionTag(sessionId: SessionId): string {
  return `session:${sessionId}`;
}

function isPlainRecord(value: unknown): value is Record<string, unknown> {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) return false;
  for (const key of Object.getOwnPropertyNames(value)) {
    if (FORBIDDEN_PROTOTYPE_KEYS.has(key)) return false;
  }
  return true;
}

function parseAttachment(raw: unknown): HibernatableSessionAttachment | undefined {
  if (!isPlainRecord(raw)) return undefined;
  const v = Reflect.get(raw, 'v');
  const sessionId = Reflect.get(raw, 'sessionId');
  const lastSentSeq = Reflect.get(raw, 'lastSentSeq');
  if (
    v !== 1 ||
    typeof sessionId !== 'string' ||
    sessionId.length === 0 ||
    typeof lastSentSeq !== 'number' ||
    !Number.isSafeInteger(lastSentSeq) ||
    lastSentSeq < -1
  ) {
    return undefined;
  }
  return {
    v: 1,
    sessionId: sessionId as SessionId,
    lastSentSeq,
  };
}

function trySendJson(ws: WebSocket, payload: unknown): boolean {
  try {
    ws.send(JSON.stringify(payload));
    return true;
  } catch {
    return false;
  }
}

function targetSessionIdsForHarnessEvent(event: DurableHarnessEvent): readonly SessionId[] {
  switch (event.kind) {
    case 'session_forked':
      return [event.sourceSessionId, event.newSessionId];
    case 'session_recovered':
      return [event.sessionId];
    case 'request_admitted':
    case 'request_completed':
    case 'request_failed':
      return event.sessionId !== undefined ? [event.sessionId] : [];
  }
}

/**
 * Create a Cloudflare Durable Object Hibernatable WebSocket bridge that persists
 * per-socket cursor state (`lastSentSeq`) via `ws.serializeAttachment(...)` and
 * coordinates catch-up/live session event streaming across hibernation cycles.
 */
export function createHibernatableSessionBridge(
  options: HibernatableSessionBridgeOptions,
): HibernatableSessionBridge {
  const maxFrameBytes = options.maxFrameBytes ?? DEFAULT_MAX_FRAME_BYTES;
  if (!Number.isSafeInteger(maxFrameBytes) || maxFrameBytes < 1) {
    throw new RangeError(`maxFrameBytes must be a positive safe integer, got ${String(maxFrameBytes)}`);
  }

  const inFlightBuffers = new Map<WebSocket, SessionEvent[]>();

  const readPersistedEvents = async (sessionId: SessionId, afterSeq: number): Promise<readonly SessionEvent[]> => {
    const handle = await options.sessionPersistence.open(sessionId, 'read');
    try {
      const slice = await handle.read(afterSeq);
      return slice.events;
    } finally {
      await handle.close();
    }
  };

  const replayToSocket = async (
    ws: WebSocket,
    sessionId: SessionId,
    afterSeq: number,
  ): Promise<{ readonly nextSeq: number }> => {
    if (!Number.isSafeInteger(afterSeq) || afterSeq < 0) {
      throw new RangeError(`afterSeq must be a non-negative safe integer, got ${String(afterSeq)}`);
    }
    const ownsBuffer = !inFlightBuffers.has(ws);
    if (ownsBuffer) {
      inFlightBuffers.set(ws, []);
    }
    try {
      const events = await readPersistedEvents(sessionId, afterSeq);
      let lastSentSeq = afterSeq - 1;
      for (const event of events) {
        if (event.seq < afterSeq) continue;
        if (!trySendJson(ws, { type: 'session/event', sessionId, event })) {
          break;
        }
        if (event.seq > lastSentSeq) {
          lastSentSeq = event.seq;
        }
      }
      const buffered = inFlightBuffers.get(ws);
      if (buffered !== undefined) {
        for (const event of buffered) {
          if (event.seq <= lastSentSeq) continue;
          if (!trySendJson(ws, { type: 'session/event', sessionId, event })) {
            break;
          }
          lastSentSeq = event.seq;
        }
      }
      ws.serializeAttachment({ v: 1, sessionId, lastSentSeq } satisfies HibernatableSessionAttachment);
      const nextSeq = lastSentSeq + 1;
      trySendJson(ws, { type: 'session/caught_up', sessionId, nextSeq });
      return { nextSeq };
    } finally {
      if (ownsBuffer) {
        inFlightBuffers.delete(ws);
      }
    }
  };

  const broadcastSessionEvents = (sessionId: SessionId, events: readonly SessionEvent[]): number => {
    if (events.length === 0) return 0;
    const sockets = options.state.getWebSockets(sessionTag(sessionId));
    let deliveredSockets = 0;
    for (const ws of sockets) {
      const pendingBuffer = inFlightBuffers.get(ws);
      if (pendingBuffer !== undefined) {
        for (const event of events) {
          pendingBuffer.push(event);
        }
        deliveredSockets += 1;
        continue;
      }

      const rawAttachment: unknown = ws.deserializeAttachment();
      const attachment = parseAttachment(rawAttachment);
      if (attachment === undefined || attachment.sessionId !== sessionId) continue;

      let lastSeq = attachment.lastSentSeq;
      let sentToSocket = false;
      for (const event of events) {
        if (event.seq <= lastSeq) continue;
        if (!trySendJson(ws, { type: 'session/event', sessionId, event })) {
          break;
        }
        lastSeq = event.seq;
        sentToSocket = true;
      }
      if (lastSeq !== attachment.lastSentSeq) {
        ws.serializeAttachment({ v: 1, sessionId, lastSentSeq: lastSeq } satisfies HibernatableSessionAttachment);
      }
      if (sentToSocket) {
        deliveredSockets += 1;
      }
    }
    return deliveredSockets;
  };

  const broadcastHarnessEvent = (event: DurableHarnessEvent): number => {
    const targetIds = targetSessionIdsForHarnessEvent(event);
    const sockets = new Set<WebSocket>();
    if (targetIds.length === 0) {
      for (const ws of options.state.getWebSockets()) {
        sockets.add(ws);
      }
    } else {
      for (const sessionId of targetIds) {
        for (const ws of options.state.getWebSockets(sessionTag(sessionId))) {
          sockets.add(ws);
        }
      }
    }
    let deliveredSockets = 0;
    for (const ws of sockets) {
      if (trySendJson(ws, { type: 'harness/event', event })) {
        deliveredSockets += 1;
      }
    }
    return deliveredSockets;
  };

  const unsubscribeHarness = options.durableHarness
    ? options.durableHarness.subscribe(event => {
        broadcastHarnessEvent(event);
      })
    : undefined;

  const unsubscribeStream = options.sessionStream
    ? options.sessionStream.subscribeAll((sessionId, events) => {
        broadcastSessionEvents(sessionId, events);
      })
    : undefined;

  return {
    async attachSocket(ws: WebSocket, sessionId: SessionId, afterSeq = 0): Promise<{ readonly nextSeq: number }> {
      if (!Number.isSafeInteger(afterSeq) || afterSeq < 0) {
        throw new RangeError(`afterSeq must be a non-negative safe integer, got ${String(afterSeq)}`);
      }
      inFlightBuffers.set(ws, []);
      try {
        options.state.acceptWebSocket(ws, [sessionTag(sessionId)]);
        return await replayToSocket(ws, sessionId, afterSeq);
      } finally {
        inFlightBuffers.delete(ws);
      }
    },

    broadcastSessionEvents,

    broadcastHarnessEvent,

    async handleWebSocketMessage(ws: WebSocket, message: string | ArrayBuffer): Promise<void> {
      let text: string;
      if (typeof message === 'string') {
        if (utf8Encoder.encode(message).byteLength > maxFrameBytes) {
          trySendJson(ws, {
            type: 'error',
            code: 'FRAME_TOO_LARGE',
            message: `WebSocket frame exceeds ${String(maxFrameBytes)} bytes`,
          });
          return;
        }
        text = message;
      } else {
        if (message.byteLength > maxFrameBytes) {
          trySendJson(ws, {
            type: 'error',
            code: 'FRAME_TOO_LARGE',
            message: `WebSocket frame exceeds ${String(maxFrameBytes)} bytes`,
          });
          return;
        }
        try {
          text = utf8Decoder.decode(message);
        } catch {
          trySendJson(ws, {
            type: 'error',
            code: 'INVALID_FRAME',
            message: 'WebSocket binary frame must be valid UTF-8 JSON',
          });
          return;
        }
      }

      let parsed: unknown;
      try {
        parsed = parseSafeJson(text);
      } catch {
        trySendJson(ws, {
          type: 'error',
          code: 'INVALID_FRAME',
          message: 'WebSocket frame must be valid JSON',
        });
        return;
      }

      if (!isPlainRecord(parsed)) {
        trySendJson(ws, {
          type: 'error',
          code: 'INVALID_FRAME',
          message: 'WebSocket frame must be a JSON object',
        });
        return;
      }

      const type = Reflect.get(parsed, 'type');
      if (type === 'ping') {
        trySendJson(ws, { type: 'pong' });
        return;
      }

      if (type === 'session/resume') {
        const afterSeq = Reflect.get(parsed, 'afterSeq');
        if (typeof afterSeq !== 'number' || !Number.isSafeInteger(afterSeq) || afterSeq < 0) {
          trySendJson(ws, {
            type: 'error',
            code: 'INVALID_FRAME',
            message: 'session/resume requires a non-negative safe integer afterSeq',
          });
          return;
        }
        const rawAttachment: unknown = ws.deserializeAttachment();
        const attachment = parseAttachment(rawAttachment);
        if (attachment === undefined) {
          trySendJson(ws, {
            type: 'error',
            code: 'INVALID_FRAME',
            message: 'WebSocket has no valid attached session',
          });
          return;
        }
        try {
          await replayToSocket(ws, attachment.sessionId, afterSeq);
        } catch (error) {
          trySendJson(ws, {
            type: 'error',
            code: 'RESUME_FAILED',
            message: error instanceof Error ? error.message : 'Failed to resume session',
          });
        }
        return;
      }

      trySendJson(ws, {
        type: 'error',
        code: 'INVALID_FRAME',
        message: 'Unknown WebSocket frame type',
      });
    },

    dispose(): void {
      unsubscribeHarness?.();
      unsubscribeStream?.();
    },
  };
}
