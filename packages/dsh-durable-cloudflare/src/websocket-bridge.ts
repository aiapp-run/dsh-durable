import type { DurableObjectState, WebSocket } from '@cloudflare/workers-types';
import {
  DEFAULT_WS_MAX_FRAME_BYTES,
  FORBIDDEN_PROTOTYPE_KEYS,
  parseClientWsFrame,
  type DurableHarness,
  type DurableHarnessEvent,
  type DurablePresenceClient,
  type DurablePresenceStatus,
  type DurableWsServerFrame,
  type SessionDeltaEvent,
  type SessionEventStream,
} from '@aiapp-dsh/dsh-durable-core';
import type { SessionPersistence } from '@deepseek-ai/dsh-session-persistence';

type SessionId = Parameters<SessionEventStream['publish']>[0];
type SessionEvent = Parameters<SessionEventStream['publish']>[1][number];

export interface HibernatableSessionAttachment {
  readonly v: 1;
  readonly sessionId: SessionId;
  readonly lastSentSeq: number;
  readonly presence?: DurablePresenceClient;
}

export interface HibernatableSessionBridgeOptions {
  readonly state: Pick<DurableObjectState, 'acceptWebSocket' | 'getWebSockets'>;
  readonly sessionPersistence: SessionPersistence;
  readonly durableHarness?: Pick<DurableHarness, 'subscribe'>;
  readonly sessionStream?: Pick<SessionEventStream, 'subscribeAll' | 'subscribeAllDeltas'> &
    Partial<Pick<SessionEventStream, 'subscribeAllEntityChanges'>>;
  readonly maxFrameBytes?: number;
}

export interface HibernatableSessionBridge {
  attachSocket(ws: WebSocket, sessionId: SessionId, afterSeq?: number): Promise<{ readonly nextSeq: number }>;
  broadcastSessionEvents(sessionId: SessionId, events: readonly SessionEvent[]): number;
  broadcastSessionDelta(delta: SessionDeltaEvent): number;
  broadcastHarnessEvent(event: DurableHarnessEvent): number;
  handleWebSocketMessage(ws: WebSocket, message: string | ArrayBuffer): Promise<void>;
  handleWebSocketClose(ws: WebSocket): void;
  dispose(): void;
}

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

function parsePresence(raw: unknown): DurablePresenceClient | undefined {
  if (!isPlainRecord(raw)) return undefined;
  const clientId = Reflect.get(raw, 'clientId');
  const label = Reflect.get(raw, 'label');
  const status = Reflect.get(raw, 'status');
  const updatedAt = Reflect.get(raw, 'updatedAt');
  if (
    typeof clientId !== 'string' ||
    clientId.length === 0 ||
    (label !== undefined && typeof label !== 'string') ||
    (status !== 'viewing' && status !== 'typing' && status !== 'idle') ||
    typeof updatedAt !== 'number' ||
    !Number.isSafeInteger(updatedAt) ||
    updatedAt < 0
  ) {
    return undefined;
  }
  return {
    clientId,
    ...(label !== undefined ? { label } : {}),
    status: status as DurablePresenceStatus,
    updatedAt,
  };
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
  const presence = parsePresence(Reflect.get(raw, 'presence'));
  return {
    v: 1,
    sessionId: sessionId as SessionId,
    lastSentSeq,
    ...(presence !== undefined ? { presence } : {}),
  };
}

function trySendJson(ws: WebSocket, payload: DurableWsServerFrame): boolean {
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
  const maxFrameBytes = options.maxFrameBytes ?? DEFAULT_WS_MAX_FRAME_BYTES;
  if (!Number.isSafeInteger(maxFrameBytes) || maxFrameBytes < 1) {
    throw new RangeError(`maxFrameBytes must be a positive safe integer, got ${String(maxFrameBytes)}`);
  }

  const inFlightBuffers = new Map<WebSocket, SessionEvent[]>();
  const replayQueues = new Map<WebSocket, Promise<unknown>>();

  const enqueueReplay = <T>(ws: WebSocket, run: () => Promise<T>): Promise<T> => {
    const prev = replayQueues.get(ws) ?? Promise.resolve();
    const next = prev.catch(() => undefined).then(run);
    replayQueues.set(ws, next);
    void next
      .finally(() => {
        if (replayQueues.get(ws) === next) {
          replayQueues.delete(ws);
        }
      })
      .catch(() => undefined);
    return next;
  };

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
      let sendFailed = false;
      for (const event of events) {
        if (event.seq < afterSeq) continue;
        if (!trySendJson(ws, { type: 'session/event', sessionId, event })) {
          sendFailed = true;
          break;
        }
        if (event.seq > lastSentSeq) {
          lastSentSeq = event.seq;
        }
      }
      const buffered = inFlightBuffers.get(ws);
      if (!sendFailed && buffered !== undefined) {
        for (const event of buffered) {
          if (event.seq <= lastSentSeq) continue;
          if (!trySendJson(ws, { type: 'session/event', sessionId, event })) {
            sendFailed = true;
            break;
          }
          lastSentSeq = event.seq;
        }
      }
      const existingAttachment = parseAttachment(ws.deserializeAttachment());
      ws.serializeAttachment({
        v: 1,
        sessionId,
        lastSentSeq,
        ...(existingAttachment?.presence !== undefined ? { presence: existingAttachment.presence } : {}),
      } satisfies HibernatableSessionAttachment);
      const nextSeq = lastSentSeq + 1;
      if (!sendFailed) {
        trySendJson(ws, { type: 'session/caught_up', sessionId, nextSeq });
      }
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
        ws.serializeAttachment({
          v: 1,
          sessionId,
          lastSentSeq: lastSeq,
          ...(attachment.presence !== undefined ? { presence: attachment.presence } : {}),
        } satisfies HibernatableSessionAttachment);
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

  const broadcastSessionDelta = (delta: SessionDeltaEvent): number => {
    const sockets = options.state.getWebSockets(sessionTag(delta.sessionId));
    let deliveredSockets = 0;
    const frame: DurableWsServerFrame = {
      type: 'session/delta',
      sessionId: delta.sessionId,
      turn: delta.turn,
      step: delta.step,
      channel: delta.channel,
      delta: delta.delta,
    };
    for (const ws of sockets) {
      if (trySendJson(ws, frame)) {
        deliveredSockets += 1;
      }
    }
    return deliveredSockets;
  };

  const broadcastPresence = (sessionId: SessionId, excludeWs?: WebSocket): number => {
    const sockets = options.state.getWebSockets(sessionTag(sessionId));
    const clientsById = new Map<string, DurablePresenceClient>();
    for (const sock of sockets) {
      if (sock === excludeWs) continue;
      const att = parseAttachment(sock.deserializeAttachment());
      if (att !== undefined && att.sessionId === sessionId && att.presence !== undefined) {
        clientsById.set(att.presence.clientId, att.presence);
      }
    }
    const frame: DurableWsServerFrame = {
      type: 'presence/update',
      sessionId,
      clients: [...clientsById.values()],
    };
    let deliveredSockets = 0;
    for (const sock of sockets) {
      if (sock === excludeWs) continue;
      if (trySendJson(sock, frame)) {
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

  const unsubscribeDeltas = options.sessionStream
    ? options.sessionStream.subscribeAllDeltas(delta => {
        broadcastSessionDelta(delta);
      })
    : undefined;

  const unsubscribeEntities = options.sessionStream?.subscribeAllEntityChanges
    ? options.sessionStream.subscribeAllEntityChanges(change => {
        if (change.sessionId === undefined) return;
        const frame: DurableWsServerFrame = {
          type: 'entity/update',
          sessionId: change.sessionId,
          entityType: change.entityType,
          entityId: change.entityId,
          op: change.op,
          rev: change.rev,
          ...(change.value !== undefined ? { value: change.value } : {}),
        };
        const payload = JSON.stringify(frame);
        for (const ws of options.state.getWebSockets(sessionTag(change.sessionId))) {
          if (inFlightBuffers.has(ws)) continue;
          try {
            ws.send(payload);
          } catch {
            // Ignore closed sockets during broadcast.
          }
        }
      })
    : undefined;

  return {
    attachSocket(ws: WebSocket, sessionId: SessionId, afterSeq = 0): Promise<{ readonly nextSeq: number }> {
      if (!Number.isSafeInteger(afterSeq) || afterSeq < 0) {
        throw new RangeError(`afterSeq must be a non-negative safe integer, got ${String(afterSeq)}`);
      }
      return enqueueReplay(ws, async () => {
        inFlightBuffers.set(ws, []);
        try {
          options.state.acceptWebSocket(ws, [sessionTag(sessionId)]);
          ws.serializeAttachment({ v: 1, sessionId, lastSentSeq: afterSeq - 1 } satisfies HibernatableSessionAttachment);
          return await replayToSocket(ws, sessionId, afterSeq);
        } catch (error) {
          try {
            ws.close(1011, 'attach_failed');
          } catch {
            // Ignore close errors if socket is already closed or mocked without close().
          }
          throw error;
        } finally {
          inFlightBuffers.delete(ws);
        }
      });
    },

    broadcastSessionEvents,

    broadcastSessionDelta,

    broadcastHarnessEvent,

    async handleWebSocketMessage(ws: WebSocket, message: string | ArrayBuffer): Promise<void> {
      const parsed = parseClientWsFrame(message, maxFrameBytes);
      if (!parsed.ok) {
        trySendJson(ws, { type: 'error', code: parsed.code, message: parsed.message });
        return;
      }

      if (parsed.frame.type === 'ping') {
        trySendJson(ws, { type: 'pong' });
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

      if (parsed.frame.type === 'presence/set') {
        const presence: DurablePresenceClient = {
          clientId: parsed.frame.clientId,
          ...(parsed.frame.label !== undefined ? { label: parsed.frame.label } : {}),
          status: parsed.frame.status ?? 'viewing',
          updatedAt: Date.now(),
        };
        ws.serializeAttachment({
          ...attachment,
          presence,
        } satisfies HibernatableSessionAttachment);
        broadcastPresence(attachment.sessionId);
        return;
      }

      const afterSeq = parsed.frame.afterSeq;
      try {
        await enqueueReplay(ws, () => replayToSocket(ws, attachment.sessionId, afterSeq));
      } catch (error) {
        trySendJson(ws, {
          type: 'error',
          code: 'RESUME_FAILED',
          message: error instanceof Error ? error.message : 'Failed to resume session',
        });
      }
    },

    handleWebSocketClose(ws: WebSocket): void {
      const attachment = parseAttachment(ws.deserializeAttachment());
      if (attachment !== undefined && attachment.presence !== undefined) {
        broadcastPresence(attachment.sessionId, ws);
      }
    },

    dispose(): void {
      unsubscribeHarness?.();
      unsubscribeStream?.();
      unsubscribeDeltas?.();
      unsubscribeEntities?.();
    },
  };
}
