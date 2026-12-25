import type { DurableHarnessEvent } from '@aiapp-dsh/dsh-durable-core/harness';
import {
  DEFAULT_WS_MAX_FRAME_BYTES,
  parseServerWsFrame,
  type DurablePresenceClient,
  type DurablePresenceStatus,
  type DurableWsClientFrame,
  type DurableWsErrorCode,
  type DurableWsServerFrame,
} from '@aiapp-dsh/dsh-durable-core/ws-protocol';

type SessionEventFrame = Extract<DurableWsServerFrame, { readonly type: 'session/event' }>;
type SessionDeltaFrame = Extract<DurableWsServerFrame, { readonly type: 'session/delta' }>;
type EntityUpdateFrame = Extract<DurableWsServerFrame, { readonly type: 'entity/update' }>;
type SessionId = SessionEventFrame['sessionId'];
type SessionEvent = SessionEventFrame['event'];

export type DurableSessionClientState = 'connecting' | 'connected' | 'reconnecting' | 'closed';

export interface DurableWebSocketLike {
  readonly readyState?: number;
  send(data: string): void;
  close(code?: number, reason?: string): void;
  addEventListener(type: 'open' | 'message' | 'close' | 'error', listener: (event: unknown) => void): void;
  removeEventListener(type: 'open' | 'message' | 'close' | 'error', listener: (event: unknown) => void): void;
}

export interface DurableSessionClientOptions {
  readonly url: string | ((nextSeq: number, nextEntitySeq?: number) => string);
  readonly initialAfterSeq?: number;
  readonly initialAfterEntitySeq?: number;
  readonly createSocket?: (url: string) => DurableWebSocketLike;
  readonly maxFrameBytes?: number;
  readonly reconnect?: boolean;
  readonly sendResumeOnReconnect?: boolean;
  readonly initialReconnectDelayMs?: number;
  readonly maxReconnectDelayMs?: number;
  readonly maxReconnectAttempts?: number;
  readonly heartbeatIntervalMs?: number;
  readonly heartbeatTimeoutMs?: number;
  readonly onEvent?: (event: SessionEvent, sessionId: SessionId) => void;
  readonly onDelta?: (delta: SessionDeltaFrame) => void;
  readonly onEntityUpdate?: (update: EntityUpdateFrame) => void;
  readonly onEntitySyncTruncated?: (nextEntitySeq: number, sessionId: SessionId) => void;
  readonly onPresence?: (clients: readonly DurablePresenceClient[], sessionId: SessionId) => void;
  readonly onCaughtUp?: (nextSeq: number, sessionId: SessionId) => void;
  readonly onHarnessEvent?: (event: DurableHarnessEvent) => void;
  readonly onStateChange?: (state: DurableSessionClientState) => void;
  readonly onProtocolError?: (code: DurableWsErrorCode, message: string) => void;
}

export interface DurableSessionClient {
  readonly state: DurableSessionClientState;
  readonly nextSeq: number;
  readonly nextEntitySeq: number | undefined;
  sendPing(): boolean;
  requestResume(afterSeq?: number, afterEntitySeq?: number): boolean;
  setPresence(clientId: string, options?: { readonly label?: string; readonly status?: DurablePresenceStatus }): boolean;
  close(): void;
}

function tryUnrefTimer(timer: unknown): void {
  if (typeof timer === 'object' && timer !== null) {
    const unref: unknown = Reflect.get(timer, 'unref');
    if (typeof unref === 'function') {
      Reflect.apply(unref, timer, []);
    }
  }
}

function extractMessageData(event: unknown): string | ArrayBuffer | undefined {
  if (typeof event === 'string' || event instanceof ArrayBuffer) {
    return event;
  }
  if (typeof event === 'object' && event !== null) {
    const data: unknown = Reflect.get(event, 'data');
    if (typeof data === 'string' || data instanceof ArrayBuffer) {
      return data;
    }
  }
  return undefined;
}

/**
 * Create a browser/client WebSocket consumer for {@link HibernatableSessionBridge}
 * with exponential backoff reconnect, automatic `session/resume` cursor catch-up,
 * and monotonic `seq` deduplication.
 */
export function createDurableSessionClient(options: DurableSessionClientOptions): DurableSessionClient {
  if (typeof options.url === 'string') {
    if (options.url.trim().length === 0) {
      throw new TypeError('DurableSessionClient requires a non-empty url');
    }
  } else if (typeof options.url !== 'function') {
    throw new TypeError('DurableSessionClient requires a url string or builder function');
  }
  const initialAfterSeq = options.initialAfterSeq ?? 0;
  if (!Number.isSafeInteger(initialAfterSeq) || initialAfterSeq < 0) {
    throw new RangeError(`initialAfterSeq must be a non-negative safe integer, got ${String(initialAfterSeq)}`);
  }
  const maxFrameBytes = options.maxFrameBytes ?? DEFAULT_WS_MAX_FRAME_BYTES;
  if (!Number.isSafeInteger(maxFrameBytes) || maxFrameBytes < 1) {
    throw new RangeError(`maxFrameBytes must be a positive safe integer, got ${String(maxFrameBytes)}`);
  }
  const reconnectEnabled = options.reconnect ?? true;
  const sendResumeOnReconnect = options.sendResumeOnReconnect ?? typeof options.url === 'string';
  const initialDelayMs = options.initialReconnectDelayMs ?? 250;
  const maxDelayMs = options.maxReconnectDelayMs ?? 10_000;
  if (!Number.isSafeInteger(initialDelayMs) || initialDelayMs < 0) {
    throw new RangeError(`initialReconnectDelayMs must be a non-negative safe integer`);
  }
  if (!Number.isSafeInteger(maxDelayMs) || maxDelayMs < initialDelayMs) {
    throw new RangeError(`maxReconnectDelayMs must be >= initialReconnectDelayMs`);
  }
  const maxReconnectAttempts = options.maxReconnectAttempts;
  if (maxReconnectAttempts !== undefined && (!Number.isSafeInteger(maxReconnectAttempts) || maxReconnectAttempts < 0)) {
    throw new RangeError(`maxReconnectAttempts must be a non-negative safe integer`);
  }
  const heartbeatIntervalMs = options.heartbeatIntervalMs;
  if (heartbeatIntervalMs !== undefined && (!Number.isSafeInteger(heartbeatIntervalMs) || heartbeatIntervalMs < 1)) {
    throw new RangeError(`heartbeatIntervalMs must be a positive safe integer`);
  }
  const heartbeatTimeoutMs =
    options.heartbeatTimeoutMs ?? (heartbeatIntervalMs !== undefined ? Math.min(heartbeatIntervalMs, 5000) : undefined);
  if (heartbeatTimeoutMs !== undefined && (!Number.isSafeInteger(heartbeatTimeoutMs) || heartbeatTimeoutMs < 1)) {
    throw new RangeError(`heartbeatTimeoutMs must be a positive safe integer`);
  }

  const createSocket: (url: string) => DurableWebSocketLike =
    options.createSocket ??
    ((url: string) => {
      if (typeof WebSocket === 'undefined') {
        throw new Error('Global WebSocket is unavailable; pass options.createSocket');
      }
      return new WebSocket(url);
    });

  const initialAfterEntitySeq = options.initialAfterEntitySeq;
  if (
    initialAfterEntitySeq !== undefined &&
    (!Number.isSafeInteger(initialAfterEntitySeq) || initialAfterEntitySeq < 0)
  ) {
    throw new RangeError(`initialAfterEntitySeq must be a non-negative safe integer`);
  }

  let state: DurableSessionClientState = 'connecting';
  let nextSeq = initialAfterSeq;
  let nextEntitySeq: number | undefined = initialAfterEntitySeq;
  let closed = false;
  let hasConnectedOnce = false;
  let reconnectAttempt = 0;
  let reconnectTimer: ReturnType<typeof setTimeout> | undefined;
  let heartbeatInterval: ReturnType<typeof setInterval> | undefined;
  let heartbeatWatchdog: ReturnType<typeof setTimeout> | undefined;
  let currentSocket: DurableWebSocketLike | undefined;
  let detachSocketListeners: (() => void) | undefined;

  const resolveUrl = (cursor: number, entityCursor: number | undefined): string => {
    const resolved = typeof options.url === 'function' ? options.url(cursor, entityCursor) : options.url;
    if (typeof resolved !== 'string' || resolved.trim().length === 0) {
      throw new TypeError('DurableSessionClient url builder must return a non-empty string');
    }
    return resolved;
  };

  const setState = (next: DurableSessionClientState): void => {
    if (state === next) return;
    state = next;
    try {
      options.onStateChange?.(next);
    } catch {
      // Isolate observer faults.
    }
  };

  const sendFrame = (frame: DurableWsClientFrame): boolean => {
    if (closed || state !== 'connected' || currentSocket === undefined) {
      return false;
    }
    try {
      currentSocket.send(JSON.stringify(frame));
      return true;
    } catch {
      return false;
    }
  };

  const clearReconnectTimer = (): void => {
    if (reconnectTimer !== undefined) {
      clearTimeout(reconnectTimer);
      reconnectTimer = undefined;
    }
  };

  const clearHeartbeatWatchdog = (): void => {
    if (heartbeatWatchdog !== undefined) {
      clearTimeout(heartbeatWatchdog);
      heartbeatWatchdog = undefined;
    }
  };

  const clearHeartbeatTimers = (): void => {
    if (heartbeatInterval !== undefined) {
      clearInterval(heartbeatInterval);
      heartbeatInterval = undefined;
    }
    clearHeartbeatWatchdog();
  };

  const dropStaleSocket = (ws: DurableWebSocketLike, code: number, reason: string): void => {
    if (closed || currentSocket !== ws) return;
    clearHeartbeatTimers();
    detachSocketListeners?.();
    detachSocketListeners = undefined;
    currentSocket = undefined;
    try {
      ws.close(code, reason);
    } catch {
      // Ignore close errors on stale socket.
    }
    scheduleReconnect();
  };

  const scheduleReconnect = (): void => {
    if (closed || !reconnectEnabled || (maxReconnectAttempts !== undefined && reconnectAttempt >= maxReconnectAttempts)) {
      setState('closed');
      return;
    }
    setState('reconnecting');
    const delay = Math.min(maxDelayMs, initialDelayMs * 2 ** reconnectAttempt);
    reconnectAttempt += 1;
    clearReconnectTimer();
    reconnectTimer = setTimeout(() => {
      reconnectTimer = undefined;
      if (!closed) {
        connect(true);
      }
    }, delay);
    tryUnrefTimer(reconnectTimer);
  };

  const connect = (isRetry: boolean): void => {
    if (closed) return;
    detachSocketListeners?.();
    detachSocketListeners = undefined;

    setState(hasConnectedOnce ? 'reconnecting' : 'connecting');
    let ws: DurableWebSocketLike;
    try {
      ws = createSocket(resolveUrl(nextSeq, nextEntitySeq));
    } catch (error) {
      if (isRetry) {
        scheduleReconnect();
        return;
      }
      throw error;
    }
    currentSocket = ws;

    const onOpen = (): void => {
      if (closed || currentSocket !== ws) return;
      const isReconnect = hasConnectedOnce;
      hasConnectedOnce = true;
      reconnectAttempt = 0;
      setState('connected');
      if (isReconnect && sendResumeOnReconnect) {
        sendFrame({
          type: 'session/resume',
          afterSeq: nextSeq,
          ...(nextEntitySeq !== undefined ? { afterEntitySeq: nextEntitySeq } : {}),
        });
      }
      clearHeartbeatTimers();
      if (heartbeatIntervalMs !== undefined && heartbeatTimeoutMs !== undefined) {
        heartbeatInterval = setInterval(() => {
          if (closed || currentSocket !== ws || state !== 'connected') return;
          if (!sendFrame({ type: 'ping' })) {
            dropStaleSocket(ws, 4000, 'heartbeat_send_failed');
            return;
          }
          if (heartbeatWatchdog === undefined) {
            heartbeatWatchdog = setTimeout(() => {
              heartbeatWatchdog = undefined;
              dropStaleSocket(ws, 4000, 'heartbeat_timeout');
            }, heartbeatTimeoutMs);
            tryUnrefTimer(heartbeatWatchdog);
          }
        }, heartbeatIntervalMs);
        tryUnrefTimer(heartbeatInterval);
      }
    };

    const onMessage = (rawEvent: unknown): void => {
      if (closed || currentSocket !== ws) return;
      const data = extractMessageData(rawEvent);
      if (data === undefined) return;
      const parsed = parseServerWsFrame(data, maxFrameBytes);
      if (!parsed.ok) {
        try {
          options.onProtocolError?.(parsed.code, parsed.message);
        } catch {
          // Isolate observer faults.
        }
        return;
      }
      clearHeartbeatWatchdog();

      switch (parsed.frame.type) {
        case 'pong':
          break;
        case 'session/event': {
          if (parsed.frame.event.seq < nextSeq) return;
          nextSeq = parsed.frame.event.seq + 1;
          try {
            options.onEvent?.(parsed.frame.event, parsed.frame.sessionId);
          } catch {
            // Isolate observer faults.
          }
          break;
        }
        case 'session/caught_up': {
          if (parsed.frame.nextSeq > nextSeq) {
            nextSeq = parsed.frame.nextSeq;
          }
          if (
            parsed.frame.nextEntitySeq !== undefined &&
            (nextEntitySeq === undefined || parsed.frame.nextEntitySeq > nextEntitySeq)
          ) {
            nextEntitySeq = parsed.frame.nextEntitySeq;
          }
          if (parsed.frame.entitySyncTruncated === true) {
            try {
              options.onEntitySyncTruncated?.(
                parsed.frame.nextEntitySeq ?? nextEntitySeq ?? 0,
                parsed.frame.sessionId,
              );
            } catch {
              // Isolate observer faults.
            }
          }
          try {
            options.onCaughtUp?.(parsed.frame.nextSeq, parsed.frame.sessionId);
          } catch {
            // Isolate observer faults.
          }
          break;
        }
        case 'session/delta': {
          try {
            options.onDelta?.(parsed.frame);
          } catch {
            // Isolate observer faults.
          }
          break;
        }
        case 'presence/update': {
          try {
            options.onPresence?.(parsed.frame.clients, parsed.frame.sessionId);
          } catch {
            // Isolate observer faults.
          }
          break;
        }
        case 'entity/update': {
          const seq = parsed.frame.entitySeq;
          if (seq !== undefined) {
            if (nextEntitySeq !== undefined && seq < nextEntitySeq) return;
            nextEntitySeq = seq + 1;
          }
          try {
            options.onEntityUpdate?.(parsed.frame);
          } catch {
            // Isolate observer faults.
          }
          break;
        }
        case 'harness/event': {
          try {
            options.onHarnessEvent?.(parsed.frame.event);
          } catch {
            // Isolate observer faults.
          }
          break;
        }
        case 'error': {
          try {
            options.onProtocolError?.(parsed.frame.code, parsed.frame.message);
          } catch {
            // Isolate observer faults.
          }
          break;
        }
      }
    };

    const onClose = (): void => {
      if (currentSocket !== ws) return;
      clearHeartbeatTimers();
      detachSocketListeners?.();
      detachSocketListeners = undefined;
      currentSocket = undefined;
      scheduleReconnect();
    };

    const onError = (): void => {
      // Browser WebSocket emits close after error; keep state handling on close.
    };

    ws.addEventListener('open', onOpen);
    ws.addEventListener('message', onMessage);
    ws.addEventListener('close', onClose);
    ws.addEventListener('error', onError);
    detachSocketListeners = () => {
      ws.removeEventListener('open', onOpen);
      ws.removeEventListener('message', onMessage);
      ws.removeEventListener('close', onClose);
      ws.removeEventListener('error', onError);
    };
  };

  connect(false);

  return {
    get state() {
      return state;
    },
    get nextSeq() {
      return nextSeq;
    },
    get nextEntitySeq() {
      return nextEntitySeq;
    },
    sendPing() {
      return sendFrame({ type: 'ping' });
    },
    requestResume(afterSeq?: number, afterEntitySeq?: number) {
      const targetSeq = afterSeq ?? nextSeq;
      const targetEntitySeq = afterEntitySeq ?? nextEntitySeq;
      if (!Number.isSafeInteger(targetSeq) || targetSeq < 0) {
        throw new RangeError(`afterSeq must be a non-negative safe integer, got ${String(targetSeq)}`);
      }
      if (targetEntitySeq !== undefined && (!Number.isSafeInteger(targetEntitySeq) || targetEntitySeq < 0)) {
        throw new RangeError(`afterEntitySeq must be a non-negative safe integer, got ${String(targetEntitySeq)}`);
      }
      const sent = sendFrame({
        type: 'session/resume',
        afterSeq: targetSeq,
        ...(targetEntitySeq !== undefined ? { afterEntitySeq: targetEntitySeq } : {}),
      });
      if (sent) {
        if (afterSeq !== undefined) nextSeq = targetSeq;
        if (afterEntitySeq !== undefined) nextEntitySeq = targetEntitySeq;
      }
      return sent;
    },
    setPresence(clientId: string, presenceOptions?: { readonly label?: string; readonly status?: DurablePresenceStatus }) {
      if (typeof clientId !== 'string' || clientId.length === 0) {
        throw new TypeError('setPresence requires a non-empty clientId');
      }
      return sendFrame({
        type: 'presence/set',
        clientId,
        ...(presenceOptions?.label !== undefined ? { label: presenceOptions.label } : {}),
        ...(presenceOptions?.status !== undefined ? { status: presenceOptions.status } : {}),
      });
    },
    close() {
      if (closed) return;
      closed = true;
      clearReconnectTimer();
      clearHeartbeatTimers();
      detachSocketListeners?.();
      detachSocketListeners = undefined;
      const ws = currentSocket;
      currentSocket = undefined;
      setState('closed');
      if (ws !== undefined) {
        try {
          ws.close();
        } catch {
          // Ignore close errors during teardown.
        }
      }
    },
  };
}
