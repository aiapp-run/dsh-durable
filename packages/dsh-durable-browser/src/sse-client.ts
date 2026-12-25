import {
  STORAGE_PAYLOAD_BUDGET,
  parseSafeJson,
  readBoundedJsonResponse,
} from '@aiapp-dsh/dsh-durable-core/payload-scan';
import type { DurableWsServerFrame } from '@aiapp-dsh/dsh-durable-core/ws-protocol';

type SessionEventFrame = Extract<DurableWsServerFrame, { readonly type: 'session/event' }>;
type SessionDeltaFrame = Extract<DurableWsServerFrame, { readonly type: 'session/delta' }>;
type EntityUpdateFrame = Extract<DurableWsServerFrame, { readonly type: 'entity/update' }>;
type SessionId = SessionEventFrame['sessionId'];
type SessionEvent = SessionEventFrame['event'];

export type DurableSseClientState = 'connecting' | 'connected' | 'reconnecting' | 'closed';

export class DurableSseHttpError extends Error {
  readonly status: number;
  readonly code: string;
  readonly body?: unknown;

  constructor(status: number, code: string, body?: unknown) {
    super(`Durable SSE request failed (${status}: ${code})`);
    this.name = 'DurableSseHttpError';
    this.status = status;
    this.code = code;
    if (body !== undefined) {
      this.body = body;
    }
  }
}

export interface DurableSseClientOptions {
  readonly url: string | ((afterSeq: number, afterEntitySeq?: number) => string);
  readonly fetch?: typeof globalThis.fetch;
  readonly headers?:
    | Readonly<Record<string, string>>
    | (() => Readonly<Record<string, string>> | Promise<Readonly<Record<string, string>>>);
  readonly initialAfterSeq?: number;
  readonly initialAfterEntitySeq?: number;
  readonly maxEventBytes?: number;
  readonly reconnect?: boolean;
  readonly reconnectBaseDelayMs?: number;
  readonly reconnectMaxDelayMs?: number;
  readonly maxReconnectAttempts?: number;
  readonly signal?: AbortSignal;
  readonly onEvent?: (event: SessionEvent, sessionId: SessionId) => void;
  readonly onDelta?: (delta: SessionDeltaFrame) => void;
  readonly onEntityUpdate?: (update: EntityUpdateFrame) => void;
  readonly onEntitySyncTruncated?: (nextEntitySeq: number, sessionId?: SessionId) => void;
  readonly onCaughtUp?: (nextSeq: number, sessionId?: SessionId) => void;
  readonly onStateChange?: (state: DurableSseClientState) => void;
  readonly onError?: (error: unknown) => void;
}

export interface DurableSseClient {
  readonly state: DurableSseClientState;
  readonly nextSeq: number;
  readonly nextEntitySeq: number | undefined;
  close(): void;
}

class SseProtocolViolationError extends Error {
  constructor(message: string, cause?: unknown) {
    super(message, cause !== undefined ? { cause } : undefined);
    this.name = 'SseProtocolViolationError';
  }
}

function tryUnrefTimer(timer: unknown): void {
  if (typeof timer === 'object' && timer !== null) {
    const unref: unknown = Reflect.get(timer, 'unref');
    if (typeof unref === 'function') {
      Reflect.apply(unref, timer, []);
    }
  }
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

function isNonRetryableStatus(status: number): boolean {
  return status >= 400 && status < 500 && status !== 408 && status !== 429;
}

function parseDeltaFrame(raw: unknown): SessionDeltaFrame | undefined {
  if (typeof raw !== 'object' || raw === null || Array.isArray(raw)) return undefined;
  const sessionId = Reflect.get(raw, 'sessionId');
  const turn = Reflect.get(raw, 'turn');
  const step = Reflect.get(raw, 'step');
  const channel = Reflect.get(raw, 'channel');
  const delta = Reflect.get(raw, 'delta');
  if (
    typeof sessionId !== 'string' ||
    sessionId.length === 0 ||
    typeof turn !== 'number' ||
    !Number.isSafeInteger(turn) ||
    turn < 0 ||
    typeof step !== 'number' ||
    !Number.isSafeInteger(step) ||
    step < 0 ||
    (channel !== 'text' && channel !== 'reasoning') ||
    typeof delta !== 'string'
  ) {
    return undefined;
  }
  return {
    type: 'session/delta',
    sessionId: sessionId as SessionId,
    turn,
    step,
    channel,
    delta,
  };
}

function parseEntityUpdateFrame(raw: unknown): EntityUpdateFrame | undefined {
  if (typeof raw !== 'object' || raw === null || Array.isArray(raw)) return undefined;
  const entitySeq = Reflect.get(raw, 'entitySeq');
  const sessionId = Reflect.get(raw, 'sessionId');
  const entityType = Reflect.get(raw, 'entityType');
  const entityId = Reflect.get(raw, 'entityId');
  const op = Reflect.get(raw, 'op');
  const rev = Reflect.get(raw, 'rev');
  const value = Reflect.get(raw, 'value');
  if (
    (entitySeq !== undefined && (typeof entitySeq !== 'number' || !Number.isSafeInteger(entitySeq) || entitySeq < 0)) ||
    typeof sessionId !== 'string' ||
    sessionId.length === 0 ||
    typeof entityType !== 'string' ||
    entityType.length === 0 ||
    typeof entityId !== 'string' ||
    entityId.length === 0 ||
    (op !== 'put' && op !== 'delete') ||
    typeof rev !== 'number' ||
    !Number.isSafeInteger(rev) ||
    rev < 0
  ) {
    return undefined;
  }
  return {
    type: 'entity/update',
    ...(entitySeq !== undefined ? { entitySeq } : {}),
    sessionId: sessionId as SessionId,
    entityType,
    entityId,
    op,
    rev,
    ...(value !== undefined ? { value } : {}),
  };
}

/**
 * Create a browser-safe `fetch`-based SSE client for `@aiapp-dsh/dsh-durable-node`
 * (`GET /sessions/:id/events`) supporting custom auth headers, `afterSeq` resume,
 * fatal UTF-8 chunked decoding, and bounded frame parsing.
 */
export function createDurableSseClient(options: DurableSseClientOptions): DurableSseClient {
  if (typeof options.url === 'string') {
    if (options.url.trim().length === 0) {
      throw new TypeError('DurableSseClient requires a non-empty url');
    }
  } else if (typeof options.url !== 'function') {
    throw new TypeError('DurableSseClient requires a url string or builder function');
  }

  const fetchImpl = options.fetch ?? globalThis.fetch;
  if (typeof fetchImpl !== 'function') {
    throw new Error('fetch is unavailable; pass DurableSseClientOptions.fetch');
  }

  const maxEventBytes = options.maxEventBytes ?? STORAGE_PAYLOAD_BUDGET.maxStringBytes;
  if (!Number.isSafeInteger(maxEventBytes) || maxEventBytes < 1) {
    throw new RangeError(`maxEventBytes must be a positive safe integer, got ${String(maxEventBytes)}`);
  }

  const initialAfterSeq = options.initialAfterSeq ?? 0;
  if (!Number.isSafeInteger(initialAfterSeq) || initialAfterSeq < 0) {
    throw new RangeError(`initialAfterSeq must be a non-negative safe integer, got ${String(initialAfterSeq)}`);
  }
  const initialAfterEntitySeq = options.initialAfterEntitySeq;
  if (
    initialAfterEntitySeq !== undefined &&
    (!Number.isSafeInteger(initialAfterEntitySeq) || initialAfterEntitySeq < 0)
  ) {
    throw new RangeError(
      `initialAfterEntitySeq must be a non-negative safe integer, got ${String(initialAfterEntitySeq)}`,
    );
  }

  const reconnectEnabled = options.reconnect ?? true;
  const reconnectBaseDelayMs = options.reconnectBaseDelayMs ?? 250;
  const reconnectMaxDelayMs = options.reconnectMaxDelayMs ?? 5000;
  const maxReconnectAttempts = options.maxReconnectAttempts ?? Number.POSITIVE_INFINITY;

  let currentState: DurableSseClientState = 'connecting';
  let cursorSeq = initialAfterSeq;
  let entityCursorSeq: number | undefined = initialAfterEntitySeq;
  let closed = false;
  let reconnectAttempt = 0;
  let reconnectTimer: ReturnType<typeof setTimeout> | undefined;
  let activeAbort: AbortController | undefined;
  let activeReader: ReadableStreamDefaultReader<Uint8Array> | undefined;

  const setState = (next: DurableSseClientState): void => {
    if (currentState === next) return;
    currentState = next;
    try {
      options.onStateChange?.(next);
    } catch {
      // Isolate observer callback errors.
    }
  };

  const emitError = (error: unknown): void => {
    try {
      options.onError?.(error);
    } catch {
      // Isolate observer callback errors.
    }
  };

  const clearReconnectTimer = (): void => {
    if (reconnectTimer !== undefined) {
      clearTimeout(reconnectTimer);
      reconnectTimer = undefined;
    }
  };

  const onExternalAbort = (): void => {
    close();
  };
  if (options.signal !== undefined) {
    if (options.signal.aborted) {
      closed = true;
      currentState = 'closed';
    } else {
      options.signal.addEventListener('abort', onExternalAbort, { once: true });
    }
  }

  const close = (): void => {
    if (closed) return;
    closed = true;
    clearReconnectTimer();
    options.signal?.removeEventListener('abort', onExternalAbort);
    if (activeAbort !== undefined && !activeAbort.signal.aborted) {
      activeAbort.abort();
    }
    activeAbort = undefined;
    const reader = activeReader;
    activeReader = undefined;
    if (reader !== undefined) {
      void reader.cancel().catch(() => undefined);
    }
    setState('closed');
  };

  const buildUrl = (): string => {
    if (typeof options.url === 'function') {
      return options.url(cursorSeq, entityCursorSeq);
    }
    const parsed = new URL(options.url);
    parsed.searchParams.set('afterSeq', String(cursorSeq));
    if (entityCursorSeq !== undefined) {
      parsed.searchParams.set('afterEntitySeq', String(entityCursorSeq));
    }
    return parsed.toString();
  };

  const resolveHeaders = async (): Promise<Record<string, string>> => {
    const base =
      typeof options.headers === 'function'
        ? await options.headers()
        : (options.headers ?? {});
    return {
      accept: 'text/event-stream',
      ...base,
    };
  };

  const dispatchSseEvent = (eventName: string, dataText: string): void => {
    if (dataText.length === 0) return;
    let parsed: unknown;
    try {
      parsed = parseSafeJson(dataText, STORAGE_PAYLOAD_BUDGET);
    } catch (err) {
      emitError(err);
      return;
    }
    if (typeof parsed !== 'object' || parsed === null || Array.isArray(parsed)) {
      return;
    }
    if (eventName === 'session/event') {
      const sessionId = Reflect.get(parsed, 'sessionId');
      const event = Reflect.get(parsed, 'event');
      if (typeof sessionId !== 'string' || sessionId.length === 0 || typeof event !== 'object' || event === null) {
        return;
      }
      const seq = Reflect.get(event, 'seq');
      if (typeof seq === 'number' && Number.isSafeInteger(seq) && seq >= 0) {
        if (seq < cursorSeq) {
          return;
        }
        cursorSeq = seq + 1;
      }
      try {
        options.onEvent?.(event as SessionEvent, sessionId as SessionId);
      } catch {
        // Isolate observer callback errors.
      }
      return;
    }
    if (eventName === 'session/delta') {
      const delta = parseDeltaFrame(parsed);
      if (delta !== undefined) {
        try {
          options.onDelta?.(delta);
        } catch {
          // Isolate observer callback errors.
        }
      }
      return;
    }
    if (eventName === 'entity/update') {
      const update = parseEntityUpdateFrame(parsed);
      if (update !== undefined) {
        if (update.entitySeq !== undefined) {
          if (entityCursorSeq !== undefined && update.entitySeq < entityCursorSeq) {
            return;
          }
          entityCursorSeq = update.entitySeq + 1;
        }
        try {
          options.onEntityUpdate?.(update);
        } catch {
          // Isolate observer callback errors.
        }
      }
      return;
    }
    if (eventName === 'session/caught_up') {
      const nextSeq = Reflect.get(parsed, 'nextSeq');
      const nextEntitySeq = Reflect.get(parsed, 'nextEntitySeq');
      const entitySyncTruncated = Reflect.get(parsed, 'entitySyncTruncated');
      const sessionId = Reflect.get(parsed, 'sessionId');
      const validSessionId =
        typeof sessionId === 'string' && sessionId.length > 0 ? (sessionId as SessionId) : undefined;
      if (
        typeof nextEntitySeq === 'number' &&
        Number.isSafeInteger(nextEntitySeq) &&
        nextEntitySeq >= 0 &&
        (entityCursorSeq === undefined || nextEntitySeq > entityCursorSeq)
      ) {
        entityCursorSeq = nextEntitySeq;
      }
      if (entitySyncTruncated === true) {
        try {
          options.onEntitySyncTruncated?.(
            typeof nextEntitySeq === 'number' && Number.isSafeInteger(nextEntitySeq) && nextEntitySeq >= 0
              ? nextEntitySeq
              : (entityCursorSeq ?? 0),
            validSessionId,
          );
        } catch {
          // Isolate observer callback errors.
        }
      }
      if (typeof nextSeq === 'number' && Number.isSafeInteger(nextSeq) && nextSeq >= 0) {
        if (nextSeq > cursorSeq) {
          cursorSeq = nextSeq;
        }
        try {
          options.onCaughtUp?.(nextSeq, validSessionId);
        } catch {
          // Isolate observer callback errors.
        }
      }
    }
  };

  const scheduleReconnect = (): void => {
    if (closed || !reconnectEnabled || reconnectAttempt >= maxReconnectAttempts) {
      close();
      return;
    }
    const delay = Math.min(reconnectMaxDelayMs, Math.round(reconnectBaseDelayMs * Math.pow(2, reconnectAttempt)));
    reconnectAttempt += 1;
    setState('reconnecting');
    clearReconnectTimer();
    reconnectTimer = setTimeout(() => {
      reconnectTimer = undefined;
      if (!closed) {
        void runLoop();
      }
    }, delay);
    tryUnrefTimer(reconnectTimer);
  };

  const runLoop = async (): Promise<void> => {
    if (closed) return;
    setState(reconnectAttempt > 0 ? 'reconnecting' : 'connecting');
    const attemptAbort = new AbortController();
    activeAbort = attemptAbort;

    try {
      const headers = await resolveHeaders();
      if (closed || attemptAbort.signal.aborted) return;

      const response = await fetchImpl(buildUrl(), {
        method: 'GET',
        headers,
        signal: attemptAbort.signal,
      });
      if (closed || attemptAbort.signal.aborted) {
        await response.body?.cancel().catch(() => undefined);
        return;
      }

      if (!response.ok) {
        let errorBody: unknown;
        try {
          errorBody = await readBoundedJsonResponse(response, maxEventBytes);
        } catch {
          errorBody = undefined;
        }
        const httpErr = new DurableSseHttpError(
          response.status,
          extractErrorCode(response.status, errorBody),
          errorBody,
        );
        emitError(httpErr);
        if (isNonRetryableStatus(response.status)) {
          close();
          return;
        }
        scheduleReconnect();
        return;
      }

      if (response.body === null) {
        emitError(new Error('SSE response missing readable body'));
        scheduleReconnect();
        return;
      }

      reconnectAttempt = 0;
      setState('connected');

      const reader = response.body.getReader();
      activeReader = reader;
      const decoder = new TextDecoder('utf-8', { fatal: true, ignoreBOM: false });
      const utf8Encoder = new TextEncoder();

      let lineBuf = '';
      let lineBytes = 0;
      let eventName = 'message';
      let dataLines: string[] = [];
      let eventDataBytes = 0;
      let lastWasCr = false;

      const flushEvent = (): void => {
        if (dataLines.length > 0) {
          const joined = dataLines.join('\n');
          const name = eventName;
          eventName = 'message';
          dataLines = [];
          eventDataBytes = 0;
          dispatchSseEvent(name, joined);
        } else {
          eventName = 'message';
          eventDataBytes = 0;
        }
      };

      const processLine = (line: string): void => {
        if (line.length === 0) {
          flushEvent();
          return;
        }
        if (line.startsWith(':')) {
          return;
        }
        const colonIdx = line.indexOf(':');
        const field = colonIdx === -1 ? line : line.slice(0, colonIdx);
        let value = colonIdx === -1 ? '' : line.slice(colonIdx + 1);
        if (value.startsWith(' ')) {
          value = value.slice(1);
        }
        if (field === 'event') {
          eventName = value;
        } else if (field === 'data') {
          const addBytes = utf8Encoder.encode(value).byteLength + (dataLines.length > 0 ? 1 : 0);
          eventDataBytes += addBytes;
          if (eventDataBytes > maxEventBytes) {
            throw new RangeError(`SSE event payload exceeds ${maxEventBytes} bytes`);
          }
          dataLines.push(value);
        }
      };

      const feedText = (chunkText: string): void => {
        let start = 0;
        for (let i = 0; i < chunkText.length; i += 1) {
          const ch = chunkText.charCodeAt(i);
          if (ch === 10 /* \n */) {
            if (lastWasCr && i === start) {
              lastWasCr = false;
              start = i + 1;
              continue;
            }
            lastWasCr = false;
            const part = chunkText.slice(start, i);
            lineBytes += utf8Encoder.encode(part).byteLength;
            if (lineBytes > maxEventBytes) {
              throw new RangeError(`SSE line exceeds ${maxEventBytes} bytes`);
            }
            lineBuf += part;
            processLine(lineBuf);
            lineBuf = '';
            lineBytes = 0;
            start = i + 1;
          } else if (ch === 13 /* \r */) {
            const part = chunkText.slice(start, i);
            lineBytes += utf8Encoder.encode(part).byteLength;
            if (lineBytes > maxEventBytes) {
              throw new RangeError(`SSE line exceeds ${maxEventBytes} bytes`);
            }
            lineBuf += part;
            processLine(lineBuf);
            lineBuf = '';
            lineBytes = 0;
            lastWasCr = true;
            start = i + 1;
          } else {
            lastWasCr = false;
          }
        }
        if (start < chunkText.length) {
          const tail = chunkText.slice(start);
          lineBytes += utf8Encoder.encode(tail).byteLength;
          if (lineBytes > maxEventBytes) {
            throw new RangeError(`SSE line exceeds ${maxEventBytes} bytes`);
          }
          lineBuf += tail;
        }
      };

      let fatalProtocolViolation = false;
      try {
        for (;;) {
          const next = await reader.read();
          if (next.done) {
            let tail = '';
            try {
              tail = decoder.decode();
            } catch (decodeErr) {
              throw new SseProtocolViolationError('Invalid UTF-8 sequence in SSE stream', decodeErr);
            }
            if (tail.length > 0) {
              feedText(tail);
            }
            if (lineBuf.length > 0) {
              processLine(lineBuf);
              lineBuf = '';
              lineBytes = 0;
            }
            flushEvent();
            break;
          }
          let decoded = '';
          try {
            decoded = decoder.decode(next.value, { stream: true });
          } catch (decodeErr) {
            throw new SseProtocolViolationError('Invalid UTF-8 sequence in SSE stream', decodeErr);
          }
          if (decoded.length > 0) {
            feedText(decoded);
          }
        }
      } catch (err) {
        if (!closed && !attemptAbort.signal.aborted) {
          if (err instanceof RangeError || err instanceof SseProtocolViolationError) {
            fatalProtocolViolation = true;
          }
          emitError(err);
        }
      } finally {
        if (activeReader === reader) {
          activeReader = undefined;
        }
        await reader.cancel().catch(() => undefined);
        reader.releaseLock();
      }

      if (fatalProtocolViolation) {
        close();
        return;
      }
      if (!closed) {
        scheduleReconnect();
      }
    } catch (err) {
      if (closed || attemptAbort.signal.aborted) return;
      emitError(err);
      scheduleReconnect();
    } finally {
      if (activeAbort === attemptAbort) {
        activeAbort = undefined;
      }
    }
  };

  if (!closed) {
    void runLoop();
  }

  return {
    get state() {
      return currentState;
    },
    get nextSeq() {
      return cursorSeq;
    },
    get nextEntitySeq() {
      return entityCursorSeq;
    },
    close,
  };
}
