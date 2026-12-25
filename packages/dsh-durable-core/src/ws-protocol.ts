import type { SessionEvent, SessionId } from '@deepseek-ai/dsh-session';
import type { DurableHarnessEvent } from './harness.ts';
import { FORBIDDEN_PROTOTYPE_KEYS, parseSafeJson } from './payload-scan.ts';

export const DEFAULT_WS_MAX_FRAME_BYTES = 65_536;

export type DurableWsErrorCode = 'FRAME_TOO_LARGE' | 'INVALID_FRAME' | 'RESUME_FAILED';

export type DurablePresenceStatus = 'viewing' | 'typing' | 'idle';

export interface DurablePresenceClient {
  readonly clientId: string;
  readonly label?: string;
  readonly status: DurablePresenceStatus;
  readonly updatedAt: number;
}

export type DurableWsClientFrame =
  | { readonly type: 'ping' }
  | { readonly type: 'session/resume'; readonly afterSeq: number; readonly afterEntitySeq?: number }
  | {
      readonly type: 'presence/set';
      readonly clientId: string;
      readonly label?: string;
      readonly status?: DurablePresenceStatus;
    };

export type DurableWsServerFrame =
  | { readonly type: 'pong' }
  | { readonly type: 'session/event'; readonly sessionId: SessionId; readonly event: SessionEvent }
  | {
      readonly type: 'session/caught_up';
      readonly sessionId: SessionId;
      readonly nextSeq: number;
      readonly nextEntitySeq?: number;
      readonly entitySyncTruncated?: boolean;
    }
  | {
      readonly type: 'session/delta';
      readonly sessionId: SessionId;
      readonly turn: number;
      readonly step: number;
      readonly channel: 'text' | 'reasoning';
      readonly delta: string;
    }
  | { readonly type: 'presence/update'; readonly sessionId: SessionId; readonly clients: readonly DurablePresenceClient[] }
  | {
      readonly type: 'entity/update';
      readonly entitySeq?: number;
      readonly sessionId: SessionId;
      readonly entityType: string;
      readonly entityId: string;
      readonly op: 'put' | 'delete';
      readonly rev: number;
      readonly value?: unknown;
    }
  | { readonly type: 'harness/event'; readonly event: DurableHarnessEvent }
  | { readonly type: 'error'; readonly code: DurableWsErrorCode; readonly message: string };

export type WsFrameParseResult<T> =
  | { readonly ok: true; readonly frame: T }
  | { readonly ok: false; readonly code: 'FRAME_TOO_LARGE' | 'INVALID_FRAME'; readonly message: string };

const utf8Decoder = new TextDecoder('utf-8', { fatal: true, ignoreBOM: false });
const utf8Encoder = new TextEncoder();

const VALID_ERROR_CODES = new Set<string>(['FRAME_TOO_LARGE', 'INVALID_FRAME', 'RESUME_FAILED']);
const VALID_PRESENCE_STATUSES = new Set<string>(['viewing', 'typing', 'idle']);
const PRESENCE_MAX_STRING = 128;
const PRESENCE_MAX_CLIENTS = 128;
const VALID_HARNESS_EVENT_KINDS = new Set<string>([
  'request_admitted',
  'request_completed',
  'request_failed',
  'session_forked',
  'session_recovered',
]);

function isPlainRecord(value: unknown): value is Record<string, unknown> {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) return false;
  for (const key of Object.getOwnPropertyNames(value)) {
    if (FORBIDDEN_PROTOTYPE_KEYS.has(key)) return false;
  }
  return true;
}

function isNonEmptyString(value: unknown): value is string {
  return typeof value === 'string' && value.length > 0;
}

function isNonNegativeSafeInt(value: unknown): value is number {
  return typeof value === 'number' && Number.isSafeInteger(value) && value >= 0;
}

function parseHarnessEvent(raw: unknown): DurableHarnessEvent | undefined {
  if (!isPlainRecord(raw)) return undefined;
  const kind = Reflect.get(raw, 'kind');
  if (typeof kind !== 'string' || !VALID_HARNESS_EVENT_KINDS.has(kind)) return undefined;

  switch (kind) {
    case 'request_admitted':
    case 'request_completed': {
      const requestId = Reflect.get(raw, 'requestId');
      const sessionId = Reflect.get(raw, 'sessionId');
      if (!isNonEmptyString(requestId)) return undefined;
      if (sessionId !== undefined && !isNonEmptyString(sessionId)) return undefined;
      return {
        kind,
        requestId,
        ...(sessionId !== undefined ? { sessionId: sessionId as SessionId } : {}),
      };
    }
    case 'request_failed': {
      const requestId = Reflect.get(raw, 'requestId');
      const errorCode = Reflect.get(raw, 'errorCode');
      const sessionId = Reflect.get(raw, 'sessionId');
      if (!isNonEmptyString(requestId) || !isNonEmptyString(errorCode)) return undefined;
      if (sessionId !== undefined && !isNonEmptyString(sessionId)) return undefined;
      return {
        kind,
        requestId,
        errorCode,
        ...(sessionId !== undefined ? { sessionId: sessionId as SessionId } : {}),
      };
    }
    case 'session_forked': {
      const sourceSessionId = Reflect.get(raw, 'sourceSessionId');
      const newSessionId = Reflect.get(raw, 'newSessionId');
      const inheritedEventCount = Reflect.get(raw, 'inheritedEventCount');
      if (
        !isNonEmptyString(sourceSessionId) ||
        !isNonEmptyString(newSessionId) ||
        !isNonNegativeSafeInt(inheritedEventCount)
      ) {
        return undefined;
      }
      return {
        kind,
        sourceSessionId: sourceSessionId as SessionId,
        newSessionId: newSessionId as SessionId,
        inheritedEventCount,
      };
    }
    case 'session_recovered': {
      const sessionId = Reflect.get(raw, 'sessionId');
      const repairedToolCalls = Reflect.get(raw, 'repairedToolCalls');
      if (!isNonEmptyString(sessionId) || !isNonNegativeSafeInt(repairedToolCalls)) {
        return undefined;
      }
      return {
        kind,
        sessionId: sessionId as SessionId,
        repairedToolCalls,
      };
    }
    default:
      return undefined;
  }
}

export function decodeWsFrameText(
  message: string | ArrayBuffer,
  maxFrameBytes: number = DEFAULT_WS_MAX_FRAME_BYTES,
): { readonly ok: true; readonly text: string } | { readonly ok: false; readonly code: 'FRAME_TOO_LARGE' | 'INVALID_FRAME'; readonly message: string } {
  if (!Number.isSafeInteger(maxFrameBytes) || maxFrameBytes < 1) {
    throw new RangeError(`maxFrameBytes must be a positive safe integer, got ${String(maxFrameBytes)}`);
  }
  if (typeof message === 'string') {
    if (utf8Encoder.encode(message).byteLength > maxFrameBytes) {
      return {
        ok: false,
        code: 'FRAME_TOO_LARGE',
        message: `WebSocket frame exceeds ${String(maxFrameBytes)} bytes`,
      };
    }
    return { ok: true, text: message };
  }
  if (message.byteLength > maxFrameBytes) {
    return {
      ok: false,
      code: 'FRAME_TOO_LARGE',
      message: `WebSocket frame exceeds ${String(maxFrameBytes)} bytes`,
    };
  }
  try {
    return { ok: true, text: utf8Decoder.decode(message) };
  } catch {
    return {
      ok: false,
      code: 'INVALID_FRAME',
      message: 'WebSocket binary frame must be valid UTF-8 JSON',
    };
  }
}

function parseJsonRecordFrame(
  message: string | ArrayBuffer,
  maxFrameBytes: number,
):
  | { readonly ok: true; readonly record: Record<string, unknown> }
  | { readonly ok: false; readonly code: 'FRAME_TOO_LARGE' | 'INVALID_FRAME'; readonly message: string } {
  const decoded = decodeWsFrameText(message, maxFrameBytes);
  if (!decoded.ok) return decoded;
  let parsed: unknown;
  try {
    parsed = parseSafeJson(decoded.text);
  } catch {
    return { ok: false, code: 'INVALID_FRAME', message: 'WebSocket frame must be valid JSON' };
  }
  if (!isPlainRecord(parsed)) {
    return { ok: false, code: 'INVALID_FRAME', message: 'WebSocket frame must be a JSON object' };
  }
  return { ok: true, record: parsed };
}

export function parseClientWsFrame(
  message: string | ArrayBuffer,
  maxFrameBytes: number = DEFAULT_WS_MAX_FRAME_BYTES,
): WsFrameParseResult<DurableWsClientFrame> {
  const json = parseJsonRecordFrame(message, maxFrameBytes);
  if (!json.ok) return json;
  const type = Reflect.get(json.record, 'type');
  if (type === 'ping') {
    return { ok: true, frame: { type: 'ping' } };
  }
  if (type === 'session/resume') {
    const afterSeq = Reflect.get(json.record, 'afterSeq');
    if (typeof afterSeq !== 'number' || !Number.isSafeInteger(afterSeq) || afterSeq < 0) {
      return {
        ok: false,
        code: 'INVALID_FRAME',
        message: 'session/resume requires a non-negative safe integer afterSeq',
      };
    }
    const afterEntitySeq = Reflect.get(json.record, 'afterEntitySeq');
    if (afterEntitySeq !== undefined && !isNonNegativeSafeInt(afterEntitySeq)) {
      return {
        ok: false,
        code: 'INVALID_FRAME',
        message: 'session/resume afterEntitySeq must be a non-negative safe integer',
      };
    }
    return {
      ok: true,
      frame: {
        type: 'session/resume',
        afterSeq,
        ...(afterEntitySeq !== undefined ? { afterEntitySeq } : {}),
      },
    };
  }
  if (type === 'presence/set') {
    const clientId = Reflect.get(json.record, 'clientId');
    const label = Reflect.get(json.record, 'label');
    const status = Reflect.get(json.record, 'status');
    if (
      !isNonEmptyString(clientId) ||
      clientId.length > PRESENCE_MAX_STRING ||
      (label !== undefined && (typeof label !== 'string' || label.length > PRESENCE_MAX_STRING)) ||
      (status !== undefined && (typeof status !== 'string' || !VALID_PRESENCE_STATUSES.has(status)))
    ) {
      return { ok: false, code: 'INVALID_FRAME', message: 'Invalid presence/set frame' };
    }
    return {
      ok: true,
      frame: {
        type: 'presence/set',
        clientId,
        ...(label !== undefined ? { label } : {}),
        ...(status !== undefined ? { status: status as DurablePresenceStatus } : {}),
      },
    };
  }
  return { ok: false, code: 'INVALID_FRAME', message: 'Unknown client WebSocket frame type' };
}

export function parseServerWsFrame(
  message: string | ArrayBuffer,
  maxFrameBytes: number = DEFAULT_WS_MAX_FRAME_BYTES,
): WsFrameParseResult<DurableWsServerFrame> {
  const json = parseJsonRecordFrame(message, maxFrameBytes);
  if (!json.ok) return json;
  const type = Reflect.get(json.record, 'type');

  if (type === 'pong') {
    return { ok: true, frame: { type: 'pong' } };
  }

  if (type === 'session/event') {
    const sessionId = Reflect.get(json.record, 'sessionId');
    const event = Reflect.get(json.record, 'event');
    if (typeof sessionId !== 'string' || sessionId.length === 0 || !isPlainRecord(event)) {
      return { ok: false, code: 'INVALID_FRAME', message: 'Invalid session/event frame' };
    }
    const seq = Reflect.get(event, 'seq');
    const eventType = Reflect.get(event, 'type');
    if (
      typeof seq !== 'number' ||
      !Number.isSafeInteger(seq) ||
      seq < 0 ||
      typeof eventType !== 'string' ||
      eventType.length === 0
    ) {
      return { ok: false, code: 'INVALID_FRAME', message: 'Invalid event payload in session/event frame' };
    }
    return {
      ok: true,
      frame: {
        type: 'session/event',
        sessionId: sessionId as SessionId,
        event: event as SessionEvent,
      },
    };
  }

  if (type === 'session/caught_up') {
    const sessionId = Reflect.get(json.record, 'sessionId');
    const nextSeq = Reflect.get(json.record, 'nextSeq');
    const nextEntitySeq = Reflect.get(json.record, 'nextEntitySeq');
    const entitySyncTruncated = Reflect.get(json.record, 'entitySyncTruncated');
    if (
      typeof sessionId !== 'string' ||
      sessionId.length === 0 ||
      typeof nextSeq !== 'number' ||
      !Number.isSafeInteger(nextSeq) ||
      nextSeq < 0 ||
      (nextEntitySeq !== undefined && !isNonNegativeSafeInt(nextEntitySeq)) ||
      (entitySyncTruncated !== undefined && typeof entitySyncTruncated !== 'boolean')
    ) {
      return { ok: false, code: 'INVALID_FRAME', message: 'Invalid session/caught_up frame' };
    }
    return {
      ok: true,
      frame: {
        type: 'session/caught_up',
        sessionId: sessionId as SessionId,
        nextSeq,
        ...(nextEntitySeq !== undefined ? { nextEntitySeq } : {}),
        ...(entitySyncTruncated !== undefined ? { entitySyncTruncated } : {}),
      },
    };
  }

  if (type === 'session/delta') {
    const sessionId = Reflect.get(json.record, 'sessionId');
    const turn = Reflect.get(json.record, 'turn');
    const step = Reflect.get(json.record, 'step');
    const channel = Reflect.get(json.record, 'channel');
    const delta = Reflect.get(json.record, 'delta');
    if (
      !isNonEmptyString(sessionId) ||
      !isNonNegativeSafeInt(turn) ||
      !isNonNegativeSafeInt(step) ||
      (channel !== 'text' && channel !== 'reasoning') ||
      typeof delta !== 'string'
    ) {
      return { ok: false, code: 'INVALID_FRAME', message: 'Invalid session/delta frame' };
    }
    return {
      ok: true,
      frame: {
        type: 'session/delta',
        sessionId: sessionId as SessionId,
        turn,
        step,
        channel,
        delta,
      },
    };
  }

  if (type === 'entity/update') {
    const entitySeq = Reflect.get(json.record, 'entitySeq');
    const sessionId = Reflect.get(json.record, 'sessionId');
    const entityType = Reflect.get(json.record, 'entityType');
    const entityId = Reflect.get(json.record, 'entityId');
    const op = Reflect.get(json.record, 'op');
    const rev = Reflect.get(json.record, 'rev');
    const value = Reflect.get(json.record, 'value');
    if (
      (entitySeq !== undefined && !isNonNegativeSafeInt(entitySeq)) ||
      !isNonEmptyString(sessionId) ||
      !isNonEmptyString(entityType) ||
      !isNonEmptyString(entityId) ||
      (op !== 'put' && op !== 'delete') ||
      !isNonNegativeSafeInt(rev)
    ) {
      return { ok: false, code: 'INVALID_FRAME', message: 'Invalid entity/update frame' };
    }
    return {
      ok: true,
      frame: {
        type: 'entity/update',
        ...(entitySeq !== undefined ? { entitySeq } : {}),
        sessionId: sessionId as SessionId,
        entityType,
        entityId,
        op,
        rev,
        ...(value !== undefined ? { value } : {}),
      },
    };
  }

  if (type === 'presence/update') {
    const sessionId = Reflect.get(json.record, 'sessionId');
    const clientsRaw = Reflect.get(json.record, 'clients');
    if (!isNonEmptyString(sessionId) || !Array.isArray(clientsRaw) || clientsRaw.length > PRESENCE_MAX_CLIENTS) {
      return { ok: false, code: 'INVALID_FRAME', message: 'Invalid presence/update frame' };
    }
    const clients: DurablePresenceClient[] = [];
    for (const item of clientsRaw) {
      if (!isPlainRecord(item)) {
        return { ok: false, code: 'INVALID_FRAME', message: 'Invalid client entry in presence/update' };
      }
      const clientId = Reflect.get(item, 'clientId');
      const label = Reflect.get(item, 'label');
      const status = Reflect.get(item, 'status');
      const updatedAt = Reflect.get(item, 'updatedAt');
      if (
        !isNonEmptyString(clientId) ||
        clientId.length > PRESENCE_MAX_STRING ||
        (label !== undefined && (typeof label !== 'string' || label.length > PRESENCE_MAX_STRING)) ||
        typeof status !== 'string' ||
        !VALID_PRESENCE_STATUSES.has(status) ||
        !isNonNegativeSafeInt(updatedAt)
      ) {
        return { ok: false, code: 'INVALID_FRAME', message: 'Invalid client entry in presence/update' };
      }
      clients.push({
        clientId,
        ...(label !== undefined ? { label } : {}),
        status: status as DurablePresenceStatus,
        updatedAt,
      });
    }
    return {
      ok: true,
      frame: {
        type: 'presence/update',
        sessionId: sessionId as SessionId,
        clients,
      },
    };
  }

  if (type === 'harness/event') {
    const parsedEvent = parseHarnessEvent(Reflect.get(json.record, 'event'));
    if (parsedEvent === undefined) {
      return { ok: false, code: 'INVALID_FRAME', message: 'Invalid harness/event frame' };
    }
    return {
      ok: true,
      frame: {
        type: 'harness/event',
        event: parsedEvent,
      },
    };
  }

  if (type === 'error') {
    const code = Reflect.get(json.record, 'code');
    const errMessage = Reflect.get(json.record, 'message');
    if (typeof code !== 'string' || !VALID_ERROR_CODES.has(code) || typeof errMessage !== 'string') {
      return { ok: false, code: 'INVALID_FRAME', message: 'Invalid error frame' };
    }
    return {
      ok: true,
      frame: {
        type: 'error',
        code: code as DurableWsErrorCode,
        message: errMessage,
      },
    };
  }

  return { ok: false, code: 'INVALID_FRAME', message: 'Unknown server WebSocket frame type' };
}
