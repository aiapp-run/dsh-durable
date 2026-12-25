import {
  FORBIDDEN_PROTOTYPE_KEYS,
  decodeRouteSegment,
  isSessionAuthorized,
  parseSafeJson,
  type ControlPlaneAuthResult,
  type ControlPlaneAuthScope,
} from '@aiapp-dsh/dsh-durable-core';

export interface DurableObjectStubLike {
  fetch(request: Request): Promise<Response>;
}

export interface DurableObjectNamespaceLike {
  idFromName(name: string): unknown;
  get(id: unknown): DurableObjectStubLike;
}

export type DshDurableShardStrategy = 'session' | 'tenant' | 'workspace';

export interface DshDurableWorkerRouterOptions {
  readonly namespace: DurableObjectNamespaceLike;
  readonly authorize?: (request: Request) => Promise<ControlPlaneAuthResult> | ControlPlaneAuthResult;
  readonly shardStrategy?: DshDurableShardStrategy;
  readonly maxBodyBytes?: number;
  readonly forwardHealth?: boolean;
  readonly defaultShardKey?: string;
  readonly resolveShardKey?: (input: {
    readonly sessionId?: string;
    readonly auth?: ControlPlaneAuthScope;
    readonly request: Request;
    readonly url: URL;
  }) => string | undefined;
}

const DEFAULT_MAX_BODY_BYTES = 65_536;
const SESSION_ID_MAX_CHARS = 256;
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

/**
 * Validate a session identifier for Worker-level DO sharding, rejecting
 * empty strings, oversized IDs, path traversal, slashes, and control characters.
 */
export function validateRouterSessionId(raw: string): boolean {
  if (raw.length === 0 || raw.length > SESSION_ID_MAX_CHARS) return false;
  if (raw === '.' || raw === '..') return false;
  for (let i = 0; i < raw.length; i += 1) {
    const code = raw.charCodeAt(i);
    if (code <= 0x1f || code === 0x7f) return false;
    if (code === 0x2f /* / */ || code === 0x5c /* \ */) return false;
  }
  return true;
}

function decodeAndValidateSessionSegment(rawSegment: string): string | undefined {
  if (/%2f|%5c|%00/i.test(rawSegment)) {
    return undefined;
  }
  const decoded = decodeRouteSegment(rawSegment);
  if (decoded === undefined || !validateRouterSessionId(decoded)) {
    return undefined;
  }
  return decoded;
}

async function readBoundedBytes(
  request: Request,
  maxBodyBytes: number,
): Promise<{ readonly ok: true; readonly bytes: Uint8Array } | { readonly ok: false; readonly status: number; readonly error: string }> {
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
    return { ok: true, bytes: new Uint8Array(0) };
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
  const merged = new Uint8Array(total);
  let offset = 0;
  for (const chunk of chunks) {
    merged.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return { ok: true, bytes: merged };
}

function resolveShardKeyForRequest(
  options: DshDurableWorkerRouterOptions,
  input: {
    readonly sessionId?: string;
    readonly auth?: ControlPlaneAuthScope;
    readonly request: Request;
    readonly url: URL;
  },
): { readonly ok: true; readonly shardKey: string } | { readonly ok: false; readonly status: number; readonly error: string } {
  const custom = options.resolveShardKey?.(input);
  if (custom !== undefined && custom.length > 0) {
    return { ok: true, shardKey: custom };
  }
  if (input.auth?.tenantId !== undefined && !validateRouterSessionId(input.auth.tenantId)) {
    return { ok: false, status: 400, error: 'invalid_tenant_id' };
  }
  const strategy = options.shardStrategy ?? 'session';
  if (strategy === 'tenant') {
    if (input.auth?.tenantId !== undefined && input.auth.tenantId.length > 0) {
      return { ok: true, shardKey: `tenant:${input.auth.tenantId}` };
    }
    if (options.defaultShardKey !== undefined && options.defaultShardKey.length > 0) {
      return { ok: true, shardKey: options.defaultShardKey };
    }
    return { ok: false, status: 400, error: 'tenant_id_required' };
  }
  if (strategy === 'workspace') {
    const rawWorkspace = input.request.headers.get('x-dsh-workspace-id') ?? input.url.searchParams.get('workspaceId');
    if (rawWorkspace === null || rawWorkspace.length === 0) {
      return { ok: false, status: 400, error: 'workspace_id_required' };
    }
    if (!validateRouterSessionId(rawWorkspace)) {
      return { ok: false, status: 400, error: 'invalid_workspace_id' };
    }
    const key =
      input.auth?.tenantId !== undefined && input.auth.tenantId.length > 0
        ? `workspace:${input.auth.tenantId}:${rawWorkspace}`
        : `workspace:${rawWorkspace}`;
    return { ok: true, shardKey: key };
  }
  if (input.sessionId !== undefined) {
    const key =
      input.auth?.tenantId !== undefined && input.auth.tenantId.length > 0
        ? `${input.auth.tenantId}:session:${input.sessionId}`
        : `session:${input.sessionId}`;
    return { ok: true, shardKey: key };
  }
  if (options.defaultShardKey !== undefined && options.defaultShardKey.length > 0) {
    return { ok: true, shardKey: options.defaultShardKey };
  }
  return { ok: false, status: 400, error: 'shard_key_required' };
}

/**
 * Create a Cloudflare Worker router that enforces fail-closed auth/tenant scoping
 * and shards requests by `sessionId` across a {@link DurableObjectNamespaceLike}.
 */
export function createDshDurableWorkerRouter(
  options: DshDurableWorkerRouterOptions,
): (request: Request) => Promise<Response> {
  const maxBodyBytes = options.maxBodyBytes ?? DEFAULT_MAX_BODY_BYTES;
  if (!Number.isSafeInteger(maxBodyBytes) || maxBodyBytes < 1) {
    throw new RangeError(`maxBodyBytes must be a positive safe integer, got ${String(maxBodyBytes)}`);
  }

  const forwardToShard = (shardKey: string, request: Request): Promise<Response> => {
    const doId = options.namespace.idFromName(shardKey);
    const stub = options.namespace.get(doId);
    return stub.fetch(request);
  };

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

    if (segments.length === 1 && segments[0] === 'health' && options.forwardHealth !== true) {
      if (method !== 'GET') return jsonResponse(405, { error: 'method_not_allowed' });
      return jsonResponse(200, { ok: true });
    }

    if (segments.length >= 2 && segments[0] === 'sessions') {
      const sessionId = decodeAndValidateSessionSegment(segments[1]!);
      if (sessionId === undefined) {
        return jsonResponse(400, { error: 'invalid_session_id' });
      }
      if (!isSessionAuthorized(authScope, sessionId)) {
        return jsonResponse(403, { error: 'forbidden' });
      }
      const resolved = resolveShardKeyForRequest(options, { sessionId, auth: authScope, request, url });
      if (!resolved.ok) {
        return jsonResponse(resolved.status, { error: resolved.error });
      }
      return forwardToShard(resolved.shardKey, request);
    }

    if (segments.length === 1 && segments[0] === 'sessions' && method === 'POST') {
      const bodyBytes = await readBoundedBytes(request, maxBodyBytes);
      if (!bodyBytes.ok) {
        return jsonResponse(bodyBytes.status, { error: bodyBytes.error });
      }
      let text: string;
      try {
        text = utf8Decoder.decode(bodyBytes.bytes);
      } catch {
        return jsonResponse(400, { error: 'invalid_utf8' });
      }
      let parsed: unknown;
      try {
        parsed = text.length === 0 ? {} : parseSafeJson(text);
      } catch {
        return jsonResponse(400, { error: 'invalid_json' });
      }
      if (!isPlainRecord(parsed)) {
        return jsonResponse(400, { error: 'expected_json_object' });
      }
      const idRaw = Reflect.get(parsed, 'id');
      if (typeof idRaw !== 'string' || !validateRouterSessionId(idRaw)) {
        return jsonResponse(400, { error: 'invalid_session_id' });
      }
      if (!isSessionAuthorized(authScope, idRaw)) {
        return jsonResponse(403, { error: 'forbidden' });
      }
      const resolved = resolveShardKeyForRequest(options, { sessionId: idRaw, auth: authScope, request, url });
      if (!resolved.ok) {
        return jsonResponse(resolved.status, { error: resolved.error });
      }
      const forwarded = new Request(request.url, {
        method: request.method,
        headers: request.headers,
        body: text,
      });
      return forwardToShard(resolved.shardKey, forwarded);
    }

    const explicitSession = request.headers.get('x-dsh-session-id') ?? url.searchParams.get('sessionId');
    if (explicitSession !== null) {
      if (!validateRouterSessionId(explicitSession)) {
        return jsonResponse(400, { error: 'invalid_session_id' });
      }
      if (!isSessionAuthorized(authScope, explicitSession)) {
        return jsonResponse(403, { error: 'forbidden' });
      }
      const resolved = resolveShardKeyForRequest(options, { sessionId: explicitSession, auth: authScope, request, url });
      if (!resolved.ok) {
        return jsonResponse(resolved.status, { error: resolved.error });
      }
      return forwardToShard(resolved.shardKey, request);
    }

    const resolved = resolveShardKeyForRequest(options, { auth: authScope, request, url });
    if (!resolved.ok) {
      return jsonResponse(resolved.status, { error: resolved.error });
    }
    return forwardToShard(resolved.shardKey, request);
  };
}
