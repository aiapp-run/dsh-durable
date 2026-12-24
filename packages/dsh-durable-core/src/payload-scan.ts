export interface PayloadBudget {
  readonly maxDepth: number;
  readonly maxNodes: number;
  readonly maxStringBytes: number;
}

export const STORAGE_PAYLOAD_BUDGET: PayloadBudget = {
  maxDepth: 64,
  maxNodes: 20_000,
  maxStringBytes: 1_048_576,
};

export type PayloadViolationFace = 'forbidden-key' | 'depth' | 'nodes' | 'bytes';

export interface PayloadViolation {
  readonly face: PayloadViolationFace;
  readonly limit: number;
}

export const FORBIDDEN_PROTOTYPE_KEYS: ReadonlySet<string> = new Set(['__proto__', 'constructor', 'prototype']);

interface ScanFrame {
  readonly value: object;
  readonly depth: number;
  readonly keys: readonly string[];
}

const utf8Encoder = new TextEncoder();
const utf8Decoder = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true });

export function scanPayloadBudget(value: unknown, budget: PayloadBudget): PayloadViolation | undefined {
  const seen = new Set<unknown>();
  let nodes = 0;
  let stringBytes = 0;
  const stack: ScanFrame[] = [];
  const pushValue = (candidate: unknown, depth: number): PayloadViolation | undefined => {
    if (typeof candidate === 'string') {
      stringBytes += utf8Encoder.encode(candidate).byteLength;
      return stringBytes > budget.maxStringBytes ? { face: 'bytes', limit: budget.maxStringBytes } : undefined;
    }
    if (typeof candidate !== 'object' || candidate === null || seen.has(candidate)) return undefined;
    seen.add(candidate);
    nodes += 1;
    if (depth > budget.maxDepth) return { face: 'depth', limit: budget.maxDepth };
    if (nodes > budget.maxNodes) return { face: 'nodes', limit: budget.maxNodes };
    stack.push({ value: candidate, depth, keys: Object.getOwnPropertyNames(candidate) });
    return undefined;
  };

  let violation = pushValue(value, 1);
  while (violation === undefined && stack.length > 0) {
    const frame = stack.pop();
    if (frame === undefined) break;
    for (const key of frame.keys) {
      if (FORBIDDEN_PROTOTYPE_KEYS.has(key)) {
        return { face: 'forbidden-key', limit: budget.maxDepth };
      }
      violation = pushValue(Reflect.get(frame.value, key), frame.depth + 1);
      if (violation !== undefined) return violation;
    }
  }
  return violation;
}

export class SafeJsonError extends Error {
  readonly code: 'invalid_json' | 'payload_budget' | 'size_limit';
  readonly violation?: PayloadViolation;

  constructor(code: 'invalid_json' | 'payload_budget' | 'size_limit', message: string, violation?: PayloadViolation) {
    super(message);
    this.name = 'SafeJsonError';
    this.code = code;
    if (violation !== undefined) this.violation = violation;
  }
}

export function parseSafeJson(text: string, budget: PayloadBudget = STORAGE_PAYLOAD_BUDGET): unknown {
  let parsed: unknown;
  try {
    parsed = JSON.parse(text);
  } catch {
    throw new SafeJsonError('invalid_json', 'payload is not valid JSON');
  }
  const violation = scanPayloadBudget(parsed, budget);
  if (violation !== undefined) {
    throw new SafeJsonError('payload_budget', `payload violated ${violation.face} budget (${violation.limit})`, violation);
  }
  return parsed;
}

export async function readBoundedJsonResponse(
  response: Response,
  maxBytes: number = STORAGE_PAYLOAD_BUDGET.maxStringBytes,
  budget: PayloadBudget = STORAGE_PAYLOAD_BUDGET,
): Promise<unknown> {
  const declared = response.headers?.get('content-length')?.trim();
  if (declared !== undefined) {
    if (!/^[0-9]+$/.test(declared)) {
      await response.body?.cancel().catch(() => undefined);
      throw new SafeJsonError('size_limit', 'response content-length is malformed');
    }
    const declaredBytes = Number(declared);
    if (!Number.isSafeInteger(declaredBytes) || declaredBytes > maxBytes) {
      await response.body?.cancel().catch(() => undefined);
      throw new SafeJsonError('size_limit', `response content-length exceeds ${maxBytes} bytes`);
    }
  }
  if (Object.hasOwn(response, 'json') || response.body == null) {
    let parsed: unknown;
    try {
      parsed = await response.json();
    } catch {
      throw new SafeJsonError('invalid_json', 'payload is not valid JSON');
    }
    const violation = scanPayloadBudget(parsed, budget);
    if (violation !== undefined) {
      throw new SafeJsonError('payload_budget', `payload violated ${violation.face} budget (${violation.limit})`, violation);
    }
    const serialized = JSON.stringify(parsed);
    if (serialized !== undefined && utf8Encoder.encode(serialized).byteLength > maxBytes) {
      throw new SafeJsonError('size_limit', `response body exceeds ${maxBytes} bytes`);
    }
    return parsed;
  }
  const reader = response.body.getReader();
  const chunks: Uint8Array[] = [];
  let total = 0;
  try {
    for (;;) {
      const next = await reader.read();
      if (next.done) break;
      total += next.value.byteLength;
      if (total > maxBytes) {
        await reader.cancel().catch(() => undefined);
        throw new SafeJsonError('size_limit', `response body exceeds ${maxBytes} bytes`);
      }
      chunks.push(next.value);
    }
  } catch (err) {
    await reader.cancel().catch(() => undefined);
    throw err;
  } finally {
    reader.releaseLock();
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
    throw new SafeJsonError('invalid_json', 'response body is not valid UTF-8');
  }
  return parseSafeJson(text, budget);
}
