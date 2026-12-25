import { FORBIDDEN_PROTOTYPE_KEYS } from './payload-scan.ts';

export const BOT_PERSIST_SUBJECT_ID_PATTERN = /^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$/;
export const BOT_PERSIST_BOT_ID_PATTERN = /^[a-z0-9][a-z0-9_-]{0,63}$/;

export const BOT_PERSIST_CHECKPOINT_MAX_BYTES = 65536;
export const BOT_PERSIST_CHECKPOINT_MAX_DEPTH = 16;
export const DEFAULT_BOT_PERSIST_BOTS_PER_SUBJECT = 16;
export const BOT_PERSIST_BOTS_PER_SUBJECT_LIMIT = 64;
export const BOT_PERSIST_ERASURE_STEP_ID = 'bot-persist';

export type BotLifecycleState = 'failed' | 'idle' | 'paused' | 'running' | 'stopped';

export const BOT_PERSIST_LIFECYCLE_STATES: readonly BotLifecycleState[] = ['idle', 'paused', 'running', 'stopped', 'failed'];

export const BOT_PERSIST_TRANSITIONS: Readonly<Record<BotLifecycleState, readonly BotLifecycleState[]>> = {
  failed: ['idle'],
  idle: ['running'],
  paused: ['failed', 'running', 'stopped'],
  running: ['failed', 'paused', 'stopped'],
  stopped: [],
};

const utf8Encoder = new TextEncoder();
const RECORD_KEY_PREFIX = 'bot-persist:';
const RECORD_KEYS: ReadonlySet<string> = new Set(['botId', 'checkpoint', 'revision', 'state', 'subjectId']);
const LIFECYCLE_STATES: ReadonlySet<string> = new Set(BOT_PERSIST_LIFECYCLE_STATES);
const CREATE_INPUT_KEYS: ReadonlySet<string> = new Set(['botId', 'checkpoint', 'subjectId']);
const TRANSITION_INPUT_KEYS: ReadonlySet<string> = new Set(['botId', 'checkpoint', 'expectedRevision', 'subjectId', 'toState']);
const LOOKUP_INPUT_KEYS: ReadonlySet<string> = new Set(['botId', 'subjectId']);
const MAX_CHECKPOINT_NODES = 16384;

export interface BotPersistErasureSubject {
  readonly accountId: string;
  readonly subjectId: string;
}

export interface BotPersistErasureStep {
  readonly stepId: string;
  readonly erase: (subject: BotPersistErasureSubject) => Promise<number> | number;
}

export interface BotPersistRecord {
  readonly botId: string;
  readonly checkpoint: unknown;
  readonly revision: number;
  readonly state: BotLifecycleState;
  readonly subjectId: string;
}

export type BotPersistWriteResult =
  | { readonly ok: true; readonly record: BotPersistRecord }
  | { readonly ok: false; readonly code: 'bot-already-exists' }
  | { readonly ok: false; readonly code: 'bot-cap-reached' }
  | { readonly ok: false; readonly code: 'bot-not-found' }
  | { readonly ok: false; readonly code: 'illegal-transition'; readonly fromState: BotLifecycleState; readonly toState: BotLifecycleState }
  | { readonly ok: false; readonly code: 'revision-conflict'; readonly currentRevision: number };

export type BotPersistCode =
  | 'bot-already-exists'
  | 'bot-cap-reached'
  | 'bot-id-invalid'
  | 'bot-not-found'
  | 'checkpoint-invalid'
  | 'expected-revision-invalid'
  | 'illegal-transition'
  | 'input-field'
  | 'input-non-record'
  | 'options-invalid'
  | 'revision-conflict'
  | 'revision-invalid'
  | 'state-invalid'
  | 'storage-invalid'
  | 'stored-record-invalid'
  | 'subject-invalid';

export class BotPersistError extends Error {
  constructor(readonly code: BotPersistCode, message: string) {
    super(message);
    this.name = 'BotPersistError';
  }
}

export interface BotPersistStorage {
  get(key: string): Promise<unknown>;
  put(key: string, value: unknown): Promise<void>;
  delete(key: string): Promise<boolean>;
  list(options?: { prefix?: string }): Promise<Map<string, unknown>>;
}

export interface BotPersistStore {
  readonly createBot: (input: unknown) => Promise<BotPersistWriteResult>;
  readonly deleteAllForSubject: (subjectId: unknown) => Promise<number>;
  readonly deleteBot: (input: unknown) => Promise<boolean>;
  readonly getBot: (input: unknown) => Promise<BotPersistRecord | undefined>;
  readonly listBots: (subjectId: unknown) => Promise<readonly BotPersistRecord[]>;
  readonly transitionBot: (input: unknown) => Promise<BotPersistWriteResult>;
}

function isPlainPersistRecord(value: unknown): value is Record<string, unknown> {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) return false;
  const proto = Object.getPrototypeOf(value);
  if (proto !== Object.prototype && proto !== null) return false;
  return Object.getOwnPropertyNames(value).every(key => !FORBIDDEN_PROTOTYPE_KEYS.has(key));
}

function refuse(code: BotPersistCode, where: string, expectation: string): BotPersistError {
  return new BotPersistError(code, `bot-persist.${where}: expected ${expectation}`);
}

function isBotLifecycleState(value: unknown): value is BotLifecycleState {
  return typeof value === 'string' && LIFECYCLE_STATES.has(value);
}

function isKvPersistStorage(value: unknown): value is BotPersistStorage {
  if (typeof value !== 'object' || value === null) return false;
  for (const method of ['delete', 'get', 'list', 'put']) {
    if (typeof Reflect.get(value, method) !== 'function') return false;
  }
  return true;
}

function parseSubjectId(value: unknown, where: string): string {
  if (typeof value !== 'string' || !BOT_PERSIST_SUBJECT_ID_PATTERN.test(value)) {
    throw refuse('subject-invalid', where, `a subject id matching ${BOT_PERSIST_SUBJECT_ID_PATTERN.source}`);
  }
  return value;
}

function parseBotId(value: unknown, where: string): string {
  if (typeof value !== 'string' || !BOT_PERSIST_BOT_ID_PATTERN.test(value)) {
    throw refuse('bot-id-invalid', where, `a bot id matching ${BOT_PERSIST_BOT_ID_PATTERN.source}`);
  }
  return value;
}

function assertCheckpointValue(value: unknown, depth: number, seen: Set<object>, nodes: { count: number }): void {
  nodes.count += 1;
  if (nodes.count > MAX_CHECKPOINT_NODES) {
    throw refuse('checkpoint-invalid', 'checkpoint', `a JSON payload of at most ${MAX_CHECKPOINT_NODES} nodes`);
  }
  if (value === null) return;
  if (typeof value === 'string' || typeof value === 'boolean') return;
  if (typeof value === 'number') {
    if (!Number.isFinite(value)) {
      throw refuse('checkpoint-invalid', 'checkpoint', 'JSON numbers without NaN or Infinity');
    }
    return;
  }
  if (typeof value !== 'object') {
    throw refuse('checkpoint-invalid', 'checkpoint', 'a JSON value (string, number, boolean, null, array or plain record)');
  }
  if (seen.has(value)) {
    throw refuse('checkpoint-invalid', 'checkpoint', 'a JSON tree without reference cycles');
  }
  if (depth > BOT_PERSIST_CHECKPOINT_MAX_DEPTH) {
    throw refuse('checkpoint-invalid', 'checkpoint', `a nesting depth of at most ${BOT_PERSIST_CHECKPOINT_MAX_DEPTH}`);
  }
  seen.add(value);
  if (Array.isArray(value)) {
    for (const item of value) assertCheckpointValue(item, depth + 1, seen, nodes);
    return;
  }
  const proto = Object.getPrototypeOf(value);
  if (proto !== Object.prototype && proto !== null) {
    throw refuse('checkpoint-invalid', 'checkpoint', 'a JSON tree of plain records and arrays');
  }
  for (const key of Object.getOwnPropertyNames(value)) {
    if (FORBIDDEN_PROTOTYPE_KEYS.has(key)) {
      throw refuse('checkpoint-invalid', 'checkpoint', 'a JSON tree without forbidden prototype keys');
    }
    assertCheckpointValue(Reflect.get(value, key), depth + 1, seen, nodes);
  }
}

function parseCheckpoint(value: unknown): unknown {
  assertCheckpointValue(value, 1, new Set(), { count: 0 });
  const serialized = JSON.stringify(value);
  if (typeof serialized !== 'string' || utf8Encoder.encode(serialized).byteLength > BOT_PERSIST_CHECKPOINT_MAX_BYTES) {
    throw refuse('checkpoint-invalid', 'checkpoint', `a JSON payload of at most ${BOT_PERSIST_CHECKPOINT_MAX_BYTES} serialized UTF-8 bytes (content withheld)`);
  }
  return value;
}

function parseLookupInput(input: unknown, where: string): { readonly botId: string; readonly subjectId: string } {
  if (!isPlainPersistRecord(input)) {
    throw refuse('input-non-record', where, 'a plain record without forbidden prototype keys');
  }
  const ownKeys = Object.getOwnPropertyNames(input).sort();
  if (ownKeys.length !== LOOKUP_INPUT_KEYS.size || ownKeys[0] !== 'botId' || ownKeys[1] !== 'subjectId') {
    throw refuse('input-field', where, 'exactly the keys botId, subjectId');
  }
  return {
    botId: parseBotId(Reflect.get(input, 'botId'), 'botId'),
    subjectId: parseSubjectId(Reflect.get(input, 'subjectId'), 'subjectId'),
  };
}

function parseRecordShape(raw: unknown): BotPersistRecord {
  if (!isPlainPersistRecord(raw)) {
    throw refuse('input-non-record', 'record', 'a plain record without forbidden prototype keys');
  }
  const ownKeys = Object.getOwnPropertyNames(raw);
  if (ownKeys.length !== RECORD_KEYS.size || ownKeys.some(key => !RECORD_KEYS.has(key))) {
    throw refuse('input-field', 'record', 'exactly the keys botId, checkpoint, revision, state, subjectId');
  }
  const state = raw['state'];
  if (!isBotLifecycleState(state)) {
    throw refuse('state-invalid', 'state', `one of ${BOT_PERSIST_LIFECYCLE_STATES.join(', ')}`);
  }
  const revision = raw['revision'];
  if (typeof revision !== 'number' || !Number.isSafeInteger(revision) || revision < 1) {
    throw refuse('revision-invalid', 'revision', 'a safe integer revision of at least 1');
  }
  return {
    botId: parseBotId(raw['botId'], 'botId'),
    checkpoint: parseCheckpoint(raw['checkpoint']),
    revision,
    state,
    subjectId: parseSubjectId(raw['subjectId'], 'subjectId'),
  };
}

function botRecordKey(subjectId: string, botId: string): string {
  return `${RECORD_KEY_PREFIX}${subjectId}:${botId}`;
}

export function createBotPersistStore(storage: unknown, options?: unknown): BotPersistStore {
  if (!isKvPersistStorage(storage)) {
    throw refuse('storage-invalid', 'storage', 'a storage object with get, put, delete and list functions');
  }
  const store = storage;
  let maxBots = DEFAULT_BOT_PERSIST_BOTS_PER_SUBJECT;
  if (options !== undefined) {
    if (!isPlainPersistRecord(options)) {
      throw refuse('options-invalid', 'options', 'a plain record or undefined');
    }
    const rawMax = Reflect.get(options, 'maxBotsPerSubject');
    const maxValid =
      rawMax === undefined ||
      (typeof rawMax === 'number' && Number.isSafeInteger(rawMax) && rawMax >= 1 && rawMax <= BOT_PERSIST_BOTS_PER_SUBJECT_LIMIT);
    if (Object.getOwnPropertyNames(options).some(key => key !== 'maxBotsPerSubject') || !maxValid) {
      throw refuse('options-invalid', 'options.maxBotsPerSubject', `exactly the optional key maxBotsPerSubject (1 to ${BOT_PERSIST_BOTS_PER_SUBJECT_LIMIT})`);
    }
    if (rawMax !== undefined) maxBots = rawMax;
  }
  const parseStored = (raw: unknown, key: string): BotPersistRecord => {
    try {
      return parseRecordShape(raw);
    } catch (error) {
      if (error instanceof BotPersistError) {
        throw new BotPersistError('stored-record-invalid', `bot-persist.stored record ${key}: failed the record boundary (${error.message})`);
      }
      throw error;
    }
  };
  const prefixFor = (subjectId: string): string => `${RECORD_KEY_PREFIX}${subjectId}:`;
  let tail: Promise<unknown> = Promise.resolve();
  const exclusive = <T>(operation: () => Promise<T>): Promise<T> => {
    const result = tail.then(operation);
    tail = result.catch(() => {});
    return result;
  };
  const createBot = async (input: unknown): Promise<BotPersistWriteResult> => {
    if (!isPlainPersistRecord(input)) {
      throw refuse('input-non-record', 'create', 'a plain record without forbidden prototype keys');
    }
    const ownKeys = Object.getOwnPropertyNames(input);
    if (ownKeys.some(key => !CREATE_INPUT_KEYS.has(key)) || !['botId', 'subjectId'].every(required => ownKeys.includes(required))) {
      throw refuse('input-field', 'create', 'exactly the keys botId, subjectId plus optional checkpoint');
    }
    const subjectId = parseSubjectId(Reflect.get(input, 'subjectId'), 'subjectId');
    const botId = parseBotId(Reflect.get(input, 'botId'), 'botId');
    const checkpointRaw = Reflect.get(input, 'checkpoint');
    const checkpoint = checkpointRaw === undefined ? null : parseCheckpoint(checkpointRaw);
    const key = botRecordKey(subjectId, botId);
    return exclusive(async () => {
      if ((await store.get(key)) !== undefined) {
        return { ok: false, code: 'bot-already-exists' };
      }
      const owned = await store.list({ prefix: prefixFor(subjectId) });
      if (owned.size >= maxBots) {
        return { ok: false, code: 'bot-cap-reached' };
      }
      const record: BotPersistRecord = { botId, checkpoint, revision: 1, state: 'idle', subjectId };
      await store.put(key, record);
      return { ok: true, record };
    });
  };
  const getBot = async (input: unknown): Promise<BotPersistRecord | undefined> => {
    const lookup = parseLookupInput(input, 'get');
    const raw = await store.get(botRecordKey(lookup.subjectId, lookup.botId));
    return raw === undefined ? undefined : parseStored(raw, lookup.botId);
  };
  const listBots = async (subjectId: unknown): Promise<readonly BotPersistRecord[]> => {
    const parsedSubjectId = parseSubjectId(subjectId, 'subjectId');
    const raw = await store.list({ prefix: prefixFor(parsedSubjectId) });
    const bots: BotPersistRecord[] = [];
    for (const [key, value] of raw) bots.push(parseStored(value, key));
    bots.sort((a, b) => (a.botId < b.botId ? -1 : a.botId > b.botId ? 1 : 0));
    return bots;
  };
  const transitionBot = async (input: unknown): Promise<BotPersistWriteResult> => {
    if (!isPlainPersistRecord(input)) {
      throw refuse('input-non-record', 'transition', 'a plain record without forbidden prototype keys');
    }
    const ownKeys = Object.getOwnPropertyNames(input);
    if (ownKeys.some(key => !TRANSITION_INPUT_KEYS.has(key)) || !['botId', 'expectedRevision', 'subjectId', 'toState'].every(required => ownKeys.includes(required))) {
      throw refuse('input-field', 'transition', 'exactly the keys botId, expectedRevision, subjectId, toState plus optional checkpoint');
    }
    const subjectId = parseSubjectId(Reflect.get(input, 'subjectId'), 'subjectId');
    const botId = parseBotId(Reflect.get(input, 'botId'), 'botId');
    const expectedRevision = Reflect.get(input, 'expectedRevision');
    if (typeof expectedRevision !== 'number' || !Number.isSafeInteger(expectedRevision) || expectedRevision < 1) {
      throw refuse('expected-revision-invalid', 'expectedRevision', 'a safe integer revision of at least 1');
    }
    const toState = Reflect.get(input, 'toState');
    if (!isBotLifecycleState(toState)) {
      throw refuse('state-invalid', 'toState', `one of ${BOT_PERSIST_LIFECYCLE_STATES.join(', ')}`);
    }
    const checkpointRaw = Reflect.get(input, 'checkpoint');
    const nextCheckpoint = checkpointRaw === undefined ? undefined : parseCheckpoint(checkpointRaw);
    const key = botRecordKey(subjectId, botId);
    return exclusive(async () => {
      const raw = await store.get(key);
      if (raw === undefined) {
        return { ok: false, code: 'bot-not-found' };
      }
      const current = parseStored(raw, botId);
      if (current.revision !== expectedRevision) {
        return { ok: false, code: 'revision-conflict', currentRevision: current.revision };
      }
      if (!BOT_PERSIST_TRANSITIONS[current.state].some(next => next === toState)) {
        return { ok: false, code: 'illegal-transition', fromState: current.state, toState };
      }
      const record: BotPersistRecord = {
        botId,
        checkpoint: nextCheckpoint === undefined ? current.checkpoint : nextCheckpoint,
        revision: current.revision + 1,
        state: toState,
        subjectId,
      };
      await store.put(key, record);
      return { ok: true, record };
    });
  };
  const deleteBot = async (input: unknown): Promise<boolean> => {
    const lookup = parseLookupInput(input, 'delete');
    return exclusive(() => store.delete(botRecordKey(lookup.subjectId, lookup.botId)));
  };
  const deleteAllForSubject = async (subjectId: unknown): Promise<number> => {
    const parsedSubjectId = parseSubjectId(subjectId, 'subjectId');
    return exclusive(async () => {
      const keys = [...(await store.list({ prefix: prefixFor(parsedSubjectId) })).keys()];
      for (const key of keys) await store.delete(key);
      return keys.length;
    });
  };
  return { createBot, deleteAllForSubject, deleteBot, getBot, listBots, transitionBot };
}

export function createBotPersistErasureStep(store: BotPersistStore): BotPersistErasureStep {
  return {
    stepId: BOT_PERSIST_ERASURE_STEP_ID,
    erase: subject => store.deleteAllForSubject(subject.subjectId),
  };
}
