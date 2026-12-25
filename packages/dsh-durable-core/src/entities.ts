import {
  SessionSeq,
  type PluginRecord,
  type PluginRecordType,
  type SessionEvent,
  type SessionEventInput,
  type SessionId,
} from '@deepseek-ai/dsh-session';
import {
  SessionAlreadyOwnedError,
  SessionPersistenceNotFoundError,
} from '@deepseek-ai/dsh-session-persistence';
import type { DurableSqlHandle, DurableSqlValue } from './contracts.ts';
import { FORBIDDEN_PROTOTYPE_KEYS, STORAGE_PAYLOAD_BUDGET, parseSafeJson, scanPayloadBudget } from './payload-scan.ts';

export type DurableEntityScope = 'session' | 'global';
export type DurableEntityForkPolicy = 'copy' | 'empty' | 'shared';
export type DurableEntityIndexScalar = string | number | boolean;
export type DurableEntityIndexExtractor<T> = (
  value: T,
) => DurableEntityIndexScalar | null | undefined | readonly DurableEntityIndexScalar[];

const ENTITY_TYPE_RE = /^(?:plugin:)?[a-z0-9][a-z0-9._:/-]{0,127}$/;
const INDEX_NAME_RE = /^[a-zA-Z][a-zA-Z0-9_-]{0,63}$/;
const PLUGIN_RECORD_TYPE_RE = /^plugin:[a-z0-9][a-z0-9._-]*(?:\/[a-z0-9][a-z0-9._-]*)*$/;
const ENTITY_ID_MAX_CHARS = 256;
const INDEX_VALUE_MAX_CHARS = 512;
const INDEX_VALUES_PER_FIELD_CAP = 64;
const utf8Encoder = new TextEncoder();

export interface DurableEntityDefinition<T> {
  readonly type: string;
  readonly version: number;
  readonly scope: DurableEntityScope;
  readonly forkPolicy?: DurableEntityForkPolicy;
  readonly parse: (raw: unknown) => T;
  readonly migrate?: (fromVersion: number, raw: unknown) => T;
  readonly indexes?: Readonly<Record<string, DurableEntityIndexExtractor<T>>>;
}

export interface DurableEntityRecord<T = unknown> {
  readonly scope: DurableEntityScope;
  readonly sessionId?: SessionId;
  readonly entityType: string;
  readonly entityId: string;
  readonly version: number;
  readonly rev: number;
  readonly value: T;
  readonly createdAt: number;
  readonly updatedAt: number;
}

export interface DurableEntityChange {
  readonly entitySeq: number;
  readonly scope: DurableEntityScope;
  readonly sessionId?: SessionId;
  readonly entityType: string;
  readonly entityId: string;
  readonly op: 'put' | 'delete';
  readonly rev: number;
  readonly value?: unknown;
}

export interface DurableEntityChangesPage {
  readonly changes: readonly DurableEntityChange[];
  readonly nextEntitySeq: number;
  readonly hasMore: boolean;
  readonly truncated: boolean;
}

export class EntityRevisionConflictError extends Error {
  readonly entityType: string;
  readonly entityId: string;
  readonly expectedRev: number;
  readonly actualRev: number | undefined;

  constructor(entityType: string, entityId: string, expectedRev: number, actualRev: number | undefined) {
    super(
      `Revision conflict for entity "${entityType}:${entityId}": expected rev ${expectedRev}, got ${String(actualRev)}`,
    );
    this.name = 'EntityRevisionConflictError';
    this.entityType = entityType;
    this.entityId = entityId;
    this.expectedRev = expectedRev;
    this.actualRev = actualRev;
  }
}

export class EntityValidationError extends Error {
  constructor(message: string, cause?: unknown) {
    super(message, cause !== undefined ? { cause } : undefined);
    this.name = 'EntityValidationError';
  }
}

export interface DurableEntityTx {
  get<T>(def: DurableEntityDefinition<T>, entityId: string): DurableEntityRecord<T> | undefined;
  list<T>(def: DurableEntityDefinition<T>, options?: { readonly limit?: number }): readonly DurableEntityRecord<T>[];
  queryByIndex<T>(
    def: DurableEntityDefinition<T>,
    indexName: string,
    indexValue: DurableEntityIndexScalar,
    options?: { readonly limit?: number },
  ): readonly DurableEntityRecord<T>[];
  put<T>(
    def: DurableEntityDefinition<T>,
    entityId: string,
    value: T,
    options?: { readonly expectedRev?: number },
  ): DurableEntityRecord<T>;
  delete<T>(
    def: DurableEntityDefinition<T>,
    entityId: string,
    options?: { readonly expectedRev?: number },
  ): boolean;
  appendSessionEvents(events: readonly SessionEventInput[]): readonly SessionEvent[];
  appendPluginEvent(
    type: PluginRecordType,
    data: unknown,
    options?: { readonly ignorable?: true },
  ): PluginRecord & { readonly ignorable?: true };
}

export type DurableCommittedEvent = SessionEvent | (PluginRecord & { readonly ignorable?: true });

export interface DurableEntityCommitInput {
  readonly sessionId?: SessionId;
  readonly tenantId?: string;
  readonly allowActiveWriteHandle?: boolean;
  readonly emitSessionEvents?: boolean;
}

export interface DurableEntityCommitResult<R> {
  readonly result: R;
  readonly changes: readonly DurableEntityChange[];
  readonly committedEvents: readonly DurableCommittedEvent[];
}

export interface DurableEntityStoreOptions {
  readonly storage: DurableSqlHandle;
  readonly definitions?: readonly DurableEntityDefinition<unknown>[];
  readonly isSessionWriteOwned?: (sessionId: SessionId) => boolean;
  readonly onSessionEvents?: (sessionId: SessionId, events: readonly SessionEvent[]) => void;
  readonly onEntityChanges?: (changes: readonly DurableEntityChange[]) => void;
  readonly maxChangelogEntries?: number;
  readonly changelogRetentionMs?: number;
  readonly now?: () => number;
}

export interface DurableEntityStore {
  register<T>(def: DurableEntityDefinition<T>): void;
  commit<R>(
    input: DurableEntityCommitInput,
    fn: (tx: DurableEntityTx) => R extends PromiseLike<unknown> ? never : R,
  ): Promise<DurableEntityCommitResult<R>>;
  get<T>(
    def: DurableEntityDefinition<T>,
    entityId: string,
    sessionId?: SessionId,
    tenantId?: string,
  ): DurableEntityRecord<T> | undefined;
  list<T>(
    def: DurableEntityDefinition<T>,
    options?: { readonly sessionId?: SessionId; readonly tenantId?: string; readonly limit?: number },
  ): readonly DurableEntityRecord<T>[];
  queryByIndex<T>(
    def: DurableEntityDefinition<T>,
    indexName: string,
    indexValue: DurableEntityIndexScalar,
    options?: { readonly sessionId?: SessionId; readonly tenantId?: string; readonly limit?: number },
  ): readonly DurableEntityRecord<T>[];
  queryByIndexRaw(input: {
    readonly scope: DurableEntityScope;
    readonly sessionId?: SessionId;
    readonly tenantId?: string;
    readonly entityType: string;
    readonly indexName: string;
    readonly indexValue: DurableEntityIndexScalar;
    readonly limit?: number;
  }): readonly DurableEntityRecord<unknown>[];
  getRaw(input: {
    readonly scope: DurableEntityScope;
    readonly sessionId?: SessionId;
    readonly tenantId?: string;
    readonly entityType: string;
    readonly entityId: string;
  }): DurableEntityRecord<unknown> | undefined;
  listRaw(input: {
    readonly scope: DurableEntityScope;
    readonly sessionId?: SessionId;
    readonly tenantId?: string;
    readonly entityType: string;
    readonly limit?: number;
  }): readonly DurableEntityRecord<unknown>[];
  putRaw(input: {
    readonly scope: DurableEntityScope;
    readonly sessionId?: SessionId;
    readonly tenantId?: string;
    readonly entityType: string;
    readonly entityId: string;
    readonly value: unknown;
    readonly expectedRev?: number;
    readonly pluginEvent?: { readonly type: string; readonly data: unknown };
  }): Promise<{ readonly entity: DurableEntityRecord<unknown>; readonly committedEvents: readonly DurableCommittedEvent[] }>;
  deleteRaw(input: {
    readonly scope: DurableEntityScope;
    readonly sessionId?: SessionId;
    readonly tenantId?: string;
    readonly entityType: string;
    readonly entityId: string;
    readonly expectedRev?: number;
  }): Promise<boolean>;
  listChanges(input: {
    readonly scope: DurableEntityScope;
    readonly sessionId?: SessionId;
    readonly tenantId?: string;
    readonly afterEntitySeq?: number;
    readonly limit?: number;
  }): DurableEntityChangesPage;
  forkSessionEntities(sourceSessionId: SessionId, newSessionId: SessionId): Promise<number>;
  purgeSession(sessionId: SessionId): Promise<number>;
}

interface EntityRow extends Record<string, DurableSqlValue> {
  scope_key: string;
  entity_type: string;
  entity_id: string;
  version: number;
  rev: number;
  payload_json: string;
  created_at: number;
  updated_at: number;
}

interface EntityChangelogRow extends Record<string, DurableSqlValue> {
  entity_seq: number;
  scope_key: string;
  scope: string;
  session_id: string | null;
  entity_type: string;
  entity_id: string;
  op: string;
  rev: number;
  payload_json: string | null;
  created_at: number;
}

function validateEntityType(entityType: string): void {
  if (!ENTITY_TYPE_RE.test(entityType)) {
    throw new EntityValidationError(`Invalid entity type "${entityType}"`);
  }
}

function validateIndexName(indexName: string): void {
  if (!INDEX_NAME_RE.test(indexName) || FORBIDDEN_PROTOTYPE_KEYS.has(indexName)) {
    throw new EntityValidationError(`Invalid entity index name "${indexName}"`);
  }
}

function encodeIndexScalar(value: DurableEntityIndexScalar): string {
  if (typeof value === 'string') {
    if (value.length > INDEX_VALUE_MAX_CHARS || value.includes('\0')) {
      throw new EntityValidationError('Indexed string value exceeds max length or contains NUL byte');
    }
    return value;
  }
  if (typeof value === 'number') {
    if (!Number.isFinite(value)) {
      throw new EntityValidationError('Indexed number value must be finite');
    }
    return String(value);
  }
  if (typeof value === 'boolean') {
    return value ? 'true' : 'false';
  }
  throw new EntityValidationError(`Unsupported indexed scalar type "${typeof value}"`);
}

function validateEntityId(entityId: string): void {
  if (entityId.length === 0 || entityId.length > ENTITY_ID_MAX_CHARS) {
    throw new EntityValidationError(`Invalid entity id length (${entityId.length})`);
  }
  for (let i = 0; i < entityId.length; i += 1) {
    const code = entityId.charCodeAt(i);
    if (code <= 0x1f || code === 0x7f) {
      throw new EntityValidationError('Entity id must not contain control characters');
    }
  }
}

function validateTenantId(tenantId: string | undefined): string | undefined {
  if (tenantId === undefined) return undefined;
  if (tenantId.length === 0 || tenantId.length > ENTITY_ID_MAX_CHARS || tenantId === '.' || tenantId === '..') {
    throw new EntityValidationError(`Invalid tenantId "${tenantId}"`);
  }
  for (let i = 0; i < tenantId.length; i += 1) {
    const code = tenantId.charCodeAt(i);
    if (code <= 0x1f || code === 0x7f || code === 0x2f /* / */ || code === 0x5c /* \ */) {
      throw new EntityValidationError('tenantId must not contain control characters or path separators');
    }
  }
  return tenantId;
}

function validateScopeAndSession(
  scope: DurableEntityScope,
  sessionId: SessionId | undefined,
  tenantId: string | undefined,
): string {
  if (scope === 'session') {
    if (typeof sessionId !== 'string' || sessionId.length === 0) {
      throw new EntityValidationError('Session-scoped entity requires a non-empty sessionId');
    }
    return `session:${sessionId}`;
  }
  const validTenant = validateTenantId(tenantId);
  return validTenant !== undefined ? `global:${validTenant}` : 'global';
}

function assertRegisteredScope(
  def: DurableEntityDefinition<unknown> | undefined,
  scope: DurableEntityScope,
  entityType: string,
): void {
  if (def !== undefined && def.scope !== scope) {
    throw new EntityValidationError(
      `Entity "${entityType}" is registered as scope "${def.scope}", got "${scope}"`,
    );
  }
}

function assertPayloadValid(value: unknown): string {
  const violation = scanPayloadBudget(value, STORAGE_PAYLOAD_BUDGET);
  if (violation !== undefined) {
    throw new EntityValidationError(`Entity payload violated ${violation.face} budget (${violation.limit})`);
  }
  const encoded = JSON.stringify(value);
  if (encoded === undefined) {
    throw new EntityValidationError('Entity payload must be JSON serializable');
  }
  if (utf8Encoder.encode(encoded).byteLength > STORAGE_PAYLOAD_BUDGET.maxStringBytes) {
    throw new EntityValidationError('Entity payload exceeds serialized byte budget');
  }
  return encoded;
}

function isThenable(value: unknown): boolean {
  if ((typeof value !== 'object' && typeof value !== 'function') || value === null) {
    return false;
  }
  return typeof Reflect.get(value, 'then') === 'function';
}

/**
 * Define a strongly-typed durable business entity with schema version, fork policy,
 * boundary parser, and optional migration hook.
 */
export function defineDurableEntity<T>(spec: DurableEntityDefinition<T>): DurableEntityDefinition<T> {
  validateEntityType(spec.type);
  if (!Number.isSafeInteger(spec.version) || spec.version < 1) {
    throw new RangeError(`Entity version must be a positive safe integer, got ${String(spec.version)}`);
  }
  if (spec.scope !== 'session' && spec.scope !== 'global') {
    throw new TypeError(`Invalid entity scope "${String(spec.scope)}"`);
  }
  let validatedIndexes: Readonly<Record<string, DurableEntityIndexExtractor<T>>> | undefined;
  if (spec.indexes !== undefined) {
    const clean: Record<string, DurableEntityIndexExtractor<T>> = Object.create(null);
    for (const [name, fn] of Object.entries(spec.indexes)) {
      validateIndexName(name);
      if (typeof fn !== 'function') {
        throw new EntityValidationError(`Index extractor "${name}" must be a function`);
      }
      clean[name] = fn;
    }
    validatedIndexes = clean;
  }
  return {
    type: spec.type,
    version: spec.version,
    scope: spec.scope,
    forkPolicy: spec.forkPolicy ?? (spec.scope === 'global' ? 'shared' : 'copy'),
    parse: spec.parse,
    ...(spec.migrate !== undefined ? { migrate: spec.migrate } : {}),
    ...(validatedIndexes !== undefined ? { indexes: validatedIndexes } : {}),
  };
}

/**
 * Create a SQLite-backed {@link DurableEntityStore} sharing {@link DurableSqlHandle}
 * with {@link DurableSessionPersistence} so business entities and session events
 * commit in the exact same synchronous ACID transaction.
 */
export function createDurableEntityStore(options: DurableEntityStoreOptions): DurableEntityStore {
  const { storage } = options;
  const now = options.now ?? (() => Date.now());
  const maxChangelogEntries = options.maxChangelogEntries;
  const changelogRetentionMs = options.changelogRetentionMs;
  if (maxChangelogEntries !== undefined && (!Number.isSafeInteger(maxChangelogEntries) || maxChangelogEntries < 1)) {
    throw new RangeError(`maxChangelogEntries must be a positive safe integer, got ${String(maxChangelogEntries)}`);
  }
  if (changelogRetentionMs !== undefined && (!Number.isSafeInteger(changelogRetentionMs) || changelogRetentionMs < 1)) {
    throw new RangeError(`changelogRetentionMs must be a positive safe integer, got ${String(changelogRetentionMs)}`);
  }
  const registry = new Map<string, DurableEntityDefinition<unknown>>();

  storage.sql.exec(
    `CREATE TABLE IF NOT EXISTS dsh_durable_entities (
      scope_key TEXT NOT NULL,
      entity_type TEXT NOT NULL,
      entity_id TEXT NOT NULL,
      version INTEGER NOT NULL,
      rev INTEGER NOT NULL,
      payload_json TEXT NOT NULL,
      created_at INTEGER NOT NULL,
      updated_at INTEGER NOT NULL,
      PRIMARY KEY (scope_key, entity_type, entity_id)
    )`,
  );
  storage.sql.exec(
    `CREATE INDEX IF NOT EXISTS idx_dsh_durable_entities_type_updated
      ON dsh_durable_entities (scope_key, entity_type, updated_at DESC)`,
  );
  storage.sql.exec(
    `CREATE TABLE IF NOT EXISTS dsh_durable_entity_meta (
      key TEXT PRIMARY KEY,
      value INTEGER NOT NULL
    )`,
  );
  storage.sql.exec(
    `INSERT INTO dsh_durable_entity_meta (key, value) VALUES ('next_entity_seq', 0) ON CONFLICT(key) DO NOTHING`,
  );
  storage.sql.exec(
    `INSERT INTO dsh_durable_entity_meta (key, value) VALUES ('min_retained_entity_seq', 0) ON CONFLICT(key) DO NOTHING`,
  );
  storage.sql.exec(
    `CREATE TABLE IF NOT EXISTS dsh_durable_entity_changelog (
      entity_seq INTEGER PRIMARY KEY,
      scope_key TEXT NOT NULL,
      scope TEXT NOT NULL,
      session_id TEXT,
      entity_type TEXT NOT NULL,
      entity_id TEXT NOT NULL,
      op TEXT NOT NULL,
      rev INTEGER NOT NULL,
      payload_json TEXT,
      created_at INTEGER NOT NULL
    )`,
  );
  storage.sql.exec(
    `CREATE INDEX IF NOT EXISTS idx_dsh_durable_entity_changelog_scope_seq
      ON dsh_durable_entity_changelog (scope_key, entity_seq ASC)`,
  );
  storage.sql.exec(
    `CREATE TABLE IF NOT EXISTS dsh_durable_entity_indexes (
      scope_key TEXT NOT NULL,
      entity_type TEXT NOT NULL,
      index_name TEXT NOT NULL,
      index_value TEXT NOT NULL,
      entity_id TEXT NOT NULL,
      updated_at INTEGER NOT NULL,
      PRIMARY KEY (scope_key, entity_type, index_name, index_value, entity_id)
    )`,
  );
  storage.sql.exec(
    `CREATE INDEX IF NOT EXISTS idx_dsh_durable_entity_indexes_lookup
      ON dsh_durable_entity_indexes (scope_key, entity_type, index_name, index_value, updated_at DESC)`,
  );

  const getMetaSeq = (key: string): number => {
    const row = storage.sql
      .exec<{ value: number }>('SELECT value FROM dsh_durable_entity_meta WHERE key = ?', key)
      .toArray()[0];
    return row?.value ?? 0;
  };

  const allocateEntitySeq = (): number => {
    const current = getMetaSeq('next_entity_seq');
    storage.sql.exec(
      `INSERT INTO dsh_durable_entity_meta (key, value) VALUES ('next_entity_seq', ?)
       ON CONFLICT(key) DO UPDATE SET value = excluded.value`,
      current + 1,
    );
    return current;
  };

  const recordChangelog = (entry: {
    readonly entitySeq: number;
    readonly scopeKey: string;
    readonly scope: DurableEntityScope;
    readonly sessionId: SessionId | undefined;
    readonly entityType: string;
    readonly entityId: string;
    readonly op: 'put' | 'delete';
    readonly rev: number;
    readonly payloadJson: string | null;
    readonly createdAt: number;
  }): void => {
    storage.sql.exec(
      `INSERT INTO dsh_durable_entity_changelog (
        entity_seq, scope_key, scope, session_id, entity_type, entity_id, op, rev, payload_json, created_at
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
      entry.entitySeq,
      entry.scopeKey,
      entry.scope,
      entry.scope === 'session' && entry.sessionId !== undefined ? entry.sessionId : null,
      entry.entityType,
      entry.entityId,
      entry.op,
      entry.rev,
      entry.payloadJson,
      entry.createdAt,
    );
  };

  const pruneChangelog = (): void => {
    if (changelogRetentionMs === undefined && maxChangelogEntries === undefined) return;
    let maxPrunedSeq = -1;
    if (changelogRetentionMs !== undefined) {
      const cutoff = now() - changelogRetentionMs;
      const pruned = storage.sql
        .exec<{ entity_seq: number }>(
          'DELETE FROM dsh_durable_entity_changelog WHERE created_at <= ? RETURNING entity_seq',
          cutoff,
        )
        .toArray();
      for (const row of pruned) {
        if (row.entity_seq > maxPrunedSeq) maxPrunedSeq = row.entity_seq;
      }
    }
    if (maxChangelogEntries !== undefined) {
      const countRow = storage.sql
        .exec<{ cnt: number }>('SELECT COUNT(*) AS cnt FROM dsh_durable_entity_changelog')
        .toArray()[0];
      const cnt = countRow?.cnt ?? 0;
      if (cnt > maxChangelogEntries) {
        const excess = cnt - maxChangelogEntries;
        const pruned = storage.sql
          .exec<{ entity_seq: number }>(
            `DELETE FROM dsh_durable_entity_changelog
             WHERE entity_seq IN (SELECT entity_seq FROM dsh_durable_entity_changelog ORDER BY entity_seq ASC LIMIT ?)
             RETURNING entity_seq`,
            excess,
          )
          .toArray();
        for (const row of pruned) {
          if (row.entity_seq > maxPrunedSeq) maxPrunedSeq = row.entity_seq;
        }
      }
    }
    if (maxPrunedSeq >= 0) {
      const nextMin = Math.max(getMetaSeq('min_retained_entity_seq'), maxPrunedSeq + 1);
      storage.sql.exec(
        `INSERT INTO dsh_durable_entity_meta (key, value) VALUES ('min_retained_entity_seq', ?)
         ON CONFLICT(key) DO UPDATE SET value = excluded.value`,
        nextMin,
      );
    }
  };

  for (const def of options.definitions ?? []) {
    registry.set(def.type, def);
  }

  const decodeEntityRow = <T>(
    row: EntityRow,
    def: DurableEntityDefinition<T> | undefined,
    scope: DurableEntityScope,
    sessionId: SessionId | undefined,
  ): DurableEntityRecord<T> => {
    let parsedJson: unknown;
    try {
      parsedJson = parseSafeJson(row.payload_json, STORAGE_PAYLOAD_BUDGET);
    } catch (err) {
      throw new EntityValidationError(`Corrupt JSON payload for entity "${row.entity_type}:${row.entity_id}"`, err);
    }
    let value: T;
    let version = row.version;
    if (def !== undefined) {
      try {
        if (row.version !== def.version) {
          if (def.migrate === undefined) {
            throw new EntityValidationError(
              `Entity "${row.entity_type}:${row.entity_id}" stored at version ${row.version}, expected ${def.version}`,
            );
          }
          value = def.parse(def.migrate(row.version, parsedJson));
          version = def.version;
        } else {
          value = def.parse(parsedJson);
        }
      } catch (err) {
        if (err instanceof EntityValidationError) throw err;
        throw new EntityValidationError(
          `Invalid stored payload for entity "${row.entity_type}:${row.entity_id}": ${err instanceof Error ? err.message : String(err)}`,
          err,
        );
      }
    } else {
      value = parsedJson as T;
    }
    return {
      scope,
      ...(sessionId !== undefined ? { sessionId } : {}),
      entityType: row.entity_type,
      entityId: row.entity_id,
      version,
      rev: row.rev,
      value,
      createdAt: row.created_at,
      updatedAt: row.updated_at,
    };
  };

  const queryOne = <T>(
    scope: DurableEntityScope,
    sessionId: SessionId | undefined,
    tenantId: string | undefined,
    entityType: string,
    entityId: string,
    def: DurableEntityDefinition<T> | undefined,
  ): DurableEntityRecord<T> | undefined => {
    validateEntityType(entityType);
    validateEntityId(entityId);
    const scopeKey = validateScopeAndSession(scope, sessionId, tenantId);
    const row = storage.sql
      .exec<EntityRow>(
        'SELECT * FROM dsh_durable_entities WHERE scope_key = ? AND entity_type = ? AND entity_id = ?',
        scopeKey,
        entityType,
        entityId,
      )
      .toArray()[0];
    if (row === undefined) return undefined;
    return decodeEntityRow(row, def, scope, scope === 'session' ? sessionId : undefined);
  };

  const queryList = <T>(
    scope: DurableEntityScope,
    sessionId: SessionId | undefined,
    tenantId: string | undefined,
    entityType: string,
    def: DurableEntityDefinition<T> | undefined,
    limit = 200,
  ): readonly DurableEntityRecord<T>[] => {
    validateEntityType(entityType);
    if (!Number.isSafeInteger(limit) || limit < 1 || limit > 2000) {
      throw new RangeError(`limit must be an integer between 1 and 2000, got ${String(limit)}`);
    }
    const scopeKey = validateScopeAndSession(scope, sessionId, tenantId);
    const rows = storage.sql
      .exec<EntityRow>(
        'SELECT * FROM dsh_durable_entities WHERE scope_key = ? AND entity_type = ? ORDER BY updated_at DESC, entity_id ASC LIMIT ?',
        scopeKey,
        entityType,
        limit,
      )
      .toArray();
    return rows.map(row => decodeEntityRow(row, def, scope, scope === 'session' ? sessionId : undefined));
  };

  const syncEntityIndexes = <T>(
    scopeKey: string,
    entityType: string,
    entityId: string,
    def: DurableEntityDefinition<T> | undefined,
    value: T,
    updatedAt: number,
  ): void => {
    storage.sql.exec(
      'DELETE FROM dsh_durable_entity_indexes WHERE scope_key = ? AND entity_type = ? AND entity_id = ?',
      scopeKey,
      entityType,
      entityId,
    );
    if (def?.indexes === undefined) return;
    for (const [indexName, extract] of Object.entries(def.indexes)) {
      validateIndexName(indexName);
      const rawExtracted = extract(value);
      if (rawExtracted === null || rawExtracted === undefined) continue;
      const items = Array.isArray(rawExtracted) ? rawExtracted : [rawExtracted];
      const encodedValues = new Set<string>();
      for (const item of items) {
        if (item === null || item === undefined) continue;
        encodedValues.add(encodeIndexScalar(item));
        if (encodedValues.size > INDEX_VALUES_PER_FIELD_CAP) {
          throw new EntityValidationError(
            `Entity "${entityType}:${entityId}" index "${indexName}" exceeded cap of ${INDEX_VALUES_PER_FIELD_CAP} distinct values`,
          );
        }
      }
      for (const indexValue of encodedValues) {
        storage.sql.exec(
          `INSERT INTO dsh_durable_entity_indexes (scope_key, entity_type, index_name, index_value, entity_id, updated_at)
           VALUES (?, ?, ?, ?, ?, ?)
           ON CONFLICT(scope_key, entity_type, index_name, index_value, entity_id) DO UPDATE SET updated_at = excluded.updated_at`,
          scopeKey,
          entityType,
          indexName,
          indexValue,
          entityId,
          updatedAt,
        );
      }
    }
  };

  const queryByIndexSync = <T>(
    scope: DurableEntityScope,
    sessionId: SessionId | undefined,
    tenantId: string | undefined,
    entityType: string,
    indexName: string,
    indexValue: DurableEntityIndexScalar,
    def: DurableEntityDefinition<T> | undefined,
    limit = 200,
  ): readonly DurableEntityRecord<T>[] => {
    validateEntityType(entityType);
    validateIndexName(indexName);
    if (!Number.isSafeInteger(limit) || limit < 1 || limit > 2000) {
      throw new RangeError(`limit must be an integer between 1 and 2000, got ${String(limit)}`);
    }
    if (def !== undefined && (def.indexes === undefined || !Object.prototype.hasOwnProperty.call(def.indexes, indexName))) {
      throw new EntityValidationError(`Unknown index "${indexName}" for entity "${entityType}"`);
    }
    const scopeKey = validateScopeAndSession(scope, sessionId, tenantId);
    const encodedVal = encodeIndexScalar(indexValue);
    const rows = storage.sql
      .exec<EntityRow>(
        `SELECT e.* FROM dsh_durable_entity_indexes idx
         JOIN dsh_durable_entities e
           ON e.scope_key = idx.scope_key
          AND e.entity_type = idx.entity_type
          AND e.entity_id = idx.entity_id
         WHERE idx.scope_key = ? AND idx.entity_type = ? AND idx.index_name = ? AND idx.index_value = ?
         ORDER BY idx.updated_at DESC, idx.entity_id ASC
         LIMIT ?`,
        scopeKey,
        entityType,
        indexName,
        encodedVal,
        limit,
      )
      .toArray();
    return rows.map(row => decodeEntityRow(row, def, scope, scope === 'session' ? sessionId : undefined));
  };

  const putSync = <T>(
    scope: DurableEntityScope,
    sessionId: SessionId | undefined,
    tenantId: string | undefined,
    entityType: string,
    entityId: string,
    version: number,
    value: T,
    def: DurableEntityDefinition<T> | undefined,
    expectedRev: number | undefined,
    changes: DurableEntityChange[],
  ): DurableEntityRecord<T> => {
    validateEntityType(entityType);
    validateEntityId(entityId);
    const scopeKey = validateScopeAndSession(scope, sessionId, tenantId);
    let validatedValue: T;
    if (def !== undefined) {
      try {
        validatedValue = def.parse(value);
      } catch (err) {
        if (err instanceof EntityValidationError) throw err;
        throw new EntityValidationError(
          `Invalid payload for entity "${entityType}:${entityId}": ${err instanceof Error ? err.message : String(err)}`,
          err,
        );
      }
    } else {
      validatedValue = value;
    }
    const encoded = assertPayloadValid(validatedValue);

    const existing = storage.sql
      .exec<{ rev: number; created_at: number }>(
        'SELECT rev, created_at FROM dsh_durable_entities WHERE scope_key = ? AND entity_type = ? AND entity_id = ?',
        scopeKey,
        entityType,
        entityId,
      )
      .toArray()[0];

    const currentRev = existing?.rev;
    if (expectedRev !== undefined) {
      if (!Number.isSafeInteger(expectedRev) || expectedRev < 0) {
        throw new RangeError(`expectedRev must be a non-negative safe integer, got ${String(expectedRev)}`);
      }
      if (expectedRev === 0 && currentRev !== undefined) {
        throw new EntityRevisionConflictError(entityType, entityId, expectedRev, currentRev);
      }
      if (expectedRev > 0 && currentRev !== expectedRev) {
        throw new EntityRevisionConflictError(entityType, entityId, expectedRev, currentRev);
      }
    }

    const nextRev = (currentRev ?? 0) + 1;
    const ts = now();
    const createdAt = existing?.created_at ?? ts;
    storage.sql.exec(
      `INSERT INTO dsh_durable_entities (scope_key, entity_type, entity_id, version, rev, payload_json, created_at, updated_at)
       VALUES (?, ?, ?, ?, ?, ?, ?, ?)
       ON CONFLICT(scope_key, entity_type, entity_id) DO UPDATE SET
         version = excluded.version,
         rev = excluded.rev,
         payload_json = excluded.payload_json,
         updated_at = excluded.updated_at`,
      scopeKey,
      entityType,
      entityId,
      version,
      nextRev,
      encoded,
      createdAt,
      ts,
    );

    syncEntityIndexes(scopeKey, entityType, entityId, def, validatedValue, ts);

    const entitySeq = allocateEntitySeq();
    recordChangelog({
      entitySeq,
      scopeKey,
      scope,
      sessionId,
      entityType,
      entityId,
      op: 'put',
      rev: nextRev,
      payloadJson: encoded,
      createdAt: ts,
    });

    const record: DurableEntityRecord<T> = {
      scope,
      ...(scope === 'session' && sessionId !== undefined ? { sessionId } : {}),
      entityType,
      entityId,
      version,
      rev: nextRev,
      value: validatedValue,
      createdAt,
      updatedAt: ts,
    };
    changes.push({
      entitySeq,
      scope,
      ...(scope === 'session' && sessionId !== undefined ? { sessionId } : {}),
      entityType,
      entityId,
      op: 'put',
      rev: nextRev,
      value: validatedValue,
    });
    return record;
  };

  const deleteSync = (
    scope: DurableEntityScope,
    sessionId: SessionId | undefined,
    tenantId: string | undefined,
    entityType: string,
    entityId: string,
    expectedRev: number | undefined,
    changes: DurableEntityChange[],
  ): boolean => {
    validateEntityType(entityType);
    validateEntityId(entityId);
    const scopeKey = validateScopeAndSession(scope, sessionId, tenantId);
    const existing = storage.sql
      .exec<{ rev: number }>(
        'SELECT rev FROM dsh_durable_entities WHERE scope_key = ? AND entity_type = ? AND entity_id = ?',
        scopeKey,
        entityType,
        entityId,
      )
      .toArray()[0];

    if (expectedRev !== undefined) {
      if (!Number.isSafeInteger(expectedRev) || expectedRev < 0) {
        throw new RangeError(`expectedRev must be a non-negative safe integer, got ${String(expectedRev)}`);
      }
      if (existing === undefined || existing.rev !== expectedRev) {
        throw new EntityRevisionConflictError(entityType, entityId, expectedRev, existing?.rev);
      }
    }
    if (existing === undefined) {
      return false;
    }
    storage.sql.exec(
      'DELETE FROM dsh_durable_entities WHERE scope_key = ? AND entity_type = ? AND entity_id = ?',
      scopeKey,
      entityType,
      entityId,
    );
    storage.sql.exec(
      'DELETE FROM dsh_durable_entity_indexes WHERE scope_key = ? AND entity_type = ? AND entity_id = ?',
      scopeKey,
      entityType,
      entityId,
    );
    const ts = now();
    const entitySeq = allocateEntitySeq();
    recordChangelog({
      entitySeq,
      scopeKey,
      scope,
      sessionId,
      entityType,
      entityId,
      op: 'delete',
      rev: existing.rev,
      payloadJson: null,
      createdAt: ts,
    });
    changes.push({
      entitySeq,
      scope,
      ...(scope === 'session' && sessionId !== undefined ? { sessionId } : {}),
      entityType,
      entityId,
      op: 'delete',
      rev: existing.rev,
    });
    return true;
  };

  const commit = async <R>(
    input: DurableEntityCommitInput,
    fn: (tx: DurableEntityTx) => R extends PromiseLike<unknown> ? never : R,
  ): Promise<DurableEntityCommitResult<R>> => {
    const sessionId = input.sessionId;
    const tenantId = validateTenantId(input.tenantId);
    if (
      sessionId !== undefined &&
      input.allowActiveWriteHandle !== true &&
      options.isSessionWriteOwned?.(sessionId) === true
    ) {
      throw new SessionAlreadyOwnedError(sessionId);
    }

    const changes: DurableEntityChange[] = [];
    const committedEvents: DurableCommittedEvent[] = [];

    const result = storage.transactionSync(() => {
      let nextSeq: number | undefined;

      const ensureNextSeq = (): number => {
        if (sessionId === undefined) {
          throw new EntityValidationError('Cannot append session events without sessionId in commit()');
        }
        if (nextSeq === undefined) {
          const row = storage.sql
            .exec<{ event_count: number }>('SELECT event_count FROM dsh_durable_sessions WHERE id = ?', sessionId)
            .toArray()[0];
          if (row === undefined) {
            throw new SessionPersistenceNotFoundError(sessionId);
          }
          nextSeq = row.event_count;
        }
        return nextSeq;
      };

      const appendRawEvents = (events: readonly DurableCommittedEvent[]): void => {
        if (events.length === 0) return;
        ensureNextSeq();
        const ts = now();
        let addedBytes = 0;
        const encodedBatch: Array<{ readonly ev: DurableCommittedEvent; readonly json: string }> = [];
        for (const ev of events) {
          const json = JSON.stringify(ev);
          if (json === undefined) {
            throw new EntityValidationError('Session event payload must be JSON serializable');
          }
          const byteLength = utf8Encoder.encode(json).byteLength;
          if (byteLength > STORAGE_PAYLOAD_BUDGET.maxStringBytes) {
            throw new EntityValidationError('Session event exceeds serialized byte budget');
          }
          addedBytes += byteLength;
          encodedBatch.push({ ev, json });
        }
        for (const { ev, json } of encodedBatch) {
          storage.sql.exec(
            'INSERT INTO dsh_durable_session_events (session_id, seq, event_json) VALUES (?, ?, ?)',
            sessionId!,
            ev.seq,
            json,
          );
          committedEvents.push(ev);
        }
        nextSeq = (nextSeq ?? 0) + events.length;
        storage.sql.exec(
          'UPDATE dsh_durable_sessions SET event_count = event_count + ?, size_bytes = size_bytes + ?, revision = revision + 1, updated_at = ? WHERE id = ?',
          events.length,
          addedBytes,
          ts,
          sessionId!,
        );
      };

      const tx: DurableEntityTx = {
        get(def, entityId) {
          return queryOne(def.scope, sessionId, tenantId, def.type, entityId, def);
        },
        list(def, listOptions) {
          return queryList(def.scope, sessionId, tenantId, def.type, def, listOptions?.limit);
        },
        queryByIndex(def, indexName, indexValue, queryOptions) {
          return queryByIndexSync(def.scope, sessionId, tenantId, def.type, indexName, indexValue, def, queryOptions?.limit);
        },
        put(def, entityId, value, putOptions) {
          return putSync(
            def.scope,
            sessionId,
            tenantId,
            def.type,
            entityId,
            def.version,
            value,
            def,
            putOptions?.expectedRev,
            changes,
          );
        },
        delete(def, entityId, deleteOptions) {
          return deleteSync(def.scope, sessionId, tenantId, def.type, entityId, deleteOptions?.expectedRev, changes);
        },
        appendSessionEvents(inputs) {
          if (inputs.length === 0) return [];
          for (const tuple of inputs) {
            const [, data, surfaceOpts] = tuple;
            if (data === undefined) {
              throw new EntityValidationError('Session event data must not be undefined');
            }
            const dataViolation = scanPayloadBudget(data, STORAGE_PAYLOAD_BUDGET);
            if (dataViolation !== undefined) {
              throw new EntityValidationError(
                `Session event payload violated ${dataViolation.face} budget (${dataViolation.limit})`,
              );
            }
            if (surfaceOpts !== undefined) {
              const optsViolation = scanPayloadBudget(surfaceOpts, STORAGE_PAYLOAD_BUDGET);
              if (optsViolation !== undefined) {
                throw new EntityValidationError(
                  `Session event options violated ${optsViolation.face} budget (${optsViolation.limit})`,
                );
              }
            }
          }
          let seqCursor = ensureNextSeq();
          const ts = now();
          const built: SessionEvent[] = inputs.map(tuple => {
            const [type, data, surfaceOpts] = tuple;
            const seq = SessionSeq(seqCursor++);
            const base = { type, seq, time: ts, data };
            return (surfaceOpts !== undefined ? { ...base, ...surfaceOpts } : base) as SessionEvent;
          });
          appendRawEvents(built);
          return built;
        },
        appendPluginEvent(type, data, pluginOptions) {
          if (!PLUGIN_RECORD_TYPE_RE.test(type)) {
            throw new EntityValidationError(`Invalid plugin event type "${type}" (must match plugin:namespace/name)`);
          }
          if (data === undefined) {
            throw new EntityValidationError('Plugin event data must not be undefined');
          }
          const violation = scanPayloadBudget(data, STORAGE_PAYLOAD_BUDGET);
          if (violation !== undefined) {
            throw new EntityValidationError(`Plugin event payload violated ${violation.face} budget (${violation.limit})`);
          }
          const seq = SessionSeq(ensureNextSeq());
          const ts = now();
          const rawEvent: PluginRecord & { readonly ignorable?: true } = {
            type,
            seq,
            time: ts,
            data,
            ignorable: pluginOptions?.ignorable ?? true,
          };
          appendRawEvents([rawEvent]);
          return rawEvent;
        },
      };

      const out = fn(tx);
      if (isThenable(out)) {
        const thenFn = Reflect.get(out as object, 'then');
        if (typeof thenFn === 'function') {
          try {
            Reflect.apply(thenFn, out, [() => {}, () => {}]);
          } catch {
            // Ignore synchronous getter/then errors while failing closed below.
          }
        }
        throw new TypeError('DurableEntityStore.commit callback must be synchronous (cannot return a Promise)');
      }
      if (changes.length > 0) {
        pruneChangelog();
      }
      return out;
    });

    if (changes.length > 0 || committedEvents.length > 0) {
      await storage.sync();
    }
    if (sessionId !== undefined && committedEvents.length > 0 && input.emitSessionEvents !== false) {
      try {
        options.onSessionEvents?.(sessionId, committedEvents as readonly SessionEvent[]);
      } catch {
        // Isolate observer faults.
      }
    }
    if (changes.length > 0) {
      try {
        options.onEntityChanges?.(changes);
      } catch {
        // Isolate observer faults.
      }
    }
    return { result, changes, committedEvents };
  };

  return {
    register(def) {
      registry.set(def.type, def as DurableEntityDefinition<unknown>);
    },
    commit,
    get(def, entityId, sessionId, tenantId) {
      return queryOne(def.scope, sessionId, tenantId, def.type, entityId, def);
    },
    list(def, listOptions) {
      return queryList(def.scope, listOptions?.sessionId, listOptions?.tenantId, def.type, def, listOptions?.limit);
    },
    queryByIndex(def, indexName, indexValue, queryOptions) {
      return queryByIndexSync(
        def.scope,
        queryOptions?.sessionId,
        queryOptions?.tenantId,
        def.type,
        indexName,
        indexValue,
        def,
        queryOptions?.limit,
      );
    },
    queryByIndexRaw(input) {
      const def = registry.get(input.entityType);
      assertRegisteredScope(def, input.scope, input.entityType);
      return queryByIndexSync(
        input.scope,
        input.sessionId,
        input.tenantId,
        input.entityType,
        input.indexName,
        input.indexValue,
        def,
        input.limit,
      );
    },
    getRaw(input) {
      const def = registry.get(input.entityType);
      assertRegisteredScope(def, input.scope, input.entityType);
      return queryOne(input.scope, input.sessionId, input.tenantId, input.entityType, input.entityId, def);
    },
    listRaw(input) {
      const def = registry.get(input.entityType);
      assertRegisteredScope(def, input.scope, input.entityType);
      return queryList(input.scope, input.sessionId, input.tenantId, input.entityType, def, input.limit);
    },
    async putRaw(input) {
      const def = registry.get(input.entityType);
      assertRegisteredScope(def, input.scope, input.entityType);
      const adHocDef: DurableEntityDefinition<unknown> = def ?? {
        type: input.entityType,
        version: 1,
        scope: input.scope,
        parse: v => v,
      };
      const res = await commit({ sessionId: input.sessionId, tenantId: input.tenantId }, tx => {
        const record = tx.put(adHocDef, input.entityId, input.value, {
          ...(input.expectedRev !== undefined ? { expectedRev: input.expectedRev } : {}),
        });
        if (input.pluginEvent !== undefined) {
          tx.appendPluginEvent(input.pluginEvent.type as PluginRecordType, input.pluginEvent.data, { ignorable: true });
        }
        return record;
      });
      return { entity: res.result, committedEvents: res.committedEvents };
    },
    async deleteRaw(input) {
      const def = registry.get(input.entityType);
      assertRegisteredScope(def, input.scope, input.entityType);
      const adHocDef: DurableEntityDefinition<unknown> = def ?? {
        type: input.entityType,
        version: 1,
        scope: input.scope,
        parse: v => v,
      };
      const res = await commit({ sessionId: input.sessionId, tenantId: input.tenantId }, tx =>
        tx.delete(adHocDef, input.entityId, {
          ...(input.expectedRev !== undefined ? { expectedRev: input.expectedRev } : {}),
        }),
      );
      return res.result;
    },
    listChanges(input) {
      const afterEntitySeq = input.afterEntitySeq ?? 0;
      if (!Number.isSafeInteger(afterEntitySeq) || afterEntitySeq < 0) {
        throw new RangeError(`afterEntitySeq must be a non-negative safe integer, got ${String(afterEntitySeq)}`);
      }
      const limit = input.limit ?? 200;
      if (!Number.isSafeInteger(limit) || limit < 1 || limit > 2000) {
        throw new RangeError(`limit must be an integer between 1 and 2000, got ${String(limit)}`);
      }
      const scopeKey = validateScopeAndSession(input.scope, input.sessionId, input.tenantId);
      const minRetained = getMetaSeq('min_retained_entity_seq');
      const currentNext = getMetaSeq('next_entity_seq');
      const truncated = afterEntitySeq < minRetained;
      const rows = storage.sql
        .exec<EntityChangelogRow>(
          `SELECT * FROM dsh_durable_entity_changelog
           WHERE scope_key = ? AND entity_seq >= ?
           ORDER BY entity_seq ASC
           LIMIT ?`,
          scopeKey,
          afterEntitySeq,
          limit + 1,
        )
        .toArray();
      const hasMore = rows.length > limit;
      const pageRows = hasMore ? rows.slice(0, limit) : rows;
      const decodedChanges: DurableEntityChange[] = pageRows.map(row => {
        const op = row.op === 'delete' ? 'delete' : 'put';
        let decodedValue: unknown;
        if (op === 'put' && row.payload_json !== null) {
          try {
            decodedValue = parseSafeJson(row.payload_json, STORAGE_PAYLOAD_BUDGET);
          } catch (err) {
            throw new EntityValidationError(
              `Corrupt changelog JSON for entity "${row.entity_type}:${row.entity_id}"`,
              err,
            );
          }
        }
        return {
          entitySeq: row.entity_seq,
          scope: row.scope === 'global' ? 'global' : 'session',
          ...(row.session_id !== null ? { sessionId: row.session_id as SessionId } : {}),
          entityType: row.entity_type,
          entityId: row.entity_id,
          op,
          rev: row.rev,
          ...(decodedValue !== undefined ? { value: decodedValue } : {}),
        };
      });
      const nextEntitySeq = hasMore
        ? decodedChanges[decodedChanges.length - 1]!.entitySeq + 1
        : Math.max(afterEntitySeq, currentNext);
      return {
        changes: decodedChanges,
        nextEntitySeq,
        hasMore,
        truncated,
      };
    },
    async forkSessionEntities(sourceSessionId, newSessionId) {
      const sourceScope = `session:${sourceSessionId}`;
      const targetScope = `session:${newSessionId}`;
      const copied = storage.transactionSync(() => {
        const rows = storage.sql
          .exec<EntityRow>('SELECT * FROM dsh_durable_entities WHERE scope_key = ?', sourceScope)
          .toArray();
        let count = 0;
        const ts = now();
        for (const row of rows) {
          const def = registry.get(row.entity_type);
          const policy = def?.forkPolicy ?? 'copy';
          if (policy !== 'copy') continue;
          const inserted = storage.sql
            .exec<{ entity_id: string }>(
              `INSERT INTO dsh_durable_entities (scope_key, entity_type, entity_id, version, rev, payload_json, created_at, updated_at)
               VALUES (?, ?, ?, ?, 1, ?, ?, ?)
               ON CONFLICT(scope_key, entity_type, entity_id) DO NOTHING
               RETURNING entity_id`,
              targetScope,
              row.entity_type,
              row.entity_id,
              row.version,
              row.payload_json,
              ts,
              ts,
            )
            .toArray();
          if (inserted.length === 0) continue;
          if (def?.indexes !== undefined) {
            const decoded = decodeEntityRow(row, def, 'session', newSessionId);
            syncEntityIndexes(targetScope, row.entity_type, row.entity_id, def, decoded.value, ts);
          } else if (def === undefined) {
            storage.sql.exec(
              `INSERT OR IGNORE INTO dsh_durable_entity_indexes (scope_key, entity_type, index_name, index_value, entity_id, updated_at)
               SELECT ?, entity_type, index_name, index_value, entity_id, ?
               FROM dsh_durable_entity_indexes
               WHERE scope_key = ? AND entity_type = ? AND entity_id = ?`,
              targetScope,
              ts,
              sourceScope,
              row.entity_type,
              row.entity_id,
            );
          }
          const entitySeq = allocateEntitySeq();
          recordChangelog({
            entitySeq,
            scopeKey: targetScope,
            scope: 'session',
            sessionId: newSessionId,
            entityType: row.entity_type,
            entityId: row.entity_id,
            op: 'put',
            rev: 1,
            payloadJson: row.payload_json,
            createdAt: ts,
          });
          count += 1;
        }
        if (count > 0) {
          pruneChangelog();
        }
        return count;
      });
      if (copied > 0) {
        await storage.sync();
      }
      return copied;
    },
    async purgeSession(sessionId) {
      const scopeKey = `session:${sessionId}`;
      const { deletedCount, deletedChangelogCount } = storage.transactionSync(() => {
        const row = storage.sql
          .exec<{ cnt: number }>('SELECT COUNT(*) AS cnt FROM dsh_durable_entities WHERE scope_key = ?', scopeKey)
          .toArray()[0];
        const cnt = row?.cnt ?? 0;
        if (cnt > 0) {
          storage.sql.exec('DELETE FROM dsh_durable_entities WHERE scope_key = ?', scopeKey);
        }
        storage.sql.exec('DELETE FROM dsh_durable_entity_indexes WHERE scope_key = ?', scopeKey);
        const changelogRow = storage.sql
          .exec<{ cnt: number }>(
            'SELECT COUNT(*) AS cnt FROM dsh_durable_entity_changelog WHERE scope_key = ?',
            scopeKey,
          )
          .toArray()[0];
        const changelogCnt = changelogRow?.cnt ?? 0;
        if (changelogCnt > 0) {
          storage.sql.exec('DELETE FROM dsh_durable_entity_changelog WHERE scope_key = ?', scopeKey);
        }
        return { deletedCount: cnt, deletedChangelogCount: changelogCnt };
      });
      if (deletedCount > 0 || deletedChangelogCount > 0) {
        await storage.sync();
      }
      return deletedCount;
    },
  };
}
