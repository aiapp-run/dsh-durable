import { Service, type Context } from '@deepseek-ai/cordis';
import { SESSION_FORMAT_VERSION, SessionId, SessionLogOffset } from '@deepseek-ai/dsh-session';
import type { SessionEvent, SessionHeader, SessionId as SessionIdType, SessionOrigin } from '@deepseek-ai/dsh-session';
import {
  SessionAlreadyExistsError,
  SessionAlreadyOwnedError,
  SessionHandleClosedError,
  SessionOwnershipLostError,
  SessionPersistence,
  SessionPersistenceCorruptionError,
  SessionPersistenceNotFoundError,
  SessionPersistenceRevision,
  SessionReadOnlyError,
  assertContiguous,
  assertStoredId,
  assertVersion,
  materializeAppendBatch,
  materializeCreateHeader,
  validateStoredEvents,
  type SessionAccess,
  type SessionDeletionReservation,
  type SessionHandle,
  type SessionHandleAppendOptions,
  type SessionHandleFlushOptions,
  type SessionHandleReadOptions,
  type SessionHandleReadResult,
  type SessionPersistenceCapabilities,
  type SessionPersistenceCreateOptions,
  type SessionPersistenceListOptions,
  type SessionPersistenceOpenOptions,
  type SessionPersistenceReserveDeletionOptions,
  type SessionPersistenceSnapshot,
  type SessionPersistenceStatOptions,
} from '@deepseek-ai/dsh-session-persistence';
import type { DurableSqlHandle, DurableSqlValue } from './contracts.ts';
import { SafeJsonError, parseSafeJson } from './payload-scan.ts';

const utf8Encoder = new TextEncoder();

interface SessionRow extends Record<string, DurableSqlValue> {
  id: string;
  version: number;
  header_json: string;
  inherited_event_count: number;
  event_count: number;
  size_bytes: number;
  revision: number;
  created_at: number;
  updated_at: number;
}

interface EventRow extends Record<string, DurableSqlValue> {
  seq: number;
  event_json: string;
}

function throwIfAborted(signal: AbortSignal | undefined): void {
  signal?.throwIfAborted();
}

function parseOrigin(raw: unknown): SessionOrigin | undefined {
  if (raw === 'subagent' || raw === 'side' || raw === 'rewind') {
    return raw;
  }
  return undefined;
}

function parseHeaderFields(id: SessionIdType, rawJson: string): { readonly header: SessionHeader; readonly storedVersion: number } {
  let parsed: unknown;
  try {
    parsed = parseSafeJson(rawJson);
  } catch (cause) {
    throw new SessionPersistenceCorruptionError(`stored session "${id}" header is invalid JSON`, { cause });
  }
  if (typeof parsed !== 'object' || parsed === null || Array.isArray(parsed)) {
    throw new SessionPersistenceCorruptionError(`stored session "${id}" header is not an object`, {
      cause: new TypeError('header must be an object'),
    });
  }
  const versionRaw: unknown = Reflect.get(parsed, 'version');
  const idRaw: unknown = Reflect.get(parsed, 'id');
  if (typeof versionRaw !== 'number' || !Number.isSafeInteger(versionRaw) || versionRaw < 0) {
    throw new SessionPersistenceCorruptionError(`stored session "${id}" header has invalid version`, {
      cause: new TypeError('header.version must be a non-negative safe integer'),
    });
  }
  if (typeof idRaw !== 'string' || idRaw.length === 0) {
    throw new SessionPersistenceCorruptionError(`stored session "${id}" header has invalid id`, {
      cause: new TypeError('header.id must be a non-empty string'),
    });
  }
  const parsedId = SessionId(idRaw);
  const createdAtRaw: unknown = Reflect.get(parsed, 'createdAt');
  const isSeededRaw: unknown = Reflect.get(parsed, 'isSeeded');
  const createdAt = typeof createdAtRaw === 'number' && Number.isSafeInteger(createdAtRaw) && createdAtRaw >= 0 ? createdAtRaw : 0;
  const isSeeded = typeof isSeededRaw === 'boolean' ? isSeededRaw : false;

  if (versionRaw === SESSION_FORMAT_VERSION) {
    if (
      typeof createdAtRaw !== 'number' ||
      !Number.isSafeInteger(createdAtRaw) ||
      createdAtRaw < 0 ||
      typeof isSeededRaw !== 'boolean'
    ) {
      throw new SessionPersistenceCorruptionError(`stored session "${id}" header failed metadata validation`, {
        cause: new TypeError('header missing valid createdAt or isSeeded'),
      });
    }
  }

  const cwdRaw: unknown = Reflect.get(parsed, 'cwd');
  const parentRaw: unknown = Reflect.get(parsed, 'parentSession');
  const originParsed = parseOrigin(Reflect.get(parsed, 'origin'));
  const depthRaw: unknown = Reflect.get(parsed, 'delegationDepth');
  const presetRaw: unknown = Reflect.get(parsed, 'agentPreset');

  const header: SessionHeader = {
    version: SESSION_FORMAT_VERSION,
    id: parsedId,
    createdAt,
    isSeeded,
    ...(typeof cwdRaw === 'string' ? { cwd: cwdRaw } : {}),
    ...(typeof parentRaw === 'string' && parentRaw.length > 0 ? { parentSession: SessionId(parentRaw) } : {}),
    ...(originParsed !== undefined ? { origin: originParsed } : {}),
    ...(typeof depthRaw === 'number' && Number.isSafeInteger(depthRaw) && depthRaw >= 0 ? { delegationDepth: depthRaw } : {}),
    ...(typeof presetRaw === 'string' ? { agentPreset: presetRaw } : {}),
  };
  assertStoredId(id, header);
  return { header, storedVersion: versionRaw };
}

function parseHeaderForOpen(id: SessionIdType, rawJson: string): SessionHeader {
  const { header, storedVersion } = parseHeaderFields(id, rawJson);
  // Check version BEFORE decoding events so future formats fail with SessionFormatUnsupportedError.
  assertVersion({ id: header.id, version: storedVersion });
  return header;
}

function toSnapshot(instanceId: string, row: SessionRow): SessionPersistenceSnapshot {
  const { header, storedVersion } = parseHeaderFields(SessionId(row.id), row.header_json);
  return {
    header,
    formatStatus: storedVersion === SESSION_FORMAT_VERSION ? 'current' : 'migration-required',
    revision: SessionPersistenceRevision(`${instanceId}:${row.id}:${row.revision}`),
    eventCount: row.event_count,
    sizeBytes: row.size_bytes,
  };
}

function parseStoredEventRow(
  sessionId: SessionIdType,
  row: { readonly seq: number; readonly event_json: string },
): SessionEvent {
  let decoded: unknown;
  try {
    decoded = parseSafeJson(row.event_json);
  } catch (cause) {
    if (cause instanceof SafeJsonError) {
      throw new SessionPersistenceCorruptionError(
        `stored session "${sessionId}" event seq ${row.seq} failed JSON decoding`,
        { cause },
      );
    }
    throw cause;
  }
  return decoded as SessionEvent;
}

/**
 * SQLite-backed implementation of `@deepseek-ai/dsh-session-persistence` (`ctx.sessionPersistence`).
 * Stores immutable session headers and contiguous append-only event logs in a {@link DurableSqlHandle}.
 */
export class DurableSessionPersistence extends SessionPersistence {
  private readonly instanceId = crypto.randomUUID();
  private readonly writeOwners = new Map<SessionId, symbol>();
  private readonly activeWriteHandles = new Map<SessionId, DurableSessionHandle>();

  constructor(ctx: Context, private readonly storage: DurableSqlHandle) {
    super(ctx);
    this.storage.sql.exec(
      `CREATE TABLE IF NOT EXISTS dsh_durable_sessions (
        id TEXT PRIMARY KEY,
        version INTEGER NOT NULL,
        header_json TEXT NOT NULL,
        inherited_event_count INTEGER NOT NULL,
        event_count INTEGER NOT NULL,
        size_bytes INTEGER NOT NULL,
        revision INTEGER NOT NULL,
        created_at INTEGER NOT NULL,
        updated_at INTEGER NOT NULL
      )`,
    );
    this.storage.sql.exec(
      `CREATE TABLE IF NOT EXISTS dsh_durable_session_events (
        session_id TEXT NOT NULL,
        seq INTEGER NOT NULL,
        event_json TEXT NOT NULL,
        PRIMARY KEY (session_id, seq)
      )`,
    );
    ctx.effect(() => async () => {
      await this.disposeAllHandles();
    }, 'dsh-durable-session-persistence');
  }

  private async disposeAllHandles(): Promise<void> {
    const handles = [...this.activeWriteHandles.values()];
    if (handles.length === 0) return;
    await Promise.allSettled(handles.map(handle => handle.close()));
  }

  private createHandle(
    header: SessionHeader,
    inheritedEventCount: SessionLogOffset,
    access: SessionAccess,
    ownerToken?: symbol,
  ): DurableSessionHandle {
    return new DurableSessionHandle(
      header,
      inheritedEventCount,
      access,
      this.storage,
      () => ownerToken === undefined || this.writeOwners.get(header.id) === ownerToken,
      () => {
        if (ownerToken !== undefined && this.writeOwners.get(header.id) === ownerToken) {
          this.writeOwners.delete(header.id);
          this.activeWriteHandles.delete(header.id);
        }
      },
    );
  }

  async create(header: SessionHeader, options?: SessionPersistenceCreateOptions): Promise<SessionHandle> {
    throwIfAborted(options?.signal);
    const materialized = materializeCreateHeader(header);
    assertVersion(materialized);

    const inheritedCountRaw = options?.inheritedEventCount ?? 0;
    if (!Number.isSafeInteger(inheritedCountRaw) || inheritedCountRaw < 0) {
      throw new TypeError(`inheritedEventCount must be a non-negative safe integer, got ${String(inheritedCountRaw)}`);
    }
    if (materialized.isSeeded && options?.inheritedEventCount === undefined) {
      throw new TypeError(`seeded session "${materialized.id}" requires inheritedEventCount`);
    }
    if (!materialized.isSeeded && inheritedCountRaw !== 0) {
      throw new TypeError(`unseeded session "${materialized.id}" cannot specify non-zero inheritedEventCount`);
    }
    const inheritedEventCount = SessionLogOffset(inheritedCountRaw);

    let seedEvents: SessionEvent[] = [];
    if (options?.parentSource) {
      const { sessionId: parentId, endSeq, continuation } = options.parentSource;
      if (!Number.isSafeInteger(endSeq) || endSeq < 0) {
        throw new RangeError(`parentSource.endSeq (${String(endSeq)}) must be a non-negative safe integer`);
      }
      const parentRow = this.storage.sql
        .exec<{ event_count: number }>('SELECT event_count FROM dsh_durable_sessions WHERE id = ?', parentId)
        .toArray()[0];
      if (parentRow === undefined) {
        throw new SessionPersistenceNotFoundError(parentId);
      }
      if (endSeq > parentRow.event_count) {
        throw new RangeError(
          `parentSource.endSeq (${String(endSeq)}) exceeds parent "${parentId}" event_count (${parentRow.event_count})`,
        );
      }
      const parentRows =
        endSeq === 0
          ? []
          : this.storage.sql
              .exec<{ seq: number; event_json: string }>(
                'SELECT seq, event_json FROM dsh_durable_session_events WHERE session_id = ? AND seq < ? ORDER BY seq ASC',
                parentId,
                endSeq,
              )
              .toArray();
      const parentEvents: SessionEvent[] = parentRows.map(row => parseStoredEventRow(parentId, row));
      const continuationEvents = materializeAppendBatch(continuation);
      seedEvents = [...parentEvents, ...continuationEvents];
      if (seedEvents.length > 0) {
        assertContiguous(materialized.id, seedEvents, 0);
      }
    }
    if (materialized.isSeeded && inheritedEventCount > seedEvents.length) {
      throw new RangeError(
        `inheritedEventCount (${inheritedEventCount}) cannot exceed provided seedEvents.length (${seedEvents.length})`,
      );
    }

    if (this.writeOwners.has(materialized.id)) {
      throw new SessionAlreadyExistsError(materialized.id);
    }
    const existing = this.storage.sql
      .exec<{ id: string }>('SELECT id FROM dsh_durable_sessions WHERE id = ?', materialized.id)
      .toArray()[0];
    if (existing !== undefined) {
      throw new SessionAlreadyExistsError(materialized.id);
    }

    const headerJson = JSON.stringify(materialized);
    const encodedEvents = seedEvents.map(event => ({
      seq: event.seq,
      json: JSON.stringify(event),
    }));
    const sizeBytes = utf8Encoder.encode(headerJson).byteLength +
      encodedEvents.reduce((sum, item) => sum + utf8Encoder.encode(item.json).byteLength, 0);
    const now = Date.now();

    const ownerToken = Symbol(`session-write:${materialized.id}`);
    this.writeOwners.set(materialized.id, ownerToken);

    try {
      this.storage.transactionSync(() => {
        this.storage.sql.exec(
          `INSERT INTO dsh_durable_sessions (
            id, version, header_json, inherited_event_count, event_count, size_bytes, revision, created_at, updated_at
          ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
          materialized.id,
          materialized.version,
          headerJson,
          inheritedEventCount,
          encodedEvents.length,
          sizeBytes,
          1,
          materialized.createdAt,
          now,
        );
        for (const item of encodedEvents) {
          this.storage.sql.exec(
            'INSERT INTO dsh_durable_session_events (session_id, seq, event_json) VALUES (?, ?, ?)',
            materialized.id,
            item.seq,
            item.json,
          );
        }
      });
      await this.storage.sync();
    } catch (error) {
      this.writeOwners.delete(materialized.id);
      throw error;
    }

    const handle = this.createHandle(materialized, inheritedEventCount, 'write', ownerToken);
    this.activeWriteHandles.set(materialized.id, handle);
    return handle;
  }

  async open(id: SessionId, access: SessionAccess, options?: SessionPersistenceOpenOptions): Promise<SessionHandle> {
    throwIfAborted(options?.signal);
    const row = this.storage.sql
      .exec<SessionRow>('SELECT * FROM dsh_durable_sessions WHERE id = ?', id)
      .toArray()[0];
    if (row === undefined) {
      throw new SessionPersistenceNotFoundError(id);
    }
    if (!Number.isSafeInteger(row.version) || row.version < 0) {
      throw new SessionPersistenceCorruptionError(`stored session "${id}" has invalid version`, {
        cause: new TypeError('row.version must be a non-negative safe integer'),
      });
    }
    assertVersion({ id, version: row.version });
    const header = parseHeaderForOpen(id, row.header_json);
    const inheritedEventCount = SessionLogOffset(row.inherited_event_count);

    if (access === 'read') {
      return this.createHandle(header, inheritedEventCount, 'read');
    }

    if (this.writeOwners.has(id)) {
      throw new SessionAlreadyOwnedError(id);
    }
    const ownerToken = Symbol(`session-write:${id}`);
    this.writeOwners.set(id, ownerToken);
    const handle = this.createHandle(header, inheritedEventCount, 'write', ownerToken);
    this.activeWriteHandles.set(id, handle);
    return handle;
  }

  async flush(): Promise<void> {
    const handles = [...this.activeWriteHandles.values()];
    if (handles.length === 0) return;
    const results = await Promise.allSettled(handles.map(handle => handle.flush()));
    const errors: unknown[] = [];
    for (const result of results) {
      if (result.status === 'rejected') {
        errors.push(result.reason);
      }
    }
    if (errors.length > 0) {
      throw new AggregateError(errors, `failed to flush ${errors.length} session handle(s)`);
    }
  }

  async stat(id: SessionId, options?: SessionPersistenceStatOptions): Promise<SessionPersistenceSnapshot | undefined> {
    throwIfAborted(options?.signal);
    const row = this.storage.sql
      .exec<SessionRow>('SELECT * FROM dsh_durable_sessions WHERE id = ?', id)
      .toArray()[0];
    return row === undefined ? undefined : toSnapshot(this.instanceId, row);
  }

  async list(options?: SessionPersistenceListOptions): Promise<readonly SessionPersistenceSnapshot[]> {
    throwIfAborted(options?.signal);
    const rows = this.storage.sql
      .exec<SessionRow>('SELECT * FROM dsh_durable_sessions ORDER BY created_at ASC, id ASC')
      .toArray();
    return rows.map(row => toSnapshot(this.instanceId, row));
  }

  /** Returns whether a write handle currently owns {@link id}. */
  isWriteOwned(id: SessionId): boolean {
    return this.writeOwners.has(id);
  }

  /**
   * Delete a session header and all of its stored events atomically.
   * Throws {@link SessionAlreadyOwnedError} if a write handle is currently open.
   */
  capabilities(): SessionPersistenceCapabilities {
    return { delete: true };
  }

  async reserveDeletion(
    id: SessionId,
    options?: SessionPersistenceReserveDeletionOptions,
  ): Promise<SessionDeletionReservation> {
    throwIfAborted(options?.signal);
    if (this.writeOwners.has(id)) {
      throw new SessionAlreadyOwnedError(id);
    }
    const token = Symbol('delete-reservation');
    this.writeOwners.set(id, token);
    let settled = false;

    const releaseOwnership = (): void => {
      if (this.writeOwners.get(id) === token) {
        this.writeOwners.delete(id);
      }
    };

    const release = async (): Promise<void> => {
      if (settled) return;
      settled = true;
      releaseOwnership();
    };

    return {
      delete: async (): Promise<void> => {
        if (settled) {
          throw new Error(`Deletion reservation for session "${id}" is already released or deleted`);
        }
        settled = true;
        try {
          const existed = this.storage.transactionSync(() => {
            const row = this.storage.sql
              .exec<{ id: string }>('SELECT id FROM dsh_durable_sessions WHERE id = ?', id)
              .toArray()[0];
            if (row === undefined) {
              return false;
            }
            this.storage.sql.exec('DELETE FROM dsh_durable_session_events WHERE session_id = ?', id);
            this.storage.sql.exec('DELETE FROM dsh_durable_sessions WHERE id = ?', id);
            return true;
          });
          if (existed) {
            await this.storage.sync();
          }
        } finally {
          releaseOwnership();
        }
      },
      release,
      [Symbol.asyncDispose]: release,
    };
  }

  async deleteSession(id: SessionId): Promise<boolean> {
    if (this.writeOwners.has(id)) {
      throw new SessionAlreadyOwnedError(id);
    }
    const existed = this.storage.transactionSync(() => {
      const row = this.storage.sql
        .exec<{ id: string }>('SELECT id FROM dsh_durable_sessions WHERE id = ?', id)
        .toArray()[0];
      if (row === undefined) {
        return false;
      }
      this.storage.sql.exec('DELETE FROM dsh_durable_session_events WHERE session_id = ?', id);
      this.storage.sql.exec('DELETE FROM dsh_durable_sessions WHERE id = ?', id);
      return true;
    });
    if (existed) {
      await this.storage.sync();
    }
    return existed;
  }
}

class DurableSessionHandle implements SessionHandle {
  private closed = false;
  private closing?: Promise<void>;
  private highWaterSeq = 0;

  constructor(
    readonly header: SessionHeader,
    readonly inheritedEventCount: SessionLogOffset,
    readonly access: SessionAccess,
    private readonly storage: DurableSqlHandle,
    private readonly hasOwnership: () => boolean,
    private readonly releaseOwnership: () => void,
  ) {}

  get id(): SessionId {
    return this.header.id;
  }

  private assertOpen(operation: string): void {
    if (this.closed) {
      throw new SessionHandleClosedError(this.id, operation);
    }
  }

  private assertWritable(operation: string): void {
    this.assertOpen(operation);
    if (this.access !== 'write') {
      throw new SessionReadOnlyError(this.id, operation);
    }
    if (!this.hasOwnership()) {
      throw new SessionOwnershipLostError(this.id);
    }
  }

  async read(
    offset = 0,
    length?: number,
    options?: SessionHandleReadOptions,
  ): Promise<SessionHandleReadResult> {
    this.assertOpen('read');
    throwIfAborted(options?.signal);
    if (!Number.isSafeInteger(offset) || offset < 0) {
      throw new RangeError(`read offset must be a non-negative safe integer, got ${String(offset)}`);
    }
    if (length !== undefined && (!Number.isSafeInteger(length) || length < 0)) {
      throw new RangeError(`read length must be a non-negative safe integer, got ${String(length)}`);
    }
    if (length === 0) {
      return { eventState: 'detached', events: [] };
    }

    const rows = length === undefined
      ? this.storage.sql
          .exec<EventRow>(
            'SELECT seq, event_json FROM dsh_durable_session_events WHERE session_id = ? AND seq >= ? ORDER BY seq ASC',
            this.id,
            offset,
          )
          .toArray()
      : this.storage.sql
          .exec<EventRow>(
            'SELECT seq, event_json FROM dsh_durable_session_events WHERE session_id = ? AND seq >= ? ORDER BY seq ASC LIMIT ?',
            this.id,
            offset,
            length,
          )
          .toArray();

    const parsedEvents: SessionEvent[] = [];
    for (const [index, row] of rows.entries()) {
      if (row.seq !== offset + index) {
        throw new SessionPersistenceCorruptionError(
          `stored session "${this.id}" has non-contiguous seq ${row.seq} at offset ${offset + index}`,
          { cause: new Error('non-contiguous event sequence') },
        );
      }
      let decoded: unknown;
      try {
        decoded = parseSafeJson(row.event_json);
      } catch (cause) {
        if (cause instanceof SafeJsonError) {
          throw new SessionPersistenceCorruptionError(
            `stored session "${this.id}" event seq ${row.seq} failed JSON decoding`,
            { cause },
          );
        }
        throw cause;
      }
      parsedEvents.push(decoded as SessionEvent);
    }

    const validated = validateStoredEvents(this.header, parsedEvents);
    if (validated.length > 0) {
      const lastSeq = validated[validated.length - 1]!.seq;
      if (lastSeq + 1 > this.highWaterSeq) {
        this.highWaterSeq = lastSeq + 1;
      }
    }
    return { eventState: 'detached', events: validated };
  }

  async append(events: readonly SessionEvent[], options?: SessionHandleAppendOptions): Promise<void> {
    this.assertWritable('append');
    throwIfAborted(options?.signal);
    if (events.length === 0) return;

    const batch = materializeAppendBatch(events);
    const encoded = batch.map(event => ({
      seq: event.seq,
      json: JSON.stringify(event),
    }));
    const addedBytes = encoded.reduce((sum, item) => sum + utf8Encoder.encode(item.json).byteLength, 0);
    const now = Date.now();

    this.storage.transactionSync(() => {
      const row = this.storage.sql
        .exec<{ event_count: number; revision: number }>(
          'SELECT event_count, revision FROM dsh_durable_sessions WHERE id = ?',
          this.id,
        )
        .toArray()[0];
      if (row === undefined) {
        throw new SessionPersistenceNotFoundError(this.id);
      }
      assertContiguous(this.id, batch, row.event_count);
      for (const item of encoded) {
        this.storage.sql.exec(
          'INSERT INTO dsh_durable_session_events (session_id, seq, event_json) VALUES (?, ?, ?)',
          this.id,
          item.seq,
          item.json,
        );
      }
      this.storage.sql.exec(
        'UPDATE dsh_durable_sessions SET event_count = event_count + ?, size_bytes = size_bytes + ?, revision = revision + 1, updated_at = ? WHERE id = ?',
        encoded.length,
        addedBytes,
        now,
        this.id,
      );
    });

    const lastSeq = batch[batch.length - 1]!.seq;
    if (lastSeq + 1 > this.highWaterSeq) {
      this.highWaterSeq = lastSeq + 1;
    }
  }

  async flush(options?: SessionHandleFlushOptions): Promise<void> {
    this.assertWritable('flush');
    throwIfAborted(options?.signal);
    await this.storage.sync();
  }

  close(): Promise<void> {
    if (this.closing) return this.closing;
    this.closed = true;
    this.closing = (async () => {
      try {
        if (this.access === 'write' && this.hasOwnership()) {
          await this.storage.sync();
        }
      } finally {
        this.releaseOwnership();
      }
    })();
    return this.closing;
  }

  [Symbol.asyncDispose](): Promise<void> {
    return this.close();
  }
}

export default DurableSessionPersistence;
