import { DatabaseSync, type SQLInputValue } from 'node:sqlite';
import {
  FORBIDDEN_PROTOTYPE_KEYS,
  parseSafeJson,
  type DurableKvHandle,
  type DurableSqlHandle,
  type DurableSqlValue,
} from '@aiapp-dsh/dsh-durable-core';

export interface NodeSqliteOptions {
  readonly filename?: string;
  readonly wal?: boolean;
  readonly busyTimeoutMs?: number;
}

export interface NodeSqliteHandle extends DurableSqlHandle {
  readonly filename: string;
  close(): void;
}

function toSqlInput(value: unknown): SQLInputValue {
  if (value === null || value === undefined) return null;
  if (typeof value === 'string' || typeof value === 'number' || typeof value === 'bigint') return value;
  if (typeof value === 'boolean') return value ? 1 : 0;
  if (value instanceof Uint8Array) return value;
  if (value instanceof ArrayBuffer) return new Uint8Array(value);
  throw new TypeError(`Unsupported SQLite binding type: ${typeof value}`);
}

/**
 * Create a {@link DurableSqlHandle} backed by Node's built-in `node:sqlite` (`DatabaseSync`).
 * Enables WAL mode and busy_timeout for file-backed databases.
 */
export function createNodeSqliteHandle(options: NodeSqliteOptions = {}): NodeSqliteHandle {
  const filename = options.filename ?? ':memory:';
  const isMemory = filename === ':memory:';
  const db = new DatabaseSync(filename);

  const busyTimeoutMs = options.busyTimeoutMs ?? 5000;
  if (!Number.isSafeInteger(busyTimeoutMs) || busyTimeoutMs < 0) {
    db.close();
    throw new RangeError(`busyTimeoutMs must be a non-negative safe integer, got ${String(busyTimeoutMs)}`);
  }
  db.exec(`PRAGMA busy_timeout = ${busyTimeoutMs}`);
  if (!isMemory && options.wal !== false) {
    db.exec('PRAGMA journal_mode = WAL');
    db.exec('PRAGMA synchronous = NORMAL');
  }

  let txDepth = 0;
  let savepointSeq = 0;
  let closed = false;

  return {
    filename,
    sql: {
      exec<T extends Record<string, DurableSqlValue> = Record<string, DurableSqlValue>>(
        query: string,
        ...bindings: unknown[]
      ) {
        if (closed) throw new Error('NodeSqliteHandle is closed');
        const stmt = db.prepare(query);
        const args = bindings.map(toSqlInput);
        const rows = stmt.all(...args) as T[];
        return {
          toArray: () => rows,
        };
      },
    },
    transactionSync<T>(closure: () => T): T {
      if (closed) throw new Error('NodeSqliteHandle is closed');
      if (txDepth === 0) {
        db.exec('BEGIN IMMEDIATE');
        txDepth = 1;
        try {
          const result = closure();
          db.exec('COMMIT');
          return result;
        } catch (error) {
          try {
            db.exec('ROLLBACK');
          } catch {
            // Preserve the original closure error if ROLLBACK also fails.
          }
          throw error;
        } finally {
          txDepth = 0;
        }
      }
      const sp = `dsh_sp_${++savepointSeq}`;
      db.exec(`SAVEPOINT ${sp}`);
      txDepth += 1;
      try {
        const result = closure();
        db.exec(`RELEASE SAVEPOINT ${sp}`);
        return result;
      } catch (error) {
        try {
          db.exec(`ROLLBACK TO SAVEPOINT ${sp}`);
          db.exec(`RELEASE SAVEPOINT ${sp}`);
        } catch {
          // Preserve the original closure error if savepoint rollback fails.
        }
        throw error;
      } finally {
        txDepth -= 1;
      }
    },
    async sync(): Promise<void> {
      if (closed) throw new Error('NodeSqliteHandle is closed');
      if (!isMemory && options.wal !== false) {
        db.exec('PRAGMA wal_checkpoint(PASSIVE)');
      }
    },
    close() {
      if (closed) return;
      closed = true;
      db.close();
    },
  };
}

const KV_TABLE_RE = /^[a-z][a-z0-9_]*$/;

function assertSafeKvKey(key: string): void {
  if (typeof key !== 'string' || key.length === 0) {
    throw new TypeError('SQLite KV key must be a non-empty string');
  }
  if (FORBIDDEN_PROTOTYPE_KEYS.has(key)) {
    throw new TypeError(`Forbidden prototype key in SQLite KV: ${key}`);
  }
}

function utf8PrefixUpperBound(prefix: string): string | undefined {
  const cps = Array.from(prefix);
  for (let i = cps.length - 1; i >= 0; i -= 1) {
    const cp = cps[i]!.codePointAt(0)!;
    if (cp < 0x10ffff) {
      const nextCp = cp === 0xd7ff ? 0xe000 : cp + 1;
      return `${cps.slice(0, i).join('')}${String.fromCodePoint(nextCp)}`;
    }
  }
  return undefined;
}

/**
 * Create a {@link DurableKvHandle} persisted in a SQLite table on {@link DurableSqlHandle}.
 */
export function createNodeSqliteKvHandle(
  sql: DurableSqlHandle,
  tableName = 'dsh_durable_kv',
): DurableKvHandle {
  if (!KV_TABLE_RE.test(tableName)) {
    throw new TypeError(`Invalid SQLite KV table name: ${tableName}`);
  }
  sql.sql.exec(`CREATE TABLE IF NOT EXISTS ${tableName} (key TEXT PRIMARY KEY, value_json TEXT NOT NULL)`);

  return {
    async get<T = unknown>(key: string): Promise<T | undefined> {
      assertSafeKvKey(key);
      const row = sql.sql
        .exec<{ value_json: string }>(`SELECT value_json FROM ${tableName} WHERE key = ?`, key)
        .toArray()[0];
      if (row === undefined) return undefined;
      return parseSafeJson(row.value_json) as T;
    },
    async put<T>(key: string, value: T): Promise<void> {
      assertSafeKvKey(key);
      const encoded = JSON.stringify(value);
      if (encoded === undefined) {
        throw new TypeError('SQLite KV values must be JSON-serializable');
      }
      sql.sql.exec(
        `INSERT INTO ${tableName} (key, value_json) VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value_json = excluded.value_json`,
        key,
        encoded,
      );
      await sql.sync();
    },
    async delete(key: string): Promise<boolean> {
      assertSafeKvKey(key);
      const deleted = sql.sql
        .exec<{ key: string }>(`DELETE FROM ${tableName} WHERE key = ? RETURNING key`, key)
        .toArray();
      if (deleted.length > 0) {
        await sql.sync();
        return true;
      }
      return false;
    },
    async list<T = unknown>(options?: { prefix?: string }): Promise<Map<string, T>> {
      const prefix = options?.prefix;
      const upper = prefix !== undefined && prefix.length > 0 ? utf8PrefixUpperBound(prefix) : undefined;
      const rows =
        prefix !== undefined && prefix.length > 0
          ? upper !== undefined
            ? sql.sql
                .exec<{ key: string; value_json: string }>(
                  `SELECT key, value_json FROM ${tableName} WHERE key >= ? AND key < ? ORDER BY key ASC`,
                  prefix,
                  upper,
                )
                .toArray()
            : sql.sql
                .exec<{ key: string; value_json: string }>(
                  `SELECT key, value_json FROM ${tableName} WHERE key >= ? ORDER BY key ASC`,
                  prefix,
                )
                .toArray()
          : sql.sql
              .exec<{ key: string; value_json: string }>(`SELECT key, value_json FROM ${tableName} ORDER BY key ASC`)
              .toArray();
      const out = new Map<string, T>();
      for (const row of rows) {
        if (FORBIDDEN_PROTOTYPE_KEYS.has(row.key)) continue;
        if (prefix !== undefined && !row.key.startsWith(prefix)) continue;
        out.set(row.key, parseSafeJson(row.value_json) as T);
      }
      return out;
    },
  };
}
