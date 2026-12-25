import { StorageError, UNIT_NAME_RE, type KvFacet, type KvUnit, type KvUnitDescriptor, type StorageBackend } from '@deepseek-ai/dsh-storage';
import type { DurableSqlHandle } from './contracts.ts';
import { FORBIDDEN_PROTOTYPE_KEYS, STORAGE_PAYLOAD_BUDGET, SafeJsonError, parseSafeJson, scanPayloadBudget } from './payload-scan.ts';

export type DurableStorageHandle = DurableSqlHandle;

const STORAGE_RECORD_BYTES_CAP = 1_048_576;
const utf8Encoder = new TextEncoder();
export const STORAGE_UNIT_BYTES_CAP = 16_777_216;
export const STORAGE_MEDIUM_BYTES_CAP = 67_108_864;

function safeByteSum(value: unknown): number {
  return typeof value === 'number' && Number.isSafeInteger(value) && value >= 0 ? value : 0;
}

function storedValueLength(value: unknown): number {
  if (value == null) return 0;
  if (typeof value === 'string') return value.length;
  if (value instanceof Uint8Array) return value.byteLength;
  if (typeof value === 'number' || typeof value === 'bigint' || typeof value === 'boolean') return String(value).length;
  return 0;
}

function budgetViolationMessage(
  unitName: string,
  face: 'forbidden-key' | 'depth' | 'nodes' | 'bytes',
  limit: number,
): string {
  if (face === 'forbidden-key') return `Forbidden prototype key in storage value: ${unitName}`;
  if (face === 'depth') return `Storage value exceeds the ${String(limit)} level depth budget: ${unitName}`;
  if (face === 'nodes') return `Storage value exceeds the ${String(limit)} node budget: ${unitName}`;
  return `Storage value exceeds the ${String(limit)} byte budget: ${unitName}`;
}

/** One stored row whose bytes are not parseable JSON (medium rot), quarantined
 * out of the unit snapshot instead of failing the whole load. */
export type QuarantinedStorageRow =
  | { readonly kind: 'record'; readonly table: string; readonly key: string }
  | { readonly kind: 'global' };

/** The `loadAll` snapshot shape plus the `corrupt` report when rows were quarantined. */
export interface DurableUnitSnapshot {
  readonly tables: Record<string, Record<string, unknown>>;
  readonly global: unknown;
  readonly corrupt?: readonly QuarantinedStorageRow[];
}

/** StorageBackend extended with indexed SQLite point-lookup & prefix-scan queries for working-set eviction. */
export interface IndexedDurableStorageBackend extends StorageBackend {
  getRecord(unitName: string, table: string, key: string): unknown;
  listRecords(
    unitName: string,
    table: string,
    options?: { readonly keyPrefix?: string; readonly limit?: number },
  ): Readonly<Record<string, unknown>>;
  countRecords(unitName: string, table: string): number;
  isActiveIndexInitialized(unitName: string, table: string): boolean;
  markActiveIndexInitialized(unitName: string, table: string, activeKeys: readonly string[]): Promise<void>;
  setRecordActive(unitName: string, table: string, key: string, active: boolean): void;
  listActiveRecords(unitName: string, table: string): Readonly<Record<string, unknown>>;
}

/** Type guard for {@link IndexedDurableStorageBackend}. */
export function isIndexedDurableStorageBackend(backend: StorageBackend): backend is IndexedDurableStorageBackend {
  return (
    typeof Reflect.get(backend, 'getRecord') === 'function' &&
    typeof Reflect.get(backend, 'listRecords') === 'function' &&
    typeof Reflect.get(backend, 'countRecords') === 'function' &&
    typeof Reflect.get(backend, 'isActiveIndexInitialized') === 'function' &&
    typeof Reflect.get(backend, 'markActiveIndexInitialized') === 'function' &&
    typeof Reflect.get(backend, 'setRecordActive') === 'function' &&
    typeof Reflect.get(backend, 'listActiveRecords') === 'function'
  );
}

function prefixUpperBound(prefix: string): string | undefined {
  for (let i = prefix.length - 1; i >= 0; i -= 1) {
    const code = prefix.charCodeAt(i);
    if (code < 0xffff) {
      return `${prefix.slice(0, i)}${String.fromCharCode(code + 1)}`;
    }
  }
  return undefined;
}

/** SQLite-backed KV storage backend implementing `@deepseek-ai/dsh-storage` `StorageBackend`. */
export class DurableStorageBackend implements StorageBackend {
  private readonly units = new Map<string, KvUnit>();
  private readonly unitBytes = new Map<string, number>();
  private readonly activeTrackedTables = new Set<string>();
  private dormantBytes = 0;
  private closing?: Promise<void>;
  readonly kv: KvFacet = { open: descriptor => this.open(descriptor) };

  constructor(private readonly storage: DurableStorageHandle) {
    storage.sql.exec('CREATE TABLE IF NOT EXISTS dsh_storage_units(name TEXT PRIMARY KEY,version INTEGER NOT NULL,global_value TEXT)');
    storage.sql.exec('CREATE TABLE IF NOT EXISTS dsh_storage_records(unit TEXT NOT NULL,tab TEXT NOT NULL,key TEXT NOT NULL,value TEXT NOT NULL,PRIMARY KEY(unit,tab,key))');
    storage.sql.exec('CREATE TABLE IF NOT EXISTS dsh_storage_active_keys(unit TEXT NOT NULL,tab TEXT NOT NULL,key TEXT NOT NULL,PRIMARY KEY(unit,tab,key))');
    storage.sql.exec('CREATE TABLE IF NOT EXISTS dsh_storage_active_meta(unit TEXT NOT NULL,tab TEXT NOT NULL,initialized INTEGER NOT NULL,PRIMARY KEY(unit,tab))');
    for (const row of this.storage.sql.exec<{ n: number }>(
      'SELECT COALESCE(SUM(LENGTH(value)),0) AS n FROM dsh_storage_records',
    ).toArray()) this.dormantBytes += safeByteSum(row.n);
    for (const row of this.storage.sql.exec<{ n: number }>(
      'SELECT COALESCE(SUM(LENGTH(global_value)),0) AS n FROM dsh_storage_units',
    ).toArray()) this.dormantBytes += safeByteSum(row.n);
  }

  private async open(descriptor: KvUnitDescriptor): Promise<KvUnit> {
    if (this.closing) throw new StorageError('closed', 'DO storage backend is closed');
    const { name, version, hasGlobal } = descriptor;
    const tables = [...descriptor.tables];
    if (
      !UNIT_NAME_RE.test(name) ||
      tables.some(table => !UNIT_NAME_RE.test(table)) ||
      new Set(tables).size !== tables.length ||
      !Number.isSafeInteger(version) ||
      version < 0 ||
      (descriptor.compatibleVersions !== undefined &&
        descriptor.compatibleVersions.some(v => !Number.isSafeInteger(v) || v < 0))
    ) {
      throw new StorageError('malformed-medium', 'Invalid storage unit descriptor');
    }
    if (this.units.has(name)) throw new StorageError('duplicate-mount', `Storage unit is already open: ${name}`);
    const saved = this.storage.sql.exec<{ version: number }>('SELECT version FROM dsh_storage_units WHERE name=?', name).toArray()[0];
    if (
      saved &&
      (!Number.isSafeInteger(saved.version) ||
        saved.version < 0 ||
        (saved.version !== version && !descriptor.compatibleVersions?.includes(saved.version)))
    ) {
      throw new StorageError('version-mismatch', `Unsupported storage version for ${name}`);
    }
    let closed = false;
    let closing: Promise<void> | undefined;
    let failure: StorageError | undefined;
    const check = () => {
      if (closed) throw new StorageError('closed', `Storage unit is closed: ${name}`);
      if (failure) throw failure;
    };
    const tableCheck = (table: string) => {
      check();
      if (!tables.includes(table)) throw new StorageError('malformed-medium', `Undeclared table: ${table}`);
    };
    const assertValueBudget = (value: unknown): void => {
      const violation = scanPayloadBudget(value, STORAGE_PAYLOAD_BUDGET);
      if (violation !== undefined) {
        throw new StorageError('malformed-medium', budgetViolationMessage(name, violation.face, violation.limit));
      }
    };
    const assertEncodedBudget = (encoded: string): void => {
      if (utf8Encoder.encode(encoded).byteLength > STORAGE_RECORD_BYTES_CAP) {
        throw new StorageError('malformed-medium', `Encoded storage value exceeds the ${String(STORAGE_RECORD_BYTES_CAP)} byte budget: ${name}`);
      }
    };
    const encode = (value: unknown) => {
      assertValueBudget(value);
      const encoded = JSON.stringify(value);
      if (encoded === undefined) throw new TypeError('Storage values must be JSON serializable');
      assertEncodedBudget(encoded);
      return encoded;
    };
    const decodeOrQuarantine = (value: unknown): unknown => {
      if (typeof value !== 'string') return undefined;
      let parsed: unknown;
      try {
        parsed = parseSafeJson(value, STORAGE_PAYLOAD_BUDGET);
      } catch (err) {
        if (err instanceof SafeJsonError) {
          if (err.code === 'invalid_json') return undefined;
          if (err.violation !== undefined) {
            throw new StorageError('malformed-medium', budgetViolationMessage(name, err.violation.face, err.violation.limit), { cause: err });
          }
        }
        throw err;
      }
      assertEncodedBudget(value);
      return parsed;
    };
    const mutate = async (run: () => { readonly changed: boolean; readonly delta: number }) => {
      check();
      const outcome = this.storage.transactionSync(() => {
        const res = run();
        if (!res.changed) return res;
        this.storage.sql.exec(`INSERT INTO dsh_storage_units(name,version) VALUES(?,?)
          ON CONFLICT(name) DO UPDATE SET version=excluded.version`, name, version);
        return res;
      });
      if (!outcome.changed) return;
      if (outcome.delta !== 0) adjustUnitBytes(outcome.delta);
      try {
        await this.storage.sync();
      } catch (cause) {
        failure = new StorageError('unknown-state', `Storage durability is uncertain: ${name}`, { cause });
        throw failure;
      }
    };
    const priorRecordBytes = (table: string, key: string): number => {
      const row = this.storage.sql.exec<{ n: number }>(
        'SELECT LENGTH(value) AS n FROM dsh_storage_records WHERE unit=? AND tab=? AND key=?', name, table, key,
      ).toArray()[0];
      return row === undefined ? 0 : safeByteSum(row.n);
    };
    const assertUnitBudget = (delta: number): void => {
      const current = this.unitBytes.get(name) ?? 0;
      if (current + delta > STORAGE_UNIT_BYTES_CAP) {
        throw new StorageError('malformed-medium', `Storage unit exceeds the ${String(STORAGE_UNIT_BYTES_CAP)} byte budget: ${name}`);
      }
    };
    const assertMediumBudget = (delta: number): void => {
      let current = this.dormantBytes;
      for (const bytes of this.unitBytes.values()) current += bytes;
      if (current + delta > STORAGE_MEDIUM_BYTES_CAP) {
        throw new StorageError('malformed-medium', `Storage medium exceeds the ${String(STORAGE_MEDIUM_BYTES_CAP)} byte budget: ${name}`);
      }
    };
    const adjustUnitBytes = (delta: number): void => {
      this.unitBytes.set(name, (this.unitBytes.get(name) ?? 0) + delta);
    };
    let unitBytes = 0;
    for (const row of this.storage.sql.exec<{ n: number }>(
      'SELECT COALESCE(SUM(LENGTH(value)),0) AS n FROM dsh_storage_records WHERE unit=?', name,
    ).toArray()) unitBytes += safeByteSum(row.n);
    const globalRow = this.storage.sql.exec<{ global_value: string | null }>(
      'SELECT global_value FROM dsh_storage_units WHERE name=?', name,
    ).toArray()[0];
    if (globalRow?.global_value != null) unitBytes += storedValueLength(globalRow.global_value);
    this.unitBytes.set(name, unitBytes);
    this.dormantBytes -= unitBytes;
    const remove = async (table: string, keys: readonly string[]) => {
      tableCheck(table);
      await mutate(() => {
        let changed = false;
        let freed = 0;
        const trackActive = this.activeTrackedTables.has(`${name}\0${table}`);
        for (const key of new Set(keys)) {
          const rows = this.storage.sql.exec<{ n: number }>(
            'DELETE FROM dsh_storage_records WHERE unit=? AND tab=? AND key=? RETURNING LENGTH(value) AS n', name, table, key,
          ).toArray();
          if (trackActive) {
            this.storage.sql.exec(
              'DELETE FROM dsh_storage_active_keys WHERE unit=? AND tab=? AND key=?',
              name,
              table,
              key,
            );
          }
          changed = rows.length > 0 || changed;
          for (const row of rows) freed += safeByteSum(row.n);
        }
        return { changed, delta: -freed };
      });
    };
    const unit: KvUnit = {
      loadAll: async (): Promise<DurableUnitSnapshot> => {
        check();
        const corrupt: QuarantinedStorageRow[] = [];
        const values: Record<string, Record<string, unknown>> = {};
        for (const table of tables) {
          const rows: Record<string, unknown> = {};
          for (const row of this.storage.sql.exec<{ key: string; value: string }>('SELECT key,value FROM dsh_storage_records WHERE unit=? AND tab=?', name, table).toArray()) {
            const rawKey: unknown = row.key;
            if (typeof rawKey !== 'string') {
              throw new StorageError('malformed-medium', `Malformed record key: ${name}`);
            }
            if (FORBIDDEN_PROTOTYPE_KEYS.has(rawKey)) {
              throw new StorageError('malformed-medium', `Forbidden prototype record key: ${name}`);
            }
            const decoded: unknown = decodeOrQuarantine(row.value);
            if (decoded === undefined) {
              corrupt.push({ kind: 'record', table, key: rawKey });
              continue;
            }
            Object.defineProperty(rows, rawKey, { value: decoded, enumerable: true, writable: true, configurable: true });
          }
          values[table] = rows;
        }
        const global = this.storage.sql.exec<{ global_value: string | null }>('SELECT global_value FROM dsh_storage_units WHERE name=?', name).toArray()[0]?.global_value;
        let globalValue: unknown = null;
        if (hasGlobal && global != null) {
          const decoded: unknown = decodeOrQuarantine(global);
          if (decoded === undefined) corrupt.push({ kind: 'global' });
          else globalValue = decoded;
        }
        return { tables: values, global: globalValue, ...(corrupt.length > 0 ? { corrupt } : {}) };
      },
      putRecord: async (table, key, value) => {
        tableCheck(table);
        if (typeof key !== 'string') {
          throw new StorageError('malformed-medium', `Invalid record key: ${name}`);
        }
        if (FORBIDDEN_PROTOTYPE_KEYS.has(key)) {
          throw new StorageError('malformed-medium', `Forbidden prototype record key: ${name}`);
        }
        const encoded = encode(value);
        await mutate(() => {
          const delta = encoded.length - priorRecordBytes(table, key);
          assertUnitBudget(delta);
          assertMediumBudget(delta);
          this.storage.sql.exec(`INSERT INTO dsh_storage_records VALUES(?,?,?,?)
            ON CONFLICT(unit,tab,key) DO UPDATE SET value=excluded.value`, name, table, key, encoded);
          return { changed: true, delta };
        });
      },
      deleteRecord: (table, key) => remove(table, [key]),
      deleteRecords: remove,
      setGlobal: async value => {
        check();
        if (!hasGlobal) throw new StorageError('malformed-medium', `Unit has no global slot: ${name}`);
        const encoded = encode(value);
        await mutate(() => {
          const prior = this.storage.sql.exec<{ global_value: string | null }>(
            'SELECT global_value FROM dsh_storage_units WHERE name=?', name,
          ).toArray()[0]?.global_value;
          const delta = encoded.length - storedValueLength(prior);
          assertUnitBudget(delta);
          assertMediumBudget(delta);
          this.storage.sql.exec(`INSERT INTO dsh_storage_units VALUES(?,?,?)
            ON CONFLICT(name) DO UPDATE SET global_value=excluded.global_value`, name, version, encoded);
          return { changed: true, delta };
        });
      },
      close: () => {
        if (closing) return closing;
        closed = true;
        return closing = this.storage.sync().finally(() => {
          this.units.delete(name);
          this.dormantBytes += this.unitBytes.get(name) ?? 0;
          this.unitBytes.delete(name);
        });
      },
    };
    this.units.set(name, unit);
    return unit;
  }

  getRecord(unitName: string, table: string, key: string): unknown {
    if (this.closing) {
      throw new StorageError('closed', 'DO storage backend is closed');
    }
    if (!UNIT_NAME_RE.test(unitName) || !UNIT_NAME_RE.test(table)) {
      throw new StorageError('malformed-medium', 'Invalid storage unit or table name');
    }
    if (typeof key !== 'string' || FORBIDDEN_PROTOTYPE_KEYS.has(key)) {
      throw new StorageError('malformed-medium', `Invalid or forbidden record key in ${unitName}`);
    }
    const row = this.storage.sql
      .exec<{ value: string }>('SELECT value FROM dsh_storage_records WHERE unit=? AND tab=? AND key=?', unitName, table, key)
      .toArray()[0];
    if (row === undefined || typeof row.value !== 'string') return undefined;
    try {
      const parsed = parseSafeJson(row.value, STORAGE_PAYLOAD_BUDGET);
      return parsed;
    } catch (err) {
      if (err instanceof SafeJsonError) {
        if (err.code === 'invalid_json') return undefined;
        if (err.violation !== undefined) {
          throw new StorageError('malformed-medium', budgetViolationMessage(unitName, err.violation.face, err.violation.limit), { cause: err });
        }
      }
      throw err;
    }
  }

  listRecords(
    unitName: string,
    table: string,
    options?: { readonly keyPrefix?: string; readonly limit?: number },
  ): Readonly<Record<string, unknown>> {
    if (this.closing) {
      throw new StorageError('closed', 'DO storage backend is closed');
    }
    if (!UNIT_NAME_RE.test(unitName) || !UNIT_NAME_RE.test(table)) {
      throw new StorageError('malformed-medium', 'Invalid storage unit or table name');
    }
    const limit = options?.limit;
    if (limit !== undefined && (!Number.isSafeInteger(limit) || limit < 1 || limit > 10_000)) {
      throw new RangeError(`limit must be a positive safe integer <= 10000, got ${String(limit)}`);
    }
    const prefix = options?.keyPrefix;
    let rows: Array<{ key: string; value: string }>;
    if (prefix !== undefined && prefix.length > 0) {
      const upper = prefixUpperBound(prefix);
      if (upper !== undefined) {
        rows =
          limit !== undefined
            ? this.storage.sql
                .exec<{ key: string; value: string }>(
                  'SELECT key,value FROM dsh_storage_records WHERE unit=? AND tab=? AND key>=? AND key<? ORDER BY key ASC LIMIT ?',
                  unitName,
                  table,
                  prefix,
                  upper,
                  limit,
                )
                .toArray()
            : this.storage.sql
                .exec<{ key: string; value: string }>(
                  'SELECT key,value FROM dsh_storage_records WHERE unit=? AND tab=? AND key>=? AND key<? ORDER BY key ASC',
                  unitName,
                  table,
                  prefix,
                  upper,
                )
                .toArray();
      } else {
        rows =
          limit !== undefined
            ? this.storage.sql
                .exec<{ key: string; value: string }>(
                  'SELECT key,value FROM dsh_storage_records WHERE unit=? AND tab=? AND key>=? ORDER BY key ASC LIMIT ?',
                  unitName,
                  table,
                  prefix,
                  limit,
                )
                .toArray()
            : this.storage.sql
                .exec<{ key: string; value: string }>(
                  'SELECT key,value FROM dsh_storage_records WHERE unit=? AND tab=? AND key>=? ORDER BY key ASC',
                  unitName,
                  table,
                  prefix,
                )
                .toArray();
      }
    } else {
      rows =
        limit !== undefined
          ? this.storage.sql
              .exec<{ key: string; value: string }>(
                'SELECT key,value FROM dsh_storage_records WHERE unit=? AND tab=? ORDER BY key ASC LIMIT ?',
                unitName,
                table,
                limit,
              )
              .toArray()
          : this.storage.sql
              .exec<{ key: string; value: string }>(
                'SELECT key,value FROM dsh_storage_records WHERE unit=? AND tab=? ORDER BY key ASC',
                unitName,
                table,
              )
              .toArray();
    }

    return this.decodeRecordRows(unitName, rows);
  }

  private decodeRecordRows(
    unitName: string,
    rows: ReadonlyArray<{ readonly key: string; readonly value: string }>,
  ): Readonly<Record<string, unknown>> {
    const out: Record<string, unknown> = {};
    for (const row of rows) {
      if (typeof row.key !== 'string' || FORBIDDEN_PROTOTYPE_KEYS.has(row.key)) continue;
      if (typeof row.value !== 'string') continue;
      try {
        const decoded = parseSafeJson(row.value, STORAGE_PAYLOAD_BUDGET);
        Object.defineProperty(out, row.key, {
          value: decoded,
          enumerable: true,
          writable: true,
          configurable: true,
        });
      } catch (err) {
        if (err instanceof SafeJsonError) {
          if (err.code === 'invalid_json') {
            continue;
          }
          if (err.violation !== undefined) {
            throw new StorageError('malformed-medium', budgetViolationMessage(unitName, err.violation.face, err.violation.limit), { cause: err });
          }
        }
        throw err;
      }
    }
    return out;
  }

  countRecords(unitName: string, table: string): number {
    if (this.closing) {
      throw new StorageError('closed', 'DO storage backend is closed');
    }
    if (!UNIT_NAME_RE.test(unitName) || !UNIT_NAME_RE.test(table)) {
      throw new StorageError('malformed-medium', 'Invalid storage unit or table name');
    }
    const row = this.storage.sql
      .exec<{ n: number }>('SELECT COUNT(*) AS n FROM dsh_storage_records WHERE unit=? AND tab=?', unitName, table)
      .toArray()[0];
    return safeByteSum(row?.n);
  }

  isActiveIndexInitialized(unitName: string, table: string): boolean {
    if (this.closing) {
      throw new StorageError('closed', 'DO storage backend is closed');
    }
    if (!UNIT_NAME_RE.test(unitName) || !UNIT_NAME_RE.test(table)) {
      throw new StorageError('malformed-medium', 'Invalid storage unit or table name');
    }
    const row = this.storage.sql
      .exec<{ initialized: number }>('SELECT initialized FROM dsh_storage_active_meta WHERE unit=? AND tab=?', unitName, table)
      .toArray()[0];
    const initialized = row?.initialized === 1;
    if (initialized) {
      this.activeTrackedTables.add(`${unitName}\0${table}`);
    }
    return initialized;
  }

  async markActiveIndexInitialized(unitName: string, table: string, activeKeys: readonly string[]): Promise<void> {
    if (this.closing) {
      throw new StorageError('closed', 'DO storage backend is closed');
    }
    if (!UNIT_NAME_RE.test(unitName) || !UNIT_NAME_RE.test(table)) {
      throw new StorageError('malformed-medium', 'Invalid storage unit or table name');
    }
    for (const key of activeKeys) {
      if (typeof key !== 'string' || FORBIDDEN_PROTOTYPE_KEYS.has(key)) {
        throw new StorageError('malformed-medium', `Invalid or forbidden record key in ${unitName}`);
      }
    }
    this.storage.transactionSync(() => {
      this.storage.sql.exec('DELETE FROM dsh_storage_active_keys WHERE unit=? AND tab=?', unitName, table);
      for (const key of new Set(activeKeys)) {
        this.storage.sql.exec(
          'INSERT OR IGNORE INTO dsh_storage_active_keys(unit,tab,key) VALUES(?,?,?)',
          unitName,
          table,
          key,
        );
      }
      this.storage.sql.exec(
        'INSERT INTO dsh_storage_active_meta(unit,tab,initialized) VALUES(?,?,1) ON CONFLICT(unit,tab) DO UPDATE SET initialized=1',
        unitName,
        table,
      );
    });
    this.activeTrackedTables.add(`${unitName}\0${table}`);
    await this.storage.sync();
  }

  setRecordActive(unitName: string, table: string, key: string, active: boolean): void {
    if (this.closing) {
      throw new StorageError('closed', 'DO storage backend is closed');
    }
    if (!UNIT_NAME_RE.test(unitName) || !UNIT_NAME_RE.test(table)) {
      throw new StorageError('malformed-medium', 'Invalid storage unit or table name');
    }
    if (typeof key !== 'string' || FORBIDDEN_PROTOTYPE_KEYS.has(key)) {
      throw new StorageError('malformed-medium', `Invalid or forbidden record key in ${unitName}`);
    }
    this.activeTrackedTables.add(`${unitName}\0${table}`);
    if (active) {
      this.storage.sql.exec(
        'INSERT OR IGNORE INTO dsh_storage_active_keys(unit,tab,key) VALUES(?,?,?)',
        unitName,
        table,
        key,
      );
    } else {
      this.storage.sql.exec(
        'DELETE FROM dsh_storage_active_keys WHERE unit=? AND tab=? AND key=?',
        unitName,
        table,
        key,
      );
    }
  }

  listActiveRecords(unitName: string, table: string): Readonly<Record<string, unknown>> {
    if (this.closing) {
      throw new StorageError('closed', 'DO storage backend is closed');
    }
    if (!UNIT_NAME_RE.test(unitName) || !UNIT_NAME_RE.test(table)) {
      throw new StorageError('malformed-medium', 'Invalid storage unit or table name');
    }
    const rows = this.storage.sql
      .exec<{ key: string; value: string }>(
        'SELECT r.key, r.value FROM dsh_storage_active_keys a JOIN dsh_storage_records r ON r.unit = a.unit AND r.tab = a.tab AND r.key = a.key WHERE a.unit=? AND a.tab=? ORDER BY r.key ASC',
        unitName,
        table,
      )
      .toArray();
    return this.decodeRecordRows(unitName, rows);
  }

  close(): Promise<void> {
    return this.closing ??= Promise.all([...this.units.values()].map(unit => unit.close())).then(() => {});
  }
}
