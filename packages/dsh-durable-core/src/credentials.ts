import type { Context } from '@deepseek-ai/cordis';
import { CredentialProvider, parseCredentialKey } from '@deepseek-ai/dsh-credentials';
import type { CredentialKey, CredentialRecord, CredentialRef } from '@deepseek-ai/dsh-credentials';
import type { DurableKvHandle } from './contracts.ts';
import { STORAGE_PAYLOAD_BUDGET, parseSafeJson, scanPayloadBudget } from './payload-scan.ts';

const DEPTH_BUDGET_MESSAGE = `Credential record exceeds the ${String(STORAGE_PAYLOAD_BUDGET.maxDepth)} level depth budget`;

function assertRecordBudget(value: unknown): void {
  const violation = scanPayloadBudget(value, STORAGE_PAYLOAD_BUDGET);
  if (violation === undefined) return;
  if (violation.face === 'forbidden-key') {
    throw new TypeError('Credential record contains forbidden prototype key');
  }
  throw new TypeError(DEPTH_BUDGET_MESSAGE);
}

export type DurableCredentialsStorage = DurableKvHandle;

/** Per-account native credential seam backed by {@link DurableKvHandle}. */
export class DurableCredentials extends CredentialProvider {
  private tail: Promise<unknown> = Promise.resolve();

  constructor(ctx: Context, private readonly storage: DurableCredentialsStorage) {
    super(ctx);
  }

  async resolve(ref: CredentialRef) {
    const value = await this.storage.get<string>(`credential-ref:${ref}`);
    return value ? { value, source: 'host-storage' } : undefined;
  }

  async describe(ref: CredentialRef) {
    const value = await this.resolve(ref);
    return { configured: !!value, writable: true, ...(value ? { source: value.source } : {}) };
  }

  async set(ref: CredentialRef, value: string) {
    if (!value) throw new TypeError('Credential value must be non-empty');
    await this.storage.put(`credential-ref:${ref}`, value);
    this.notifyUpdated(ref);
  }

  async unset(ref: CredentialRef) {
    if (await this.storage.delete(`credential-ref:${ref}`)) this.notifyUpdated(ref);
  }

  async readRecord(key: CredentialKey) {
    const record = await this.storage.get<CredentialRecord>(`credential-record:${key}`);
    if (record !== undefined) {
      const violation = scanPayloadBudget(record, STORAGE_PAYLOAD_BUDGET);
      if (violation !== undefined) {
        if (violation.face === 'forbidden-key') {
          throw new TypeError('Stored credential record contains forbidden prototype key');
        }
        throw new TypeError(DEPTH_BUDGET_MESSAGE);
      }
    }
    return record;
  }

  async describeRecord(key: CredentialKey) {
    const record = await this.readRecord(key);
    return { configured: !!record, writable: true, ...(record ? { kind: record.kind } : {}) };
  }

  async listRecords() {
    const entries = await this.storage.list<unknown>({ prefix: 'credential-record:' });
    const records: Array<{ key: CredentialKey; kind: 'api-key' | 'grant' }> = [];
    for (const [key, record] of entries) {
      if (typeof record !== 'object' || record === null || Array.isArray(record)) {
        throw new TypeError('Stored credential record is malformed');
      }
      const kind = Reflect.get(record, 'kind');
      if (kind !== 'api-key' && kind !== 'grant') {
        throw new TypeError('Stored credential record is malformed');
      }
      records.push({ key: parseCredentialKey(key.slice('credential-record:'.length)), kind });
    }
    return records;
  }

  private exclusive<T>(operation: () => Promise<T>): Promise<T> {
    const result = this.tail.then(operation);
    this.tail = result.catch(() => {});
    return result;
  }

  modifyRecord(key: CredentialKey, mutate: (current: CredentialRecord | undefined) => Promise<CredentialRecord | undefined>) {
    return this.exclusive(async () => {
      const current = await this.readRecord(key);
      const next = await mutate(current);
      if (next === undefined) return current;
      assertRecordBudget(next);
      const encoded: unknown = parseSafeJson(JSON.stringify(next), STORAGE_PAYLOAD_BUDGET);
      if (
        !encoded ||
        typeof encoded !== 'object' ||
        Array.isArray(encoded) ||
        !Object.hasOwn(encoded, 'kind') ||
        !['api-key', 'grant'].includes(String(Reflect.get(encoded, 'kind')))
      ) {
        throw new TypeError('Credential record is not JSON-serializable');
      }
      await this.storage.put(`credential-record:${key}`, encoded);
      this.notifyRecordUpdated(key);
      return this.readRecord(key);
    });
  }

  deleteRecord(key: CredentialKey) {
    return this.exclusive(async () => {
      if (await this.storage.delete(`credential-record:${key}`)) this.notifyRecordUpdated(key);
    });
  }
}
