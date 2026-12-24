import type { DurableObjectStorage } from '@cloudflare/workers-types';
import type { Context } from '@deepseek-ai/cordis';
import {
  DurableCredentials,
  DurableScheduleClock,
  DurableSessionPersistence,
  DurableStorageBackend,
  type DurableAlarmHandle,
  type DurableKvHandle,
  type DurableSqlHandle,
  type DurableSqlValue,
} from '@aiapp-dsh/dsh-durable-core';

export interface CloudflareDurableStorageBundle {
  readonly sql: DurableSqlHandle;
  readonly kv: DurableKvHandle;
  readonly alarm: DurableAlarmHandle;
  readonly clock: DurableScheduleClock;
  createStorageBackend(): DurableStorageBackend;
  createSessionPersistence(ctx: Context): DurableSessionPersistence;
  createCredentials(ctx: Context): DurableCredentials;
}

/**
 * Adapt a Cloudflare `DurableObjectStorage` instance into host-agnostic
 * `@aiapp-dsh/dsh-durable-core` handles and domain services.
 */
export function adaptCloudflareDurableStorage(
  storage: DurableObjectStorage,
  keepAlive: (work: Promise<void>) => void,
): CloudflareDurableStorageBundle {
  const sql: DurableSqlHandle = {
    sql: {
      exec<T extends Record<string, DurableSqlValue> = Record<string, DurableSqlValue>>(
        query: string,
        ...bindings: unknown[]
      ) {
        const cursor = storage.sql.exec<T>(query, ...bindings);
        return {
          toArray: () => cursor.toArray(),
        };
      },
    },
    transactionSync: <T>(closure: () => T): T => storage.transactionSync(closure),
    sync: () => storage.sync(),
  };

  const kv: DurableKvHandle = {
    get: <T = unknown>(key: string) => storage.get<T>(key),
    put: <T>(key: string, value: T) => storage.put(key, value),
    delete: (key: string) => storage.delete(key),
    list: <T = unknown>(options?: { prefix?: string }) => storage.list<T>(options),
  };

  const alarm: DurableAlarmHandle = {
    setAlarm: (scheduledTime: number | Date) => storage.setAlarm(scheduledTime),
    deleteAlarm: () => storage.deleteAlarm(),
  };

  const clock = new DurableScheduleClock(alarm, keepAlive);

  return {
    sql,
    kv,
    alarm,
    clock,
    createStorageBackend: () => new DurableStorageBackend(sql),
    createSessionPersistence: (ctx: Context) => new DurableSessionPersistence(ctx, sql),
    createCredentials: (ctx: Context) => new DurableCredentials(ctx, kv),
  };
}
