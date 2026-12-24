import { FORBIDDEN_PROTOTYPE_KEYS, type DurableKvHandle } from '@aiapp-dsh/dsh-durable-core';

export interface IndexedDbKvOptions {
  readonly indexedDB?: IDBFactory;
  readonly databaseName?: string;
  readonly storeName?: string;
}

export interface BrowserIndexedDbKvHandle extends DurableKvHandle {
  close(): void;
}

function assertSafeKey(key: string): void {
  if (typeof key !== 'string' || key.length === 0) {
    throw new TypeError('IndexedDB KV key must be a non-empty string');
  }
  if (FORBIDDEN_PROTOTYPE_KEYS.has(key)) {
    throw new TypeError(`Forbidden prototype key in IndexedDB KV: ${key}`);
  }
}

function openDatabase(factory: IDBFactory, dbName: string, storeName: string): Promise<IDBDatabase> {
  return new Promise<IDBDatabase>((resolve, reject) => {
    const req = factory.open(dbName, 1);
    req.onupgradeneeded = () => {
      const db = req.result;
      if (!db.objectStoreNames.contains(storeName)) {
        db.createObjectStore(storeName);
      }
    };
    req.onsuccess = () => resolve(req.result);
    req.onerror = () => reject(req.error ?? new Error('Failed to open IndexedDB database'));
  });
}

function requestToPromise<T>(req: IDBRequest<T>): Promise<T> {
  return new Promise<T>((resolve, reject) => {
    req.onsuccess = () => resolve(req.result);
    req.onerror = () => reject(req.error ?? new Error('IndexedDB request failed'));
  });
}

function waitTransaction(tx: IDBTransaction): Promise<void> {
  return new Promise<void>((resolve, reject) => {
    tx.oncomplete = () => resolve();
    tx.onabort = () => reject(tx.error ?? new Error('IndexedDB transaction aborted'));
    tx.onerror = () => reject(tx.error ?? new Error('IndexedDB transaction failed'));
  });
}

/**
 * Create a {@link DurableKvHandle} backed by browser IndexedDB.
 * Suitable for persisting `DurableCredentials`, `BotPersistStore`, and client state.
 */
export function createIndexedDbKvHandle(options: IndexedDbKvOptions = {}): BrowserIndexedDbKvHandle {
  const factory = options.indexedDB ?? (typeof indexedDB !== 'undefined' ? indexedDB : undefined);
  if (!factory) {
    throw new Error('IndexedDB API is required for createIndexedDbKvHandle');
  }
  const databaseName = options.databaseName ?? 'dsh-durable-kv';
  const storeName = options.storeName ?? 'dsh_durable_kv';

  let dbPromise: Promise<IDBDatabase> | undefined;
  let closed = false;

  const getDb = (): Promise<IDBDatabase> => {
    if (closed) {
      return Promise.reject(new Error('IndexedDB KV handle is closed'));
    }
    if (!dbPromise) {
      dbPromise = openDatabase(factory, databaseName, storeName);
    }
    return dbPromise;
  };

  return {
    async get<T = unknown>(key: string): Promise<T | undefined> {
      assertSafeKey(key);
      const db = await getDb();
      const tx = db.transaction(storeName, 'readonly');
      const value: unknown = await requestToPromise(tx.objectStore(storeName).get(key));
      return value === undefined ? undefined : (value as T);
    },

    async put<T>(key: string, value: T): Promise<void> {
      assertSafeKey(key);
      const db = await getDb();
      const tx = db.transaction(storeName, 'readwrite');
      const txDone = waitTransaction(tx);
      await requestToPromise(tx.objectStore(storeName).put(value, key));
      await txDone;
    },

    async delete(key: string): Promise<boolean> {
      assertSafeKey(key);
      const db = await getDb();
      const tx = db.transaction(storeName, 'readwrite');
      const txDone = waitTransaction(tx);
      const store = tx.objectStore(storeName);
      const existing: unknown = await requestToPromise(store.get(key));
      if (existing === undefined) {
        await txDone;
        return false;
      }
      await requestToPromise(store.delete(key));
      await txDone;
      return true;
    },

    async list<T = unknown>(listOptions?: { prefix?: string }): Promise<Map<string, T>> {
      const prefix = listOptions?.prefix;
      const db = await getDb();
      const tx = db.transaction(storeName, 'readonly');
      const store = tx.objectStore(storeName);
      const range =
        prefix !== undefined && prefix.length > 0 && typeof IDBKeyRange !== 'undefined'
          ? IDBKeyRange.bound(prefix, `${prefix}\uffff`, false, false)
          : undefined;
      const out = new Map<string, T>();
      await new Promise<void>((resolve, reject) => {
        const req = store.openCursor(range);
        req.onsuccess = () => {
          const cursor = req.result;
          if (!cursor) {
            resolve();
            return;
          }
          const key = cursor.key;
          if (
            typeof key === 'string' &&
            !FORBIDDEN_PROTOTYPE_KEYS.has(key) &&
            (prefix === undefined || key.startsWith(prefix))
          ) {
            out.set(key, cursor.value as T);
          }
          cursor.continue();
        };
        req.onerror = () => reject(req.error ?? new Error('IndexedDB cursor failed'));
      });
      return out;
    },

    close() {
      if (closed) return;
      closed = true;
      if (dbPromise) {
        void dbPromise.then(db => db.close()).catch(() => undefined);
      }
    },
  };
}
