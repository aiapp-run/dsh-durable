import assert from 'node:assert/strict';
import test from 'node:test';
import { createBotPersistStore } from '@aiapp-dsh/dsh-durable-core';
import { createIndexedDbKvHandle } from '../src/indexeddb-kv.ts';

function createFakeIdbFactory(): IDBFactory {
  const stores = new Map<string, Map<string, unknown>>();

  const makeRequest = <T>(run: () => T): IDBRequest<T> => {
    const req = {
      result: undefined as unknown as T,
      error: null,
      onsuccess: null as ((ev: Event) => void) | null,
      onerror: null as ((ev: Event) => void) | null,
    } as unknown as IDBRequest<T>;
    queueMicrotask(() => {
      try {
        (req as unknown as { result: T }).result = run();
        req.onsuccess?.({} as Event);
      } catch (err) {
        (req as unknown as { error: DOMException }).error = err as DOMException;
        req.onerror?.({} as Event);
      }
    });
    return req;
  };

  return {
    open(_name: string) {
      const req = {
        result: undefined as unknown as IDBDatabase,
        error: null,
        onupgradeneeded: null as ((ev: IDBVersionChangeEvent) => void) | null,
        onsuccess: null as ((ev: Event) => void) | null,
        onerror: null as ((ev: Event) => void) | null,
      } as unknown as IDBOpenDBRequest;

      const db = {
        objectStoreNames: {
          contains: (storeName: string) => stores.has(storeName),
        },
        createObjectStore(storeName: string) {
          if (!stores.has(storeName)) stores.set(storeName, new Map());
          return {} as IDBObjectStore;
        },
        transaction(storeName: string) {
          const map = stores.get(storeName) ?? new Map<string, unknown>();
          stores.set(storeName, map);
          return {
            objectStore() {
              return {
                get: (key: string) => makeRequest(() => map.get(key)),
                put: (value: unknown, key: string) =>
                  makeRequest(() => {
                    map.set(key, value);
                    return key;
                  }),
                delete: (key: string) =>
                  makeRequest(() => {
                    map.delete(key);
                  }),
                openCursor: () => {
                  const entries = [...map.entries()].sort((a, b) => (a[0] < b[0] ? -1 : a[0] > b[0] ? 1 : 0));
                  let idx = 0;
                  const cursorReq = {
                    result: null as IDBCursorWithValue | null,
                    error: null,
                    onsuccess: null as ((ev: Event) => void) | null,
                    onerror: null as ((ev: Event) => void) | null,
                  } as unknown as IDBRequest<IDBCursorWithValue | null>;
                  const emit = () => {
                    queueMicrotask(() => {
                      if (idx >= entries.length) {
                        (cursorReq as unknown as { result: null }).result = null;
                        cursorReq.onsuccess?.({} as Event);
                        return;
                      }
                      const [k, v] = entries[idx]!;
                      idx += 1;
                      (cursorReq as unknown as { result: IDBCursorWithValue }).result = {
                        key: k,
                        value: v,
                        continue: emit,
                      } as unknown as IDBCursorWithValue;
                      cursorReq.onsuccess?.({} as Event);
                    });
                  };
                  emit();
                  return cursorReq;
                },
              } as unknown as IDBObjectStore;
            },
          } as unknown as IDBTransaction;
        },
        close() {},
      } as unknown as IDBDatabase;

      queueMicrotask(() => {
        (req as unknown as { result: IDBDatabase }).result = db;
        req.onupgradeneeded?.({} as IDBVersionChangeEvent);
        req.onsuccess?.({} as Event);
      });
      return req;
    },
  } as unknown as IDBFactory;
}

test('createIndexedDbKvHandle supports get, put, delete, prefix list, prototype guard, and BotPersistStore', async () => {
  const kv = createIndexedDbKvHandle({ indexedDB: createFakeIdbFactory() });

  assert.equal(await kv.get('missing'), undefined);
  assert.equal(await kv.delete('missing'), false);

  await kv.put('bot-persist:u1:b1', { a: 1 });
  await kv.put('other:k1', 'v1');
  assert.deepEqual(await kv.get('bot-persist:u1:b1'), { a: 1 });

  const listed = await kv.list({ prefix: 'bot-persist:u1:' });
  assert.equal(listed.size, 1);
  assert.deepEqual(listed.get('bot-persist:u1:b1'), { a: 1 });

  assert.equal(await kv.delete('other:k1'), true);
  assert.equal(await kv.delete('other:k1'), false);

  await assert.rejects(() => kv.put('__proto__', {}), /Forbidden prototype key/);
  await assert.rejects(() => kv.get('constructor'), /Forbidden prototype key/);

  // Integration with BotPersistStore
  const bots = createBotPersistStore(kv);
  const created = await bots.createBot({ subjectId: 'user-idb', botId: 'sync-bot', checkpoint: { step: 1 } });
  assert.equal(created.ok, true);
  assert.equal((await bots.listBots('user-idb')).length, 1);

  kv.close();
  await assert.rejects(() => kv.get('bot-persist:u1:b1'), /closed/);
});
