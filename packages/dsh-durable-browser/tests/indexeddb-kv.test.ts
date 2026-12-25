import assert from 'node:assert/strict';
import test from 'node:test';
import { createBotPersistStore } from '@aiapp-dsh/dsh-durable-core';
import { createIndexedDbKvHandle } from '../src/indexeddb-kv.ts';

function createFakeIdbFactory(options: { abortNextPut?: boolean; failNextOpen?: boolean } = {}): IDBFactory {
  const stores = new Map<string, Map<string, unknown>>();

  return {
    open(_name: string) {
      const req = {
        result: undefined as unknown as IDBDatabase,
        error: null as DOMException | null,
        onupgradeneeded: null as ((ev: IDBVersionChangeEvent) => void) | null,
        onsuccess: null as ((ev: Event) => void) | null,
        onerror: null as ((ev: Event) => void) | null,
      } as unknown as IDBOpenDBRequest;

      if (options.failNextOpen) {
        options.failNextOpen = false;
        queueMicrotask(() => {
          (req as { error: DOMException }).error = new DOMException('Transient open failure');
          req.onerror?.({} as Event);
        });
        return req;
      }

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
          let pendingOps = 0;
          let shouldAbort = false;

          const tx = {
            error: null as DOMException | null,
            oncomplete: null as ((ev: Event) => void) | null,
            onabort: null as ((ev: Event) => void) | null,
            onerror: null as ((ev: Event) => void) | null,
            objectStore() {
              const runOp = <T>(work: () => T): IDBRequest<T> => {
                pendingOps += 1;
                const opReq = {
                  result: undefined as unknown as T,
                  error: null,
                  onsuccess: null as ((ev: Event) => void) | null,
                  onerror: null as ((ev: Event) => void) | null,
                } as unknown as IDBRequest<T>;
                queueMicrotask(() => {
                  try {
                    (opReq as unknown as { result: T }).result = work();
                    opReq.onsuccess?.({} as Event);
                  } catch (err) {
                    (opReq as unknown as { error: DOMException }).error = err as DOMException;
                    opReq.onerror?.({} as Event);
                  } finally {
                    pendingOps -= 1;
                    if (pendingOps === 0) {
                      queueMicrotask(() => {
                        if (shouldAbort) {
                          (tx as { error: DOMException }).error = new DOMException('QuotaExceededError');
                          tx.onabort?.({} as Event);
                        } else {
                          tx.oncomplete?.({} as Event);
                        }
                      });
                    }
                  }
                });
                return opReq;
              };

              return {
                get: (key: string) => runOp(() => map.get(key)),
                put: (value: unknown, key: string) => {
                  if (options.abortNextPut) {
                    options.abortNextPut = false;
                    shouldAbort = true;
                    return runOp(() => key);
                  }
                  return runOp(() => {
                    map.set(key, value);
                    return key;
                  });
                },
                delete: (key: string) =>
                  runOp(() => {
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
          return tx;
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

test('createIndexedDbKvHandle supports get, put, delete, prefix list, tx abort refusal, and BotPersistStore', async () => {
  const factoryState = { abortNextPut: false };
  const kv = createIndexedDbKvHandle({ indexedDB: createFakeIdbFactory(factoryState) });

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

  // Transaction abort after request.onsuccess must reject honestly.
  factoryState.abortNextPut = true;
  await assert.rejects(() => kv.put('aborted:key', { v: 1 }), /QuotaExceededError|aborted/);
  assert.equal(await kv.get('aborted:key'), undefined);

  await assert.rejects(() => kv.put('__proto__', {}), /Forbidden prototype key/);
  await assert.rejects(() => kv.get('constructor'), /Forbidden prototype key/);

  const bots = createBotPersistStore(kv);
  const created = await bots.createBot({ subjectId: 'user-idb', botId: 'sync-bot', checkpoint: { step: 1 } });
  assert.equal(created.ok, true);
  assert.equal((await bots.listBots('user-idb')).length, 1);

  kv.close();
  await assert.rejects(() => kv.get('bot-persist:u1:b1'), /closed/);
});

test('createIndexedDbKvHandle recovers from transient open failures and handles Unicode/U+FFFF prefixes', async () => {
  const factoryState = { failNextOpen: true, abortNextPut: false };
  const kv = createIndexedDbKvHandle({ indexedDB: createFakeIdbFactory(factoryState) });

  await assert.rejects(() => kv.get('k:1'), /Transient open failure/);

  // Next call should retry openDatabase cleanly.
  await kv.put('k:🚀', 'rocket');
  await kv.put('k:\uffff', 'maxbmp');
  await kv.put('l:other', 'skip');

  const listed = await kv.list<string>({ prefix: 'k:' });
  assert.equal(listed.get('k:🚀'), 'rocket');
  assert.equal(listed.get('k:\uffff'), 'maxbmp');
  assert.equal(listed.has('l:other'), false);

  kv.close();
});
