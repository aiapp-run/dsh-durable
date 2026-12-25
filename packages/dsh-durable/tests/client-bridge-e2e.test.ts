import assert from 'node:assert/strict';
import test from 'node:test';
import type { DurableObjectStorage, WebSocket as CfWebSocket } from '@cloudflare/workers-types';
import { SESSION_FORMAT_VERSION, SessionId, SessionSeq, type SessionEvent } from '@deepseek-ai/dsh-session';
import { createDurableSessionClient, type DurableWebSocketLike } from '@aiapp-dsh/dsh-durable/browser';
import {
  createDshDurableObjectFetchHandler,
  createDshDurableObjectRuntime,
  type DshDurableObjectRuntime,
} from '@aiapp-dsh/dsh-durable/cloudflare';
import { createNodeSqliteHandle } from '@aiapp-dsh/dsh-durable/node';

interface PairedConnection {
  readonly serverWs: CfWebSocket;
  readonly clientWs: DurableWebSocketLike;
  drop(): void;
}

function createInMemoryWsPair(getRuntime: () => DshDurableObjectRuntime): PairedConnection {
  const clientListeners = new Map<string, Set<(ev: unknown) => void>>();
  let attachment: unknown = null;
  let open = true;

  const emitClient = (type: string, ev: unknown) => {
    for (const fn of [...(clientListeners.get(type) ?? [])]) {
      fn(ev);
    }
  };

  const serverWs = {
    send(data: string | ArrayBuffer) {
      if (!open) throw new Error('closed');
      queueMicrotask(() => {
        if (open) emitClient('message', { data });
      });
    },
    serializeAttachment(value: unknown) {
      attachment = structuredClone(value);
    },
    deserializeAttachment() {
      return attachment === null ? null : structuredClone(attachment);
    },
  } as unknown as CfWebSocket;

  const clientWs: DurableWebSocketLike = {
    send(data: string) {
      if (!open) throw new Error('closed');
      queueMicrotask(() => {
        if (open) {
          void getRuntime().websocketBridge?.handleWebSocketMessage(serverWs, data);
        }
      });
    },
    close() {
      if (!open) return;
      open = false;
      emitClient('close', {});
    },
    addEventListener(type, listener) {
      let set = clientListeners.get(type);
      if (!set) {
        set = new Set();
        clientListeners.set(type, set);
      }
      set.add(listener);
    },
    removeEventListener(type, listener) {
      clientListeners.get(type)?.delete(listener);
    },
  };

  queueMicrotask(() => {
    if (open) emitClient('open', {});
  });

  return {
    serverWs,
    clientWs,
    drop() {
      if (!open) return;
      open = false;
      emitClient('close', {});
    },
  };
}

test('E2E: Browser DurableSessionClient recovers across DO HTTP WS upgrade & hibernation with zero gaps', async () => {
  const sql = createNodeSqliteHandle();
  const kvMap = new Map<string, unknown>();
  const storage = {
    sql: sql.sql,
    transactionSync: sql.transactionSync,
    sync: sql.sync,
    get: async (k: string) => kvMap.get(k),
    put: async (k: string, v: unknown) => {
      kvMap.set(k, v);
    },
    delete: async (k: string) => kvMap.delete(k),
    list: async () => new Map<string, unknown>(),
    setAlarm: async () => {},
    deleteAlarm: async () => {},
  } as unknown as DurableObjectStorage;

  const activeSockets = new Map<CfWebSocket, string[]>();
  const makeState = () => ({
    blockConcurrencyWhile: <T>(fn: () => Promise<T>) => fn(),
    waitUntil: () => {},
    acceptWebSocket(ws: CfWebSocket, tags: string[] = []) {
      activeSockets.set(ws, [...tags]);
    },
    getWebSockets(tag?: string) {
      if (tag === undefined) return [...activeSockets.keys()];
      return [...activeSockets.entries()].filter(([, tags]) => tags.includes(tag)).map(([ws]) => ws);
    },
  });

  const sid = SessionId('e2e-ws-bridge-1');
  const ev0: SessionEvent = { type: 'turn/start', seq: SessionSeq(0), time: 1001, data: { turn: 1 } };
  const ev1: SessionEvent = { type: 'step/start', seq: SessionSeq(1), time: 1002, data: { turn: 1, step: 1 } };
  const ev2: SessionEvent = { type: 'step/end', seq: SessionSeq(2), time: 1003, data: { turn: 1, step: 1 } };
  const ev3: SessionEvent = { type: 'turn/end', seq: SessionSeq(3), time: 1004, data: { turn: 1, reason: { kind: 'completed' } } } as SessionEvent;

  let activeRuntime = await createDshDurableObjectRuntime({ state: makeState(), storage });
  const writeHandle1 = await activeRuntime.sessionPersistence.create({
    version: SESSION_FORMAT_VERSION,
    id: sid,
    createdAt: 1000,
    isSeeded: false,
  });
  await writeHandle1.append([ev0, ev1]);

  const connections: PairedConnection[] = [];
  const pendingPairs: PairedConnection[] = [];
  const createHandler = (rt: DshDurableObjectRuntime) =>
    createDshDurableObjectFetchHandler({
      runtime: rt,
      createWebSocketPair() {
        const pair = pendingPairs.shift()!;
        return { client: pair.clientWs as unknown as CfWebSocket, server: pair.serverWs };
      },
      createUpgradeResponse(client) {
        return { status: 101, webSocket: client } as unknown as Response;
      },
    });

  let activeHandler = createHandler(activeRuntime);
  const receivedSeqs: number[] = [];

  const client = createDurableSessionClient({
    url: cursor => `https://durable.test/sessions/${sid}/ws?afterSeq=${cursor}`,
    initialReconnectDelayMs: 5,
    maxReconnectDelayMs: 15,
    createSocket: url => {
      const pair = createInMemoryWsPair(() => activeRuntime);
      connections.push(pair);
      pendingPairs.push(pair);
      void activeHandler(new Request(url, { headers: { upgrade: 'websocket' } }));
      return pair.clientWs;
    },
    onEvent(ev) {
      receivedSeqs.push(ev.seq);
    },
  });

  await new Promise(resolve => setTimeout(resolve, 35));
  assert.deepEqual(receivedSeqs, [0, 1]);

  // Live broadcast ev2 via SessionEventStream -> websocketBridge.
  await activeRuntime.durableHarness.events.appendAndPublish(writeHandle1, [ev2]);
  await new Promise(resolve => setTimeout(resolve, 25));
  assert.deepEqual(receivedSeqs, [0, 1, 2]);

  // Hibernate DO runtime #1 & drop socket #0 while ev3 is appended.
  await writeHandle1.close();
  await activeRuntime.hibernate();
  activeSockets.clear();
  connections[0]!.drop();

  // Wake up DO runtime #2 + fetch handler #2; append ev3 on #2 before reconnect hits /ws?afterSeq=3.
  activeRuntime = await createDshDurableObjectRuntime({ state: makeState(), storage });
  activeHandler = createHandler(activeRuntime);
  const writeHandle2 = await activeRuntime.sessionPersistence.open(sid, 'write');
  await writeHandle2.append([ev3]);
  await writeHandle2.close();

  await new Promise(resolve => setTimeout(resolve, 45));
  assert.deepEqual(receivedSeqs, [0, 1, 2, 3]);
  assert.equal(client.nextSeq, 4);

  client.close();
  await activeRuntime.hibernate();
  sql.close();
});
