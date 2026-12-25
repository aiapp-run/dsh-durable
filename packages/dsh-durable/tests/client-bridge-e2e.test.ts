import assert from 'node:assert/strict';
import test from 'node:test';
import type { DurableObjectState, WebSocket } from '@cloudflare/workers-types';
import { Context } from '@deepseek-ai/cordis';
import { SESSION_FORMAT_VERSION, SessionId, SessionSeq, type SessionEvent } from '@deepseek-ai/dsh-session';
import { DurableSessionPersistence, createSessionEventStream } from '@aiapp-dsh/dsh-durable';
import { createDurableSessionClient, type DurableWebSocketLike } from '@aiapp-dsh/dsh-durable/browser';
import { createHibernatableSessionBridge, type HibernatableSessionBridge } from '@aiapp-dsh/dsh-durable/cloudflare';
import { createNodeSqliteHandle } from '@aiapp-dsh/dsh-durable/node';

interface PairedConnection {
  readonly serverWs: WebSocket;
  readonly clientWs: DurableWebSocketLike;
  drop(): void;
}

function createInMemoryWsPair(getBridge: () => HibernatableSessionBridge): PairedConnection {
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
  } as unknown as WebSocket;

  const clientWs: DurableWebSocketLike = {
    send(data: string) {
      if (!open) throw new Error('closed');
      queueMicrotask(() => {
        if (open) {
          void getBridge().handleWebSocketMessage(serverWs, data);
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

test('E2E: Browser DurableSessionClient recovers across DO WebSocket bridge hibernation with zero gaps', async () => {
  const sql = createNodeSqliteHandle();
  const ctx = new Context();
  const persistence = new DurableSessionPersistence(ctx, sql);
  const stream = createSessionEventStream(persistence);
  const sid = SessionId('e2e-ws-bridge-1');

  const writeHandle = await persistence.create({
    version: SESSION_FORMAT_VERSION,
    id: sid,
    createdAt: 1000,
    isSeeded: false,
  });
  const ev0: SessionEvent = { type: 'turn/start', seq: SessionSeq(0), time: 1001, data: { turn: 1 } };
  const ev1: SessionEvent = { type: 'step/start', seq: SessionSeq(1), time: 1002, data: { turn: 1, step: 1 } };
  const ev2: SessionEvent = { type: 'step/end', seq: SessionSeq(2), time: 1003, data: { turn: 1, step: 1 } };
  const ev3: SessionEvent = { type: 'turn/end', seq: SessionSeq(3), time: 1004, data: { turn: 1, reason: { kind: 'completed' } } } as SessionEvent;
  await writeHandle.append([ev0, ev1]);

  const activeSockets = new Map<WebSocket, string[]>();
  const doState: Pick<DurableObjectState, 'acceptWebSocket' | 'getWebSockets'> = {
    acceptWebSocket(ws: WebSocket, tags: string[] = []) {
      activeSockets.set(ws, [...tags]);
    },
    getWebSockets(tag?: string) {
      if (tag === undefined) return [...activeSockets.keys()];
      return [...activeSockets.entries()].filter(([, tags]) => tags.includes(tag)).map(([ws]) => ws);
    },
  };

  let activeBridge = createHibernatableSessionBridge({
    state: doState,
    sessionPersistence: persistence,
    sessionStream: stream,
  });

  const connections: PairedConnection[] = [];
  const receivedSeqs: number[] = [];

  const client = createDurableSessionClient({
    url: 'wss://durable.test/session',
    initialReconnectDelayMs: 5,
    maxReconnectDelayMs: 15,
    createSocket: () => {
      const conn = createInMemoryWsPair(() => activeBridge);
      connections.push(conn);
      if (connections.length === 1) {
        void activeBridge.attachSocket(conn.serverWs, sid, 0);
      } else {
        // Reconnected socket retains attachment from previous hibernated socket on DO upgrade.
        conn.serverWs.serializeAttachment(connections[0]!.serverWs.deserializeAttachment());
        activeSockets.delete(connections[0]!.serverWs);
        activeSockets.set(conn.serverWs, [`session:${sid}`]);
      }
      return conn.clientWs;
    },
    onEvent(ev) {
      receivedSeqs.push(ev.seq);
    },
  });

  await new Promise(resolve => setTimeout(resolve, 30));
  assert.deepEqual(receivedSeqs, [0, 1]);

  // Live broadcast ev2.
  await stream.appendAndPublish(writeHandle, [ev2]);
  await new Promise(resolve => setTimeout(resolve, 20));
  assert.deepEqual(receivedSeqs, [0, 1, 2]);

  // Simulate DO hibernation + socket drop while ev3 is appended.
  activeBridge.dispose();
  connections[0]!.drop();
  await writeHandle.append([ev3]);

  // Wake up brand-new bridge #2 on the same DO state & SQLite persistence.
  activeBridge = createHibernatableSessionBridge({
    state: doState,
    sessionPersistence: persistence,
    sessionStream: stream,
  });

  await new Promise(resolve => setTimeout(resolve, 40));
  assert.deepEqual(receivedSeqs, [0, 1, 2, 3]);
  assert.equal(client.nextSeq, 4);

  client.close();
  activeBridge.dispose();
  await writeHandle.close();
  await ctx.fiber.dispose();
  sql.close();
});
