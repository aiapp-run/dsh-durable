import assert from 'node:assert/strict';
import test from 'node:test';
import { createDurableSessionClient, type DurableWebSocketLike } from '../src/session-client.ts';

class FakeClientSocket implements DurableWebSocketLike {
  readonly sent: unknown[] = [];
  closed = false;
  private readonly listeners = new Map<string, Set<(ev: unknown) => void>>();

  send(data: string): void {
    this.sent.push(JSON.parse(data));
  }

  close(): void {
    this.closed = true;
    this.emit('close', {});
  }

  addEventListener(type: 'open' | 'message' | 'close' | 'error', listener: (ev: unknown) => void): void {
    let set = this.listeners.get(type);
    if (!set) {
      set = new Set();
      this.listeners.set(type, set);
    }
    set.add(listener);
  }

  removeEventListener(type: 'open' | 'message' | 'close' | 'error', listener: (ev: unknown) => void): void {
    this.listeners.get(type)?.delete(listener);
  }

  emit(type: 'open' | 'message' | 'close' | 'error', ev: unknown): void {
    for (const listener of [...(this.listeners.get(type) ?? [])]) {
      listener(ev);
    }
  }
}

test('createDurableSessionClient deduplicates events, reconnects with session/resume, and cancels timers on close()', async () => {
  const sockets: FakeClientSocket[] = [];
  const states: string[] = [];
  const receivedSeqs: number[] = [];
  const caughtUpSeqs: number[] = [];
  const errors: string[] = [];

  const client = createDurableSessionClient({
    url: 'wss://example.test/session',
    initialReconnectDelayMs: 5,
    maxReconnectDelayMs: 20,
    createSocket: () => {
      const sock = new FakeClientSocket();
      sockets.push(sock);
      return sock;
    },
    onEvent(ev) {
      receivedSeqs.push(ev.seq);
    },
    onCaughtUp(nextSeq) {
      caughtUpSeqs.push(nextSeq);
    },
    onStateChange(next) {
      states.push(next);
    },
    onProtocolError(code) {
      errors.push(code);
    },
  });

  assert.equal(sockets.length, 1);
  sockets[0]!.emit('open', {});
  assert.equal(client.state, 'connected');
  assert.equal(client.sendPing(), true);
  assert.deepEqual(sockets[0]!.sent, [{ type: 'ping' }]);

  // Deliver seq 0, duplicate seq 0, seq 1, and caught_up(2).
  for (const frame of [
    { type: 'session/event', sessionId: 's1', event: { type: 'turn/start', seq: 0, time: 1, data: { turn: 1 } } },
    { type: 'session/event', sessionId: 's1', event: { type: 'turn/start', seq: 0, time: 1, data: { turn: 1 } } },
    { type: 'session/event', sessionId: 's1', event: { type: 'step/start', seq: 1, time: 2, data: { turn: 1, step: 1 } } },
    { type: 'session/caught_up', sessionId: 's1', nextSeq: 2 },
    { type: 'error', code: 'RESUME_FAILED', message: 'transient' },
  ]) {
    sockets[0]!.emit('message', { data: JSON.stringify(frame) });
  }

  assert.deepEqual(receivedSeqs, [0, 1]);
  assert.deepEqual(caughtUpSeqs, [2]);
  assert.deepEqual(errors, ['RESUME_FAILED']);
  assert.equal(client.nextSeq, 2);

  // Drop socket #0 -> client transitions to reconnecting and opens socket #1.
  sockets[0]!.emit('close', {});
  assert.equal(client.state, 'reconnecting');

  await new Promise(resolve => setTimeout(resolve, 25));
  assert.equal(sockets.length, 2);
  sockets[1]!.emit('open', {});
  assert.equal(client.state, 'connected');
  // Reconnect automatically sends session/resume with afterSeq=2!
  assert.deepEqual(sockets[1]!.sent, [{ type: 'session/resume', afterSeq: 2 }]);

  sockets[1]!.emit('message', {
    data: JSON.stringify({
      type: 'session/event',
      sessionId: 's1',
      event: { type: 'turn/end', seq: 2, time: 3, data: { turn: 1, reason: { kind: 'completed' } } },
    }),
  });
  assert.deepEqual(receivedSeqs, [0, 1, 2]);
  assert.equal(client.nextSeq, 3);

  // Trigger reconnect and close before timer fires -> no socket #3 created.
  sockets[1]!.emit('close', {});
  client.close();
  assert.equal(client.state, 'closed');
  await new Promise(resolve => setTimeout(resolve, 30));
  assert.equal(sockets.length, 2);
  assert.ok(states.includes('reconnecting'));
  assert.equal(states[states.length - 1], 'closed');
});

test('createDurableSessionClient supports explicit rewind requestResume(0), dynamic url(nextSeq), and retryable createSocket errors', async () => {
  const seenUrls: string[] = [];
  const sockets: FakeClientSocket[] = [];
  const receivedSeqs: number[] = [];
  let failNextSocket = false;

  const client = createDurableSessionClient({
    url: cursor => {
      const built = `wss://example.test/sessions/s1/ws?afterSeq=${cursor}`;
      seenUrls.push(built);
      return built;
    },
    initialReconnectDelayMs: 5,
    maxReconnectDelayMs: 15,
    createSocket: () => {
      if (failNextSocket) {
        failNextSocket = false;
        throw new Error('transient socket constructor failure');
      }
      const sock = new FakeClientSocket();
      sockets.push(sock);
      return sock;
    },
    onEvent(ev) {
      receivedSeqs.push(ev.seq);
    },
  });

  assert.equal(seenUrls[0], 'wss://example.test/sessions/s1/ws?afterSeq=0');
  sockets[0]!.emit('open', {});
  sockets[0]!.emit('message', {
    data: JSON.stringify({
      type: 'session/event',
      sessionId: 's1',
      event: { type: 'turn/start', seq: 0, time: 1, data: { turn: 1 } },
    }),
  });
  assert.equal(client.nextSeq, 1);

  // Explicit rewind to 0 sends session/resume and resets nextSeq so seq 0 can be replayed.
  assert.equal(client.requestResume(0), true);
  assert.equal(client.nextSeq, 0);
  assert.deepEqual(sockets[0]!.sent, [{ type: 'session/resume', afterSeq: 0 }]);

  sockets[0]!.emit('message', {
    data: JSON.stringify({
      type: 'session/event',
      sessionId: 's1',
      event: { type: 'turn/start', seq: 0, time: 1, data: { turn: 1 } },
    }),
  });
  assert.deepEqual(receivedSeqs, [0, 0]);
  assert.equal(client.nextSeq, 1);

  // Drop socket and fail the first retry's createSocket(); client must keep retrying and pass afterSeq=1.
  failNextSocket = true;
  sockets[0]!.emit('close', {});
  // While disconnected, requestResume(0) returns false and must NOT mutate nextSeq.
  assert.equal(client.requestResume(0), false);
  assert.equal(client.nextSeq, 1);

  await new Promise(resolve => setTimeout(resolve, 45));
  assert.equal(sockets.length, 2);
  assert.equal(seenUrls[seenUrls.length - 1], 'wss://example.test/sessions/s1/ws?afterSeq=1');

  sockets[1]!.emit('open', {});
  // Dynamic URL defaults sendResumeOnReconnect to false so upgrade ?afterSeq=1 is not duplicated.
  assert.deepEqual(sockets[1]!.sent, []);

  client.close();
});

test('createDurableSessionClient enforces heartbeat watchdog reconnect and maxReconnectAttempts', async () => {
  const sockets: FakeClientSocket[] = [];
  const client = createDurableSessionClient({
    url: 'wss://example.test/sessions/hb/ws',
    initialReconnectDelayMs: 5,
    maxReconnectDelayMs: 5,
    heartbeatIntervalMs: 15,
    heartbeatTimeoutMs: 20,
    maxReconnectAttempts: 1,
    createSocket() {
      const sock = new FakeClientSocket();
      sockets.push(sock);
      return sock;
    },
  });

  sockets[0]!.emit('open', {});
  await new Promise(resolve => setTimeout(resolve, 55));
  // Missed pong triggered heartbeat watchdog close + 1 reconnect attempt.
  assert.equal(sockets[0]!.closed, true);
  assert.equal(sockets.length, 2);

  // If the second socket also closes without opening, maxReconnectAttempts: 1 transitions to closed.
  sockets[1]!.emit('close', {});
  assert.equal(client.state, 'closed');
  client.close();
});

test('createDurableSessionClient drops stale socket immediately when heartbeat send throws', async () => {
  const sockets: FakeClientSocket[] = [];
  const client = createDurableSessionClient({
    url: 'wss://example.test/sessions/hb-send-fail/ws',
    initialReconnectDelayMs: 5,
    maxReconnectDelayMs: 5,
    heartbeatIntervalMs: 15,
    heartbeatTimeoutMs: 500,
    maxReconnectAttempts: 1,
    createSocket() {
      const sock = new FakeClientSocket();
      if (sockets.length === 0) {
        sock.send = () => {
          throw new Error('broken pipe');
        };
      }
      sockets.push(sock);
      return sock;
    },
  });

  sockets[0]!.emit('open', {});
  await new Promise(resolve => setTimeout(resolve, 40));
  assert.equal(sockets[0]!.closed, true);
  assert.equal(sockets.length, 2);
  client.close();
});

test('createDurableSessionClient handles session/delta, presence/update, and setPresence', () => {
  const sockets: FakeClientSocket[] = [];
  const deltas: unknown[] = [];
  const presences: unknown[] = [];
  const client = createDurableSessionClient({
    url: 'wss://example.test/sessions/collab/ws',
    createSocket() {
      const sock = new FakeClientSocket();
      sockets.push(sock);
      return sock;
    },
    onDelta(delta) {
      deltas.push(delta);
    },
    onPresence(clients) {
      presences.push(clients);
    },
  });

  sockets[0]!.emit('open', {});
  assert.equal(client.setPresence('tab-1', { label: 'Alice', status: 'typing' }), true);
  assert.deepEqual(sockets[0]!.sent[0], {
    type: 'presence/set',
    clientId: 'tab-1',
    label: 'Alice',
    status: 'typing',
  });

  sockets[0]!.emit('message', {
    data: JSON.stringify({
      type: 'session/delta',
      sessionId: 'collab',
      turn: 1,
      step: 1,
      channel: 'text',
      delta: 'hi',
    }),
  });
  sockets[0]!.emit('message', {
    data: JSON.stringify({
      type: 'presence/update',
      sessionId: 'collab',
      clients: [{ clientId: 'tab-1', label: 'Alice', status: 'typing', updatedAt: 100 }],
    }),
  });

  assert.equal(deltas.length, 1);
  assert.equal(presences.length, 1);
  client.close();
});
