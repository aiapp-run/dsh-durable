import assert from 'node:assert/strict';
import test from 'node:test';
import { createDurableSessionClient, type DurableWebSocketLike } from '../src/session-client.ts';

class FakeClientSocket implements DurableWebSocketLike {
  readonly sent: unknown[] = [];
  private readonly listeners = new Map<string, Set<(ev: unknown) => void>>();

  send(data: string): void {
    this.sent.push(JSON.parse(data));
  }

  close(): void {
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
