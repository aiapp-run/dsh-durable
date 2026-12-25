import assert from 'node:assert/strict';
import test from 'node:test';
import { createDurableControlPlaneClient } from '@aiapp-dsh/dsh-durable/browser';
import { createNodeDurableHttpServer, createNodeDurableRuntime } from '@aiapp-dsh/dsh-durable/node';

test('E2E: Browser control-plane SSE client streams events & deltas from Node runtime with auth and afterSeq resume', async () => {
  const runtime = await createNodeDurableRuntime({
    filename: ':memory:',
    turns: {
      model: {
        async generateStep({ onDelta }) {
          onDelta?.({ channel: 'reasoning', delta: 'think-1 ' });
          onDelta?.({ channel: 'text', delta: 'hello-sse' });
          return { text: 'hello-sse' };
        },
      },
      tools: {
        async execute() {
          return { value: 'ok', content: [{ type: 'text', text: 'ok' }], isError: false };
        },
      },
    },
  });

  const server = createNodeDurableHttpServer({
    runtime,
    sseHeartbeatMs: 50,
    authorize(req) {
      return req.headers.authorization === 'Bearer node-sse-token'
        ? { ok: true }
        : { ok: false, status: 401, error: 'unauthorized' };
    },
  });
  const listened = await server.listen(0, '127.0.0.1');

  try {
    const client = createDurableControlPlaneClient({
      baseUrl: listened.url,
      headers: { authorization: 'Bearer node-sse-token' },
    });

    await client.createSession({ id: 'node-sse-1', createdAt: 100 });

    const seenTypes: string[] = [];
    const seenDeltas: string[] = [];
    let caughtUp = false;

    const sub = client.subscribeSession('node-sse-1', {
      transport: 'sse',
      afterSeq: 0,
      onEvent(ev) {
        seenTypes.push(ev.type);
      },
      onDelta(d) {
        seenDeltas.push(`${d.channel}:${d.delta}`);
      },
      onCaughtUp() {
        caughtUp = true;
      },
    });

    for (let i = 0; i < 30; i += 1) {
      if (caughtUp) break;
      await new Promise(r => setTimeout(r, 15));
    }
    assert.equal(caughtUp, true);

    const turnRes = await client.submitTurn('node-sse-1', {
      requestId: 'req-node-sse-1',
      prompt: 'hi node sse',
    });
    assert.equal(turnRes.outcome.status, 'completed');

    for (let i = 0; i < 40; i += 1) {
      if (seenTypes.includes('turn/end') && seenDeltas.length >= 2) break;
      await new Promise(r => setTimeout(r, 15));
    }
    assert.ok(seenTypes.includes('turn/start'));
    assert.ok(seenTypes.includes('assistant/message'));
    assert.ok(seenTypes.includes('turn/end'));
    assert.deepEqual(seenDeltas, ['reasoning:think-1 ', 'text:hello-sse']);
    assert.ok(sub.getLastSeq() >= 4);

    sub.close();
    assert.equal(sub.getState(), 'closed');

    // Resume from an earlier cursor using connectSessionSse directly.
    const replayEvents: number[] = [];
    let replayCaughtUp = false;
    const sse2 = client.connectSessionSse('node-sse-1', {
      afterSeq: 2,
      reconnect: false,
      onEvent(ev) {
        replayEvents.push(ev.seq);
      },
      onCaughtUp() {
        replayCaughtUp = true;
      },
    });
    for (let i = 0; i < 30; i += 1) {
      if (replayCaughtUp) break;
      await new Promise(r => setTimeout(r, 15));
    }
    sse2.close();
    assert.equal(replayCaughtUp, true);
    assert.ok(replayEvents.length >= 2);
    assert.equal(replayEvents[0], 2);
  } finally {
    await server.close();
    await runtime.shutdown();
  }
});
