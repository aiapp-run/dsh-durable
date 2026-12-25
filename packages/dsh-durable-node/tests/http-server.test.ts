import assert from 'node:assert/strict';
import test from 'node:test';
import { SessionId, SessionSeq, type SessionEvent } from '@deepseek-ai/dsh-session';
import { createNodeDurableHttpServer } from '../src/http-server.ts';
import { createNodeDurableRuntime } from '../src/node-runtime.ts';

test('createNodeDurableHttpServer serves REST endpoints and live SSE session catch-up', async () => {
  const runtime = await createNodeDurableRuntime();
  const httpServer = createNodeDurableHttpServer({ runtime, maxBodyBytes: 256 });
  const { url } = await httpServer.listen(0, '127.0.0.1');

  try {
    const health = await fetch(`${url}/health`);
    assert.equal(health.status, 200);
    assert.deepEqual(await health.json(), { ok: true });

    const created = await fetch(`${url}/sessions`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ id: 'node-http-1', createdAt: 1000 }),
    });
    assert.equal(created.status, 201);
    assert.deepEqual(await created.json(), { id: 'node-http-1', createdAt: 1000 });

    assert.equal(
      (
        await fetch(`${url}/sessions`, {
          method: 'POST',
          body: JSON.stringify({ id: 'x'.repeat(300) }),
        })
      ).status,
      413,
    );

    const writeHandle = await runtime.sessionPersistence.open(SessionId('node-http-1'), 'write');
    await writeHandle.append([{ type: 'turn/start', seq: SessionSeq(0), time: 1001, data: { turn: 1 } }]);

    // Connect live SSE subscriber -> receives seq 0, caught_up(1), then live seq 1.
    const sseAbort = new AbortController();
    const sseRes = await fetch(`${url}/sessions/node-http-1/events?afterSeq=0`, { signal: sseAbort.signal });
    assert.equal(sseRes.status, 200);
    assert.match(sseRes.headers.get('content-type') ?? '', /text\/event-stream/);

    const reader = sseRes.body!.getReader();
    const decoder = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true });
    let sseBuffer = '';

    const readUntil = async (predicate: (text: string) => boolean): Promise<void> => {
      while (!predicate(sseBuffer)) {
        const next = await reader.read();
        if (next.done) break;
        sseBuffer += decoder.decode(next.value, { stream: true });
      }
    };

    await readUntil(txt => txt.includes('event: session/caught_up'));
    assert.match(sseBuffer, /"seq":0/);

    await runtime.durableHarness.events.appendAndPublish(writeHandle, [
      { type: 'step/start', seq: SessionSeq(1), time: 1002, data: { turn: 1, step: 1 } } as SessionEvent,
    ]);
    await readUntil(txt => txt.includes('"seq":1'));
    assert.match(sseBuffer, /"seq":1/);

    sseAbort.abort();
    await reader.cancel().catch(() => undefined);
    await writeHandle.close();

    // Fork & recover endpoints.
    const forked = await fetch(`${url}/sessions/node-http-1/fork`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ newSessionId: 'node-http-child-1' }),
    });
    assert.equal(forked.status, 201);

    const recovered = await fetch(`${url}/sessions/node-http-1/recover`, { method: 'POST' });
    assert.equal(recovered.status, 200);
    assert.deepEqual(await recovered.json(), {
      sessionId: 'node-http-1',
      interruptedToolCalls: 0,
      repaired: true,
    });

    // Ensure sessionPersistence.list reflects both parent and child.
    const listRes = await fetch(`${url}/sessions`);
    const listBody = (await listRes.json()) as { sessions: Array<{ id: string; formatStatus: string }> };
    assert.equal(listBody.sessions.length, 2);
    assert.equal(listBody.sessions[0]?.formatStatus, 'current');
  } finally {
    await httpServer.close();
    await runtime.shutdown();
  }
});
