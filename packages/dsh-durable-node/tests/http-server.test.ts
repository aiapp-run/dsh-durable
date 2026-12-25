import assert from 'node:assert/strict';
import test from 'node:test';
import { SessionId, SessionSeq, type SessionEvent } from '@deepseek-ai/dsh-session';
import { createNodeDurableHttpServer } from '../src/http-server.ts';
import { createNodeDurableRuntime } from '../src/node-runtime.ts';

test('createNodeDurableHttpServer serves REST endpoints and live SSE session catch-up', async () => {
  const runtime = await createNodeDurableRuntime();
  const httpServer = createNodeDurableHttpServer({ runtime, maxBodyBytes: 256 });
  // Closing before listen() is an idempotent no-op.
  await httpServer.close();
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

    // Ensure sessionPersistence.list reflects both parent and child, and query guards handle limit & prototype keys.
    const getLimited = await fetch(`${url}/sessions/node-http-1?afterSeq=0&limit=1&__proto__=polluted`);
    assert.equal(getLimited.status, 200);
    assert.equal(((await getLimited.json()) as { events: unknown[] }).events.length, 1);
    const listRes = await fetch(`${url}/sessions`);
    const listBody = (await listRes.json()) as { sessions: Array<{ id: string; formatStatus: string }> };
    assert.equal(listBody.sessions.length, 2);
    assert.equal(listBody.sessions[0]?.formatStatus, 'current');

    // Approvals & policy reconcile over Node HTTP.
    const grant = await runtime.approvals.issue({ v: 1, tool: 'write_file' });
    const pendingRes = await fetch(`${url}/approvals/pending`);
    assert.equal(pendingRes.status, 200);
    const pendingBody = (await pendingRes.json()) as { pending: Array<Record<string, unknown>> };
    assert.equal(pendingBody.pending.length, 1);
    assert.equal('token' in pendingBody.pending[0]!, false);

    const decideRes = await fetch(`${url}/approvals/${grant.id}/decide`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ token: grant.token, decision: 'approve' }),
    });
    assert.equal(decideRes.status, 200);
    assert.deepEqual(await decideRes.json(), { id: grant.id, status: 'approved' });

    runtime.policy.toolReplay.registerToolPolicy('charge_credits', { sideEffect: 'billing' });
    await runtime.policy.toolReplay.prepareExecution('node-http-bill-1', 'charge_credits');
    runtime.policy.reconcilers.register({
      kind: 'billing',
      async reconcile(operationId) {
        return { ok: true, status: 'completed', receipt: { operationId, settled: true } };
      },
    });
    const recRes = await fetch(`${url}/policy/reconcile`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ callId: 'node-http-bill-1', kind: 'billing', operationId: 'op-node-1' }),
    });
    assert.equal(recRes.status, 200);
    assert.deepEqual(await recRes.json(), {
      result: { ok: true, status: 'completed', receipt: { operationId: 'op-node-1', settled: true } },
    });
  } finally {
    await httpServer.close();
    await runtime.shutdown();
  }
});

test('createNodeDurableHttpServer enforces fail-closed authorize and executes turns over HTTP', async () => {
  const runtime = await createNodeDurableRuntime({
    turns: {
      model: {
        async generateStep() {
          return { text: 'Node turn answer' };
        },
      },
      tools: {
        async execute() {
          return { isError: false, value: {}, content: [{ type: 'text', text: '{}' }] };
        },
      },
    },
  });
  const httpServer = createNodeDurableHttpServer({
    runtime,
    sseHeartbeatMs: 15,
    authorize(req) {
      return req.headers['x-token'] === 'ok'
        ? { ok: true }
        : { ok: false, status: 401, error: 'token_required' };
    },
  });
  const { url } = await httpServer.listen(0, '127.0.0.1');
  try {
    const denied = await fetch(`${url}/health`);
    assert.equal(denied.status, 401);
    assert.equal(denied.headers.get('x-content-type-options'), 'nosniff');

    const headers = { 'x-token': 'ok', 'content-type': 'application/json' };
    assert.equal(
      (await fetch(`${url}/sessions`, { method: 'POST', headers, body: JSON.stringify({ id: 'node-turn-s1' }) })).status,
      201,
    );
    const turnRes = await fetch(`${url}/sessions/node-turn-s1/turns`, {
      method: 'POST',
      headers,
      body: JSON.stringify({ requestId: 'req-nt-1', prompt: 'Hi Node' }),
    });
    assert.equal(turnRes.status, 200);
    const stateRes = await fetch(`${url}/sessions/node-turn-s1/turn`, { headers: { 'x-token': 'ok' } });
    assert.equal(((await stateRes.json()) as { turn: { status: string } }).turn.status, 'completed');

    // Queue & scheduler endpoints over Node HTTP.
    const qRes = await fetch(`${url}/sessions/node-turn-s1/queue`, {
      method: 'POST',
      headers,
      body: JSON.stringify({ requestId: 'req-nq-1', prompt: 'queued', mode: 'follow_up' }),
    });
    assert.equal(qRes.status, 201);
    const sigRes = await fetch(`${url}/sessions/node-turn-s1/events/signal`, {
      method: 'POST',
      headers,
      body: JSON.stringify({ eventKey: 'k1', payload: { ok: true } }),
    });
    assert.equal(sigRes.status, 200);

    // Subagent, compaction, and introspection endpoints over Node HTTP.
    const subRes = await fetch(`${url}/sessions/node-turn-s1/subagents`, {
      method: 'POST',
      headers,
      body: JSON.stringify({ subagentKey: 'node-sub-1', prompt: 'Check node child' }),
    });
    assert.equal(subRes.status, 201);
    const subId = ((await subRes.json()) as { subagent: { id: string } }).subagent.id;
    assert.equal(
      (
        await fetch(`${url}/subagents/${subId}/complete`, {
          method: 'POST',
          headers,
          body: JSON.stringify({ result: { done: true } }),
        })
      ).status,
      200,
    );
    const compactRes = await fetch(`${url}/sessions/node-turn-s1/compact`, {
      method: 'POST',
      headers,
      body: JSON.stringify({ summary: 'Compacted Node session', keepRecent: 1 }),
    });
    assert.equal(compactRes.status, 200);
    const introspectRes = await fetch(`${url}/sessions/node-turn-s1/introspect`, { headers: { 'x-token': 'ok' } });
    assert.equal(introspectRes.status, 200);
    const introspectBody = (await introspectRes.json()) as { queue: unknown[]; subagents: Array<{ status: string }> };
    assert.equal(introspectBody.queue.length, 1);
    assert.equal(introspectBody.subagents[0]?.status, 'completed');

    // Entity mutation + SSE afterEntitySeq catch-up & /entity-changes endpoint.
    const putEntRes = await fetch(`${url}/sessions/node-turn-s1/entities/plugin:app%2Fnote/n1`, {
      method: 'PUT',
      headers,
      body: JSON.stringify({ value: { text: 'hello' } }),
    });
    assert.equal(putEntRes.status, 200);
    const changesRes = await fetch(`${url}/sessions/node-turn-s1/entity-changes?afterEntitySeq=0`, {
      headers: { 'x-token': 'ok' },
    });
    assert.equal(changesRes.status, 200);
    const changesBody = (await changesRes.json()) as { changes: Array<{ entitySeq: number; entityId: string }>; nextEntitySeq: number };
    assert.equal(changesBody.changes.length, 1);
    assert.equal(changesBody.changes[0]?.entityId, 'n1');

    const sseAc = new AbortController();
    const sseRes = await fetch(`${url}/sessions/node-turn-s1/events?afterSeq=0&afterEntitySeq=0`, {
      headers: { 'x-token': 'ok' },
      signal: sseAc.signal,
    });
    assert.equal(sseRes.status, 200);
    const sseReader = sseRes.body!.getReader();
    let sseText = '';
    for (let i = 0; i < 20; i += 1) {
      const chunk = await sseReader.read();
      if (chunk.done) break;
      sseText += new TextDecoder('utf-8', { fatal: true }).decode(chunk.value);
      if (sseText.includes('event: session/caught_up')) break;
    }
    sseAc.abort();
    assert.ok(sseText.includes('event: entity/update'));
    assert.ok(sseText.includes('"entitySeq":0'));
    assert.ok(sseText.includes('"nextEntitySeq":1'));
  } finally {
    await httpServer.close();
    await runtime.shutdown();
  }
});
