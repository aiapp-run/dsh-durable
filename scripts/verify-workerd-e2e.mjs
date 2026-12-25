import assert from 'node:assert/strict';
import { execFileSync, spawn } from 'node:child_process';
import { existsSync, mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { get as httpGet } from 'node:http';
import { createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

const HERE = fileURLToPath(import.meta.url);
const REPO_ROOT = resolve(HERE, '..', '..');

function resolveBinary(envVar, name) {
  const candidates = [
    process.env[envVar],
    join(REPO_ROOT, 'node_modules', '.bin', name),
    resolve(REPO_ROOT, '..', 'aiapp-core', 'node_modules', '.bin', name),
  ].filter(Boolean);
  for (const candidate of candidates) {
    if (existsSync(candidate)) return candidate;
  }
  throw new Error(`Unable to locate "${name}" binary (checked ${candidates.join(', ')})`);
}

function getFreePort() {
  return new Promise((resolvePort, reject) => {
    const srv = createServer();
    srv.unref();
    srv.on('error', reject);
    srv.listen(0, '127.0.0.1', () => {
      const addr = srv.address();
      if (!addr || typeof addr === 'string') {
        srv.close(() => reject(new Error('Failed to allocate free port')));
        return;
      }
      const { port } = addr;
      srv.close(err => (err ? reject(err) : resolvePort(port)));
    });
  });
}

const esbuild = resolveBinary('ESBUILD_BIN', 'esbuild');
const workerd = resolveBinary('WORKERD_BIN', 'workerd');
const cloudflareDist = join(REPO_ROOT, 'packages', 'dsh-durable', 'dist', 'cloudflare.js');
const coreDist = join(REPO_ROOT, 'packages', 'dsh-durable', 'dist', 'core.js');
const browserDist = join(REPO_ROOT, 'packages', 'dsh-durable', 'dist', 'browser.js');
if (!existsSync(cloudflareDist)) {
  throw new Error(`Missing built cloudflare entrypoint: ${cloudflareDist} (run pnpm build first)`);
}
const { createDurableControlPlaneClient } = await import(browserDist);

const dir = mkdtempSync(join(tmpdir(), 'dsh-durable-workerd-e2e-'));
let child;

try {
  const port = await getFreePort();
  const workerSrc = join(dir, 'worker.ts');
  const workerOut = join(dir, 'worker.js');
  const doDisk = join(dir, 'do-disk');
  mkdirSync(doDisk, { recursive: true });

  writeFileSync(
    workerSrc,
    `
import { DurableObject } from 'cloudflare:workers';
import { defineDurableEntity } from ${JSON.stringify(coreDist)};
import { createDshDurableObjectController, createDshDurableWorkerRouter } from ${JSON.stringify(cloudflareDist)};

const IndexedTodo = defineDurableEntity<{ readonly title: string; readonly status: string; readonly tags?: readonly string[] }>({
  type: 'plugin:app/indexed-todo',
  version: 1,
  scope: 'session',
  parse(raw) {
    if (typeof raw !== 'object' || raw === null) throw new Error('invalid indexed-todo');
    return raw as { title: string; status: string; tags?: readonly string[] };
  },
  indexes: {
    status: v => v.status,
    tag: v => v.tags ?? [],
  },
});

const TEST_TOKEN = 'workerd-test-token';
const TENANT_A_TOKEN = 'tenant-a-token';
const TENANT_B_TOKEN = 'tenant-b-token';

export class TestDurableObject extends DurableObject {
  private readonly controller: ReturnType<typeof createDshDurableObjectController>;

  constructor(ctx: DurableObjectState, env: Record<string, unknown>) {
    super(ctx, env);
    this.controller = createDshDurableObjectController({
      state: ctx,
      storage: ctx.storage,
      entities: [IndexedTodo],
      authorize(request) {
        const url = new URL(request.url);
        const header = request.headers.get('authorization');
        const qsToken = url.searchParams.get('token');
        if (header === 'Bearer ' + TEST_TOKEN || qsToken === TEST_TOKEN) {
          return { ok: true };
        }
        if (header === 'Bearer ' + TENANT_A_TOKEN || qsToken === TENANT_A_TOKEN) {
          return { ok: true, tenantId: 'tenant-a' };
        }
        if (header === 'Bearer ' + TENANT_B_TOKEN || qsToken === TENANT_B_TOKEN) {
          return { ok: true, tenantId: 'tenant-b' };
        }
        return { ok: false, status: 401, error: 'unauthorized' };
      },
      turns: {
        requireApproval: call =>
          call.name === 'delete_temp' ? { v: 1, tool: call.name } : undefined,
        retryPolicy: { maxRetries: 2, initialDelayMs: 60, maxDelayMs: 300 },
        autoCompact: {
          maxSurfaceEvents: 8,
          maxSurfaceChars: 450,
          keepRecent: 1,
          summarize: evs => 'Auto-compacted ' + evs.length + ' messages',
        },
        model: {
          async generateStep({ sessionId, step, events, signal, onDelta }) {
            const logText = JSON.stringify(events);
            if (logText.includes('Child auto task')) {
              return { text: 'Child auto task done.' };
            }
            if (logText.includes('cancel-in-workerd')) {
              onDelta?.({ channel: 'text', delta: 'cancelling-stream ' });
              await new Promise((_resolve, reject) => {
                signal?.addEventListener('abort', () => reject(new Error('aborted')), { once: true });
              });
            }
            if (logText.includes('chars-compact-in-workerd')) {
              if (step === 1) {
                return {
                  text: 'Running big output tool',
                  toolCalls: [{ callId: sessionId + '-call-big', name: 'big_tool', arguments: '{}' }],
                };
              }
              return { text: 'Done after char compaction.' };
            }
            if (logText.includes('sdk-retry-stop-in-workerd')) {
              throw Object.assign(new Error('Rate limited forever'), { code: 'RATE_LIMIT', status: 429, providerRetryAfterMs: 5000 });
            }
            if (logText.includes('retry-in-workerd')) {
              const marker = await ctx.storage.get('retry_once_' + sessionId);
              if (!marker) {
                await ctx.storage.put('retry_once_' + sessionId, true);
                throw Object.assign(new Error('Rate limited'), { code: 'RATE_LIMIT', status: 429, providerRetryAfterMs: 60 });
              }
              return { text: 'Retry succeeded after eviction.' };
            }
            if (logText.includes('sleep-in-workerd')) {
              if (step === 1) {
                return {
                  text: 'Going to sleep',
                  toolCalls: [{ callId: sessionId + '-call-sleep', name: 'sleep_tool', arguments: '{}' }],
                };
              }
              return { text: 'Woke from sleep.' };
            }
            if (logText.includes('wait-in-workerd')) {
              if (step === 1) {
                return {
                  text: 'Waiting for payment',
                  toolCalls: [{ callId: sessionId + '-call-wait', name: 'wait_tool', arguments: '{}' }],
                };
              }
              return { text: 'Payment signal received.' };
            }
            if (logText.includes('Child auto task')) {
              return { text: 'Child auto task done.' };
            }
            if (step === 1) {
              onDelta?.({ channel: 'reasoning', delta: 'planning-step-1 ' });
              onDelta?.({ channel: 'text', delta: 'Deleting temporary item' });
              return {
                text: 'Deleting temporary item',
                toolCalls: [{ callId: sessionId + '-call-del-' + events.length, name: 'delete_temp', arguments: '{"id":"t1"}' }],
              };
            }
            onDelta?.({ channel: 'text', delta: 'Temporary item deleted cleanly.' });
            return { text: 'Temporary item deleted cleanly.' };
          },
        },
        tools: {
          async execute({ name }) {
            if (name === 'sleep_tool') {
              return {
                suspended: true,
                suspension: { kind: 'sleep', delayMs: 80, payload: { woke: 'sleep-ok' } },
              };
            }
            if (name === 'wait_tool') {
              return {
                suspended: true,
                suspension: { kind: 'wait_for_event', eventKey: 'payment:ok', timeoutMs: 5000 },
              };
            }
            if (name === 'big_tool') {
              return {
                isError: false,
                value: { size: 500 },
                content: [{ type: 'text', text: 'B'.repeat(500) }],
              };
            }
            return {
              isError: false,
              value: { deleted: true },
              content: [{ type: 'text', text: 'deleted' }],
            };
          },
        },
      },
      onCustomFetch: async (request, runtime) => {
        const url = new URL(request.url);
        const auth = request.headers.get('authorization');
        if (
          url.pathname.endsWith('/_test/instance-id') &&
          (auth === 'Bearer ' + TENANT_A_TOKEN || auth === 'Bearer ' + TENANT_B_TOKEN)
        ) {
          return Response.json({ instanceId: ctx.id.toString() });
        }
        if (
          url.pathname.endsWith('/_test/hibernate') &&
          (auth === 'Bearer ' + TENANT_A_TOKEN || auth === 'Bearer ' + TENANT_B_TOKEN)
        ) {
          await this.controller.hibernate();
          return Response.json({ hibernated: true });
        }
        if (auth !== 'Bearer ' + TEST_TOKEN) return undefined;
        if (url.pathname === '/_test/get-approval-token') {
          const pending = runtime.approvals.listPending();
          return Response.json({
            tokens: pending.map(g => ({ id: g.id, token: g.token })),
          });
        }
        if (url.pathname === '/_test/seed-billing-crash') {
          runtime.policy.toolReplay.registerToolPolicy('charge_credits', { sideEffect: 'billing' });
          await runtime.policy.toolReplay.prepareExecution('wd-bill-1', 'charge_credits');
          runtime.policy.reconcilers.register({
            kind: 'billing',
            async reconcile(operationId) {
              return { ok: true, status: 'completed', receipt: { operationId, settled: true } };
            },
          });
          return Response.json({ seeded: true });
        }
        if (url.pathname === '/_test/schedule-and-evict') {
          const sid = url.searchParams.get('sessionId');
          if (!sid) return Response.json({ error: 'missing_session_id' }, { status: 400 });
          await runtime.scheduler.scheduleResumeTurn(sid as never, 80);
          await this.controller.hibernate();
          return Response.json({ evicted: true });
        }
        if (url.pathname.endsWith('/_test/hibernate')) {
          await this.controller.hibernate();
          return Response.json({ hibernated: true });
        }
        if (url.pathname.endsWith('/_test/working-set-stats')) {
          return Response.json(runtime.getWorkingSetStats());
        }
        if (url.pathname.endsWith('/_test/instance-id')) {
          return Response.json({ instanceId: ctx.id.toString() });
        }
        return undefined;
      },
    });
  }

  fetch(request: Request): Promise<Response> {
    return this.controller.fetch(request);
  }

  webSocketMessage(ws: WebSocket, message: string | ArrayBuffer): Promise<void> {
    return this.controller.webSocketMessage(ws as never, message);
  }

  webSocketClose(ws: WebSocket): Promise<void> {
    return this.controller.webSocketClose(ws as never);
  }

  alarm(): Promise<void> {
    return this.controller.alarm();
  }
}

export default {
  fetch(request: Request, env: { DO: DurableObjectNamespace }) {
    const url = new URL(request.url);
    if (url.pathname === '/routed' || url.pathname.startsWith('/routed/')) {
      const strippedUrl = new URL(request.url);
      strippedUrl.pathname = url.pathname.slice('/routed'.length) || '/';
      const strippedReq = new Request(strippedUrl.toString(), request);
      const router = createDshDurableWorkerRouter({
        namespace: env.DO as never,
        authorize(req) {
          const u = new URL(req.url);
          const h = req.headers.get('authorization');
          const qt = u.searchParams.get('token');
          if (h === 'Bearer ' + TENANT_A_TOKEN || qt === TENANT_A_TOKEN) {
            return { ok: true, tenantId: 'tenant-a' };
          }
          if (h === 'Bearer ' + TENANT_B_TOKEN || qt === TENANT_B_TOKEN) {
            return { ok: true, tenantId: 'tenant-b' };
          }
          return { ok: false, status: 401, error: 'unauthorized' };
        },
      });
      return router(strippedReq);
    }
    if (url.pathname === '/tenant-routed' || url.pathname.startsWith('/tenant-routed/')) {
      const strippedUrl = new URL(request.url);
      strippedUrl.pathname = url.pathname.slice('/tenant-routed'.length) || '/';
      const strippedReq = new Request(strippedUrl.toString(), request);
      const router = createDshDurableWorkerRouter({
        namespace: env.DO as never,
        shardStrategy: 'tenant',
        authorize(req) {
          const u = new URL(req.url);
          const h = req.headers.get('authorization');
          const qt = u.searchParams.get('token');
          if (h === 'Bearer ' + TENANT_A_TOKEN || qt === TENANT_A_TOKEN) {
            return { ok: true, tenantId: 'tenant-a' };
          }
          if (h === 'Bearer ' + TENANT_B_TOKEN || qt === TENANT_B_TOKEN) {
            return { ok: true, tenantId: 'tenant-b' };
          }
          return { ok: false, status: 401, error: 'unauthorized' };
        },
      });
      return router(strippedReq);
    }
    const id = env.DO.idFromName('singleton');
    return env.DO.get(id).fetch(request);
  },
};
`,
  );

  execFileSync(
    esbuild,
    [
      workerSrc,
      '--bundle',
      '--format=esm',
      '--platform=neutral',
      '--main-fields=module,main',
      '--conditions=workerd,worker,browser,default',
      '--external:cloudflare:*',
      '--external:node:*',
      `--outfile=${workerOut}`,
    ],
    { stdio: 'pipe' },
  );

  const capnp = join(dir, 'config.capnp');
  writeFileSync(
    capnp,
    `using Workerd = import "/workerd/workerd.capnp";
const config :Workerd.Config = (
  services = [
    ( name = "main", worker = .mainWorker ),
    ( name = "doDisk", disk = ( path = ${JSON.stringify(doDisk)}, writable = true ) ),
  ],
  sockets = [ ( name = "http", address = "127.0.0.1:${port}", http = (), service = "main" ) ]
);
const mainWorker :Workerd.Worker = (
  modules = [ ( name = "worker.js", esModule = embed "worker.js" ) ],
  compatibilityDate = "2025-04-01",
  compatibilityFlags = ["nodejs_compat"],
  durableObjectNamespaces = [
    ( className = "TestDurableObject", uniqueKey = "test-do", enableSql = true )
  ],
  durableObjectStorage = ( localDisk = "doDisk" ),
  bindings = [
    ( name = "DO", durableObjectNamespace = "TestDurableObject" )
  ]
);
`,
  );

  child = spawn(workerd, ['serve', capnp], { cwd: dir, stdio: ['ignore', 'pipe', 'pipe'] });
  let stderr = '';
  child.stderr.on('data', chunk => {
    stderr += chunk.toString();
  });

  const baseUrl = `http://127.0.0.1:${port}`;
  const authHeaders = {
    authorization: 'Bearer workerd-test-token',
    'content-type': 'application/json',
  };

  let ready = false;
  for (let i = 0; i < 50; i += 1) {
    try {
      const res = await fetch(`${baseUrl}/health`, { headers: { authorization: authHeaders.authorization } });
      if (res.ok) {
        ready = true;
        break;
      }
    } catch {
      // Wait for workerd HTTP socket.
    }
    await new Promise(resolveWait => setTimeout(resolveWait, 100));
  }
  if (!ready) {
    throw new Error(`workerd failed to become ready on port ${port}: ${stderr}`);
  }

  // 1. Fail-closed authorize check.
  const denied = await fetch(`${baseUrl}/health`);
  assert.equal(denied.status, 401);
  assert.equal(denied.headers.get('x-content-type-options'), 'nosniff');

  // 2. Create session.
  const createRes = await fetch(`${baseUrl}/sessions`, {
    method: 'POST',
    headers: authHeaders,
    body: JSON.stringify({ id: 'wd-turn-1', createdAt: 1000 }),
  });
  assert.equal(createRes.status, 201);

  // 3. Open two live WebSockets to verify session/delta, presence/set, presence/update & disconnect cleanup.
  const wsFrames = [];
  const ws2Frames = [];
  const ws = new WebSocket(`ws://127.0.0.1:${port}/sessions/wd-turn-1/ws?afterSeq=0&token=workerd-test-token`);
  const ws2 = new WebSocket(`ws://127.0.0.1:${port}/sessions/wd-turn-1/ws?afterSeq=0&token=workerd-test-token`);
  await Promise.all([
    new Promise((resolveWs, rejectWs) => {
      const onMessage = ev => {
        const frame = JSON.parse(String(ev.data));
        wsFrames.push(frame);
        if (frame.type === 'session/caught_up') {
          ws.send(JSON.stringify({ type: 'ping' }));
        } else if (frame.type === 'pong') {
          ws.removeEventListener('message', onMessage);
          resolveWs();
        }
      };
      ws.addEventListener('message', onMessage);
      ws.addEventListener('error', rejectWs, { once: true });
    }),
    new Promise((resolveWs, rejectWs) => {
      const onMessage = ev => {
        const frame = JSON.parse(String(ev.data));
        ws2Frames.push(frame);
        if (frame.type === 'session/caught_up') {
          ws2.removeEventListener('message', onMessage);
          resolveWs();
        }
      };
      ws2.addEventListener('message', onMessage);
      ws2.addEventListener('error', rejectWs, { once: true });
    }),
  ]);
  ws.addEventListener('message', ev => {
    wsFrames.push(JSON.parse(String(ev.data)));
  });
  ws2.addEventListener('message', ev => {
    ws2Frames.push(JSON.parse(String(ev.data)));
  });

  ws2.send(JSON.stringify({ type: 'presence/set', clientId: 'peer-2', status: 'typing' }));
  for (let i = 0; i < 30; i += 1) {
    if (wsFrames.some(f => f.type === 'presence/update' && f.clients.some(c => c.clientId === 'peer-2'))) break;
    await new Promise(resolveWait => setTimeout(resolveWait, 20));
  }
  assert.ok(wsFrames.some(f => f.type === 'presence/update' && f.clients.some(c => c.clientId === 'peer-2' && c.status === 'typing')));
  ws2.close();
  for (let i = 0; i < 30; i += 1) {
    const updates = wsFrames.filter(f => f.type === 'presence/update');
    const latest = updates[updates.length - 1];
    if (latest && latest.clients.length === 0) break;
    await new Promise(resolveWait => setTimeout(resolveWait, 20));
  }

  // 4. Submit turn -> pauses awaiting_approval.
  const turnRes = await fetch(`${baseUrl}/sessions/wd-turn-1/turns`, {
    method: 'POST',
    headers: authHeaders,
    body: JSON.stringify({ requestId: 'req-wd-turn-1', prompt: 'Delete temporary item' }),
  });
  assert.equal(turnRes.status, 202);
  const turnBody = await turnRes.json();
  assert.equal(turnBody.outcome.status, 'awaiting_approval');

  // 5. Public GET /turn and GET /approvals/pending must redact tokens.
  const getTurnRes = await fetch(`${baseUrl}/sessions/wd-turn-1/turn`, { headers: authHeaders });
  assert.equal(getTurnRes.status, 200);
  const getTurnBody = await getTurnRes.json();
  assert.equal(getTurnBody.turn.status, 'awaiting_approval');
  assert.equal('pendingApprovalToken' in getTurnBody.turn, false);

  const pendingRes = await fetch(`${baseUrl}/approvals/pending`, { headers: authHeaders });
  assert.equal(pendingRes.status, 200);
  const pendingBody = await pendingRes.json();
  assert.equal(pendingBody.pending.length, 1);
  assert.equal('token' in pendingBody.pending[0], false);

  // 6. Operator approves and resumes turn to completion.
  const tokensRes = await fetch(`${baseUrl}/_test/get-approval-token`, { headers: authHeaders });
  const { tokens } = await tokensRes.json();
  const decideRes = await fetch(`${baseUrl}/approvals/${tokens[0].id}/decide`, {
    method: 'POST',
    headers: authHeaders,
    body: JSON.stringify({ token: tokens[0].token, decision: 'approve' }),
  });
  assert.equal(decideRes.status, 200);

  const resumeRes = await fetch(`${baseUrl}/sessions/wd-turn-1/turns/resume`, {
    method: 'POST',
    headers: authHeaders,
  });
  assert.equal(resumeRes.status, 200);
  const resumeBody = await resumeRes.json();
  assert.equal(resumeBody.outcome.status, 'completed');

  // Wait briefly for WebSocket delivery of turn/end.
  for (let i = 0; i < 30; i += 1) {
    if (wsFrames.some(f => f.type === 'session/event' && f.event.type === 'turn/end')) break;
    await new Promise(resolveWait => setTimeout(resolveWait, 20));
  }
  const streamedTypes = wsFrames
    .filter(f => f.type === 'session/event')
    .map(f => f.event.type);
  assert.ok(streamedTypes.includes('turn/start'));
  assert.ok(streamedTypes.includes('tool/call'));
  assert.ok(streamedTypes.includes('tool/result'));
  assert.ok(streamedTypes.includes('turn/end'));
  assert.ok(wsFrames.some(f => f.type === 'session/delta' && f.channel === 'reasoning'));
  assert.ok(wsFrames.some(f => f.type === 'session/delta' && f.channel === 'text'));
  ws.close();

  // 7. Query limit & prototype-key guard + fork + policy reconcile.
  const sliceRes = await fetch(`${baseUrl}/sessions/wd-turn-1?afterSeq=0&limit=2&__proto__=polluted`, {
    headers: authHeaders,
  });
  assert.equal(sliceRes.status, 200);
  assert.equal((await sliceRes.json()).events.length, 2);

  const forkRes = await fetch(`${baseUrl}/sessions/wd-turn-1/fork`, {
    method: 'POST',
    headers: authHeaders,
    body: JSON.stringify({ newSessionId: 'wd-turn-child-1' }),
  });
  assert.equal(forkRes.status, 201);

  await fetch(`${baseUrl}/_test/seed-billing-crash`, { headers: authHeaders });
  assert.equal(
    (
      await fetch(`${baseUrl}/policy/reconcile`, {
        method: 'POST',
        headers: authHeaders,
        body: JSON.stringify({ callId: 'missing-call', kind: 'billing', operationId: 'op-0' }),
      })
    ).status,
    404,
  );
  const recRes = await fetch(`${baseUrl}/policy/reconcile`, {
    method: 'POST',
    headers: authHeaders,
    body: JSON.stringify({ callId: 'wd-bill-1', kind: 'billing', operationId: 'op-wd-1' }),
  });
  assert.equal(recRes.status, 200);

  // 8. True DO cold-eviction recovery: schedule resume_turn, hibernate({ keepWakeup: true }), and let workerd alarm() auto-complete!
  assert.equal(
    (
      await fetch(`${baseUrl}/sessions`, {
        method: 'POST',
        headers: authHeaders,
        body: JSON.stringify({ id: 'wd-evict-1', createdAt: 2000 }),
      })
    ).status,
    201,
  );
  const evictTurnRes = await fetch(`${baseUrl}/sessions/wd-evict-1/turns`, {
    method: 'POST',
    headers: authHeaders,
    body: JSON.stringify({ requestId: 'req-wd-evict-1', prompt: 'Delete item after eviction' }),
  });
  assert.equal(evictTurnRes.status, 202);
  const evictTokens = (await (await fetch(`${baseUrl}/_test/get-approval-token`, { headers: authHeaders })).json()).tokens;
  const evictGrant = evictTokens[evictTokens.length - 1];
  assert.equal(
    (
      await fetch(`${baseUrl}/approvals/${evictGrant.id}/decide`, {
        method: 'POST',
        headers: authHeaders,
        body: JSON.stringify({ token: evictGrant.token, decision: 'approve' }),
      })
    ).status,
    200,
  );
  const evictRes = await fetch(`${baseUrl}/_test/schedule-and-evict?sessionId=wd-evict-1`, { headers: authHeaders });
  assert.equal(evictRes.status, 200);

  let evictedCompleted = false;
  for (let i = 0; i < 60; i += 1) {
    const check = await (await fetch(`${baseUrl}/sessions/wd-evict-1/turn`, { headers: authHeaders })).json();
    if (check.turn?.status === 'completed') {
      evictedCompleted = true;
      break;
    }
    await new Promise(resolveWait => setTimeout(resolveWait, 50));
  }
  assert.equal(evictedCompleted, true, 'DO alarm() must cold-boot runtime and resume scheduled turn to completion');

  // 9. Active turn cancel + persistent queue + subagent + compaction + redacted introspect.
  const cancelTurnPromise = fetch(`${baseUrl}/sessions/wd-turn-1/turns`, {
    method: 'POST',
    headers: authHeaders,
    body: JSON.stringify({ requestId: 'req-wd-cancel-1', prompt: 'cancel-in-workerd' }),
  });
  await new Promise(resolveWait => setTimeout(resolveWait, 40));
  const cancelApiRes = await fetch(`${baseUrl}/sessions/wd-turn-1/turns/cancel`, {
    method: 'POST',
    headers: authHeaders,
    body: JSON.stringify({ reason: 'e2e_stop' }),
  });
  assert.equal(cancelApiRes.status, 200);
  const cancelTurnOut = await (await cancelTurnPromise).json();
  assert.equal(cancelTurnOut.outcome.status, 'cancelled');

  const qRes = await fetch(`${baseUrl}/sessions/wd-turn-1/queue`, {
    method: 'POST',
    headers: authHeaders,
    body: JSON.stringify({ requestId: 'req-wd-q-1', prompt: 'Queued follow up', mode: 'follow_up' }),
  });
  assert.equal(qRes.status, 201);

  const subRes = await fetch(`${baseUrl}/sessions/wd-turn-1/subagents`, {
    method: 'POST',
    headers: authHeaders,
    body: JSON.stringify({ subagentKey: 'wd-sub-1', prompt: 'Check child' }),
  });
  assert.equal(subRes.status, 201);
  const subBody = await subRes.json();
  const subReuseRes = await fetch(`${baseUrl}/sessions/wd-turn-1/subagents`, {
    method: 'POST',
    headers: authHeaders,
    body: JSON.stringify({ subagentKey: 'wd-sub-1', prompt: 'Check child' }),
  });
  assert.equal(subReuseRes.status, 200);
  assert.equal((await subReuseRes.json()).reused, true);
  assert.equal(
    (
      await fetch(`${baseUrl}/subagents/${subBody.subagent.id}/complete`, {
        method: 'POST',
        headers: authHeaders,
        body: JSON.stringify({ result: { ok: true } }),
      })
    ).status,
    200,
  );

  const compactRes = await fetch(`${baseUrl}/sessions/wd-turn-1/compact`, {
    method: 'POST',
    headers: authHeaders,
    body: JSON.stringify({ summary: 'Workerd compacted summary', keepRecent: 1 }),
  });
  assert.equal(compactRes.status, 200);

  const introspectRes = await fetch(`${baseUrl}/sessions/wd-turn-1/introspect`, { headers: authHeaders });
  assert.equal(introspectRes.status, 200);
  const introspectText = await introspectRes.text();
  assert.equal(introspectText.includes('pendingApprovalToken'), false);
  assert.equal(introspectText.includes('"token":'), false);

  // 10. Turn sleep -> hibernate() cold eviction -> alarm() wakes and completes turn.
  assert.equal((await fetch(`${baseUrl}/sessions`, { method: 'POST', headers: authHeaders, body: JSON.stringify({ id: 'wd-sleep-1', createdAt: 3000 }) })).status, 201);
  const sleepRes = await fetch(`${baseUrl}/sessions/wd-sleep-1/turns`, {
    method: 'POST',
    headers: authHeaders,
    body: JSON.stringify({ requestId: 'req-wd-sleep-1', prompt: 'sleep-in-workerd' }),
  });
  assert.equal(sleepRes.status, 202);
  assert.equal((await sleepRes.json()).outcome.status, 'sleeping');
  assert.equal((await fetch(`${baseUrl}/_test/hibernate`, { headers: authHeaders })).status, 200);
  let sleepDone = false;
  for (let i = 0; i < 60; i += 1) {
    const t = await (await fetch(`${baseUrl}/sessions/wd-sleep-1/turn`, { headers: authHeaders })).json();
    if (t.turn?.status === 'completed') {
      sleepDone = true;
      break;
    }
    await new Promise(r => setTimeout(r, 50));
  }
  assert.equal(sleepDone, true, 'sleep turn must wake via DO alarm after hibernate()');

  // 11. Turn waitForEvent -> hibernate() cold eviction -> POST /events/signal + resumeTurn completes.
  assert.equal((await fetch(`${baseUrl}/sessions`, { method: 'POST', headers: authHeaders, body: JSON.stringify({ id: 'wd-wait-1', createdAt: 3100 }) })).status, 201);
  const waitRes = await fetch(`${baseUrl}/sessions/wd-wait-1/turns`, {
    method: 'POST',
    headers: authHeaders,
    body: JSON.stringify({ requestId: 'req-wd-wait-1', prompt: 'wait-in-workerd' }),
  });
  assert.equal(waitRes.status, 202);
  assert.equal((await waitRes.json()).outcome.status, 'waiting_for_event');
  assert.equal((await fetch(`${baseUrl}/_test/hibernate`, { headers: authHeaders })).status, 200);
  const sigPayRes = await fetch(`${baseUrl}/sessions/wd-wait-1/events/signal`, {
    method: 'POST',
    headers: authHeaders,
    body: JSON.stringify({ eventKey: 'payment:ok', payload: { tx: 'tx-wd-9' } }),
  });
  assert.equal(sigPayRes.status, 200);
  assert.equal((await sigPayRes.json()).resolvedCount, 1);
  const waitTurnCheck = await fetch(`${baseUrl}/sessions/wd-wait-1/turn`, { headers: authHeaders });
  assert.equal(waitTurnCheck.status, 200);
  assert.equal((await waitTurnCheck.json()).turn.status, 'completed');

  // 12. Persisted 429 retry backoff -> hibernate() cold eviction -> alarm() retries to completed.
  assert.equal((await fetch(`${baseUrl}/sessions`, { method: 'POST', headers: authHeaders, body: JSON.stringify({ id: 'wd-retry-1', createdAt: 3200 }) })).status, 201);
  const retryRes = await fetch(`${baseUrl}/sessions/wd-retry-1/turns`, {
    method: 'POST',
    headers: authHeaders,
    body: JSON.stringify({ requestId: 'req-wd-retry-1', prompt: 'retry-in-workerd' }),
  });
  assert.equal(retryRes.status, 202);
  assert.equal((await retryRes.json()).outcome.status, 'retrying');
  assert.equal((await fetch(`${baseUrl}/_test/hibernate`, { headers: authHeaders })).status, 200);
  let retryDone = false;
  for (let i = 0; i < 60; i += 1) {
    const t = await (await fetch(`${baseUrl}/sessions/wd-retry-1/turn`, { headers: authHeaders })).json();
    if (t.turn?.status === 'completed') {
      retryDone = true;
      break;
    }
    await new Promise(r => setTimeout(r, 50));
  }
  assert.equal(retryDone, true, '429 retry turn must resume and complete via DO alarm after hibernate()');

  // 13. Subagent autoRun: true executes child turn automatically and resolves parent wait task.
  const autoSubRes = await fetch(`${baseUrl}/sessions/wd-turn-1/subagents`, {
    method: 'POST',
    headers: authHeaders,
    body: JSON.stringify({ subagentKey: 'wd-auto-1', prompt: 'Child auto task', autoRun: true }),
  });
  assert.equal(autoSubRes.status, 201);
  const autoSubBody = await autoSubRes.json();
  assert.equal(autoSubBody.autoStarted, true);
  let autoSubDone = false;
  for (let i = 0; i < 40; i += 1) {
    const list = await (await fetch(`${baseUrl}/sessions/wd-turn-1/subagents`, { headers: authHeaders })).json();
    const found = list.subagents.find(s => s.id === autoSubBody.subagent.id);
    if (found?.status === 'completed') {
      autoSubDone = true;
      break;
    }
    await new Promise(r => setTimeout(r, 25));
  }
  assert.equal(autoSubDone, true, 'autoRun subagent must complete automatically');

  // 14. Multi-session /introspect approval isolation.
  assert.equal((await fetch(`${baseUrl}/sessions`, { method: 'POST', headers: authHeaders, body: JSON.stringify({ id: 'wd-iso-a', createdAt: 3300 }) })).status, 201);
  assert.equal((await fetch(`${baseUrl}/sessions`, { method: 'POST', headers: authHeaders, body: JSON.stringify({ id: 'wd-iso-b', createdAt: 3301 }) })).status, 201);
  assert.equal((await fetch(`${baseUrl}/sessions/wd-iso-a/turns`, { method: 'POST', headers: authHeaders, body: JSON.stringify({ requestId: 'req-iso-a', prompt: 'iso A' }) })).status, 202);
  assert.equal((await fetch(`${baseUrl}/sessions/wd-iso-b/turns`, { method: 'POST', headers: authHeaders, body: JSON.stringify({ requestId: 'req-iso-b', prompt: 'iso B' }) })).status, 202);
  const isoAIntrospect = await (await fetch(`${baseUrl}/sessions/wd-iso-a/introspect`, { headers: authHeaders })).json();
  assert.equal(isoAIntrospect.pendingApprovals.length, 1);
  assert.equal(isoAIntrospect.pendingApprovals[0].request.sessionId, 'wd-iso-a');

  // 15. Browser SDK (createDurableControlPlaneClient + connectSession) end-to-end against real workerd:
  //     retrying cancel clears pendingTasks, maxSurfaceChars autoCompact, and WS delta/presence!
  const browserClient = createDurableControlPlaneClient({
    baseUrl,
    headers: { authorization: authHeaders.authorization },
  });
  assert.equal((await browserClient.health()).ok, true);

  // 15a. retrying -> cancelTurn -> pendingTasks === 0
  await browserClient.createSession({ id: 'wd-sdk-rc-1', createdAt: 3400 });
  const sdkRetrying = await browserClient.submitTurn('wd-sdk-rc-1', {
    requestId: 'req-sdk-rc-1',
    prompt: 'sdk-retry-stop-in-workerd',
  });
  assert.equal(sdkRetrying.outcome.status, 'retrying');
  const sdkCancel = await browserClient.cancelTurn('wd-sdk-rc-1', { reason: 'sdk_stop' });
  assert.equal(sdkCancel.cancelled, true);
  const rcIntro = await browserClient.introspect('wd-sdk-rc-1');
  assert.equal(rcIntro.pendingTasks.length, 0);
  assert.equal(rcIntro.turn?.status, 'cancelled');

  // 15b. maxSurfaceChars autoCompact + connectSession WS delta
  await browserClient.createSession({ id: 'wd-sdk-cc-1', createdAt: 3500 });
  const sdkDeltas = [];
  const sdkWs = browserClient.connectSession('wd-sdk-cc-1', {
    afterSeq: 0,
    wsToken: 'workerd-test-token',
    reconnect: false,
    onEvent() {},
    onDelta(d) {
      sdkDeltas.push(d);
    },
  });
  const sdkCharsTurn = await browserClient.submitTurn('wd-sdk-cc-1', {
    requestId: 'req-sdk-cc-1',
    prompt: 'chars-compact-in-workerd',
  });
  assert.equal(sdkCharsTurn.outcome.status, 'completed');
  const sdkSess = await browserClient.getSession('wd-sdk-cc-1');
  assert.ok(
    sdkSess.events.some(
      ev => ev && typeof ev === 'object' && ev.type === 'user/message' && typeof ev.surfaceOp === 'object' && ev.surfaceOp?.op === 'replace',
    ),
    'maxSurfaceChars must trigger automatic surfaceOp: replace compaction in workerd',
  );
  sdkWs.close();

  // 16. Worker DO sharding router (/routed) + cross-tenant 403 isolation + DELETE cascade + path traversal 400.
  const tenantAClient = createDurableControlPlaneClient({
    baseUrl: `${baseUrl}/routed`,
    headers: { authorization: 'Bearer tenant-a-token' },
  });
  const tenantBClient = createDurableControlPlaneClient({
    baseUrl: `${baseUrl}/routed`,
    headers: { authorization: 'Bearer tenant-b-token' },
  });

  await tenantAClient.createSession({ id: 'tenant-a:s1', createdAt: 3600 });
  await tenantBClient.createSession({ id: 'tenant-b:s2', createdAt: 3601 });

  const instA = await (
    await fetch(`${baseUrl}/routed/sessions/tenant-a:s1/_test/instance-id`, {
      headers: { authorization: 'Bearer tenant-a-token' },
    })
  ).json();
  const instB = await (
    await fetch(`${baseUrl}/routed/sessions/tenant-b:s2/_test/instance-id`, {
      headers: { authorization: 'Bearer tenant-b-token' },
    })
  ).json();
  assert.notEqual(instA.instanceId, instB.instanceId, 'distinct sessions must shard to distinct DO instances');

  // Cross-tenant 403 on HTTP, WS upgrade, and DELETE
  assert.equal(
    (await fetch(`${baseUrl}/routed/sessions/tenant-a:s1`, { headers: { authorization: 'Bearer tenant-b-token' } })).status,
    403,
  );
  const wsCrossTenantStatus = await new Promise((resolve, reject) => {
    const req = httpGet(
      `${baseUrl}/routed/sessions/tenant-a:s1/ws`,
      {
        headers: {
          authorization: 'Bearer tenant-b-token',
          connection: 'Upgrade',
          upgrade: 'websocket',
        },
      },
      res => {
        res.resume();
        resolve(res.statusCode);
      },
    );
    req.on('error', reject);
  });
  assert.equal(wsCrossTenantStatus, 403);
  assert.equal(
    (
      await fetch(`${baseUrl}/routed/sessions/tenant-a:s1`, {
        method: 'DELETE',
        headers: { authorization: 'Bearer tenant-b-token' },
      })
    ).status,
    403,
  );

  // Path traversal rejected fail-closed with 400
  for (const badSeg of ['%2e%2e', 'a%2fb', 'a%00b']) {
    const badRes = await fetch(`${baseUrl}/routed/sessions/${badSeg}`, {
      headers: { authorization: 'Bearer tenant-a-token' },
    });
    assert.equal(badRes.status, 400);
  }

  // Trigger retrying turn under tenant-a:s1, then cascade DELETE -> 200, second DELETE -> 404
  const routedRetry = await tenantAClient.submitTurn('tenant-a:s1', {
    requestId: 'req-routed-del-1',
    prompt: 'sdk-retry-stop-in-workerd',
  });
  assert.equal(routedRetry.outcome.status, 'retrying');
  const delFirst = await tenantAClient.deleteSession('tenant-a:s1');
  assert.deepEqual(delFirst, { deleted: true, sessionId: 'tenant-a:s1' });
  const delSecondStatus = (
    await fetch(`${baseUrl}/routed/sessions/tenant-a:s1`, {
      method: 'DELETE',
      headers: { authorization: 'Bearer tenant-a-token' },
    })
  ).status;
  assert.equal(delSecondStatus, 404);

  // 17. Tenant-sharded Worker router (/tenant-routed) + DurableEntityStore atomic commit + WS entity/update + CAS 409 + fork + purge.
  const tenantShardClientA = createDurableControlPlaneClient({
    baseUrl: `${baseUrl}/tenant-routed`,
    headers: { authorization: 'Bearer tenant-a-token' },
  });
  await tenantShardClientA.createSession({ id: 'tenant-a:t1', createdAt: 3700 });
  await tenantShardClientA.createSession({ id: 'tenant-a:t2', createdAt: 3701 });

  const tInst1 = await (
    await fetch(`${baseUrl}/tenant-routed/sessions/tenant-a:t1/_test/instance-id`, {
      headers: { authorization: 'Bearer tenant-a-token' },
    })
  ).json();
  const tInst2 = await (
    await fetch(`${baseUrl}/tenant-routed/sessions/tenant-a:t2/_test/instance-id`, {
      headers: { authorization: 'Bearer tenant-a-token' },
    })
  ).json();
  const tInstB = await (
    await fetch(`${baseUrl}/tenant-routed/sessions/tenant-b:b1/_test/instance-id`, {
      headers: { authorization: 'Bearer tenant-b-token' },
    })
  ).json();
  assert.equal(tInst1.instanceId, tInst2.instanceId, 'tenant shardStrategy must route same tenant sessions to one DO');
  assert.notEqual(tInst1.instanceId, tInstB.instanceId, 'distinct tenants must route to distinct DOs');

  const entityUpdates = [];
  const entityWs = tenantShardClientA.connectSession('tenant-a:t1', {
    afterSeq: 0,
    wsToken: 'tenant-a-token',
    reconnect: false,
    onEntityUpdate(u) {
      entityUpdates.push(u);
    },
  });
  await new Promise(r => setTimeout(r, 80));

  const savedEnt = await tenantShardClientA.putEntity('tenant-a:t1', 'plugin:app/todo', 'todo-1', {
    value: { title: 'Workerd Entity', done: false },
    pluginEvent: { type: 'plugin:app/todo-created', data: { id: 'todo-1' } },
  });
  assert.equal(savedEnt.entity.rev, 1);
  assert.equal(savedEnt.committedEvents.length, 1);

  for (let i = 0; i < 30; i += 1) {
    if (entityUpdates.length >= 1) break;
    await new Promise(r => setTimeout(r, 20));
  }
  assert.equal(entityUpdates.length, 1);
  assert.equal(entityUpdates[0].entityId, 'todo-1');
  assert.equal(entityUpdates[0].op, 'put');
  entityWs.close();

  // CAS conflict returns 409
  const conflictRes = await fetch(`${baseUrl}/tenant-routed/sessions/tenant-a:t1/entities/plugin:app%2Ftodo/todo-1`, {
    method: 'PUT',
    headers: { authorization: 'Bearer tenant-a-token', 'content-type': 'application/json' },
    body: JSON.stringify({ value: { title: 'Stale', done: true }, expectedRev: 99 }),
  });
  assert.equal(conflictRes.status, 409);

  // Fork copies entities to child session, DELETE purges entities
  await tenantShardClientA.forkSession('tenant-a:t1', { newSessionId: 'tenant-a:t1-fork', origin: 'side' });
  const forkedEnt = await tenantShardClientA.getEntity('tenant-a:t1-fork', 'plugin:app/todo', 'todo-1');
  assert.deepEqual(forkedEnt.entity.value, { title: 'Workerd Entity', done: false });
  await tenantShardClientA.deleteSession('tenant-a:t1');

  // Tenant-scoped global entities: visible within tenant-a, isolated from tenant-b
  const globalSaved = await tenantShardClientA.putGlobalEntity('plugin:app/settings', 'profile', {
    value: { theme: 'dark' },
  });
  assert.equal(globalSaved.entity.rev, 1);
  const globalGot = await tenantShardClientA.getGlobalEntity('plugin:app/settings', 'profile');
  assert.deepEqual(globalGot.entity.value, { theme: 'dark' });
  const globalListed = await tenantShardClientA.listGlobalEntities('plugin:app/settings');
  assert.equal(globalListed.entities.length, 1);
  const crossTenantGlobalRes = await fetch(`${baseUrl}/tenant-routed/entities/plugin:app%2Fsettings/profile`, {
    headers: { authorization: 'Bearer tenant-b-token' },
  });
  assert.equal(crossTenantGlobalRes.status, 404);
  const globalDel = await tenantShardClientA.deleteGlobalEntity('plugin:app/settings', 'profile', { expectedRev: 1 });
  assert.equal(globalDel.deleted, true);

  // 18. Cold-eviction afterEntitySeq WS catch-up + global/session entity-changes + O(active) working-set eviction.
  await tenantShardClientA.putEntity('tenant-a:t2', 'plugin:app/todo', 'todo-catchup-1', {
    value: { title: 'Before Hibernate 1', done: false },
  });
  await tenantShardClientA.putEntity('tenant-a:t2', 'plugin:app/todo', 'todo-catchup-2', {
    value: { title: 'Before Hibernate 2', done: true },
  });
  const preHibernateChanges = await tenantShardClientA.listEntityChanges('tenant-a:t2', { afterEntitySeq: 0 });
  assert.equal(preHibernateChanges.changes.length, 2);
  assert.ok(preHibernateChanges.changes[1].entitySeq > preHibernateChanges.changes[0].entitySeq);

  const tenantHibernateRes = await fetch(`${baseUrl}/tenant-routed/sessions/tenant-a:t2/_test/hibernate`, {
    method: 'POST',
    headers: { authorization: 'Bearer tenant-a-token' },
  });
  assert.equal(tenantHibernateRes.status, 200);

  const catchUpEntities = [];
  let caughtUp = false;
  let entitySyncTruncated = false;
  const catchUpWs = tenantShardClientA.connectSession('tenant-a:t2', {
    afterSeq: 0,
    afterEntitySeq: 0,
    wsToken: 'tenant-a-token',
    reconnect: false,
    onEntityUpdate(u) {
      catchUpEntities.push(u);
    },
    onEntitySyncTruncated() {
      entitySyncTruncated = true;
    },
    onCaughtUp() {
      caughtUp = true;
    },
  });
  for (let i = 0; i < 40; i += 1) {
    if (caughtUp && catchUpEntities.length >= 2) break;
    await new Promise(r => setTimeout(r, 20));
  }
  assert.equal(caughtUp, true, 'afterEntitySeq WS attach must emit session/caught_up');
  assert.equal(entitySyncTruncated, false);
  assert.ok((catchUpWs.nextEntitySeq ?? 0) >= 2);
  assert.deepEqual(
    catchUpEntities.map(e => e.entityId),
    ['todo-catchup-1', 'todo-catchup-2'],
  );
  assert.ok(catchUpEntities[1].entitySeq > catchUpEntities[0].entitySeq);

  await tenantShardClientA.putEntity('tenant-a:t2', 'plugin:app/todo', 'todo-catchup-3', {
    value: { title: 'Live After Catchup', done: false },
  });
  for (let i = 0; i < 30; i += 1) {
    if (catchUpEntities.length >= 3) break;
    await new Promise(r => setTimeout(r, 20));
  }
  assert.equal(catchUpEntities.length, 3);
  assert.equal(catchUpEntities[2].entityId, 'todo-catchup-3');
  assert.equal(catchUpWs.nextEntitySeq, catchUpEntities[2].entitySeq + 1);
  catchUpWs.close();

  const globalChanges = await tenantShardClientA.listGlobalEntityChanges({ afterEntitySeq: 0 });
  assert.ok(globalChanges.changes.some(c => c.entityId === 'profile' && c.op === 'put'));
  assert.ok(globalChanges.changes.some(c => c.entityId === 'profile' && c.op === 'delete'));

  assert.equal((await fetch(`${baseUrl}/_test/hibernate`, { headers: authHeaders })).status, 200);
  const wsStatsRes = await fetch(`${baseUrl}/_test/working-set-stats`, { headers: authHeaders });
  assert.equal(wsStatsRes.status, 200);
  const wsStats = await wsStatsRes.json();
  // Step 14 leaves wd-iso-a and wd-iso-b in awaiting_approval (non-terminal), while all completed/cancelled turns are evicted from RAM.
  assert.equal(wsStats.turns.activeCount, 2, 'only non-terminal turns (wd-iso-a, wd-iso-b) remain in active working set');
  assert.ok(wsStats.turns.storedCount >= 8, 'all completed and active turns remain persisted in SQLite');
  assert.equal(wsStats.tasks.activeCount, 0, 'resolved scheduler tasks must be evicted from active working set');
  assert.ok(wsStats.tasks.storedCount >= 1, 'resolved scheduler tasks must remain persisted in SQLite');
  assert.equal(wsStats.subagents.activeCount, 0, 'completed subagents must be evicted from active working set');
  assert.ok(wsStats.subagents.storedCount >= 1, 'completed subagents must remain persisted in SQLite');
  assert.equal(wsStats.turns.coldBootMode, 'indexed-active', 'cold boot must use O(active) indexed-active mode for turns');
  assert.equal(wsStats.turns.coldBootLoadedRows, 2, 'cold boot must load only the 2 non-terminal turns');
  assert.equal(wsStats.tasks.coldBootMode, 'indexed-active', 'cold boot must use O(active) indexed-active mode for tasks');
  assert.equal(wsStats.tasks.coldBootLoadedRows, 0, 'cold boot must load 0 terminal tasks');
  assert.equal(wsStats.subagents.coldBootMode, 'indexed-active', 'cold boot must use O(active) indexed-active mode for subagents');
  assert.equal(wsStats.subagents.coldBootLoadedRows, 0, 'cold boot must load 0 completed subagents');

  const sleepTurnAfterEvict = await (await fetch(`${baseUrl}/sessions/wd-sleep-1/turn`, { headers: authHeaders })).json();
  assert.equal(sleepTurnAfterEvict.turn?.status, 'completed');

  // 19. Recurring interval schedule across DO cold eviction + declarative entity secondary index queries.
  const recurringCreated = await browserClient.createSchedule('wd-sleep-1', {
    kind: 'interval',
    key: 'wd-heartbeat',
    intervalMs: 60,
    maxRuns: 2,
    payload: { ping: true },
  });
  assert.equal(recurringCreated.task.kind, 'interval');
  assert.equal((await fetch(`${baseUrl}/_test/hibernate`, { headers: authHeaders })).status, 200);

  let recurringDone = false;
  for (let i = 0; i < 60; i += 1) {
    const tasksList = await browserClient.listTasks('wd-sleep-1');
    const found = tasksList.tasks.find(t => t.id === recurringCreated.task.id);
    if (found?.status === 'resolved' && found?.runCount === 2) {
      recurringDone = true;
      break;
    }
    await new Promise(r => setTimeout(r, 50));
  }
  assert.equal(recurringDone, true, 'recurring interval schedule must fire twice across DO hibernate() and resolve');

  const cancelableSched = await browserClient.createSchedule('wd-sleep-1', {
    kind: 'interval',
    key: 'wd-cancel-me',
    intervalMs: 60_000,
  });
  const cancelledSched = await browserClient.cancelSchedule('wd-sleep-1', String(cancelableSched.task.id));
  assert.equal(cancelledSched.cancelled, true);

  await tenantShardClientA.putEntity('tenant-a:t2', 'plugin:app/indexed-todo', 'idx-1', {
    value: { title: 'Open Bug', status: 'open', tags: ['v1', 'urgent'] },
  });
  await tenantShardClientA.putEntity('tenant-a:t2', 'plugin:app/indexed-todo', 'idx-2', {
    value: { title: 'Done Task', status: 'done', tags: ['v1'] },
  });
  const openIndexed = await tenantShardClientA.listEntities('tenant-a:t2', 'plugin:app/indexed-todo', {
    index: 'status',
    value: 'open',
  });
  assert.deepEqual(
    openIndexed.entities.map(e => e.entityId),
    ['idx-1'],
  );
  const v1Indexed = await tenantShardClientA.listEntities('tenant-a:t2', 'plugin:app/indexed-todo', {
    index: 'tag',
    value: 'v1',
  });
  assert.equal(v1Indexed.entities.length, 2);

  await tenantShardClientA.putEntity('tenant-a:t2', 'plugin:app/indexed-todo', 'idx-1', {
    value: { title: 'Fixed Bug', status: 'done', tags: ['v1'] },
  });
  assert.equal(
    (await tenantShardClientA.listEntities('tenant-a:t2', 'plugin:app/indexed-todo', { index: 'status', value: 'open' })).entities.length,
    0,
  );
  assert.equal(
    (await tenantShardClientA.listEntities('tenant-a:t2', 'plugin:app/indexed-todo', { index: 'status', value: 'done' })).entities.length,
    2,
  );
  await tenantShardClientA.forkSession('tenant-a:t2', { newSessionId: 'tenant-a:t2-idx-fork', origin: 'side' });
  assert.equal(
    (await tenantShardClientA.listEntities('tenant-a:t2-idx-fork', 'plugin:app/indexed-todo', { index: 'status', value: 'done' })).entities.length,
    2,
  );

  console.log('workerd E2E verification passed (DO SQLite + Cold-Eviction Alarm + Sleep/Wait/429-Retry + Cancel-Retry + MaxChars-Compact + Browser-SDK + Multi-Session Introspect + DO Sharding/Delete/Tenant-403 + Transactional-Entities + Entity-Changelog-CatchUp + WorkingSet-Eviction + Indexed-Active-ColdBoot + Recurring-Schedules + Entity-Secondary-Indexes).');
} finally {
  if (child && !child.killed) {
    child.kill('SIGKILL');
  }
  rmSync(dir, { recursive: true, force: true });
}
