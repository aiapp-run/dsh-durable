import assert from 'node:assert/strict';
import { execFileSync, spawn } from 'node:child_process';
import { existsSync, mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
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
if (!existsSync(cloudflareDist)) {
  throw new Error(`Missing built cloudflare entrypoint: ${cloudflareDist} (run pnpm build first)`);
}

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
import { createDshDurableObjectController } from ${JSON.stringify(cloudflareDist)};

const TEST_TOKEN = 'workerd-test-token';

export class TestDurableObject extends DurableObject {
  private readonly controller: ReturnType<typeof createDshDurableObjectController>;
  private readonly capturedTokens = new Map<string, string>();

  constructor(ctx: DurableObjectState, env: Record<string, unknown>) {
    super(ctx, env);
    this.controller = createDshDurableObjectController({
      state: ctx,
      storage: ctx.storage,
      authorize(request) {
        const url = new URL(request.url);
        const header = request.headers.get('authorization');
        const qsToken = url.searchParams.get('token');
        if (header === 'Bearer ' + TEST_TOKEN || qsToken === TEST_TOKEN) {
          return { ok: true };
        }
        return { ok: false, status: 401, error: 'unauthorized' };
      },
      turns: {
        requireApproval: call =>
          call.name === 'delete_temp' ? { v: 1, tool: call.name } : undefined,
        model: {
          async generateStep({ step }) {
            if (step === 1) {
              return {
                text: 'Deleting temporary item',
                toolCalls: [{ callId: 'wd-call-del-1', name: 'delete_temp', arguments: '{"id":"t1"}' }],
              };
            }
            return { text: 'Temporary item deleted cleanly.' };
          },
        },
        tools: {
          async execute() {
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

  alarm(): Promise<void> {
    return this.controller.alarm();
  }
}

export default {
  fetch(request: Request, env: { DO: DurableObjectNamespace }) {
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

  // 3. Open live WebSocket and capture streamed events.
  const wsFrames = [];
  const ws = new WebSocket(`ws://127.0.0.1:${port}/sessions/wd-turn-1/ws?afterSeq=0&token=workerd-test-token`);
  await new Promise((resolveWs, rejectWs) => {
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
  });
  ws.addEventListener('message', ev => {
    wsFrames.push(JSON.parse(String(ev.data)));
  });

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

  console.log('workerd E2E verification passed (DO SQLite + Hibernatable WS + Turn approval/resume + Reconcile).');
} finally {
  if (child && !child.killed) {
    child.kill('SIGKILL');
  }
  rmSync(dir, { recursive: true, force: true });
}
