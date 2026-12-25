import assert from 'node:assert/strict';
import test from 'node:test';
import { createDshDurableWorkerRouter, validateRouterSessionId } from '../src/worker-router.ts';

test('validateRouterSessionId rejects traversal, slashes, control chars, and oversized IDs', () => {
  assert.equal(validateRouterSessionId('tenant-a:sess-1'), true);
  assert.equal(validateRouterSessionId(''), false);
  assert.equal(validateRouterSessionId('.'), false);
  assert.equal(validateRouterSessionId('..'), false);
  assert.equal(validateRouterSessionId('a/b'), false);
  assert.equal(validateRouterSessionId('a\\b'), false);
  assert.equal(validateRouterSessionId('a\0b'), false);
  assert.equal(validateRouterSessionId('x'.repeat(257)), false);
});

test('createDshDurableWorkerRouter shards by sessionId, enforces tenant 403, and forwards WS upgrades', async () => {
  const seenShards: Array<{ readonly shardKey: string; readonly method: string; readonly pathname: string; readonly upgrade: string | null }> = [];
  const router = createDshDurableWorkerRouter({
    namespace: {
      idFromName(name) {
        return name;
      },
      get(id) {
        return {
          async fetch(req) {
            const u = new URL(req.url);
            seenShards.push({
              shardKey: String(id),
              method: req.method,
              pathname: u.pathname,
              upgrade: req.headers.get('upgrade'),
            });
            return new Response(JSON.stringify({ shard: id, body: req.method === 'POST' ? await req.text() : null }), {
              status: 200,
              headers: { 'content-type': 'application/json' },
            });
          },
        };
      },
    },
    authorize(req) {
      const token = req.headers.get('authorization');
      if (token === 'Bearer token-a') return { ok: true, tenantId: 'tenant-a' };
      if (token === 'Bearer token-b') return { ok: true, tenantId: 'tenant-b' };
      return { ok: false, status: 401, error: 'unauthorized' };
    },
  });

  // Unauthenticated blocked fail-closed
  assert.equal((await router(new Request('https://example.com/health'))).status, 401);
  // Authenticated health returns 200 directly
  assert.equal(
    (await router(new Request('https://example.com/health', { headers: { authorization: 'Bearer token-a' } }))).status,
    200,
  );
  // Path traversal & encoded slash rejected with 400
  assert.equal(
    (await router(new Request('https://example.com/sessions/%2e%2e', { headers: { authorization: 'Bearer token-a' } }))).status,
    400,
  );
  assert.equal(
    (await router(new Request('https://example.com/sessions/a%2fb', { headers: { authorization: 'Bearer token-a' } }))).status,
    400,
  );
  // Cross-tenant rejected with 403 before DO dispatch
  assert.equal(
    (await router(new Request('https://example.com/sessions/tenant-b:s1/turns', { method: 'POST', headers: { authorization: 'Bearer token-a' } }))).status,
    403,
  );

  // POST /sessions shards by body.id
  const createRes = await router(
    new Request('https://example.com/sessions', {
      method: 'POST',
      headers: { authorization: 'Bearer token-a', 'content-type': 'application/json' },
      body: JSON.stringify({ id: 'tenant-a:s1', createdAt: 100 }),
    }),
  );
  assert.equal(createRes.status, 200);
  const createBody = (await createRes.json()) as { shard: string };
  assert.equal(createBody.shard, 'tenant-a:session:tenant-a:s1');

  // WS upgrade forwards to exact same shard
  const wsRes = await router(
    new Request('https://example.com/sessions/tenant-a:s1/ws?afterSeq=0', {
      headers: { authorization: 'Bearer token-a', upgrade: 'websocket' },
    }),
  );
  assert.equal(wsRes.status, 200);
  assert.equal(seenShards.at(-1)?.shardKey, 'tenant-a:session:tenant-a:s1');
  assert.equal(seenShards.at(-1)?.upgrade, 'websocket');
});

test('createDshDurableWorkerRouter supports tenant and workspace shardStrategy', async () => {
  const mkRouter = (shardStrategy: 'tenant' | 'workspace') =>
    createDshDurableWorkerRouter({
      shardStrategy,
      namespace: {
        idFromName: name => name,
        get: id => ({
          async fetch() {
            return new Response(JSON.stringify({ shard: id }), {
              status: 200,
              headers: { 'content-type': 'application/json' },
            });
          },
        }),
      },
      authorize(req) {
        const token = req.headers.get('authorization');
        if (token === 'Bearer token-a') return { ok: true, tenantId: 'tenant-a' };
        return { ok: false, status: 401, error: 'unauthorized' };
      },
    });

  const tenantRouter = mkRouter('tenant');
  const t1 = (await (
    await tenantRouter(new Request('https://example.com/sessions/tenant-a:s1', { headers: { authorization: 'Bearer token-a' } }))
  ).json()) as { shard: string };
  const t2 = (await (
    await tenantRouter(new Request('https://example.com/sessions/tenant-a:s2', { headers: { authorization: 'Bearer token-a' } }))
  ).json()) as { shard: string };
  assert.equal(t1.shard, 'tenant:tenant-a');
  assert.equal(t2.shard, 'tenant:tenant-a');

  // tenant shardStrategy fails closed when neither tenantId nor defaultShardKey is present, or when tenantId is malformed
  const strictTenantRouter = createDshDurableWorkerRouter({
    shardStrategy: 'tenant',
    namespace: {
      idFromName: name => name,
      get: () => ({
        async fetch() {
          return new Response('{}', { status: 200 });
        },
      }),
    },
    authorize(req) {
      const token = req.headers.get('authorization');
      if (token === 'Bearer no-tenant') return { ok: true };
      if (token === 'Bearer bad-tenant') return { ok: true, tenantId: '../evil' };
      return { ok: false, status: 401, error: 'unauthorized' };
    },
  });
  assert.equal(
    (await strictTenantRouter(new Request('https://example.com/sessions/s1', { headers: { authorization: 'Bearer no-tenant' } }))).status,
    400,
  );
  assert.equal(
    (await strictTenantRouter(new Request('https://example.com/entities/plugin:app%2Ftodo', { headers: { authorization: 'Bearer bad-tenant' } }))).status,
    400,
  );

  const wsRouter = mkRouter('workspace');
  assert.equal(
    (await wsRouter(new Request('https://example.com/sessions/tenant-a:s1', { headers: { authorization: 'Bearer token-a' } }))).status,
    400,
  );
  const w1 = (await (
    await wsRouter(
      new Request('https://example.com/sessions/tenant-a:s1', {
        headers: { authorization: 'Bearer token-a', 'x-dsh-workspace-id': 'ws-99' },
      }),
    )
  ).json()) as { shard: string };
  assert.equal(w1.shard, 'workspace:tenant-a:ws-99');
});
