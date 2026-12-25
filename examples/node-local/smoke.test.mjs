import assert from 'node:assert/strict';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { createDurableControlPlaneClient } from '../../packages/dsh-durable/dist/browser.js';
import { runNodeLocalClientDemo } from './client-demo.mjs';
import { startNodeLocalExample } from './server.mjs';

test('examples/node-local smoke: SSE streaming, approval resume, cancel, tenant 403, and cascade delete', async () => {
  const dir = mkdtempSync(join(tmpdir(), 'dsh-node-local-example-'));
  const dbPath = join(dir, 'durable.sqlite');
  const instance = await startNodeLocalExample({
    filename: dbPath,
    port: 0,
    token: 'demo-secret',
    tenantId: 'demo',
    secondaryToken: 'other-secret',
    secondaryTenantId: 'other',
  });

  try {
    // 1. Run browser client demo helper (create -> SSE -> submitTurn -> deleteSession)
    const demoResult = await runNodeLocalClientDemo(instance.url, 'demo-secret', 'demo:basic-1');
    assert.equal(demoResult.turn.outcome.status, 'completed');
    assert.deepEqual(demoResult.deltas, ['reasoning:thinking ', 'text:Hello from dsh-durable node-local!']);
    assert.deepEqual(demoResult.deleted, { deleted: true, sessionId: 'demo:basic-1' });

    const client = createDurableControlPlaneClient({
      baseUrl: instance.url,
      headers: { authorization: 'Bearer demo-secret' },
    });
    const otherClient = createDurableControlPlaneClient({
      baseUrl: instance.url,
      headers: { authorization: 'Bearer other-secret' },
    });

    // 2. Approval pause -> decide -> resume
    await client.createSession({ id: 'demo:approval-1', createdAt: 100 });
    const paused = await client.submitTurn('demo:approval-1', {
      requestId: 'req-approve-1',
      prompt: 'approve-demo',
    });
    assert.equal(paused.outcome.status, 'awaiting_approval');
    const approvalId = paused.outcome.approvalId;
    const token = instance.getApprovalTokenForTest(approvalId);
    assert.equal(typeof token, 'string');
    await client.decideApproval(approvalId, { token, decision: 'approve' });
    const resumed = await client.resumeTurn('demo:approval-1');
    assert.equal(resumed.outcome.status, 'completed');

    // 3. Cross-tenant 403 isolation
    await assert.rejects(() => otherClient.getSession('demo:approval-1'), /403/);

    // 4. Active turn cancel + cascade delete
    await client.createSession({ id: 'demo:cancel-1', createdAt: 200 });
    const cancelTurnPromise = client.submitTurn('demo:cancel-1', {
      requestId: 'req-cancel-1',
      prompt: 'cancel-demo',
    });
    await new Promise(r => setTimeout(r, 30));
    const cancelled = await client.cancelTurn('demo:cancel-1', { reason: 'example_stop' });
    assert.equal(cancelled.cancelled, true);
    const cancelOutcome = await cancelTurnPromise;
    assert.equal(cancelOutcome.outcome.status, 'cancelled');

    const del = await client.deleteSession('demo:cancel-1');
    assert.deepEqual(del, { deleted: true, sessionId: 'demo:cancel-1' });
    await assert.rejects(() => client.deleteSession('demo:cancel-1'), /404/);
  } finally {
    await instance.close();
    rmSync(dir, { recursive: true, force: true });
  }
});
