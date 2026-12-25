import assert from 'node:assert/strict';
import test from 'node:test';
import { DurableStorageBackend } from '../src/storage-backend.ts';
import {
  ToolApprovalError,
  createDurableToolApprovalLedger,
  createToolApprovalLedger,
} from '../src/tool-approval.ts';
import { createTestSqliteHandle } from './sqlite-test-handle.ts';

test('in-memory ToolApprovalLedger enforces single-use redeem and state transitions', async () => {
  const ledger = createToolApprovalLedger();
  const grant = ledger.issue({ v: 1, tool: 'fs_write' });
  ledger.decide(grant.id, grant.token, 'approve');
  const outcome = await ledger.wait(grant.id, grant.token);
  assert.deepEqual(outcome, { status: 'approved' });

  ledger.redeem(grant.id, grant.token);
  assert.throws(
    () => ledger.redeem(grant.id, grant.token),
    (err: unknown) => err instanceof ToolApprovalError && err.reason === 'already-consumed',
  );
  ledger.dispose();
});

test('DurableToolApprovalLedger survives close/reopen hibernation and expires overdue grants', async () => {
  let fakeNow = 1_000_000;
  const sql = createTestSqliteHandle();

  const backend1 = new DurableStorageBackend(sql);
  const ledger1 = createDurableToolApprovalLedger(backend1, { now: () => fakeNow });
  await ledger1.open();

  const grant1 = await ledger1.issue({ v: 1, tool: 'deploy_worker', ttlMs: 60_000 });
  const grant2 = await ledger1.issue({ v: 1, tool: 'short_ttl', ttlMs: 5_000 });
  assert.equal(ledger1.listPending().length, 2);

  await ledger1.close();
  await backend1.close();

  // Advance clock past grant2's TTL, keep grant1 valid, and reopen simulating DO wakeup.
  fakeNow += 10_000;
  const backend2 = new DurableStorageBackend(sql);
  const ledger2 = createDurableToolApprovalLedger(backend2, { now: () => fakeNow });
  await ledger2.open();

  assert.equal(ledger2.get(grant2.id)?.status, 'expired');
  assert.equal(ledger2.listPending().length, 1);

  await ledger2.decide(grant1.id, grant1.token, 'approve');
  await ledger2.redeem(grant1.id, grant1.token);

  await assert.rejects(
    () => ledger2.redeem(grant1.id, grant1.token),
    (err: unknown) => err instanceof ToolApprovalError && err.reason === 'already-consumed',
  );

  // Concurrent redeem() calls on the same approved grant: strictly one succeeds.
  const grant3 = await ledger2.issue({ v: 1, tool: 'concurrent_op' });
  await ledger2.decide(grant3.id, grant3.token, 'approve');
  const [r1, r2] = await Promise.allSettled([
    ledger2.redeem(grant3.id, grant3.token),
    ledger2.redeem(grant3.id, grant3.token),
  ]);
  const fulfilled = [r1, r2].filter(r => r.status === 'fulfilled');
  const rejected = [r1, r2].filter((r): r is PromiseRejectedResult => r.status === 'rejected');
  assert.equal(fulfilled.length, 1);
  assert.equal(rejected.length, 1);
  assert.ok(rejected[0]?.reason instanceof ToolApprovalError && rejected[0].reason.reason === 'already-consumed');

  await ledger2.close();
  await backend2.close();
  sql.close();
});

test('DurableToolApprovalLedger skips corrupt persisted rows on open() and wait() settles cleanly on decide()', async () => {
  const sql = createTestSqliteHandle();
  const backend = new DurableStorageBackend(sql);
  const unit = await backend.kv.open({
    name: 'dsh_durable_tool_approvals',
    version: 1,
    tables: ['approvals'],
    hasGlobal: false,
  });
  await unit.putRecord('approvals', 'corrupt-row-1', {
    id: 'corrupt-row-1',
    token: 'tok-corrupt',
    status: 'pending',
    createdAt: 1000,
    expiresAt: null,
    request: { v: 999, tool: '' },
  });
  await unit.close();

  const ledger = createDurableToolApprovalLedger(backend);
  await ledger.open();
  assert.equal(ledger.get('corrupt-row-1'), undefined);
  assert.equal(ledger.listPending().length, 0);

  const grant = await ledger.issue({ v: 1, tool: 'write_file' });
  const waiting = ledger.wait(grant.id, grant.token);
  const [, outcome] = await Promise.all([
    ledger.decide(grant.id, grant.token, 'approve'),
    waiting,
  ]);
  assert.deepEqual(outcome, { status: 'approved' });

  await ledger.close();
  await backend.close();
  sql.close();
});

test('DurableToolApprovalLedger deduplicates concurrent open() calls cleanly', async () => {
  const sql = createTestSqliteHandle();
  const backend = new DurableStorageBackend(sql);
  const ledger = createDurableToolApprovalLedger(backend);

  await Promise.all([ledger.open(), ledger.open(), ledger.open()]);
  const grant = await ledger.issue({ v: 1, tool: 'concurrent_open_test' });
  assert.equal(grant.status, 'pending');

  await ledger.close();
  await backend.close();
  sql.close();
});
