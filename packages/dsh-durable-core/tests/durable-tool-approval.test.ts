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
