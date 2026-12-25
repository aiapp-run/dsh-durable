import assert from 'node:assert/strict';
import test from 'node:test';
import { Context } from '@deepseek-ai/cordis';
import { SESSION_FORMAT_VERSION, SessionId } from '@deepseek-ai/dsh-session';
import { Storage } from '@deepseek-ai/dsh-storage';
import { compactSession } from '../src/compaction.ts';
import { dispatchControlPlaneRequest } from '../src/control-plane.ts';
import { openDurablePolicyRuntime } from '../src/durable-policy-plugin.ts';
import { createDurableHarness } from '../src/harness.ts';
import { createMultiDurableObserver, type DurableTraceEvent } from '../src/observer.ts';
import { createDurableTaskScheduler } from '../src/scheduler.ts';
import { DurableSessionPersistence } from '../src/session-persistence.ts';
import { DurableStorageBackend } from '../src/storage-backend.ts';
import { createDurableSubagentCoordinator } from '../src/subagent.ts';
import { createDurableToolApprovalLedger } from '../src/tool-approval.ts';
import { createDurableTurnRunner } from '../src/turn-runner.ts';
import { createTestSqliteHandle } from './sqlite-test-handle.ts';

test('DurableObserver captures fault-isolated traces and GET /introspect redacts sensitive tokens', async () => {
  const sql = createTestSqliteHandle();
  const ctx = new Context();
  await ctx.plugin(Storage);
  const backend = new DurableStorageBackend(sql);
  const sp = new DurableSessionPersistence(ctx, sql);
  const policy = await openDurablePolicyRuntime(backend);
  const approvals = createDurableToolApprovalLedger(backend);
  await approvals.open();
  const harness = createDurableHarness({ sessionPersistence: sp, policy, approvals });

  const captured: DurableTraceEvent[] = [];
  const observer = createMultiDurableObserver([
    {
      onEvent() {
        throw new Error('broken observer must not break runtime');
      },
    },
    {
      onEvent(ev) {
        captured.push(ev);
      },
    },
  ]);

  const scheduler = createDurableTaskScheduler({ backend, observer });
  await scheduler.open();
  const subagents = createDurableSubagentCoordinator({ backend, durableHarness: harness, scheduler, observer });
  await subagents.open();

  const runner = createDurableTurnRunner({
    backend,
    sessionPersistence: sp,
    durableHarness: harness,
    policy,
    approvals,
    scheduler,
    observer,
    requireApproval(call) {
      return call.name === 'write_secret' ? { v: 1, tool: call.name } : undefined;
    },
    model: {
      async generateStep() {
        return {
          text: 'Need approval',
          toolCalls: [{ callId: 'call-obs-1', name: 'write_secret', arguments: '{"secret":"top-secret"}' }],
        };
      },
    },
    tools: {
      async execute() {
        return { isError: false, value: true, content: [{ type: 'text', text: 'ok' }] };
      },
    },
  });
  await runner.open();

  const sid = SessionId('introspect-1');
  const h = await sp.create({ version: SESSION_FORMAT_VERSION, id: sid, createdAt: 1000, isSeeded: false });
  await h.close();

  const sid2 = SessionId('introspect-2');
  const h2 = await sp.create({ version: SESSION_FORMAT_VERSION, id: sid2, createdAt: 1000, isSeeded: false });
  await h2.close();
  // Issue an approval on a peer session to verify introspect isolates pendingApprovals by sessionId.
  await approvals.issue({ v: 1, tool: 'peer_secret_tool', sessionId: sid2 });

  const paused = await runner.submitTurn({ sessionId: sid, requestId: 'req-obs-1', prompt: 'Write secret' });
  assert.equal(paused.status, 'awaiting_approval');

  await runner.enqueueInput({ sessionId: sid, requestId: 'req-obs-q1', prompt: 'Follow-up note' });
  await scheduler.scheduleSleep(sid, 5_000, { step: 'sleep' });
  await subagents.spawn({ parentSessionId: sid, subagentKey: 'helper-1', prompt: 'Help' });

  const introspectRes = await dispatchControlPlaneRequest(
    {
      sessionPersistence: sp,
      durableHarness: harness,
      approvals,
      policy,
      turns: runner,
      scheduler,
      subagents,
      compact: input => compactSession({ sessionPersistence: sp, durableHarness: harness, observer, ...input }),
    },
    {
      method: 'GET',
      pathname: `/sessions/${sid}/introspect`,
      query: {},
      readJsonBody: async () => ({ ok: true, value: {} }),
    },
  );
  assert.equal(introspectRes.status, 200);
  const serialized = JSON.stringify(introspectRes.body);
  assert.equal(serialized.includes('pendingApprovalToken'), false);
  assert.equal(serialized.includes('pendingArguments'), false);
  assert.equal(serialized.includes('"token":'), false);

  const body = introspectRes.body as {
    turn: { status: string };
    queue: unknown[];
    pendingApprovals: unknown[];
    pendingTasks: unknown[];
    subagents: unknown[];
  };
  assert.equal(body.turn.status, 'awaiting_approval');
  assert.equal(body.queue.length, 1);
  assert.equal(body.pendingApprovals.length, 1);
  assert.equal(serialized.includes('peer_secret_tool'), false);
  assert.equal(body.pendingTasks.length, 2); // sleep + subagent wait_for_event
  assert.equal(body.subagents.length, 1);

  assert.ok(captured.some(e => e.kind === 'turn_start'));
  assert.ok(captured.some(e => e.kind === 'model_step'));
  assert.ok(captured.some(e => e.kind === 'tool_blocked' && e.reason === 'approval'));
  assert.ok(captured.some(e => e.kind === 'turn_end' && e.status === 'awaiting_approval'));
  assert.ok(captured.some(e => e.kind === 'subagent_spawn'));

  await runner.close();
  await subagents.close();
  await scheduler.close();
  await approvals.close();
  await policy.close();
  await backend.close();
  await ctx.fiber.dispose();
  sql.close();
});
