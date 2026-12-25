import assert from 'node:assert/strict';
import test from 'node:test';
import { Context } from '@deepseek-ai/cordis';
import { SESSION_FORMAT_VERSION, SessionId, SessionSeq, type SessionEvent } from '@deepseek-ai/dsh-session';
import { Storage } from '@deepseek-ai/dsh-storage';
import { compactSession, computeActiveSurfaceSeqs } from '../src/compaction.ts';
import { openDurablePolicyRuntime } from '../src/durable-policy-plugin.ts';
import { createDurableHarness } from '../src/harness.ts';
import type { DurableTraceEvent } from '../src/observer.ts';
import { DurableSessionPersistence } from '../src/session-persistence.ts';
import { DurableStorageBackend } from '../src/storage-backend.ts';
import { createDurableToolApprovalLedger } from '../src/tool-approval.ts';
import { createTestSqliteHandle } from './sqlite-test-handle.ts';

function makeUserEvent(seq: number, text: string): SessionEvent<'user/message'> {
  return {
    type: 'user/message',
    seq: SessionSeq(seq),
    time: 1000 + seq,
    surfaceOp: 'append',
    data: {
      id: `u-${seq}` as never,
      role: 'user',
      content: [{ type: 'text', text }],
      source: { kind: 'user' },
    },
  };
}

function makeAssistantEvent(seq: number, turn: number, text: string): SessionEvent<'assistant/message'> {
  return {
    type: 'assistant/message',
    seq: SessionSeq(seq),
    time: 1000 + seq,
    surfaceOp: 'append',
    data: {
      turn,
      step: 1,
      stream: [],
      message: {
        id: `a-${seq}` as never,
        role: 'assistant',
        content: [{ type: 'text', text }],
        source: { kind: 'model', provider: 'test', model: 'test-1' },
      },
    },
  };
}

test('compactSession creates valid replace surfaceOp events, preserves recent & system nodes, and supports chained compaction', async () => {
  const sql = createTestSqliteHandle();
  const ctx = new Context();
  await ctx.plugin(Storage);
  const backend = new DurableStorageBackend(sql);
  const sp = new DurableSessionPersistence(ctx, sql);
  const policy = await openDurablePolicyRuntime(backend);
  const approvals = createDurableToolApprovalLedger(backend);
  await approvals.open();
  const harness = createDurableHarness({ sessionPersistence: sp, policy, approvals });

  const sid = SessionId('compaction-1');
  const h = await sp.create({ version: SESSION_FORMAT_VERSION, id: sid, createdAt: 1000, isSeeded: false });
  await h.append([
    {
      type: 'system/message',
      seq: SessionSeq(0),
      time: 1000,
      surfaceOp: 'append',
      data: {
        turn: 1,
        step: 1,
        message: {
          id: 'sys-0' as never,
          role: 'system',
          content: [{ type: 'text', text: 'You are helpful.' }],
          source: { kind: 'system-prompt' },
        },
      },
    },
    { type: 'turn/start', seq: SessionSeq(1), time: 1001, data: { turn: 1 } },
    makeUserEvent(2, 'Turn 1 user'),
    makeAssistantEvent(3, 1, 'Turn 1 assistant'),
    { type: 'turn/end', seq: SessionSeq(4), time: 1004, data: { turn: 1, reason: { kind: 'completed' } } },
    { type: 'turn/start', seq: SessionSeq(5), time: 1005, data: { turn: 2 } },
    makeUserEvent(6, 'Turn 2 user'),
    makeAssistantEvent(7, 2, 'Turn 2 assistant'),
    { type: 'turn/end', seq: SessionSeq(8), time: 1008, data: { turn: 2, reason: { kind: 'completed' } } },
  ]);
  await h.flush();
  await h.close();

  const trace: DurableTraceEvent[] = [];
  const observer = {
    onEvent(ev: DurableTraceEvent) {
      trace.push(ev);
    },
  };

  // Compact keeping the most recent 2 surface messages (seqs 6 and 7).
  const first = await compactSession({
    sessionPersistence: sp,
    durableHarness: harness,
    sessionId: sid,
    keepRecent: 2,
    observer,
    summarize(shadowed) {
      return `Summary of ${shadowed.length} earlier messages`;
    },
  });
  assert.equal(first.startSeq, 2);
  assert.equal(first.endSeq, 3);
  assert.deepEqual(first.shadowedSeqs, [2, 3]);
  assert.equal(first.replacementSeq, 9);

  // Verify readback passes upstream validateStoredEvents inside DurableSessionPersistence.
  const read1 = await sp.open(sid, 'read');
  const events1 = (await read1.read(0)).events;
  await read1.close();
  assert.deepEqual(computeActiveSurfaceSeqs(events1), [0, 9, 6, 7]);

  // Append one more turn and do a second (chained) compaction covering [9, 6].
  const h2 = await sp.open(sid, 'write');
  await h2.append([
    { type: 'turn/start', seq: SessionSeq(10), time: 1010, data: { turn: 3 } },
    makeUserEvent(11, 'Turn 3 user'),
    makeAssistantEvent(12, 3, 'Turn 3 assistant'),
    { type: 'turn/end', seq: SessionSeq(13), time: 1013, data: { turn: 3, reason: { kind: 'completed' } } },
  ]);
  await h2.flush();
  await h2.close();

  const second = await compactSession({
    sessionPersistence: sp,
    durableHarness: harness,
    sessionId: sid,
    keepRecent: 2,
    summary: 'Chained summary of turns 1 and 2',
    observer,
  });
  assert.equal(second.startSeq, 9);
  assert.equal(second.endSeq, 7);
  assert.deepEqual(second.shadowedSeqs, [9, 6, 7]);
  assert.equal(second.replacementSeq, 14);

  const read2 = await sp.open(sid, 'read');
  const events2 = (await read2.read(0)).events;
  await read2.close();
  assert.deepEqual(computeActiveSurfaceSeqs(events2), [0, 14, 11, 12]);
  assert.equal(trace.filter(e => e.kind === 'compaction').length, 2);

  await approvals.close();
  await policy.close();
  await backend.close();
  await ctx.fiber.dispose();
  sql.close();
});
