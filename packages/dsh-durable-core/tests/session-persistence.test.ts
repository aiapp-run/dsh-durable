import assert from 'node:assert/strict';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { Context } from '@deepseek-ai/cordis';
import {
  SESSION_FORMAT_VERSION,
  SessionId,
  SessionSeq,
  ToolCallRecovery,
  type SessionEvent,
  type SessionHeader,
} from '@deepseek-ai/dsh-session';
import {
  SessionAlreadyExistsError,
  SessionAlreadyOwnedError,
  SessionFormatUnsupportedError,
  SessionHandleClosedError,
  SessionPersistenceNotFoundError,
  SessionReadOnlyError,
} from '@deepseek-ai/dsh-session-persistence';
import { DurableSessionPersistence } from '../src/session-persistence.ts';
import { createTestSqliteHandle } from './sqlite-test-handle.ts';

function makeHeader(id: string, overrides: Partial<SessionHeader> = {}): SessionHeader {
  return {
    version: SESSION_FORMAT_VERSION,
    id: SessionId(id),
    createdAt: 1_700_000_000_000,
    isSeeded: false,
    ...overrides,
  };
}

function makeTurnStart(seq: number, turn = 1): SessionEvent {
  return {
    type: 'turn/start',
    seq: SessionSeq(seq),
    time: 1_700_000_000_000 + seq,
    data: { turn },
  };
}

function makeStepStart(seq: number, turn = 1, step = 1): SessionEvent {
  return {
    type: 'step/start',
    seq: SessionSeq(seq),
    time: 1_700_000_000_000 + seq,
    data: { turn, step },
  };
}

function makeAssistantToolCall(seq: number, callId: string, name: string, turn = 1, step = 1): SessionEvent {
  return {
    type: 'assistant/message',
    seq: SessionSeq(seq),
    time: 1_700_000_000_000 + seq,
    data: {
      turn,
      step,
      stream: [],
      message: {
        id: `msg-${seq}` as never,
        role: 'assistant',
        content: [
          {
            type: 'tool-call',
            id: callId as never,
            name,
            arguments: '{}',
          },
        ],
        source: { kind: 'model', provider: 'deepseek', model: 'deepseek-chat' },
      } as never,
    },
    surfaceOp: 'append',
  };
}

test('DurableSessionPersistence: create, single-writer lock, concurrent read, append, flush, and reopen crash recovery', async () => {
  const dir = mkdtempSync(join(tmpdir(), 'dsh-durable-session-'));
  const dbPath = join(dir, 'sessions.sqlite');

  try {
    const ctx1 = new Context();
    const sql1 = createTestSqliteHandle(dbPath);
    const persistence1 = new DurableSessionPersistence(ctx1, sql1);

    const sid = SessionId('sess-crash-1');
    const writeHandle = await persistence1.create(makeHeader('sess-crash-1'));

    // Single-writer ownership prevents a second write open, while read open succeeds.
    await assert.rejects(() => persistence1.open(sid, 'write'), SessionAlreadyOwnedError);
    const readHandle = await persistence1.open(sid, 'read');
    await assert.rejects(() => readHandle.append([makeTurnStart(0)]), SessionReadOnlyError);
    await assert.rejects(() => readHandle.flush(), SessionReadOnlyError);

    await writeHandle.append([
      makeTurnStart(0, 1),
      makeStepStart(1, 1, 1),
      makeAssistantToolCall(2, 'call-billing-1', 'charge_credits', 1, 1),
      {
        type: 'tool/call',
        seq: SessionSeq(3),
        time: 1_700_000_000_003,
        data: { turn: 1, step: 1, callId: 'call-billing-1' as never, name: 'charge_credits', arguments: '{}' },
      },
    ]);
    await persistence1.flush();

    const snapBefore = await persistence1.stat(sid);
    assert.ok(snapBefore);
    assert.equal(snapBefore.eventCount, 4);
    assert.equal(snapBefore.formatStatus, 'current');

    // Simulate process restart / DO wakeup by closing SQLite handle and opening a fresh instance.
    await readHandle.close();
    await assert.rejects(() => readHandle.read(), SessionHandleClosedError);
    await writeHandle.close();
    sql1.close();

    const ctx2 = new Context();
    const sql2 = createTestSqliteHandle(dbPath);
    const persistence2 = new DurableSessionPersistence(ctx2, sql2);

    const list = await persistence2.list();
    assert.equal(list.length, 1);
    assert.equal(list[0]?.header.id, sid);

    const reopened = await persistence2.open(sid, 'write');
    const readBack = await reopened.read(0);
    assert.equal(readBack.eventState, 'detached');
    assert.equal(readBack.events.length, 4);

    // Real integration with @deepseek-ai/dsh-session crash repair:
    const recovery = new ToolCallRecovery({ kind: 'interrupted' });
    for (const ev of readBack.events) recovery.observe(ev);
    const pendingResults = recovery.results();
    assert.equal(pendingResults.length, 1);
    assert.equal(pendingResults[0]?.type, 'tool/result');

    const lastSeq = pendingResults[0]!.seq;
    const closers: SessionEvent[] = [
      ...pendingResults,
      { type: 'step/end', seq: SessionSeq(lastSeq + 1), time: 1_700_000_000_010, data: { turn: 1, step: 1 } },
      { type: 'turn/end', seq: SessionSeq(lastSeq + 2), time: 1_700_000_000_010, data: { turn: 1, reason: { kind: 'interrupted' } } },
    ];

    await reopened.append(closers);
    await reopened.flush();
    const repaired = await reopened.read(0);
    assert.equal(repaired.events.length, 7);

    const verifyClean = new ToolCallRecovery({ kind: 'interrupted' });
    for (const ev of repaired.events) verifyClean.observe(ev);
    assert.deepEqual(verifyClean.results(), []);

    await reopened.close();
    sql2.close();
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test('DurableSessionPersistence: seeded fork, duplicate create, not-found, and unsupported version refusal', async () => {
  const ctx = new Context();
  const sql = createTestSqliteHandle();
  const persistence = new DurableSessionPersistence(ctx, sql);

  await assert.rejects(() => persistence.open(SessionId('missing'), 'read'), SessionPersistenceNotFoundError);
  assert.deepEqual(persistence.capabilities(), { delete: true });

  const parentHandle = await persistence.create(makeHeader('parent-1'));
  await parentHandle.append([makeTurnStart(0, 1), makeStepStart(1, 1, 1)]);
  await parentHandle.close();

  const forked = await persistence.create(makeHeader('fork-1', { isSeeded: true, origin: 'side' }), {
    inheritedEventCount: 2 as never,
    parentSource: {
      sessionId: SessionId('parent-1'),
      endSeq: 2 as never,
      continuation: [],
    },
  });
  assert.equal(forked.inheritedEventCount, 2);
  const readFork = await forked.read();
  assert.equal(readFork.events.length, 2);
  await forked.close();

  const reservation = await persistence.reserveDeletion(SessionId('fork-1'));
  await reservation.delete();
  assert.equal(await persistence.stat(SessionId('fork-1')), undefined);

  const forkedAgain = await persistence.create(makeHeader('fork-1', { isSeeded: true, origin: 'side' }), {
    inheritedEventCount: 2 as never,
    parentSource: {
      sessionId: SessionId('parent-1'),
      endSeq: 2 as never,
      continuation: [],
    },
  });
  await forkedAgain.close();

  await assert.rejects(() => persistence.create(makeHeader('fork-1')), SessionAlreadyExistsError);
  await assert.rejects(
    () => persistence.create(makeHeader('bad-seed', { isSeeded: true })),
    /requires inheritedEventCount/,
  );
  await assert.rejects(
    () =>
      persistence.create(makeHeader('bad-endseq', { isSeeded: true }), {
        inheritedEventCount: 1 as never,
        parentSource: {
          sessionId: SessionId('parent-1'),
          endSeq: 99 as never,
          continuation: [],
        },
      }),
    RangeError,
  );
  await assert.rejects(
    () =>
      persistence.create(makeHeader('bad-inherited-len', { isSeeded: true }), {
        inheritedEventCount: 5 as never,
        parentSource: {
          sessionId: SessionId('parent-1'),
          endSeq: 1 as never,
          continuation: [],
        },
      }),
    RangeError,
  );

  // Inject a future format version row directly in SQLite and verify fail-closed SessionFormatUnsupportedError.
  sql.sql.exec(
    `INSERT INTO dsh_durable_sessions (
      id, version, header_json, inherited_event_count, event_count, size_bytes, revision, created_at, updated_at
    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
    'future-sess',
    SESSION_FORMAT_VERSION + 9,
    JSON.stringify({ version: SESSION_FORMAT_VERSION + 9, id: 'future-sess', createdAt: 1, isSeeded: false }),
    0,
    0,
    10,
    1,
    1,
    1,
  );
  await assert.rejects(() => persistence.open(SessionId('future-sess'), 'read'), SessionFormatUnsupportedError);

  // stat() and list() report migration-required instead of crashing on future-version rows.
  const futureStat = await persistence.stat(SessionId('future-sess'));
  assert.ok(futureStat);
  assert.equal(futureStat.formatStatus, 'migration-required');
  const allSnapshots = await persistence.list();
  assert.equal(allSnapshots.some(s => s.header.id === SessionId('future-sess') && s.formatStatus === 'migration-required'), true);

  // Cordis ctx.fiber.dispose() flushes and releases active write handles automatically.
  const ctxManaged = new Context();
  const managedPersistence = new DurableSessionPersistence(ctxManaged, sql);
  const managedHandle = await managedPersistence.create(makeHeader('ctx-stop-1'));
  await managedHandle.append([makeTurnStart(0, 1)]);
  await ctxManaged.fiber.dispose();

  const ctxNext = new Context();
  const nextPersistence = new DurableSessionPersistence(ctxNext, sql);
  const reopenedAfterStop = await nextPersistence.open(SessionId('ctx-stop-1'), 'write');
  assert.equal((await reopenedAfterStop.read()).events.length, 1);
  await reopenedAfterStop.close();
  sql.close();
});
