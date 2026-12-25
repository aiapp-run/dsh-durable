import assert from 'node:assert/strict';
import test from 'node:test';
import { Context } from '@deepseek-ai/cordis';
import { SESSION_FORMAT_VERSION, SessionId } from '@deepseek-ai/dsh-session';
import { dispatchControlPlaneRequest } from '../src/control-plane.ts';
import {
  computeNextCronTime,
  createDurableTaskScheduler,
  parseCronExpression,
  type DurableScheduledTask,
} from '../src/scheduler.ts';
import { DurableSessionPersistence } from '../src/session-persistence.ts';
import { DurableStorageBackend } from '../src/storage-backend.ts';
import { createTestSqliteHandle } from './sqlite-test-handle.ts';

test('DurableTaskScheduler persists sleep, resume_turn, and waitForEvent across cold eviction and re-arms host alarm', async () => {
  let fakeNow = 10_000;
  const sql = createTestSqliteHandle();
  const alarmCalls: Array<number | 'delete'> = [];
  const alarmHandle = {
    async setAlarm(time: number | Date) {
      alarmCalls.push(typeof time === 'number' ? time : time.getTime());
    },
    async deleteAlarm() {
      alarmCalls.push('delete');
    },
  };

  const sid = SessionId('sched-s1');
  let waitTaskId = '';

  // Boot scheduler #1, schedule tasks, then close (simulating DO cold eviction).
  {
    const backend1 = new DurableStorageBackend(sql);
    const sched1 = createDurableTaskScheduler({
      backend: backend1,
      alarm: alarmHandle,
      now: () => fakeNow,
    });
    await sched1.open();

    await sched1.scheduleResumeTurn(sid, 100);
    // Deduplicates pending resume_turn for same session, keeping earliest wakeAt.
    await sched1.scheduleResumeTurn(sid, 500);
    assert.equal(sched1.listPending(sid).length, 1);

    await sched1.scheduleSleep(sid, 50, { step: 'wake' });
    const waitTask = await sched1.waitForEvent(sid, 'webhook:paid', { timeoutMs: 200 });
    waitTaskId = waitTask.id;

    // Earliest alarm should be sleep at 10_050.
    assert.equal(alarmCalls[alarmCalls.length - 1], 10_050);

    await sched1.close();
    await backend1.close();
  }

  // Boot brand-new scheduler #2 on same SQLite DB (cold restart).
  const firedTasks: DurableScheduledTask[] = [];
  const backend2 = new DurableStorageBackend(sql);
  const sched2 = createDurableTaskScheduler({
    backend: backend2,
    alarm: alarmHandle,
    now: () => fakeNow,
    onTaskDue(task) {
      firedTasks.push(task);
    },
  });
  await sched2.open();

  // Advance to 10_060 -> sleep fires, host alarm re-armed to 10_100 (resume_turn).
  fakeNow = 10_060;
  const due1 = await sched2.processDueTasks();
  assert.equal(due1.length, 1);
  assert.equal(due1[0]?.kind, 'sleep');
  assert.equal(alarmCalls[alarmCalls.length - 1], 10_100);

  // Signal wait_for_event before timeout -> resolves with payload and keeps resume_turn alarm.
  const signalled = await sched2.signalEvent(sid, 'webhook:paid', { txId: 'tx-99' });
  assert.equal(signalled.length, 1);
  assert.equal(sched2.getTask(waitTaskId)?.status, 'resolved');
  assert.deepEqual(sched2.getTask(waitTaskId)?.payload, { txId: 'tx-99' });

  // Advance to 10_120 -> resume_turn fires, no pending tasks remain -> deleteAlarm called.
  fakeNow = 10_120;
  const due2 = await sched2.processDueTasks();
  assert.equal(due2.length, 1);
  assert.equal(due2[0]?.kind, 'resume_turn');
  assert.equal(alarmCalls[alarmCalls.length - 1], 'delete');

  // Verify wait_for_event timeout transition when not signalled.
  const timeoutWait = await sched2.waitForEvent(sid, 'external:never', { timeoutMs: 25 });
  fakeNow += 30;
  const due3 = await sched2.processDueTasks();
  assert.equal(due3.length, 1);
  assert.equal(sched2.getTask(timeoutWait.id)?.status, 'timed_out');

  // Verify early processDueTasks() with 0 due tasks still re-arms host alarm for pending timed tasks.
  const futureTask = await sched2.scheduleSleep(sid, 200);
  const countBeforeEarly = alarmCalls.length;
  const dueEarly = await sched2.processDueTasks();
  assert.equal(dueEarly.length, 0);
  assert.equal(alarmCalls[alarmCalls.length - 1], futureTask.wakeAt);
  assert.ok(alarmCalls.length > countBeforeEarly);

  await sched2.close();
  await backend2.close();
  sql.close();
});

test('DurableTaskScheduler GC prunes terminal tasks by retentionMs and maxHistoryRecords without touching pending tasks', async () => {
  let fakeNow = 50_000;
  const sql = createTestSqliteHandle();
  const backend = new DurableStorageBackend(sql);
  const scheduler = createDurableTaskScheduler({
    backend,
    retentionMs: 1_000,
    maxHistoryRecords: 1,
    now: () => fakeNow,
  });
  await scheduler.open();

  const sid = SessionId('sched-gc-1');
  const t1 = await scheduler.scheduleSleep(sid, 10);
  const t2 = await scheduler.scheduleSleep(sid, 20);
  const t3 = await scheduler.scheduleSleep(sid, 30);
  const pendingKeep = await scheduler.scheduleSleep(sid, 5_000);

  fakeNow += 50;
  await scheduler.processDueTasks();
  // Freshly fired tasks stay readable for immediate post-wake getTask() inspection until pruneHistory() runs.
  assert.equal(scheduler.getTask(t1.id)?.status, 'resolved');
  assert.equal(scheduler.getTask(t2.id)?.status, 'resolved');
  assert.equal(scheduler.getTask(t3.id)?.status, 'resolved');

  // maxHistoryRecords=1 retains only the newest terminal task alongside the pending task.
  const prunedExcess = await scheduler.pruneHistory();
  assert.equal(prunedExcess, 2);
  assert.equal(scheduler.listTasks(sid).length, 2);
  assert.equal(scheduler.getTask(pendingKeep.id)?.status, 'pending');
  const remainingTerminal = scheduler.listTasks(sid).filter(t => t.status !== 'pending');
  assert.equal(remainingTerminal.length, 1);
  assert.ok([t1.id, t2.id, t3.id].includes(remainingTerminal[0]!.id));

  // Advance past retentionMs -> remaining terminal task is pruned, pending task stays!
  fakeNow += 2_000;
  const pruned = await scheduler.pruneHistory();
  assert.equal(pruned, 1);
  assert.equal(scheduler.listTasks(sid).length, 1);
  assert.equal(scheduler.getTask(pendingKeep.id)?.status, 'pending');

  await scheduler.close();
  await backend.close();
  sql.close();
});

test('parseCronExpression and computeNextCronTime handle UTC schedules, leap years, POSIX dom/dow, and reject invalid input', () => {
  const every5 = parseCronExpression('*/5 * * * *');
  assert.deepEqual(every5.minutes, [0, 5, 10, 15, 20, 25, 30, 35, 40, 45, 50, 55]);
  assert.equal(every5.domWildcard, true);
  assert.equal(every5.dowWildcard, true);

  const base = Date.UTC(2026, 0, 1, 0, 1, 30); // 2026-01-01T00:01:30Z
  assert.equal(computeNextCronTime(every5, base), Date.UTC(2026, 0, 1, 0, 5, 0));

  // Weekday 7 normalizes to 0 (Sunday): 2026-01-04 is Sunday.
  const sunday = parseCronExpression('30 9 * * 7');
  assert.deepEqual(sunday.daysOfWeek, [0]);
  assert.equal(computeNextCronTime(sunday, Date.UTC(2026, 0, 2, 10, 0, 0)), Date.UTC(2026, 0, 4, 9, 30, 0));

  // POSIX union when both dom and dow are restricted: 15th OR Monday (2026-01-05 is Monday).
  const domOrDow = computeNextCronTime('0 12 15 * 1', Date.UTC(2026, 0, 4, 0, 0, 0));
  assert.equal(domOrDow, Date.UTC(2026, 0, 5, 12, 0, 0));

  // Leap year Feb 29 advances cleanly to 2028-02-29.
  const leap = computeNextCronTime('0 0 29 2 *', Date.UTC(2026, 0, 1, 0, 0, 0));
  assert.equal(leap, Date.UTC(2028, 1, 29, 0, 0, 0));

  assert.throws(() => parseCronExpression(''), RangeError);
  assert.throws(() => parseCronExpression('* * * *'), RangeError);
  assert.throws(() => parseCronExpression('60 * * * *'), RangeError);
  assert.throws(() => parseCronExpression('10-5 * * * *'), RangeError);
  assert.throws(() => parseCronExpression('*/0 * * * *'), RangeError);
  assert.throws(() => parseCronExpression('1,'.repeat(200) + '1 * * * *'), RangeError);
  assert.throws(() => computeNextCronTime('0 0 31 2 *', base), RangeError);
});

test('DurableTaskScheduler executes interval and cron recurring tasks across cold boot, enforces maxRuns/skip policy, and exposes control-plane schedules', async () => {
  let fakeNow = Date.UTC(2026, 0, 1, 0, 0, 10);
  const sql = createTestSqliteHandle();
  const ctx = new Context();
  const persistence = new DurableSessionPersistence(ctx, sql);
  const harness = {
    forkSession: async () => {
      throw new Error('unused');
    },
    recoverSession: async () => {
      throw new Error('unused');
    },
  };
  const sidA = SessionId('rec-a');
  const sidB = SessionId('rec-b');
  await (await persistence.create({ version: SESSION_FORMAT_VERSION, id: sidA, createdAt: 1, isSeeded: false })).close();
  await (await persistence.create({ version: SESSION_FORMAT_VERSION, id: sidB, createdAt: 2, isSeeded: false })).close();

  const firedLog: Array<{ id: string; kind: string; runCount?: number }> = [];
  const backend1 = new DurableStorageBackend(sql);
  const sch1 = createDurableTaskScheduler({
    backend: backend1,
    now: () => fakeNow,
    onTaskDue(task) {
      firedLog.push({ id: task.id, kind: task.kind, runCount: task.runCount });
    },
  });
  await sch1.open();

  const intTask = await sch1.scheduleInterval(sidA, {
    key: 'poll',
    intervalMs: 1_000,
    maxRuns: 2,
    catchUpPolicy: 'skip',
    payload: { job: 'sync' },
  });
  const intUpdated = await sch1.scheduleInterval(sidA, {
    key: 'poll',
    intervalMs: 1_000,
    maxRuns: 2,
    catchUpPolicy: 'skip',
    payload: { job: 'sync-v2' },
  });
  assert.equal(intUpdated.id, intTask.id);

  const cronTask = await sch1.scheduleCron(sidA, {
    key: 'five-min',
    cron: '*/5 * * * *',
    payload: { report: true },
  });
  assert.equal(cronTask.wakeAt, Date.UTC(2026, 0, 1, 0, 5, 0));

  await sch1.close();
  await backend1.close();

  // Cold boot #2: indexed-active loads both recurring tasks.
  const backend2 = new DurableStorageBackend(sql);
  const sch2 = createDurableTaskScheduler({
    backend: backend2,
    now: () => fakeNow,
    onTaskDue(task) {
      firedLog.push({ id: task.id, kind: task.kind, runCount: task.runCount });
    },
  });
  await sch2.open();
  assert.equal(sch2.getWorkingSetStats().coldBootMode, 'indexed-active');
  assert.equal(sch2.getWorkingSetStats().coldBootLoadedRows, 2);

  // Jump 50 seconds ahead (skip catch-up: fires once, schedules next at fakeNow + 1000).
  fakeNow += 50_000;
  const due1 = await sch2.processDueTasks();
  assert.equal(due1.length, 1);
  assert.equal(due1[0]!.id, intTask.id);
  assert.equal(due1[0]!.status, 'pending');
  assert.equal(due1[0]!.runCount, 1);
  assert.equal(due1[0]!.wakeAt, fakeNow + 1_000);

  // Second run hits maxRuns=2 -> transitions to resolved and evicts from active working set.
  fakeNow += 1_000;
  const due2 = await sch2.processDueTasks();
  assert.equal(due2.length, 1);
  assert.equal(due2[0]!.status, 'resolved');
  assert.equal(due2[0]!.runCount, 2);
  assert.equal(sch2.getWorkingSetStats().activeCount, 1); // Only cronTask remains active.

  // Advance to 00:05:00 -> cronTask fires and advances to 00:10:00.
  fakeNow = Date.UTC(2026, 0, 1, 0, 5, 0);
  const dueCron = await sch2.processDueTasks();
  assert.equal(dueCron.length, 1);
  assert.equal(dueCron[0]!.id, cronTask.id);
  assert.equal(dueCron[0]!.status, 'pending');
  assert.equal(dueCron[0]!.wakeAt, Date.UTC(2026, 0, 1, 0, 10, 0));

  // Control-plane POST/DELETE /sessions/:id/schedules + cross-session 404 isolation
  const cpCreate = await dispatchControlPlaneRequest(
    { sessionPersistence: persistence, durableHarness: harness, scheduler: sch2 },
    {
      method: 'POST',
      pathname: `/sessions/${sidA}/schedules`,
      query: {},
      readJsonBody: async () => ({ ok: true, value: { kind: 'interval', key: 'cp-job', intervalMs: 5000 } }),
    },
  );
  assert.equal(cpCreate.status, 201);
  const cpTaskId = (cpCreate.body as { task: { id: string } }).task.id;

  const crossDelete = await dispatchControlPlaneRequest(
    { sessionPersistence: persistence, durableHarness: harness, scheduler: sch2 },
    {
      method: 'DELETE',
      pathname: `/sessions/${sidB}/schedules/${cpTaskId}`,
      query: {},
      readJsonBody: async () => ({ ok: true, value: {} }),
    },
  );
  assert.equal(crossDelete.status, 404);

  const okDelete = await dispatchControlPlaneRequest(
    { sessionPersistence: persistence, durableHarness: harness, scheduler: sch2 },
    {
      method: 'DELETE',
      pathname: `/sessions/${sidA}/schedules/${cpTaskId}`,
      query: {},
      readJsonBody: async () => ({ ok: true, value: {} }),
    },
  );
  assert.equal(okDelete.status, 200);
  assert.equal((okDelete.body as { cancelled: boolean }).cancelled, true);

  // Updating an existing schedule with maxRuns <= current runCount rejects fail-closed
  const recurringKeep = await sch2.scheduleInterval(sidA, { key: 'keep', intervalMs: 1_000, maxRuns: 5 });
  fakeNow += 1_000;
  await sch2.processDueTasks();
  await assert.rejects(
    () => sch2.scheduleInterval(sidA, { key: 'keep', intervalMs: 1_000, maxRuns: 1 }),
    RangeError,
  );
  await sch2.cancelTask(recurringKeep.id);

  // Control-plane GET /sessions/:id/schedules lists recurring tasks only, and DELETE refuses non-recurring sleep tasks with 404
  const sleepTask = await sch2.scheduleSleep(sidA, 5_000);
  const listSchedulesRes = await dispatchControlPlaneRequest(
    { sessionPersistence: persistence, durableHarness: harness, scheduler: sch2 },
    {
      method: 'GET',
      pathname: `/sessions/${sidA}/schedules`,
      query: {},
      readJsonBody: async () => ({ ok: true, value: {} }),
    },
  );
  assert.equal(listSchedulesRes.status, 200);
  const listedSchedules = (listSchedulesRes.body as { schedules: Array<{ id: string; kind: string }> }).schedules;
  assert.ok(listedSchedules.every(s => s.kind === 'interval' || s.kind === 'cron'));
  assert.equal(listedSchedules.some(s => s.id === sleepTask.id), false);

  const sleepDeleteRes = await dispatchControlPlaneRequest(
    { sessionPersistence: persistence, durableHarness: harness, scheduler: sch2 },
    {
      method: 'DELETE',
      pathname: `/sessions/${sidA}/schedules/${sleepTask.id}`,
      query: {},
      readJsonBody: async () => ({ ok: true, value: {} }),
    },
  );
  assert.equal(sleepDeleteRes.status, 404);
  await sch2.cancelTask(sleepTask.id);

  await sch2.close();
  await backend2.close();
  await ctx.fiber.dispose();
  sql.close();
});

test('processDueTasks auto-cancels unschedulable cron task and clears host alarm via deleteAlarm', async () => {
  const sql = createTestSqliteHandle();
  const backend = new DurableStorageBackend(sql);
  const unitName = 'dsh_durable_scheduler';
  const alarmOps: Array<number | 'delete'> = [];
  sql.sql.exec('INSERT INTO dsh_storage_units(name, version, global_value) VALUES(?, 1, NULL)', unitName);
  sql.sql.exec(
    'INSERT INTO dsh_storage_records(unit, tab, key, value) VALUES(?, ?, ?, ?)',
    unitName,
    'tasks',
    'bad-cron-1',
    JSON.stringify({
      id: 'bad-cron-1',
      kind: 'cron',
      sessionId: 's-bad-cron',
      status: 'pending',
      wakeAt: 1000,
      cron: '0 0 31 2 *',
      runCount: 0,
      createdAt: 500,
      updatedAt: 500,
    }),
  );

  const scheduler = createDurableTaskScheduler({
    backend,
    unitName,
    now: () => 2000,
    alarm: {
      async setAlarm(time) {
        alarmOps.push(typeof time === 'number' ? time : time.getTime());
      },
      async deleteAlarm() {
        alarmOps.push('delete');
      },
    },
  });
  await scheduler.open();
  const fired = await scheduler.processDueTasks();
  assert.equal(fired.length, 0);
  assert.equal(scheduler.getTask('bad-cron-1')?.status, 'cancelled');
  assert.deepEqual(alarmOps, ['delete']);

  await scheduler.close();
  await backend.close();
  sql.close();
});

test('scheduler guards wakeAt safe-integer overflow and computes 29 Feb across century non-leap year', async () => {
  const sql = createTestSqliteHandle();
  const backend = new DurableStorageBackend(sql);
  const scheduler = createDurableTaskScheduler({ backend });
  await scheduler.open();
  const sid = SessionId('sched-bounds');

  await assert.rejects(() => scheduler.scheduleSleep(sid, Number.MAX_SAFE_INTEGER), RangeError);
  await assert.rejects(() => scheduler.scheduleInterval(sid, { intervalMs: Number.MAX_SAFE_INTEGER }), RangeError);

  const nextLeap = computeNextCronTime('0 0 29 2 *', Date.UTC(2096, 1, 29, 0, 0, 0));
  assert.equal(nextLeap, Date.UTC(2104, 1, 29, 0, 0, 0));

  await scheduler.close();
  await backend.close();
  sql.close();
});
