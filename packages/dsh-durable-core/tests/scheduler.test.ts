import assert from 'node:assert/strict';
import test from 'node:test';
import { SessionId } from '@deepseek-ai/dsh-session';
import { createDurableTaskScheduler, type DurableScheduledTask } from '../src/scheduler.ts';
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
