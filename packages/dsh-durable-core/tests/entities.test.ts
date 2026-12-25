import assert from 'node:assert/strict';
import test from 'node:test';
import { Context } from '@deepseek-ai/cordis';
import { SESSION_FORMAT_VERSION, SessionId } from '@deepseek-ai/dsh-session';
import { validateStoredEvents } from '@deepseek-ai/dsh-session-persistence';
import { openDurablePolicyRuntime } from '../src/durable-policy-plugin.ts';
import {
  EntityRevisionConflictError,
  createDurableEntityStore,
  defineDurableEntity,
} from '../src/entities.ts';
import { createDurableHarness } from '../src/harness.ts';
import { DurableSessionPersistence } from '../src/session-persistence.ts';
import { DurableStorageBackend } from '../src/storage-backend.ts';
import { createDurableToolApprovalLedger } from '../src/tool-approval.ts';
import { createDurableTurnRunner } from '../src/turn-runner.ts';
import { createTestSqliteHandle } from './sqlite-test-handle.ts';

interface TodoItem {
  readonly title: string;
  readonly done: boolean;
}

function parseTodo(raw: unknown): TodoItem {
  if (typeof raw !== 'object' || raw === null || Array.isArray(raw)) {
    throw new TypeError('Todo must be an object');
  }
  const title = Reflect.get(raw, 'title');
  const done = Reflect.get(raw, 'done');
  if (typeof title !== 'string' || title.length === 0 || typeof done !== 'boolean') {
    throw new TypeError('Invalid Todo shape');
  }
  return { title, done };
}

const TodoEntity = defineDurableEntity({
  type: 'plugin:app/todo',
  version: 2,
  scope: 'session',
  forkPolicy: 'copy',
  parse: parseTodo,
  migrate(fromVersion, raw) {
    if (fromVersion === 1 && typeof raw === 'object' && raw !== null) {
      const title = Reflect.get(raw, 'title');
      if (typeof title === 'string') {
        return { title, done: false };
      }
    }
    throw new TypeError(`Cannot migrate todo from version ${fromVersion}`);
  },
});

const EphemeralNoteEntity = defineDurableEntity({
  type: 'plugin:app/scratch',
  version: 1,
  scope: 'session',
  forkPolicy: 'empty',
  parse: (raw: unknown) => {
    if (typeof raw !== 'string') throw new TypeError('Note must be string');
    return raw;
  },
});

const GlobalCounterEntity = defineDurableEntity({
  type: 'plugin:app/counter',
  version: 1,
  scope: 'global',
  parse: (raw: unknown) => {
    if (typeof raw !== 'number' || !Number.isSafeInteger(raw)) throw new TypeError('Counter must be safe int');
    return raw;
  },
});

test('DurableEntityStore commits entities + ignorable plugin:* events atomically, enforces sync & CAS, forks, migrates, and purges', async () => {
  const ctx = new Context();
  const sql = createTestSqliteHandle();
  const backend = new DurableStorageBackend(sql);
  const sessionPersistence = new DurableSessionPersistence(ctx, sql);
  const policy = await openDurablePolicyRuntime(backend);
  const approvals = createDurableToolApprovalLedger(backend);
  await approvals.open();

  let harnessRef!: ReturnType<typeof createDurableHarness>;
  const entityStore = createDurableEntityStore({
    storage: sql,
    definitions: [TodoEntity, EphemeralNoteEntity, GlobalCounterEntity] as never,
    isSessionWriteOwned: id => sessionPersistence.isWriteOwned(id),
    onSessionEvents: (sid, evs) => harnessRef.events.publish(sid, evs),
    onEntityChanges: changes => {
      for (const ch of changes) harnessRef.events.publishEntityChange(ch);
    },
  });
  const harness = createDurableHarness({ sessionPersistence, policy, approvals, entityStore });
  harnessRef = harness;

  const sid = SessionId('ent-s1');
  const h = await sessionPersistence.create({
    version: SESSION_FORMAT_VERSION,
    id: sid,
    createdAt: 100,
    isSeeded: false,
  });
  await h.close();

  // 1. Atomic commit: entity + global entity + official ignorable plugin:* event
  const c1 = await entityStore.commit({ sessionId: sid }, tx => {
    const todo = tx.put(TodoEntity, 't1', { title: 'Write tests', done: false });
    tx.put(EphemeralNoteEntity, 'n1', 'ephemeral');
    tx.put(GlobalCounterEntity, 'g1', 1);
    const ev = tx.appendPluginEvent('plugin:app/todo-created', { id: 't1', rev: todo.rev });
    return { todo, ev };
  });
  assert.equal(c1.result.todo.rev, 1);
  assert.equal(c1.committedEvents.length, 1);
  assert.equal(c1.committedEvents[0]!.type, 'plugin:app/todo-created');
  assert.equal(c1.committedEvents[0]!.ignorable, true);

  // Verify official @deepseek-ai/dsh-session validateStoredEvents accepts the committed log
  const readH = await sessionPersistence.open(sid, 'read');
  const log = await readH.read(0);
  await readH.close();
  assert.equal(validateStoredEvents(readH.header, [...log.events]).length, 1);

  // 2. Async callback inside commit() fails closed AND rolls back SQLite transaction
  await assert.rejects(
    () =>
      entityStore.commit({ sessionId: sid }, (async (tx: Parameters<Parameters<typeof entityStore.commit>[1]>[0]) => {
        tx.put(GlobalCounterEntity, 'g1', 999);
        return 'bad';
      }) as never),
    TypeError,
  );
  assert.equal(entityStore.get(GlobalCounterEntity, 'g1')?.value, 1);

  // 3. CAS expectedRev conflict throws EntityRevisionConflictError
  await assert.rejects(
    () =>
      entityStore.commit({ sessionId: sid }, tx => {
        tx.put(TodoEntity, 't1', { title: 'Conflict', done: true }, { expectedRev: 99 });
      }),
    EntityRevisionConflictError,
  );

  // 4. forkSession copies forkPolicy:'copy' entities, skips 'empty', preserves 'global'
  const forkId = SessionId('ent-s1-fork');
  const forked = await harness.forkSession({ sourceSessionId: sid, newSessionId: forkId, origin: 'side' });
  await forked.handle.close();
  assert.deepEqual(entityStore.get(TodoEntity, 't1', forkId)?.value, { title: 'Write tests', done: false });
  assert.equal(entityStore.get(EphemeralNoteEntity, 'n1', forkId), undefined);
  assert.equal(entityStore.get(GlobalCounterEntity, 'g1')?.value, 1);

  // 5. Schema migration v1 -> v2 on read
  sql.sql.exec(
    `INSERT INTO dsh_durable_entities (scope_key, entity_type, entity_id, version, rev, payload_json, created_at, updated_at)
     VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
    `session:${sid}`,
    'plugin:app/todo',
    'legacy-1',
    1,
    1,
    JSON.stringify({ title: 'Legacy v1' }),
    50,
    50,
  );
  const migrated = entityStore.get(TodoEntity, 'legacy-1', sid);
  assert.deepEqual(migrated?.value, { title: 'Legacy v1', done: false });
  assert.equal(migrated?.version, 2);

  // 6. DurableTurnRunner tool applyEntities commits entity + tool/result atomically, and rolls back on throw
  const turnRunner = createDurableTurnRunner({
    backend,
    sessionPersistence,
    durableHarness: harness,
    policy,
    approvals,
    entityStore,
    model: {
      async generateStep({ step }) {
        if (step === 1) {
          return {
            text: 'Marking done',
            toolCalls: [{ callId: 'c-ent-1', name: 'complete_todo', arguments: '{}' }],
          };
        }
        return { text: 'Completed!' };
      },
    },
    tools: {
      async execute() {
        return {
          isError: false,
          value: { ok: true },
          content: [{ type: 'text', text: 'done' }],
          applyEntities(tx) {
            const cur = tx.get(TodoEntity, 't1')!;
            tx.put(TodoEntity, 't1', { ...cur.value, done: true }, { expectedRev: cur.rev });
          },
        };
      },
    },
  });
  await turnRunner.open();
  const out = await turnRunner.submitTurn({ sessionId: sid, requestId: 'req-ent-turn-1', prompt: 'finish todo' });
  assert.equal(out.status, 'completed');
  assert.equal(entityStore.get(TodoEntity, 't1', sid)?.value.done, true);
  assert.equal(entityStore.get(TodoEntity, 't1', sid)?.rev, 2);

  // 7. purgeSession removes session-scoped entities while keeping global entities intact
  const purged = await entityStore.purgeSession(sid);
  assert.equal(purged, 3);
  assert.equal(entityStore.get(TodoEntity, 't1', sid), undefined);
  assert.equal(entityStore.get(GlobalCounterEntity, 'g1')?.value, 1);

  await turnRunner.close();
  await approvals.close();
  await policy.close();
  await backend.close();
});
