import assert from 'node:assert/strict';
import test from 'node:test';
import { Context } from '@deepseek-ai/cordis';
import { SESSION_FORMAT_VERSION, SessionId } from '@deepseek-ai/dsh-session';
import { validateStoredEvents } from '@deepseek-ai/dsh-session-persistence';
import { openDurablePolicyRuntime } from '../src/durable-policy-plugin.ts';
import {
  EntityRevisionConflictError,
  EntityValidationError,
  createDurableEntityStore,
  defineDurableEntity,
} from '../src/entities.ts';
import { dispatchControlPlaneRequest } from '../src/control-plane.ts';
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

  const forkChangesBeforeReFork = entityStore.listChanges({ scope: 'session', sessionId: forkId, afterEntitySeq: 0 }).changes.length;
  const reForkCopied = await entityStore.forkSessionEntities(sid, forkId);
  assert.equal(reForkCopied, 0);
  const forkChangesAfterReFork = entityStore.listChanges({ scope: 'session', sessionId: forkId, afterEntitySeq: 0 }).changes.length;
  assert.equal(forkChangesAfterReFork, forkChangesBeforeReFork);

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

  // 6. DurableTurnRunner tool applyEntities commits entity + plugin:* + tool/result atomically,
  //    delivers each event exactly once, and does not poison toolReplay on rollback
  const seenTurnEvents: Array<{ readonly seq: number; readonly type: string }> = [];
  const unsubTurnEvents = harness.events.subscribeAll((_sessionId, evs) => {
    for (const ev of evs) {
      seenTurnEvents.push({ seq: ev.seq, type: ev.type });
    }
  });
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
            tx.appendPluginEvent('plugin:app/todo-completed', { id: 't1', rev: cur.rev + 1 });
          },
        };
      },
    },
  });
  await turnRunner.open();
  const out = await turnRunner.submitTurn({ sessionId: sid, requestId: 'req-ent-turn-1', prompt: 'finish todo' });
  unsubTurnEvents();
  assert.equal(out.status, 'completed');
  assert.equal(entityStore.get(TodoEntity, 't1', sid)?.value.done, true);
  assert.equal(entityStore.get(TodoEntity, 't1', sid)?.rev, 2);
  // Ensure contiguous seq delivery without duplicate tool/result or plugin:* events
  const pluginEventsInStream = seenTurnEvents.filter(e => e.type === 'plugin:app/todo-completed');
  const toolResultsInStream = seenTurnEvents.filter(e => e.type === 'tool/result');
  assert.equal(pluginEventsInStream.length, 1);
  assert.equal(toolResultsInStream.length, 1);
  assert.equal(toolResultsInStream[0]!.seq, pluginEventsInStream[0]!.seq + 1);
  await turnRunner.close();

  // 6b. Rollback in applyEntities does NOT poison toolReplay and leaves entity + session untouched
  const rollbackRunner = createDurableTurnRunner({
    backend,
    sessionPersistence,
    durableHarness: harness,
    policy,
    approvals,
    entityStore,
    model: {
      async generateStep() {
        return {
          text: 'Will fail entity CAS',
          toolCalls: [{ callId: 'c-ent-rollback', name: 'fail_cas', arguments: '{}' }],
        };
      },
    },
    tools: {
      async execute() {
        return {
          isError: false,
          value: { ok: true },
          content: [{ type: 'text', text: 'should rollback' }],
          applyEntities(tx) {
            tx.put(TodoEntity, 't1', { title: 'Bad', done: false }, { expectedRev: 999 });
          },
        };
      },
    },
  });
  await rollbackRunner.open();
  await assert.rejects(
    () =>
      rollbackRunner.submitTurn({
        sessionId: sid,
        requestId: 'req-ent-turn-rollback',
        prompt: 'trigger cas error',
      }),
    EntityRevisionConflictError,
  );
  const replayEvalAfterRollback = await policy.toolReplay.prepareExecution('c-ent-rollback', 'fail_cas');
  assert.equal(replayEvalAfterRollback.action, 'block');
  assert.equal(entityStore.get(TodoEntity, 't1', sid)?.rev, 2);
  await rollbackRunner.close();

  // 6c. *Raw methods reject mismatched registered scope
  assert.throws(() => entityStore.getRaw({ scope: 'global', entityType: 'plugin:app/todo', entityId: 't1' }), EntityValidationError);
  assert.throws(() => entityStore.listRaw({ scope: 'global', entityType: 'plugin:app/todo' }), EntityValidationError);
  await assert.rejects(
    () => entityStore.deleteRaw({ scope: 'global', entityType: 'plugin:app/todo', entityId: 't1' }),
    EntityValidationError,
  );

  // 6d. Control-plane: DELETE while write handle open -> 409 session_busy; global /entities/:type/:id tenant isolation
  const busyHandle = await sessionPersistence.open(sid, 'write');
  const busyDel = await dispatchControlPlaneRequest(
    { sessionPersistence, durableHarness: harness, entities: entityStore },
    {
      method: 'DELETE',
      pathname: `/sessions/${sid}/entities/plugin:app%2Ftodo/t1`,
      query: {},
      readJsonBody: async () => ({ ok: true, value: {} }),
    },
  );
  assert.equal(busyDel.status, 409);
  assert.equal(Reflect.get(busyDel.body as object, 'error'), 'session_busy');
  const busySessionDel = await dispatchControlPlaneRequest(
    { sessionPersistence, durableHarness: harness, entities: entityStore },
    {
      method: 'DELETE',
      pathname: `/sessions/${sid}`,
      query: {},
      readJsonBody: async () => ({ ok: true, value: {} }),
    },
  );
  assert.equal(busySessionDel.status, 409);
  assert.equal(Reflect.get(busySessionDel.body as object, 'error'), 'session_busy');
  await busyHandle.close();
  assert.notEqual(await sessionPersistence.stat(sid), undefined);
  assert.notEqual(entityStore.get(TodoEntity, 't1', sid), undefined);

  const putTenantA = await dispatchControlPlaneRequest(
    { sessionPersistence, durableHarness: harness, entities: entityStore },
    {
      method: 'PUT',
      pathname: '/entities/plugin:app%2Fcounter/shared-key',
      query: {},
      auth: { tenantId: 'tenant-a' },
      readJsonBody: async () => ({ ok: true, value: { value: 42 } }),
    },
  );
  assert.equal(putTenantA.status, 200);
  const getTenantB = await dispatchControlPlaneRequest(
    { sessionPersistence, durableHarness: harness, entities: entityStore },
    {
      method: 'GET',
      pathname: '/entities/plugin:app%2Fcounter/shared-key',
      query: {},
      auth: { tenantId: 'tenant-b' },
      readJsonBody: async () => ({ ok: true, value: {} }),
    },
  );
  assert.equal(getTenantB.status, 404);
  const sessionOnlyAuthGlobal = await dispatchControlPlaneRequest(
    { sessionPersistence, durableHarness: harness, entities: entityStore },
    {
      method: 'GET',
      pathname: '/entities/plugin:app%2Fcounter/shared-key',
      query: {},
      auth: { allowedSessionIds: [sid] },
      readJsonBody: async () => ({ ok: true, value: {} }),
    },
  );
  assert.equal(sessionOnlyAuthGlobal.status, 403);

  // 7. purgeSession removes session-scoped entities & changelog while keeping global entities intact
  const prePurgeChanges = entityStore.listChanges({ scope: 'session', sessionId: sid, afterEntitySeq: 0 });
  assert.ok(prePurgeChanges.changes.length >= 2);
  assert.equal(prePurgeChanges.truncated, false);
  const purged = await entityStore.purgeSession(sid);
  assert.equal(purged, 3);
  assert.equal(entityStore.get(TodoEntity, 't1', sid), undefined);
  assert.equal(entityStore.get(GlobalCounterEntity, 'g1')?.value, 1);
  const postPurgeChanges = entityStore.listChanges({ scope: 'session', sessionId: sid, afterEntitySeq: 0 });
  assert.equal(postPurgeChanges.changes.length, 0);

  // 8. Control-plane /sessions/:id/entity-changes & /entity-changes + changelog pruning truncation signal
  const forkChangesRes = await dispatchControlPlaneRequest(
    { sessionPersistence, durableHarness: harness, entities: entityStore },
    {
      method: 'GET',
      pathname: `/sessions/${forkId}/entity-changes`,
      query: { afterEntitySeq: '0' },
      readJsonBody: async () => ({ ok: true, value: {} }),
    },
  );
  assert.equal(forkChangesRes.status, 200);
  const forkPage = forkChangesRes.body as { changes: Array<{ entityId: string }>; hasMore: boolean };
  assert.equal(forkPage.changes.some(c => c.entityId === 't1'), true);

  const globalTenantAChanges = await dispatchControlPlaneRequest(
    { sessionPersistence, durableHarness: harness, entities: entityStore },
    {
      method: 'GET',
      pathname: '/entity-changes',
      query: { afterEntitySeq: '0' },
      auth: { tenantId: 'tenant-a' },
      readJsonBody: async () => ({ ok: true, value: {} }),
    },
  );
  assert.equal(globalTenantAChanges.status, 200);
  assert.equal((globalTenantAChanges.body as { changes: unknown[] }).changes.length, 1);

  const cappedStore = createDurableEntityStore({
    storage: sql,
    maxChangelogEntries: 2,
  });
  await cappedStore.commit({ tenantId: 'capped' }, tx => {
    tx.put(GlobalCounterEntity, 'k1', 1);
    tx.put(GlobalCounterEntity, 'k2', 2);
    tx.put(GlobalCounterEntity, 'k3', 3);
  });
  const truncatedPage = cappedStore.listChanges({ scope: 'global', tenantId: 'capped', afterEntitySeq: 0 });
  assert.equal(truncatedPage.truncated, true);
  assert.equal(truncatedPage.changes.length, 2);

  // 9. purgeSession syncs storage even when all entities were previously deleted and only changelog rows remain
  const syncSql = createTestSqliteHandle();
  let syncCalls = 0;
  const wrappedSql = {
    sql: syncSql.sql,
    transactionSync: syncSql.transactionSync.bind(syncSql),
    async sync() {
      syncCalls += 1;
      await syncSql.sync();
    },
  };
  const syncCtx = new Context();
  const syncPersistence = new DurableSessionPersistence(syncCtx, wrappedSql);
  const syncStore = createDurableEntityStore({ storage: wrappedSql });
  const purgeSid = SessionId('purge-changelog-only');
  const ph = await syncPersistence.create({
    version: SESSION_FORMAT_VERSION,
    id: purgeSid,
    createdAt: 500,
    isSeeded: false,
  });
  await ph.close();
  await syncStore.putRaw({
    scope: 'session',
    sessionId: purgeSid,
    entityType: 'plugin:app/todo',
    entityId: 'gone',
    value: { done: false },
  });
  await syncStore.deleteRaw({
    scope: 'session',
    sessionId: purgeSid,
    entityType: 'plugin:app/todo',
    entityId: 'gone',
  });
  const syncsBeforePurge = syncCalls;
  const deletedEntities = await syncStore.purgeSession(purgeSid);
  assert.equal(deletedEntities, 0);
  assert.equal(syncCalls, syncsBeforePurge + 1);
  assert.equal(syncStore.listChanges({ scope: 'session', sessionId: purgeSid, afterEntitySeq: 0 }).changes.length, 0);
  await syncCtx.fiber.dispose();
  syncSql.close();

  // 10. Declarative secondary indexes: queryByIndex (tx & store), index updates, delete, fork, purge, and control-plane query
  const IndexedTodo = defineDurableEntity<{ readonly title: string; readonly status: 'open' | 'done'; readonly tags: readonly string[] }>({
    type: 'plugin:app/indexed-todo',
    version: 1,
    scope: 'session',
    parse(raw) {
      if (typeof raw !== 'object' || raw === null) throw new Error('bad todo');
      const r = raw as { title: string; status: 'open' | 'done'; tags: readonly string[] };
      return r;
    },
    indexes: {
      status: v => v.status,
      tag: v => v.tags,
    },
  });
  const IndexedGlobal = defineDurableEntity<{ readonly active: boolean }>({
    type: 'plugin:app/indexed-global',
    version: 1,
    scope: 'global',
    parse: raw => raw as { active: boolean },
    indexes: { active: v => v.active },
  });
  entityStore.register(IndexedTodo);
  entityStore.register(IndexedGlobal);

  const idxSid = SessionId('idx-s1');
  await (await sessionPersistence.create({ version: SESSION_FORMAT_VERSION, id: idxSid, createdAt: 900, isSeeded: false })).close();
  await entityStore.commit({ sessionId: idxSid }, tx => {
    tx.put(IndexedTodo, 'i1', { title: 'A', status: 'open', tags: ['urgent', 'backend'] });
    tx.put(IndexedTodo, 'i2', { title: 'B', status: 'done', tags: ['backend'] });
    const openInTx = tx.queryByIndex(IndexedTodo, 'status', 'open');
    assert.deepEqual(openInTx.map(e => e.entityId), ['i1']);
  });
  assert.deepEqual(
    entityStore.queryByIndex(IndexedTodo, 'tag', 'backend', { sessionId: idxSid }).map(e => e.entityId).sort(),
    ['i1', 'i2'],
  );

  // Updating entity removes stale index value & inserts new one
  await entityStore.commit({ sessionId: idxSid }, tx => {
    tx.put(IndexedTodo, 'i1', { title: 'A', status: 'done', tags: ['backend'] });
  });
  assert.equal(entityStore.queryByIndex(IndexedTodo, 'status', 'open', { sessionId: idxSid }).length, 0);
  assert.equal(entityStore.queryByIndex(IndexedTodo, 'status', 'done', { sessionId: idxSid }).length, 2);

  // Fork builds indexes on child session
  const idxFork = SessionId('idx-s1-fork');
  const forkedIdx = await harness.forkSession({ sourceSessionId: idxSid, newSessionId: idxFork, origin: 'side' });
  await forkedIdx.handle.close();
  assert.equal(entityStore.queryByIndex(IndexedTodo, 'status', 'done', { sessionId: idxFork }).length, 2);

  // Control-plane ?index=...&value=... on session & global scopes + 400 on partial query
  const cpIdxRes = await dispatchControlPlaneRequest(
    { sessionPersistence, durableHarness: harness, entities: entityStore },
    {
      method: 'GET',
      pathname: `/sessions/${idxSid}/entities/plugin:app%2Findexed-todo`,
      query: { index: 'status', value: 'done' },
      readJsonBody: async () => ({ ok: true, value: {} }),
    },
  );
  assert.equal(cpIdxRes.status, 200);
  assert.equal((cpIdxRes.body as { entities: unknown[] }).entities.length, 2);

  const cpHalfIdxRes = await dispatchControlPlaneRequest(
    { sessionPersistence, durableHarness: harness, entities: entityStore },
    {
      method: 'GET',
      pathname: `/sessions/${idxSid}/entities/plugin:app%2Findexed-todo`,
      query: { index: 'status' },
      readJsonBody: async () => ({ ok: true, value: {} }),
    },
  );
  assert.equal(cpHalfIdxRes.status, 400);

  await entityStore.commit({ tenantId: 'idx-tenant' }, tx => {
    tx.put(IndexedGlobal, 'g-idx-1', { active: true });
  });
  const cpGlobalIdx = await dispatchControlPlaneRequest(
    { sessionPersistence, durableHarness: harness, entities: entityStore },
    {
      method: 'GET',
      pathname: '/entities/plugin:app%2Findexed-global',
      query: { index: 'active', value: 'true' },
      auth: { tenantId: 'idx-tenant' },
      readJsonBody: async () => ({ ok: true, value: {} }),
    },
  );
  assert.equal(cpGlobalIdx.status, 200);
  assert.equal((cpGlobalIdx.body as { entities: Array<{ entityId: string }> }).entities[0]!.entityId, 'g-idx-1');

  // Unknown index fails closed; >64 index values fail closed; invalid def.parse returns HTTP 400; delete/purge removes index rows
  const badParseRes = await dispatchControlPlaneRequest(
    { sessionPersistence, durableHarness: harness, entities: entityStore },
    {
      method: 'PUT',
      pathname: `/sessions/${idxSid}/entities/plugin:app%2Findexed-todo/bad-1`,
      query: {},
      readJsonBody: async () => ({ ok: true, value: { value: null } }),
    },
  );
  assert.equal(badParseRes.status, 400);

  // Corrupt stored payload triggers EntityValidationError on decodeEntityRow instead of raw Error
  sql.sql.exec(
    `INSERT INTO dsh_durable_entities (scope_key, entity_type, entity_id, version, rev, payload_json, created_at, updated_at)
     VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
    `session:${idxSid}`,
    'plugin:app/indexed-todo',
    'corrupt-row',
    1,
    1,
    'null',
    50,
    50,
  );
  assert.throws(() => entityStore.get(IndexedTodo, 'corrupt-row', idxSid), EntityValidationError);

  assert.throws(() => entityStore.queryByIndex(IndexedTodo, 'unknown', 'x', { sessionId: idxSid }), EntityValidationError);
  await assert.rejects(
    () =>
      entityStore.commit({ sessionId: idxSid }, tx => {
        tx.put(IndexedTodo, 'too-many', {
          title: 'Too many tags',
          status: 'open',
          tags: Array.from({ length: 65 }, (_, i) => `t-${i}`),
        });
      }),
    EntityValidationError,
  );
  await entityStore.commit({ sessionId: idxSid }, tx => {
    tx.delete(IndexedTodo, 'i1');
  });
  assert.equal(entityStore.queryByIndex(IndexedTodo, 'status', 'done', { sessionId: idxSid }).length, 1);
  await entityStore.purgeSession(idxSid);
  assert.equal(entityStore.queryByIndex(IndexedTodo, 'status', 'done', { sessionId: idxSid }).length, 0);

  await rollbackRunner.close();
  await approvals.close();
  await policy.close();
  await backend.close();
});

test('forkSessionEntities preserves secondary indexes even when entity definition is unregistered', async () => {
  const sql = createTestSqliteHandle();
  const persistence = new DurableSessionPersistence(new Context(), sql);
  const store = createDurableEntityStore({ storage: sql });

  const UnregisteredIndexedTask = defineDurableEntity({
    type: 'plugin:app/unregistered-indexed',
    version: 1,
    scope: 'session',
    indexes: {
      status: v => v.status,
      tag: v => v.tags,
    },
    parse: (raw: unknown) => {
      if (typeof raw !== 'object' || raw === null || Array.isArray(raw)) {
        throw new TypeError('Expected object');
      }
      const title = Reflect.get(raw, 'title');
      const status = Reflect.get(raw, 'status');
      const tags = Reflect.get(raw, 'tags');
      if (typeof title !== 'string' || typeof status !== 'string' || !Array.isArray(tags)) {
        throw new TypeError('Invalid shape');
      }
      return { title, status, tags: tags.filter((t): t is string => typeof t === 'string') };
    },
  });

  const srcSession = SessionId('fork-src');
  const dstSession = SessionId('fork-dst');
  await (
    await persistence.create({
      version: SESSION_FORMAT_VERSION,
      id: srcSession,
      createdAt: 100,
      isSeeded: false,
    })
  ).close();
  await (
    await persistence.create({
      version: SESSION_FORMAT_VERSION,
      id: dstSession,
      createdAt: 100,
      isSeeded: false,
    })
  ).close();

  await store.commit({ sessionId: srcSession }, tx => {
    tx.put(UnregisteredIndexedTask, 't-1', {
      title: 'Carry over index',
      status: 'open',
      tags: ['urgent', 'ops'],
    });
  });

  const copied = await store.forkSessionEntities(srcSession, dstSession);
  assert.equal(copied, 1);

  const byStatus = store.queryByIndex(UnregisteredIndexedTask, 'status', 'open', { sessionId: dstSession });
  assert.equal(byStatus.length, 1);
  assert.equal(byStatus[0]!.entityId, 't-1');
  assert.equal(byStatus[0]!.value.title, 'Carry over index');

  const byTag = store.queryByIndex(UnregisteredIndexedTask, 'tag', 'ops', { sessionId: dstSession });
  assert.equal(byTag.length, 1);
  assert.equal(byTag[0]!.entityId, 't-1');
});
