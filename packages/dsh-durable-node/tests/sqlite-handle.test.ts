import assert from 'node:assert/strict';
import test from 'node:test';
import { createNodeSqliteHandle, createNodeSqliteKvHandle } from '../src/sqlite-handle.ts';

test('NodeSqliteHandle nested transactionSync rolls back inner savepoint without losing outer transaction', () => {
  const sql = createNodeSqliteHandle();
  sql.sql.exec('CREATE TABLE items (id TEXT PRIMARY KEY)');

  sql.transactionSync(() => {
    sql.sql.exec('INSERT INTO items (id) VALUES (?)', 'outer-1');
    assert.throws(() => {
      sql.transactionSync(() => {
        sql.sql.exec('INSERT INTO items (id) VALUES (?)', 'inner-rollback');
        throw new Error('inner boom');
      });
    }, /inner boom/);
    sql.sql.exec('INSERT INTO items (id) VALUES (?)', 'outer-2');
  });

  const rows = sql.sql.exec<{ id: string }>('SELECT id FROM items ORDER BY id ASC').toArray();
  assert.deepEqual(
    rows.map(r => r.id),
    ['outer-1', 'outer-2'],
  );
  sql.close();
});

test('NodeSqliteKvHandle.list({ prefix }) preserves ASCII, CJK, 4-byte emoji, and U+FFFF keys accurately', async () => {
  const sql = createNodeSqliteHandle();
  const kv = createNodeSqliteKvHandle(sql);

  await kv.put('k:ascii', 1);
  await kv.put('k:中文', 2);
  await kv.put('k:🚀', 3);
  await kv.put('k:\uffff', 4);
  await kv.put('l:outside', 5);

  const listed = await kv.list<number>({ prefix: 'k:' });
  assert.deepEqual(
    [...listed.entries()],
    [
      ['k:ascii', 1],
      ['k:中文', 2],
      ['k:\uffff', 4],
      ['k:🚀', 3],
    ],
  );

  // Prefix ending in U+FFFF still works via lower-bound fallback.
  await kv.put('z\uffff:a', 10);
  await kv.put('z\uffff:b', 11);
  const edgeListed = await kv.list<number>({ prefix: 'z\uffff:' });
  assert.deepEqual(
    [...edgeListed.entries()],
    [
      ['z\uffff:a', 10],
      ['z\uffff:b', 11],
    ],
  );

  sql.close();
});
