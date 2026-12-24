import { DatabaseSync } from 'node:sqlite';
import type { DurableSqlHandle, DurableSqlValue } from '../src/contracts.ts';

export interface TestSqliteHandle extends DurableSqlHandle {
  readonly db: DatabaseSync;
  syncCalls: number;
  failNextSync: boolean;
  close(): void;
}

/** Real `node:sqlite` (`DatabaseSync`) wrapper implementing {@link DurableSqlHandle}. */
export function createTestSqliteHandle(filename = ':memory:'): TestSqliteHandle {
  const db = new DatabaseSync(filename);
  let inTx = false;
  const handle: TestSqliteHandle = {
    db,
    syncCalls: 0,
    failNextSync: false,
    sql: {
      exec<T extends Record<string, DurableSqlValue> = Record<string, DurableSqlValue>>(
        query: string,
        ...bindings: unknown[]
      ) {
        const stmt = db.prepare(query);
        const normalized = bindings.map(b => (b === undefined ? null : b)) as Parameters<typeof stmt.all>;
        const rows = stmt.all(...normalized) as T[];
        return {
          toArray: () => rows,
        };
      },
    },
    transactionSync<T>(closure: () => T): T {
      if (inTx) {
        return closure();
      }
      inTx = true;
      db.exec('BEGIN IMMEDIATE');
      try {
        const result = closure();
        db.exec('COMMIT');
        return result;
      } catch (error) {
        db.exec('ROLLBACK');
        throw error;
      } finally {
        inTx = false;
      }
    },
    async sync() {
      handle.syncCalls += 1;
      if (handle.failNextSync) {
        handle.failNextSync = false;
        throw new Error('simulated_sync_failure');
      }
    },
    close() {
      db.close();
    },
  };
  return handle;
}
