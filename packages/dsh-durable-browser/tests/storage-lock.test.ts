import assert from 'node:assert/strict';
import test from 'node:test';
import { BrowserStorageLockError, acquireBrowserStorageLock } from '../src/storage-lock.ts';

test('acquireBrowserStorageLock acquires exclusive lock, rejects contention, and releases cleanly', async () => {
  const held = new Set<string>();
  const fakeManager = {
    async request(
      name: string,
      _options: LockOptions,
      callback: (lock: Lock | null) => Promise<void>,
    ): Promise<void> {
      if (held.has(name)) {
        await callback(null);
        return;
      }
      held.add(name);
      try {
        await callback({ name, mode: 'exclusive' });
      } finally {
        held.delete(name);
      }
    },
  } as unknown as LockManager;

  const lock = await acquireBrowserStorageLock('dsh-test-lock', fakeManager);
  await assert.rejects(
    () => acquireBrowserStorageLock('dsh-test-lock', fakeManager),
    (err: unknown) => err instanceof BrowserStorageLockError && err.code === 'LOCK_UNAVAILABLE',
  );
  await lock.release();

  const reacquired = await acquireBrowserStorageLock('dsh-test-lock', fakeManager);
  await reacquired.release();
});
