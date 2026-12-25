import type { DurableLockHandle } from '@aiapp-dsh/dsh-durable-core/contracts';

export type BrowserStorageLockErrorCode = 'LOCKS_UNAVAILABLE' | 'LOCK_UNAVAILABLE' | 'LOCK_FAILED';

export class BrowserStorageLockError extends Error {
  readonly code: BrowserStorageLockErrorCode;

  constructor(message: string, code: BrowserStorageLockErrorCode, options?: ErrorOptions) {
    super(message, options);
    this.name = 'BrowserStorageLockError';
    this.code = code;
  }
}

export interface BrowserStorageLock extends DurableLockHandle {
  release(): Promise<void>;
}

function requiredLockManager(): LockManager {
  const locks = typeof navigator === 'undefined' ? undefined : navigator.locks;
  if (!locks) {
    throw new BrowserStorageLockError('Web Locks API is required for browser-local storage', 'LOCKS_UNAVAILABLE');
  }
  return locks;
}

/**
 * Acquire one same-origin exclusive writer lock without waiting or falling back.
 */
export async function acquireBrowserStorageLock(
  name: string,
  locks?: LockManager,
): Promise<BrowserStorageLock> {
  if (!name.trim()) {
    throw new BrowserStorageLockError('A non-empty browser storage lock name is required', 'LOCK_FAILED');
  }
  const manager = locks ?? requiredLockManager();
  let releaseHold: (() => void) | undefined;
  let acquisitionSettled = false;
  let resolveAcquired: (lock: Lock | null) => void = () => undefined;
  let rejectAcquired: (error: unknown) => void = () => undefined;
  const acquired = new Promise<Lock | null>((resolve, reject) => {
    resolveAcquired = resolve;
    rejectAcquired = reject;
  });
  const hold = new Promise<void>(resolve => {
    releaseHold = resolve;
  });

  let request: Promise<void>;
  try {
    const lockRequest = manager.request(name, { mode: 'exclusive', ifAvailable: true }, async lock => {
      if (!acquisitionSettled) {
        acquisitionSettled = true;
        resolveAcquired(lock);
      }
      if (lock) await hold;
    });
    request = lockRequest.then(() => undefined);
  } catch (error) {
    releaseHold?.();
    throw new BrowserStorageLockError(`Could not request browser storage lock "${name}"`, 'LOCK_FAILED', { cause: error });
  }
  void request.catch(error => {
    if (!acquisitionSettled) {
      acquisitionSettled = true;
      rejectAcquired(error);
    }
  });

  let lock: Lock | null;
  try {
    lock = await acquired;
  } catch (error) {
    releaseHold?.();
    throw new BrowserStorageLockError(`Could not acquire browser storage lock "${name}"`, 'LOCK_FAILED', { cause: error });
  }
  if (!lock) {
    try {
      await request;
    } catch (error) {
      throw new BrowserStorageLockError(`Browser storage lock request failed for "${name}"`, 'LOCK_FAILED', { cause: error });
    }
    throw new BrowserStorageLockError(
      `Browser-local storage is already open in another tab (lock "${name}")`,
      'LOCK_UNAVAILABLE',
    );
  }

  let released = false;
  return {
    async release() {
      if (!released) {
        released = true;
        releaseHold?.();
      }
      await request;
    },
  };
}
