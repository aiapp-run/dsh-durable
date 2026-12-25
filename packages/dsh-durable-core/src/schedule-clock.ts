import type { DurableAlarmHandle } from './contracts.ts';

/** Single-alarm wakeup clock bridged onto a host {@link DurableAlarmHandle}. */
export class DurableScheduleClock {
  private current?: { wake: () => void };
  private readonly pending = new Set<Promise<void>>();
  private failure: unknown;
  private readonly storage: DurableAlarmHandle;
  private readonly keepAlive: (work: Promise<void>) => void;

  constructor(storage: DurableAlarmHandle, keepAlive: (work: Promise<void>) => void) {
    this.storage = storage;
    this.keepAlive = keepAlive;
  }

  private track(work: Promise<void>): void {
    this.pending.add(work);
    this.keepAlive(work.catch(error => { this.failure = error; }).finally(() => { this.pending.delete(work); }));
  }

  readonly createTimer = (wake: () => void, delayMs: number): (() => void) => {
    const now = Date.now();
    if (!Number.isFinite(delayMs) || delayMs < 0 || now + delayMs > Number.MAX_SAFE_INTEGER) {
      throw new RangeError('Schedule delayMs must be a non-negative finite number within safe integer range');
    }
    const current = { wake };
    this.current = current;
    this.track(this.storage.setAlarm(now + delayMs));
    return () => {
      if (this.current !== current) return;
      this.current = undefined;
      this.track(this.storage.deleteAlarm());
    };
  };

  fire(): void {
    const current = this.current;
    this.current = undefined;
    current?.wake();
  }

  async confirmWakeup(): Promise<void> {
    if (this.current === undefined) this.track(this.storage.setAlarm(Date.now()));
    await this.flush();
  }

  async flush(): Promise<void> {
    while (this.pending.size) await Promise.allSettled([...this.pending]);
    if (this.failure !== undefined) {
      const error = this.failure;
      this.failure = undefined;
      throw error;
    }
  }
}
