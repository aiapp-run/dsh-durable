import type { DurableObjectState } from '@cloudflare/workers-types';
import type { DurableScheduleClock } from '@aiapp-dsh/dsh-durable-core';

export interface DshDurableObjectHarnessOptions {
  readonly state: Pick<DurableObjectState, 'blockConcurrencyWhile' | 'waitUntil'>;
  readonly clock: DurableScheduleClock;
  readonly onFlush?: () => Promise<void>;
}

/**
 * Thin lifecycle coordinator for running `dsh-durable-core` inside a Cloudflare
 * Durable Object (concurrency gating, alarm firing, wakeup confirmation, flush).
 */
export class DshDurableObjectHarness {
  private readonly state: Pick<DurableObjectState, 'blockConcurrencyWhile' | 'waitUntil'>;
  private readonly clock: DurableScheduleClock;
  private readonly onFlush?: () => Promise<void>;

  constructor(options: DshDurableObjectHarnessOptions) {
    this.state = options.state;
    this.clock = options.clock;
    this.onFlush = options.onFlush;
  }

  blockConcurrencyWhile<T>(closure: () => Promise<T>): Promise<T> {
    return this.state.blockConcurrencyWhile(closure);
  }

  onAlarm(): void {
    this.clock.fire();
  }

  async confirmWakeup(): Promise<void> {
    await this.clock.confirmWakeup();
  }

  async flush(): Promise<void> {
    await this.clock.flush();
    if (this.onFlush) {
      await this.onFlush();
    }
  }
}
