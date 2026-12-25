/** Host-agnostic SQLite value types accepted by {@link DurableSqlHandle}. */
export type DurableSqlValue = ArrayBuffer | string | number | null;

/** Synchronous cursor returned by {@link DurableSqlHandle.sql.exec}. */
export interface DurableSqlCursor<T extends Record<string, DurableSqlValue> = Record<string, DurableSqlValue>> {
  toArray(): T[];
}

/**
 * Runtime-agnostic synchronous SQLite handle compatible with Cloudflare DO SQLite,
 * Node `node:sqlite`, or browser WASM SQLite adapters.
 */
export interface DurableSqlHandle {
  readonly sql: {
    exec<T extends Record<string, DurableSqlValue> = Record<string, DurableSqlValue>>(
      query: string,
      ...bindings: unknown[]
    ): DurableSqlCursor<T>;
  };
  transactionSync<T>(closure: () => T): T;
  sync(): Promise<void>;
}

/** Runtime-agnostic async key-value storage handle. */
export interface DurableKvHandle {
  get<T = unknown>(key: string): Promise<T | undefined>;
  put<T>(key: string, value: T): Promise<void>;
  delete(key: string): Promise<boolean>;
  list<T = unknown>(options?: { prefix?: string }): Promise<Map<string, T>>;
}

/** Runtime-agnostic single-alarm timer handle. */
export interface DurableAlarmHandle {
  setAlarm(scheduledTime: number | Date): Promise<void>;
  deleteAlarm(): Promise<void>;
}

/** Runtime-agnostic exclusive lock handle. */
export interface DurableLockHandle {
  release(): Promise<void>;
}

/** Side-effect classification aligned with AI App tool declarations. */
export type DurableToolSideEffect = 'read' | 'write' | 'destructive' | 'billing';

/** In-memory working-set vs persisted SQLite row counts for bounded-memory stores. */
export interface DurableWorkingSetStats {
  readonly activeCount: number;
  readonly storedCount: number;
  readonly coldBootMode?: 'indexed-active' | 'full-scan';
  readonly coldBootLoadedRows?: number;
}

/**
 * Crash-recovery replay policy derived from {@link DurableToolSideEffect}:
 * - `auto`: safe to re-execute automatically when interrupted mid-flight.
 * - `verify`: must reconcile or verify external state before re-running.
 * - `never`: never auto-replays after crash/interruption without explicit reconciliation.
 */
export type DurableToolReplayPolicy = 'auto' | 'verify' | 'never';

/** Observable status of an external asynchronous operation during crash recovery. */
export type ExternalOperationStatus = 'running' | 'completed' | 'failed' | 'unknown';

/** Result returned by a registered {@link ExternalOperationReconciler}. */
export interface ExternalOperationReconcileResult {
  readonly ok: boolean;
  readonly status: ExternalOperationStatus;
  readonly detail?: string;
  readonly receipt?: unknown;
}

/** Extension hook for domain plugins to reconcile external async jobs without coupling core. */
export interface ExternalOperationReconciler {
  readonly kind: string;
  reconcile(operationId: string, context?: unknown): Promise<ExternalOperationReconcileResult>;
}
