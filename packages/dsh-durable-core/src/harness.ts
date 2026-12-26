import {
  SESSION_FORMAT_VERSION,
  SessionLogOffset,
  SessionSeq,
  ToolCallRecovery,
  type SessionEvent,
  type SessionHeader,
  type SessionId,
  type SessionOrigin,
} from '@deepseek-ai/dsh-session';
import type { SessionHandle, SessionPersistence } from '@deepseek-ai/dsh-session-persistence';
import type { DurablePolicyRuntime, RequestBeginResult } from './durable-policy-plugin.ts';
import type { DurableEntityStore } from './entities.ts';
import { createSessionEventStream, type SessionEventStream } from './session-stream.ts';
import type { DurableToolApprovalLedger } from './tool-approval.ts';

export type DurableHarnessEvent =
  | { readonly kind: 'request_admitted'; readonly requestId: string; readonly sessionId?: SessionId }
  | { readonly kind: 'request_completed'; readonly requestId: string; readonly sessionId?: SessionId }
  | { readonly kind: 'request_failed'; readonly requestId: string; readonly errorCode: string; readonly sessionId?: SessionId }
  | {
      readonly kind: 'session_forked';
      readonly sourceSessionId: SessionId;
      readonly newSessionId: SessionId;
      readonly inheritedEventCount: number;
    }
  | { readonly kind: 'session_recovered'; readonly sessionId: SessionId; readonly repairedToolCalls: number };

export interface DurableHarnessSubmitInput<T> {
  readonly requestId: string;
  readonly fingerprint: string;
  readonly sessionId?: SessionId;
  readonly run: () => Promise<T>;
}

export type DurableHarnessSubmitResult<T> =
  | { readonly status: 'executed'; readonly result: T }
  | { readonly status: 'duplicate'; readonly duplicate: Exclude<RequestBeginResult, { kind: 'admitted' }> };

export interface DurableHarnessForkInput {
  readonly sourceSessionId: SessionId;
  readonly newSessionId: SessionId;
  readonly atSeq?: number;
  readonly origin?: SessionOrigin;
  readonly createdAt?: number;
}

export interface DurableHarnessForkResult {
  readonly handle: SessionHandle;
  readonly inheritedEventCount: number;
  readonly repairedToolCalls: number;
}

export interface DurableHarnessRecoverResult {
  readonly handle: SessionHandle;
  readonly events: readonly SessionEvent[];
  readonly interruptedToolCalls: number;
  readonly repairClosers: readonly SessionEvent[];
  applyRepair(): Promise<void>;
}

export interface DurableHarness {
  readonly events: SessionEventStream;
  subscribe(listener: (event: DurableHarnessEvent) => void): () => void;
  subscribeSession(sessionId: SessionId, listener: (event: DurableHarnessEvent) => void): () => void;
  submit<T>(input: DurableHarnessSubmitInput<T>): Promise<DurableHarnessSubmitResult<T>>;
  forkSession(input: DurableHarnessForkInput): Promise<DurableHarnessForkResult>;
  recoverSession(sessionId: SessionId): Promise<DurableHarnessRecoverResult>;
}

export interface DurableHarnessDeps {
  readonly sessionPersistence: SessionPersistence;
  readonly policy: Pick<DurablePolicyRuntime, 'requests' | 'toolReplay' | 'reconcilers' | 'reconcileToolCall'>;
  readonly approvals: DurableToolApprovalLedger;
  readonly entityStore?: Pick<DurableEntityStore, 'forkSessionEntities'>;
  readonly now?: () => number;
}

function buildOpenTurnClosers(
  events: readonly SessionEvent[],
  cause: { readonly kind: 'interrupted' } | { readonly kind: 'forked' },
): SessionEvent[] {
  let openTurn: number | null = null;
  let openStep: number | null = null;
  const recovery = new ToolCallRecovery(cause);

  for (const event of events) {
    recovery.observe(event);
    switch (event.type) {
      case 'turn/start':
        openTurn = event.data.turn;
        openStep = null;
        break;
      case 'turn/end':
        openTurn = null;
        openStep = null;
        break;
      case 'step/start':
        openStep = event.data.step;
        break;
      case 'step/end':
        openStep = null;
        break;
      default:
        break;
    }
  }

  const last = events[events.length - 1];
  if (openTurn === null || last === undefined) {
    return [];
  }

  const closers: SessionEvent[] = recovery.results();
  let seq = last.seq + closers.length + 1;
  const time = last.time;

  if (openStep !== null) {
    closers.push({ type: 'step/end', seq: SessionSeq(seq++), time, data: { turn: openTurn, step: openStep } });
  }
  closers.push({ type: 'turn/end', seq: SessionSeq(seq++), time, data: { turn: openTurn, reason: { kind: cause.kind } } });
  return closers;
}

function eventMatchesSession(event: DurableHarnessEvent, sessionId: SessionId): boolean {
  switch (event.kind) {
    case 'request_admitted':
    case 'request_completed':
    case 'request_failed':
      return event.sessionId === sessionId;
    case 'session_forked':
      return event.sourceSessionId === sessionId || event.newSessionId === sessionId;
    case 'session_recovered':
      return event.sessionId === sessionId;
  }
}

/**
 * Create a high-level `DurableHarness` coordinating idempotent submissions,
 * multiplayer event subscriptions, checkpoint-level session forking, and crash recovery.
 */
export function createDurableHarness(deps: DurableHarnessDeps): DurableHarness {
  const now = deps.now ?? (() => Date.now());
  const events = createSessionEventStream(deps.sessionPersistence);
  const listeners = new Set<(event: DurableHarnessEvent) => void>();

  const emit = (event: DurableHarnessEvent): void => {
    for (const listener of [...listeners]) {
      try {
        listener(event);
      } catch {
        // Isolate subscriber faults from harness execution and peer subscribers.
      }
    }
  };

  return {
    events,
    subscribe(listener) {
      listeners.add(listener);
      return () => {
        listeners.delete(listener);
      };
    },

    subscribeSession(sessionId, listener) {
      return this.subscribe(event => {
        if (eventMatchesSession(event, sessionId)) {
          listener(event);
        }
      });
    },

    async submit<T>(input: DurableHarnessSubmitInput<T>): Promise<DurableHarnessSubmitResult<T>> {
      const begin = await deps.policy.requests.begin(input.requestId, input.fingerprint);
      if (begin.kind !== 'admitted') {
        return { status: 'duplicate', duplicate: begin };
      }

      emit({
        kind: 'request_admitted',
        requestId: input.requestId,
        ...(input.sessionId !== undefined ? { sessionId: input.sessionId } : {}),
      });

      try {
        const result = await input.run();
        await deps.policy.requests.complete(input.requestId, result);
        emit({
          kind: 'request_completed',
          requestId: input.requestId,
          ...(input.sessionId !== undefined ? { sessionId: input.sessionId } : {}),
        });
        return { status: 'executed', result };
      } catch (error) {
        const errorCode =
          error instanceof Error && error.name.length > 0 ? error.name : 'request_execution_failed';
        await deps.policy.requests.fail(input.requestId, errorCode).catch(() => undefined);
        emit({
          kind: 'request_failed',
          requestId: input.requestId,
          errorCode,
          ...(input.sessionId !== undefined ? { sessionId: input.sessionId } : {}),
        });
        throw error;
      }
    },

    async forkSession(input: DurableHarnessForkInput): Promise<DurableHarnessForkResult> {
      const readHandle = await deps.sessionPersistence.open(input.sourceSessionId, 'read');
      let sourceHeader: SessionHeader;
      let baseEvents: readonly SessionEvent[];
      try {
        sourceHeader = readHandle.header;
        const slice = await readHandle.read(0, input.atSeq);
        if (input.atSeq !== undefined && input.atSeq > slice.events.length) {
          throw new RangeError(
            `forkSession atSeq (${input.atSeq}) exceeds source session event count (${slice.events.length})`,
          );
        }
        baseEvents = slice.events;
      } finally {
        await readHandle.close();
      }

      const closers = buildOpenTurnClosers(baseEvents, { kind: 'forked' });
      const repairedToolCalls = closers.filter(event => event.type === 'tool/result').length;
      const seedEvents: SessionEvent[] = [...baseEvents, ...closers];
      const inheritedEventCount = baseEvents.length;

      const origin = input.origin ?? 'side';
      const delegationDepth =
        origin === 'subagent'
          ? (sourceHeader.delegationDepth ?? 0) + 1
          : sourceHeader.delegationDepth;

      const childHeader: SessionHeader = {
        version: SESSION_FORMAT_VERSION,
        id: input.newSessionId,
        createdAt: input.createdAt ?? now(),
        isSeeded: true,
        parentSession: input.sourceSessionId,
        origin,
        ...(delegationDepth !== undefined ? { delegationDepth } : {}),
        ...(sourceHeader.cwd !== undefined ? { cwd: sourceHeader.cwd } : {}),
        ...(sourceHeader.agentPreset !== undefined ? { agentPreset: sourceHeader.agentPreset } : {}),
      };

      const handle = await deps.sessionPersistence.create(childHeader, {
        inheritedEventCount: SessionLogOffset(inheritedEventCount),
        parentSource: {
          sessionId: input.sourceSessionId,
          endSeq: SessionLogOffset(inheritedEventCount),
          continuation: closers,
        },
      });
      try {
        await deps.entityStore?.forkSessionEntities(input.sourceSessionId, input.newSessionId);
      } catch (error) {
        await handle.close().catch(() => undefined);
        throw error;
      }

      emit({
        kind: 'session_forked',
        sourceSessionId: input.sourceSessionId,
        newSessionId: input.newSessionId,
        inheritedEventCount,
      });

      return { handle, inheritedEventCount, repairedToolCalls };
    },

    async recoverSession(sessionId: SessionId): Promise<DurableHarnessRecoverResult> {
      const handle = await deps.sessionPersistence.open(sessionId, 'write');
      try {
        const readBack = await handle.read(0);
        const repairClosers = buildOpenTurnClosers(readBack.events, { kind: 'interrupted' });
        const interruptedToolCalls = repairClosers.filter(event => event.type === 'tool/result').length;

        let repairPromise: Promise<void> | undefined;
        let applied = false;

        const applyRepair = async (): Promise<void> => {
          if (applied || repairClosers.length === 0) return;
          if (repairPromise !== undefined) return repairPromise;
          repairPromise = (async () => {
            await handle.append(repairClosers);
            await handle.flush();
            events.publish(sessionId, repairClosers);
            applied = true;
            emit({
              kind: 'session_recovered',
              sessionId,
              repairedToolCalls: interruptedToolCalls,
            });
          })().finally(() => {
            repairPromise = undefined;
          });
          return repairPromise;
        };

        return {
          handle,
          events: readBack.events,
          interruptedToolCalls,
          repairClosers,
          applyRepair,
        };
      } catch (error) {
        await handle.close().catch(() => undefined);
        throw error;
      }
    },
  };
}
