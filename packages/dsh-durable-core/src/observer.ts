import type { SessionId } from '@deepseek-ai/dsh-session';

export type DurableTraceEvent =
  | {
      readonly kind: 'turn_start';
      readonly sessionId: SessionId;
      readonly turnId: string;
      readonly requestId: string;
      readonly turn: number;
      readonly time: number;
    }
  | {
      readonly kind: 'turn_end';
      readonly sessionId: SessionId;
      readonly turnId: string;
      readonly turn: number;
      readonly status:
        | 'completed'
        | 'cancelled'
        | 'awaiting_approval'
        | 'blocked_reconciliation'
        | 'sleeping'
        | 'waiting_for_event'
        | 'retrying'
        | 'failed';
      readonly durationMs: number;
      readonly errorCode?: string;
      readonly time: number;
    }
  | {
      readonly kind: 'model_step';
      readonly sessionId: SessionId;
      readonly turn: number;
      readonly step: number;
      readonly durationMs: number;
      readonly toolCallCount: number;
      readonly time: number;
    }
  | {
      readonly kind: 'tool_execute';
      readonly sessionId: SessionId;
      readonly turn: number;
      readonly step: number;
      readonly callId: string;
      readonly toolName: string;
      readonly durationMs: number;
      readonly isError: boolean;
      readonly source: 'executed' | 'replayed' | 'reconciled';
      readonly time: number;
    }
  | {
      readonly kind: 'tool_blocked';
      readonly sessionId: SessionId;
      readonly turn: number;
      readonly step: number;
      readonly callId: string;
      readonly toolName: string;
      readonly reason: 'reconciliation' | 'approval';
      readonly approvalId?: string;
      readonly time: number;
    }
  | {
      readonly kind: 'scheduler_wake';
      readonly taskId: string;
      readonly taskKind: 'resume_turn' | 'sleep' | 'wait_for_event' | 'interval' | 'cron';
      readonly sessionId: SessionId;
      readonly status: 'pending' | 'resolved' | 'timed_out';
      readonly time: number;
    }
  | {
      readonly kind: 'compaction';
      readonly sessionId: SessionId;
      readonly startSeq: number;
      readonly endSeq: number;
      readonly replacementSeq: number;
      readonly shadowedCount: number;
      readonly durationMs: number;
      readonly time: number;
    }
  | {
      readonly kind: 'subagent_spawn';
      readonly subagentId: string;
      readonly parentSessionId: SessionId;
      readonly childSessionId: SessionId;
      readonly subagentKey: string;
      readonly reused: boolean;
      readonly time: number;
    }
  | {
      readonly kind: 'subagent_complete';
      readonly subagentId: string;
      readonly parentSessionId: SessionId;
      readonly childSessionId: SessionId;
      readonly status: 'completed' | 'failed' | 'cancelled';
      readonly time: number;
    };

export interface DurableObserver {
  onEvent(event: DurableTraceEvent): void;
}

/**
 * Emit a trace event to an optional {@link DurableObserver} with fault isolation.
 */
export function emitDurableTrace(observer: DurableObserver | undefined, event: DurableTraceEvent): void {
  if (observer === undefined) return;
  try {
    observer.onEvent(event);
  } catch {
    // Isolate observer faults from durable runtime execution.
  }
}

/**
 * Fan out {@link DurableTraceEvent} emissions across multiple observers with fault isolation.
 */
export function createMultiDurableObserver(observers: readonly DurableObserver[]): DurableObserver {
  const list = [...observers];
  return {
    onEvent(event: DurableTraceEvent): void {
      for (const observer of list) {
        emitDurableTrace(observer, event);
      }
    },
  };
}
