import {
  SessionSeq,
  adoptSessionEvent,
  isSurfaceEvent,
  type SessionEvent,
  type SessionId,
} from '@deepseek-ai/dsh-session';
import type { SessionHandle, SessionPersistence } from '@deepseek-ai/dsh-session-persistence';
import type { DurableHarness } from './harness.ts';
import { emitDurableTrace, type DurableObserver } from './observer.ts';

type UserMessageId = SessionEvent<'user/message'>['data']['id'];

const DEFAULT_KEEP_RECENT = 2;

export interface CompactOpenSessionHandleInput {
  readonly handle: SessionHandle;
  readonly durableHarness: Pick<DurableHarness, 'events'>;
  readonly sessionId: SessionId;
  readonly summary?: string;
  readonly summarize?: (events: readonly SessionEvent[]) => Promise<string> | string;
  readonly startSeq?: number;
  readonly endSeq?: number;
  readonly keepRecent?: number;
  readonly observer?: DurableObserver;
  readonly now?: () => number;
}

export interface CompactSessionInput extends Omit<CompactOpenSessionHandleInput, 'handle'> {
  readonly sessionPersistence: SessionPersistence;
}

export interface CompactSessionResult {
  readonly sessionId: SessionId;
  readonly replacementSeq: number;
  readonly startSeq: number;
  readonly endSeq: number;
  readonly shadowedSeqs: readonly SessionSeq[];
  readonly totalEventCount: number;
}

/**
 * Replay `surfaceOp` markers across a session event log to obtain the current
 * model-visible surface sequence numbers in order.
 */
export function computeActiveSurfaceSeqs(events: readonly SessionEvent[]): SessionSeq[] {
  let surface: SessionSeq[] = [];
  for (const event of events) {
    if (!isSurfaceEvent(event)) continue;
    if (event.surfaceOp === 'append') {
      surface.push(event.seq);
      continue;
    }
    const { startSeq, endSeq } = event.surfaceOp;
    const startIdx = surface.indexOf(startSeq);
    const endIdx = surface.indexOf(endSeq);
    if (startIdx !== -1 && endIdx !== -1 && startIdx <= endIdx) {
      surface = [...surface.slice(0, startIdx), event.seq, ...surface.slice(endIdx + 1)];
    }
  }
  return surface;
}

/**
 * Compact an already-open writable {@link SessionHandle} into a replacement `user/message`
 * event carrying `surfaceOp: { op: 'replace', startSeq, endSeq }` and complete `sourceEventSeqs`.
 */
export async function compactOpenSessionHandle(
  input: CompactOpenSessionHandleInput,
): Promise<CompactSessionResult> {
  const now = input.now ?? (() => Date.now());
  const startedAt = now();

  if ((input.startSeq !== undefined) !== (input.endSeq !== undefined)) {
    throw new RangeError('startSeq and endSeq must either both be provided or both be omitted');
  }
  if (input.keepRecent !== undefined && (!Number.isSafeInteger(input.keepRecent) || input.keepRecent < 0)) {
    throw new RangeError('keepRecent must be a non-negative safe integer');
  }
  if (input.summary === undefined && input.summarize === undefined) {
    throw new TypeError('compactSession requires either summary or summarize');
  }

  const events = (await input.handle.read(0)).events;
  if (events.length === 0) {
    throw new RangeError(`Session "${input.sessionId}" has no events to compact`);
  }

  const activeSurface = computeActiveSurfaceSeqs(events);
  let startSeq: number;
  let endSeq: number;

  if (input.startSeq !== undefined && input.endSeq !== undefined) {
    if (
      !Number.isSafeInteger(input.startSeq) ||
      input.startSeq < 0 ||
      !Number.isSafeInteger(input.endSeq) ||
      input.endSeq < 0 ||
      input.startSeq >= events.length ||
      input.endSeq >= events.length
    ) {
      throw new RangeError(
        `Invalid compaction range [${input.startSeq}, ${input.endSeq}] for ${events.length} events`,
      );
    }
    startSeq = input.startSeq;
    endSeq = input.endSeq;
  } else {
    const keepRecent = input.keepRecent ?? DEFAULT_KEEP_RECENT;
    const compactable = activeSurface.filter(seq => events[seq]?.type !== 'system/message');
    if (compactable.length <= keepRecent) {
      throw new RangeError(
        `Not enough compactable surface events (${compactable.length}) to keep ${keepRecent} recent entries`,
      );
    }
    const selected = compactable.slice(0, compactable.length - keepRecent);
    startSeq = selected[0]!;
    endSeq = selected[selected.length - 1]!;
  }

  const startIdx = activeSurface.indexOf(SessionSeq(startSeq));
  const endIdx = activeSurface.indexOf(SessionSeq(endSeq));
  if (startIdx === -1 || endIdx === -1 || startIdx > endIdx) {
    throw new RangeError(`No active surface events found in range [${startSeq}, ${endSeq}]`);
  }
  const shadowedSeqs = activeSurface.slice(startIdx, endIdx + 1);

  const shadowedEvents: SessionEvent[] = [];
  for (const seq of shadowedSeqs) {
    const ev = events[seq];
    if (ev !== undefined) {
      shadowedEvents.push(ev);
    }
  }

  const rawSummary = input.summary ?? (await input.summarize!(shadowedEvents));
  if (typeof rawSummary !== 'string' || rawSummary.trim().length === 0) {
    throw new TypeError('Compaction summary must be a non-empty string');
  }

  const replacementSeq = events.length;
  const finishedAt = now();
  const replacementEvent: SessionEvent<'user/message'> = {
    type: 'user/message',
    seq: SessionSeq(replacementSeq),
    time: finishedAt,
    surfaceOp: {
      op: 'replace',
      startSeq: SessionSeq(startSeq),
      endSeq: SessionSeq(endSeq),
    },
    sourceEventSeqs: shadowedSeqs,
    data: {
      id: crypto.randomUUID() as UserMessageId,
      role: 'user',
      content: [{ type: 'text', text: rawSummary }],
      source: { kind: 'user' },
    },
  };

  adoptSessionEvent(replacementEvent);

  await input.durableHarness.events.appendAndPublish(input.handle, [replacementEvent]);
  await input.handle.flush();

  emitDurableTrace(input.observer, {
    kind: 'compaction',
    sessionId: input.sessionId,
    startSeq,
    endSeq,
    replacementSeq,
    shadowedCount: shadowedSeqs.length,
    durationMs: Math.max(0, finishedAt - startedAt),
    time: finishedAt,
  });

  return {
    sessionId: input.sessionId,
    replacementSeq,
    startSeq,
    endSeq,
    shadowedSeqs,
    totalEventCount: replacementSeq + 1,
  };
}

/**
 * Atomically compact an active surface range of a durable session into a single
 * replacement `user/message` event carrying `surfaceOp: { op: 'replace', startSeq, endSeq }`
 * and complete `sourceEventSeqs`, validated by `@deepseek-ai/dsh-session`.
 */
export async function compactSession(input: CompactSessionInput): Promise<CompactSessionResult> {
  const handle = await input.sessionPersistence.open(input.sessionId, 'write');
  try {
    return await compactOpenSessionHandle({ ...input, handle });
  } finally {
    await handle.close();
  }
}
