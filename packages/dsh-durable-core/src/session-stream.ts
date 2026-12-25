import type { SessionEvent, SessionId } from '@deepseek-ai/dsh-session';
import type { SessionHandle, SessionPersistence } from '@deepseek-ai/dsh-session-persistence';
import type { DurableEntityChange } from './entities.ts';

export interface SessionEventSubscriberOptions {
  readonly afterSeq?: number;
  readonly signal?: AbortSignal;
  readonly onEvent: (event: SessionEvent) => void;
  readonly onCatchUpComplete?: (nextSeq: number) => void;
}

export type GlobalSessionEventListener = (sessionId: SessionId, events: readonly SessionEvent[]) => void;

export interface SessionDeltaEvent {
  readonly sessionId: SessionId;
  readonly turn: number;
  readonly step: number;
  readonly channel: 'text' | 'reasoning';
  readonly delta: string;
}

export type SessionDeltaListener = (delta: SessionDeltaEvent) => void;
export type SessionEntityChangeListener = (change: DurableEntityChange) => void;

export interface SessionEventStream {
  publish(sessionId: SessionId, events: readonly SessionEvent[]): void;
  appendAndPublish(handle: SessionHandle, events: readonly SessionEvent[]): Promise<void>;
  subscribeWithCatchUp(sessionId: SessionId, options: SessionEventSubscriberOptions): Promise<() => void>;
  subscribeAll(listener: GlobalSessionEventListener): () => void;
  publishDelta(delta: SessionDeltaEvent): void;
  subscribeDeltas(sessionId: SessionId, listener: SessionDeltaListener): () => void;
  subscribeAllDeltas(listener: SessionDeltaListener): () => void;
  publishEntityChange(change: DurableEntityChange): void;
  subscribeEntityChanges(sessionId: SessionId, listener: SessionEntityChangeListener): () => void;
  subscribeAllEntityChanges(listener: SessionEntityChangeListener): () => void;
}

interface SubscriberEntry {
  buffering: boolean;
  unsubscribed: boolean;
  nextExpectedSeq: number;
  readonly buffer: SessionEvent[];
  readonly onEvent: (event: SessionEvent) => void;
}

function deliverSafely(entry: SubscriberEntry, event: SessionEvent): void {
  if (entry.unsubscribed || event.seq < entry.nextExpectedSeq) return;
  entry.nextExpectedSeq = event.seq + 1;
  try {
    entry.onEvent(event);
  } catch {
    // Isolate subscriber exceptions so peer subscribers and writers stay unaffected.
  }
}

/**
 * Create a cursor-based {@link SessionEventStream} providing zero-gap,
 * zero-duplicate persisted catch-up followed by live event delivery.
 */
export function createSessionEventStream(sessionPersistence: SessionPersistence): SessionEventStream {
  const subscribersBySession = new Map<SessionId, Set<SubscriberEntry>>();
  const globalListeners = new Set<GlobalSessionEventListener>();
  const deltaListenersBySession = new Map<SessionId, Set<SessionDeltaListener>>();
  const globalDeltaListeners = new Set<SessionDeltaListener>();
  const entityListenersBySession = new Map<SessionId, Set<SessionEntityChangeListener>>();
  const globalEntityListeners = new Set<SessionEntityChangeListener>();

  const removeEntry = (sessionId: SessionId, entry: SubscriberEntry): void => {
    entry.unsubscribed = true;
    entry.buffer.length = 0;
    const set = subscribersBySession.get(sessionId);
    if (!set) return;
    set.delete(entry);
    if (set.size === 0) {
      subscribersBySession.delete(sessionId);
    }
  };

  const publish = (sessionId: SessionId, events: readonly SessionEvent[]): void => {
    if (events.length === 0) return;
    const set = subscribersBySession.get(sessionId);
    if (set && set.size > 0) {
      for (const entry of [...set]) {
        if (entry.unsubscribed) continue;
        if (entry.buffering) {
          for (const event of events) {
            entry.buffer.push(event);
          }
          continue;
        }
        for (const event of events) {
          deliverSafely(entry, event);
        }
      }
    }
    for (const listener of [...globalListeners]) {
      try {
        listener(sessionId, events);
      } catch {
        // Isolate global listener faults from peer subscribers and writers.
      }
    }
  };

  return {
    publish,

    async appendAndPublish(handle: SessionHandle, events: readonly SessionEvent[]): Promise<void> {
      await handle.append(events);
      publish(handle.id, events);
    },

    subscribeAll(listener: GlobalSessionEventListener): () => void {
      globalListeners.add(listener);
      return () => {
        globalListeners.delete(listener);
      };
    },

    publishDelta(delta: SessionDeltaEvent): void {
      const set = deltaListenersBySession.get(delta.sessionId);
      if (set && set.size > 0) {
        for (const listener of [...set]) {
          try {
            listener(delta);
          } catch {
            // Isolate delta subscriber faults.
          }
        }
      }
      for (const listener of [...globalDeltaListeners]) {
        try {
          listener(delta);
        } catch {
          // Isolate global delta listener faults.
        }
      }
    },

    subscribeDeltas(sessionId: SessionId, listener: SessionDeltaListener): () => void {
      let set = deltaListenersBySession.get(sessionId);
      if (!set) {
        set = new Set();
        deltaListenersBySession.set(sessionId, set);
      }
      set.add(listener);
      return () => {
        const current = deltaListenersBySession.get(sessionId);
        if (!current) return;
        current.delete(listener);
        if (current.size === 0) {
          deltaListenersBySession.delete(sessionId);
        }
      };
    },

    subscribeAllDeltas(listener: SessionDeltaListener): () => void {
      globalDeltaListeners.add(listener);
      return () => {
        globalDeltaListeners.delete(listener);
      };
    },

    publishEntityChange(change: DurableEntityChange): void {
      if (change.sessionId !== undefined) {
        const set = entityListenersBySession.get(change.sessionId);
        if (set && set.size > 0) {
          for (const listener of [...set]) {
            try {
              listener(change);
            } catch {
              // Isolate entity subscriber faults.
            }
          }
        }
      }
      for (const listener of [...globalEntityListeners]) {
        try {
          listener(change);
        } catch {
          // Isolate global entity listener faults.
        }
      }
    },

    subscribeEntityChanges(sessionId: SessionId, listener: SessionEntityChangeListener): () => void {
      let set = entityListenersBySession.get(sessionId);
      if (!set) {
        set = new Set();
        entityListenersBySession.set(sessionId, set);
      }
      set.add(listener);
      return () => {
        const current = entityListenersBySession.get(sessionId);
        if (!current) return;
        current.delete(listener);
        if (current.size === 0) {
          entityListenersBySession.delete(sessionId);
        }
      };
    },

    subscribeAllEntityChanges(listener: SessionEntityChangeListener): () => void {
      globalEntityListeners.add(listener);
      return () => {
        globalEntityListeners.delete(listener);
      };
    },

    async subscribeWithCatchUp(
      sessionId: SessionId,
      options: SessionEventSubscriberOptions,
    ): Promise<() => void> {
      const afterSeq = options.afterSeq ?? 0;
      if (!Number.isSafeInteger(afterSeq) || afterSeq < 0) {
        throw new RangeError(`afterSeq must be a non-negative safe integer, got ${String(afterSeq)}`);
      }
      const signal = options.signal;
      if (signal?.aborted) {
        return () => {};
      }

      const entry: SubscriberEntry = {
        buffering: true,
        unsubscribed: false,
        nextExpectedSeq: afterSeq,
        buffer: [],
        onEvent: options.onEvent,
      };
      let set = subscribersBySession.get(sessionId);
      if (!set) {
        set = new Set();
        subscribersBySession.set(sessionId, set);
      }
      set.add(entry);

      const onAbort = (): void => {
        removeEntry(sessionId, entry);
      };
      signal?.addEventListener('abort', onAbort, { once: true });

      let persistedEvents: readonly SessionEvent[];
      try {
        const handle = await sessionPersistence.open(
          sessionId,
          'read',
          signal !== undefined ? { signal } : undefined,
        );
        try {
          const readResult = await handle.read(
            afterSeq,
            undefined,
            signal !== undefined ? { signal } : undefined,
          );
          persistedEvents = readResult.events;
        } finally {
          await handle.close();
        }
      } catch (error) {
        removeEntry(sessionId, entry);
        signal?.removeEventListener('abort', onAbort);
        if (signal?.aborted) {
          return () => {};
        }
        throw error;
      }

      if (entry.unsubscribed || signal?.aborted) {
        removeEntry(sessionId, entry);
        signal?.removeEventListener('abort', onAbort);
        return () => {};
      }

      for (const event of persistedEvents) {
        if (entry.unsubscribed || signal?.aborted) break;
        deliverSafely(entry, event);
      }

      for (const event of entry.buffer) {
        if (entry.unsubscribed || signal?.aborted) break;
        deliverSafely(entry, event);
      }
      entry.buffer.length = 0;
      entry.buffering = false;

      if (!entry.unsubscribed && !signal?.aborted && options.onCatchUpComplete) {
        try {
          options.onCatchUpComplete(entry.nextExpectedSeq);
        } catch {
          // Isolate subscriber callback errors.
        }
      }

      return () => {
        signal?.removeEventListener('abort', onAbort);
        removeEntry(sessionId, entry);
      };
    },
  };
}
