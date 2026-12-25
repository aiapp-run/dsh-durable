import {
  deriveEventMessage,
  type SessionEvent,
  type SessionId,
} from '@deepseek-ai/dsh-session';
import type { ToolExecutionResult } from '@deepseek-ai/dsh-tools';

type ToolCallId = SessionEvent<'tool/call'>['data']['callId'];
import { computeActiveSurfaceSeqs } from './compaction.ts';
import {
  RetryableModelError,
  isRetryableModelError,
  type DurableTurnModelAdapter,
  type DurableTurnModelToolCall,
  type DurableTurnToolExecuteOutcome,
  type DurableTurnToolExecutor,
} from './turn-runner.ts';

type AssistantUsage = SessionEvent<'assistant/message'>['data']['usage'];

export type DshLlmStreamChunk =
  | { readonly type: 'text-delta'; readonly index?: number; readonly text: string }
  | { readonly type: 'reasoning-delta'; readonly index?: number; readonly text: string }
  | {
      readonly type: 'tool-call-delta';
      readonly index: number;
      readonly id: string;
      readonly name?: string;
      readonly argumentsDelta: string;
    }
  | {
      readonly type: 'block-end';
      readonly index: number;
      readonly block: {
        readonly type: string;
        readonly id?: string;
        readonly name?: string;
        readonly arguments?: string;
        readonly text?: string;
      };
    }
  | { readonly type: 'usage'; readonly usage: NonNullable<AssistantUsage> }
  | {
      readonly type: 'finish';
      readonly reason:
        | { readonly kind: 'stop' | 'tool-calls' | 'max-tokens' }
        | {
            readonly kind: 'aborted' | 'error';
            readonly failure?: {
              readonly message: string;
              readonly code: string;
              readonly status?: number;
              readonly providerRetryAfterMs?: number;
            };
          };
    };

export interface DshLlmGenerateRequest {
  readonly sessionId: SessionId;
  readonly turn: number;
  readonly step: number;
  readonly provider: string;
  readonly model: string;
  readonly messages: readonly unknown[];
  readonly system?: string;
  readonly signal?: AbortSignal;
}

export interface DshLlmTurnAdapterOptions {
  readonly provider: string;
  readonly model: string;
  readonly system?: string;
  readonly stream: (request: DshLlmGenerateRequest) => AsyncIterable<DshLlmStreamChunk>;
}

/**
 * Derive model-visible messages from a durable session event log, respecting
 * active `surfaceOp: { op: 'replace' }` compaction ranges.
 */
export function deriveModelMessagesFromEvents(events: readonly SessionEvent[]): readonly unknown[] {
  const activeSeqs = new Set<number>(computeActiveSurfaceSeqs(events));
  const messages: unknown[] = [];
  for (const event of events) {
    if (!activeSeqs.has(event.seq)) continue;
    const msg = deriveEventMessage(event);
    if (msg !== null) {
      messages.push(msg);
    }
  }
  return messages;
}

/**
 * Bridge an upstream `@deepseek-ai/dsh-llm` streaming provider onto
 * {@link DurableTurnModelAdapter}, forwarding deltas to `onDelta`, recording
 * `usage` and `reasoning`, and throwing {@link RetryableModelError} on transient failures.
 */
export function createDshLlmTurnAdapter(options: DshLlmTurnAdapterOptions): DurableTurnModelAdapter {
  return {
    async generateStep({ sessionId, turn, step, events, signal, onDelta }) {
      const messages = deriveModelMessagesFromEvents(events);
      let text = '';
      let reasoning = '';
      let usage: AssistantUsage;
      let stopReason: 'completed' | 'max-tokens' = 'completed';
      const pendingCalls = new Map<number, { id: string; name: string; arguments: string }>();

      const iterable = options.stream({
        sessionId,
        turn,
        step,
        provider: options.provider,
        model: options.model,
        ...(options.system !== undefined ? { system: options.system } : {}),
        messages,
        ...(signal !== undefined ? { signal } : {}),
      });

      for await (const chunk of iterable) {
        signal?.throwIfAborted();
        switch (chunk.type) {
          case 'text-delta':
            text += chunk.text;
            if (chunk.text.length > 0) {
              onDelta?.({ channel: 'text', delta: chunk.text });
            }
            break;
          case 'reasoning-delta':
            reasoning += chunk.text;
            if (chunk.text.length > 0) {
              onDelta?.({ channel: 'reasoning', delta: chunk.text });
            }
            break;
          case 'tool-call-delta': {
            const existing = pendingCalls.get(chunk.index) ?? {
              id: chunk.id,
              name: chunk.name ?? '',
              arguments: '',
            };
            if (chunk.id.length > 0) {
              existing.id = chunk.id;
            }
            if (chunk.name !== undefined && chunk.name.length > 0) {
              existing.name = chunk.name;
            }
            existing.arguments += chunk.argumentsDelta;
            pendingCalls.set(chunk.index, existing);
            break;
          }
          case 'block-end':
            if (
              chunk.block.type === 'tool-call' &&
              typeof chunk.block.id === 'string' &&
              typeof chunk.block.name === 'string'
            ) {
              const prev = pendingCalls.get(chunk.index);
              pendingCalls.set(chunk.index, {
                id: chunk.block.id,
                name: chunk.block.name,
                arguments: chunk.block.arguments ?? prev?.arguments ?? '',
              });
            }
            break;
          case 'usage':
            usage = chunk.usage;
            break;
          case 'finish':
            if (chunk.reason.kind === 'max-tokens') {
              stopReason = 'max-tokens';
            } else if (chunk.reason.kind === 'error' || chunk.reason.kind === 'aborted') {
              const failure = chunk.reason.failure;
              if (failure !== undefined) {
                const retry = isRetryableModelError(failure);
                if (retry !== undefined) {
                  throw new RetryableModelError(failure.message, {
                    code: retry.code,
                    ...(failure.status !== undefined ? { status: failure.status } : {}),
                    ...(retry.retryAfterMs !== undefined ? { retryAfterMs: retry.retryAfterMs } : {}),
                  });
                }
                const err = new Error(failure.message);
                err.name = failure.code;
                throw err;
              }
              throw new Error(`LLM stream finished with ${chunk.reason.kind}`);
            }
            break;
        }
      }

      const toolCalls: DurableTurnModelToolCall[] = [...pendingCalls.entries()]
        .sort(([a], [b]) => a - b)
        .map(([, call]) => ({
          callId: call.id,
          name: call.name,
          arguments: call.arguments,
        }));

      return {
        ...(text.length > 0 ? { text } : {}),
        ...(reasoning.length > 0 ? { reasoning } : {}),
        ...(usage !== undefined ? { usage } : {}),
        ...(toolCalls.length > 0 ? { toolCalls } : {}),
        provider: options.provider,
        model: options.model,
        stopReason,
      };
    },
  };
}

export interface DshToolServiceLike {
  execute(input: {
    readonly calls: readonly {
      readonly type: 'tool-call';
      readonly id: ToolCallId;
      readonly name: string;
      readonly arguments: string;
    }[];
    readonly signal: AbortSignal;
  }): Promise<{
    readonly results: readonly { readonly result: ToolExecutionResult }[];
  }>;
}

export interface DshToolExecutorAdapterOptions {
  readonly tools: DshToolServiceLike;
  readonly interceptSuspension?: (input: {
    readonly sessionId: SessionId;
    readonly turn: number;
    readonly step: number;
    readonly callId: string;
    readonly name: string;
    readonly arguments: string;
  }) => Promise<DurableTurnToolExecuteOutcome | undefined> | DurableTurnToolExecuteOutcome | undefined;
}

/**
 * Bridge upstream `@deepseek-ai/dsh-tools` `ToolsService` onto {@link DurableTurnToolExecutor},
 * with an optional `interceptSuspension` hook for durable `sleep` / `wait_for_event` tools.
 */
export function createDshToolExecutorAdapter(options: DshToolExecutorAdapterOptions): DurableTurnToolExecutor {
  const ctor: unknown = Reflect.get(globalThis, 'AbortController');
  const fallbackSignal =
    typeof ctor === 'function'
      ? (Reflect.get(Reflect.construct(ctor, []) as object, 'signal') as AbortSignal)
      : undefined;

  return {
    async execute(input): Promise<DurableTurnToolExecuteOutcome> {
      if (options.interceptSuspension !== undefined) {
        const intercepted = await options.interceptSuspension({
          sessionId: input.sessionId,
          turn: input.turn,
          step: input.step,
          callId: input.callId,
          name: input.name,
          arguments: input.arguments,
        });
        if (intercepted !== undefined) {
          return intercepted;
        }
      }
      const effectiveSignal = input.signal ?? fallbackSignal;
      if (effectiveSignal === undefined) {
        throw new Error('AbortSignal is unavailable for tool execution');
      }
      const batch = await options.tools.execute({
        calls: [
          {
            type: 'tool-call',
            id: input.callId as ToolCallId,
            name: input.name,
            arguments: input.arguments,
          },
        ],
        signal: effectiveSignal,
      });
      const first = batch.results[0];
      if (first === undefined) {
        return {
          isError: true,
          content: [{ type: 'text', text: `Tool "${input.name}" returned no result` }],
          error: { message: `Tool "${input.name}" returned no result` },
        };
      }
      return first.result;
    },
  };
}
