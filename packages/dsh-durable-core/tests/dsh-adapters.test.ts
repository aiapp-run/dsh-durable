import assert from 'node:assert/strict';
import test from 'node:test';
import { Context } from '@deepseek-ai/cordis';
import { SESSION_FORMAT_VERSION, SessionId } from '@deepseek-ai/dsh-session';
import { Storage } from '@deepseek-ai/dsh-storage';
import SystemPrompt from '@deepseek-ai/dsh-system-prompt';
import Tools, { type ToolDefinition, type ToolRegistry } from '@deepseek-ai/dsh-tools';
import {
  createDshLlmTurnAdapter,
  createDshToolExecutorAdapter,
  deriveModelMessagesFromEvents,
  type DshLlmStreamChunk,
} from '../src/dsh-adapters.ts';
import { openDurablePolicyRuntime } from '../src/durable-policy-plugin.ts';
import { createDurableHarness } from '../src/harness.ts';
import { createDurableTaskScheduler } from '../src/scheduler.ts';
import { DurableSessionPersistence } from '../src/session-persistence.ts';
import { DurableStorageBackend } from '../src/storage-backend.ts';
import { createDurableToolApprovalLedger } from '../src/tool-approval.ts';
import { createDurableTurnRunner } from '../src/turn-runner.ts';
import { createTestSqliteHandle } from './sqlite-test-handle.ts';

function makeRootRegistry(): ToolRegistry {
  const included: Array<Pick<ToolRegistry, 'get' | 'getAll'>> = [];
  return {
    register: () => () => {},
    include(source) {
      included.push(source);
      return () => {
        const idx = included.indexOf(source);
        if (idx >= 0) included.splice(idx, 1);
      };
    },
    get(name, scope) {
      for (const src of included) {
        const found = src.get(name, scope);
        if (found) return found;
      }
      return undefined;
    },
    getAll(scope) {
      const all: ToolDefinition[] = [];
      for (const src of included) {
        all.push(...src.getAll(scope));
      }
      return all;
    },
  };
}

test('createDshLlmTurnAdapter + createDshToolExecutorAdapter handle streaming, persisted 429 retry across restart, and autoCompact', async () => {
  let fakeNow = 200_000;
  const sql = createTestSqliteHandle();
  const sid = SessionId('dsh-adapters-1');
  const seenMessageCounts: number[] = [];
  const deltas: string[] = [];
  let attemptCount = 0;

  const makeModelAdapter = () =>
    createDshLlmTurnAdapter({
      provider: 'deepseek',
      model: 'deepseek-chat',
      stream(req) {
        seenMessageCounts.push(req.messages.length);
        return {
          async *[Symbol.asyncIterator](): AsyncIterator<DshLlmStreamChunk> {
            attemptCount += 1;
            if (attemptCount === 1) {
              yield {
                type: 'finish',
                reason: {
                  kind: 'error',
                  failure: {
                    message: 'Rate limited',
                    code: 'RATE_LIMIT',
                    status: 429,
                    providerRetryAfterMs: 120,
                  },
                },
              };
              return;
            }
            if (req.step === 1) {
              yield { type: 'reasoning-delta', text: 'checking tool...' };
              yield { type: 'text-delta', text: 'Calling echo' };
              yield { type: 'tool-call-delta', index: 0, id: 'call-echo-1', name: 'echo_msg', argumentsDelta: '{"msg":"hi"}' };
              yield { type: 'usage', usage: { inputTokens: 10, outputTokens: 5, totalTokens: 15 } };
              yield { type: 'finish', reason: { kind: 'tool-calls' } };
              return;
            }
            yield { type: 'text-delta', text: 'Final answer.' };
            yield { type: 'usage', usage: { inputTokens: 20, outputTokens: 4, totalTokens: 24 } };
            yield { type: 'finish', reason: { kind: 'stop' } };
          },
        };
      },
    });

  // Phase 1: submitTurn hits 429 -> enters 'retrying' with persisted alarm task -> closes runtime.
  {
    const ctx1 = new Context();
    await ctx1.plugin(Storage);
    const backend1 = new DurableStorageBackend(sql);
    const sp1 = new DurableSessionPersistence(ctx1, sql);
    const policy1 = await openDurablePolicyRuntime(backend1);
    const approvals1 = createDurableToolApprovalLedger(backend1, { now: () => fakeNow });
    await approvals1.open();
    const harness1 = createDurableHarness({ sessionPersistence: sp1, policy: policy1, approvals: approvals1, now: () => fakeNow });
    const scheduler1 = createDurableTaskScheduler({ backend: backend1, now: () => fakeNow });
    await scheduler1.open();

    const h = await sp1.create({ version: SESSION_FORMAT_VERSION, id: sid, createdAt: fakeNow, isSeeded: false });
    await h.close();

    ctx1.provide('sessionProjections' as never, { register: async () => ({}) } as never);
    await ctx1.plugin(SystemPrompt);
    await ctx1.plugin(Tools);
    ctx1.tools.setRoot(makeRootRegistry());

    const runner1 = createDurableTurnRunner({
      backend: backend1,
      sessionPersistence: sp1,
      durableHarness: harness1,
      policy: policy1,
      approvals: approvals1,
      scheduler: scheduler1,
      retryPolicy: { maxRetries: 2, initialDelayMs: 50, maxDelayMs: 500 },
      now: () => fakeNow,
      model: makeModelAdapter(),
      tools: createDshToolExecutorAdapter({ tools: ctx1.tools }),
    });
    await runner1.open();

    const outcome = await runner1.submitTurn({ sessionId: sid, requestId: 'req-adapt-1', prompt: 'Hello' });
    assert.equal(outcome.status, 'retrying');
    assert.equal(outcome.retryAttempt, 1);
    assert.equal(outcome.retryAt, fakeNow + 120);

    await runner1.close();
    await scheduler1.close();
    await approvals1.close();
    await policy1.close();
    await backend1.close();
    await ctx1.fiber.dispose();
  }

  // Phase 2: Reopen fresh Context + real ToolsService, advance clock past retryAt, resume -> completes!
  {
    fakeNow += 200;
    const ctx2 = new Context();
    await ctx2.plugin(Storage);
    const backend2 = new DurableStorageBackend(sql);
    const sp2 = new DurableSessionPersistence(ctx2, sql);
    const policy2 = await openDurablePolicyRuntime(backend2);
    const approvals2 = createDurableToolApprovalLedger(backend2, { now: () => fakeNow });
    await approvals2.open();
    const harness2 = createDurableHarness({ sessionPersistence: sp2, policy: policy2, approvals: approvals2, now: () => fakeNow });

    let runner2Ref: ReturnType<typeof createDurableTurnRunner> | undefined;
    const scheduler2 = createDurableTaskScheduler({
      backend: backend2,
      now: () => fakeNow,
      onTaskDue: async task => {
        if (task.kind === 'resume_turn' && runner2Ref !== undefined) {
          await runner2Ref.resumeTurn(task.sessionId);
        }
      },
    });
    await scheduler2.open();

    ctx2.provide('sessionProjections' as never, { register: async () => ({}) } as never);
    await ctx2.plugin(SystemPrompt);
    await ctx2.plugin(Tools);
    ctx2.tools.setRoot(makeRootRegistry());
    ctx2.tools.register({
      name: 'echo_msg',
      description: 'Echoes msg',
      parameters: { type: 'object', properties: { msg: { type: 'string' } }, required: ['msg'] },
      output: {
        schema: { type: 'object', properties: { echoed: { type: 'string' } }, required: ['echoed'] },
        render: (_args, val) => [{ type: 'text', text: JSON.stringify(val) }],
      },
      async execute(args) {
        const msg = (args as { msg: string }).msg;
        return { echoed: msg };
      },
    });

    const unsubDelta = harness2.events.subscribeDeltas(sid, d => {
      deltas.push(`${d.channel}:${d.delta}`);
    });

    const runner2 = createDurableTurnRunner({
      backend: backend2,
      sessionPersistence: sp2,
      durableHarness: harness2,
      policy: policy2,
      approvals: approvals2,
      scheduler: scheduler2,
      retryPolicy: { maxRetries: 2, initialDelayMs: 50, maxDelayMs: 500 },
      autoCompact: {
        maxSurfaceEvents: 3,
        keepRecent: 1,
        summarize: evs => `Compacted ${evs.length} messages`,
      },
      now: () => fakeNow,
      model: makeModelAdapter(),
      tools: createDshToolExecutorAdapter({ tools: ctx2.tools }),
    });
    runner2Ref = runner2;
    await runner2.open();

    await scheduler2.processDueTasks();
    assert.equal(runner2.getTurnState(sid)?.status, 'completed');
    assert.ok(deltas.includes('reasoning:checking tool...'));
    assert.ok(deltas.includes('text:Calling echo'));
    assert.ok(deltas.includes('text:Final answer.'));

    // autoCompact triggered before step 2 (3 surface events -> compacted 2 into 1 + kept 1 = 2 messages).
    assert.equal(seenMessageCounts[2], 2);

    const rh = await sp2.open(sid, 'read');
    const allEvents = (await rh.read(0)).events;
    await rh.close();
    const derived = deriveModelMessagesFromEvents(allEvents);
    assert.equal(derived.length, 3); // summary + tool/result + final assistant

    const firstAssistant = allEvents.find(e => e.type === 'assistant/message');
    assert.ok(firstAssistant?.type === 'assistant/message');
    assert.equal(firstAssistant.data.usage?.totalTokens, 15);
    assert.equal(firstAssistant.data.message.content[0]?.type, 'reasoning');

    unsubDelta();
    await runner2.close();
    await scheduler2.close();
    await approvals2.close();
    await policy2.close();
    await backend2.close();
    await ctx2.fiber.dispose();
  }

  sql.close();
});

test('DurableTurnRunner cancelTurn clears pendingRetryTaskId and autoCompact triggers via maxSurfaceChars', async () => {
  const sql = createTestSqliteHandle();
  const ctx = new Context();
  await ctx.plugin(Storage);
  const backend = new DurableStorageBackend(sql);
  const sp = new DurableSessionPersistence(ctx, sql);
  const policy = await openDurablePolicyRuntime(backend);
  const approvals = createDurableToolApprovalLedger(backend);
  await approvals.open();
  const harness = createDurableHarness({ sessionPersistence: sp, policy, approvals });
  const scheduler = createDurableTaskScheduler({ backend });
  await scheduler.open();

  // 1. Retrying turn cancelled via cancelTurn() must cancel its pending resume_turn task in scheduler.
  const sidRetry = SessionId('retry-cancel-1');
  const hr = await sp.create({ version: SESSION_FORMAT_VERSION, id: sidRetry, createdAt: 1000, isSeeded: false });
  await hr.close();

  const runnerRetry = createDurableTurnRunner({
    backend,
    sessionPersistence: sp,
    durableHarness: harness,
    policy,
    approvals,
    scheduler,
    retryPolicy: { maxRetries: 3, initialDelayMs: 5_000, maxDelayMs: 10_000 },
    model: {
      async generateStep() {
        throw Object.assign(new Error('rate limit'), { code: 'RATE_LIMIT', status: 429 });
      },
    },
    tools: {
      async execute() {
        return { isError: false, value: {}, content: [{ type: 'text', text: '{}' }] };
      },
    },
  });
  await runnerRetry.open();
  const retrying = await runnerRetry.submitTurn({ sessionId: sidRetry, requestId: 'req-rc-1', prompt: 'Retry then cancel' });
  assert.equal(retrying.status, 'retrying');
  assert.equal(scheduler.listPending(sidRetry).length, 1);

  const cancelled = await runnerRetry.cancelTurn(sidRetry, 'user_abort');
  assert.equal(cancelled.cancelled, true);
  assert.equal(cancelled.state?.status, 'cancelled');
  assert.equal(scheduler.listPending(sidRetry).length, 0);
  await runnerRetry.close();

  // 2. autoCompact triggers via maxSurfaceChars even with few events when tool output is large.
  const sidChars = SessionId('chars-compact-1');
  const hc = await sp.create({ version: SESSION_FORMAT_VERSION, id: sidChars, createdAt: 1000, isSeeded: false });
  await hc.close();

  const seenStep2Messages: number[] = [];
  const runnerChars = createDurableTurnRunner({
    backend,
    sessionPersistence: sp,
    durableHarness: harness,
    policy,
    approvals,
    scheduler,
    autoCompact: {
      maxSurfaceChars: 100,
      keepRecent: 1,
      summarize: evs => `Chars-compacted ${evs.length}`,
    },
    model: {
      async generateStep({ step, events }) {
        if (step === 1) {
          return {
            text: 'Running big tool',
            toolCalls: [{ callId: 'call-big-1', name: 'big_tool', arguments: '{}' }],
          };
        }
        seenStep2Messages.push(deriveModelMessagesFromEvents(events).length);
        return { text: 'Done after char compaction.' };
      },
    },
    tools: {
      async execute() {
        return {
          isError: false,
          value: { ok: true },
          content: [{ type: 'text', text: 'x'.repeat(200) }],
        };
      },
    },
  });
  await runnerChars.open();
  const done = await runnerChars.submitTurn({ sessionId: sidChars, requestId: 'req-cc-1', prompt: 'Big output' });
  assert.equal(done.status, 'completed');
  // 3 surface events (user, assistant, 200-char tool/result) > 100 chars -> compacted 2 + kept 1 = 2 messages.
  assert.deepEqual(seenStep2Messages, [2]);

  await runnerChars.close();
  await scheduler.close();
  await approvals.close();
  await policy.close();
  await backend.close();
  await ctx.fiber.dispose();
  sql.close();
});

test('createDshLlmTurnAdapter preserves streamed tool-call arguments when block-end omits arguments', async () => {
  const adapter = createDshLlmTurnAdapter({
    provider: 'mock',
    model: 'mock-1',
    async *stream() {
      yield {
        type: 'tool-call-delta',
        index: 0,
        id: 'call-stream-1',
        name: 'echo_msg',
        argumentsDelta: '{"msg":',
      };
      yield {
        type: 'tool-call-delta',
        index: 0,
        id: 'call-stream-1',
        argumentsDelta: '"hello"}',
      };
      yield {
        type: 'block-end',
        index: 0,
        block: { type: 'tool-call', id: 'call-stream-1', name: 'echo_msg' },
      };
      yield { type: 'finish', reason: { kind: 'tool-calls' } };
    },
  });

  const step = await adapter.generateStep({
    sessionId: SessionId('stream-args-sess'),
    turn: 1,
    step: 1,
    events: [],
  });
  assert.equal(step.toolCalls?.length, 1);
  assert.deepEqual(step.toolCalls?.[0], {
    callId: 'call-stream-1',
    name: 'echo_msg',
    arguments: '{"msg":"hello"}',
  });
});
