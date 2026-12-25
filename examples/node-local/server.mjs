import { fileURLToPath } from 'node:url';
import { readBoundedJsonResponse } from '../../packages/dsh-durable/dist/core.js';
import { createNodeDurableHttpServer, createNodeDurableRuntime } from '../../packages/dsh-durable/dist/node.js';

function createOpenAiCompatibleModel(config) {
  return {
    async generateStep({ events, signal, onDelta }) {
      const messages = [];
      for (const ev of events) {
        if (ev.type === 'user/message') {
          const text = ev.data.content.map(b => (b.type === 'text' ? b.text : '')).join('');
          messages.push({ role: 'user', content: text });
        } else if (ev.type === 'assistant/message') {
          const text = ev.data.message.content.map(b => (b.type === 'text' ? b.text : '')).join('');
          messages.push({ role: 'assistant', content: text });
        }
      }
      const endpoint = `${config.baseUrl.replace(/\/+$/, '')}/chat/completions`;
      const response = await fetch(endpoint, {
        method: 'POST',
        headers: {
          authorization: `Bearer ${config.apiKey}`,
          'content-type': 'application/json',
        },
        body: JSON.stringify({
          model: config.model,
          messages,
          stream: false,
        }),
        ...(signal !== undefined ? { signal } : {}),
      });
      if (!response.ok) {
        const err = new Error(`Upstream LLM failed with status ${response.status}`);
        Object.assign(err, { status: response.status });
        throw err;
      }
      const payload = await readBoundedJsonResponse(response, 1_048_576);
      const choices = typeof payload === 'object' && payload !== null ? Reflect.get(payload, 'choices') : undefined;
      const first = Array.isArray(choices) ? choices[0] : undefined;
      const msg = typeof first === 'object' && first !== null ? Reflect.get(first, 'message') : undefined;
      const content = typeof msg === 'object' && msg !== null ? Reflect.get(msg, 'content') : undefined;
      const text = typeof content === 'string' && content.length > 0 ? content : 'Empty model response.';
      onDelta?.({ channel: 'text', delta: text });
      return { text };
    },
  };
}

function createZeroKeyMockModel() {
  return {
    async generateStep({ sessionId, step, events, signal, onDelta }) {
      const logText = JSON.stringify(events);
      if (logText.includes('cancel-demo')) {
        onDelta?.({ channel: 'text', delta: 'working-until-cancelled ' });
        await new Promise((_resolve, reject) => {
          signal?.addEventListener('abort', () => reject(new Error('aborted')), { once: true });
        });
      }
      if (logText.includes('approve-demo') && step === 1) {
        onDelta?.({ channel: 'reasoning', delta: 'checking-approval ' });
        onDelta?.({ channel: 'text', delta: 'Deleting demo item...' });
        return {
          text: 'Deleting demo item...',
          toolCalls: [{ callId: `${sessionId}-call-${events.length}`, name: 'delete_item', arguments: '{"id":"demo-1"}' }],
        };
      }
      if (logText.includes('approve-demo') && step > 1) {
        onDelta?.({ channel: 'text', delta: 'Demo item deleted.' });
        return { text: 'Demo item deleted.' };
      }
      onDelta?.({ channel: 'reasoning', delta: 'thinking ' });
      onDelta?.({ channel: 'text', delta: 'Hello from dsh-durable node-local!' });
      return { text: 'Hello from dsh-durable node-local!' };
    },
  };
}

export async function startNodeLocalExample(options = {}) {
  const filename = options.filename ?? process.env.DSH_DURABLE_DB ?? ':memory:';
  const port = options.port ?? (process.env.DSH_DURABLE_PORT ? Number(process.env.DSH_DURABLE_PORT) : 0);
  const host = options.host ?? '127.0.0.1';
  const primaryToken = options.token ?? process.env.DSH_DURABLE_TOKEN ?? 'dev-token';
  const primaryTenant = options.tenantId ?? 'demo';
  const secondaryToken = options.secondaryToken;
  const secondaryTenant = options.secondaryTenantId ?? 'other';

  const apiKey = options.apiKey ?? process.env.OPENAI_API_KEY;
  const baseUrl = options.baseUrl ?? process.env.OPENAI_BASE_URL ?? 'https://api.openai.com/v1';
  const modelName = options.model ?? process.env.OPENAI_MODEL ?? 'gpt-4o-mini';

  const approvalTokens = new Map();

  const runtime = await createNodeDurableRuntime({
    filename,
    turns: {
      requireApproval: call => (call.name === 'delete_item' ? { v: 1, tool: call.name } : undefined),
      model:
        typeof apiKey === 'string' && apiKey.length > 0
          ? createOpenAiCompatibleModel({ apiKey, baseUrl, model: modelName })
          : createZeroKeyMockModel(),
      tools: {
        async execute({ name }) {
          return {
            isError: false,
            value: { ok: true, tool: name },
            content: [{ type: 'text', text: `Executed ${name}` }],
          };
        },
      },
    },
  });

  const originalIssue = runtime.approvals.issue.bind(runtime.approvals);
  runtime.approvals.issue = async req => {
    const grant = await originalIssue(req);
    approvalTokens.set(grant.id, grant.token);
    return grant;
  };

  const httpServer = createNodeDurableHttpServer({
    runtime,
    sseHeartbeatMs: 5000,
    authorize(req) {
      const auth = req.headers.authorization;
      if (auth === `Bearer ${primaryToken}`) {
        return { ok: true, tenantId: primaryTenant };
      }
      if (typeof secondaryToken === 'string' && secondaryToken.length > 0 && auth === `Bearer ${secondaryToken}`) {
        return { ok: true, tenantId: secondaryTenant };
      }
      return { ok: false, status: 401, error: 'unauthorized' };
    },
  });

  const listened = await httpServer.listen(port, host);
  return {
    url: listened.url,
    port: listened.port,
    runtime,
    getApprovalTokenForTest(approvalId) {
      return approvalTokens.get(approvalId);
    },
    async close() {
      await httpServer.close();
      await runtime.shutdown();
    },
  };
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const running = await startNodeLocalExample({ port: process.env.DSH_DURABLE_PORT ? Number(process.env.DSH_DURABLE_PORT) : 8787 });
  console.log(`dsh-durable node-local server listening on ${running.url}`);
  const shutdown = async () => {
    await running.close();
    process.exit(0);
  };
  process.on('SIGINT', () => void shutdown());
  process.on('SIGTERM', () => void shutdown());
}
