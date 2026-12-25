# `node-local` Example

Minimal local SQLite + HTTP/SSE durable agent server using `@aiapp-dsh/dsh-durable/node` and `@aiapp-dsh/dsh-durable/browser`.

## Run Server

```bash
DSH_DURABLE_PORT=8787 DSH_DURABLE_TOKEN=dev-token node examples/node-local/server.mjs
```

Optional OpenAI-compatible LLM (defaults to zero-key streaming mock model):

```bash
OPENAI_API_KEY=... OPENAI_BASE_URL=https://api.openai.com/v1 OPENAI_MODEL=gpt-4o-mini node examples/node-local/server.mjs
```

## Run Smoke Test

```bash
node --test examples/node-local/smoke.test.mjs
```
