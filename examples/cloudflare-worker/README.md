# `cloudflare-worker` Example

Minimal Cloudflare Workers + Durable Objects SQLite template using `createDshDurableWorkerRouter` and `createDshDurableObjectController`.

## Local Dev / Deploy

```bash
npx wrangler dev -c examples/cloudflare-worker/wrangler.jsonc
npx wrangler deploy -c examples/cloudflare-worker/wrangler.jsonc
```

Set `DSH_DURABLE_AUTH_TOKEN` via `wrangler secret put DSH_DURABLE_AUTH_TOKEN` (fail-closed `503` when unset).
