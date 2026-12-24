# dsh-durable

Runtime-agnostic durable execution kernel, session event persistence, idempotency & tool-replay safety policy, and host adapters for `@deepseek-ai/dsh` (`0.3.0-rc.2`).

## Why `dsh-durable`?

Inspired by [`@earendil-works/pi-durable`](https://github.com/earendil-works/pi), `dsh-durable` bridges official `@deepseek-ai/dsh` (which already provides Cordis, `dsh-session-checkpoint-policy`, `dsh-session-auto-resume`, and `ToolCallRecovery`) with production-grade durable runtimes such as Cloudflare Durable Objects, browser OPFS/Web Locks, and Node SQLite:

- **Runtime-agnostic core (`@aiapp-dsh/dsh-durable-core`)**: Zero `cloudflare:*`, zero `node:*`, zero DOM globals.
- **SQLite-backed `SessionPersistence`**: Implements `@deepseek-ai/dsh-session-persistence` (`SessionHandle`, single-writer lease, contiguous `seq` verification, `parentSource` seeded forks, `flush()` durability barrier) over any `DurableSqlHandle`.
- **Hibernation-safe primitives**: `DurableStorageBackend` (KV + quota + corrupt-row quarantine), `DurableScheduleClock`, `DurableCredentials`, `BotPersistStore`, and `createDurableToolApprovalLedger` (persisted single-use approval grants).
- **Idempotency & replay safety (`dsh-durable-policy`)**: `RequestIdempotencyStore` (`requestId` deduplication), `ToolReplayPolicyRegistry` (`sideEffect: 'read' | 'write' | 'destructive' | 'billing'` → `'auto' | 'verify' | 'never'`), and `ExternalOperationReconcilerRegistry`.

## Packages

| Package | Purpose | Target Runtime |
| --- | --- | --- |
| [`@aiapp-dsh/dsh-durable-core`](./packages/dsh-durable-core) | Pure durable contracts, `DurableSessionPersistence`, KV/Clock/Credentials/Bot/Approval stores, `dsh-durable-policy` Cordis plugin, reliability state machines | Any JS/TS runtime |
| [`@aiapp-dsh/dsh-durable-cloudflare`](./packages/dsh-durable-cloudflare) | `adaptCloudflareDurableStorage` and `DshDurableObjectHarness` (SQLite + Alarm + Hibernation lifecycle) | Cloudflare Workers / Durable Objects |
| [`@aiapp-dsh/dsh-durable-browser`](./packages/dsh-durable-browser) | Web Locks exclusive writer lock (`acquireBrowserStorageLock`) | Browser / WebWorker |

## Quick Start

```ts
import { Context } from '@deepseek-ai/cordis'
import {
  applyDurableToolReplayHook,
  openDurablePolicyRuntime,
} from '@aiapp-dsh/dsh-durable-core'
import {
  adaptCloudflareDurableStorage,
  DshDurableObjectHarness,
} from '@aiapp-dsh/dsh-durable-cloudflare'

const adapted = adaptCloudflareDurableStorage(state.storage, (p) => state.waitUntil(p))
const harness = new DshDurableObjectHarness({ state, clock: adapted.clock })

const ctx = new Context()
const backend = adapted.createStorageBackend()
const persistence = adapted.createSessionPersistence(ctx)
const policy = await openDurablePolicyRuntime(backend)
applyDurableToolReplayHook(ctx, policy.toolReplay)
```

## Verification

```bash
pnpm install
pnpm check:all
```

See [docs/ARCHITECTURE.md](./docs/ARCHITECTURE.md) and [docs/ADAPTERS.md](./docs/ADAPTERS.md) for design details.
