# dsh-durable

Runtime-agnostic durable execution kernel, session event persistence, idempotency & tool-replay safety policy, and host adapters for `@deepseek-ai/dsh` (`0.4.0-alpha.2`).

## Why `dsh-durable`?

Inspired by [`@earendil-works/pi-durable`](https://github.com/earendil-works/pi), `dsh-durable` bridges official `@deepseek-ai/dsh` (which already provides Cordis, `dsh-session-checkpoint-policy`, `dsh-session-auto-resume`, and `ToolCallRecovery`) with production-grade durable runtimes such as Cloudflare Durable Objects, browser OPFS/Web Locks, and Node SQLite:

- **Runtime-agnostic core (`@aiapp-dsh/dsh-durable-core`)**: Zero `cloudflare:*`, zero `node:*`, zero DOM globals.
- **SQLite-backed `SessionPersistence`**: Implements `@deepseek-ai/dsh-session-persistence` (`SessionHandle`, single-writer lease, contiguous `seq` verification, `parentSource` seeded forks, `flush()` durability barrier) over any `DurableSqlHandle`, alongside `O(active)` working-set eviction and `O(active)` indexed cold boot (`coldBootMode`, `coldBootLoadedRows`) over `IndexedDurableStorageBackend` (`getWorkingSetStats()`).
- **Hibernation-safe primitives**: `DurableStorageBackend` (KV + quota + corrupt-row quarantine + indexed SQLite lookups + `dsh_storage_active_keys` active-key index), `DurableScheduleClock`, `DurableTaskScheduler` (one-shot `sleep`/`waitForEvent` plus recurring `interval` & 5-field UTC `cron` schedules), `DurableCredentials`, `BotPersistStore`, and `createDurableToolApprovalLedger` (persisted single-use approval grants).
- **Entity Changelog, Secondary Indexes & Zero-Gap Sync**: `DurableEntityStore` assigns strictly monotonic `entitySeq` values in `dsh_durable_entity_changelog`, maintains declarative secondary indexes (`indexes` → `dsh_durable_entity_indexes`, `queryByIndex`, `?index=&value=`), supports `afterEntitySeq` zero-gap catch-up over WebSocket & SSE, bounded GC (`entityConfig`: `maxChangelogEntries`, `changelogRetentionMs`) with `truncated` / `onEntitySyncTruncated`, and REST queries (`listEntityChanges`, `listGlobalEntityChanges`).
- **Idempotency & replay safety (`dsh-durable-policy`)**: `RequestIdempotencyStore` (`requestId` deduplication), `ToolReplayPolicyRegistry` (`sideEffect: 'read' | 'write' | 'destructive' | 'billing'` → `'auto' | 'verify' | 'never'`), and `ExternalOperationReconcilerRegistry`.

## Packages

| Package | Purpose | Target Runtime |
| --- | --- | --- |
| [`@aiapp-dsh/dsh-durable`](./packages/dsh-durable) | Unified entrypoint package: root `.` / `./core` / `./harness` / `./turn-runner` / `./scheduler` / `./subagent` / `./compaction` / `./observer` / `./dsh-adapters` / `./session-stream` / `./ws-protocol` / `./control-plane` / `./entities` re-export runtime-agnostic core; `./cloudflare`, `./browser`, `./node` expose runtime adapters | Any JS/TS runtime |
| [`@aiapp-dsh/dsh-durable-core`](./packages/dsh-durable-core) | Pure durable contracts, `DurableSessionPersistence`, `DurableEntityStore` (`commit(tx)`), `DurableTurnRunner`, `DurableTaskScheduler`, `DurableSubagentCoordinator`, `compactSession`, `DurableObserver`, `dsh-adapters`, `SessionEventStream`, `ws-protocol`, `control-plane`, KV/Clock/Credentials/Bot/Approval stores, `dsh-durable-policy` Cordis plugin | Any JS/TS runtime |
| [`@aiapp-dsh/dsh-durable-cloudflare`](./packages/dsh-durable-cloudflare) | `createDshDurableWorkerRouter`, `createDshDurableObjectController`, `createDshDurableObjectRuntime`, `createHibernatableSessionBridge`, & `createDshDurableObjectFetchHandler` | Cloudflare Workers / Durable Objects |
| [`@aiapp-dsh/dsh-durable-browser`](./packages/dsh-durable-browser) | Web Locks (`acquireBrowserStorageLock`), IndexedDB KV (`createIndexedDbKvHandle`), WebSocket client (`createDurableSessionClient`), fetch SSE client (`createDurableSseClient`), & HTTP+WS/SSE SDK (`createDurableControlPlaneClient`) | Browser / WebWorker |
| [`@aiapp-dsh/dsh-durable-node`](./packages/dsh-durable-node) | `createNodeSqliteHandle` (WAL `node:sqlite`), SQLite KV, `createNodeDurableRuntime`, & `createNodeDurableHttpServer` (HTTP + SSE) | Node.js (>=22.5) |

## Quick Start

```ts
import { DurableObject } from 'cloudflare:workers'
import { createDshDurableObjectController } from '@aiapp-dsh/dsh-durable/cloudflare'

export class AgentDurableObject extends DurableObject {
  private readonly durable = createDshDurableObjectController({ state: this.ctx, storage: this.ctx.storage })

  fetch(request: Request) { return this.durable.fetch(request) }
  webSocketMessage(ws: WebSocket, msg: string | ArrayBuffer) { return this.durable.webSocketMessage(ws, msg) }
  alarm() { return this.durable.alarm() }
}
```

## Verification

```bash
pnpm install
pnpm check:all
pnpm check:browser-bundle
pnpm verify:workerd
```

See [docs/ARCHITECTURE.md](./docs/ARCHITECTURE.md) and [docs/ADAPTERS.md](./docs/ADAPTERS.md) for design details.
