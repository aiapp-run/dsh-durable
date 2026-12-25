# Writing Storage & Lifecycle Adapters

## Cloudflare Durable Objects (`@aiapp-dsh/dsh-durable-cloudflare`)

`adaptCloudflareDurableStorage(storage, keepAlive)` adapts `DurableObjectStorage` into:

- `sql`: forwards `storage.sql.exec`, `storage.transactionSync`, and `storage.sync()`.
- `kv`: forwards `storage.get`, `storage.put`, `storage.delete`, `storage.list`.
- `alarm`: forwards `storage.setAlarm` and `storage.deleteAlarm`.
- `clock`: `DurableScheduleClock` bound to `alarm` + `keepAlive` (`state.waitUntil`).

Pair with `DshDurableObjectHarness` (or `createDshDurableObjectRuntime` for full wiring):

1. Call `harness.blockConcurrencyWhile(() => ...)` during DO construction to initialize `DurableStorageBackend` and `DurableSessionPersistence`.
2. Forward DO `alarm()` to `harness.onAlarm()`.
3. Call `runtime.hibernate({ keepWakeup })` (or `harness.confirmWakeup()` + `harness.flush()`) before yielding to hibernation when timers/pending work exist.
4. Call `harness.flush()` on graceful shutdown (`createDshDurableObjectRuntime` wires `onFlush` to `sessionPersistence.flush()`).
5. When `state.acceptWebSocket` and `state.getWebSockets` are present on `state`, `createDshDurableObjectRuntime` exposes `runtime.websocketBridge` (`createHibernatableSessionBridge`) wired to `runtime.durableHarness` and `runtime.durableHarness.events` (`SessionEventStream`).
6. Pair `runtime` with `createDshDurableObjectFetchHandler({ runtime, authorize })` (or use `createDshDurableObjectController({ state, storage, authorize, turns })` as a single drop-in DO controller) to serve `/health`, `GET/POST /sessions`, `/sessions/:id`, `/sessions/:id/turns`, `/sessions/:id/turn`, `/sessions/:id/turns/resume`, `/sessions/:id/ws` (WebSocket upgrade with `?afterSeq=`), `/sessions/:id/fork`, `/sessions/:id/recover`, `GET /approvals/pending` (token-redacted), `POST /approvals/:id/{decide,cancel}`, and `POST /policy/reconcile`.
7. When bundling for Cloudflare Workers / `workerd`, enable `nodejs_compat` (`compatibility_flags = ["nodejs_compat"]`) because upstream `@deepseek-ai/dsh-session` imports `node:path`.

## Node SQLite (`@aiapp-dsh/dsh-durable-node`)

`createNodeSqliteHandle({ filename, wal, busyTimeoutMs })` wraps Node's built-in `node:sqlite` (`DatabaseSync`) with WAL mode, `busy_timeout`, `BEGIN IMMEDIATE` transactions, and `PRAGMA wal_checkpoint(PASSIVE)` on `sync()`. `createNodeDurableRuntime({ filename })` wires the full Cordis runtime (`Storage`, `DurableSessionPersistence`, `DurableCredentials` over `createNodeSqliteKvHandle`, `DurablePolicyService`, `DurableToolApprovalLedger`, and `DurableScheduleClock`), and `createNodeDurableHttpServer({ runtime })` exposes the REST + live SSE (`/sessions/:id/events`) + approvals/reconcile control plane.

## Browser (`@aiapp-dsh/dsh-durable-browser`)

- `acquireBrowserStorageLock(name)` uses `navigator.locks.request(name, { mode: 'exclusive', ifAvailable: true })` to prevent multi-tab split-brain corruption on OPFS/IndexedDB storage.
- `createIndexedDbKvHandle({ indexedDB, databaseName, storeName })` implements `DurableKvHandle` over browser IndexedDB with prefix cursor queries and prototype-key guards.
- `createDurableSessionClient({ url, ... })` connects to `HibernatableSessionBridge`, automatically reconnects with exponential backoff, sends `session/resume` with the latest `nextSeq` cursor, and deduplicates events monotonically.
