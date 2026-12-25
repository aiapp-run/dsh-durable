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
5. When `state.acceptWebSocket` and `state.getWebSockets` are present on `state`, `createDshDurableObjectRuntime` exposes `runtime.websocketBridge` (`createHibernatableSessionBridge`) wired to `runtime.durableHarness` and `runtime.durableHarness.events` (`SessionEventStream`), and binds `keepAlive: work => state.waitUntil(work)` to `runtime.subagents` so `autoRun` subagent turns stay alive across request completion. Pass `schedulerConfig` / `subagentConfig` to configure `retentionMs`, `maxHistoryRecords`, and `maxDelegationDepth`, and `entityConfig` to configure changelog GC (`maxChangelogEntries`, `changelogRetentionMs`). Call `runtime.getWorkingSetStats()` to inspect active in-memory vs. SQLite-persisted counts and `coldBootMode` / `coldBootLoadedRows` for turns, scheduler tasks, and subagents.
6. Pair `runtime` with `createDshDurableObjectFetchHandler({ runtime, authorize })` (or use `createDshDurableObjectController({ state, storage, authorize, turns })` as a single drop-in DO controller) to serve `/health`, `GET/POST /sessions`, `GET/DELETE /sessions/:id`, `/sessions/:id/turns`, `/sessions/:id/turn`, `/sessions/:id/turns/resume`, `/sessions/:id/turns/cancel`, `/sessions/:id/queue`, `/sessions/:id/events/signal`, `/sessions/:id/tasks`, `GET/POST/DELETE /sessions/:id/schedules`, `/sessions/:id/subagents`, `/subagents/:id/{complete,fail}`, `/sessions/:id/compact`, `/sessions/:id/introspect`, `/sessions/:id/entities/:type(/:entityId)` (supporting `?index=&value=`), `/sessions/:id/entity-changes`, `/entities/:type(/:entityId)`, `/entity-changes` (tenant-scoped global entities & changelogs), `/sessions/:id/ws` (WebSocket upgrade with `?afterSeq=&afterEntitySeq=`), `/sessions/:id/fork`, `/sessions/:id/recover`, `GET /approvals/pending` (token-redacted), `POST /approvals/:id/{decide,cancel}`, and `POST /policy/reconcile`. Use `createDshDurableWorkerRouter({ namespace, authorize, shardStrategy })` (`shardStrategy`: `'session' | 'tenant' | 'workspace'`) in the Worker entrypoint to shard requests across DO instances with fail-closed tenant/session isolation (`ControlPlaneAuthScope`).
7. When bundling for Cloudflare Workers / `workerd`, enable `nodejs_compat` (`compatibility_flags = ["nodejs_compat"]`) because upstream `@deepseek-ai/dsh-session` imports `node:path`.

## Node SQLite (`@aiapp-dsh/dsh-durable-node`)

`createNodeSqliteHandle({ filename, wal, busyTimeoutMs })` wraps Node's built-in `node:sqlite` (`DatabaseSync`) with WAL mode, `busy_timeout`, `BEGIN IMMEDIATE` transactions, and `PRAGMA wal_checkpoint(PASSIVE)` on `sync()`. `createNodeDurableRuntime({ filename, schedulerConfig, subagentConfig, entityConfig })` wires the full Cordis runtime (`Storage`, `DurableSessionPersistence`, `DurableCredentials` over `createNodeSqliteKvHandle`, `DurablePolicyService`, `DurableToolApprovalLedger`, `DurableTaskScheduler`, `DurableSubagentCoordinator`, `DurableEntityStore` on `runtime.entityStore`, and `DurableScheduleClock`, plus `getWorkingSetStats()`), and `createNodeDurableHttpServer({ runtime })` exposes the REST + live SSE (`/sessions/:id/events`, supporting `?afterSeq=&afterEntitySeq=` and `event: entity/update`) + approvals/reconcile control plane.

## Browser (`@aiapp-dsh/dsh-durable-browser`)

- `acquireBrowserStorageLock(name)` uses `navigator.locks.request(name, { mode: 'exclusive', ifAvailable: true })` to prevent multi-tab split-brain corruption on OPFS/IndexedDB storage.
- `createIndexedDbKvHandle({ indexedDB, databaseName, storeName })` implements `DurableKvHandle` over browser IndexedDB with prefix cursor queries and prototype-key guards.
- `createDurableSessionClient({ url, ... })` connects to `HibernatableSessionBridge`, automatically reconnects with exponential backoff, sends `session/resume` with the latest `nextSeq` & `nextEntitySeq` cursors, delivers `session/delta`, monotonic `entity/update` (`onEntityUpdate`, `onEntitySyncTruncated`), & `presence/update`, and deduplicates events and entity changes monotonically.
- `createDurableControlPlaneClient({ baseUrl, headers, ... })` wraps the full HTTP control plane (`createSession`, `deleteSession`, `submitTurn`, `cancelTurn`, `enqueueInput`, `signalEvent`, `listSchedules`, `createSchedule`, `cancelSchedule`, `spawnSubagent`, `compactSession`, `introspect`, `listEntities`, `getEntity`, `putEntity`, `deleteEntity`, `listEntityChanges`, `listGlobalEntities`, `getGlobalEntity`, `putGlobalEntity`, `deleteGlobalEntity`, `listGlobalEntityChanges`, `decideApproval`, `reconcileToolCall`) with bounded JSON response parsing, `connectSession(sessionId, wsOptions)` WebSocket binding, `connectSessionSse(sessionId, sseOptions)` (`createDurableSseClient`, supporting auth headers, `afterEntitySeq`, `onEntityUpdate`, `onEntitySyncTruncated`, and fatal UTF-8 chunked decoding), and unified `subscribeSession(sessionId, { transport: 'ws' | 'sse' })`.
