# Architecture

`dsh-durable` separates **durable execution semantics** (`@aiapp-dsh/dsh-durable-core`) from **host runtime bindings** (`@aiapp-dsh/dsh-durable-cloudflare`, `@aiapp-dsh/dsh-durable-browser`, `@aiapp-dsh/dsh-durable-node`), and exposes them through the unified barrel package `@aiapp-dsh/dsh-durable` (`.` / `./core` / `./harness` / `./session-stream` / `./ws-protocol` / `./control-plane` remain runtime-agnostic while `./cloudflare`, `./browser`, `./node` re-export each runtime adapter).

## 1. Host-Agnostic Core Contracts (`contracts.ts`)

`dsh-durable-core` defines four minimal structural interfaces instead of importing platform SDKs:

- `DurableSqlHandle`: synchronous `sql.exec<T>(query, ...bindings).toArray()`, `transactionSync(closure)`, and async `sync()`. Matches Cloudflare DO SQLite storage and wraps `node:sqlite` or WASM SQLite cleanly.
- `DurableKvHandle`: `get`, `put`, `delete`, `list({ prefix })`.
- `DurableAlarmHandle`: `setAlarm(scheduledTime)` and `deleteAlarm()`.
- `DurableLockHandle`: `release()` for exclusive writer coordination (e.g., Web Locks).

## 2. `DurableSessionPersistence` (`session-persistence.ts`)

Implements `@deepseek-ai/dsh-session-persistence` (`ctx.sessionPersistence`) on top of `DurableSqlHandle`:

- `dsh_durable_sessions`: stores immutable `SessionHeader` JSON, `version`, `inherited_event_count`, `event_count`, `size_bytes`, monotonic `revision`, `created_at`, `updated_at`.
- `dsh_durable_session_events`: stores `(session_id, seq)` primary-keyed `SessionEvent` JSON rows.
- **Single-writer ownership**: only one `write` handle per `sessionId` can be active at a time (`SessionAlreadyOwnedError` on conflict); `read` handles never block or acquire write ownership.
- **Fail-closed format & vocabulary checks**: `assertVersion` runs before decoding stored events, and `validateStoredEvents` rejects unknown non-ignorable event types.
- **Durability barrier**: `append` writes contiguously inside `transactionSync`; `flush()` (per-handle or service-wide) awaits `storage.sync()`.

## 3. Hibernation-Safe Tool Approvals (`tool-approval.ts`)

`createDurableToolApprovalLedger(backend)` stores grants in a `KvUnit` (`approvals` table) with serializable UUID tokens and `expiresAt` timestamps:

- Survives process restarts or Durable Object hibernation (`open()` rehydrates pending grants and expires overdue entries).
- Enforces single-use atomic consumption (`approved -> consumed`, second `redeem` throws `already-consumed`).

## 4. Idempotency & Tool Replay Safety (`durable-policy-plugin.ts`)

- **`RequestIdempotencyStore`**: deduplicates external submissions by `requestId` + payload `fingerprint` (`admitted` vs `duplicate` in-flight/completed).
- **`ToolReplayPolicyRegistry`**: maps `sideEffect` declarations to replay policies:
  - `'read'` → `'auto'` (safe to re-run after crash)
  - `'write'` → `'verify'` (blocks blind replay after crash until reconciled)
  - `'destructive'` / `'billing'` → `'never'` (blocks replay after crash with `TOOL_REPLAY_BLOCKED` until explicit reconciliation receipt via `markReconciled`)
- **`DurablePolicyService`** (`ctx.durablePolicy`): YAML-configurable Cordis `Service` (`static inject = ['storage']`) that mounts `RequestIdempotencyStore`, `ToolReplayPolicyRegistry`, and `ExternalOperationReconcilerRegistry`, attaches `tools/execute` replay protection, and closes cleanly on `ctx.stop()`.
- **`createDurableHarness`** (`@aiapp-dsh/dsh-durable-core/harness`): high-level facade offering fault-isolated multiplayer `subscribe` / `subscribeSession`, cursor-based `events` (`SessionEventStream` zero-gap catch-up + live fan-out + ephemeral `session/delta`), idempotent `submit`, checkpoint `forkSession` (automatically closing open turns/dangling tool calls), and `recoverSession` (`applyRepair`).
- **`createHibernatableSessionBridge`** (`@aiapp-dsh/dsh-durable-cloudflare/websocket-bridge`): bridges Cloudflare DO Hibernatable WebSockets (`acceptWebSocket`, `getWebSockets`, `serializeAttachment`) with `SessionPersistence` catch-up, live deduplicated broadcasting, ephemeral `session/delta` fan-out, multiplayer `presence/set` / `presence/update` + disconnect cleanup, and `session/resume`.
- **`createDshDurableObjectRuntime`** (`@aiapp-dsh/dsh-durable-cloudflare`): composes `Storage`, `DurableStorageBackend`, `DurableSessionPersistence`, `DurableCredentials`, `DurablePolicyService`, `DurableToolApprovalLedger`, `DurableHarness`, `DurableTaskScheduler`, `DurableSubagentCoordinator`, `DurableTurnRunner`, and `DurableScheduleClock` inside `blockConcurrencyWhile` with a single `hibernate()` teardown barrier, forwarding `schedulerConfig` / `subagentConfig` and wiring `keepAlive` to `state.waitUntil` (also mirrored in `@aiapp-dsh/dsh-durable-node` with `schedulerConfig` / `subagentConfig`).
- **`createDurableTaskScheduler`** (`@aiapp-dsh/dsh-durable-core/scheduler`): persisted `resume_turn`, `sleep`, and `wait_for_event` task table backed by `StorageBackend.kv`, wired to Cloudflare DO `controller.alarm()` and Node `setTimeout` alarms so cold-evicted instances auto-resume and signal external events cleanly.
- **`createDurableTurnRunner`** (`@aiapp-dsh/dsh-durable-core/turn-runner`): coordinates idempotent `submitTurn`, token-level `onDelta` streaming, `SessionEventStream` persistence, `ToolReplayPolicyRegistry` blocking, `DurableToolApprovalLedger` pause/redemption, cooperative `cancelTurn` (revoking `pendingRetryTaskId` on `retrying` turns as well as active suspension/approval tasks), persistent `enqueueInput` (`steer` / `follow_up` queue), `autoCompact` (by `maxSurfaceEvents` or content-volume `maxSurfaceChars`), and `resumeTurn` / `scheduleResume` wakeup recovery.
- **`createDurableSubagentCoordinator`** (`@aiapp-dsh/dsh-durable-core/subagent`): idempotently forks `origin: 'subagent'` child sessions keyed by `(parentSessionId, subagentKey)`, registers optional `wait_for_event` tasks, tracks `keepAlive` promises for `autoRun: true` background execution, and signals waiting parents on `complete` / `fail` / `cancel`.
- **`compactSession`** (`@aiapp-dsh/dsh-durable-core/compaction`): atomically compacts active surface ranges using `surfaceOp: { op: 'replace', startSeq, endSeq }` and `sourceEventSeqs`, validated via `@deepseek-ai/dsh-session` `adoptSessionEvent`.
- **`emitDurableTrace` / `DurableObserver`** (`@aiapp-dsh/dsh-durable-core/observer`): fault-isolated structured tracing across turns, model steps, tool executions/blocks, scheduler wakes, compactions, and subagents.
- **`createDshLlmTurnAdapter` / `createDshToolExecutorAdapter`** (`@aiapp-dsh/dsh-durable-core/dsh-adapters`): production adapters bridging `@deepseek-ai/dsh-llm` streaming chunks (`text-delta`, `reasoning-delta`, `tool-call-delta`, `usage`, `finish` → `RetryableModelError`) and `@deepseek-ai/dsh-tools` `ToolsService` execution (plus `sleep`/`wait_for_event` suspension hooks) onto `DurableTurnRunner` with persisted exponential backoff (`retryPolicy`) and automatic surface compaction (`autoCompact`).
- **`createDurableEntityStore` / `defineDurableEntity`** (`@aiapp-dsh/dsh-durable-core/entities`): SQLite-backed transactional entity store sharing `DurableSqlHandle` with `DurableSessionPersistence`. `commit(tx)` enforces synchronous callbacks at compile-time and runtime, updates `dsh_durable_entities` (with schema versioning, `migrate`, CAS `expectedRev`) and `dsh_durable_session_events` (including official `plugin:*` `ignorable: true` records) in a single ACID transaction, clones/isolates entities on `forkSession`, purges session-scoped entities on `DELETE /sessions/:id`, integrates with tool `applyEntities` hooks, and fans out `entity/update` frames over WS and SSE.
- **`dispatchControlPlaneRequest`** (`@aiapp-dsh/dsh-durable-core/control-plane`): runtime-agnostic control-plane dispatcher shared by `createDshDurableObjectFetchHandler` / `createDshDurableObjectController` (`@aiapp-dsh/dsh-durable-cloudflare`) and `createNodeDurableHttpServer` (`@aiapp-dsh/dsh-durable-node`), exposing `/health`, `/sessions`, `DELETE /sessions/:id` (cascading turn abort, scheduler/subagent/approval/entity/event cleanup), `/sessions/:id/entities/*`, `/sessions/:id/turns`, `/sessions/:id/turn`, `/sessions/:id/turns/resume`, `/sessions/:id/turns/cancel`, `/sessions/:id/queue`, `/sessions/:id/events/signal`, `/sessions/:id/tasks`, `/sessions/:id/subagents`, `/subagents/:id/complete`, `/subagents/:id/fail`, `/sessions/:id/compact`, `/sessions/:id/introspect`, `/sessions/:id/fork`, `/sessions/:id/recover`, token-redacted `/approvals/*`, and `/policy/reconcile`, with fail-closed `ControlPlaneAuthScope` (`tenantId`, `allowedSessionIds`, `canAccessSession`, `isSessionAuthorized`) across HTTP, WS, and SSE.
- **`createDshDurableWorkerRouter`** (`@aiapp-dsh/dsh-durable-cloudflare/worker-router`): Worker-level DO sharding router (`shardStrategy: 'session' | 'tenant' | 'workspace'`) that validates `sessionId` (`validateRouterSessionId`), enforces `ControlPlaneAuthScope` fail-closed before dispatch, and routes `/sessions/:id/*` (including WS upgrades) and `POST /sessions` deterministically to `namespace.idFromName(...)` (defaulting `tenant` strategy to single-SQLite-ACID per-user DOs).
- **`createDurableControlPlaneClient` / `createDurableSseClient` / `DurableControlPlaneHttpError`** (`@aiapp-dsh/dsh-durable-browser/control-plane-client`, `./sse-client`, & `@aiapp-dsh/dsh-durable/browser`): zero-`node:*` browser SDK wrapping all control-plane HTTP endpoints (with bounded JSON reads, `AbortSignal`, `deleteSession`, and custom auth headers), `connectSession` (WebSocket), `connectSessionSse` (fetch streaming SSE with `Authorization` headers, fatal UTF-8 chunked decoding, and bounded frame parsing), and unified `subscribeSession({ transport: 'ws' | 'sse' })`.
