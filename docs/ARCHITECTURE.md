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
- **`createDurableHarness`** (`@aiapp-dsh/dsh-durable-core/harness`): high-level facade offering fault-isolated multiplayer `subscribe` / `subscribeSession`, cursor-based `events` (`SessionEventStream` zero-gap catch-up + live fan-out), idempotent `submit`, checkpoint `forkSession` (automatically closing open turns/dangling tool calls), and `recoverSession` (`applyRepair`).
- **`createHibernatableSessionBridge`** (`@aiapp-dsh/dsh-durable-cloudflare/websocket-bridge`): bridges Cloudflare DO Hibernatable WebSockets (`acceptWebSocket`, `getWebSockets`, `serializeAttachment`) with `SessionPersistence` catch-up, live deduplicated broadcasting, and `session/resume`.
- **`createDshDurableObjectRuntime`** (`@aiapp-dsh/dsh-durable-cloudflare`): composes `Storage`, `DurableStorageBackend`, `DurableSessionPersistence`, `DurableCredentials`, `DurablePolicyService`, `DurableToolApprovalLedger`, `DurableHarness`, and `DurableScheduleClock` inside `blockConcurrencyWhile` with a single `hibernate()` teardown barrier.
- **`createDurableTurnRunner`** (`@aiapp-dsh/dsh-durable-core/turn-runner`): coordinates idempotent `submitTurn`, streaming `SessionEventStream` persistence, `ToolReplayPolicyRegistry` blocking, `DurableToolApprovalLedger` pause/redemption, and `resumeTurn` / `scheduleResume` wakeup recovery.
- **`dispatchControlPlaneRequest`** (`@aiapp-dsh/dsh-durable-core/control-plane`): runtime-agnostic control-plane dispatcher shared by `createDshDurableObjectFetchHandler` / `createDshDurableObjectController` (`@aiapp-dsh/dsh-durable-cloudflare`) and `createNodeDurableHttpServer` (`@aiapp-dsh/dsh-durable-node`), exposing `/health`, `/sessions`, `/sessions/:id/turns`, `/sessions/:id/turn`, `/sessions/:id/turns/resume`, `/sessions/:id/fork`, `/sessions/:id/recover`, token-redacted `/approvals/*`, and `/policy/reconcile`.
