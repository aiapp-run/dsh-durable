# Writing Storage & Lifecycle Adapters

## Cloudflare Durable Objects (`@aiapp-dsh/dsh-durable-cloudflare`)

`adaptCloudflareDurableStorage(storage, keepAlive)` adapts `DurableObjectStorage` into:

- `sql`: forwards `storage.sql.exec`, `storage.transactionSync`, and `storage.sync()`.
- `kv`: forwards `storage.get`, `storage.put`, `storage.delete`, `storage.list`.
- `alarm`: forwards `storage.setAlarm` and `storage.deleteAlarm`.
- `clock`: `DurableScheduleClock` bound to `alarm` + `keepAlive` (`state.waitUntil`).

Pair with `DshDurableObjectHarness`:

1. Call `harness.blockConcurrencyWhile(() => ...)` during DO construction to initialize `DurableStorageBackend` and `DurableSessionPersistence`.
2. Forward DO `alarm()` to `harness.onAlarm()`.
3. Call `harness.confirmWakeup()` before yielding to hibernation when timers/pending work exist.
4. Call `harness.flush()` on graceful shutdown.

## Node SQLite (`@aiapp-dsh/dsh-durable-node`)

`createNodeSqliteHandle({ filename, wal, busyTimeoutMs })` wraps Node's built-in `node:sqlite` (`DatabaseSync`) with WAL mode, `busy_timeout`, `BEGIN IMMEDIATE` transactions, and `PRAGMA wal_checkpoint(PASSIVE)` on `sync()`. `createNodeDurableRuntime({ filename })` wires the full Cordis runtime (`Storage`, `DurableSessionPersistence`, `DurableCredentials` over `createNodeSqliteKvHandle`, `DurablePolicyService`, `DurableToolApprovalLedger`, and `DurableScheduleClock`).

## Browser (`@aiapp-dsh/dsh-durable-browser`)

- `acquireBrowserStorageLock(name)` uses `navigator.locks.request(name, { mode: 'exclusive', ifAvailable: true })` to prevent multi-tab split-brain corruption on OPFS/IndexedDB storage.
- `createIndexedDbKvHandle({ indexedDB, databaseName, storeName })` implements `DurableKvHandle` over browser IndexedDB with prefix cursor queries and prototype-key guards.
