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

## Node SQLite (`node:sqlite` / `better-sqlite3`)

Any SQLite driver supporting prepared statements and `BEGIN IMMEDIATE ... COMMIT` can implement `DurableSqlHandle`:

- `sql.exec(query, ...bindings).toArray()` → `db.prepare(query).all(...bindings)` (or `.run(...)` when no rows are returned).
- `transactionSync(closure)` → `BEGIN IMMEDIATE` / `COMMIT` / `ROLLBACK` around `closure()`.
- `sync()` → `Promise.resolve()` (when synchronous WAL/fsync is already completed on commit).

## Browser (`@aiapp-dsh/dsh-durable-browser`)

`acquireBrowserStorageLock(name)` uses `navigator.locks.request(name, { mode: 'exclusive', ifAvailable: true })` to prevent multi-tab split-brain corruption on OPFS/IndexedDB storage.
