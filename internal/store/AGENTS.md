# STORE PACKAGE KNOWLEDGE BASE

## OVERVIEW

`internal/store` is the persistent metadata layer for providers, buckets, objects, replicas, multipart uploads, hooks, migrations, audit events, and usage. The public single-instance backend is named SQLite and is executed by embedded Turso Database; Postgres is used for multi-instance deployments. The old SQLite driver is not linked.

## WHERE TO LOOK

| Task | Location | Notes |
|------|----------|-------|
| Open DB | `store.go` | `OpenConfig`, public `OpenSQLite`, internal-engine `OpenTurso`, `OpenPostgres`. |
| Schema migrations | `store.go:migrate` | Creates tables/indexes and adds legacy columns. |
| SQL dialect handling | `store.go:rebind` | `?` placeholders become `$N` for Postgres. |
| Provider/bucket/object CRUD | `store.go` | `UpsertProvider`, `UpsertBucket`, `UpdateBucket`; `GetObjectWithProvider` is the joined gateway hot path. |
| Test fixtures | `fixtures_test.go`, `storetest/` | Unconditional writes exist only in test files; other packages use `storetest`. |
| One-time data upgrades | `upgrades.go` | Recorded in `schema_upgrades`. |
| Statement budget | `statement_counter.go` | Counts the statements of one context for tests. Only `tursoConn` counts; pass the request context to every request-path statement. |
| Multipart staging | `multipart_staging.go`, `multipart_listing.go` | Staged-byte bound, expiry, keyset listing. |
| Atomic index changes | `object_changes.go` | Generation compare-and-swap; releases blobs in the same transaction. |
| Lock-state CAS | `lockstate.go` | Conditional version delete/restore/refresh and the locked `RewriteObjectAttributes`. |
| Inventory import | `tombstones.go` | `ImportObject` is atomic with usage and checks tombstones and cleanups. |
| Bucket deletion | `bucket_delete.go` | Emptiness check under the bucket row lock; `requireBucket` guard for writers. |
| Version paging | `version_listing.go` | `VersionsByKey` never splits the versions of a key. |
| Cleanup outbox | `blobs.go` | `blob_cleanups` intents, claims, quota release, reference candidates. |
| Worker claims | `store.go` | Atomic hook/replica/migration claims plus stale-running recovery. |
| Multipart records | `store.go` | `CreateMultipartUpload`, `ListMultipartParts`, cleanup. |
| Hooks/audit/usage | `store.go` | Hook deliveries, audit log, provider usage. |

## CONVENTIONS

- Write SQL with `?` placeholders only; call `s.exec`, `s.query`, or `s.queryRow` so Postgres rebinding happens.
- Schema migration runs at startup; additions currently use `CREATE TABLE IF NOT EXISTS` and `addColumnIfMissing`.
- Upserts use `ON CONFLICT ... DO UPDATE` patterns that must remain Turso/Postgres compatible.
- Timestamps are stored as RFC3339Nano strings.
- Byte, size and quota columns are `BIGINT`; list new ones in `byteColumns` for the PostgreSQL upgrade. Cast bare parameters compared with integer literals (`CAST(? AS BIGINT) <= 0`), or PostgreSQL infers `int4`.
- `Relocation.ReplicaTargets` (move and repair under a bucket placement) inserts only missing replica rows, in the relocation transaction; it never resets an existing one.
- `ObjectChange.Placement` and `Relocation.Placement` fail a commit with `ErrPlacementChanged`; for `ObjectChange` the bucket check reads it, at no extra statement. `DeleteProvider` refuses a provider that any placement names, and every bucket write that stores a placement locks the providers it newly names in its transaction (`writeBucketPlacement`, `ErrPlacementProviderMissing`), so neither side misses the other.
- `objects.generation` and `object_replicas.generation` are empty on rows from older releases, so the compare-and-swap also matches location and ETag.
- Booleans are stored as integer `0/1` via `boolToInt`.
- JSON/array/map fields are TEXT columns ending in `_json`.
- Encrypted secrets use `secret_encrypted` or `headers_encrypted`; encryption happens in `app`, not store.
- Not-found reads return exported sentinel `ErrNotFound`.
- Turso defaults to a bounded 10-open/10-idle pool; keep it configurable.
- Store-side caps matter: object listing caps at 1000; hook deliveries cap at 200; migration lists cap at 100.
- Durable workers claim with conditional `pending -> running` updates. Every new running state needs a conditional heartbeat and a stale recovery query.

## ANTI-PATTERNS

- Do not add a row to a bucket without calling `requireBucket` in the same transaction, after its first write; `DeleteBucket` relies on it. New bucket-bound tables also belong in `bucketContents`.
- Do not order or compare keys with plain `key` in listings; use `keyColumn()` (PostgreSQL needs `COLLATE "C"`). Do not match prefixes with `LIKE`.
- `s3_etag` is empty on older rows. Moving content must keep the computed `ClientETag()`, never a raw provider ETag.
- `objects.attributes_blob` names the content that `s3_etag` and `headers_json` describe; every statement that writes the content columns must write it, or reads ignore both.
- Do not change or destroy retention or legal hold with an unconditional write: every such write compares the lock state its author read.
- `object_attributes` rows are removed with their `objects` row, so check them after taking the row lock and before deleting or swapping it.
- Lock the current `objects` row before version and replica rows, also in data upgrades.
- Delete `object_replicas` rows through `takeReplicas`: it resolves the alert of a row with `failed_since`, and only such a row may have an open one.
- The Turso planner prefers an index with as many or more equality columns even when it matches far more rows: an index on `object_replicas(provider_account_id, status, ...)` took over single-row statements and the upgrade's `NOT EXISTS`. Do not add one; `defer`/`wake` use `idx_object_replicas_due`. After adding any index, run `plans_test.go` and add new statements on `object_replicas` or `alerts` to it.
- The claim queries (`claimNewReplicasQuery`, `claimDueReplicasQuery`) each need their index; `replica_claim_test.go` checks both plans. Compare `next_attempt_at` with `<=` only (an empty value sorts first); an `OR` defeats the index.
- Do not remove a row that references a blob without enqueueing its cleanup in the same transaction.
- Start write transactions with `s.begin` or `s.inTx` so that `WriteTransactions` counts them; the hot paths have a tested budget.
- Write only through `s.exec`, `s.inTx` or `s.begin` (and `defer end()`): they queue on `writeGate`, because a writer blocked inside the Turso driver busy-spins. Never call one of them while a write transaction is open (including from a callback run inside it) or with `*sql.Rows` still open: the first waits for itself until the busy timeout, the second keeps a pooled reader connection busy while it queues, which starves readers.
- Open every Turso pool with `newTursoDB`, never `sql.Open("turso", ...)`. tursogo rechecks the context after a statement ran, so a context ending then leaves `BEGIN`'s transaction open (later writes are acknowledged and lost) or reports a committed write as failed. `tursoConn` checks it only before a statement starts and discards connections whose transaction state is unknown. Do not hand-write `BEGIN` or `SAVEPOINT`; use `s.begin`.
- Do not use `:memory:` with Turso: every connection gets its own database, and `openTurso` rejects it.
- Lock `blob_cleanups` rows before `provider_accounts` rows, and several rows of either table in ID order. `ApplyObjectChange` commits its reservation last.
- Start transactions with a write to avoid read-to-write upgrades.
- Do not use Postgres-only SQL unless Turso compatibility is intentionally changed everywhere.
- Do not add raw `$1` placeholders; `rebind` is the portability layer.
- Do not silently add columns without considering both dialects and startup migration behavior.
- Do not parse timestamps as local time; keep UTC/RFC3339Nano semantics.
- Do not introduce a second persistence path for object index state.

## TESTING NOTES

- Run store tests with `go test ./internal/store -count=1 -v`.
- Postgres integration is gated: `BUCKETMUX_RUN_POSTGRES_INTEGRATION=1 POSTGRES_DSN="postgres://..." go test ./internal/store -run TestPostgresStoreIntegration -count=1 -v`.
- `postgres_test.go` validates placeholder rebinding; keep it updated when query conventions change.
