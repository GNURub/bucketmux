# Performance and tuning

BucketMux favors predictable correctness over bypassing its placement and durability layers. The optimizations in this document remove redundant local work while preserving quota reservations, write failover, checksums, replication, hooks, object protection, and the persistent object index.

## Single-instance baseline

The public single-instance backend remains:

```yaml
store:
  kind: sqlite
  sqlite:
    path: /data/switcher.db
    max_open_conns: 4
    max_idle_conns: 4
```

`store.kind: sqlite` uses the embedded Turso Database engine. Existing SQLite-compatible files continue to open in place; `turso` is deliberately not exposed as a configuration kind.

BucketMux initializes Turso in WAL mode and applies `synchronous=NORMAL`, foreign-key enforcement, and the busy timeout to every pooled connection. This retains crash-safe WAL semantics while avoiding full-sync serialization on every metadata commit.

The default connection pool is four open and four idle connections. Turso can serve concurrent reads, but conflicting writes are serialized by the database. A larger pool can therefore add scheduling and lock contention without improving a mixed S3 workload. Four is a conservative default, not a hard limit: measure with the production workload before changing it.

BucketMux opens one more connection, outside this pool, for writes.

## One writer at a time

The embedded database has one writer. A writer that finds it locked waits inside the Go driver, which retries in a loop: in a test, three blocked writers used 1.5 CPU seconds in 500 ms, held pooled connections that readers needed, and did not stop when their request was canceled. BucketMux therefore queues the writers of its process before they reach the engine, in arrival order, where waiting costs no CPU:

- a queued write stops when its request is canceled;
- it waits at most 5 seconds, the same bound as the busy timeout, and then fails with the same busy error;
- queued writes hold no connection, and the writer whose turn it is has its own, so neither reads nor writes wait for the other for a connection.

The queue orders only the writers of one process, which is all there can be: the engine locks the database file, so a second process fails to open it with a locking error instead of waiting. PostgreSQL is not affected.

A canceled request stops a statement only before it starts. A started statement runs to its end, so its reported result is what the database did.

An in-memory database (`:memory:`) is rejected at startup, because every connection would open a separate one.

Use Postgres rather than opening one embedded database file from multiple BucketMux processes. Postgres is the supported backend for multi-instance deployments and higher metadata-write concurrency.

## Upload data path

Every upload is first streamed into BucketMux's durable spool while its size and SHA-256 checksum are calculated. This spool is still required because placement can fail over between providers and every retry must read identical bytes.

The local-disk adapter implements the optional `PreparedPutAdapter` capability. When the spool and destination are on the same filesystem, it commits the prepared file with this sequence:

1. synchronize the spool file;
2. atomically rename it into the provider's object namespace;
3. reuse the already calculated size and SHA-256 as stored-object metadata.

This removes the former second userspace copy and second checksum pass for local uploads. It does not weaken durability: the file is synchronized before the rename, quota errors remain classified for placement failover, and all normal post-write indexing and replication steps still run.

If the rename returns `EXDEV` because the spool and destination are on different filesystems, BucketMux rewinds the spool and falls back to the normal streaming adapter contract. Remote and third-party adapters are unchanged unless they explicitly implement `PreparedPutAdapter`.

For the prepared path, place `server.data_dir` and the local provider's `settings.path` on the same filesystem. Separate mounts remain supported but use the fallback copy path.

## Reduced metadata writes

The object index avoids writes that cannot change state:

- a brand-new object does not attempt to delete embeddings from a previous generation;
- a brand-new object with no metadata, tags, version, retention, or legal hold does not create an empty attributes row;
- replica cleanup returns immediately when an object has no replicas.

Overwrites retain the full correctness path: stale embeddings are invalidated, explicit empty metadata/tags clear previous values, versions and protection are persisted, and replaced provider objects and replicas are cleaned up.

## Write transaction budget

The object hot paths have a budget of write transactions, enforced by `internal/app/hotpath_test.go`. It counts transactions, not time.

The budget holds only for a **basic bucket**: no versioning, no trash, no replication and no active hooks. Those features, WASM pipelines, failover to another provider and capacity reclaim add writes, which the test does not bound.

| Request | Write transactions in the request |
|---|---|
| PUT (new key or unversioned overwrite) | 2: capacity reservation with the blob write intent, then the index change with the quota commit |
| DELETE | 1: the index change, which also records the physical cleanup |

Neither this budget nor the writer queue brings performance back to the previous release; see [Measured against the previous release](#measured-against-the-previous-release).

The write intent is durable before any byte is uploaded. It is renewed while a long upload runs, and the index commit consumes it, which fails if the cleanup worker claimed it meanwhile.

Physical deletes run in the cleanup worker, which index changes wake at once. It gathers further wake-ups for 100 ms. Each provider has its own batches: up to 32 cleanups claimed in one transaction, up to 4 blobs deleted concurrently, and the results recorded together (at least once a second while deletes are slow). A slow provider does not delay the cleanups of another. Deleted bytes leave the provider and its quota after the response, when the cleanup has run.

A write that needs bytes held by pending cleanups reclaims them first, within one bounded wait that ends when the request is canceled:

| Alternative for the write | Longest wait |
|---|---|
| Another provider of the same priority | none |
| Only a lower priority provider | 1 s, after which that provider is not waited for again until one of its batches on this instance ends |
| None | 5 s |

The wait includes cleanups that are already running, here or on another replica. It bounds only the waiting: a claimed delete finishes on its own. The write transactions and provider reads around the wait are not part of the bound. Remaining limit: a replica that dies while holding a claim keeps it for the 5 minute lease, so writes that need exactly those bytes are refused until the lease ends. Deleting a provider also runs its pending cleanups first.

## Tuning guidance

| Workload | Recommendation |
|---|---|
| One process, local or modest remote object traffic | Keep `store.kind: sqlite` and the default `4/4` Turso pool. |
| Read-heavy single process | Increase the pool gradually only after measuring; watch tail latency and database lock time. |
| Write-heavy metadata traffic | Prefer Postgres if increasing the Turso pool does not improve throughput. |
| More than one BucketMux process | Use Postgres; do not share an embedded Turso file between processes. |
| Large local uploads | Keep spool and local-provider storage on the same filesystem to enable atomic rename. |
| Remote-provider uploads | Size `server.data_dir` for concurrent spools; failover may rewind and resend the file. |
| Vector search at ANN scale | Use Postgres with pgvector. Turso's native vector search is exact and bounded, not ANN. |

Connection overrides are available through `SQLITE_MAX_OPEN_CONNS` and `SQLITE_MAX_IDLE_CONNS`. The idle count must not exceed the open count. Changing either value should be treated as a benchmarked deployment setting rather than a universal optimization.

## Measuring regressions

Run the pinned local HTTP workload:

```bash
make test-k6
```

It uses Turso, a local-disk provider, 4 KiB objects, and a steady-state mix of 50% GET, 30% HEAD, 10% LIST, and 10% complete PUT/GET/DELETE lifecycles. Override concurrency and duration when exploring a deployment:

```bash
K6_VUS=50 K6_DURATION=2m make test-k6
```

The checked-in thresholds are regression guards for a local gateway, not production capacity claims. Test again with the intended disks, object sizes, network providers, replication policy, plugins, and encryption settings.

### Measured against the previous release

This release is **slower than the previous one** (`9127a8c`). The figures come from one laptop (8 logical CPUs, k6 2.2.0 on the same machine, which saturated the CPU), with the load of `make test-k6`, 10 virtual users, 20 s and `/dev/shm`. Three builds ran interleaved in five mirrored (ABBA) rounds, 10 runs each: the previous release, the release candidate without the writer queue (`b3e4b0d`) and the same with it. All 30 runs passed the thresholds without errors.

Each ratio is the median of the five per-round ratios:

| Measure | Without the queue / previous | With the queue / previous | With / without the queue |
|---|---|---|---|
| Operations per second (higher is better) | 0.71 | 0.82 | 1.20 |
| Server CPU per operation | 1.41 | 1.32 | 0.93 |
| p95 PUT | 1.72 | 1.27 | 0.69 |
| p95 GET | 1.56 | 1.24 | 0.77 |
| p95 HEAD | 1.61 | 1.23 | 0.74 |
| p95 DELETE | 1.69 | 1.22 | 0.68 |
| p95 LIST | 1.31 | 1.49 | 1.03 |

The queue did not improve p95 LIST: four rounds put it between 1.00 and 1.05 of the build without it, and one at 1.43. The laptop changed CPU speed between runs, by about 1.4x, so single runs and absolute numbers are not comparable; only the interleaved ratios are.

Without concurrency (one client, one request at a time) the queue changes nothing, and the server CPU per request shows what the new guarantees cost:

| Request | Previous release | This release | What it additionally does |
|---|---|---|---|
| GET of 4 KiB | 0.603 ms | 0.67 ms | reads four more columns |
| HEAD | 0.587 ms | 0.64 ms | reads four more columns |
| LIST of 100 keys | 3.067 ms | 4.0 ms | reads those four columns for each key; they hold the generation, client ETag and headers |
| PUT of 4 KiB | 2.420 ms | 2.9–3.0 ms | durable write intent and compare-and-swap commit |
| DELETE, with its cleanup | 1.347 ms | 3.7 ms | compare-and-swap, durable cleanup record, and a worker that checks that nothing references the blob before deleting it |

Weighted by the request mix of the load test, this is about 1.35x the CPU of the previous release, in line with the 1.32x measured under load. DELETE accounts for about half of the difference and LIST for about a fifth. PostgreSQL was not benchmarked.

GitHub Actions places only the k6 working directory on `/dev/shm`. This removes hosted-runner disk and `fsync` variance from the strict gateway regression gate; the local-provider test suite still exercises synchronized disk commits. Running `make test-k6` normally continues to use `${TMPDIR:-/tmp}` unless `K6_WORK_ROOT` is explicitly set.

The correctness paths behind these optimizations are covered by:

```bash
make test
make test-race
```

Specific tests verify prepared local commits, cross-feature object attributes, overwrite clearing, pool defaults, and the existing single/multiple-instance suites.

## Operational caveats

- An atomic rename is atomic only within one filesystem. The cross-device fallback is expected behavior, not an error.
- The local adapter synchronizes file contents before rename. Operators remain responsible for the durability guarantees of the underlying filesystem, volume, and host.
- Fewer empty metadata writes reduce database work but do not change the hydrated API result: missing attributes still read as empty/default attributes.
- Pool sizing cannot turn the embedded backend into a multi-instance database. Use Postgres for that boundary.
- WASM-derived objects and declarative copies use the same optimized upload path when placement selects a compatible local adapter.
