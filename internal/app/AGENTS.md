# APP PACKAGE KNOWLEDGE BASE

## OVERVIEW

`internal/app` is the service orchestration layer. It composes storage, provider adapters, placement routing, secret encryption, worker coordination, hooks, migrations, replication, metrics, and multipart operations.

## WHERE TO LOOK

| Task | Location | Notes |
|------|----------|-------|
| Service bootstrap | `service.go` | `NewService`, `Bootstrap`, adapter registration, worker startup. |
| Object lifecycle | `service.go` | `PutObject`, `GetObject`, `HeadObject`, `DeleteObject`. |
| Multipart business flow | `multipart.go` | Create/upload/list/complete/abort multipart records and temp parts. |
| Physical blobs | `blobs.go` | `writeBlob`, `discardBlob`, cleanup outbox worker, reference checks. |
| Replication queue | `replication_queue.go` | Replica statuses and worker loop. |
| Migration jobs | `migration.go` | Copy/move job validation and worker loop. |
| HTTP hooks | `hooks.go` | Hook validation, encrypted headers, retries, delivery worker. |
| Provider health | `provider_health.go` | Health list/check operations. |
| Metrics | `metrics.go` | Prometheus text output. |
| Audit | `audit.go` | Admin/destructive action events. |

## CONVENTIONS

- `NewService` owns composition. Add new provider adapters there with `provider.Entry(kind, adapter)`.
- `Bootstrap` upserts configured buckets and providers into the store; provider `SecretKey` is encrypted before persistence.
- Workers are started by `NewService` and stopped through `Service.Close`; run durable work through `runDurableWorker` so claim, recovery, metrics, cancellation, and wake-up behavior stay centralized.
- Database status transitions own work. Redis leases serialize only the short claim operation and must never be held during provider or hook I/O.
- Long-running work must heartbeat its claimed row so another instance cannot recover it while provider I/O is still active.
- Hook delivery is at-least-once. Receivers can deduplicate with `X-BucketMux-Delivery-ID`; never launch hook goroutines outside the tracked worker lifecycle.
- `PutObject` chooses a primary provider through the router, writes to the provider first, then indexes in `Store`.
- Every physical write has a generated key (`planBlob`, `provider.NewBlobKey`) and a durable write intent before any byte is uploaded, which the index commit must consume. Replication, migration and repair use `writeBlob`; `PutObject` records the intent together with its capacity reservation (`reserveCapacity`) and then calls `uploadBlob`.
- Delete providers through `Service.DeleteProvider`, which runs their due cleanups first.
- Index changes go through `Store.ApplyObjectChange`, `RelocateObject` or `CommitObjectReplica`: compare-and-swap on the object generation, with blob releases enqueued in the same transaction. A content change gets a new generation; relocating content (move, repair) keeps it.
- Background jobs update only the columns they own, conditional on the generation they read (`SetObjectReplicaStatus`, `UpdateObjectReplicaState`, `PutCurrentObjectAttributes`).
- Attribute changes go through `rewriteObjectAttributes`, which rewrites the current and version rows under their row locks, keeps each row's metadata and tags, and applies the strongest lock state to both. Plugin patches use `PutCurrentObjectAttributes`, which updates both rows too. `preserveAsVersion` writes nothing; commit its `VersionRefresh` with the index change.
- Background expiry passes `DeleteObjectOptions.Expected` and `ModifiedBefore`, and skips on `ErrExpectationFailed`.
- `uploadBlob` renews its intent while uploading, renews it again after the upload only when it is no longer fresh, and schedules a second delete after an ambiguous remote failure. Whatever consumes an intent checks it atomically and fails with `ErrBlobIntentLost`.
- `PutObject` has two write transactions: `ReserveProviderCapacityForBlob` (reservation plus intent) and `ApplyObjectChange` with `IntentID` and `Reservation` (index plus quota). `hotpath_test.go` enforces the budget of PUT and DELETE.
- `applyObjectChange` does not delete blobs: it wakes the cleanup worker. Tests that expect physical removal, or that assert a blob survived, call `RunDueBlobCleanups` first; it also waits for the running batch.
- Call `discardBlob` only when the commit did not report success; it reschedules the cleanup of a lost intent.
- Cleanup batches are serialised per provider (`cleanupLock`, keyed by provider ID). Nothing may wait for another provider's batch; the worker runs each provider's batches in their own goroutine.
- Reserve through `reserveCapacity`, which reclaims pending cleanups before accepting a refusal. `reclaimCapacity` has one bounded wait per write (5 s; 1 s before spilling over to a lower priority; none when an equal priority can take it), honours cancellation, and also waits for cleanups claimed elsewhere. Attempts refused without a full wait are reconsidered (`reclaimPassedOver`) within the same budget before the write returns no provider. It never cancels a claimed delete. A dead instance keeps its claim for `blobCleanupLease`, so writes needing those bytes are refused until then.
- Bucket settings are written conditionally: `SaveBucket` with a read `UpdatedAt` fails with `store.ErrBucketChanged`, read-modify-write callers use `ModifyBucket`, and lifecycle rules have a column-only compare-and-swap. `Bootstrap` writes a bucket only when `store.SameBucketSettings` reports a change, conditionally on what it read, and retries with jittered backoff (`bootstrapBucket`).
- Bucket placement routes writes: never write a new primary outside the shards. `PutObject` chooses through `Router.For(bucket.Placement)` (one scoped router per write; pass it to `reclaimModeFor` and `routerChooses`), and every change that makes content current takes its targets from `copyTargets` / `readCopyTargets` (`placement_targets.go`), never from `ReplicationProviderIDs` directly. A move must pass `refusePrimary`; move and repair pass the owed copies in `Relocation.ReplicaTargets`. The replication worker and copy migrations re-check accounts (`placedCopyRefusal`).
- Never drop an owed copy silently: a target that shares storage with the primary or another target still gets a row without a blob, which the worker refuses (`refuseObjectReplica`) until the accounts allow it. Resolve a shared storage alert only through `resolvePlacementTargetAlerts`, which re-checks the condition.
- Every commit that records copy targets sets a `store.PlacementGuard`; on `store.ErrPlacementChanged` recompute the targets and retry (`applyRestore` for restores). Test it with `beforeContentCommit`.
- Rendezvous shards are equally preferred (`AsPreferred`): a write never waits for pending cleanups while another shard can take it.
- Placed PUTs add no statement but one insert per replica target: the router's single provider listing is reused through `Accounts()`. `TestPlacedPutsStayWithinTheStatementBudget` enforces it.
- A nil placement in a save keeps the stored one (`domain.ResolvePlacement`); only `SetBucketPlacement` removes it. While set, `ReplicationProviderIDs` mirrors every replica target. Validate a placement only when it changes, also in `Bootstrap`, which only warns about an unchanged one, and keeps the stored placement when only stored providers make the file's invalid. `Bootstrap` applies providers before buckets.
- Validate new lifecycle rules with `domain.ValidateLifecycleRules`; stored legacy rules stay accepted.
- Object tags and bucket notifications go through `UpdateObjectTags` and `SetBucketNotifications`, which hold the validation shared by the S3 and admin APIs.
- `replace_plan.go` describes what replacing a provider, hook or plugin would lose. A new replaceable field must be compared there, and no secret value may appear in a description.
- `CompleteMultipartUpload` verifies `CompletionChecks` and part digests while assembling; the failure replaces `io.EOF`, so nothing is committed.
- Compare client conditions (`If-Match`, copy conditions) with `ClientETag()`, and send it in hooks and notifications. Integrity checks use `ChecksumSHA256`.
- Reads served by a provider or replica go through `asIndexed`, so every read path reports the indexed ETag, headers, size and dates.
- `OpenObject` reads a selected byte range through `provider.RangeReader` when available; `ObjectContent.Partial` says whether the body is already positioned.
- Write failures other than quota pause a provider for a limited time (`recordProviderWriteFailure`).
- Reads never create buckets; return `ErrNoSuchBucket`. Only writes use `ensureBucket`.
- Replication is asynchronous: primary object writes enqueue replica rows when bucket replication targets exist. Every change that makes content current (write, version restore, trash restore) passes `ReplicaTargets`.
- Replica retries are unlimited (`replicaRetryDelay`, then `replicaStaleRetryDelay` after 24 h). `failed` is reserved for copies that can never succeed (`failObjectReplicaPermanently`: the target provider is gone).
- A target that takes no writes (`takesWrites`, mirroring the reservation SQL) is not a failure: `deferReplicas` gives the attempt back and postpones its due copies. Whatever makes a provider usable again calls `wakeReplicas`.
- Replication pauses a target only through `recordReplicaWriteFailure`: credential and availability failures need a failing health test, throttling and quota a young row. One always-rejected object, or many, must not pause a healthy provider.
- Never resolve replica alerts after a copy: the store resolves them when a row that records a failure is removed (`takeReplicas`).
- Every replica read goes through `readWithFailover`: providers that are `readsUnlikely` come last, a failing primary after the healthy replicas. Version reads reach replicas only through `currentContentOfVersion` and `sameContentReplica`.
- `hotpath_test.go` also fixes the SQL statement count of PUT, GET, HEAD and DELETE on a basic bucket (`store.WithStatementCounter`). A feature that is off must not change it.
- Multipart and replicated uploads may spool to temp files under `Config.Server.DataDir`; always clean temp files.
- Copy migrations create `ObjectReplica`; move migrations rewrite the primary `ObjectRecord` and require confirmation.

## ANTI-PATTERNS

- Do not write unversioned content or delete without versioning without replacing the stored `null` version (`replacedNullVersion`).
- Do not call `Adapter.Delete` outside the blob cleanup path, and never write to an existing physical key.
- Do not add unconditional index writes. Tests of other packages build fixtures with `store/storetest`.
- Do not bypass `Service` from HTTP handlers for business operations unless the handler is intentionally doing store-only admin reads.
- Do not store plaintext provider secrets or hook headers; preserve encryption via `Secrets`.
- Do not add background work without cancellation, `workerWG`, and lease semantics.
- Do not make move migrations without exact `MigrationMoveConfirmationPhrase` = `Migrate permanently`.
- Do not assume local temp state is shared across replicas.

## TESTING NOTES

- Package tests construct real `Service` instances with `t.TempDir()` and SQLite.
- Run focused app tests with `go test ./internal/app -count=1 -v`.
- Related cross-package behavior may be tested through gateway/admin httptest suites.
