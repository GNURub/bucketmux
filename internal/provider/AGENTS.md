# PROVIDER PACKAGE KNOWLEDGE BASE

## OVERVIEW

`internal/provider` contains the storage adapter boundary and concrete backends. Adapters hide local disk, S3-compatible APIs, Azure Blob, Cloudinary, and Vercel Blob behind one object contract used by `app.Service`.

## WHERE TO LOOK

| Task | Location | Notes |
|------|----------|-------|
| Adapter contract | `provider.go` | `Adapter`, `Registry`, `Entry`, `Get`. |
| Local disk | `local.go` | Filesystem storage under configured provider path; resolves both blob layouts. |
| Blob keys | `blobkey.go` | Generated key layout, reserved prefixes, `BlobLocator`, `RemoteBucketResolver`, path confinement. |
| S3-compatible | `s3compat.go` | AWS/R2/MinIO/SeaweedFS-style backend, SigV4, multipart. |
| Azure Blob | `azure_blob.go` | Shared-key signing, block uploads. |
| Read deadlines | `read_timeout.go` | `do` bounds the response-header wait of GET and HEAD. |
| Secret redaction | `redact.go` | Error and health texts never carry URL credentials. |
| Transfers | `transfer.go` | Shared transport, control deadlines, stall watchdog, ranges, part planning. |
| Cloudinary | `cloudinary.go` | Non-S3 media API adapter. |
| Vercel Blob | `vercel_blob.go` | Vercel Blob REST API adapter and path/header rules. |
| Health checks | `health.go` | Provider health helpers. |

## CONVENTIONS

- Every adapter implements `Put`, `Get`, `Head`, `Delete`, and `Health`.
- Register new adapters in `internal/app/service.go` via `provider.Entry(domain.ProviderKindX, provider.NewXAdapter())`.
- `app.Service` always passes a generated `PutObjectInput.RemoteKey`; adapters store it verbatim and must not derive names from `Key`.
- Adapters implement `BlobLocator` so that cleanup can compare physical locations. Return 404 as `*Error` with `StatusCode` so that `IsNotFound` works; repair rewrites only on that proof.
- S3-compatible `Delete` treats a 404 as success only when the error code is `NoSuchKey`; `NoSuchBucket` stays an error.
- Local records with generated keys resolve under the persisted `RemoteBucket`; older rows resolve under the logical bucket.
- Provider kinds are defined in `internal/domain/types.go`.
- Provider settings are string maps; common routing keys are consumed by `internal/router`, backend-specific keys stay in adapters.
- Local provider rejects path traversal; object keys must never escape the configured root.
- Vercel Blob pathnames reject unsafe paths and use API-specific headers such as `X-Api-Version`, `X-Vercel-Blob-Access`, and `X-Allow-Overwrite`. Access defaults to private; the token goes only to hosts accepted by `vercelTokenAllowed`.
- Cloudinary writes raw assets; image assets of older releases stay readable and deletable. Delete tries candidate asset types because cleanup records carry no delivery URL.
- Send requests through `do` or `sendTransfer`, never `client.Do`, so that reads can fail over quickly.
- Errors returned without an `*Error` around them must go through `redactError` if they can quote a URL.
- Never set `http.Client.Timeout`. Use `controlContext` for requests without object content and `sendTransfer` for the rest. Build upload bodies with `setUploadBody`: it sends `Content-Length: 0` for empty objects and never closes the source that failover rewinds.
- Optional capabilities: `RangeReader`, `UsageReporter`, `PreparedPutAdapter`, `ObjectLister`.
- Return `*Error` for every remote failure. `StatusCode` 404 means the blob is missing, so a missing store or container must not carry it.
- `StoredObject` must return the remote bucket/key, size, content type, ETag, and checksum when available.

## ANTI-PATTERNS

- Do not add provider-specific behavior to `app.Service` if it belongs inside an adapter.
- Do not assume all providers are S3-native; Cloudinary and Vercel Blob are API adapters behind the same gateway.
- Do not persist plaintext secrets in provider settings; secrets come through `ProviderAccount.SecretKey` after decryption.
- Do not trust object keys for filesystem or URL paths without adapter-level normalization/validation.
- Do not add a provider kind without config examples, domain constant, registry registration, and tests.

## TESTING NOTES

- Run provider tests with `go test ./internal/provider -count=1 -v`.
- SeaweedFS integration is gated: `BUCKETMUX_RUN_SEAWEEDFS_INTEGRATION=1 make test-seaweedfs`.
- Important tests: `s3compat_sigv4_test.go` (AWS vectors), `s3fake_test.go` (strict S3/R2 fake), `azure_wire_test.go`, `vercel_wire_test.go`, `cloudinary_test.go`.
- `emulator_integration_test.go` runs against Azurite (`BUCKETMUX_AZURITE_ENDPOINT`, `BUCKETMUX_AZURITE_ACCOUNT_KEY`) and any S3 server (`BUCKETMUX_S3_EMULATOR_*`).
- Tests must never reach a real cloud host: adapters own their transport, so replacing `http.DefaultTransport` does not redirect them. Inject a client.
