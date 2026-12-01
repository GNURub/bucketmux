# BucketMux

![BucketMux architecture diagram](./image.png)

**BucketMux** is a self-hosted, S3-compatible storage gateway that lets you route objects across multiple storage providers from one API.

It is designed for small teams, side projects, prototypes and cost-conscious deployments that want to combine free-tier or low-cost storage accounts without exposing that complexity to the client application.

BucketMux is **not a SaaS**. You run it as your own Docker container, configure your own provider credentials, and keep the object index and encrypted secrets under your control.

> Status: production-ready baseline for the documented Core S3 surface. BucketMux is not a complete AWS S3 implementation; deploy only against the compatibility scope and operational requirements documented below.

---

## Why BucketMux?

Object storage providers are cheap, but real projects often end up with several accounts or services:

- AWS S3
- Cloudflare R2
- MinIO
- SeaweedFS S3
- IDrive e2, DigitalOcean Spaces and Hetzner Object Storage
- Scaleway, OVHcloud, Akamai and OCI Object Storage
- Microsoft Azure Blob Storage
- Cloudinary
- Vercel Blob
- local disk storage

BucketMux gives applications a single S3-like endpoint and handles placement, routing, admin operations, provider health, webhooks, replication targets and presigned access behind the scenes. A single provider is enough; with several, a bucket can [shard its objects across accounts, replicate them, or both](#bucket-placement).

```text
Application / SDK / Browser Upload
            |
            v
      BucketMux S3 API
            |
   ---------------------
   |        |          |
 AWS S3    R2       MinIO
   |        |          |
 local index + routing metadata
```

---

## Features

### S3-compatible gateway

BucketMux exposes a path-style S3-compatible API:

- `PUT /{bucket}/{key}`
- `GET /{bucket}/{key}`
- `HEAD /{bucket}/{key}`
- `DELETE /{bucket}/{key}`
- `GET /{bucket}?list-type=2&prefix=...`
- multipart upload flow
- browser-compatible presigned POST policies
- SigV4 header authentication
- SigV4 presigned URLs
- copy object and multi-object delete
- object metadata and tags
- conditional reads/writes
- versioning, delete markers, retention and legal hold
- bucket notification configuration backed by durable HTTP deliveries
- range reads
- CORS support for browser uploads

### Multiple providers

Supported provider types:

| Provider kind | Use case |
| --- | --- |
| `local` | Store objects on disk inside or mounted into the Docker container. |
| `s3-compatible` | AWS S3, Cloudflare R2, MinIO, SeaweedFS, Backblaze B2, GCS XML/HMAC, IDrive e2, OCI, DigitalOcean Spaces, Hetzner, Scaleway, OVHcloud, Akamai and similar services. |
| `azure-blob` | Microsoft Azure Blob Storage through native Shared Key authentication. |
| `cloudinary` | Raw-asset storage through Cloudinary's API, for objects up to 100 MB. |
| `vercel-blob` | Vercel Blob storage through the Vercel Blob API adapter. |

Multiple accounts of the same provider type are supported.

How far each adapter has been verified. **No adapter has been tested against a
real cloud account**, Cloudflare R2 and AWS S3 included.

| Provider kind | Verified against |
| --- | --- |
| `local` | The real filesystem. |
| `s3-compatible` | AWS SigV4 documentation examples; SeaweedFS (checks signatures) and MiniStack (does not) for single, empty, multipart and range requests; R2 limits come from its documentation and a strict fake. |
| `azure-blob` | Azurite (checks Shared Key signatures): single, empty, block, range, listing and snapshot deletes. |
| `cloudinary` | Simulated API only. Signing follows the official Node SDK 2.11.0. |
| `vercel-blob` | Simulated API only. The protocol follows `@vercel/blob` 2.9.0, which is not a published HTTP contract. |

### Routing and capacity-aware placement

On upload, BucketMux:

1. lists enabled providers,
2. removes providers that are degraded or lack configured, remotely measured or monthly capacity,
3. chooses the lowest priority value,
4. breaks ties by available free capacity,
5. atomically reserves capacity in Turso or Postgres,
6. retries the complete body on another account when the provider reports exhausted quota, throttling, invalid credentials or an outage. Writes then avoid the failed account for the provider's `Retry-After`, or for one minute (throttling), five minutes (refused credentials or permission) or 30 seconds (outage). An exhausted quota lasts until usage is reconciled, and a failed provider health test until a later one succeeds. For a `local` provider, a directory that cannot be written (permissions, a read-only or disconnected filesystem, an I/O error, a file where a directory is expected) counts as an outage (30 seconds, also for permission errors), and a full disk or disk quota as exhausted quota,
7. commits measured usage and stores the object location in the index.

Reads are transparent because BucketMux knows where every object landed.

A bucket with a [placement](#bucket-placement) limits steps 1 to 4 to its shards.

### Sandboxed WASM processing

Object-created events can enqueue durable `bucketmux.wasm.v1` pipelines for transforms, derived files, metadata extraction, classification, typed embeddings (including one vector per detected face), and Lambda-like declarative bucket operations. Guests can request scoped metadata/tag patches, copies, and protected deletes through explicit deny-by-default capability policies; they never receive provider credentials or direct network access. Go 1.27, TinyGo, Rust, and Bun 1.4/AssemblyScript guests run asynchronously with WASI filesystem isolation, import allowlisting, memory/time/stdio/output limits, atomic multi-instance claims, heartbeats, retries, generation deduplication, alerts, audit events, and normal BucketMux placement for every derived or copied object. Embeddings are atomically persisted with model provenance and overwrite invalidation. Turso performs native exact vector search for single-instance deployments; production Postgres deployments can require pgvector 0.8+ and receive transactionally synchronized native vectors, migration backfill, partial HNSW indexes per model profile, iterative scans, and cross-instance index coordination. See [the ABI and security guide](docs/wasm-plugins.md) and examples under `examples/wasm`.

Networked inference remains outside the WASM sandbox. The [Gemini multimodal image embedding example](examples/gemini-image-embeddings/README.md) receives a durable object hook, embeds PNG/JPEG content directly with `gemini-embedding-2`, and imports the vector only if the source generation is still current.

Configured capacity is a hard BucketMux limit. Remote usage is reconciled from
provider inventory; adapters with a native quota signal can additionally report
remote capacity. Reservations include in-flight uploads, can retain a safety
margin, expire after interrupted uploads, and enforce an optional UTC monthly
upload allowance. This keeps the displayed available quota honest about its
source instead of presenting an estimate as a provider guarantee.

### Embedded admin

The optional embedded admin can be disabled completely. When enabled, it provides:

- provider CRUD; editing loads the stored account, never its secret, and keeps every setting the form has no field for (the "Additional settings" field shows and changes the others, such as `failure_domain` or `role`)
- searchable provider onboarding with credential and capability validation before enablement
- encrypted provider credentials
- bucket CRUD; saving a bucket that would lose protection (versioning, trash, retention, a replication target, a lifecycle rule) or add an irreversible COMPLIANCE default or an expiring rule lists what changes and needs a confirmation, and a form opened before another change is refused
- per-bucket replication provider selection and [placement](#bucket-placement) editing (shards, weights, strategy and replica rules), with the same confirmation
- hook and scoped key editing
- upload object dialog
- object browser
- public presigned URL generation
- safe object deletion requiring the exact confirmation phrase `Delete permanently`
- provider health checks
- configured/remote quota, in-flight reservations and monthly allowance visibility
- alerts for near/exhausted quota, rejected credentials, degraded providers and persistently failing replicas
- usage by provider and bucket
- migration jobs by bucket/prefix with progress history
- audit log for destructive admin operations
- HTTP hooks/webhooks
- secret webhook headers
- delivery history and retry visibility
- provider connection tests, remote bucket discovery and inventory import/reconciliation
- scoped and expiring S3 access keys with rotation
- OIDC Authorization Code + PKCE login with optional group allowlist
- recoverable trash, lifecycle rules, Object Lock controls and object versions
- durable integrity scans that restore damaged primaries from replicas
- placement simulation and storage cost recommendations
- declarative admin API, OpenAPI document and `bucketmux admin` CLI

Inventory jobs keep the logical BucketMux bucket separate from the remote provider bucket. This allows an existing bucket such as `company-production-assets` to be imported into a concise logical bucket such as `assets` without renaming provider data.

### Presigned public access

From the admin object browser you can generate public, expiring URLs that go through the BucketMux S3 gateway:

```text
https://storage.example.com/images/photo.jpg?X-Amz-Algorithm=AWS4-HMAC-SHA256&...
```

These URLs do **not** expose admin credentials. They are normal SigV4 presigned GET URLs and expire automatically.

### Uppy and browser upload support

BucketMux includes helper endpoints compatible with Uppy AWS S3-style flows:

- direct upload params
- multipart create/sign/list/complete/abort
- CORS headers
- exposed `ETag`

### Bun compatibility

BucketMux works with Bun's built-in S3 client using a custom endpoint in path-style mode.

### SQLite single-instance and optional Postgres

`store.kind: sqlite` is the default local or single-instance backend. Internally it uses Turso Database as the SQLite-compatible engine, opens existing SQLite files in place, and does not link the former SQLite driver.

Do not open the same embedded Turso file from multiple BucketMux processes. Use Postgres for multiple instances; Turso is intentionally the single-process backend.

Postgres is supported as an optional state backend for higher write concurrency and multi-instance scenarios.

---

## Architecture

```mermaid
flowchart LR
  client[Client app\nS3 SDK / Bun / Uppy / curl]
  proxy[BucketMux\nS3-compatible gateway]
  admin[Embedded admin\noptional]
  db[(Turso or Postgres\nobject index + metadata)]
  local[Local disk provider]
  s3[AWS S3]
  r2[Cloudflare R2]
  minio[MinIO / SeaweedFS]
  cloudinary[Cloudinary]
  hooks[HTTP hooks]

  client --> proxy
  admin --> proxy
  proxy --> db
  proxy --> local
  proxy --> s3
  proxy --> r2
  proxy --> minio
  proxy --> cloudinary
  proxy --> hooks
```

BucketMux is intentionally simple:

- one Go binary,
- one HTTP server,
- pluggable provider adapters,
- local object index,
- encrypted secrets,
- optional admin.

---

## Quick start

### 1. Copy the example config

```bash
cp config.example.yaml config.yaml
```

Edit `config.yaml` and set at least:

- `server.master_key` or `MASTER_KEY`
- `s3.access_key`
- `s3.secret_key`
- admin credentials if admin is enabled
- providers

The credentials in the example files are public. Unless `server.addr` is a
loopback address, BucketMux refuses to start with the example master keys, the
S3 secret `local-secret-key` or the admin password `change-me`. For throwaway
development only, `server.allow_insecure_credentials: true` (or
`ALLOW_INSECURE_CREDENTIALS=true`) opts out. The `replace-with-...` values in the
commands below are placeholders too: substitute your own.

**Existing installations:** if provider secrets are already stored under an
example `MASTER_KEY`, changing the key makes them unreadable. Keep it together
with the opt-out, change the key, enter every provider secret and hook header
again, then remove the opt-out.

### 2. Run locally

```bash
CONFIG_PATH=config.local.yaml \
MASTER_KEY="replace-with-a-long-random-secret" \
go run ./cmd/bucketmux
```

Or use the Makefile:

```bash
make run-local
```

`config.local.yaml` listens on `http://127.0.0.1:8089` only, because its
credentials are public. Other configurations listen on `:8080` by default.

### 3. Run with Docker

```bash
docker build -t bucketmux .

docker run --rm -p 8080:8080 \
  -v "$PWD/data:/data" \
  -v "$PWD/config.yaml:/config/config.yaml:ro" \
  -e CONFIG_PATH=/config/config.yaml \
  -e MASTER_KEY="<your-long-random-master-key>" \
  -e S3_ACCESS_KEY="replace-with-a-unique-access-key" \
  -e S3_SECRET_KEY="replace-with-a-long-random-secret-key" \
  bucketmux
```

The container image does not embed an active configuration or default credentials. It exits immediately unless `MASTER_KEY`, `S3_ACCESS_KEY`, and `S3_SECRET_KEY` are supplied directly or by a mounted configuration file.
Its runtime is a minimal pinned Alpine image required by Turso's embedded native
library, runs as UID/GID 10001, and exposes a built-in healthcheck. If the service listens somewhere other than
the default `:8080`, set `HEALTHCHECK_URL` to its internal `/readyz` URL.

### 4. Run with Docker Compose

BucketMux ships with two compose examples.

Single instance with the SQLite backend (powered by Turso) and a local-disk provider:

```bash
BUCKETMUX_MASTER_KEY="<your-long-random-master-key>" \
BUCKETMUX_S3_ACCESS_KEY="replace-with-a-unique-access-key" \
BUCKETMUX_S3_SECRET_KEY="replace-with-a-long-random-secret-key" \
BUCKETMUX_ADMIN_USER="admin" \
BUCKETMUX_ADMIN_PASSWORD="replace-with-a-long-random-password" \
docker compose -f docker-compose.single.yml up --build
```

Open:

```text
http://localhost:8080/admin
```

Multi-instance example with two BucketMux replicas, shared Postgres state and an Nginx reverse proxy:

```bash
BUCKETMUX_MASTER_KEY="<your-long-random-master-key>" \
BUCKETMUX_S3_ACCESS_KEY="replace-with-a-unique-access-key" \
BUCKETMUX_S3_SECRET_KEY="replace-with-a-long-random-secret-key" \
BUCKETMUX_ADMIN_USER="admin" \
BUCKETMUX_ADMIN_PASSWORD="replace-with-a-long-random-password" \
BUCKETMUX_POSTGRES_PASSWORD="replace-with-a-long-random-password" \
BUCKETMUX_REDIS_PASSWORD="replace-with-a-long-random-password" \
docker compose -f docker-compose.multiple.yml up --build
```

Files:

| File | Purpose |
| --- | --- |
| [`docker-compose.single.yml`](./docker-compose.single.yml) | One BucketMux instance, SQLite backend powered by Turso, local Docker volume provider. |
| [`docker-compose.multiple.yml`](./docker-compose.multiple.yml) | Two BucketMux instances, shared Postgres, Nginx proxy. |
| [`examples/config.single.yaml`](./examples/config.single.yaml) | Compose config for single-instance mode. |
| [`examples/config.multiple.yaml`](./examples/config.multiple.yaml) | Compose config for multi-instance mode. |
| [`examples/nginx.bucketmux.conf`](./examples/nginx.bucketmux.conf) | Nginx proxy config with sticky routing. |

Important multi-instance note: multipart uploads stage parts in `server.multipart_staging_dir`. The Compose example mounts a shared volume at `/multipart`, so an upload can continue after one BucketMux process stops. On multiple hosts, replace that Docker volume with a shared filesystem such as NFS or a ReadWriteMany persistent volume. Completed objects must use shared remote providers; do not configure instance-local providers unless their data path is also shared.

---

## Configuration

See [`config.example.yaml`](./config.example.yaml) for a complete example.

Minimal local configuration:

```yaml
server:
  # These credentials are public, so this sample only starts on loopback.
  addr: "127.0.0.1:8080"
  data_dir: "/data"
  master_key: "change-me-use-a-long-random-secret"

store:
  kind: "sqlite"
  sqlite:
    path: "/data/switcher.db"
    max_open_conns: 4
    max_idle_conns: 4

s3:
  access_key: "local-access-key"
  secret_key: "local-secret-key"
  region: "auto"

admin:
  enabled: true
  username: "admin"
  password: "change-me"

buckets:
  - name: "images"
    versioning_enabled: true
    trash_enabled: true
    trash_retention_days: 30

providers:
  - id: "local-default"
    name: "Local hard-drive storage"
    kind: "local"
    bucket: "images"
    capacity_bytes: 10737418240
    priority: 100
    enabled: true
    settings:
      path: "/data/local-provider"
      cost_per_gb_month: "0"
      max_object_size_bytes: "0"
      min_free_bytes: "0"
```

A restart applies the file again. A provider without `secret_key` keeps the
stored secret, and a Vercel Blob provider without `settings.access` keeps the
stored access. A bucket without `replication_provider_ids` keeps the targets set
through the admin API; an explicit empty list (`replication_provider_ids: []`)
clears them. Omitted protection fields are kept as well.

### Environment overrides

Common environment variables:

| Variable | Description |
| --- | --- |
| `CONFIG_PATH` | Path to YAML config. |
| `ADDR` | HTTP listen address. |
| `DATA_DIR` | Runtime data directory. |
| `MULTIPART_STAGING_DIR` | Multipart staging directory. Defaults to `${DATA_DIR}/multipart`; it must be shared by all replicas. |
| `MAX_UPLOAD_BYTES` | Maximum complete object size. Defaults to 5 GiB. |
| `MAX_MULTIPART_PART_BYTES` | Maximum staged multipart part size. Defaults to 512 MiB. |
| `MAX_ADMIN_BODY_BYTES` | Maximum non-upload admin mutation body. Defaults to 1 MiB. |
| `MULTIPART_UPLOAD_TTL_HOURS` | Remove multipart uploads without activity for this long (`server.multipart_upload_ttl_hours`). Defaults to 168; negative values disable it. |
| `ALLOW_INSECURE_CREDENTIALS` | Accept the published example credentials off loopback. Development only. |
| `PUBLIC_BASE_URL` | External base URL used when the admin generates public presigned links behind a reverse proxy. |
| `MASTER_KEY` | Secret used to encrypt stored provider credentials. |
| `S3_ACCESS_KEY` | Gateway access key. |
| `S3_SECRET_KEY` | Gateway secret key. |
| `S3_REGION` | SigV4 region. Defaults to `auto` when empty. |
| `ADMIN_ENABLED` | Enable embedded admin. |
| `ADMIN_USER` | Admin Basic Auth user. |
| `ADMIN_PASSWORD` | Admin Basic Auth password. |
| `ADMIN_OIDC_ENABLED` | Enable OpenID Connect admin login. |
| `ADMIN_OIDC_ISSUER_URL` | OIDC issuer URL used for discovery. |
| `ADMIN_OIDC_CLIENT_ID` | OIDC client ID. |
| `ADMIN_OIDC_CLIENT_SECRET` | OIDC client secret. |
| `ADMIN_OIDC_REDIRECT_URL` | Absolute `/admin/oidc/callback` URL registered with the identity provider. |
| `ADMIN_OIDC_ALLOWED_GROUPS` | Comma-separated group allowlist. Required unless `ADMIN_OIDC_ALLOW_ANY_USER` is set. |
| `ADMIN_OIDC_ALLOW_ANY_USER` | Make **every** identity of the issuer an administrator (`admin.oidc.allow_any_user`). |
| `ADMIN_OIDC_SESSION_HOURS` | Encrypted admin session duration. Defaults to 8 hours. |
| `STORE_KIND` | `sqlite` or `postgres`. The `sqlite` backend is executed by Turso Database. |
| `SQLITE_PATH` | Embedded SQLite-compatible database path. Existing SQLite files are supported. |
| `SQLITE_MAX_OPEN_CONNS` | Maximum open connections for the embedded backend. Defaults to `4`; higher values can reduce mixed-workload throughput because Turso serializes conflicting writes. Writes use one more connection outside this pool. |
| `SQLITE_MAX_IDLE_CONNS` | Maximum idle connections for the embedded backend. Defaults to `4`. |
| `POSTGRES_DSN` | Postgres connection string. |
| `POSTGRES_MAX_OPEN_CONNS` | Max open Postgres connections. |
| `POSTGRES_MAX_IDLE_CONNS` | Max idle Postgres connections. |
| `COORDINATION_KIND` | `database` or `redis`. Defaults to database-backed job claims. |
| `REDIS_ADDR` | Redis address for optional distributed worker leases. |
| `REDIS_PASSWORD` | Redis password. |
| `REDIS_DB` | Redis database number. |
| `REDIS_KEY_PREFIX` | Prefix for Redis worker lease keys. |
| `REDIS_LEASE_TTL_SECONDS` | Lease TTL for Redis worker coordination. |
| `WASM_PLUGINS_ENABLED` | Enable [WASM processing](docs/wasm-plugins.md) (`wasm_plugins.enabled`). Enabled by default. |
| `WASM_PLUGIN_MAX_MODULE_BYTES`, `WASM_PLUGIN_DEFAULT_*` | The other `wasm_plugins` limits; see [`config.example.yaml`](./config.example.yaml). |
| `VECTOR_SEARCH_*` | The `store.vector_search` settings; see [the WASM guide](docs/wasm-plugins.md). |

---

## Providers

### Local disk

```yaml
providers:
  - id: "local-default"
    kind: "local"
    bucket: "images"
    capacity_bytes: 10737418240
    priority: 100
    enabled: true
    settings:
      path: "/data/local-provider"
```

Local blobs are stored under:

```text
{settings.path}/{provider-bucket}/bucketmux-blobs/v1/{logical-bucket-namespace}/{random-id}
```

The file name is never derived from the object key, so any valid S3 key (including `a`, `a/`, `a/child`, `..` or very long segments) is stored safely. `{provider-bucket}` is the provider `bucket` setting, or `bucketmux-data` when that is not a single path segment. See [Physical storage layout](#physical-storage-layout).

### Provider routing policies

Provider `settings` can define optional routing policies:

| Setting | Effect |
| --- | --- |
| `cost_per_gb_month` | Lower cost wins when provider priority is tied. |
| `max_object_size_bytes` | Skip the provider for larger objects. Defaults to 100 MB for `cloudinary`. |
| `min_free_bytes` | Keep this amount of capacity free after routing an upload. |

### Large uploads and timeouts

| Setting | Applies to | Effect |
| --- | --- | --- |
| `multipart_threshold_bytes` | `s3-compatible`, `azure-blob`, `vercel-blob` | Upload larger objects in parts. Defaults: 100 MiB, 256 MiB (blocks) and 100 MiB. |
| `multipart_part_size_bytes` | the same | Part size, 5 MiB to 4000 MiB. Defaults: 16 MiB, 16 MiB and 8 MiB. It grows automatically to stay within the provider's part count. |
| `request_timeout_seconds` | remote providers | Deadline of requests without object content (default 60). Completing an S3 multipart upload gets five times as long. |
| `response_header_timeout_seconds` | remote providers | How long a `GET` or `HEAD` may wait for response headers, connecting included (default 20), before a replica is tried. It does not limit reading the body or any write. |
| `stall_timeout_seconds` | remote providers | Cancel an object transfer that makes no progress for this long (default 120). The total duration of a transfer is not limited, and a slow client does not count. For uploads, the wait for response headers after the body is sent is limited to two minutes. |

Parts are streamed one after another and not buffered in memory. All parts but
the last are equally sized, which Cloudflare R2 requires. A failed S3 upload is
aborted. If the process dies first, the parts stay at the provider: keep a
lifecycle rule that aborts incomplete multipart uploads (R2 does this after
seven days by default). Such a rule is safe; rules that expire **objects** under
`bucketmux-blobs/` are not. Uncommitted Azure blocks are discarded by Azure after
a week. Vercel Blob has no abort request.

Range requests are passed on to `local`, `s3-compatible` and `azure-blob`.
Other providers deliver the whole object and BucketMux skips to the range.

Quota reconciliation of a `local` provider measures every directory below its
root, including the directories older releases named after logical buckets, so
do not share that root with unrelated data or with another provider account.

### Cloudflare R2 / AWS S3 / MinIO / SeaweedFS

```yaml
providers:
  - id: "r2-main"
    name: "Cloudflare R2 main"
    kind: "s3-compatible"
    endpoint: "https://ACCOUNT_ID.r2.cloudflarestorage.com"
    region: "auto"
    bucket: "images"
    access_key: "..."
    secret_key: "..."
    capacity_bytes: 10737418240
    priority: 10
    enabled: true
```

For MinIO:

```yaml
endpoint: "http://localhost:9000"
region: "us-east-1"
```

For SeaweedFS S3:

```yaml
endpoint: "http://localhost:8333"
region: "us-east-1"
```

For Cloudflare R2 use `region: "auto"` and one provider entry per account or
bucket; accounts are independent. BucketMux sends R2 none of the headers it does
not support (ACLs, SSE, tagging, Object Lock or expected bucket owner).

### Cloudinary

```yaml
providers:
  - id: "cloudinary-free"
    name: "Cloudinary free"
    kind: "cloudinary"
    bucket: "CLOUD_NAME"
    access_key: "API_KEY"
    secret_key: "API_SECRET"
    capacity_bytes: 1073741824
    priority: 200
    enabled: true
    settings:
      cloud_name: "CLOUD_NAME"
```

Cloudinary is not S3-native. BucketMux uses a provider adapter so clients still talk to BucketMux through the same API.

- New objects are stored as **raw** assets, byte for byte, whatever their type.
  Image assets uploaded by earlier releases are still read and deleted.
- Each object is uploaded in one request; chunked upload is not implemented, so
  objects above 100 MB are not placed on Cloudinary. Set
  `max_object_size_bytes` to your plan's limit if it is lower.
- Assets are by default of delivery type `upload`: anyone who learns the random
  delivery URL can fetch them. `settings.delivery_type: "authenticated"` makes
  new assets require a signed URL. It changes only new uploads.
- Deletes also invalidate CDN copies.
- S3 clients never see the delivery URL. Objects written before BucketMux
  computed its own ETags, which used to show that URL as their ETag, now show a
  stable opaque value, so a cached `If-Match` on them no longer matches.

### Vercel Blob

```yaml
providers:
  - id: "vercel-blob-main"
    name: "Vercel Blob main"
    kind: "vercel-blob"
    bucket: "vercel"
    access_key: ""
    secret_key: "vercel_blob_rw_STOREID_SECRET"
    capacity_bytes: 10737418240
    priority: 50
    enabled: true
    settings:
      access: "private" # default; must match the access of the Blob store
      # Optional if the token already contains the store id.
      store_id: "STOREID"
```

Vercel Blob is not S3-native. BucketMux stores and retrieves objects through the Vercel Blob API while exposing the same BucketMux S3-compatible surface to clients.

Notes:

- Use a Vercel Blob read-write token as `secret_key`.
- `settings.access` is `private` (default) or `public`. Other values are refused.
- BucketMux sends `x-api-version: 13`, `x-vercel-blob-store-id`, `x-vercel-blob-access`, `x-allow-overwrite: 1`, and `x-content-length` for uploads, and uses the `/mpu` endpoint for large files.
- The token is only sent to `https://*.blob.vercel-storage.com` and to the origin of a configured API endpoint. A `settings.blob_base_url` elsewhere is read without it, and is refused for `access: private`.
- **Upgrading:** earlier releases treated a missing `access` as `public`. The first start of this release writes `access: "public"`, once, into every Vercel account **already in the database** that has none; accounts created afterwards are private. A provider declared only in YAML that is not in the database yet is new, so set `access` in the file. An update that omits `access` (YAML, admin API or the "keep current" form option) keeps the stored value. The provider health test reports a store whose access differs from the configured one when the store holds at least one blob; an empty store cannot be checked, and a refused upload does not fail over to another provider.
- Vercel Blob pathnames use `/` as folder delimiters and are limited to safe, non-traversing paths.

---

## Physical storage layout

Every upload, replica, migration copy and repair writes a **new, immutable blob** under a unique key inside the provider's configured remote bucket (S3 bucket, Azure container, Vercel Blob store, Cloudinary cloud or local directory):

```text
bucketmux-blobs/v1/{sanitized-logical-bucket}-{hash}/{32 random hex characters}
```

- The prefix `bucketmux-blobs/` is reserved. Do not store other data under it, and do not apply provider lifecycle rules to it: those objects are your data.
- No existing blob is ever overwritten. The index switches to the new blob in one transaction, protected by a per-object generation, so a failed upload or a late background job cannot change the committed object.
- A blob is deleted only when no current object, version, trash entry or replica references it. Deletions go through the durable `blob_cleanups` table: the transaction that changes the index records them, and a background worker, woken at once, gathers them for 100 ms and runs them in batches. **Physical bytes and provider quota are therefore released shortly after the request returns, not before it does**; pending rows survive a restart. Before a write skips or refuses a provider for lack of capacity, and before a provider is deleted, its pending cleanups run first. Cleanups that another instance is running at that moment cannot be waited for, so a write to an almost full provider can still be refused briefly. Pending cleanups never block deleting a bucket. A failed provider delete does not fail the S3 request: it is retried with backoff (up to hourly), keeps counting against the provider quota until it succeeds, and raises a `blob_cleanup.failed` alert after five attempts. A provider cannot be deleted while it has rows in that table, indexed objects, versions, trash entries, replicas or running uploads: the admin API answers `409`.
- Cleanups of a provider that is gone for good (account closed, credentials revoked) never finish. Give them up explicitly with `bucketmux admin providers abandon-cleanups ID --yes`, or `POST /admin/api/providers/{id}/cleanups/abandon` with `{"confirm":"Abandon cleanups permanently"}`, then delete the provider. This drops only its pending cleanups and expired upload records and releases their bytes from its usage; BucketMux does not contact the provider and never deletes those blobs afterwards. It answers `409` and changes nothing while the index still references the provider (delete or migrate that content first) or while an upload may still be writing to it. The record of an upload whose process died expires 24 hours after its last renewal. The response lists `orphaned_blobs`, which had no reference when checked, for you to delete by hand (some may already be gone), and `do_not_delete_blobs`, which are still referenced, possibly through another provider account that reaches the same storage, or could not be checked. The same keys are written to the audit log as `provider.cleanups_abandoned`, in the same transaction, so keep a copy if the response is lost. Check a key again before deleting it if anything has been written or imported since. Do not run an inventory import over that storage before you have deleted the orphans: blobs written by older releases could be imported again.
- An upload is recorded there before it starts and the record is renewed while it runs, so long uploads are safe. If the process dies before indexing it, the blob is reclaimed 24 hours later. When a remote provider fails an upload without a definitive rejection, the blob is deleted again one hour later, in case the provider stored it late.
- Inventory import only inserts unknown keys. It skips `bucketmux-blobs/`, the older `.bucketmux/` prefix, local temporary files and any blob the index or a pending cleanup already refers to, and it never repoints an existing object. It also skips a blob deleted since the listing was taken (with a five minute margin for clock skew); run the job again to import a blob recreated that soon after a deletion.
- Blobs written by older releases can be shared by two provider accounts that spell one endpoint differently. Such a blob is kept while any account of the same kind still references the same remote bucket and key. This can leave a blob behind rather than delete data in use.
- Repair only restores a primary that the provider reports as not found, or whose size or checksum disagrees. Other `HEAD` failures (throttling, credentials, outages) are reported without rewriting anything. The replica bytes are verified before use, and move migrations read the target copy back before releasing the source.

### Finding the object behind a blob

Blobs carry no object key. Look the physical key up in the metadata database (SQLite or PostgreSQL):

```sql
SELECT 'current' AS state, bucket, key, '' AS id, provider_account_id FROM objects WHERE remote_key = 'bucketmux-blobs/v1/...'
UNION ALL SELECT 'version', bucket, key, version_id, provider_account_id FROM object_versions WHERE remote_key = 'bucketmux-blobs/v1/...'
UNION ALL SELECT 'trash', bucket, key, id, provider_account_id FROM trash_objects WHERE remote_key = 'bucketmux-blobs/v1/...'
UNION ALL SELECT 'replica', bucket, key, status, provider_account_id FROM object_replicas WHERE remote_key = 'bucketmux-blobs/v1/...'
UNION ALL SELECT 'cleanup', bucket, key, status, provider_account_id FROM blob_cleanups WHERE remote_key = 'bucketmux-blobs/v1/...';
```

The admin object listing also returns `remoteBucket` and `remoteKey` for current objects. Because the database is the only mapping from blobs to keys, **back it up**: provider contents alone cannot be turned back into S3 objects.

### Upgrading from the key-based layout

- The schema upgrade runs at startup, only adds tables, columns and indexes, and on PostgreSQL widens byte-count columns from `INTEGER` to `BIGINT`. That conversion rewrites the affected tables under an exclusive lock, so plan a maintenance window for large indexes.
- Existing blobs are **not moved or renamed**. Their stored remote bucket and key keep working for reads, versions, trash, replicas and deletes. They switch to the new layout when overwritten.
- Data that older releases had already lost or merged (for example `a` and `a/` sharing one local file) cannot be recovered. BucketMux keeps such a shared blob until its last reference is gone.
- Older `s3-compatible` or `azure-blob` rows whose key resolves outside the remote bucket (through `..`) are now rejected instead of being read or deleted outside it.
- **Stop every replica before upgrading, then start the new version.** Rolling upgrades are not supported: running old and new versions against one database is unsafe, even briefly. An older replica writes neither client ETags, stored headers nor generations, deletes blobs without checking newer references and ignores object protection added since. If one does overwrite an object, this release ignores the client ETag and headers left over from the earlier content, but that does not make a mixed deployment safe.
- **Downgrading is not supported.** Older releases cannot resolve new local blobs, delete blobs without checking the new references, ignore pending cleanups and do not maintain object generations. Take a database backup (and a consistent copy of local provider data) before upgrading, and restore both to go back. Objects written after the upgrade are lost by such a restore.

---

## S3 usage

BucketMux uses path-style URLs.

Upload an object:

```bash
curl -X PUT "http://localhost:8080/images/demo.txt" \
  -H "X-S3LS-Access-Key: local-access-key" \
  -H "X-S3LS-Secret-Key: local-secret-key" \
  -H "Content-Type: text/plain" \
  --data "hello from BucketMux"
```

Read it back:

```bash
curl "http://localhost:8080/images/demo.txt" \
  -H "X-S3LS-Access-Key: local-access-key" \
  -H "X-S3LS-Secret-Key: local-secret-key"
```

List objects:

```bash
curl "http://localhost:8080/images?list-type=2&prefix=demo" \
  -H "X-S3LS-Access-Key: local-access-key" \
  -H "X-S3LS-Secret-Key: local-secret-key"
```

Delete an object:

```bash
curl -X DELETE "http://localhost:8080/images/demo.txt" \
  -H "X-S3LS-Access-Key: local-access-key" \
  -H "X-S3LS-Secret-Key: local-secret-key"
```

---

## Bun example

```ts
import { S3Client } from "bun";

const client = new S3Client({
  endpoint: "http://localhost:8080",
  bucket: "images",
  accessKeyId: "local-access-key",
  secretAccessKey: "local-secret-key",
  region: "auto",
});

await client.write("hello.txt", "hello from Bun");

const file = client.file("hello.txt");
console.log(await file.text());
console.log(await file.exists());

await client.delete("hello.txt");
```

Do not enable virtual-hosted style unless you also configure DNS for bucket subdomains. Use path-style access for local BucketMux deployments.

---

## Uppy integration

BucketMux is compatibility-tested with `@uppy/core` 6.3.2 and
`@uppy/aws-s3` 6.3.1 in a real Chromium browser. It exposes signing helpers
under:

```text
/uppy/s3/*
```

Supported flows:

- the Uppy 6 `signRequest` contract through `POST /uppy/s3/sign`,
- direct upload parameters,
- multipart create,
- multipart part signing,
- multipart list,
- multipart complete,
- multipart abort.

The gateway also returns browser-friendly CORS headers and exposes `ETag`.

The `/uppy/s3/multipart/list`, `/complete` and `/abort` helpers require the same
`bucket` (default `images`) and `key` used to create the upload, together with
`uploadId`. Send them in the JSON body, or as query parameters for `GET` list and
`DELETE` abort.

Configure Uppy 6 with a signing callback:

```js
import Uppy from '@uppy/core'
import AwsS3 from '@uppy/aws-s3'

const uppy = new Uppy().use(AwsS3, {
  shouldUseMultipart: (file) => file.size > 100 * 1024 * 1024,
  generateObjectKey: (file) => `uploads/${crypto.randomUUID()}-${file.name}`,
  async signRequest(request) {
    const response = await fetch('/api/uploads/sign', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ ...request, bucket: 'images', expiresIn: 300 }),
    })
    if (!response.ok) throw new Error(`signing failed: ${response.status}`)
    return response.json()
  },
})
```

`/api/uploads/sign` should be an authenticated application endpoint or reverse
proxy that forwards the JSON request to BucketMux `/uppy/s3/sign` and adds the
`X-S3LS-Access-Key` and `X-S3LS-Secret-Key` headers server-side. Never embed
permanent BucketMux credentials in a public browser bundle.

The certification test installs the pinned official npm packages, runs direct
and two-part multipart uploads through BucketMux into MiniStack, downloads both
objects, and compares every byte. Run it with `make test-uppy`.

### imgproxy compatibility

BucketMux is compatibility-certified with `imgproxy` 4.0.14 using imgproxy's
[native S3 image source](https://docs.imgproxy.net/image_sources/amazon_s3). The automated test runs both services in containers and
verifies:

1. upload and byte-identical retrieval of a generated PNG through BucketMux,
2. an AWS SigV4 `GetObject` issued by imgproxy against BucketMux's path-style endpoint,
3. a signed imgproxy transformation URL,
4. a real resize from 8x6 to 4x3 pixels with valid `image/png` output.

The test pins the official multi-architecture imgproxy image by version and
digest. Run the same certification used by CI with `make test-imgproxy`.

Production imgproxy configuration should set `IMGPROXY_USE_S3=true`, point
`IMGPROXY_S3_ENDPOINT` to BucketMux, keep path-style endpoints enabled, restrict
`IMGPROXY_S3_ALLOWED_BUCKETS`, and use strong `IMGPROXY_KEY` and
`IMGPROXY_SALT` values for signed transformation URLs.

### Native Fetch and presigned multipart

BucketMux also runs an independent Chromium E2E using only the browser's native
`window.fetch()` API. It requests a separate presigned URL for every data-plane
operation:

1. create the multipart upload,
2. upload two parts and read their exposed `ETag` headers,
3. list and validate the staged parts,
4. complete the upload,
5. download and compare every byte,
6. delete the object and confirm that a subsequent presigned GET returns `404`.

All those requests use SigV4 query-string signatures; permanent credentials are
sent only to the test signer. Run this flow with `make test-fetch`.

### Provider migration E2E

The migration certification starts two independent MiniStack instances plus a
real temporary local-disk provider. It uploads six source objects through the
gateway, then exercises every direction through both the admin API and the real
admin UI in Chromium:

- S3-like to S3-like,
- local disk to S3-like,
- S3-like to local disk.

Every job uses `move` mode. The test waits for `completed`, validates the job
counters, downloads and byte-compares the migrated object, checks the metadata
now points at the target provider, confirms the physical target exists, and
confirms the physical source was deleted. Run it with `make test-migration`.

### Multi-instance user-journey E2E

`make test-multi-instance` starts two real BucketMux processes backed by shared
Postgres, Redis coordination, shared multipart staging and two independent
MiniStack S3 providers, with Nginx in front. The browser/API certification verifies:

- upload on one replica followed by GET, HEAD, range and list on the other,
- bucket creation shared between replicas and a presigned GET through the proxy,
- multipart creation and first part on one process, followed by process shutdown, second part and completion on the other process,
- admin UI upload, object browsing, public URL access and confirmed deletion,
- asynchronous replication followed by a forced primary-provider outage and a verified read from the replica provider,
- a custom-format `pg_dump`, restore into a new database and object retrieval through a fresh BucketMux process,
- continued reads while each BucketMux process is stopped and restarted in turn.

The replicas deliberately use separate local `/data` volumes and one shared
multipart volume. Ordinary completed objects remain portable through shared
Postgres and remote storage, while in-progress multipart uploads survive process
failover through the shared staging directory.

### k6 performance regression

The pinned Grafana k6 workload exercises BucketMux over real HTTP with a local
disk provider and Turso. Its steady-state mix is 50% GET, 30% HEAD, 10% object
listing, and 10% complete PUT/GET/DELETE lifecycles using 4 KiB objects. It
checks response codes and downloaded byte counts and fails on more than 1%
errors or when these local-gateway latency budgets are exceeded:

- GET and HEAD: p95 below 50 ms and p99 below 100 ms,
- PUT and DELETE: p95 below 100 ms and p99 below 200 ms,
- LIST: p95 below 100 ms and p99 below 200 ms.

Run the default 20-VU, 30-second workload with `make test-k6`. Override it with,
for example, `K6_VUS=50 K6_DURATION=2m make test-k6`. The runner uses an
installed `k6` binary when available and otherwise runs the pinned
`grafana/k6:2.2.0` image. These thresholds detect regressions in the gateway;
they are not a substitute for capacity testing with production hardware and
remote providers.

See [Performance and tuning](docs/performance.md) for the Turso pool rationale,
the prepared local-upload path, database-write reductions, deployment caveats,
and workload-specific tuning guidance.

---

## Multipart uploads

BucketMux supports S3-style multipart uploads:

1. `POST /{bucket}/{key}?uploads`
2. `PUT /{bucket}/{key}?partNumber=N&uploadId=...`
3. `POST /{bucket}/{key}?uploadId=...`
4. `DELETE /{bucket}/{key}?uploadId=...`
5. `GET /{bucket}/{key}?uploadId=...`

An upload ID is only valid for the bucket and key it was created for. Any other
combination, like an unknown ID, returns `404 NoSuchUpload`.

`CompleteMultipartUpload` verifies every integrity promise before committing, and refuses what it cannot verify:

- `x-amz-checksum-{crc32,crc32c,crc64nvme,sha1,sha256}` as a full object checksum (CRC only) or a composite checksum of the part digests (all but CRC64NVME), selected by `x-amz-checksum-type` or a `-N` suffix. Without either, whichever form the algorithm supports must match.
- per-part `<Checksum...>` elements of the same algorithms.
- `x-amz-mp-object-size`.

A mismatch returns `BadDigest` (`InvalidRequest` for the size) and keeps the upload. Other algorithms return `501 NotImplemented`.

Multipart parts are staged under `server.multipart_staging_dir` before completion. It defaults to `${server.data_dir}/multipart`. Size the filesystem for concurrent uploads and mount the same directory on every replica.

The staged parts of one upload may hold at most `max_upload_bytes` in total
(`EntityTooLarge` beyond that; replacing a part counts only its new size). An
upload without activity for `server.multipart_upload_ttl_hours` (default 168) is
removed with its parts, after which it answers `NoSuchUpload`. A part that is
still arriving and a running completion count as activity. Every replica runs
the cleanup and the database decides each removal. Staging directories named
like an upload that no longer exists are removed once they are as old. Do not
share a staging directory between deployments with different databases.

---

## Replication

Buckets can define zero or more replication provider targets:

```yaml
buckets:
  - name: "images"
    replication_enabled: true
    replication_provider_ids:
      - "r2-main"
      - "minio-backup"
```

Replicas belong to one object generation: copies of replaced or deleted content are discarded, and failover only reads replicas of the current generation. When an object is uploaded, BucketMux writes the primary object according to placement rules and enqueues replica jobs for the selected providers. Background workers claim pending replicas, copy the object to the target providers, verify size and SHA-256 (downloading the replica when the provider does not return checksum metadata), and update replica status in the object index.

This keeps uploads fast. Database claims ensure that one replica job is owned by one worker at a time, and interrupted `running` jobs are returned to the queue after the stale-work timeout. A restore from the trash enqueues the bucket's targets like any other write.

Replica retries have no limit: attempt `n` is retried after `min(2^n seconds, 1 hour)`, and after 24 hours of failure every 6 hours. A failing copy stays `pending` until it succeeds or its generation is replaced or deleted. **An object that a target rejects permanently (a denied prefix, an unsupported size) keeps being retried: each attempt can read the whole object from its source and upload it again, which costs requests, bandwidth and possibly egress fees.** To stop it, delete the object or fix the target; removing the target from the bucket and overwriting the object also drops the copy. Only a copy whose target provider was deleted is marked `failed` for good. Removing a target from `replication_provider_ids` does not cancel copies already queued; they apply to new writes only.

A replica that keeps failing raises one durable `replica.failed` alert per object and target: a warning from the fifth attempt and critical after 24 hours of failure. It is resolved when the failing copy succeeds or disappears (the object is deleted, overwritten, or its primary moves to that target). The new copy of an overwritten object starts counting again.

A failed replica upload pauses its target for other writes only when the failure concerns the whole provider. For refused credentials and server or transport errors, BucketMux runs the provider health test first and pauses only if it does not report healthy. Throttling and quota refusals, which that test cannot see, pause the target only during the first four attempts of a copy. A target whose health test passes while every upload fails is therefore not paused by replication; failed primary writes still pause it.

Copies for a target that is disabled or paused are not attempted: they keep their attempt count, raise no replica alert and are postponed together, for 6 hours when the target is disabled, and otherwise until the pause ends but at most 15 minutes. Saving the provider through the admin API with a passing health test, or enabling it in the configuration at startup, makes them due at once. A pause that ends in another way (for example quota reconciliation) is noticed within 15 minutes.

Copies that were never attempted are claimed before retries, so a failing backlog does not delay new writes; every fourth claim takes the longest due copy of any kind, so retries are not starved either.

On the first start after upgrading from a release that gave up after five attempts, the `failed` replicas of current content whose target provider still exists become `pending` again, once, and replica alerts without a failing copy are resolved. **Stop every instance of the old release before starting the new one:** an old instance still running gives up on copies again, and the upgrade does not run twice.

GET and HEAD first use the indexed primary provider. If it fails, BucketMux tries completed, enabled replicas and returns the provider actually used in `X-S3LS-Provider-Account`. A provider counts as failing while a pause after a failed write runs, or after a failed health test until one passes; an exhausted quota does not count, as it only refuses writes. A failing primary is tried after the healthy replicas, and replicas on failing providers are tried after everything else. A primary without a usable replica is still tried.

A read of a specific version fails over only when that version is the current object, and only to replicas of the current generation that record the same checksum. Replicas of older versions are not kept, so other versions are read from their own provider only.

### Bucket placement

A placement says which providers take the **primaries** of a bucket (the shards) and where the objects of each shard are copied:

```yaml
buckets:
  - name: "images"
    placement:
      strategy: rendezvous            # rendezvous (default) | priority
      shards:
        - provider: r2-a
          weight: 1                   # 1 to 1000; omitted means 1
        - provider: s3-a
          weight: 1
      replicas:
        - to: [r2-b, s3-b]            # every object on r2-b and s3-b: three copies
```

Pairing each shard with its own copy target keeps two copies instead:

```yaml
      replicas:
        - {from: [r2-a], to: [r2-b]}
        - {from: [s3-a], to: [s3-b]}
```

A rule without `from` covers all shards, so its targets may not be shards. Rules are never chained. A placement and `replication_provider_ids` are exclusive: while a placement is set, that field mirrors the union of all `to` lists. Set it in the configuration file, in the admin UI (**Placement** on a bucket), with `bucketmux admin buckets placement set`, or through `/admin/api/buckets/{name}/placement`; only the last three remove it.

**Choosing the primary.** Writes (uploads, multipart completion, copies, POST forms, admin uploads and plugin outputs) never place a primary outside the shards.

- `rendezvous` uses weighted rendezvous hashing of the bucket and key with SHA-256. Every instance computes the same shard for a key, new keys spread in proportion to the weights, and adding a shard moves only the keys that now rank first on it. Provider priority and cost are ignored. This algorithm will not change between releases.
- `priority` orders the shards by provider priority, cost and free capacity, as without a placement. Weights are ignored.

A shard that is disabled, paused or unavailable, has the staging role, has no room (capacity, `min_free_bytes`, quota margin or monthly quota) or refuses the object size is skipped: `rendezvous` takes the next shard in the ranking of that key. A failed upload fails over to another shard the same way. When no shard can take a write, it fails with `507 InsufficientStorage`, even if other providers have room. Space still held by pending deletes is waited for only when no other shard can take the write (`rendezvous`), or briefly before using a lower priority shard (`priority`).

**Copies.** A write is accepted as soon as its primary is stored, **also while copy targets are disabled, down or full**; the replication worker copies later as described above, so for a while an object has fewer copies than the placement asks for. A disabled target of a placement raises a `placement.replica_target` alert, and copies that keep failing raise `replica.failed`.

**Accounts are checked again** when a copy is queued and when it is made. A copy that must not be made stays `pending` (so the object shows that it is missing), raises `replica.failed`, is retried at growing intervals of at least 15 minutes without reading or writing anything, and is made once the accounts are fixed:

- a target edited to be the same storage as the primary, which also raises a critical `placement.replica_target` alert;
- two targets edited to share one storage: only one of them holds the copy (the first by provider ID that takes writes, or the one that already has it), and the other raises the same alert;
- a target given the staging role.

The copy to a deleted target is marked `failed`. A healthy provider test or save resolves a shared storage alert only once no primary of a placed bucket still finds that target sharing storage. Saving the fixed account wakes its own pending copies; after fixing a different account (the primary or the other target), they are made at their next retry, or sooner when the target is saved or tested.

- **Only the current version of an object has copies.** Noncurrent versions and trash entries keep their primary only. Restoring one queues the copies again.
- An object whose primary is not a shard (written before the placement, imported or migrated) is copied to the union of all `to` providers except that primary whenever its copies are queued.
- Reads fail over to a copy as described above. A disabled shard takes no writes but is still read while it answers.

**Changing a placement affects later writes only.**

- Adding, removing or reweighting shards does not move existing objects. An object changes shard only when it is overwritten or moved. Nothing is rebalanced automatically.
- **There is no replica backfill yet.** Objects written before a rule existed do not get its copies until they are overwritten. Restoring a version or trash entry, moving an object, and repairing a damaged primary also queue the missing copies of that object; repairing a healthy one does not. A copy migration (one per source and target provider) can add copies by hand.
- **There is no replica prune yet.** Copies that the placement no longer asks for stay, and copies already queued are still made, until the object is overwritten or deleted.
- Move migrations may only target a shard of the bucket. Copy migrations may target any provider, except for a copy that would land on the primary's own storage or on a staging provider.
- A repair restores a primary where it is, and says so when that is not a shard.
- Inventory imports index objects where they already are and queue no copies, as an import can index existing data in bulk. Importing from a provider that is not a shard raises a `placement.off_shard` alert, and importing from a shard whose objects should have copies raises `placement.missing_copies`. Add them with a copy migration to each target, or rewrite the objects. Resolving these alerts is not automatic.
- A placement that changes while an upload, restore or repair is running is applied when it commits: the copies are those of the placement stored then. An accepted object is never discarded; if its provider stopped being a shard, it stays there with the copies of a primary outside the shards and raises `placement.off_shard`. A move whose target stopped being a shard fails and leaves the object where it was.
- `placement plan --bucket` marks other providers ineligible, and recommends none under `rendezvous`. Cost advice notes targets that the placement of an affected bucket does not allow.

`buckets placement show` lists the copies of each shard and warns about disabled or missing providers and about copy sets in one failure domain (provider setting `failure_domain`). Every instance must run a release that routes by placement: an older one ignores it when it writes.

**Validation and provider changes.** A new or changed placement is refused when it names a provider that does not exist or has the setting `role: staging`, or when two copies of an object would be on one storage. This includes the first start with such a configuration file: while the bucket stores no placement, the startup fails, so declare every provider the placement names in the same file, or add it through the admin API before adding the placement. A placement that is invalid by itself (its structure, or the providers declared in the file) always stops the startup.

- Provider accounts can be edited afterwards. Giving the role `staging` to a provider that a placement already names, or editing accounts until they share storage, is accepted: a staging shard takes no primaries, and the copies are handled as above. `buckets placement show` reports the problem.
- Deleting a provider that a placement names is refused (`409 provider-in-use`, naming the buckets), also after `abandon-cleanups`. Change or remove those placements first. This holds when a placement change and a delete run at the same time, also on different instances: if the delete wins, a write that would start naming that provider is refused with `409` and changes nothing.
- A restart with an unchanged placement that is no longer valid logs a `WARNING` and starts, so that it can be fixed through the admin API.

**The configuration file is authoritative.** While a bucket has a `placement` in the file, every start applies it, also over a placement set later through the admin API or CLI. When that replaces a different stored placement, the startup logs a `WARNING` that also names any protection lost; update the file to keep such changes. The one exception: when only the stored providers make the file's placement invalid (for example, it names a provider that was deleted after the placement was changed through the admin API) and the bucket already stores a placement, the startup logs a `WARNING`, keeps the stored placement and continues. A mistyped provider ID has the same effect, so check the startup log after changing a placement in the file. A bucket without `placement` in the file keeps the stored one.

---

## Coordination and metrics

Background work uses atomic database-backed claims for ownership. Active jobs heartbeat their database row, and interrupted hook deliveries, migrations, inventories, repairs and replica jobs are recovered from stale `running` state. For high-load multi-instance deployments, Redis can serialize the short claim operation without holding a lease for the duration of provider I/O:

```yaml
coordination:
  kind: "redis"
  redis:
    addr: "redis:6379"
    key_prefix: "bucketmux"
    lease_ttl_seconds: 5
```

Prometheus-compatible metrics are exposed at:

```text
GET /metrics
```

The endpoint includes provider usage, capacity, bucket/provider usage, migration, inventory, repair and WASM job counts, hook delivery counts, recoverable-trash count, and durable-worker failure/success metrics.

HTTP hooks use at-least-once delivery. Every request includes `X-BucketMux-Delivery-ID`; receivers should persist that value and ignore duplicates if processing must be idempotent.

---

## Admin API

All admin API endpoints require an authenticated Basic or OIDC admin session.

```bash
curl -u admin:change-me http://localhost:8080/admin/api/providers
```

Useful endpoints:

| Endpoint | Description |
| --- | --- |
| `GET /admin/api/providers` | List providers. |
| `POST /admin/api/providers` | Create or update provider. |
| `DELETE /admin/api/providers/{id}` | Delete provider; `409` while it is in use or a bucket placement names it. |
| `POST /admin/api/providers/{id}/cleanups/abandon` | Give up the pending blob cleanups of an unreachable provider. |
| `GET /admin/api/buckets` | List buckets. |
| `POST /admin/api/buckets` | Create or update bucket. |
| `DELETE /admin/api/buckets/{name}` | Delete an empty bucket (`409` otherwise). |
| `GET, PUT, DELETE /admin/api/buckets/{name}/placement` | Read, replace or remove the [placement](#bucket-placement). `PUT` takes `placement` (`null` removes it) and optionally `expected` and `expected_replication_provider_ids`, answering `409` if the stored ones differ. With `"dry_run": true` it writes nothing and answers `{"losses":[...]}`, the protection the change would remove. |
| `GET, PUT /admin/api/buckets/{name}/lifecycle` | Read or replace the lifecycle rules (`{"rules":[...]}`; an empty list removes them). With `expected_rules`, answers `409` if the bucket no longer has those. |
| `GET, PUT, DELETE /admin/api/buckets/{name}/notifications` | Read, replace or remove event notifications (`{"notifications":[{"id","hook_id","events","prefix","suffix"}]}`; events are `object.created` and `object.deleted`). An `id` is listed once per distinct hook and filters. |
| `GET, PUT, DELETE /admin/api/object-tags` | Read, replace or remove the tags of an object or version, within the S3 limits. |
| `POST /admin/api/declarative/plan` | Report what applying the same body would lose, weaken or irreversibly lock. Writes nothing. |
| `GET /admin/api/usage` | Storage usage by provider and bucket. |
| `GET /admin/api/provider-health` | Provider health checks. |
| `GET /admin/api/provider-quotas` | Configured, remote, reserved, available and monthly quota values. |
| `POST /admin/api/providers/{id}/quota/reconcile` | Reconcile one provider's remote quota and inventory usage now. |
| `GET /admin/api/alerts` | List provider, quota and replication alerts. |
| `GET, POST /admin/api/wasm-plugins` | List or validate and install a sandboxed WASI plugin. Module bytes are never returned by list operations. |
| `POST /admin/api/wasm-plugins/validate` | Compile and validate a plugin without installing it. |
| `DELETE /admin/api/wasm-plugins/{id}` | Delete a plugin and its job history. |
| `GET /admin/api/wasm-plugin-jobs` | Inspect durable plugin execution history. |
| `GET, POST /admin/api/embeddings` | List redacted embedding provenance, or import generation-bound vectors from an authenticated external worker. |
| `POST /admin/api/embeddings/search` | Run cosine, dot-product, or L2 search through pgvector/HNSW or the bounded exact fallback. |
| `GET /admin/api/embeddings/capabilities` | Report exact/pgvector backend, ANN status and active HNSW profiles. |
| `POST /admin/api/providers/{id}/test` | Test provider credentials and connectivity. |
| `GET /admin/api/providers/{id}/buckets` | Discover remote buckets. |
| `GET, POST /admin/api/inventory-jobs` | Import or reconcile an existing remote inventory. |
| `GET, POST /admin/api/repair-jobs` | Run durable integrity and replica repair scans. |
| `GET, POST /admin/api/access-credentials` | List or create scoped S3 access keys. |
| `POST /admin/api/access-credentials/{id}/rotate` | Atomically rotate a scoped key. |
| `GET /admin/api/trash` | List recoverable deleted objects (`bucket`, `prefix`, `limit`). With `bucket`, the oldest entries come first; `prefix` needs `bucket`. |
| `POST /admin/api/trash/{id}/restore` | Restore a recoverable object. |
| `DELETE /admin/api/trash/{id}` | Purge a trash entry; needs `?confirm=Purge+permanently`. |
| `PUT, DELETE /admin/api/access-credentials/{id}` | Update or delete a scoped key. |
| `DELETE /admin/api/hooks/{id}` | Delete a hook. |
| `POST /admin/api/repair` | Check and repair one object. |
| `GET, DELETE /admin/api/object-versions` | List versions and delete markers (`bucket`, `prefix`, `key_marker`, `version_id_marker`, `limit`; the limit counts entries), or permanently delete one. |
| `GET, PUT /admin/api/object-retention` | Read or set the retention of an object or version. |
| `GET, PUT /admin/api/object-legal-hold` | Read, place or release a legal hold. |
| `GET, DELETE /admin/api/multipart-uploads` | List or abort multipart uploads in progress. |
| `GET /admin/api/audit-events` | Audit events. |
| `POST /admin/api/lifecycle/run` | Run lifecycle expiration and trash purge now. |
| `GET /admin/api/placement-plan` | Simulate placement and projected storage cost. |
| `GET /admin/api/cost-optimizations` | List estimated provider savings. |
| `GET /admin/api/hooks` | List hooks. |
| `POST /admin/api/hooks` | Create or update hook. |
| `GET /admin/api/hook-deliveries` | Hook delivery history. |
| `GET /admin/api/migrations` | List migration jobs. |
| `POST /admin/api/migrations` | Create a copy/move migration job for a bucket/prefix. |
| `GET /admin/api/objects` | Browse indexed objects. |
| `GET /admin/api/objects/presign` | Generate public presigned GET URL. |
| `DELETE /admin/api/objects` | Delete object after confirmation phrase. |
| `POST /admin/api/declarative/apply` | Apply providers, buckets, hooks and WASM plugins from JSON/YAML through the CLI. |
| `GET /admin/openapi.json` | Fetch the OpenAPI 3.1 admin contract. |

Delete object safely:

```bash
curl -u admin:change-me -X DELETE http://localhost:8080/admin/api/objects \
  -H "Content-Type: application/json" \
  -d '{
    "bucket": "images",
    "key": "demo.txt",
    "confirm": "Delete permanently"
  }'
```

The routes that delete a version or abort a multipart upload, and any request
with `bypass_governance`, need `"confirm":"Delete permanently"`. They use the same
service paths as the S3 gateway, so Object Lock rules apply: a legal hold and
active COMPLIANCE retention answer `409`, and so does active GOVERNANCE retention
without `bypass_governance`. A `limit` outside the range of a listing answers
`400`.

`POST /admin/api/buckets?if_updated_at=<updated_at>` saves the bucket only while
it still has that update time, and answers `409` otherwise. Without it, the
request replaces the whole record.

Audit events cover object, version, provider, hook and bucket deletion, move
migrations, abandoned cleanups, retention, legal hold, multipart aborts,
lifecycle rules and manual lifecycle runs, notifications, object tags, trash
restore and purge, access credential changes, hook and WASM plugin changes, and
WASM operations. A version delete that failed after removing the version is
recorded as partially completed. The actor is the Basic Auth user, or
`oidc:<email> (<subject>)` for an OIDC session. Events never hold secrets, hook
URLs or headers, configuration values or tag values.

## Admin CLI

The binary also manages a running server through the admin API. It never opens
the database directly, so authentication, encryption, Object Lock and audit events
keep applying. `bucketmux admin help` lists every command and flag.

```bash
export BUCKETMUX_ADMIN_URL=http://localhost:8080
export ADMIN_USER=admin ADMIN_PASSWORD=change-me
bucketmux admin status
bucketmux admin apply desired-state.yaml

printf '%s' "$S3_PROVIDER_SECRET" | bucketmux admin providers add \
  --id archive --kind s3-compatible --endpoint https://s3.example.com \
  --bucket remote-bucket --access-key AKIA... --secret-stdin
bucketmux admin providers list --table
bucketmux admin buckets create images --versioning
bucketmux admin objects upload --bucket images --file ./demo.txt
bucketmux admin objects download --bucket images --key demo.txt --out ./copy.txt
bucketmux admin objects delete --bucket images --key demo.txt --confirm "Delete permanently"
```

| Area | Commands |
| --- | --- |
| Providers | `providers list\|add\|edit\|delete\|test\|reconcile\|discover\|abandon-cleanups` |
| Buckets | `buckets list\|create\|edit\|delete`, `buckets placement show\|set\|remove`, `buckets lifecycle get\|add\|set\|remove\|clear`, `buckets notifications get\|set\|clear` |
| Objects | `objects list\|upload\|download\|presign\|delete\|repair\|tags\|set-tags\|delete-tags` |
| Versions and Object Lock | `objects versions\|delete-version\|retention\|set-retention\|legal-hold\|set-legal-hold` |
| Multipart and trash | `multipart list\|abort`, `trash list\|restore\|purge` |
| Jobs | `migrations list\|create`, `inventory list\|create`, `repairs list\|create`, `lifecycle run` |
| Access and hooks | `credentials list\|create\|update\|rotate\|delete`, `hooks list\|create\|edit\|delete\|deliveries` |
| WASM and embeddings | `plugins list\|validate\|install\|delete\|jobs`, `embeddings capabilities\|list\|import\|search` |
| Reports | `health`, `quotas`, `status`, `usage`, `alerts`, `audit`, `placement plan`, `cost`, `openapi` |

`providers add`, `hooks create` and `credentials create` make **enabled**
resources; pass `--enabled=false` to create them disabled. An enabled provider
must pass its connection test. Edit commands only change the enabled state when
the flag is given. `objects upload` accepts `--content-type`, and repeatable
`--metadata name=value` and `--tag key=value`.

Output is JSON; list commands accept `--table`. A command exits `0` on success
and `1` on any failure. `-h` and `--help` print help only where a flag may appear,
so `--key -h` names the object `-h`.

### Secrets

Secrets are never accepted as arguments. Provider secret keys come from stdin
(`--secret-stdin`) or `BUCKETMUX_PROVIDER_SECRET_KEY` (`--secret-env`). Hook
headers, written as `Name: value` lines, come from stdin or
`BUCKETMUX_HOOK_HEADERS` the same way. `credentials create` and
`credentials rotate` print the new secret key, which cannot be read again. Flag
errors never repeat the values you typed.

```bash
printf 'Authorization: Bearer %s\n' "$HOOK_TOKEN" | bucketmux admin hooks create \
  --id notify --url https://example.com/hook --event object.created --secret-stdin
bucketmux admin credentials create --name ci --role read-only --bucket-pattern images
```

### Confirmations

| Operation | Confirmation |
| --- | --- |
| `objects delete`, `objects delete-version`, `multipart abort` | `--confirm "Delete permanently"` |
| `objects set-retention --bypass-governance` | `--confirm "Delete permanently"` |
| `trash purge` | `--confirm "Purge permanently"` |
| `migrations create --mode move` | `--confirm "Migrate permanently"` |
| `providers delete`, `providers abandon-cleanups`, `buckets delete`, `credentials delete\|rotate`, `hooks delete`, `plugins delete`, `lifecycle run`, `buckets lifecycle remove\|clear`, `buckets placement remove`, `objects set-legal-hold --status off` | `--yes` |

These also require `--yes`, and the error says what would happen:

- `buckets create`, `buckets edit`, `buckets lifecycle add|set` and `apply`, when
  they disable versioning or trash, shorten trash retention, shorten or remove
  default retention (or leave COMPLIANCE), drop a replication target, remove a
  placement or one of its shards, stop copying the objects of a shard to a
  target (also with `buckets placement set` and `remove`), remove or
  change a lifecycle rule, add or change an **enabled** rule that expires objects
  or purges trash (an empty prefix covers the whole bucket), or set or lengthen a
  COMPLIANCE default retention.
- `objects set-retention --mode COMPLIANCE`, which is irreversible.
- `buckets notifications set|clear` and `objects set-tags|delete-tags`, when they
  remove or change what is stored.

`apply` replaces whole provider, bucket, hook and WASM plugin records, so
**omitting** a setting clears it, and omitting `enabled` disables, also for a
resource that the file creates. For existing providers, hooks and plugins it
requires `--yes` when anything is disabled, cleared, removed or replaced:
names, locations, credentials, capacity, priority, settings, hook events, URL and
headers, or plugin module, filters, configuration, policy and limits. The server
does the comparison (`/admin/api/declarative/plan`), so an unchanged secret or
header does not need `--yes` and secrets are never sent back. If the comparison
cannot be made, for example against a server without that route, nothing is
applied without `--yes`. The comparison and the apply are separate requests.

`buckets edit` and `buckets lifecycle add|set|remove|clear` fail, without
changing anything, when the bucket or its rules changed since the CLI read them.
All confirmations are made by the CLI; direct API calls are not asked to confirm.

### Emptying a bucket

`buckets delete` only removes an empty bucket. Versions, delete markers, trash
entries, multipart uploads and pending jobs all count.

```bash
bucketmux admin multipart list --bucket docs --table
bucketmux admin multipart abort --bucket docs --key big.bin --upload-id ID --confirm "Delete permanently"
bucketmux admin objects versions --bucket docs --table
bucketmux admin objects delete-version --bucket docs --key a.txt --version-id V --confirm "Delete permanently"
bucketmux admin trash list --bucket docs --table
bucketmux admin trash purge TRASH_ID --confirm "Purge permanently"
bucketmux admin buckets delete docs --yes
```

Repeat the `versions` and `trash` listings until both are empty. Objects written
without versioning are listed as version `null`; on a bucket with trash and no
versioning, deleting that version moves the object to the trash. Add
`--bypass-governance` to delete versions under GOVERNANCE retention. A legal hold
must be released first, and COMPLIANCE retention must expire. A bucket declared in
the configuration file is created again, empty, on restart.

`objects versions --limit` counts versions and delete markers, so a key with many
versions spans several pages; resume with `--key-marker` and
`--version-id-marker`.
`objects download` uses a short-lived presigned URL, so `server.public_base_url`,
when set, must be reachable from the machine running the CLI.

---

## Hooks

BucketMux can call HTTP hooks after object events.

Supported events:

- `object.created`
- `object.deleted`

Hooks support:

- custom HTTP method,
- encrypted secret headers,
- delivery history,
- retries,
- admin visibility.

The ordinary `object.created` payload includes `checksumSHA256` and
`objectUpdatedAt`. External inference workers should return both when importing
results so an overwrite cannot attach a stale vector to the new object. See the
[Gemini image embedding worker](examples/gemini-image-embeddings/README.md) for
a complete asynchronous example.

---

## SQLite and Postgres backends

SQLite is the public single-instance backend name and uses Turso as its embedded engine:

```yaml
store:
  kind: "sqlite"
  sqlite:
    path: "/data/switcher.db"
    max_open_conns: 4
    max_idle_conns: 4
```

The `4/4` pool is a conservative default for mixed reads and serialized writes,
not a hard ceiling. Keep the upload spool and a local provider on the same
filesystem to let BucketMux commit local uploads with a synchronized atomic
rename instead of a second copy. See [Performance and tuning](docs/performance.md).

Use Postgres when you need stronger concurrency or plan to scale multiple BucketMux instances:

```yaml
store:
  kind: "postgres"
  postgres:
    dsn: "postgres://bucketmux:bucketmux@postgres:5432/bucketmux?sslmode=disable"
    max_open_conns: 25
    max_idle_conns: 10
```

Run the optional Postgres integration test with an existing database:

```bash
BUCKETMUX_RUN_POSTGRES_INTEGRATION=1 \
POSTGRES_DSN="postgres://bucketmux:bucketmux@localhost:5432/bucketmux?sslmode=disable" \
go test ./internal/store -run 'TestPostgres(StoreIntegration|LargeByteValues|AtomicQuota|SafetyAcrossInstances)' -count=1 -v
```

---

## Production operations

### Liveness and readiness

- `GET /healthz` is process liveness only. It stays healthy when a dependency fails, so an orchestrator does not create a restart loop.
- `GET /readyz` checks the database, coordination backend and writable multipart staging. It returns `503` while the instance must not receive traffic.
- Provider reachability is visible through `/admin/api/provider-health`; it is not a readiness dependency, because replication and read failover can keep the gateway useful during a provider outage.

The container healthcheck uses `/readyz`. Configure the reverse proxy or load balancer to use the same endpoint.

### PostgreSQL backup and restore

Create a compressed custom-format backup without stopping BucketMux:

```bash
BACKUP_FILE="./backups/bucketmux-$(date +%Y%m%d-%H%M%S).dump" \
make backup-postgres
```

Restore into a new database for validation or disaster recovery:

```bash
BACKUP_FILE="./backups/bucketmux-20260827-130000.dump" \
TARGET_DATABASE="bucketmux_restore" \
make restore-postgres
```

The restore script refuses to overwrite the configured live database. Database backups contain BucketMux metadata and encrypted credentials, not provider object bytes; enable provider-side versioning/replication or independent backups for the underlying storage. Test restores regularly and protect both the dump and `MASTER_KEY`.

### Deployment checklist

- terminate TLS at a trusted proxy and pass the original `Host` and scheme,
- generate unique high-entropy master, gateway, admin, database and Redis secrets,
- use Postgres plus Redis and shared multipart staging for multiple instances,
- use shared remote object providers in multi-instance mode,
- keep upload limits aligned between BucketMux and the reverse proxy,
- send traffic only to `/readyz`-healthy replicas and collect `/metrics`,
- retain rotated application/proxy logs outside ephemeral containers,
- schedule PostgreSQL backups and provider-data protection, then rehearse restore,
- protect the admin route with TLS and preferably a VPN or trusted network,
- pin and scan the exact image digest promoted to production.

---

## GitHub Actions Docker image

The repository includes a workflow that gates and publishes the Docker image to GitHub Container Registry:

```text
.github/workflows/docker-image.yml
```

Behavior:

- pull requests run tests, the race detector, vet, static analysis, vulnerability scans, MiniStack S3 end-to-end, Uppy 6 in Chromium, native Fetch presigned multipart, provider migrations through the API and UI, multi-instance process/provider failover plus database restore, the k6 performance regression, and an image build without pushing,
- pushes to `main` or `master` publish only after all quality and security jobs pass,
- version tags like `v1.2.3` publish semver tags,
- the default branch also publishes `latest`,
- published images include provenance and an SBOM attestation,
- every published image digest is keyless-signed with Sigstore Cosign,
- Dependabot checks GitHub Actions, Go modules and container images weekly,
- images are pushed to:

```text
ghcr.io/<owner>/<repo>
```

Example pull:

```bash
docker pull ghcr.io/<owner>/<repo>:latest
```

The workflow uses GitHub's `GITHUB_TOKEN` with `packages: write`. If the package is not visible after the first push, check the repository/package permissions in GitHub Container Registry.

To prevent merges when CI fails, protect `main` in the GitHub repository ruleset and require these status checks: `Test, race, vet and build`, `Static analysis`, `Vulnerability and image scan`, `MiniStack S3 end-to-end`, `Uppy 6 browser compatibility`, `Fetch presigned multipart`, `imgproxy 4 S3 compatibility`, `Migration API and UI end-to-end`, `Multi-instance HA and restore`, and `k6 performance regression`.

---

## Testing

Source builds and quality gates use Go 1.27.4. The version is pinned in
`.go-version`, `go.mod`, Docker, and GitHub Actions.

Run the full test suite:

```bash
make test
```

Run the same local quality gates used by CI after installing `staticcheck`, `golangci-lint`, and `govulncheck`:

```bash
make ci
```

Or directly:

```bash
GOCACHE=/tmp/go-build GOMODCACHE=/tmp/go/pkg/mod go test ./...
```

Optional integration tests:

```bash
make test-bun
make test-fetch
make test-imgproxy
make test-k6
make test-migration
make test-ministack
make test-multi-instance
make test-uppy
make test-seaweedfs
REDIS_ADDR=127.0.0.1:6379 make test-redis
```

The provider adapters can also run against local emulators:

```bash
# Azurite, started with -e AZURITE_ACCOUNTS="devstoreaccount1:$KEY"
BUCKETMUX_AZURITE_ENDPOINT=http://127.0.0.1:10000/devstoreaccount1 \
BUCKETMUX_AZURITE_ACCOUNT_KEY="$KEY" \
  go test ./internal/provider -run TestAzurite -count=1

# Any S3 server; SeaweedFS verifies request signatures
BUCKETMUX_S3_EMULATOR_ENDPOINT=http://127.0.0.1:8333 \
BUCKETMUX_S3_EMULATOR_ACCESS_KEY=... BUCKETMUX_S3_EMULATOR_SECRET_KEY=... \
  go test ./internal/provider -run TestEmulator -count=1
```

CI lints with staticcheck 2026.2.2 and golangci-lint v2.15.0.

---

## Security notes

BucketMux is a storage gateway. Treat it like infrastructure.

Recommended baseline:

- run behind TLS,
- use a strong `MASTER_KEY`,
- use strong S3 gateway credentials,
- keep admin enabled only on trusted networks,
- put admin behind a reverse proxy/VPN if exposed remotely,
- mount persistent data volumes,
- back up the database,
- rotate provider credentials when needed.

Uploaders choose the bytes and content type of an object, and objects can share
the origin of the admin UI. Every S3 response therefore carries
`Content-Security-Policy: sandbox allow-downloads` and
`X-Content-Type-Options: nosniff`: HTML or SVG objects run no script. Images,
audio, video and downloads keep working, but browser features that need scripts
or the object's origin do not, including some built-in PDF viewers and static
websites served from the gateway. Admin OIDC login requires
`admin.oidc.allowed_groups`, or `admin.oidc.allow_any_user: true` to trust every
identity of the issuer. Provider errors and health messages are redacted so that
they do not carry the credentials of provider URLs.

BucketMux limits gateway uploads, multipart parts and admin mutation bodies; rejects cross-site admin mutations; uses constant-time Basic Auth comparison; and emits restrictive browser security headers. The production Nginx example also applies request and connection limits. These controls do not replace TLS, network isolation or external abuse monitoring.

SigV4 requests, both header-signed and presigned, must sign `host` and every
`x-amz-*` header they send. `x-amz-content-sha256` is the only exception: header
authentication already binds it as the payload hash, and it has no effect on
presigned requests.

Browser POST policies follow the AWS rules. The policy must constrain `bucket`
(exact match) and `key`, and every form field needs a condition, including
`x-amz-algorithm`, `x-amz-credential` and `x-amz-date`. Only `x-amz-signature`,
`policy`, `file` and `x-ignore-*` fields are exempt. Form fields cannot be
repeated, and a `bucket` field must match the bucket in the URL.

POST uploads are streamed. The `file` field must come last (later fields are
ignored). The fields before it are limited to 100 fields and 64 KiB
(`MaxPostPreDataLengthExceeded`), and the signature and policy are verified
before the file is read. A file outside `content-length-range` returns
`400 EntityTooLarge` or `400 EntityTooSmall`.

### Scoped credential permissions

Changing bucket settings needs its own permission:

| Operation | Permission |
|---|---|
| Create a bucket | `s3:CreateBucket` |
| `PUT ?versioning` | `s3:PutBucketVersioning` |
| `PUT ?object-lock`, or `CreateBucket` with `x-amz-bucket-object-lock-enabled: true` | `s3:PutBucketObjectLockConfiguration` |
| `PUT ?notification` | `s3:PutBucketNotification` |
| `DeleteBucket` | `s3:DeleteBucket` (the credential's prefix patterns must cover the whole bucket) |
| `ListMultipartUploads` | `s3:ListBucketMultipartUploads` |

Some powers are never implied by a role. A `read-write` credential with an
**empty** permission list can read and write objects, but needs a permission list
that grants them to:

| Operation | Permission |
|---|---|
| Set or change retention (`PUT ?retention`, or the retention headers on uploads, copies and multipart or POST uploads) | `s3:PutObjectRetention` |
| Set or **release** a legal hold (`PUT ?legal-hold`, or the legal hold header, `OFF` included) | `s3:PutObjectLegalHold` |
| Bypass governance retention | `s3:BypassGovernanceRetention` |
| `DeleteBucket` | `s3:DeleteBucket` |
| Enable or suspend versioning (later writes in a suspended bucket destroy the `null` version) | `s3:PutBucketVersioning` |
| Enable Object Lock, which cannot be disabled | `s3:PutBucketObjectLockConfiguration` |
| Replace the event notification configuration | `s3:PutBucketNotification` |

The root credential, `admin` credentials and the wildcards `*` and `s3:*` keep
all of them.

**Migration:**

- A credential with an empty permission list that sets retention or legal holds,
  or deletes buckets, now gets `403 AccessDenied`. Because a permission list
  restricts a credential to what it names, give such a credential either `s3:*`,
  or every permission it needs, for example `s3:GetObject`, `s3:PutObject`,
  `s3:DeleteObject`, `s3:ListBucket`, `s3:ListAllMyBuckets`,
  `s3:ListBucketMultipartUploads` and the new one.
- A credential whose permission list names only `s3:CreateBucket` can no longer
  change versioning, Object Lock or notification settings. Add the permissions
  of the first table if it must.
- A `read-write` credential with an empty list can no longer change versioning,
  Object Lock or notifications, nor create a bucket with Object Lock enabled.

Replication and lifecycle rules have no S3 routes; only administrators change
them. Deleting a specific object version is covered by `s3:DeleteObject`.

### Object Lock rules

Default retention takes either `Days` (1 to 36500) or `Years` (1 to 100), never
both. The same limit applies to the admin API and YAML; the service refuses to
start when the YAML sets days without a valid mode or outside the range. Invalid
values already stored make uploads to that bucket fail until corrected, instead
of storing unprotected objects. A stored retain-until date earlier than its
object, as older releases could produce by arithmetic overflow, keeps the object
locked until a new retention is set. Deletes, restores and attribute changes are
conditional on the lock state in the database, so they hold across replicas.
Lifecycle expiration only deletes the exact content it listed.

BucketMux encrypts provider secrets at rest using `MASTER_KEY`, but anyone with admin access can configure storage behavior. Protect admin credentials accordingly.

---

## Compatibility scope

BucketMux targets practical Core S3 compatibility. It does not aim to be a full AWS S3 clone.

Implemented and covered by compatibility tests:

- path-style buckets; object keys are opaque, so `//`, `.` and `..` are kept as written,
- object put/get/head/delete, copy and multi-delete; deleting a missing key succeeds with `204`,
- `DeleteBucket` for empty buckets,
- ListObjects (v1 and v2) and ListObjectVersions with `prefix`, `delimiter`, markers or continuation tokens, `max-keys` and `encoding-type=url`, in UTF-8 binary order; objects without versions are listed as version `null`,
- multipart upload, including ListMultipartUploads and ListParts pagination, and browser presigned POST,
- `aws-chunked` uploads with trailing checksums, in both the AWS and the minio-go trailer forms,
- reads and listings of a missing bucket return `NoSuchBucket` and never create it (uploads still do),
- SigV4 header auth,
- SigV4 presigned URLs, including headers that an SDK moves into the query,
- CORS for browser uploads,
- range and conditional reads with S3 precedence, and `response-*` overrides,
- standard headers (`Content-Type`, `Content-Disposition`, `Cache-Control`, `Content-Encoding`, `Content-Language`, `Expires`), lower-case user metadata and object tags,
- S3 ETags: the MD5 of single-part objects and parts, and the `<md5 of part MD5s>-<parts>` form for multipart objects,
- versioning and delete markers,
- retention and legal hold,
- S3-shaped bucket event notification configuration.

Not currently implemented:

- ACLs, server-side encryption (SSE-S3, SSE-KMS, SSE-C) and storage classes,
- SigV2 signatures,
- virtual-hosted-style URLs,
- AWS IAM policy documents (BucketMux provides scoped keys and roles instead),
- provider-native S3 replication configuration,
- `partNumber` on `GetObject` and `HeadObject`,
- all AWS-specific error edge cases.

### Client behaviour

**Clients.** Use path-style addressing (`forcePathStyle` / `UsePathStyle` when
the endpoint is a host name). aws-cli v1 and botocore presign with legacy SigV2
by default in `us-east-1`; set `signature_version = s3v4`.

**Request modes the gateway does not provide are refused**, so that no client
believes it got them. Any `x-amz-server-side-encryption*` header (including
SSE-C and copy-source SSE-C) and `x-amz-website-redirect-location` return `501`.
`x-amz-acl` accepts `private`, `bucket-owner-full-control` and
`bucket-owner-read`; other ACLs and `x-amz-grant-*` return
`400 AccessControlListNotSupported`. `x-amz-storage-class` accepts `STANDARD`
and `REDUCED_REDUNDANCY` (stored as `STANDARD`); other classes return
`400 InvalidStorageClass`. The same applies to POST form fields.

**Presigned URLs.** `x-amz-meta-*`, `x-amz-tagging`, `x-amz-checksum-*`,
`x-amz-acl` and `x-amz-storage-class` in the query act like the header; other
`x-amz-*` parameters return `501`. A query checksum that is the digest of an
empty body is ignored: aws-sdk-js signs it by default when it does not know the
body. Any other query checksum is verified, which is stricter than AWS.

**Buckets.** `DeleteBucket` returns `409 BucketNotEmpty` while the bucket has
objects, versions, delete markers, trash entries, multipart uploads, replicas or
pending migration, repair or inventory jobs. The check is atomic in the
database, also across replicas: a write that loses the race fails with
`NoSuchBucket`. Uploading to a missing bucket still creates it. **A bucket
declared in YAML can be deleted, and is created again, empty, at the next
start**; remove it from the configuration too.

**Versioning suspended.** As in S3, a write or delete in a bucket without
versioning replaces the stored `null` version: the earlier `null` content is
reclaimed (a delete keeps it in the trash when the bucket has one), and a
protected `null` version refuses the change. Other versions are kept. Unlike S3,
such a delete adds no `null` delete marker. Databases of earlier releases may
hold two `null` versions of a key; the current object is then the `null` version
for every operation and listing, and deleting it by `versionId=null` reveals the
older one.

**Deletes.** Deleting a missing key returns `204`. Unlike S3, it creates no
delete marker in a versioned bucket.

**Errors** carry `RequestId` (also in `x-amz-request-id`) and `Resource`.
Server and provider failures return `500 InternalError` without internal detail;
the cause is logged with the request ID. (Earlier releases returned
`502 ProviderError` with the provider message.)

### Upgrading

The schema changes are additive and applied at startup. Downgrading is not
supported.

- **Providers.** Read [Vercel Blob](#vercel-blob) before upgrading a public
  store. Providers that an earlier release marked as having refused credentials
  stay excluded until a provider health test succeeds.
- **Permissions.** See [Scoped credential permissions](#scoped-credential-permissions).
- **Replicas.** Copies an earlier release gave up on are retried again, once.
  Stop every old instance first: one still running gives up on them again. New
  replica indexes are created at startup. See [Replication](#replication).
- **ETags.** New writes get S3 (MD5) ETags. Existing objects keep the ETag they
  were stored with (a SHA-256 digest for the local provider), also after a
  migration or repair, so cached ETags and `If-Match` keep working. Tools that
  compare ETags with a local MD5 will not match such objects until they are
  rewritten. The SHA-256 checksum is still stored and used for integrity.
- Objects written by earlier releases have no stored standard headers.
- **No rolling upgrades.** Stop every replica, upgrade them all, then start
  them. An older replica does not record S3 ETags or headers, and does not
  honour bucket deletion. **Do not downgrade**: restore the database backup
  taken before the upgrade instead.
- **Startup checks.** The service now refuses published example credentials off
  loopback ([Quick start](#quick-start)) and OIDC admin login without an
  allowlist or `allow_any_user`.
- **Multipart uploads** older than the expiry without activity are removed soon
  after the first start. Set `MULTIPART_UPLOAD_TTL_HOURS=-1` to keep them.

---

## License

BucketMux is licensed under the **GNU Affero General Public License v3.0**.

See [`LICENSE`](LICENSE) for the full license text.
