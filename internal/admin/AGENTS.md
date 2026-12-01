# ADMIN PACKAGE KNOWLEDGE BASE

## OVERVIEW

`internal/admin` serves the optional embedded admin UI and admin REST API. It owns Basic Auth checks, the inline HTML template, provider/bucket/hook/migration/object APIs, presign generation, and destructive-action confirmations.

## WHERE TO LOOK

| Task | Location | Notes |
|------|----------|-------|
| Route dispatch | `handler.go:ServeHTTP` | Manual switch over `/admin` and `/admin/api/*`. |
| Auth | `handler.go:authorized` | HTTP Basic Auth from `svc.Config.Admin`. |
| Provider forms/API | `handler.go` | `createProviderFromForm`, `providers`, `providerByID`. |
| Hook forms/API | `handler.go` | `createHookFromForm`, `hooks`, `hookDeliveries`. |
| Object browser/API | `handler.go` | `listAdminObjects`, `presignObjectURL`, `deleteAdminObject`. |
| Migration API | `handler.go:migrations` | Creates copy/move migration jobs. |
| Versions, lock, multipart, lifecycle, audit and trash listing | `protection.go` | Also `queryLimit` and `writeProtectionError`. |
| Notifications, object tags, upload attributes | `attributes.go` | Calls the same `app.Service` paths as the S3 API. |
| Declarative apply and plan | `automation.go`, `plan.go` | Plan decodes like apply and writes nothing. |
| Audit helpers | `audit.go` | `audit`, hook and WASM plugin upserts. |
| Template | `handler.go:indexTemplate` | Embedded UI, JS, dialog IDs, labels. |

## ROUTES

| Method | Path | Handler |
|--------|------|---------|
| `GET` | `/admin` | Admin page. |
| `POST` | `/admin/providers` | Provider form create/update. |
| `POST` | `/admin/providers/{id}/delete` | Provider form delete. |
| `POST` | `/admin/hooks` | Hook form create/update. |
| `POST` | `/admin/hooks/{id}/delete` | Hook form delete. |
| `POST` | `/admin/buckets` | Bucket form create/update. Refuses `409` with `losses` until `confirm_losses=on` when `BucketReplacementRisks` is not empty, and `409` when `if_updated_at` is stale. |
| `POST` | `/admin/upload` | Multipart form object upload. |
| `GET,POST` | `/admin/api/providers` | Provider JSON list/create/update. |
| `DELETE` | `/admin/api/providers/{id}` | Provider JSON delete. |
| `POST` | `/admin/api/providers/{id}/cleanups/abandon` | Drops pending blob cleanups of an unreachable provider; needs `confirm`. |
| `GET,POST` | `/admin/api/hooks` | Hook JSON list/create/update. |
| `DELETE` | `/admin/api/hooks/{id}` | Hook JSON delete. |
| `GET` | `/admin/api/hook-deliveries` | Delivery history. |
| `GET,POST` | `/admin/api/buckets` | Bucket list/create/update. |
| `DELETE` | `/admin/api/buckets/{name}` | Delete an empty bucket; `409` otherwise; audited. |
| `GET,PUT,DELETE` | `/admin/api/buckets/{name}/placement` | Placement; PUT needs `placement` (`null` removes), optional `expected` and `expected_replication_provider_ids` (`409`). `dry_run` returns `losses` and writes nothing. Writes route by it. |
| `GET` | `/admin/api/usage` | Provider/bucket usage. |
| `GET` | `/admin/api/provider-health` | Provider health. |
| `GET` | `/admin/api/objects` | Object browser JSON. |
| `GET` | `/admin/api/objects/presign` | Public GET presign. |
| `DELETE` | `/admin/api/objects` | Delete object with confirmation. |
| `GET,POST` | `/admin/api/migrations` | List/create migration jobs. |
| `GET,PUT` | `/admin/api/buckets/{name}/lifecycle` | Rules; optional `expected_rules` compare-and-swap. |
| `GET,PUT,DELETE` | `/admin/api/buckets/{name}/notifications` | Event notifications. |
| `GET,PUT,DELETE` | `/admin/api/object-tags` | Object or version tags. |
| `GET,DELETE` | `/admin/api/object-versions` | Paged by entry (`key_marker`, `version_id_marker`); delete needs `confirm`. |
| `GET,PUT` | `/admin/api/object-retention`, `/admin/api/object-legal-hold` | Object Lock; governance bypass needs `confirm`. |
| `GET,DELETE` | `/admin/api/multipart-uploads` | List or abort; abort needs `confirm`. |
| `GET` | `/admin/api/audit-events` | Audit log. |
| `POST` | `/admin/api/declarative/apply`, `/admin/api/declarative/plan` | Apply, or report what applying would lose. |

## CONVENTIONS

- Admin only mounts when `svc.Config.Admin.Enabled` is true in `internal/httpserver/http.go`.
- Basic Auth or an OIDC session is mandatory for every admin route. `authenticate` records the verified identity, which `app.AuditActorFromRequest` returns.
- Record audit events through `h.audit`. Never put secrets, URLs, headers, configuration or tag values in them.
- Every listing reads `limit` with `queryLimit`: out of range is `400`.
- A new route also goes in the `openapi` map.
- Some form handlers return JSON only when `Accept` contains `application/json`; otherwise they redirect/render HTML flows.
- Object delete confirmation phrase is exactly `Delete permanently`.
- Move migration confirmation phrase is exactly `Migrate permanently` from `internal/app`.
- The only external script is `HTMXScriptURL`, which the server CSP names exactly; change both together.
- OIDC identities need an allowed group unless `allow_any_user` is set.
- Upsert APIs clear a client-sent bucket `CreatedAt`: `Service.SaveBucket` only updates records that carry one.
- Presign default expiry is 900 seconds; accepted range is `1..604800`.
- Public presign base URL prefers `server.public_base_url`, then forwarded headers, then request host.
- Empty provider secret/hook header inputs preserve existing encrypted values.
- The provider form owns only the settings in `providerFormFields`; it keeps the others, which `settings_extra` (`key=value` lines, `key=` removes) changes.
- Admin responses replace the server's `Referrer-Policy: no-referrer` with `same-origin`. Under `no-referrer`, browsers post native forms with `Origin: null`, and over plain HTTP off loopback they send no Fetch Metadata either; `sameOriginRequest` keeps refusing `null`.
- Edit buttons (`data-edit-provider|bucket|hook|credential`, `data-placement-bucket`) load records from the JSON APIs; the placement dialog asks for a `dry_run` before saving and sends `expected`.

## ANTI-PATTERNS

- Provider deletion returns `409` while the provider is in use or a bucket placement names it (`store.ErrProviderInUse`); do not delete around `Store.DeleteProvider`. For an unreachable provider, `Service.AbandonProviderCleanups` (confirmation `Abandon cleanups permanently`) is the only way to drop its pending cleanups; its audit events commit with the deletion.
- Do not change dialog IDs, input names, or confirmation phrases without updating `handler_test.go`.
- Do not expose stored secrets in HTML or JSON; UI copy says existing secrets are never shown.
- Do not add admin endpoints outside the Basic Auth gate.
- Do not assume JSON error responses unless the client asks for JSON.
- Do not bypass audit events for destructive admin operations.

## TESTING NOTES

- Run admin tests with `go test ./internal/admin -count=1 -v`.
- Tests use `app.NewService` with temp SQLite DBs and call handlers through `httptest`.
- `handler_test.go` asserts UI strings, dialog IDs, API shapes, presign behavior, deletion confirmations, and side effects in `svc.Store`.
