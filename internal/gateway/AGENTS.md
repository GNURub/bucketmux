# GATEWAY PACKAGE KNOWLEDGE BASE

## OVERVIEW

`internal/gateway` implements the public S3-compatible HTTP surface plus Uppy browser-upload helpers. It translates HTTP requests into `app.Service` calls and preserves S3-like XML, SigV4, range, CORS, and multipart behavior.

## WHERE TO LOOK

| Task | Location | Notes |
|------|----------|-------|
| S3 route dispatch | `handler.go` | `ServeHTTP`, bucket/object operations, list, range, CORS. |
| SigV4/auth | `auth.go` | `Authenticator`, direct headers, header SigV4, presigned URL validation. |
| Presigning | `presign.go` | URL signing helpers used by admin/Uppy flows. |
| Multipart S3 API | `multipart.go`, `multipart_listing.go` | Initiate/upload/complete/abort; ListMultipartUploads and ListParts. |
| Object listing | `listing.go` | ListObjects v1/v2 paging, common prefixes, `encoding-type`. |
| Reads | `reads.go`, `headers.go` | Conditional precedence, ranges, object headers, `response-*` overrides. |
| Refused request modes | `request_modes.go` | SSE/ACL/storage-class policy and presigned query hoisting. |
| Errors | `errors.go` | Request IDs, auth error codes, sanitised internal errors. |
| POST upload | `post_form.go` | Streams the form: bounded fields, policy check before the file, size range while reading. |
| Completion checksums | `completion.go` | Parses multipart integrity promises; unverifiable ones return 501. |
| Version listing | `version_listing.go` | Markers, delimiter and truncation. |
| Uppy API | `uppy.go` | `/uppy/s3/*` JSON helpers. |

## CONVENTIONS

- Public bucket/object access is path-style: `/{bucket}/{key}`.
- Simple auth headers are `X-S3LS-Access-Key` and `X-S3LS-Secret-Key`.
- SigV4 supports header auth and presigned URLs; accepted clock skew for header auth is 15 minutes.
- Presigned URL expiry must be `1..604800` seconds.
- Region defaults to `auto` when config region is empty.
- CORS exposes browser-relevant headers including `ETag` and BucketMux metadata headers.
- One byte range is served. Invalid or multiple ranges are ignored (`200`); only unsatisfiable ones return `416`.
- Clients see `ObjectRecord.ClientETag()` (S3 MD5 form). `ObjectRecord.ETag` is the provider's value: adapters and generation CAS depend on it.
- Standard headers travel in `ObjectRecord.Headers`; user metadata is written with lower-case wire names.
- S3 XML response shapes live beside handlers; tests assert compatibility details.

## ANTI-PATTERNS

- Do not put `err.Error()` of a server or provider failure in a response; use `writeObjectError`, which logs it with the request ID.
- Do not ignore a header or presigned parameter that promises encryption, access or storage behaviour; refuse it in `request_modes.go`.
- Do not route S3 paths through `http.ServeMux`: it rewrites `//`, `.` and `..` in object keys.
- Do not call `ParseMultipartForm` or read a POST file before `AuthorizePostPolicy` succeeds.
- Do not accept an integrity header that is not verified before the commit.
- Bare-LF line endings are accepted only for `aws-chunked` trailer lines (minio-go); chunk framing stays CRLF.
- Bucket configuration routes need their own permission, not `s3:CreateBucket`.
- `explicitPermissions` (retention, legal hold, governance bypass, `DeleteBucket`) are never implied by an empty permission list.
- `getObject` passes `requestedRange(r)` to `app.OpenObject`; `serveObject` must be told whether the body is already positioned.
- Do not add virtual-hosted-style assumptions; README says local deployments should use path-style URLs.
- Do not change auth header names without updating README, tests, and client examples.
- Do not skip canonical request ordering or lowercase signature comparisons in SigV4 paths.
- Do not implement multipart behavior only in Uppy helpers; keep S3 multipart routes working too.
- Do not forget CORS/exposed headers when adding browser-facing upload flows.

## TESTING NOTES

- Run gateway tests with `go test ./internal/gateway -count=1 -v`.
- Bun compatibility is gated: `BUCKETMUX_RUN_BUN_INTEGRATION=1 make test-bun` and requires a local `bun` binary.
- Important test files: `auth_test.go`, `object_lifecycle_test.go`, `multipart_test.go`, `uppy_test.go`, `bucket_test.go`, `range_test.go`.
