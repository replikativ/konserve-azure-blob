# Changelog

## Unreleased

- Add conditional deletes: `k/dissoc` with `:expected-revision` sends the ETag in
  `If-Match`. `konserve.gc/sweep!` uses it to keep a key that was rewritten after
  it was listed, and deletes keys that have a revision one by one instead of
  through Blob Batch. Requires konserve 0.9.430.
- Accept Konserve 0.9.417 secrets and references for `:connection-string`.
  Reopening a store picks up a rotated connection string.
- Add the `:azure-blob` konserve backend.
- Support Azure Identity, connection strings, explicit credentials, and
  injected service clients.
- Add ETag/`If-Match` optimistic locking with HTTP 412 conflict handling.
- Add local and CircleCI integration tests against Azurite 3.36.0.
- Align git-derived versions and GitHub releases with the konserve cloud
  adapters.
- Stream binary values and internal blob copies instead of buffering complete
  blobs in memory.
- Validate metadata and EDN component lengths before allocation, with
  configurable size limits.
- Bound the shared Azure client cache and blocking-I/O executor, and report
  executor saturation to callers.
- Await asynchronous streaming callbacks, realize paged listings on the I/O
  executor, and avoid retaining stale ETags or payloads in exception data.
- Support konserve 0.9.407's bounded GC sweeps: `konserve.gc/sweep!` reads one
  List Blobs page at a time and deletes through Azure Blob Batch (at most 256
  deletes per request), reporting refused deletes per key.
- Fix key listing and `delete-store` for nested store paths: the store at
  `parent` no longer lists, sweeps or deletes the objects of a store at
  `parent/child` in the same container.
