# Changelog

This project follows [Semantic Versioning](https://semver.org/). Library release
versions are independent of the RedisAdapter wire-protocol version.

## [Unreleased]

### Fixed

- `RedisCache::copyReadBuffer()` could race when two readers first used a cold
  cache: both filled the shared buffers under the shared lock. The first fill now
  runs under the exclusive lock, and the copy still runs under the shared lock.

### Added

- `RedisAdapter::pipeline()` queues stream writes to any keys and sends them in
  one round trip, returning what each equivalent direct call would return.
- `Pipeline::addSingleListView()` queues a list write that borrows the caller's
  buffer instead of copying it; the buffer must stay valid until `exec()` returns.
- hiredis allocates through a large-buffer cache, so its per-write command and
  output buffers are reused instead of being mapped and zero-filled on every
  large add. A regression test checks page faults per 1 MiB add.
  The cache's allocator callbacks are `noexcept`: if its own bookkeeping can't
  allocate, hiredis gets `NULL` (OOM) and no block is leaked or lost (#154).
  The cache is created before hiredis's allocators are replaced; if it can't be,
  hiredis keeps its existing allocator for the life of the process.
  When the cache is full, the blocks freed longest ago are evicted first; a
  cached block serves requests at most one size smaller; blocks over half the
  limit aren't cached. A one-off block can no longer keep part of a steady
  workload out of the cache.
- Read-side status, observed/delivered cursors and captured-epoch callbacks.
- Opt-in per-subscription continuity inspection with a bounded, persistent scheduler.
- `RA_REJECTED` and structured stream write/trim results with error text and a
  topology-refresh decision, available to real and mock consumers.
- Owned subscription handles, exact stream snapshots and shared safe wire decoders.
- Configurable per-stream XREAD entry count and behavior-focused lifecycle tests.
- Independent connect timeout, dedicated blocking-reader pool, private Redis
  fixtures and automatic CI for stacked PRs.
- `RA_Options::dogkey` selects the watchdog hash (`{baseKey}:<dogkey>`, default
  `watchdog`), so a process can keep its watchdog apart from another's.
- `RedisConnection::hsetExpire()` sets a hash field and its expiration in one
  `MULTI`/`EXEC`.
- Watchdog tests, including proxy fault injection between a field's write and its
  expiration.

### Changed

- The direct `addSingleList()` sends the caller's buffer without copying it.
- Pipeline-generated host timestamps increase per key across queued calls when
  clock ticks repeat or move backward; explicit timestamps remain unchanged.
- Callers must use `!ok()` or inspect `err()`; checking only the historical
  `RA_NOT_CONNECTED` sentinel no longer covers all failures.
- `addValues()` and `addLists()` send all their items in one round trip. After a
  transport failure, items whose replies arrived keep their timestamps; later
  items were already sent, so they are omitted as unconfirmed rather than left
  unattempted. Exact batch trimming is selectable.
- Batches no longer send a final `XTRIM`; each item's `XADD` carries the trim as
  `MAXLEN`. The stream is trimmed as each item is accepted, and an all-rejected
  batch leaves history alone. The retention target counts items sent, not
  accepted. A user allowed `XADD` but denied `XTRIM` can now trim through batches.
- Failed stream writes are not replayed. Rejection can represent a transient
  server refusal.
- Connections support standalone Redis over TCP or Unix-domain sockets only.
  Redis Cluster is unsupported. A one-time `CLUSTER INFO` check after successful
  `PING` rejects detected Cluster endpoints. Server refusals, including ACL
  denial, accept the endpoint without proving it is standalone. The decision is
  cached; reconnects never repeat detection. Transport failures leave the check
  pending. Cluster users must migrate their endpoint and data to standalone Redis
  before upgrading.
- The `{baseKey}:subKey` braces remain required for wire-protocol compatibility.
  These changes do not bump the library or wire-protocol version.

- `petWatchdog()` returns false when the watchdog no longer exists; it used to
  report success. It only renews: `addWatchdog()` re-creates an expired watchdog.
- The automatic watchdog renews every 500 ms instead of 900 ms; the expiration
  stays 1 s. With 100 ms of slack, renewals delayed by the network or a busy
  host let the field lapse every few seconds on a Red Pitaya under load.

### Removed

- Redis Cluster clients, routing and related test fixtures.
- The low-level `RedisConnection::keyslot()` helper and `copy()`'s `-2`
  cross-slot result. Copy and rename no longer use cross-slot fallbacks.

### Fixed

- Cache destruction retires only its owned reader and keeps in-flight callback
  state alive; independent caches sharing a stream remain subscribed.

- Wrong-type/read-denied quarantine uses XREAD permissions and keeps healthy
  neighbours flowing, including legacy registrations after an owned peer is removed.
- Unsupported/denied inspection cannot suppress normal reads.
- Idle replies, socket failures, empty retention loss and inactive-handle status
  have distinct diagnostics; queued older-epoch batches are fenced.
- READONLY refreshes future connections while preserving its known-rejection status.
- Callback capture cleanup outside worker and reader locks, including exceptions
  and canceled jobs; peer registrations survive handle removal.
- Tail resolution retries, rejection-aware snapshots and future-only failure cursors.
- Exact-width legacy decoding: malformed single items return `RA_INVALID_PAYLOAD`,
  malformed typed callback entries are skipped, and empty arrays remain valid data.
- Finite shutdown cycles, startup/shutdown fencing and complete-batch sharing.
- Failed connection replacements preserve working clients and command availability.
- The automatic watchdog re-creates its field once it has expired (Redis restart,
  an unreachable server, or a late renewal); before, it stayed missing for the
  life of the process.
- A watchdog field can no longer be left without an expiration. `addWatchdog()`
  used to send `HSET` and then `HEXPIRE`. `HSET` clears an expiration, so a crash,
  a dropped connection, or a failed `HEXPIRE` between the two (including Redis
  < 7.4) left a field reporting the process alive indefinitely. The field and its
  expiration are now set in one transaction, and renewals use only `HEXPIRE`.
  An ACL change landing between queueing and `EXEC` that refuses both `HEXPIRE`
  and `HDEL` can still leave the field without an expiration; this is documented
  rather than closed with a server-side script.
- The watchdog thread waits on a real mutex, so the destructor's wake-up can't be
  lost.

## [0.1.0] - 2026-07-15

Initial public library release.

### Added

- RedisAdapter Protocol Specification v1.0.
- Versioned source releases containing all pinned git submodules.
- BSD 3-Clause licensing, government-rights notice, and third-party inventory.
- Public build/test CI, contribution guidance, security policy, and organized
  user, integrator, and maintainer documentation.

### Changed

- Switched every submodule remote to HTTPS for anonymous recursive clones.
- Made connection replacement safe for concurrent in-flight Redis operations
  and restored registered readers after lazy reconnection.
- Made the already non-movable `RedisConnection` contract explicit, removing a
  misleading defaulted-move compiler warning.
- Replaced the checked-in Redis test executable with a pinned official Redis
  7.4 container in CI.
- Stopped the optional benchmark target from building Google Benchmark's own
  upstream test suite.

[0.1.0]: https://github.com/fermi-ad/redis-adapter/releases/tag/v0.1.0
