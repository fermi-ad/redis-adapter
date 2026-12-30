# C++ API Guide

This guide groups the public API by behavior. The declarations in
[`RedisAdapter.hpp`](../RedisAdapter.hpp) and
[`RedisConnection.hpp`](../RedisConnection.hpp) remain authoritative.

## Construction and connections

```cpp
RA_Options options;
options.cxn.host = "redis.example.org";
options.cxn.port = 6379;
options.cxn.user = "instrumentation";
options.cxn.password = "secret";

RedisAdapter redis("BPM01", options);
```

`RedisAdapter` supports standalone Redis over TCP or a Unix-domain socket only.
Setting `cxn.path` selects a Unix-domain socket and makes `host` and `port`
inapplicable. Redis Cluster is unsupported. After the first successful `PING`,
the adapter sends `CLUSTER INFO` before making clients available. Any successful
reply rejects the endpoint as Cluster. A server refusal, including a standalone
server's disabled-Cluster response or ACL denial, accepts the endpoint; this does
not prove it is standalone. Unexpected refusals are logged. The decision is
cached, and reconnects never repeat the probe. A transport failure fails that
connection attempt and leaves detection pending for the next successful attempt.
Users of a Cluster deployment must migrate their endpoint and data to standalone
Redis before upgrading.

| Option | Type | Default | Meaning |
| --- | --- | --- | --- |
| `cxn.path` | `std::string` | empty | Unix-domain socket path; when set, use a socket instead of TCP. |
| `cxn.host` | `std::string` | `127.0.0.1` | TCP host or address. |
| `cxn.port` | `uint16_t` | `6379` | TCP port. |
| `cxn.user` | `std::string` | `default` | Redis ACL username. |
| `cxn.password` | `std::string` | empty | Redis ACL password. |
| `cxn.timeout` | `uint32_t` | `500` | Command socket timeout and logical reader interval in milliseconds. |
| `cxn.connectTimeout` | `uint32_t` | `500` | Independent connection timeout; zero disables it. |
| `cxn.size` | `uint16_t` | `5` | redis-plus-plus connection-pool size. |
| `cxn.bufferCacheMin` | `size_t` | `65536` | Smallest hiredis buffer, in bytes, kept for [reuse](#large-buffer-reuse); zero turns the cache off. Set for the whole process by its first connection. |
| `dogname` | `std::string` | empty | If set, maintain a one-second field-TTL watchdog for this name. |
| `dogkey` | `std::string` | `watchdog` | Sub key of the watchdog hash, `{baseKey}:<dogkey>`. |
| `workers` | `uint16_t` | `1` | Worker threads used to dispatch reader callbacks. |
| `readers` | `uint16_t` | `1` | Reader threads and dedicated blocking-read pool capacity. |
| `readerProbeMs` | `uint32_t` | `0` | Optional continuity inspection; per-subscription override available. |
| `readerBatchCount` | `uint32_t` | `64` | XREAD entries per stream; zero is normalized to one. |

Blocking reads have their own pool, sized to `readers`, so they do not consume
command connections. Their physical XREAD interval is at most one second and
uses socket-deadline slack. Failed replacement attempts preserve established
clients, which can retry their sockets on the next operation. The command pool
keeps its default wait policy; `cxn.timeout` does not turn a busy pool into a
transport failure.

Credentials are passed directly to redis-plus-plus. Keep them out of source
control and populate `RA_Options` from the consuming application's secret or
configuration mechanism.

## Keys and timestamps

An adapter constructed with base key `BPM01` and called with sub-key `position`
uses `{BPM01}:position`. The literal braces remain required for compatibility
with the existing wire protocol, data and producers. They do not imply support
for Redis Cluster.

`RA_Time` contains nanoseconds since the Unix epoch. Positive values are valid;
zero is uninitialized and negative values are errors. Use `ok()` before using a
returned timestamp and `err()` when an error code is needed. The protocol maps
nanoseconds to the Redis Stream ID `<milliseconds>-<nanoseconds-within-ms>`.

## Typed stream reads

| API family | Result |
| --- | --- |
| `getSingleValue<T>()` | Latest scalar, string, or `Attrs` at or before a time. |
| `getSingleList<T>()` | Latest contiguous typed list at or before a time. |
| `getValues<T>()`, `getLists<T>()` | Forward time range. |
| `getValuesBefore<T>()`, `getListsBefore<T>()` | Reverse query ending at a time, limited by `count`. |
| `getValuesAfter<T>()`, `getListsAfter<T>()` | Forward query beginning at a time, limited by `count`. |

`RA_ArgsGet` supplies an optional alternate `baseKey`, minimum and maximum
timestamps, and a count. Fields ignored by a particular query are noted in the
header. Empty range results and connection failures both produce an empty list;
applications that need to distinguish them should also check `connected()` and
their own freshness expectations.

## Typed stream writes

| API family | Behavior |
| --- | --- |
| `addSingleValue<T>()` | Write one scalar, string, or `Attrs`. |
| `addSingleDouble()` | Explicit double-valued convenience overload. |
| `addSingleList<T>()` | Write a vector, array, or compatible contiguous container. |
| `addValues<T>()`, `addLists<T>()` | Write timestamped batches. |
| `pipeline()` | Queue writes to any keys and send them in one round trip. |

`RA_ArgsAdd.time` selects an explicit timestamp; zero asks the adapter to use
host time. `RA_ArgsAdd.trim` defaults to 1, making a stream a latest-value store.
`RA_ArgsAdd.approximateTrim` defaults to `true`; set it to `false` when the
stream contract requires a strict maximum entry count.
Use a larger trim target when the application contract requires history.

Single writes return `RA_REJECTED` (`err() == 2`) when Redis rejects the
command, including duplicate/backward stream IDs, wrong key types, or denied
commands. They return `RA_NOT_CONNECTED` (`err() == 1`) when the transport is
unavailable. A server rejection does not reconnect or replace the supplied
timestamp. The existing `ok()` success check applies to both error results.

Batches return only the timestamps of accepted items, in input order. Known
ordinary rejections are omitted. A batch sends all its items in one round trip.
If the connection fails, items whose replies arrived keep their timestamps;
items after the lost reply were already sent, so their outcome is unknown and
they are omitted. Redis may still have accepted them. An empty or all-rejected
batch does not imply a disconnected server. A transport failure in any item
still initiates connection recovery even if other items succeeded. The returned
vector does not report per-item error reasons. Batches are not atomic.

No failed stream write is automatically replayed. In particular, a timeout may
follow server acceptance: retrying the command could apply it twice. Connection
recovery prepares future operations and preserves this ambiguity for the caller.

`RA_REJECTED` also covers transient server refusals such as OOM, BUSY and
LOADING. It does not mean every rejected item is permanently invalid. A READONLY
refusal remains a known rejection but refreshes connections for later calls.
The low-level `WriteResult` and `TrimResult` include server error text and the
refresh decision.

Batch trimming is approximate by default. Pass the fourth `approximateTrim`
argument as `false` for an exact bound. Batches no longer send a final `XTRIM`:
each item's `XADD` carries the trim as `MAXLEN`, the form single writes already
use. Compared with earlier releases:

- The stream is trimmed as each item is accepted, not once after the batch. An
  all-rejected batch leaves existing history alone.
- The retention target is the larger of the trim argument and the number of
  items sent, not accepted, because it is set before any reply arrives. When
  items are rejected, older entries can survive that the final trim removed.
- Trimming needs only `XADD` permission. A user allowed `XADD` but denied
  `XTRIM` now trims through the batch API, as single writes already did; the
  batch's final trim used to be refused.

### Pipelined writes

A `Pipeline` queues writes to any number of keys and sends them together, so a
producer publishing many streams pays one network round trip instead of one per
write:

```cpp
auto batch = redis.pipeline();
batch.addSingleValue("status", std::string("Running"));
batch.addSingleList("voltages", voltages);
batch.addValues<int>("counts", counts, 10);
auto results = batch.exec();
```

Each add takes the same arguments as the `RedisAdapter` function of the same
name and returns the position of its result. `exec()` sends everything queued,
clears the queue and returns one `std::vector<RA_Time>` per add: exactly what
the direct call would have returned, with a single write's `RA_Time`
(including `RA_REJECTED` or `RA_NOT_CONNECTED`) as a one-item vector. Host-time
writes are stamped when they are queued. Within one queue, generated IDs for
each key advance past its earlier queued IDs by at least one nanosecond when
the host clock repeats or moves backward. This applies across single and batch
calls and does not couple different keys. Positive caller-supplied timestamps
are never changed; stale explicit IDs are still rejected by Redis. If advancing
past a queued timestamp would exceed `RA_Time`'s range, the add throws
`std::overflow_error` without queueing any part of that add.

Replies that arrive before a transport failure keep their results. Writes after
the lost reply were already sent, so their outcome is unknown: a single write
reports `RA_NOT_CONNECTED`, a batch omits them, and none is replayed. A pipeline
is not a transaction; each write succeeds or fails on its own. A `Pipeline`
refers to its adapter and is not safe to share between threads.

Writes reach Redis in the order they were queued: `exec()` sends the whole
queue on one connection and waits for every reply before returning, so a later
`exec()` can't overtake an earlier one.

#### Borrowed payloads

`addSingleList` copies its buffer when the write is queued. For large payloads
that already sit in memory which stays put until `exec()`, such as a DMA ring
slot, `addSingleListView` borrows the buffer instead:

```cpp
auto batch = redis.pipeline();
for (const auto& slot : readySlots)
  batch.addSingleListView(slot.key, slot.bytes, {.time = slot.timestamp});
auto results = batch.exec();   // the slots must stay valid and unchanged until here
```

It takes an array or span, a vector, or a pointer and element count. The bytes
are read while `exec()` sends the batch, so the buffer must stay valid and
unchanged until `exec()` returns; use `addSingleList` when that can't be
guaranteed. The direct `addSingleList` never copies the payload, since the call
returns only after the write is sent.

#### Large-buffer reuse

hiredis builds each command in a new buffer and frees its output buffer after
every write. For large payloads each of those used to be a fresh `mmap` that
the kernel zero-filled page by page, about four payloads' worth per add. The
adapter installs a hiredis allocator (`RedisLargeBufferCache.hpp`) that keeps
up to 16 MiB of large blocks for reuse, so steady-state large adds fault in
almost no new pages. Don't combine it with other custom hiredis allocators.

- Only blocks of `cxn.bufferCacheMin` bytes or more are cached, 64 KiB by
  default. Smaller ones go to `malloc`.
  On a 32-bit Red Pitaya, 512 KiB made pipelined batches of about 256 KB up to
  12% faster without slowing down writes of 500 KB and 1 MB.
- `cxn.bufferCacheMin = 0` turns the cache off. Other values below 64 KiB are
  raised to 64 KiB.
- Every connection in a process shares the cache, so the first `RedisConnection`
  sets the minimum. A later connection that asks for a different one logs a
  warning and uses the first one's.
- Block sizes double from the minimum. A cached block is reused for a request of
  its own size or one size smaller.
- When the cache is full, the blocks freed longest ago are evicted first. A
  steady workload keeps its blocks; a one-off block is evicted at the next
  pressure.
- Blocks larger than 8 MiB (half the limit) are never cached.
- A workload that needs more than that still allocates part of its buffers on
  every write. Pipelined batches of up to six 1 MiB adds reuse every buffer;
  from seven on, hiredis's output buffer needs a 16 MiB block and is
  re-allocated on every batch.
- The allocator is installed by the first `RedisConnection`, once per process.
  If the cache can't be created, hiredis keeps its own allocator.

The generic typed path stores its binary-safe payload under the `_` stream
field. Producer and consumer must agree on type and shape; the core protocol
does not embed a schema.

## Continuous readers

`addValuesReader<T>()` and `addListsReader<T>()` register typed callbacks for a
RedisAdapter stream. `addGenericReader()` registers an attribute-map callback
for a stream whose key does not use the RedisAdapter key schema. Readers begin
at the current stream tail (`$`), so registration does not replay history.

Reader callbacks run through the configured worker pool. Avoid blocking work in
a callback unless the pool is sized and the resulting backpressure is
intentional.

Use `removeReader()` or `removeGenericReader()` to remove registrations. When a
configuration changes several streams at once, bracket the changes with:

```cpp
redis.setDeferReaders(true);
// Add and remove all affected readers.
redis.setDeferReaders(false);
```

Deferral stops the reader threads once, applies the topology changes, then
restarts the final reader set. This is especially useful for hot-reloaded
applications.

## Reconnection behavior

Unavailable stream writes and READONLY topology refusals prepare a background
connection attempt when another attempt is not already active. Ordinary stream
write/snapshot rejections do not rebuild connections. Legacy boolean operations
and explicit health probes retain their existing reconnect behavior. A successful
reconnect atomically replaces the clients. Existing reader loops take fresh
client snapshots while preserving their cursors and probe state. A failed call
is not automatically replayed; callers must decide whether retrying a write is
safe for their data model. Use `connected()` for an explicit health probe.

## Other helpers

- `readerBackendStatus()` reports the requested and effective stream reader
  backends and any fallback reason. See [stream subscriptions](stream-subscriptions.md)
  for opting into keyspace notifications with `RA_Options::readerMode`.
- `publish()` sends Redis pub/sub messages using the base/sub-key naming
  convention. The legacy `subscribe()`, `psubscribe()`, and `unsubscribe()`
  declarations do not have implementations; stream notification readers use
  their own private subscription lifecycle.
- `copy()`, `rename()`, `del()`, and `exists()` manage RedisAdapter stream keys.
- `addWatchdog()`, `petWatchdog()`, and `getWatchdogs()` manage field-TTL
  watchdog entries in `{baseKey}:<dogkey>`. Watchdog expiration requires Redis 7.4
  or newer.
  - `addWatchdog()` sets the field and its expiration in one `MULTI`/`EXEC`, so a
    failure part way can't leave a field without an expiration. On Redis < 7.4 it
    sets nothing. It needs `HSET`, `HEXPIRE` and `HDEL` permission.
    One gap remains: `MULTI`/`EXEC` does not roll back a command that already
    succeeded, so if the client's ACL permissions change between queueing and
    `EXEC` such that `HEXPIRE` and `HDEL` are both refused, the field is left
    without an expiration. Avoid changing a watchdog client's permissions while
    it may be creating its watchdog.
  - `petWatchdog()` only renews an existing field and returns false if it is gone.
  - The automatic watchdog (`dogname`) renews every 500 ms with a 1 s expiration
    and re-creates the field if it has expired.
- `RedisCache<T>` maintains a double-buffered view of a list stream. It requires
  C++20 and should be evaluated against the consuming application's concurrency
  needs before adoption.

## Error handling

The adapter catches redis-plus-plus errors, records them through syslog, and
usually returns status values rather than exposing Redis exceptions as its main API.
Check every returned `RA_Time`, boolean, list, or vector of timestamps. A Redis
command that loses its connection after transmission may have an unknown
outcome; applications should make retry behavior explicit.

The owned subscription API validates inputs with standard exceptions; see
[Owned stream subscriptions](stream-subscriptions.md) for the cancellation fence,
snapshot outcomes, named options, and batch limits.
