# Large-write results

These are the measurements behind two changes to how large stream writes are
sent:

- [#147](https://github.com/fermi-ad/redis-adapter/pull/147) (21a8f46): the
  direct `addSingleList()` sends the caller's buffer without copying it,
  `Pipeline::addSingleListView()` queues borrowed buffers, and hiredis allocates
  through a large-buffer cache (`RedisLargeBufferCache.hpp`).
- [#155](https://github.com/fermi-ad/redis-adapter/pull/155) (5174c66): the
  cache's allocation-failure handling, and the eviction and reuse rules
  described in the [C++ API guide](api.md#large-buffer-reuse).

The pipelined-send results for data-mover, which uses these APIs, are in
general-memory-mapped-data-mover's `docs/benchmarks/`.

## Page faults per add

Above glibc's mmap threshold, hiredis's per-write command buffer and output
buffer were fresh mappings that the kernel zero-filled page by page on every
add. These are minor faults on the writing process, before and after #147:

| Payload | Before | After |
|---|---|---|
| 1 MiB, x86-64 host | 482 per add | < 32 per add |
| 64 KB, AMC566 (aarch64) | about 18 per add | about 0 |
| 256 KB, AMC566 | about 226 per add | about 0 (1 fault in 2 min) |
| 1 MiB, AMC566 | about 995 per add | about 0 (2 faults in 2 min) |

- **x86-64 row:** the `LargeBufferCache.LargeAddsDoNotFaultInFreshPages` test,
  which fails above 32 faults per add.
- **AMC566 rows:** data-mover with fake DMA, sending to a remote Redis with
  default allocator settings.

32-bit glibc caps `M_MMAP_THRESHOLD` at 512 KB, so allocator tuning can't
remove these faults there; the cache does.

## Red Pitaya end-to-end, direct adds (#147)

- **Date:** 2026-11-17.
- **Board and path:** test-stand Red Pitaya (Zynq-7020, DF4F374 bitstream),
  through the real path: FPGA → AXI DMA → driver → data-mover → Redis.
- **Load:** both channels in CONTINUOUS with a hold-off, sending to a scratch
  Redis over 1 GbE (0.19 ms RTT).
- **Builds:** static armv7hf builds at -O2, interleaved at each size.
  - **Before:** general-memory-mapped-data-mover master f5f8d71, with
    redis-adapter 6805dd5.
  - **After:** the same data-mover with redis-adapter 21a8f46 (#147).
- **Measurement:** top-speed delivered payload at 76 packet sizes from 256 B to
  64,028 B (the FPGA's packet cap), one 20 s run each.

data-mover used the direct `addSingleList()` on this path, so this measures the
copy-free direct add and the buffer cache, not pipelining.

| Packet | Before (Mb/s) | After (Mb/s) | Change |
|---|---|---|---|
| 256 B | 9 | 9 | +3% |
| 1,024 B | 33 | 35 | +5% |
| 2,028 B (production) | 50 | 52 | +5% |
| 4,096 B | 85 | 91 | +7% |
| 8,192 B | 141 | 155 | +10% |
| 14,336 B | 191 | 218 | +14% |
| 20,480 B | 206 | 231 | +12% |
| 32,768 B | 198 | 237 | +20% |
| 49,152 B | 220 | 284 | +29% |
| 64,028 B | 191 | 274 | +44% |

Median gain by size band:

| Band | Sizes | Median gain |
|---|---|---|
| ≤ 4 KB | 32 | +5% (range −2% to +8%) |
| 4–16 KB | 31 | +9% |
| ≥ 16 KB | 13 | +14%, rising to +44% at the cap |

- **The gain grows with payload size,** as expected from removing per-byte
  copies. Small packets are bound by the Redis round trip.
- **User time per byte drops by about a third at 64 KB.** The DMA thread's
  user-space share stays about the same (28% → 27%) while it moves 44% more
  data.
- **Integrity** was checked at 2, 8 and 64 KB: every stored entry had the right
  payload length, IDs were unique and increasing, entries were spaced exactly
  at the trigger period, and waveforms matched master's.
- **No reply timeouts** in any of the 76 runs, and 2 TCP retransmits in total.

## Buffer-cache policy (#155)

#147's cache never evicted anything. A pipelined batch of four 1 MiB adds keeps
about 16 MiB in use, the cache's whole limit, so one stray cached block kept
hiredis's output buffer out of the cache, and it was allocated again on every
batch. #155 replaced that with three rules: evict the blocks freed longest ago;
reuse a block only for requests at most one size smaller; don't cache blocks
over half the limit. An intermediate rule, smallest-first eviction (66e73c1),
is shown because it looked like a fix but made other workloads worse.

- **Date:** 2026-12-04.
- **Host:** x86-64, AlmaLinux 9.8, GCC 11.5, against a local Redis 7.2.1.
- **Measurement:** bytes the cache had to get from `malloc` because no cached
  block fit, per batch, in steady state (after 5 warm-up batches, averaged over
  the next 20). The counter is `LargeBufferCache::freshBytes()`.
- **Payloads:** pipelined `addSingleListView()` batches of N × 1 MiB, and a
  mixed batch of four adds cycling through 0.7, 1.3 and 2.5 MiB.

Fresh KiB per batch (lower is better):

| Workload | #147 | 66e73c1 | #155 |
|---|---|---|---|
| 4 × 1 MiB, after one stray 512 KiB block | 8,192 | 0 | 0 |
| 6 × 1 MiB | 0 | 0 | 0 |
| 7–12 × 1 MiB | 16,384 | 32,768 | 16,384 |
| 16 × 1 MiB | 49,152 | 61,440 | 49,152 |
| Mixed, 4 per batch | 10,922 | 23,893 | 10,922 |

These counts depend on hiredis's buffer sizes, not on the host, so they apply
to the boards as well. Whether a fresh block costs page faults depends on the
allocator: on 64-bit glibc a freed large block raises the mmap threshold, so it
is often reused without faults, while 32-bit glibc (the Red Pitaya) maps and
zero-fills it again. Under ASan, the stray-block case cost 417 faults per add
with #147's policy.

- **Where the cache stops covering a workload:** from seven 1 MiB adds per
  pipelined batch, hiredis's output buffer needs a 16 MiB block, over half the
  limit, and is re-allocated on every batch, as with #147.
- **Known case where #155 is worse than #147:** a workload that exactly fills
  the cache, plus a one-off block one size above its blocks, re-allocates one
  small block per cycle (128 KiB per cycle in the unit-scale test).

The stray-block, over-limit and one-off cases are regression tests in
`buffer_cache_test.cpp`; each of the three rules has a test that fails without
it.
