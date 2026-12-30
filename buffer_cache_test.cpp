#include "RedisAdapter.hpp"
#include "RedisLargeBufferCache.hpp"
#include <gtest/gtest.h>
#include <sys/resource.h>
#include <unistd.h>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <new>
#include <string>
#include <utility>
#include <vector>

using redis_adapter_detail::LargeBufferCache;
using RA = RedisAdapter;

//  Failure injection for the cache's own bookkeeping (std containers allocate through
//  operator new). failNewAfter(n) lets n more allocations on this thread succeed, then makes
//  the next one throw std::bad_alloc, once. Replaces the global operator new for this binary.
static thread_local int newsUntilFailure = -1;

static void failNewAfter(int n) { newsUntilFailure = n; }

void* operator new(size_t size)
{
  if (newsUntilFailure == 0) { newsUntilFailure = -1; throw std::bad_alloc(); }
  if (newsUntilFailure > 0) --newsUntilFailure;
  if (void* p = std::malloc(size ? size : 1)) return p;
  throw std::bad_alloc();
}
void* operator new[](size_t size) { return ::operator new(size); }
void* operator new(size_t size, const std::nothrow_t&) noexcept
{
  try { return ::operator new(size); } catch (...) { return nullptr; }
}
void* operator new[](size_t size, const std::nothrow_t&) noexcept { return ::operator new(size, std::nothrow); }
void operator delete(void* p) noexcept { std::free(p); }
void operator delete[](void* p) noexcept { std::free(p); }
void operator delete(void* p, size_t) noexcept { std::free(p); }
void operator delete[](void* p, size_t) noexcept { std::free(p); }
void operator delete(void* p, const std::nothrow_t&) noexcept { std::free(p); }
void operator delete[](void* p, const std::nothrow_t&) noexcept { std::free(p); }

//  hiredis calls these from C, so no exception may escape them.
static_assert(noexcept(std::declval<LargeBufferCache&>().allocate(0)), "allocate must be noexcept");
static_assert(noexcept(std::declval<LargeBufferCache&>().allocateZeroed(0, 0)), "allocateZeroed must be noexcept");
static_assert(noexcept(std::declval<LargeBufferCache&>().reallocate(nullptr, 0)), "reallocate must be noexcept");
static_assert(noexcept(std::declval<LargeBufferCache&>().release(nullptr)), "release must be noexcept");
static_assert(noexcept(std::declval<LargeBufferCache&>().duplicate("")), "duplicate must be noexcept");

//  Runs in a forked child, because a failed install is final for the process and would leave
//  the rest of this binary without the cache.
[[noreturn]] static void failedInstallChild()
{
  const auto fail = [](const char* what) { std::fprintf(stderr, "%s\n", what); std::_Exit(1); };
  const hiredisAllocFuncs before = hiredisAllocFns;
  const auto unchanged = [&] {
    return hiredisAllocFns.mallocFn == before.mallocFn && hiredisAllocFns.callocFn == before.callocFn &&
        hiredisAllocFns.reallocFn == before.reallocFn && hiredisAllocFns.strdupFn == before.strdupFn &&
        hiredisAllocFns.freeFn == before.freeFn;
  };
  failNewAfter(0);                                                // creating the cache fails
  const bool installed = redis_adapter_detail::installHiredisBufferCache();
  failNewAfter(-1);
  if (installed) fail("install reported success although the cache could not be created");
  if (redis_adapter_detail::hiredisBufferCacheSlot().load()) fail("cache pointer set after failure");
  if ( ! unchanged()) fail("hiredis allocator changed by the failed install");
  // Memory is available again, but the decision stands: later calls leave hiredis alone.
  for (int i = 0; i != 3; ++i)
  {
    if (redis_adapter_detail::installHiredisBufferCache()) fail("a later install succeeded");
    if ( ! unchanged()) fail("hiredis allocator changed by a later install");
  }
  void* block = hi_malloc(300 * 1024);                            // hiredis still allocates
  if ( ! block) fail("hiredis could not allocate after the failed install");
  hi_free(block);
  std::_Exit(0);
}

//  Defined first so it runs before anything in this binary installs the cache.
TEST(HiredisBufferCacheInstall, FailedCacheCreationKeepsHiredisAllocatorForGood) {
  if (redis_adapter_detail::hiredisBufferCacheSlot().load()) GTEST_SKIP() << "cache already installed";
  EXPECT_EXIT(failedInstallChild(), ::testing::ExitedWithCode(0), "");
}

//  Each runs in a forked child too, because the first connection decides for the whole process.
//  The connections fail at once, which doesn't matter: the cache is set up before connecting.
static RedisConnection::Options offlineOptions(size_t bufferCacheMin)
{
  RedisConnection::Options options;
  options.path = "/nonexistent/redis.sock";
  options.bufferCacheMin = bufferCacheMin;
  return options;
}

[[noreturn]] static void cacheOffChild()
{
  const hiredisAllocFuncs before = hiredisAllocFns;
  RedisConnection off(offlineOptions(0));
  RedisConnection later(offlineOptions(LargeBufferCache::MIN_LARGE));  // too late to turn it on
  const bool ok = ! redis_adapter_detail::hiredisBufferCacheSlot().load() &&
      hiredisAllocFns.mallocFn == before.mallocFn && hiredisAllocFns.reallocFn == before.reallocFn &&
      hiredisAllocFns.freeFn == before.freeFn;
  std::_Exit(ok ? 0 : 1);
}

[[noreturn]] static void customMinimumChild()
{
  RedisConnection first(offlineOptions(2 * LargeBufferCache::MIN_LARGE));
  RedisConnection later(offlineOptions(LargeBufferCache::MIN_LARGE));  // ignored
  auto& cache = redis_adapter_detail::hiredisBufferCache();
  void* below = hi_malloc(2 * LargeBufferCache::MIN_LARGE - 1);
  const size_t liveBelow = cache.liveBlocks();
  void* at = hi_malloc(2 * LargeBufferCache::MIN_LARGE);
  const bool ok = cache.minLarge() == 2 * LargeBufferCache::MIN_LARGE && liveBelow == 0 && cache.liveBlocks() == 1;
  hi_free(below);
  hi_free(at);
  std::_Exit(ok ? 0 : 1);
}

TEST(HiredisBufferCacheInstall, ZeroMinimumLeavesHiredisAllocatorAlone) {
  if (redis_adapter_detail::hiredisBufferCacheSlot().load()) GTEST_SKIP() << "cache already installed";
  EXPECT_EXIT(cacheOffChild(), ::testing::ExitedWithCode(0), "");
}

TEST(HiredisBufferCacheInstall, FirstConnectionSetsTheMinimum) {
  if (redis_adapter_detail::hiredisBufferCacheSlot().load()) GTEST_SKIP() << "cache already installed";
  EXPECT_EXIT(customMinimumChild(), ::testing::ExitedWithCode(0), "");
}

TEST(HiredisBufferCacheInstall, InstallIsIdempotent) {
  ASSERT_TRUE(redis_adapter_detail::installHiredisBufferCache());
  auto* cache = &redis_adapter_detail::hiredisBufferCache();
  const hiredisAllocFuncs installed = hiredisAllocFns;
  EXPECT_TRUE(redis_adapter_detail::installHiredisBufferCache());
  EXPECT_EQ(&redis_adapter_detail::hiredisBufferCache(), cache);
  EXPECT_EQ(hiredisAllocFns.mallocFn, installed.mallocFn);
  EXPECT_EQ(hiredisAllocFns.callocFn, installed.callocFn);
  EXPECT_EQ(hiredisAllocFns.reallocFn, installed.reallocFn);
  EXPECT_EQ(hiredisAllocFns.strdupFn, installed.strdupFn);
  EXPECT_EQ(hiredisAllocFns.freeFn, installed.freeFn);
  void* large = hi_malloc(300 * 1024);                            // routed through the cache
  ASSERT_NE(large, nullptr);
  EXPECT_EQ(cache->liveBlocks(), 1u);
  hi_free(large);
  EXPECT_EQ(cache->liveBlocks(), 0u);
}

TEST(LargeBufferCacheOom, NewBlockFailsCleanlyWhenTrackingFails) {
  LargeBufferCache cache;
  failNewAfter(0);
  EXPECT_EQ(cache.allocate(300 * 1024), nullptr);                 // block freed, not leaked
  EXPECT_EQ(cache.liveBlocks(), 0u);
  EXPECT_EQ(cache.cachedBlocks(), 0u);
  failNewAfter(0);
  EXPECT_EQ(cache.allocateZeroed(1024, 300), nullptr);
  const std::string large(100 * 1024, 'x');
  failNewAfter(0);
  EXPECT_EQ(cache.duplicate(large.c_str()), nullptr);
  EXPECT_EQ(cache.liveBlocks(), 0u);
  void* block = cache.allocate(300 * 1024);                       // recovers once memory is back
  ASSERT_NE(block, nullptr);
  EXPECT_EQ(cache.liveBlocks(), 1u);
  cache.release(block);
}

TEST(LargeBufferCacheOom, CacheHitFailsWithoutLosingTheCachedBlock) {
  LargeBufferCache cache;
  void* first = cache.allocate(300 * 1024);
  ASSERT_NE(first, nullptr);
  cache.release(first);
  const size_t cachedBytes = cache.cachedBytes();
  failNewAfter(0);
  EXPECT_EQ(cache.allocate(400 * 1024), nullptr);                 // same size class: a cache hit
  EXPECT_EQ(cache.liveBlocks(), 0u);
  EXPECT_EQ(cache.cachedBlocks(), 1u);
  EXPECT_EQ(cache.cachedBytes(), cachedBytes);
  void* again = cache.allocate(400 * 1024);                       // still reusable afterwards
  EXPECT_EQ(again, first);
  EXPECT_EQ(cache.cachedBytes(), 0u);
  cache.release(again);
}

TEST(LargeBufferCacheOom, ReleaseFreesTheBlockWhenCachingFails) {
  LargeBufferCache cache;
  void* block = cache.allocate(300 * 1024);
  ASSERT_NE(block, nullptr);
  failNewAfter(0);
  cache.release(block);                                           // freed: LSan reports a leak otherwise
  EXPECT_EQ(cache.liveBlocks(), 0u);
  EXPECT_EQ(cache.cachedBlocks(), 0u);
  EXPECT_EQ(cache.cachedBytes(), 0u);
}

TEST(LargeBufferCacheOom, FailedGrowLeavesTheOriginalBlockTracked) {
  LargeBufferCache cache;
  auto* block = static_cast<char*>(cache.allocate(70 * 1024));    // capacity 128 KiB
  ASSERT_NE(block, nullptr);
  std::memset(block, 'x', 70 * 1024);
  failNewAfter(0);
  EXPECT_EQ(cache.reallocate(block, 600 * 1024), nullptr);        // realloc semantics: block unchanged
  EXPECT_EQ(cache.liveBlocks(), 1u);
  for (size_t i = 0; i != 70 * 1024; ++i) ASSERT_EQ(block[i], 'x');
  // The grow succeeds but caching the old block fails: the old block is freed instead.
  failNewAfter(1);
  auto* grown = static_cast<char*>(cache.reallocate(block, 600 * 1024));
  ASSERT_NE(grown, nullptr);
  for (size_t i = 0; i != 70 * 1024; ++i) ASSERT_EQ(grown[i], 'x');
  EXPECT_EQ(cache.liveBlocks(), 1u);
  EXPECT_EQ(cache.cachedBlocks(), 0u);
  cache.release(grown);
  EXPECT_EQ(cache.cachedBlocks(), 1u);
}

TEST(LargeBufferCacheOom, ForeignPointerGrowFailsWithoutFreeingIt) {
  LargeBufferCache cache;
  auto* small = static_cast<char*>(std::malloc(1000));
  ASSERT_NE(small, nullptr);
  std::memset(small, 'a', 1000);
  failNewAfter(0);
  EXPECT_EQ(cache.reallocate(small, 100 * 1024), nullptr);
  EXPECT_EQ(cache.liveBlocks(), 0u);
  for (size_t i = 0; i != 1000; ++i) ASSERT_EQ(small[i], 'a');    // still valid and owned by the caller
  std::free(small);
}

TEST(LargeBufferCache, SmallRequestsBypassTheCache) {
  LargeBufferCache cache;
  void* small = cache.allocate(100);
  ASSERT_NE(small, nullptr);
  EXPECT_EQ(cache.liveBlocks(), 0u);
  cache.release(small);
  EXPECT_EQ(cache.cachedBlocks(), 0u);
}

TEST(LargeBufferCache, MinimumIsConfigurable) {
  LargeBufferCache cache(16u << 20, 100 * 1024);
  void* below = cache.allocate(100 * 1024 - 1);
  EXPECT_EQ(cache.liveBlocks(), 0u);
  void* at = cache.allocate(100 * 1024);
  EXPECT_EQ(cache.liveBlocks(), 1u);
  EXPECT_EQ(cache.capacityFor(150 * 1024), 200u * 1024);          // doubles from the minimum
  cache.release(below);
  cache.release(at);
  EXPECT_EQ(cache.cachedBytes(), 100u * 1024);
  EXPECT_EQ(LargeBufferCache(16u << 20, 1).minLarge(), LargeBufferCache::LOWEST_MIN_LARGE);
}

TEST(LargeBufferCache, FreedBlocksAreReused) {
  LargeBufferCache cache;
  void* first = cache.allocate(300 * 1024);
  ASSERT_NE(first, nullptr);
  EXPECT_EQ(cache.liveBlocks(), 1u);
  cache.release(first);
  EXPECT_EQ(cache.cachedBlocks(), 1u);
  EXPECT_EQ(cache.cachedBytes(), cache.capacityFor(300 * 1024));
  // A request of the same size class (512 KiB) gets the cached block back instead of a new one.
  void* second = cache.allocate(400 * 1024);
  EXPECT_EQ(second, first);
  EXPECT_EQ(cache.cachedBlocks(), 0u);
  cache.release(second);
  // So does a request one size smaller (256 KiB).
  void* oneSmaller = cache.allocate(200 * 1024);
  EXPECT_EQ(oneSmaller, first);
  cache.release(oneSmaller);
  // A request two sizes smaller (128 KiB) doesn't, so a large block can't squat on a small workload.
  void* twoSmaller = cache.allocate(100 * 1024);
  EXPECT_NE(twoSmaller, first);
  EXPECT_EQ(cache.cachedBlocks(), 1u);
  cache.release(twoSmaller);
}

TEST(LargeBufferCache, ReallocWithinCapacityKeepsTheBlock) {
  LargeBufferCache cache;
  auto* block = static_cast<char*>(cache.allocate(70 * 1024));   // capacity 128 KiB
  ASSERT_NE(block, nullptr);
  std::memset(block, 'x', 70 * 1024);
  EXPECT_EQ(cache.reallocate(block, 120 * 1024), block);
  auto* grown = static_cast<char*>(cache.reallocate(block, 600 * 1024));
  ASSERT_NE(grown, nullptr);
  EXPECT_NE(grown, block);
  for (size_t i = 0; i != 70 * 1024; ++i) ASSERT_EQ(grown[i], 'x');
  EXPECT_EQ(cache.liveBlocks(), 1u);
  EXPECT_EQ(cache.cachedBlocks(), 1u);                            // the old block was kept
  cache.release(grown);
}

TEST(LargeBufferCache, PointersFromMallocAreHandled) {
  LargeBufferCache cache;
  // Allocated before the cache saw them, as hiredis buffers created before installation are.
  auto* small = static_cast<char*>(std::malloc(1000));
  std::memset(small, 'a', 1000);
  auto* grown = static_cast<char*>(cache.reallocate(small, 100 * 1024));
  ASSERT_NE(grown, nullptr);
  for (size_t i = 0; i != 1000; ++i) ASSERT_EQ(grown[i], 'a');
  EXPECT_EQ(cache.liveBlocks(), 1u);
  cache.release(grown);
  auto* foreignLarge = std::malloc(200 * 1024);
  cache.release(foreignLarge);                                    // not tracked: goes to free()
  EXPECT_EQ(cache.cachedBlocks(), 1u);
}

TEST(LargeBufferCache, CacheSizeIsBounded) {
  LargeBufferCache cache(256 * 1024);
  std::vector<void*> blocks;
  for (int i = 0; i != 4; ++i) blocks.push_back(cache.allocate(128 * 1024));
  for (auto* block : blocks) cache.release(block);
  EXPECT_EQ(cache.cachedBytes(), 256u * 1024);
  EXPECT_EQ(cache.cachedBlocks(), 2u);
}

TEST(LargeBufferCache, OldestCachedBlocksAreEvictedFirst) {
  LargeBufferCache cache(256 * 1024);
  void* old128 = cache.allocate(128 * 1024);
  void* a = cache.allocate(64 * 1024);
  void* b = cache.allocate(64 * 1024);
  void* incoming = cache.allocate(128 * 1024);
  cache.release(old128);                                          // oldest
  cache.release(a);
  cache.release(b);
  EXPECT_EQ(cache.cachedBytes(), 256u * 1024);                    // full
  cache.release(incoming);                                        // evicts old128 alone, despite its size
  EXPECT_EQ(cache.cachedBlocks(), 3u);
  EXPECT_EQ(cache.cachedBytes(), 256u * 1024);
  void* x = cache.allocate(64 * 1024);                            // both 64 KiB blocks are still cached
  void* y = cache.allocate(64 * 1024);
  void* z = cache.allocate(128 * 1024);
  EXPECT_EQ(x, a);
  EXPECT_EQ(y, b);
  EXPECT_EQ(z, incoming);
  EXPECT_EQ(cache.cachedBlocks(), 0u);
  cache.release(x);
  cache.release(y);
  cache.release(z);
}

TEST(LargeBufferCache, BlockOverHalfTheLimitIsFreedWithoutEvicting) {
  LargeBufferCache cache(256 * 1024);
  void* kept = cache.allocate(64 * 1024);
  void* tooBig = cache.allocate(200 * 1024);                      // capacity 256 KiB: over half the limit
  cache.release(kept);
  cache.release(tooBig);
  EXPECT_EQ(cache.cachedBlocks(), 1u);
  void* again = cache.allocate(64 * 1024);
  EXPECT_EQ(again, kept);
  cache.release(again);
}

//  A steady workload that fits in the cache must stop allocating new blocks within a cycle,
//  whatever one-off block came and went before it.
static size_t freshBytesAfterOneOff(LargeBufferCache& cache, size_t workingBlocks, size_t blockSize,
                                       size_t oneOffSize) {
  const auto cycle = [&] {
    std::vector<void*> blocks;
    for (size_t i = 0; i != workingBlocks; ++i) blocks.push_back(cache.allocate(blockSize));
    for (auto* block : blocks) cache.release(block);
  };
  cycle();
  cycle();
  cache.release(cache.allocate(oneOffSize));
  cycle();                                                        // may still allocate: it recovers here
  const size_t fresh = cache.freshBytes();
  for (int i = 0; i != 3; ++i) cycle();
  return cache.freshBytes() - fresh;
}

TEST(LargeBufferCache, OneOffLargeBlockDoesNotDisplaceTheWorkingSet) {
  LargeBufferCache cache(1024 * 1024);
  EXPECT_EQ(freshBytesAfterOneOff(cache, 6, 100 * 1024, 400 * 1024), 0u);   // 768 KiB + 512 KiB
}

TEST(LargeBufferCache, OneOffSmallBlockDoesNotDisplaceTheWorkingSet) {
  LargeBufferCache cache(1024 * 1024);
  EXPECT_EQ(freshBytesAfterOneOff(cache, 2, 400 * 1024, 100 * 1024), 0u);   // 1 MiB + 128 KiB
}

TEST(LargeBufferCache, CallocAndStrdup) {
  LargeBufferCache cache;
  auto* zeroed = static_cast<unsigned char*>(cache.allocateZeroed(1024, 100));
  ASSERT_NE(zeroed, nullptr);
  for (size_t i = 0; i != 1024 * 100; ++i) ASSERT_EQ(zeroed[i], 0);
  cache.release(zeroed);
  EXPECT_EQ(cache.allocateZeroed(SIZE_MAX / 2, 4), nullptr);
  char* copy = cache.duplicate("hello");
  EXPECT_STREQ(copy, "hello");
  cache.release(copy);
}

static long minorFaults() {
  rusage usage{};
  getrusage(RUSAGE_SELF, &usage);
  return usage.ru_minflt;
}

static RA_Options testOptions() {
  RA_Options options;
  if (const auto* port = std::getenv("REDIS_ADAPTER_TEST_PORT")) options.cxn.port = std::stoi(port);
  return options;
}

static std::string testBase() {
  return "buffer-cache-" + std::to_string(getpid()) + "-" +
      std::to_string(std::chrono::steady_clock::now().time_since_epoch().count());
}

//  A 1 MiB add used to fault in about 4 MiB of fresh pages (redis-adapter#146). With the
//  buffers reused, steady-state adds fault in almost nothing.
TEST(LargeBufferCache, LargeAddsDoNotFaultInFreshPages) {
  RA adapter(testBase(), testOptions());
  ASSERT_TRUE(adapter.connected());
  const std::vector<uint8_t> payload(1 << 20, 0x5a);
  constexpr int adds = 200;
  constexpr long maxFaultsPerAdd = 32;                            // a 1 MiB payload is 256 pages
  for (int i = 0; i != 20; ++i) ASSERT_TRUE(adapter.addSingleList("direct", payload, {.trim=2}).ok());
  long before = minorFaults();
  for (int i = 0; i != adds; ++i) ASSERT_TRUE(adapter.addSingleList("direct", payload, {.trim=2}).ok());
  const long direct = (minorFaults() - before) / adds;
  EXPECT_LT(direct, maxFaultsPerAdd) << "direct adds fault in " << direct << " pages each";

  auto pipeline = adapter.pipeline();
  const auto batch = [&] {
    for (int i = 0; i != 4; ++i) pipeline.addSingleListView("pipelined", payload, {.trim=8});
    for (const auto& result : pipeline.exec()) ASSERT_TRUE(result.at(0).ok());
  };
  for (int i = 0; i != 5; ++i) batch();
  before = minorFaults();
  for (int i = 0; i != adds / 4; ++i) batch();
  const long pipelined = (minorFaults() - before) / adds;
  EXPECT_LT(pipelined, maxFaultsPerAdd) << "pipelined adds fault in " << pipelined << " pages each";
  adapter.del("direct");
  adapter.del("pipelined");
}

//  A batch of four 1 MiB pipelined adds keeps about 16 MiB of blocks in use, the cache's whole
//  limit. One stray cached block used to keep the largest of them (hiredis's output buffer) out
//  of the cache, so it was allocated again, and faulted in again, on every batch.
TEST(LargeBufferCache, StrayCachedBlockDoesNotEvictTheWorkingSet) {
  RA adapter(testBase(), testOptions());
  ASSERT_TRUE(adapter.connected());
  auto& cache = redis_adapter_detail::hiredisBufferCache();
  hi_free(hi_malloc(300 * 1024));                                 // leaves a 512 KiB block cached
  const std::vector<uint8_t> payload(1 << 20, 0x5a);
  auto pipeline = adapter.pipeline();
  const auto batch = [&] {
    for (int i = 0; i != 4; ++i) pipeline.addSingleListView("pipelined", payload, {.trim=8});
    for (const auto& result : pipeline.exec()) ASSERT_TRUE(result.at(0).ok());
  };
  for (int i = 0; i != 5; ++i) batch();
  const size_t fresh = cache.freshBytes();
  const long faults = minorFaults();
  constexpr int batches = 50;
  for (int i = 0; i != batches; ++i) batch();
  EXPECT_EQ(cache.freshBytes() - fresh, 0u) << "steady-state batches allocated new large blocks";
  const long perAdd = (minorFaults() - faults) / (batches * 4);
  EXPECT_LT(perAdd, 32) << "pipelined adds fault in " << perAdd << " pages each";
  adapter.del("pipelined");
}

//  A batch of eight 1 MiB pipelined adds needs more than the cache holds: hiredis's output buffer
//  alone grows to a 16 MiB block, over half the limit. Only that block should be re-allocated on
//  each batch; caching it instead would evict everything else and cost twice as much.
TEST(LargeBufferCache, OverLimitBatchesReallocateOnlyTheLargestBuffer) {
  RA adapter(testBase(), testOptions());
  ASSERT_TRUE(adapter.connected());
  auto& cache = redis_adapter_detail::hiredisBufferCache();
  const std::vector<uint8_t> payload(1 << 20, 0x5a);
  auto pipeline = adapter.pipeline();
  const auto batch = [&] {
    for (int i = 0; i != 8; ++i) pipeline.addSingleListView("pipelined", payload, {.trim=16});
    for (const auto& result : pipeline.exec()) ASSERT_TRUE(result.at(0).ok());
  };
  for (int i = 0; i != 5; ++i) batch();
  const size_t fresh = cache.freshBytes();
  constexpr int batches = 20;
  for (int i = 0; i != batches; ++i) batch();
  const size_t perBatch = (cache.freshBytes() - fresh) / batches;
  EXPECT_LE(perBatch, size_t(16) << 20) << "each batch allocated " << (perBatch >> 10) << " KiB";
  adapter.del("pipelined");
}
