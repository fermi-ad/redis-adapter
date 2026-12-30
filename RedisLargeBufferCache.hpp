//
//  RedisLargeBufferCache.hpp
//
//  Reuses hiredis's large buffers instead of returning them to the system after every write.
//
//  Every stream add makes hiredis build a payload-sized formatted command and append it to its
//  output buffer, which it frees after each complete write. Above glibc's mmap threshold each of
//  those is a fresh mapping that the kernel zero-fills a page at a time on first touch, so a
//  1 MB add faulted in about 4 MB per call. On 32-bit glibc the threshold can't be raised past
//  512 KB, so allocator tuning can't fix it there. Keeping a few large blocks for reuse can.
//
//  Smaller blocks are left to malloc. The minimum is a setting, RedisConnection::Options::bufferCacheMin,
//  because the best value depends on the allocator and the workload.
//
//  Block sizes double from the minimum. Which blocks are kept:
//  - A cached block is reused for a request of its own size or one size smaller, never for a
//    smaller one still, so a large block can't stand in for a much smaller one and squat.
//  - When a freed block would push the cache past its limit, the blocks that were freed longest
//    ago are evicted to make room. A steady workload frees its blocks on every cycle, so they
//    stay; a one-off block soon becomes the oldest and goes.
//  - A block larger than half the limit is never cached: keeping it would evict most of the
//    others, and re-allocating it costs less than re-allocating all of them.
//  Without these, one stray block could keep part of a steady workload out of the cache, so that
//  part would be mapped and zero-filled again on every write.
//
//  The cache is installed as hiredis's allocator (hiredisSetAllocators). It keeps no header in
//  front of blocks, so pointers hiredis allocated before installation are still freed correctly:
//  small requests go straight to malloc, and only blocks the cache itself handed out are tracked.
//  Don't combine it with other custom hiredis allocators.
//
//  Every entry point is noexcept, because hiredis calls them from C. If the cache's own
//  bookkeeping can't allocate, allocation requests return nullptr (hiredis treats that as OOM)
//  and the cache stays consistent; a block that can't be cached on release is freed instead.
//

#pragma once

#include <hiredis/alloc.h>
#include <malloc.h>
#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <limits>
#include <map>
#include <mutex>
#include <new>
#include <unordered_map>

namespace redis_adapter_detail {

class LargeBufferCache
{
public:
  //  Default for minLarge below.
  static constexpr size_t MIN_LARGE = 64 * 1024;
  //  Smaller values of minLarge are raised to this, which bounds how many blocks can be cached.
  static constexpr size_t LOWEST_MIN_LARGE = 64 * 1024;

  //  maxCached : the most bytes of free blocks kept for reuse; anything beyond is freed
  //  minLarge  : requests below this go straight to malloc; blocks at or above it are tracked
  explicit LargeBufferCache(size_t maxCached = 16u << 20, size_t minLarge = MIN_LARGE)
    : _max_cached(maxCached), _min_large(std::max(minLarge, LOWEST_MIN_LARGE)) {}

  ~LargeBufferCache()
  {
    for (auto& item : _cached) std::free(item.second.block);
  }

  LargeBufferCache(const LargeBufferCache&) = delete;
  LargeBufferCache& operator=(const LargeBufferCache&) = delete;

  void* allocate(size_t size) noexcept
  {
    if (size < _min_large) return std::malloc(size);
    const size_t capacity = capacityFor(size);
    if (capacity == 0) return nullptr;
    std::lock_guard<std::mutex> lk(_mtx);
    auto it = _cached.lower_bound(capacity);            //  smallest that fits, oldest first
    if (it != _cached.end() && it->first / 2 <= capacity)
    {
      void* block = it->second.block;
      const size_t blockCapacity = it->first;
      if ( ! track(block, blockCapacity)) return nullptr;   //  the block stays cached
      _cached_bytes -= blockCapacity;
      _cached.erase(it);
      return block;
    }
    void* block = std::malloc(capacity);
    if (block && ! track(block, capacity))
    {
      std::free(block);
      return nullptr;
    }
    if (block) _fresh_bytes += capacity;
    return block;
  }

  void* allocateZeroed(size_t count, size_t size) noexcept
  {
    if (size && count > std::numeric_limits<size_t>::max() / size) return nullptr;
    void* block = allocate(count * size);
    if (block) std::memset(block, 0, count * size);
    return block;
  }

  void* reallocate(void* ptr, size_t size) noexcept
  {
    if ( ! ptr) return allocate(size);
    size_t capacity = 0;
    if (mayBeTracked(ptr))
    {
      std::lock_guard<std::mutex> lk(_mtx);
      auto it = _live.find(ptr);
      if (it != _live.end()) capacity = it->second;
    }
    if (capacity)
    {
      if (size <= capacity) return ptr;                 //  still fits: same block, nothing copied
      void* block = allocate(size);
      if ( ! block) return nullptr;                     //  realloc semantics: ptr is unchanged
      std::memcpy(block, ptr, capacity);
      release(ptr);
      return block;
    }
    //  ptr came from malloc (a small request, or allocated before the cache was installed)
    if (size < _min_large) return std::realloc(ptr, size);
    void* block = allocate(size);
    if ( ! block) return nullptr;
    std::memcpy(block, ptr, std::min(malloc_usable_size(ptr), size));
    std::free(ptr);
    return block;
  }

  void release(void* ptr) noexcept
  {
    if ( ! ptr) return;
    if (mayBeTracked(ptr))
    {
      std::lock_guard<std::mutex> lk(_mtx);
      auto it = _live.find(ptr);
      if (it != _live.end())
      {
        const size_t capacity = it->second;
        _live.erase(it);
        if (makeRoom(capacity) && cache(ptr, capacity)) return;
      }
    }
    std::free(ptr);
  }

  char* duplicate(const char* str) noexcept
  {
    const size_t size = std::strlen(str) + 1;
    char* copy = static_cast<char*>(allocate(size));
    if (copy) std::memcpy(copy, str, size);
    return copy;
  }

  //  for tests
  size_t cachedBytes() const { std::lock_guard<std::mutex> lk(_mtx); return _cached_bytes; }
  size_t cachedBlocks() const { std::lock_guard<std::mutex> lk(_mtx); return _cached.size(); }
  size_t liveBlocks() const { std::lock_guard<std::mutex> lk(_mtx); return _live.size(); }
  //  bytes of large blocks obtained from malloc because no cached block fit
  size_t freshBytes() const { std::lock_guard<std::mutex> lk(_mtx); return _fresh_bytes; }

  size_t minLarge() const noexcept { return _min_large; }

  //  capacity handed out for a request: minLarge doubled until it fits (0 on overflow)
  size_t capacityFor(size_t size) const noexcept
  {
    size_t capacity = _min_large;
    while (capacity < size)
    {
      if (capacity > std::numeric_limits<size_t>::max() / 2) return 0;
      capacity *= 2;
    }
    return capacity;
  }

private:
  //  Bookkeeping that can fail with bad_alloc. Both are called with _mtx held and report failure
  //  instead of throwing; on failure the container is unchanged.
  bool track(void* block, size_t capacity) noexcept
  {
    try { _live.emplace(block, capacity); return true; }
    catch (...) { return false; }
  }

  //  Frees the cached blocks that were freed longest ago until a block of capacity fits under
  //  the limit. Returns false, freeing nothing, if the block is larger than half the limit.
  //  Called with _mtx held. The cache holds at most _max_cached / _min_large blocks (256 by
  //  default), so a linear search for the oldest is cheap.
  bool makeRoom(size_t capacity) noexcept
  {
    if (capacity > _max_cached / 2) return false;
    while (_cached_bytes + capacity > _max_cached)
    {
      auto oldest = _cached.begin();
      for (auto it = _cached.begin(); it != _cached.end(); ++it)
        if (it->second.age < oldest->second.age) oldest = it;
      _cached_bytes -= oldest->first;
      std::free(oldest->second.block);
      _cached.erase(oldest);
    }
    return true;
  }

  bool cache(void* block, size_t capacity) noexcept
  {
    try { _cached.emplace(capacity, Cached{block, ++_releases}); }
    catch (...) { return false; }
    _cached_bytes += capacity;
    return true;
  }

  //  Every tracked block has a usable size of at least _min_large, so small frees skip the lock.
  bool mayBeTracked(void* ptr) const noexcept { return malloc_usable_size(ptr) >= _min_large; }

  mutable std::mutex _mtx;
  std::unordered_map<void*, size_t> _live;              //  blocks handed out -> capacity
  struct Cached
  {
    void* block;
    uint64_t age;                                       //  when it was cached; smaller is older
  };
  std::multimap<size_t, Cached> _cached;                //  free blocks by capacity, then oldest first
  uint64_t _releases = 0;
  size_t _cached_bytes = 0;
  size_t _fresh_bytes = 0;
  const size_t _max_cached;
  const size_t _min_large;
};

//  The process-wide cache hiredis uses, or nullptr until installHiredisBufferCache() has created
//  it. Never destroyed, so hiredis can still free through it while other static objects are being
//  torn down at exit.
inline std::atomic<LargeBufferCache*>& hiredisBufferCacheSlot() noexcept
{
  static std::atomic<LargeBufferCache*> cache{nullptr};
  return cache;
}

//  The installed cache. Only valid after installHiredisBufferCache() has returned true; hiredis's
//  callbacks can rely on it because they are registered only after the cache exists.
inline LargeBufferCache& hiredisBufferCache() noexcept
{
  return *hiredisBufferCacheSlot().load(std::memory_order_acquire);
}

//  Make hiredis allocate through hiredisBufferCache(). Returns whether it does. Safe to call more
//  than once, and from several threads. The first call replaces hiredis's process-wide allocator
//  table, so make it before any other code in the process uses hiredis; RedisConnection's
//  constructor makes it before its first connection.
//
//  The decision is made once per process, by the first call. The cache is created before
//  hiredis's allocators are replaced, so none of the callbacks can fail on its creation. If it
//  can't be created, hiredis keeps its current allocator for the life of the process: by then a
//  connection may already be using that allocator, and hiredis reads its callback table without
//  any lock, so replacing it later would be a race.
//
//    minLarge : see LargeBufferCache; 0 leaves hiredis's allocator alone, which is also final
inline bool installHiredisBufferCache(size_t minLarge = LargeBufferCache::MIN_LARGE) noexcept
{
  static std::mutex mtx;
  static int decision = 0;                              //  0 undecided, 1 installed, -1 not
  std::lock_guard<std::mutex> lk(mtx);
  if (decision) return decision > 0;
  LargeBufferCache* cache = minLarge ? new (std::nothrow) LargeBufferCache(16u << 20, minLarge) : nullptr;
  if ( ! cache)
  {
    decision = -1;
    return false;
  }
  hiredisBufferCacheSlot().store(cache, std::memory_order_release);
  hiredisAllocFuncs funcs{};
  funcs.mallocFn = [](size_t size) { return hiredisBufferCache().allocate(size); };
  funcs.callocFn = [](size_t count, size_t size) { return hiredisBufferCache().allocateZeroed(count, size); };
  funcs.reallocFn = [](void* ptr, size_t size) { return hiredisBufferCache().reallocate(ptr, size); };
  funcs.strdupFn = [](const char* str) { return hiredisBufferCache().duplicate(str); };
  funcs.freeFn = [](void* ptr) { hiredisBufferCache().release(ptr); };
  hiredisSetAllocators(&funcs);
  decision = 1;
  return true;
}

} // namespace redis_adapter_detail
