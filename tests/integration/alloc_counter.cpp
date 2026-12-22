#include "alloc_counter.hpp"

#include <atomic>
#include <cerrno>
#include <cstdlib>
#include <malloc.h>
#include <new>
#include <execinfo.h>
#include <unistd.h>

#if defined(__GLIBC__) && !defined(FUSE_MQTT_ALLOC_COUNTER_NEW_ONLY)
#define FUSE_MQTT_COUNT_MALLOC 1
#else
#define FUSE_MQTT_COUNT_MALLOC 0
#endif

namespace {
std::atomic<std::uint64_t> g_allocs { 0 };
std::atomic<std::uint64_t> g_frees { 0 };
std::atomic<std::uint64_t> g_new { 0 };
std::atomic<std::int64_t> g_live { 0 };
std::atomic<std::int64_t> g_peak { 0 };

std::atomic<std::uint64_t> g_trace_every { 0 };
thread_local bool t_in_trace = false;

void note_alloc(void* p) noexcept {
    if (!p)
        return;
    const auto n = g_allocs.fetch_add(1, std::memory_order_relaxed);
    const auto every = g_trace_every.load(std::memory_order_relaxed);
    if (every && n % every == 0 && !t_in_trace) {
        t_in_trace = true;
        void* frames[24];
        const int depth = backtrace(frames, 24);
        const char sep[] = "---- allocation\n";
        (void)!write(2, sep, sizeof sep - 1);
        backtrace_symbols_fd(frames, depth, 2);
        t_in_trace = false;
    }
    const auto sz = static_cast<std::int64_t>(malloc_usable_size(p));
    const auto live = g_live.fetch_add(sz, std::memory_order_relaxed) + sz;
    auto peak = g_peak.load(std::memory_order_relaxed);
    while (live > peak && !g_peak.compare_exchange_weak(peak, live, std::memory_order_relaxed)) { }
}

void note_free(void* p) noexcept {
    if (!p)
        return;
    g_frees.fetch_add(1, std::memory_order_relaxed);
    g_live.fetch_sub(static_cast<std::int64_t>(malloc_usable_size(p)), std::memory_order_relaxed);
}
} // namespace

namespace alloc_counter {
Snapshot snapshot() { return { g_allocs.load(), g_new.load(), g_frees.load(), g_live.load(), g_peak.load() }; }
void reset_peak() { g_peak.store(g_live.load()); }
void trace_every(std::uint64_t n) { g_trace_every.store(n); }
Level level() { return FUSE_MQTT_COUNT_MALLOC ? Level::Malloc : Level::OperatorNew; }
const char* level_name() { return FUSE_MQTT_COUNT_MALLOC ? "malloc" : "operator new"; }
} // namespace alloc_counter

#if FUSE_MQTT_COUNT_MALLOC

// glibc supports replacing malloc: its own internal calls and every shared
// library resolve to these. The real allocator stays reachable as __libc_*.
extern "C" {
void* __libc_malloc(std::size_t);
void* __libc_calloc(std::size_t, std::size_t);
void* __libc_realloc(void*, std::size_t);
void* __libc_memalign(std::size_t, std::size_t);
void __libc_free(void*);

void* malloc(std::size_t n) {
    void* p = __libc_malloc(n);
    note_alloc(p);
    return p;
}
void* calloc(std::size_t n, std::size_t size) {
    void* p = __libc_calloc(n, size);
    note_alloc(p);
    return p;
}
void* realloc(void* old, std::size_t n) {
    if (!old)
        return malloc(n);
    if (n == 0) {
        free(old);
        return nullptr;
    }
    const auto old_size = static_cast<std::int64_t>(malloc_usable_size(old));
    void* p = __libc_realloc(old, n);
    if (p) {
        // Count as one allocation of the new size replacing the old.
        g_live.fetch_sub(old_size, std::memory_order_relaxed);
        g_frees.fetch_add(1, std::memory_order_relaxed);
        note_alloc(p);
    }
    return p;
}
void* reallocarray(void* old, std::size_t n, std::size_t size) {
    std::size_t total = 0;
    if (__builtin_mul_overflow(n, size, &total)) {
        errno = ENOMEM;
        return nullptr;
    }
    return realloc(old, total);
}
void free(void* p) {
    note_free(p);
    __libc_free(p);
}
void* memalign(std::size_t align, std::size_t n) {
    void* p = __libc_memalign(align, n);
    note_alloc(p);
    return p;
}
void* aligned_alloc(std::size_t align, std::size_t n) { return memalign(align, n); }
int posix_memalign(void** out, std::size_t align, std::size_t n) {
    if (align < sizeof(void*) || (align & (align - 1)) != 0)
        return EINVAL;
    void* p = memalign(align, n);
    if (!p)
        return ENOMEM;
    *out = p;
    return 0;
}
void* valloc(std::size_t n) { return memalign(4096, n); }
void* pvalloc(std::size_t n) { return memalign(4096, (n + 4095) & ~std::size_t { 4095 }); }
}

#endif

// operator new: always replaced, so C++ allocations can be told apart.

namespace {
// With malloc counted, malloc itself records the allocation; otherwise
// operator new must.
void* counted_new(std::size_t size, std::size_t align) noexcept {
    g_new.fetch_add(1, std::memory_order_relaxed);
    if (size == 0)
        size = 1;
    void* p = nullptr;
    if (align > alignof(std::max_align_t)) {
        if (posix_memalign(&p, align, size) != 0)
            p = nullptr;
    } else {
        p = std::malloc(size);
    }
    if (!FUSE_MQTT_COUNT_MALLOC)
        note_alloc(p);
    return p;
}
void counted_delete(void* p) noexcept {
    if (!FUSE_MQTT_COUNT_MALLOC)
        note_free(p);
    std::free(p);
}
} // namespace

void* operator new(std::size_t n) {
    if (void* p = counted_new(n, alignof(std::max_align_t)))
        return p;
    throw std::bad_alloc {};
}
void* operator new[](std::size_t n) { return ::operator new(n); }
void* operator new(std::size_t n, const std::nothrow_t&) noexcept { return counted_new(n, alignof(std::max_align_t)); }
void* operator new[](std::size_t n, const std::nothrow_t&) noexcept { return counted_new(n, alignof(std::max_align_t)); }
void* operator new(std::size_t n, std::align_val_t a) {
    if (void* p = counted_new(n, static_cast<std::size_t>(a)))
        return p;
    throw std::bad_alloc {};
}
void* operator new[](std::size_t n, std::align_val_t a) { return ::operator new(n, a); }
void* operator new(std::size_t n, std::align_val_t a, const std::nothrow_t&) noexcept { return counted_new(n, static_cast<std::size_t>(a)); }
void* operator new[](std::size_t n, std::align_val_t a, const std::nothrow_t&) noexcept { return counted_new(n, static_cast<std::size_t>(a)); }
void operator delete(void* p) noexcept { counted_delete(p); }
void operator delete[](void* p) noexcept { counted_delete(p); }
void operator delete(void* p, std::size_t) noexcept { counted_delete(p); }
void operator delete[](void* p, std::size_t) noexcept { counted_delete(p); }
void operator delete(void* p, std::align_val_t) noexcept { counted_delete(p); }
void operator delete[](void* p, std::align_val_t) noexcept { counted_delete(p); }
void operator delete(void* p, std::size_t, std::align_val_t) noexcept { counted_delete(p); }
void operator delete[](void* p, std::size_t, std::align_val_t) noexcept { counted_delete(p); }
void operator delete(void* p, const std::nothrow_t&) noexcept { counted_delete(p); }
void operator delete[](void* p, const std::nothrow_t&) noexcept { counted_delete(p); }

