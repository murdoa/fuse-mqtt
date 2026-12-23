#ifndef FUSE_MQTT_OPENSSL_POOL_HPP
#define FUSE_MQTT_OPENSSL_POOL_HPP

// Optional: recycle OpenSSL's small allocations instead of returning them to
// malloc, so a TLS connection makes no heap allocations after the handshake.
//
// fuse-mqtt allocates nothing after connect, but OpenSSL 3 does: its record
// layer builds every TLS record with a WPACKET, and WPACKET_init allocates a
// small (~40 byte) block and frees it again, a few times per record, on both
// the read and the write path. No option turns that off.
//
// openssl_pool::install() points OpenSSL's allocator (CRYPTO_set_mem_functions)
// at a BlockPool. Requests are rounded up to a size class (32, 64, ... bytes up
// to `largest_block`); a freed block goes onto its class's free list rather
// than back to malloc, and the next request of that class takes it from there.
// Each free list holds at most `max_cached_bytes_per_class`; beyond that, and
// for requests larger than `largest_block`, blocks come from and go back to
// malloc. The handshake allocates and frees the same small blocks the record
// layer needs, so once connected every request is served from a free list.
// stats() counts what still reaches malloc.
//
// This is process-wide and opt-in:
//   - It must be called before anything in the process uses OpenSSL (create
//     no ssl::context first); OpenSSL refuses a new allocator after its first
//     allocation, and install() then returns false.
//   - It changes the allocator for every OpenSSL user in the process, not
//     only fuse-mqtt. Each block carries a 16-byte header, so memory that
//     OpenSSL hands out must be released with OPENSSL_free (as OpenSSL
//     already requires), never with free().
//   - Memory on the free lists is kept for the life of the process (at most
//     classes x max_cached_bytes_per_class), and the pool is never destroyed:
//     OpenSSL frees blocks during exit.
// Each size class has its own mutex; the pool is safe to use from any thread.

#include <algorithm>
#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <mutex>
#include <new>
#include <stdexcept>

#include <openssl/crypto.h>

namespace fusemqtt {

class BlockPool {
public:
    static constexpr std::size_t smallest_block = 32;
    static constexpr std::size_t max_classes = 8; // 32 .. 4096
    static constexpr std::size_t header_size = 16;  // keeps malloc's 16-byte alignment

    struct Config {
        std::size_t largest_block = 1024;                  // a power of two in 32..4096
        std::size_t max_cached_bytes_per_class = 64 * 1024; // free-list limit per class
        std::size_t prefill_bytes_per_class = 4 * 1024;     // blocks put on each free list up front
    };

    struct Stats {
        std::uint64_t reused = 0;          // requests served from a free list
        std::uint64_t malloc_calls = 0;    // requests passed to malloc (free list empty, or too large)
        std::uint64_t free_calls = 0;      // blocks passed back to free (free list full, or too large)
        std::uint64_t live = 0;            // blocks currently allocated by the user
        std::uint64_t cached_blocks = 0;   // blocks on the free lists
        std::uint64_t cached_bytes = 0;    // their size, headers included
    };

    explicit BlockPool(const Config& config) {
        const std::size_t largest = config.largest_block;
        if (largest < smallest_block || largest > (smallest_block << (max_classes - 1)) || (largest & (largest - 1)) != 0)
            throw std::invalid_argument("BlockPool: largest_block must be a power of two in 32..4096");
        for (std::size_t size = smallest_block; size <= largest; size *= 2) {
            Class& k = classes_[class_count_++];
            k.size = size;
            k.max_cached = config.max_cached_bytes_per_class / (size + header_size);
        }
        for (std::size_t c = 0; c < class_count_; ++c) {
            Class& k = classes_[c];
            const std::size_t n = std::min(k.max_cached, config.prefill_bytes_per_class / (k.size + header_size));
            for (std::size_t i = 0; i < n; ++i) {
                void* base = std::malloc(header_size + k.size);
                if (!base)
                    throw std::bad_alloc();
                push_free(k, base);
            }
        }
    }

    BlockPool(const BlockPool&) = delete;
    BlockPool& operator=(const BlockPool&) = delete;
    ~BlockPool() {
        for (std::size_t c = 0; c < class_count_; ++c)
            while (void* base = pop_free(classes_[c]))
                std::free(base);
    }

    // Like malloc.
    void* allocate(std::size_t n) {
        const std::uint32_t c = class_for(n);
        void* base = nullptr;
        if (c != large) {
            Class& k = classes_[c];
            {
                std::lock_guard lock { k.mutex };
                base = pop_free(k);
            }
            if (base)
                reused_.fetch_add(1, std::memory_order_relaxed);
            else
                base = fresh(k.size);
        } else {
            base = fresh(n);
        }
        if (!base)
            return nullptr;
        live_.fetch_add(1, std::memory_order_relaxed);
        return stamp(base, c, n);
    }

    // Like free.
    void deallocate(void* p) {
        if (!p)
            return;
        live_.fetch_sub(1, std::memory_order_relaxed);
        void* base = base_of(p);
        const Header& h = *static_cast<Header*>(base);
        if (h.cls != large) {
            Class& k = classes_[h.cls];
            std::lock_guard lock { k.mutex };
            if (k.cached < k.max_cached) {
                push_free(k, base);
                return;
            }
        }
        free_calls_.fetch_add(1, std::memory_order_relaxed);
        std::free(base);
    }

    // Like realloc.
    void* reallocate(void* p, std::size_t n) {
        if (!p)
            return allocate(n);
        if (n == 0) {
            deallocate(p);
            return nullptr;
        }
        Header& h = *static_cast<Header*>(base_of(p));
        const std::size_t old_size = h.cls != large ? classes_[h.cls].size : h.size;
        if (h.cls != large && n <= old_size)
            return p;
        if (h.cls == large && class_for(n) == large) {
            malloc_calls_.fetch_add(1, std::memory_order_relaxed);
            void* base = std::realloc(&h, header_size + n);
            return base ? stamp(base, large, n) : nullptr;
        }
        void* q = allocate(n);
        if (!q)
            return nullptr; // p is untouched, as with realloc
        std::memcpy(q, p, std::min(old_size, n));
        deallocate(p);
        return q;
    }

    // The size class that serves `n` bytes, or 0 if they go straight to malloc.
    std::size_t block_size_for(std::size_t n) const {
        const auto c = class_for(n);
        return c == large ? 0 : classes_[c].size;
    }

    Stats stats() {
        Stats s;
        s.reused = reused_.load(std::memory_order_relaxed);
        s.malloc_calls = malloc_calls_.load(std::memory_order_relaxed);
        s.free_calls = free_calls_.load(std::memory_order_relaxed);
        s.live = live_.load(std::memory_order_relaxed);
        for (std::size_t c = 0; c < class_count_; ++c) {
            std::lock_guard lock { classes_[c].mutex };
            s.cached_blocks += classes_[c].cached;
            s.cached_bytes += classes_[c].cached * (classes_[c].size + header_size);
        }
        return s;
    }

private:
    static constexpr std::uint32_t large = 0xFFFFFFFFu;

    struct alignas(16) Header {
        std::uint32_t cls;  // size class, or `large`
        std::uint32_t magic;
        std::uint64_t size; // requested size (used for large blocks)
    };
    static_assert(sizeof(Header) == header_size);
    static constexpr std::uint32_t magic = 0x6f73706cu;

    struct Class {
        std::mutex mutex;
        void* free = nullptr; // base address of the first cached block
        std::size_t cached = 0;
        std::size_t max_cached = 0;
        std::size_t size = 0;
    };

    std::uint32_t class_for(std::size_t n) const {
        for (std::uint32_t c = 0; c < class_count_; ++c)
            if (n <= classes_[c].size)
                return c;
        return large;
    }

    void* fresh(std::size_t n) {
        malloc_calls_.fetch_add(1, std::memory_order_relaxed);
        return std::malloc(header_size + n);
    }

    static void* stamp(void* base, std::uint32_t c, std::size_t n) {
        auto* h = static_cast<Header*>(base);
        h->cls = c;
        h->magic = magic;
        h->size = n;
        return static_cast<std::byte*>(base) + header_size;
    }

    static void* base_of(void* p) {
        void* base = static_cast<std::byte*>(p) - header_size;
        if (static_cast<Header*>(base)->magic != magic)
            std::abort(); // not ours: freed with the wrong allocator, or a double free
        return base;
    }

    // A cached block keeps magic 0 (so a double free is caught) and holds the
    // free-list link in its header's size field.
    static void*& link(void* base) { return *reinterpret_cast<void**>(static_cast<std::byte*>(base) + offsetof(Header, size)); }

    static void push_free(Class& k, void* base) {
        static_cast<Header*>(base)->magic = 0;
        link(base) = k.free;
        k.free = base;
        ++k.cached;
    }

    static void* pop_free(Class& k) {
        void* base = k.free;
        if (base) {
            k.free = link(base);
            --k.cached;
        }
        return base;
    }

    std::array<Class, max_classes> classes_ {};
    std::uint32_t class_count_ = 0;
    std::atomic<std::uint64_t> reused_ { 0 };
    std::atomic<std::uint64_t> malloc_calls_ { 0 };
    std::atomic<std::uint64_t> free_calls_ { 0 };
    std::atomic<std::uint64_t> live_ { 0 };
};

namespace openssl_pool {

    using Config = BlockPool::Config;

    namespace detail {
        inline std::atomic<BlockPool*>& pool() {
            static std::atomic<BlockPool*> p { nullptr };
            return p;
        }
        inline void* malloc_fn(std::size_t n, const char*, int) { return pool().load(std::memory_order_acquire)->allocate(n); }
        inline void* realloc_fn(void* p, std::size_t n, const char*, int) {
            return pool().load(std::memory_order_acquire)->reallocate(p, n);
        }
        inline void free_fn(void* p, const char*, int) { pool().load(std::memory_order_acquire)->deallocate(p); }
    } // namespace detail

    // Install the pool as OpenSSL's allocator. Returns false if OpenSSL has
    // already allocated memory (too late) or a pool is already installed.
    inline bool install(const Config& config = {}) {
        static std::mutex once;
        std::lock_guard lock { once };
        if (detail::pool().load())
            return false;
        auto* p = new BlockPool { config };
        detail::pool().store(p, std::memory_order_release);
        if (!CRYPTO_set_mem_functions(&detail::malloc_fn, &detail::realloc_fn, &detail::free_fn)) {
            detail::pool().store(nullptr);
            delete p;
            return false;
        }
        return true; // deliberately never freed: OpenSSL frees blocks during exit
    }

    inline bool installed() { return detail::pool().load(std::memory_order_acquire) != nullptr; }

    // Zeros if no pool is installed.
    inline BlockPool::Stats stats() {
        BlockPool* p = detail::pool().load(std::memory_order_acquire);
        return p ? p->stats() : BlockPool::Stats {};
    }

} // namespace openssl_pool

} // namespace fusemqtt

#endif
