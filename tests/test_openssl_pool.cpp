#include <catch2/catch_test_macros.hpp>

#include <atomic>
#include <cstdint>
#include <cstring>
#include <random>
#include <set>
#include <thread>
#include <vector>

#include <fuse-mqtt/openssl_pool.hpp>

using fusemqtt::BlockPool;

namespace {

BlockPool::Config config(std::size_t largest, std::size_t max_cached, std::size_t prefill = 0) {
    BlockPool::Config c;
    c.largest_block = largest;
    c.max_cached_bytes_per_class = max_cached;
    c.prefill_bytes_per_class = prefill;
    return c;
}

} // namespace

TEST_CASE("BlockPool: requests are rounded up to a size class", "[pool]") {
    BlockPool pool { config(512, 4096) };
    REQUIRE(pool.block_size_for(0) == 32);
    REQUIRE(pool.block_size_for(32) == 32);
    REQUIRE(pool.block_size_for(33) == 64);
    REQUIRE(pool.block_size_for(512) == 512);
    REQUIRE(pool.block_size_for(513) == 0); // straight to malloc
    std::set<void*> seen;
    for (std::size_t n : { 0u, 1u, 32u, 40u, 64u, 100u, 500u, 5000u }) {
        void* p = pool.allocate(n);
        REQUIRE(p);
        REQUIRE(reinterpret_cast<std::uintptr_t>(p) % 16 == 0);
        REQUIRE(seen.insert(p).second);
        std::memset(p, 0xab, n);
    }
    REQUIRE(pool.stats().live == seen.size());
    for (void* p : seen)
        pool.deallocate(p);
    pool.deallocate(nullptr);
    REQUIRE(pool.stats().live == 0);
}

TEST_CASE("BlockPool: freed blocks are reused instead of going back to malloc", "[pool]") {
    BlockPool pool { config(512, 4096) };
    void* a = pool.allocate(40);
    REQUIRE(pool.stats().malloc_calls == 1);
    pool.deallocate(a);
    REQUIRE(pool.stats().free_calls == 0);
    REQUIRE(pool.stats().cached_blocks == 1);
    for (int i = 0; i < 1000; ++i) {
        void* b = pool.allocate(33 + static_cast<std::size_t>(i) % 32); // all the 64-byte class
        REQUIRE(b == a);
        pool.deallocate(b);
    }
    const auto s = pool.stats();
    REQUIRE(s.malloc_calls == 1);
    REQUIRE(s.reused == 1000);
    REQUIRE(s.free_calls == 0);
}

TEST_CASE("BlockPool: the free lists are bounded", "[pool]") {
    // 64-byte class: blocks of 64 + 16 bytes; 400 bytes hold 5 of them.
    BlockPool pool { config(512, 400) };
    std::vector<void*> held;
    for (int i = 0; i < 20; ++i)
        held.push_back(pool.allocate(64));
    for (void* p : held)
        pool.deallocate(p);
    const auto s = pool.stats();
    REQUIRE(s.cached_blocks == 5);
    REQUIRE(s.cached_bytes == 5 * 80);
    REQUIRE(s.free_calls == 15);
    void* big = pool.allocate(4000); // never cached
    pool.deallocate(big);
    REQUIRE(pool.stats().free_calls == 16);
    REQUIRE(pool.stats().cached_blocks == 5);
}

TEST_CASE("BlockPool: prefill puts blocks on the free lists up front", "[pool]") {
    BlockPool pool { config(128, 64 * 1024, 960) }; // 960 / (32+16) = 20, / 80 = 12, / 144 = 6
    REQUIRE(pool.stats().cached_blocks == 20 + 12 + 6);
    std::vector<void*> held;
    for (int i = 0; i < 12; ++i)
        held.push_back(pool.allocate(50));
    REQUIRE(pool.stats().malloc_calls == 0);
    REQUIRE(pool.stats().reused == 12);
    held.push_back(pool.allocate(50));
    REQUIRE(pool.stats().malloc_calls == 1);
    for (void* p : held)
        pool.deallocate(p);
}

TEST_CASE("BlockPool: realloc keeps contents across classes and large blocks", "[pool]") {
    BlockPool pool { config(128, 4096) };
    auto* p = static_cast<unsigned char*>(pool.reallocate(nullptr, 10));
    for (int i = 0; i < 10; ++i)
        p[i] = static_cast<unsigned char>(i);
    REQUIRE(pool.reallocate(p, 30) == p); // still fits its 32-byte block
    auto* q = static_cast<unsigned char*>(pool.reallocate(p, 100));
    REQUIRE(q != p);
    auto* r = static_cast<unsigned char*>(pool.reallocate(q, 5000)); // to a large block
    auto* s = static_cast<unsigned char*>(pool.reallocate(r, 9000)); // large to large
    auto* u = static_cast<unsigned char*>(pool.reallocate(s, 20));   // back to a class
    for (int i = 0; i < 10; ++i)
        REQUIRE(u[i] == i);
    REQUIRE(pool.reallocate(u, 0) == nullptr); // frees
    REQUIRE(pool.stats().live == 0);
}

TEST_CASE("BlockPool: rejects bad configurations", "[pool]") {
    REQUIRE_THROWS(BlockPool { config(16, 4096) });
    REQUIRE_THROWS(BlockPool { config(96, 4096) });
    REQUIRE_THROWS(BlockPool { config(8192, 4096) });
    REQUIRE_NOTHROW(BlockPool { config(4096, 4096) });
}

TEST_CASE("BlockPool: concurrent allocate and free from many threads", "[pool]") {
    BlockPool pool { config(256, 16 * 1024) };
    constexpr int threads = 8;
    constexpr int rounds = 20000;
    std::atomic<int> bad { 0 };
    std::vector<std::thread> ts;
    for (int t = 0; t < threads; ++t) {
        ts.emplace_back([&, t] {
            std::mt19937 rng { static_cast<unsigned>(t) };
            std::vector<std::pair<unsigned char*, std::size_t>> held;
            for (int i = 0; i < rounds; ++i) {
                if (held.size() < 16 && (held.empty() || rng() % 2)) {
                    const std::size_t n = 1 + rng() % 300;
                    auto* p = static_cast<unsigned char*>(pool.allocate(n));
                    std::memset(p, t, n);
                    held.emplace_back(p, n);
                } else {
                    const auto k = rng() % held.size();
                    auto [p, n] = held[k];
                    for (std::size_t j = 0; j < n; ++j)
                        if (p[j] != static_cast<unsigned char>(t))
                            ++bad;
                    pool.deallocate(p);
                    held[k] = held.back();
                    held.pop_back();
                }
            }
            for (auto [p, n] : held)
                pool.deallocate(p);
        });
    }
    for (auto& t : ts)
        t.join();
    REQUIRE(bad == 0); // no block was handed to two owners at once
    REQUIRE(pool.stats().live == 0);
    REQUIRE(pool.stats().reused > pool.stats().malloc_calls);
}
