#include <catch2/catch_test_macros.hpp>

#include <vector>

#include <fuse-mqtt/core/arena.hpp>
#include <fuse-mqtt/core/outbound_queue.hpp>
#include <fuse-mqtt/core/subscription_table.hpp>

using namespace fusemqtt;

TEST_CASE("arena: measuring counts exactly what building takes", "[arena]") {
    core::Arena measure;
    core::OutboundQueue mq { measure, 16, 128 };
    core::SubscriptionTable mt { measure, 4, 32 };
    REQUIRE(measure.ok());
    CHECK_FALSE(mq.valid()); // a measuring arena hands out nothing
    const std::size_t need = measure.used();
    CHECK(need >= 16 * 128 + 4 * 32);

    std::vector<std::byte> mem(need + core::max_align);
    auto* aligned = reinterpret_cast<std::byte*>(
        (reinterpret_cast<std::uintptr_t>(mem.data()) + core::max_align - 1) / core::max_align * core::max_align);
    core::Arena arena { { aligned, need } };
    core::OutboundQueue q { arena, 16, 128 };
    core::SubscriptionTable t { arena, 4, 32 };
    CHECK(arena.ok());
    CHECK(arena.used() == need);
    CHECK(q.valid());
    CHECK(t.valid());
    CHECK(q.capacity() == 16);
    CHECK(t.capacity() == 4);
}

TEST_CASE("arena: one byte short and the part is invalid, not overrun", "[arena]") {
    core::Arena measure;
    core::OutboundQueue probe { measure, 8, 64 };
    static core::Block<4096> block;
    REQUIRE(measure.used() <= sizeof(block.bytes));
    core::Arena arena { block.span().first(measure.used() - 1) };
    core::OutboundQueue q { arena, 8, 64 };
    CHECK_FALSE(arena.ok());
    CHECK_FALSE(q.valid());
}

TEST_CASE("arena: a misaligned block is refused", "[arena]") {
    static core::Block<256> block;
    core::Arena arena { block.span().subspan(1) };
    CHECK_FALSE(arena.ok());
    CHECK(arena.take<std::uint32_t>(1) == nullptr);
}

TEST_CASE("arena: bad sizes make invalid parts that take nothing", "[arena]") {
    core::Arena measure;
    core::OutboundQueue q0 { measure, 0, 64 };
    core::OutboundQueue q1 { measure, 40'000, 64 }; // more than packet ids allow
    core::OutboundQueue q2 { measure, 8, 4 };
    core::SubscriptionTable t0 { measure, 0, 32 };
    core::SubscriptionTable t1 { measure, 4, 0 };
    CHECK_FALSE(q0.valid());
    CHECK_FALSE(q1.valid());
    CHECK_FALSE(q2.valid());
    CHECK_FALSE(t0.valid());
    CHECK_FALSE(t1.valid());
    CHECK(measure.used() == 0);
}

TEST_CASE("arena: memory is default-constructed and aligned per type", "[arena]") {
    static core::Block<256> block;
    for (auto& b : block.bytes)
        b = std::byte { 0xAB };
    core::Arena arena { block.span() };
    auto* c = arena.take<char>(3);
    auto* u = arena.take<std::uint64_t>(2);
    REQUIRE(c != nullptr);
    REQUIRE(u != nullptr);
    CHECK(reinterpret_cast<std::uintptr_t>(u) % alignof(std::uint64_t) == 0);
    CHECK(u[0] == 0);
    CHECK(u[1] == 0);
    CHECK(c[0] == 0);
    CHECK(arena.used() == 8 + 16);
}
