// For tests: core::OutboundQueue and core::SubscriptionTable built in a heap
// block of exactly the size they measure.
#ifndef FUSE_MQTT_TESTS_OWNED_HPP
#define FUSE_MQTT_TESTS_OWNED_HPP

#include <cstddef>
#include <span>
#include <vector>

#include <fuse-mqtt/core/arena.hpp>
#include <fuse-mqtt/core/outbound_queue.hpp>
#include <fuse-mqtt/core/subscription_table.hpp>

namespace fusemqtt::test {

// A base class, so the block exists before the core part (the next base) is
// built in it.
class Block {
protected:
    explicit Block(std::size_t bytes)
        : chunks_ { bytes / sizeof(Chunk) + 1 }
        , arena_ { std::as_writable_bytes(std::span { chunks_ }) } { }
    core::Arena& arena() { return arena_; }

private:
    struct alignas(core::max_align) Chunk {
        std::byte bytes[core::max_align];
    };
    std::vector<Chunk> chunks_;
    core::Arena arena_;
};

template <typename Core, typename... Sizes>
std::size_t measured(Sizes... sizes) {
    core::Arena measure;
    Core probe { measure, sizes... };
    return measure.used();
}

struct OutboundQueue : private Block, core::OutboundQueue {
    OutboundQueue(std::size_t slots, std::size_t slot_size)
        : Block { measured<core::OutboundQueue>(slots, slot_size) }
        , core::OutboundQueue { arena(), slots, slot_size } { }
};

struct SubscriptionTable : private Block, core::SubscriptionTable {
    SubscriptionTable(std::size_t max_subscriptions, std::size_t max_filter_length)
        : Block { measured<core::SubscriptionTable>(max_subscriptions, max_filter_length) }
        , core::SubscriptionTable { arena(), max_subscriptions, max_filter_length } { }
};

} // namespace fusemqtt::test

#endif
