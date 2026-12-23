#ifndef FUSE_MQTT_OUTBOUND_QUEUE_HPP
#define FUSE_MQTT_OUTBOUND_QUEUE_HPP

// core::OutboundQueue with its own heap block, allocated once in the
// constructor, and exceptions for bad sizes.

#include <cstddef>
#include <stdexcept>

#include "core/outbound_queue.hpp"
#include "owned_block.hpp"

namespace fusemqtt {

class OutboundQueue : private detail::OwnedBlock, public core::OutboundQueue {
public:
    OutboundQueue(std::size_t slots, std::size_t slot_size)
        : detail::OwnedBlock { needed(slots, slot_size) }
        , core::OutboundQueue { arena(), slots, slot_size } {
        if (!valid())
            throw std::bad_alloc();
    }

private:
    static std::size_t needed(std::size_t slots, std::size_t slot_size) {
        if (slots == 0 || slots > PacketIds::capacity / 2)
            throw std::invalid_argument("OutboundQueue: slots must be in 1..32767");
        if (slot_size < 8)
            throw std::invalid_argument("OutboundQueue: slot_size too small");
        core::Arena measure;
        core::OutboundQueue probe { measure, slots, slot_size };
        return measure.used();
    }
};

} // namespace fusemqtt

#endif
