#ifndef FUSE_MQTT_SUBSCRIPTION_TABLE_HPP
#define FUSE_MQTT_SUBSCRIPTION_TABLE_HPP

// core::SubscriptionTable with its own heap block, allocated once in the
// constructor, and exceptions for bad sizes.

#include <cstddef>
#include <stdexcept>

#include "core/subscription_table.hpp"
#include "owned_block.hpp"

namespace fusemqtt {

class SubscriptionTable : private detail::OwnedBlock, public core::SubscriptionTable {
public:
    SubscriptionTable(std::size_t max_subscriptions, std::size_t max_filter_length)
        : detail::OwnedBlock { needed(max_subscriptions, max_filter_length) }
        , core::SubscriptionTable { arena(), max_subscriptions, max_filter_length } {
        if (!valid())
            throw std::bad_alloc();
    }

private:
    static std::size_t needed(std::size_t max_subscriptions, std::size_t max_filter_length) {
        if (!core::SubscriptionTable::valid_sizes(max_subscriptions, max_filter_length))
            throw std::invalid_argument("SubscriptionTable: sizes must be non-zero");
        core::Arena measure;
        core::SubscriptionTable probe { measure, max_subscriptions, max_filter_length };
        return measure.used();
    }
};

} // namespace fusemqtt

#endif
