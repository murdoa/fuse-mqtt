#ifndef FUSE_MQTT_CORE_TYPES_HPP
#define FUSE_MQTT_CORE_TYPES_HPP

// What a caller of the session (and of the Linux client) sees: results,
// publish options, received messages.

#include <cstdint>
#include <optional>
#include <span>
#include <string_view>
#include <utility>

#include "codec5.hpp"

namespace fusemqtt {

enum class Protocol { V311, V5 };

enum class PublishResult {
    Queued,
    QueuedDroppedOldest, // queued; the oldest message was dropped to make room
    Rejected,            // queue full and the policy is RejectNew
    TooLarge,            // encoded message exceeds outbound_slot_size (or the broker's Maximum Packet Size)
    InvalidTopic,
    InvalidQoS,
    Stopped,
    WouldDeadlock, // Block policy on the io_context thread with a full queue
    QoSNotSupported,    // MQTT 5: above the broker's Maximum QoS
    RetainNotSupported, // MQTT 5: the broker does not allow retained messages
    PropertiesNotSupported, // PublishOptions given, but the protocol is MQTT 3.1.1
    InvalidProperties,      // e.g. a Response Topic that is not a valid topic name
};

inline bool queued(PublishResult r) {
    return r == PublishResult::Queued || r == PublishResult::QueuedDroppedOldest;
}

// MQTT 5 message properties for publish(). Views: copied into the message
// when it is queued.
struct PublishOptions {
    std::optional<std::uint32_t> message_expiry; // seconds; unsent once passed, and counted down while queued
    std::optional<bool> payload_utf8;            // Payload Format Indicator
    std::optional<std::string_view> content_type;
    std::optional<std::string_view> response_topic;
    std::optional<std::span<const std::uint8_t>> correlation_data;
    std::span<const codec::v5::UserProperty> user_properties;

    bool empty() const {
        return !message_expiry && !payload_utf8 && !content_type && !response_topic && !correlation_data && user_properties.empty();
    }

    codec::v5::PublishProperties properties() const {
        codec::v5::PublishProperties p;
        if (payload_utf8)
            p.payload_format = *payload_utf8 ? 1 : 0;
        p.message_expiry = message_expiry;
        p.content_type = content_type;
        p.response_topic = response_topic;
        p.correlation_data = correlation_data;
        p.user_properties = user_properties;
        return p;
    }
};

enum class SubscribeResult { Ok, InvalidFilter, TooLong, Full, NotFound, Stopped };

// A received message, passed to on_message. topic and payload are views into
// the session's receive buffer: nothing is copied. They are valid only during
// the callback: copy whatever must be kept, into storage of your own.
struct Message {
    std::string_view topic;
    std::span<const std::uint8_t> payload; // valid only during the callback; see payload_view()
    std::uint8_t qos;
    bool retain;
    bool dup;
    bool matched;          // false if no local subscription matched the topic
    std::uint64_t tag;     // tag of the first matching subscription
    // MQTT 5: the message's properties as received (empty in 3.1.1). Views
    // into the receive buffer, like topic and payload. The accessors below
    // cover the usual ones; iterate `properties` for the rest.
    codec::v5::Properties properties {};

    std::string_view payload_view() const { return { reinterpret_cast<const char*>(payload.data()), payload.size() }; }

    std::optional<std::uint32_t> message_expiry() const { return integer(codec::v5::PropertyId::message_expiry_interval); }
    std::optional<bool> payload_utf8() const {
        const auto v = integer(codec::v5::PropertyId::payload_format_indicator);
        return v ? std::optional<bool> { *v == 1 } : std::nullopt;
    }
    std::optional<std::string_view> content_type() const { return text(codec::v5::PropertyId::content_type); }
    std::optional<std::string_view> response_topic() const { return text(codec::v5::PropertyId::response_topic); }
    std::optional<std::span<const std::uint8_t>> correlation_data() const {
        const auto p = properties.find(codec::v5::PropertyId::correlation_data);
        return p ? std::optional<std::span<const std::uint8_t>> { p->data } : std::nullopt;
    }
    // f(name, value) for each user property, in order.
    template <typename F>
    void for_each_user_property(F&& f) const { codec::v5::for_each_user_property(properties, std::forward<F>(f)); }

private:
    std::optional<std::uint32_t> integer(codec::v5::PropertyId id) const {
        const auto p = properties.find(id);
        return p ? std::optional<std::uint32_t> { p->integer } : std::nullopt;
    }
    std::optional<std::string_view> text(codec::v5::PropertyId id) const {
        const auto p = properties.find(id);
        return p ? std::optional<std::string_view> { p->text } : std::nullopt;
    }
};

} // namespace fusemqtt

#endif
