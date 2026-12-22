#ifndef FUSE_MQTT_TYPES_HPP
#define FUSE_MQTT_TYPES_HPP

#include <span>
#include <string_view>
#include <memory>

#include "better-enums/enum.hpp"


namespace fusemqtt {


template <typename T, typename Parameter>
class NamedType {
public:
    explicit NamedType(T const& value)
        : value_(value) { }
    explicit NamedType(T&& value)
        : value_(std::move(value)) { }
    T& get() { return value_; }
    T const& get() const { return value_; }
private:
    T value_;
};

BETTER_ENUM(QoS_t, int, QoS0, QoS1, QoS2)

BETTER_ENUM(PacketType, uint8_t, 
            Reserved,
            CONNECT,
            CONNACK,
            PUBLISH,
            PUBACK,
            PUBREC,
            PUBREL,
            PUBCOMP,
            SUBSCRIBE,
            SUBACK,
            UNSUBSCRIBE,
            UNSUBACK,
            PINGREQ,
            PINGRESP,
            DISCONNECT,
            AUTH )

enum class PacketType_impl : uint8_t { Reserved,
    CONNECT,
    CONNACK,
    PUBLISH,
    PUBACK,
    PUBREC,
    PUBREL,
    PUBCOMP,
    SUBSCRIBE,
    SUBACK,
    UNSUBSCRIBE,
    UNSUBACK,
    PINGREQ,
    PINGRESP,
    DISCONNECT,
    AUTH };

struct VariableByteInteger {
    uint32_t value;
    VariableByteInteger() = default;
    VariableByteInteger(uint32_t val_);
};

constexpr uint8_t get_fixed_header_flags(const PacketType_impl type) {
    switch (type) {
    case PacketType_impl::Reserved:
        return 0;
    case PacketType_impl::CONNECT:
        return 0;
    case PacketType_impl::CONNACK:
        return 0;
    case PacketType_impl::PUBACK:
        return 0;
    case PacketType_impl::PUBREC:
        return 0;
    case PacketType_impl::PUBREL:
        return 2;
    case PacketType_impl::PUBCOMP:
        return 0;
    case PacketType_impl::SUBSCRIBE:
        return 2;
    case PacketType_impl::SUBACK:
        return 0;
    case PacketType_impl::UNSUBSCRIBE:
        return 2;
    case PacketType_impl::UNSUBACK:
        return 0;
    case PacketType_impl::PINGREQ:
        return 0;
    case PacketType_impl::PINGRESP:
        return 0;
    case PacketType_impl::DISCONNECT:
        return 0;
    case PacketType_impl::AUTH:
        return 0;
    default:
        return 0;
    }
}

template <typename T>
concept MQTTPacket = requires(T x) { x.packet_type; };

struct FixedHeader {
    union {
        struct {
            uint8_t flags :4;
            PacketType_impl type :4;
        } bits;
        uint8_t value;
    } bitfield;

    FixedHeader() = default;

    template <MQTTPacket T>
    FixedHeader(const T& packet) {
        bitfield.bits.type = packet.packet_type;

        if constexpr (T::packet_type == PacketType_impl::PUBLISH) {
            bitfield.bits.flags = static_cast<uint8_t>(static_cast<uint8_t>(packet.DUP << 3) | ((packet.QoS & 0x3) << 1) | static_cast<uint8_t>(packet.Retain)) & 0xF;
        } else {
            bitfield.bits.flags = get_fixed_header_flags(packet.packet_type);
        }
    }

    auto get_packet_type() const {
        return PacketType::_from_index_nothrow(static_cast<uint8_t>(bitfield.bits.type));
    }
    
};

struct Payload {
    const std::unique_ptr<unsigned char[]> payload;
    const std::span<unsigned char> span;

    Payload() = default;

    Payload(const std::size_t size_) : 
        payload{std::make_unique<unsigned char[]>(size_)},
        span{payload.get(), size_} {}

    Payload(const std::span<const unsigned char> span_) : 
        payload{std::make_unique<unsigned char[]>(span_.size())},
        span{payload.get(), span_.size()} {
            std::memcpy(span.data(), span_.data(), span_.size());
        }

    Payload(const std::string_view str) : 
        payload{std::make_unique<unsigned char[]>(str.length())},
        span{payload.get(), str.length()} {
            std::memcpy(span.data(), str.data(), str.length());
        }
};

}

#endif