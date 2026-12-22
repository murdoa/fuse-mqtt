#ifndef FUSE_MQTT_TYPES_HPP
#define FUSE_MQTT_TYPES_HPP

#include <span>

namespace fusemqtt {

enum class PacketType { Reserved,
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

constexpr uint8_t get_fixed_header_flags(const PacketType type) {
    switch (type) {
    case PacketType::Reserved:
        return 0;
    case PacketType::CONNECT:
        return 0;
    case PacketType::CONNACK:
        return 0;
    case PacketType::PUBACK:
        return 0;
    case PacketType::PUBREC:
        return 0;
    case PacketType::PUBREL:
        return 2;
    case PacketType::PUBCOMP:
        return 0;
    case PacketType::SUBSCRIBE:
        return 2;
    case PacketType::SUBACK:
        return 0;
    case PacketType::UNSUBSCRIBE:
        return 2;
    case PacketType::UNSUBACK:
        return 0;
    case PacketType::PINGREQ:
        return 0;
    case PacketType::PINGRESP:
        return 0;
    case PacketType::DISCONNECT:
        return 0;
    case PacketType::AUTH:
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
            PacketType type :4;
        } bits;
        uint8_t value;
    } bitfield;

    FixedHeader() = default;

    template <MQTTPacket T>
    FixedHeader(const T& packet) {
        bitfield.bits.type = packet.packet_type;

        if constexpr (T::packet_type == PacketType::PUBLISH) {
            bitfield.bits.flags = static_cast<uint8_t>(static_cast<uint8_t>(packet.DUP << 3) | ((packet.QoS & 0x3) << 1) | static_cast<uint8_t>(packet.Retain));
        } else {
            bitfield.bits.flags = get_fixed_header_flags(packet.packet_type);
        }
    }
};

struct Payload {
    const std::unique_ptr<unsigned char[]> payload;
    const std::span<unsigned char> span;

    Payload() = default;

    Payload(const std::size_t size_) : 
        payload{std::make_unique<unsigned char[]>(size_)},
        span{payload.get(), size_} {

        }
};

};

#endif