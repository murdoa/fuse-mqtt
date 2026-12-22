#ifndef FUSE_MQTT_TYPES_HPP
#define FUSE_MQTT_TYPES_HPP

#include <memory>
#include <span>
#include <string_view>

#include "better-enums/enum.hpp"

#include <spdlog/spdlog.h>

#include "concept_.hpp"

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

BETTER_ENUM(QoS_t, unsigned int, QoS0, QoS1, QoS2, Error)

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
    AUTH)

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
concept_ MQTTPacket = requires(T x) { x.packet_type; };

struct FixedHeader {
    union {
        struct {
            uint8_t flags : 4;
            uint8_t type : 4;
        } bits;
        uint8_t value;
    } bitfield;

    FixedHeader() = default;

    template <MQTTPacket T>
    FixedHeader(const T& packet) {
        bitfield.bits.type = static_cast<uint8_t>(packet.packet_type) & 0xF;

        if constexpr (T::packet_type == PacketType_impl::PUBLISH) {
            bitfield.bits.flags = static_cast<uint8_t>(static_cast<uint8_t>(packet.DUP << 3) | ((packet.QoS._to_integral() & 0x3) << 1) | static_cast<uint8_t>(packet.Retain)) & 0xF;
        } else {
            bitfield.bits.flags = get_fixed_header_flags(packet.packet_type);
        }
    }

    auto get_packet_type() const {
        return PacketType::_from_index_nothrow(bitfield.bits.type);
    }
};

class Payload {
    struct Owning {
        const std::span<const unsigned char> span;
        Owning(std::span<const unsigned char> span_)
            : span { span_ } { }
    };
    struct NonOwning {
        const std::span<const unsigned char> span;
        NonOwning(std::span<const unsigned char> span_)
            : span { span_ } { }
    };

    std::unique_ptr<unsigned char[]> payload;

public:
    enum class PayloadType { Owning,
        NonOwning };

    const std::span<const unsigned char> span;
    const PayloadType type;

private:
    Payload(Owning span_)
        : payload { std::make_unique<unsigned char[]>(span_.span.size()) }
        , span { payload.get(), span_.span.size() }
        , type { PayloadType::Owning } {
        std::memcpy(payload.get(), span_.span.data(), span_.span.size());
    }

    Payload(NonOwning span_)
        : payload {}
        , span { span_.span }
        , type { PayloadType::NonOwning } { }

public:
    static Payload CreateOwning(const std::span<const unsigned char> span_) {
        return Payload { Owning { span_ } };
    }

    static Payload CreateOwning(const std::string_view str) {
        return Payload { Owning { std::span<const unsigned char> { reinterpret_cast<const unsigned char*>(str.data()), str.length() } } };
    }

    static Payload CreateNonOwning(const std::span<const unsigned char> span_) {
        return Payload { NonOwning { span_ } };
    }
    static Payload CreateNonOwning(const std::string_view str) {
        return Payload { NonOwning { std::span<const unsigned char> { reinterpret_cast<const unsigned char*>(str.data()), str.length() } } };
    }

    Payload()
        : type { PayloadType::Owning } { }

    Payload(const std::size_t size)
        : payload { std::make_unique<unsigned char[]>(size) }
        , span { payload.get(), size }
        , type { PayloadType::Owning } { }

    // TODO: REMOVE COPY CONSTRUCTOR REQUIREMENT
    Payload(const Payload& o)
        : payload { std::make_unique<unsigned char[]>(o.span.size())}
        , span { payload.get(), o.span.size() }
        , type { o.type } { 
            std::memcpy(payload.get(), o.payload.get(), o.span.size());
        }

    Payload(Payload&& o)
        : payload { std::move(o.payload) }
        , span { o.span }
        , type { o.type } { }


    std::size_t size() const {
        return span.size();
    }
};

}

#endif