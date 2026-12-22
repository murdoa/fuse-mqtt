#ifndef FUSE_MQTT_PACKETS_SIMPLE_HPP
#define FUSE_MQTT_PACKETS_SIMPLE_HPP

#include "../better-enums/enum.hpp"
#include "../types.hpp"

namespace fusemqtt {

namespace packets {
    BETTER_ENUM(CONNACK_ReturnCode, uint8_t, Accepted, ProtocolNotSupported, RefusedID, ServerUnavailable, BadUsernamePassword, NotAuthorized)

    struct CONNACK {
        constexpr static PacketType_impl packet_type = PacketType_impl::CONNACK;

        bool session_present;
        CONNACK_ReturnCode return_code = +CONNACK_ReturnCode::Accepted;

        CONNACK() = default;
        CONNACK(bool session_present_, CONNACK_ReturnCode return_code_)
            : session_present { session_present_ }
            , return_code { return_code_ } { }
    };

    struct PINGREQ {
        constexpr static PacketType_impl packet_type = PacketType_impl::PINGREQ;
    };

    struct PINGRESP {
        constexpr static PacketType_impl packet_type = PacketType_impl::PINGRESP;
    };

    struct PUBACK {
        constexpr static PacketType_impl packet_type = PacketType_impl::PUBACK;

        uint16_t packetIdentifier;

        PUBACK() = default;
        PUBACK(const uint16_t packetIdentifier_)
            : packetIdentifier { packetIdentifier_ } { }
    };

    struct PUBCOMP {
        constexpr static PacketType_impl packet_type = PacketType_impl::PUBCOMP;

        uint16_t packetIdentifier;

        PUBCOMP() = default;
        PUBCOMP(const uint16_t packetIdentifier_)
            : packetIdentifier { packetIdentifier_ } { }
    };

    struct PUBREC {
        constexpr static PacketType_impl packet_type = PacketType_impl::PUBREC;

        uint16_t packetIdentifier;

        PUBREC() = default;
        PUBREC(const uint16_t packetIdentifier_)
            : packetIdentifier { packetIdentifier_ } { }
    };

    struct PUBREL {
        constexpr static PacketType_impl packet_type = PacketType_impl::PUBREL;

        uint16_t packetIdentifier;

        PUBREL() = default;
        PUBREL(const uint16_t packetIdentifier_)
            : packetIdentifier { packetIdentifier_ } { }
    };

}
}

#endif