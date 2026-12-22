#ifndef FUSE_MQTT_PACKETS_CONNACK_HPP
#define FUSE_MQTT_PACKETS_CONNACK_HPP

#include "../types.hpp"
#include "../better-enums/enum.hpp"

namespace fusemqtt {


BETTER_ENUM(CONNACK_ReturnCode, uint8_t, Accepted, ProtocolNotSupported, RefusedID, ServerUnavailable, BadUsernamePassword, NotAuthorized)


struct CONNACK {
    constexpr static PacketType_impl packet_type = PacketType_impl::CONNACK;

    bool session_present;
    CONNACK_ReturnCode return_code = +CONNACK_ReturnCode::Accepted;

    CONNACK() = default;
    CONNACK(bool session_present_, CONNACK_ReturnCode return_code_) : 
        session_present{session_present_},
        return_code{return_code_} { }

};



}

#endif