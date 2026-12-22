#ifndef FUSE_MQTT_PACKETS_CONNACK_HPP
#define FUSE_MQTT_PACKETS_CONNACK_HPP

#include "../types.hpp"

namespace fusemqtt {


struct CONNACK {
    constexpr static PacketType packet_type = PacketType::CONNACK;

    enum class ReturnCode : uint8_t { Accepted, ProtocolNotSupported, RefusedID, ServerUnavailable, BadUsernamePassword, NotAuthorized };

    bool session_present;
    ReturnCode return_code;

    CONNACK() = default;
    CONNACK(bool session_present_, ReturnCode return_code_) : 
        session_present{session_present_},
        return_code{return_code_} { }

};



}

#endif