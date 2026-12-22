#ifndef FUSE_MQTT_PACKETS_PUBACK_HPP
#define FUSE_MQTT_PACKETS_PUBACK_HPP

#include "../types.hpp"
#include "../better-enums/enum.hpp"

namespace fusemqtt {

struct PUBACK {
    constexpr static PacketType_impl packet_type = PacketType_impl::PUBACK;

    uint16_t packetIdentifier;

    PUBACK() = default;
    PUBACK(const uint16_t packetIdentifier_) : packetIdentifier{packetIdentifier_} {}

};



}

#endif