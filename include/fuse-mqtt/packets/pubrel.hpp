#ifndef FUSE_MQTT_PACKETS_PUBREL_HPP
#define FUSE_MQTT_PACKETS_PUBREL_HPP

#include "../types.hpp"
#include "../better-enums/enum.hpp"

namespace fusemqtt {

struct PUBREL {
    constexpr static PacketType_impl packet_type = PacketType_impl::PUBREL;

    uint16_t packetIdentifier;

    PUBREL() = default;
    PUBREL(const uint16_t packetIdentifier_) : packetIdentifier{packetIdentifier_} {}

};



}

#endif