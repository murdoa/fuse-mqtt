#ifndef FUSE_MQTT_PACKETS_PUBCOMP_HPP
#define FUSE_MQTT_PACKETS_PUBCOMP_HPP

#include "../types.hpp"
#include "../better-enums/enum.hpp"

namespace fusemqtt {

struct PUBCOMP {
    constexpr static PacketType_impl packet_type = PacketType_impl::PUBCOMP;

    uint16_t packetIdentifier;

    PUBCOMP() = default;
    PUBCOMP(const uint16_t packetIdentifier_) : packetIdentifier{packetIdentifier_} {}

};



}

#endif