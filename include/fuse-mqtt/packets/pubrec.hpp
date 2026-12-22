#ifndef FUSE_MQTT_PACKETS_PUBREC_HPP
#define FUSE_MQTT_PACKETS_PUBREC_HPP

#include "../types.hpp"
#include "../better-enums/enum.hpp"

namespace fusemqtt {

struct PUBREC {
    constexpr static PacketType_impl packet_type = PacketType_impl::PUBREC;

    uint16_t packetIdentifier;

    PUBREC() = default;
    PUBREC(const uint16_t packetIdentifier_) : packetIdentifier{packetIdentifier_} {}

};



}

#endif