#ifndef FUSE_MQTT_PACKETS_PING_HPP
#define FUSE_MQTT_PACKETS_PING_HPP

#include "../types.hpp"
#include "../better-enums/enum.hpp"

namespace fusemqtt {


struct PINGREQ {
    constexpr static PacketType packet_type = PacketType::PINGREQ;
};

struct PINGRESP {
    constexpr static PacketType packet_type = PacketType::PINGRESP;
};



}

#endif