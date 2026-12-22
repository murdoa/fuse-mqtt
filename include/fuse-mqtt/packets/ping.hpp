#ifndef FUSE_MQTT_PACKETS_PING_HPP
#define FUSE_MQTT_PACKETS_PING_HPP

#include "../types.hpp"
#include "../better-enums/enum.hpp"

namespace fusemqtt {


struct PINGREQ {
    constexpr static PacketType_impl packet_type = PacketType_impl::PINGREQ;
};

struct PINGRESP {
    constexpr static PacketType_impl packet_type = PacketType_impl::PINGRESP;
};



}

#endif