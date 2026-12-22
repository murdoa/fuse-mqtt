#ifndef FUSE_MQTT_PACKETS_PUBLISH_HPP
#define FUSE_MQTT_PACKETS_PUBLISH_HPP

#include <string>
#include <memory>

#include "../types.hpp"

namespace fusemqtt {

struct PUBLISH_QOS_0 {
    constexpr static PacketType_impl packet_type = PacketType_impl::PUBLISH;

    bool DUP;
    unsigned int QoS;
    bool Retain;

    std::string topicName;
    Payload payload;
};

struct PUBLISH_QOS_1 {
    constexpr static PacketType_impl packet_type = PacketType_impl::PUBLISH;

    bool DUP;
    unsigned int QoS;
    bool Retain;

    std::string topicName;
    uint16_t packetIdentifier; 

    Payload payload;
};

struct PUBLISH_QOS_2 {
    constexpr static PacketType_impl packet_type = PacketType_impl::PUBLISH;
    
    bool DUP;
    unsigned int QoS;
    bool Retain;

    std::string topicName;
    uint16_t packetIdentifier;

    Payload payload;
};



}

#endif