#ifndef FUSE_MQTT_PACKETS_PUBLISH_HPP
#define FUSE_MQTT_PACKETS_PUBLISH_HPP

#include <string>
#include <memory>

#include "../types.hpp"

namespace fusemqtt {

struct PUBLISH_QOS_0 {
    constexpr static PacketType packet_type = PacketType::PUBLISH;

    bool DUP;
    unsigned int QoS;
    bool Retain;

    std::string topicName;
    std::unique_ptr<unsigned char[]> payload;
};

struct PUBLISH_QOS_1 {
    constexpr static PacketType packet_type = PacketType::PUBLISH;

    bool DUP;
    unsigned int QoS;
    bool Retain;

    std::string topicName;
    uint16_t packetIdentifier; 

    std::unique_ptr<unsigned char[]> payload;
};

struct PUBLISH_QOS_2 {
    constexpr static PacketType packet_type = PacketType::PUBLISH;
    
    bool DUP;
    unsigned int QoS;
    bool Retain;

    std::string topicName;
    uint16_t packetIdentifier;

    std::unique_ptr<unsigned char[]> payload;
};



}

#endif