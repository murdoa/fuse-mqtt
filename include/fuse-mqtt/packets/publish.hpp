#ifndef FUSE_MQTT_PACKETS_PUBLISH_HPP
#define FUSE_MQTT_PACKETS_PUBLISH_HPP

#include <memory>
#include <span>
#include <string>
#include <string_view>

#include "../types.hpp"

namespace fusemqtt {

struct PUBLISH_QOS_0 {
    constexpr static PacketType_impl packet_type = PacketType_impl::PUBLISH;

    bool DUP;
    unsigned int QoS;
    bool Retain;

    std::string topicName;
    Payload payload;

    PUBLISH_QOS_0 () = default;

    PUBLISH_QOS_0(const std::string_view topicName_, Payload&& payload_)
        : DUP { false }
        , QoS { 0 }
        , Retain { false }
        , topicName { topicName_ }
        , payload { std::move(payload_) } {}
};

struct PUBLISH_QOS_1 {
    constexpr static PacketType_impl packet_type = PacketType_impl::PUBLISH;

    bool DUP;
    unsigned int QoS;
    bool Retain;

    std::string topicName;
    uint16_t packetIdentifier;

    Payload payload;

    PUBLISH_QOS_1 () = default;

    PUBLISH_QOS_1(const std::string_view topicName_, Payload&& payload_, const uint16_t packet_id)
        : DUP { false }
        , QoS { 1 }
        , Retain { false }
        , topicName { topicName_ }
        , packetIdentifier { packet_id }
        , payload { std::move(payload_) } {}
};

struct PUBLISH_QOS_2 {
    constexpr static PacketType_impl packet_type = PacketType_impl::PUBLISH;

    bool DUP;
    unsigned int QoS;
    bool Retain;

    std::string topicName;
    uint16_t packetIdentifier;

    Payload payload;

    PUBLISH_QOS_2 () = default;

    PUBLISH_QOS_2(const std::string_view topicName_, Payload&& payload_, const uint16_t packet_id)
        : DUP { false }
        , QoS { 2 }
        , Retain { false }
        , topicName { topicName_ }
        , packetIdentifier { packet_id }
        , payload { std::move(payload_) } {}
};

}

#endif