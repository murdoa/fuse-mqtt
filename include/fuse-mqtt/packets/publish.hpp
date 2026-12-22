#ifndef FUSE_MQTT_PACKETS_PUBLISH_HPP
#define FUSE_MQTT_PACKETS_PUBLISH_HPP

#include <memory>
#include <span>
#include <string>
#include <string_view>

#include "../types.hpp"

namespace fusemqtt {

namespace packets {
struct PUBLISH_BASE {
    constexpr static PacketType_impl packet_type = PacketType_impl::PUBLISH;

    bool DUP;
    QoS_t QoS = QoS_t::Error;
    bool Retain;

    std::string topicName;
    uint16_t packetIdentifier;

    Payload payload;

    PUBLISH_BASE(const QoS_t QoS_) : QoS { QoS_ } {

    }

    PUBLISH_BASE(const bool DUP_, const QoS_t QoS_, const bool Retain_, const std::string_view topicName_,
        const uint16_t packetIdentifier_, Payload&& payload_)
        : DUP { DUP_ }
        , QoS { QoS_ }
        , Retain { Retain_ }
        , topicName { topicName_ }
        , packetIdentifier { packetIdentifier_ }
        , payload { std::move(payload_) } {
    }
};

struct PUBLISH_QOS_0 : public PUBLISH_BASE {
    PUBLISH_QOS_0() : PUBLISH_BASE(QoS_t::QoS0) {};
    PUBLISH_QOS_0(const std::string_view topicName_, Payload&& payload_)
        : PUBLISH_BASE { false, QoS_t::QoS0, false, topicName_, 0u, std::move(payload_) } {
    }
};

struct PUBLISH_QOS_1 : public PUBLISH_BASE {
    PUBLISH_QOS_1() : PUBLISH_BASE(QoS_t::QoS1) {};
    PUBLISH_QOS_1(const std::string_view topicName_, Payload&& payload_, const uint16_t packet_id)
        : PUBLISH_BASE { false, QoS_t::QoS1, false, topicName_, packet_id, std::move(payload_) } {
    }
};

struct PUBLISH_QOS_2 : public PUBLISH_BASE {
    PUBLISH_QOS_2() : PUBLISH_BASE(QoS_t::QoS2) {};
    PUBLISH_QOS_2(const std::string_view topicName_, Payload&& payload_, const uint16_t packet_id)
        : PUBLISH_BASE { false, QoS_t::QoS2, false, topicName_, packet_id, std::move(payload_) } {
    }
};

}

}

#endif