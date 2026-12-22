#ifndef FUSE_MQTT_PACKETS_CONNECT_HPP
#define FUSE_MQTT_PACKETS_CONNECT_HPP

#include <string>
#include <optional>

#include "../types.hpp"

namespace fusemqtt {


struct CONNECT {
    constexpr static PacketType_impl packet_type = PacketType_impl::CONNECT;

    union ConnectFlags
    {
        struct {
            uint8_t reserved :1; 
            uint8_t clean_session :1;
            uint8_t will_flag :1;
            uint8_t will_qos :2;
            uint8_t will_retain :1;
            uint8_t password :1;
            uint8_t username :1;
        } bits;
        uint8_t value;
    };

    // bytes 0-6
    const std::string protocol_name = "MQTT";
    // byte 7
    const uint8_t protocol_version = 4;
    // byte 8
    ConnectFlags flags;
    // bytes 9-10
    const uint16_t keep_alive; // seconds

    // Payload 
    const std::string client_id; // 1-23 characters

    struct Will {
        const uint8_t QOS;
        const std::string topic;
        const std::string message;
        const bool retain;

        Will(const uint8_t QOS_, const std::string topic_, const std::string message_, const bool retain_) : 
            QOS{QOS_},
            topic{topic_},
            message{message_},
            retain{retain_} {}
    };

    const std::optional<Will> will; 
    const std::optional<std::string> username; 
    const std::optional<std::string> password; 

    CONNECT(const std::string client_id_, const bool clean_session_, const uint16_t keepAlive_, const std::optional<Will> will_, 
            const std::optional<std::string> username_, const std::optional<std::string> password_);
};



}

#endif