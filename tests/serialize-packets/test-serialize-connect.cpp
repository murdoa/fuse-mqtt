#include <catch2/catch_test_macros.hpp>

#include <fuse-mqtt/packets/connect.hpp>
#include <fuse-mqtt/serialize/write.hpp>
#include <fuse-mqtt/packets/fusion-packets.hpp>

using namespace fusemqtt;
using namespace fusemqtt::packets;

TEST_CASE("CONNECT_Serialization", "CONNECT Packet") {
    SECTION("CONNECT Basic Serialize") {
        const std::string client_id = "ClientID";
        const bool clean_session = true;
        const uint16_t keepAlive = 10;

        CONNECT connect{client_id, clean_session, keepAlive, {}, {}, {}};

        unsigned char payload[1024];
        auto buffer = std::span<unsigned char>{payload};
        std::size_t bytes_written = serialize::write(connect, buffer);

        // Packet Size
        REQUIRE(bytes_written == (client_id.length() + 2) + 10);
        // Protocol
        REQUIRE(payload[0] == 0);
        REQUIRE(payload[1] == 4);
        REQUIRE(std::string_view{reinterpret_cast<char*>(&payload[2]), 4} == "MQTT");
        // Protocol Version
        REQUIRE(payload[6] == 4);
        // Connect flags (clean_session)
        REQUIRE(payload[7] == 2);
        // Keep alive
        REQUIRE(payload[8] == 0);
        REQUIRE(payload[9] == 10);
        // Client ID
        REQUIRE(payload[10] == 0);
        REQUIRE(payload[11] == 8);
        REQUIRE(std::string_view{reinterpret_cast<char*>(&payload[12]), 8} == "ClientID");
    }

    SECTION("CONNECT Will Serialize") {
        const std::string client_id = "ClientID";
        const bool clean_session = true;
        const uint16_t keepAlive = 10;

        auto will = CONNECT::Will{2, "TOPIC", "MESSAGE", true};

        CONNECT connect{client_id, clean_session, keepAlive, will, {}, {}};

        unsigned char payload[1024];
        auto buffer = std::span<unsigned char>{payload};
        std::size_t bytes_written = serialize::write(connect, buffer);

        // Packet Size
        REQUIRE(bytes_written == (client_id.length() + 2) + 10 + 7 + 9);
        // Protocol
        REQUIRE(payload[0] == 0);
        REQUIRE(payload[1] == 4);
        REQUIRE(std::string_view{reinterpret_cast<char*>(&payload[2]), 4} == "MQTT");
        // Protocol Version
        REQUIRE(payload[6] == 4);
        // Connect flags (will, retain, will qos 2, clean_session)
        REQUIRE(payload[7] == ( (1<<5) | (2<<3) | (1<<2) | (1<<1)));
        // Keep alive
        REQUIRE(payload[8] == 0);
        REQUIRE(payload[9] == 10);
        // Client ID
        REQUIRE(payload[10] == 0);
        REQUIRE(payload[11] == 8);
        REQUIRE(std::string_view{reinterpret_cast<char*>(&payload[12]), 8} == "ClientID");
        // Will Topic
        REQUIRE(payload[20] == 0);
        REQUIRE(payload[21] == 5);
        REQUIRE(std::string_view{reinterpret_cast<char*>(&payload[22]), 5} == "TOPIC");
        // Will Message
        REQUIRE(payload[27] == 0);
        REQUIRE(payload[28] == 7);
        REQUIRE(std::string_view{reinterpret_cast<char*>(&payload[29]), 7} == "MESSAGE");

    }

}

