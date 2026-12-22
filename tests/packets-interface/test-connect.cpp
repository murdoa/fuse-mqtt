#include <catch2/catch_test_macros.hpp>

#include <fuse-mqtt/packets/connect.hpp>

using namespace fusemqtt;
using namespace fusemqtt::packets;

TEST_CASE("CONNECT_Creation", "CONNECT Packet") {

    SECTION("Creation Simple") {
        const std::string client_id = "ClientID";
        const bool clean_session = true;
        const uint16_t keepAlive = 10;

        CONNECT connect{client_id, clean_session, keepAlive, {}, {}, {}};

        REQUIRE(connect.client_id == client_id);
        REQUIRE(connect.keep_alive == keepAlive);
        REQUIRE(connect.flags.bits.clean_session == clean_session);
        REQUIRE(connect.flags.bits.will_flag == false);
        REQUIRE(connect.flags.bits.will_qos == 0);
        REQUIRE(connect.flags.bits.will_retain == 0);
        REQUIRE(connect.flags.bits.username == false);
        REQUIRE(connect.flags.bits.password == false);
    }

    SECTION("Creation Will") {

        const uint8_t QOS = 2;
        const std::string topic = "/topic/";
        const std::string message = "will";
        const bool retain = false; 
        const auto will = CONNECT::Will { QOS, topic, message, retain};

        REQUIRE(will.QOS == QOS);
        REQUIRE(will.topic == topic);
        REQUIRE(will.message == message);
        REQUIRE(will.retain == retain);

        const std::string client_id = "ClientID";
        const bool clean_session = true;
        const uint16_t keepAlive = 10;
        CONNECT connect{client_id, clean_session, keepAlive, will, {}, {}};

        REQUIRE(connect.client_id == client_id);
        REQUIRE(connect.keep_alive == keepAlive);
        REQUIRE(connect.flags.bits.clean_session == clean_session);
        REQUIRE(connect.flags.bits.will_flag == true);
        REQUIRE(connect.flags.bits.will_qos == QOS);
        REQUIRE(connect.flags.bits.will_retain == retain);
        REQUIRE(connect.flags.bits.username == false);
        REQUIRE(connect.flags.bits.password == false);
        REQUIRE(connect.will.has_value() == true);
        REQUIRE(connect.will.value().topic == topic);
        REQUIRE(connect.will.value().message == message);
    }

    SECTION("Creation Username") {

        const std::string username = "username";

        const std::string client_id = "ClientID";
        const bool clean_session = true;
        const uint16_t keepAlive = 10;
        CONNECT connect{client_id, clean_session, keepAlive, {}, username, {}};

        REQUIRE(connect.client_id == client_id);
        REQUIRE(connect.keep_alive == keepAlive);
        REQUIRE(connect.flags.bits.clean_session == clean_session);
        REQUIRE(connect.flags.bits.will_flag == false);
        REQUIRE(connect.flags.bits.will_qos == 0);
        REQUIRE(connect.flags.bits.will_retain == 0);
        REQUIRE(connect.flags.bits.username == true);
        REQUIRE(connect.flags.bits.password == false);
        REQUIRE(connect.username.has_value() == true);
        REQUIRE(connect.username.value() == username);
    }

    SECTION("Creation Password") {

        const std::string password = "password";

        const std::string client_id = "ClientID";
        const bool clean_session = true;
        const uint16_t keepAlive = 10;
        CONNECT connect{client_id, clean_session, keepAlive, {}, {}, password};

        REQUIRE(connect.client_id == client_id);
        REQUIRE(connect.keep_alive == keepAlive);
        REQUIRE(connect.flags.bits.clean_session == clean_session);
        REQUIRE(connect.flags.bits.will_flag == false);
        REQUIRE(connect.flags.bits.will_qos == 0);
        REQUIRE(connect.flags.bits.will_retain == 0);
        REQUIRE(connect.flags.bits.username == false);
        REQUIRE(connect.flags.bits.password == true);
        REQUIRE(connect.password.has_value() == true);
        REQUIRE(connect.password.value() == password);
    }

}

