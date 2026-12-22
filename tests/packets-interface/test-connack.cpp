#include <catch2/catch_test_macros.hpp>

#include <fuse-mqtt/packets/simple.hpp>

using namespace fusemqtt;
using namespace fusemqtt::packets;

TEST_CASE("CONNACK_Creation", "CONNACK Packet") {

    SECTION("Creation Simple") {

        const bool session_present = true;
        const auto return_code = +CONNACK_ReturnCode::Accepted;

        const auto connack = CONNACK{session_present, return_code};
        REQUIRE(connack.session_present == session_present);
        REQUIRE(connack.return_code == return_code);
    }

}