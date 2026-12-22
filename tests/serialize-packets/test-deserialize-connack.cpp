#include <catch2/catch_test_macros.hpp>

#include <fmt/format.h>
#include <fuse-mqtt/serialize/read.hpp>
#include <fuse-mqtt/packets/simple.hpp>
#include <fuse-mqtt/packets/fusion-packets.hpp>

using namespace fusemqtt;
using namespace fusemqtt::packets;

TEST_CASE("CONNACK deserialization", "CONNACK") {

	SECTION("Decode (session_present,ServerUnavailable)") {
		unsigned char buffer[4] = { 0x1, 0x3};
		auto span = std::span<unsigned char>{buffer};

        auto connack = CONNACK{};
		bool success = serialize::read(connack, span);

        REQUIRE(success);
        REQUIRE(connack.session_present == true);
        REQUIRE(connack.return_code == +CONNACK_ReturnCode::ServerUnavailable);
	};

}

