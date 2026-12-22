#include <catch2/catch_test_macros.hpp>

#include <fuse-mqtt/packets/connect.hpp>
#include <fuse-mqtt/packets/publish.hpp>
#include <fuse-mqtt/serialize/write.hpp>
#include <fuse-mqtt/packets/fusion-packets.hpp>

using namespace fusemqtt;
using namespace fusemqtt::packets;

TEST_CASE("FixedHeader Serialization", "Fixed Header") {

    SECTION("FixedHeader CONNECT Serialize") {
        CONNECT connect{"ID", true, 20, {}, {}, {}};
        auto header = FixedHeader{connect};

        unsigned char payload[1024];
        auto buffer = std::span<unsigned char>{payload};
        std::size_t bytes_written = serialize::write(header, buffer);

        REQUIRE(bytes_written == 1);
        REQUIRE((payload[0] >> 4) == static_cast<uint8_t>(PacketType_impl::CONNECT));
        REQUIRE((payload[0] & 0xF) == 0);
    }    
    
    SECTION("FixedHeader Publish QoS 2 Serialize") {
        auto publish = PUBLISH_QOS_2{};
        publish.DUP = 0;
        publish.QoS = QoS_t::QoS2;
        publish.Retain = 0;

        auto header = FixedHeader{publish};

        unsigned char payload[1024];
        auto buffer = std::span<unsigned char>{payload};
        std::size_t bytes_written = serialize::write(header, buffer);

        REQUIRE(bytes_written == 1);
        REQUIRE((payload[0] >> 4) == static_cast<uint8_t>(PacketType_impl::PUBLISH));
        REQUIRE((payload[0] & 0xF) == (2<<1));
    }

    SECTION("FixedHeader Publish QoS 2 Serialize") {
        auto publish = PUBLISH_QOS_2{};
        publish.DUP = 1;
        publish.Retain = 1;

        auto header = FixedHeader{publish};

        unsigned char payload[1024];
        auto buffer = std::span<unsigned char>{payload};
        std::size_t bytes_written = serialize::write(header, buffer);

        REQUIRE(bytes_written == 1);
        REQUIRE((payload[0] >> 4) == static_cast<uint8_t>(PacketType_impl::PUBLISH));
        REQUIRE((payload[0] & 0xF) == ((1<<3) | (2<<1) | 1));
    }


}

