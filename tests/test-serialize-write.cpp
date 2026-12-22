#include <catch2/catch_test_macros.hpp>
#include <boost/fusion/include/for_each.hpp>

#include <fuse-mqtt/serialize-write.hpp>
#include <fuse-mqtt/packets/fusion-packets.hpp>

#include <span>

using namespace fusemqtt;

TEST_CASE("Serialize Integer", "Serialize") {

    SECTION("uint8_t") {
        const uint8_t i = 121;
        unsigned char payload[1024] = {0};

        auto buffer = std::span<unsigned char>{payload};
        std::size_t bytes_written = serialize::write(i, buffer);

        REQUIRE(bytes_written == sizeof(i));
        REQUIRE(payload[0] == i);
    }

    SECTION("int8_t") {
        const int8_t i = -121;
        unsigned char payload[1024] = {0};

        auto buffer = std::span<unsigned char>{payload};
        std::size_t bytes_written = serialize::write(i, buffer);

        REQUIRE(bytes_written == sizeof(i));
        REQUIRE(static_cast<int8_t>(payload[0]) == i);
    }

    SECTION("uint16_t") {
        const uint16_t i = 0x2364;
        unsigned char payload[1024] = {0, 0};

        auto buffer = std::span<unsigned char>{payload};
        std::size_t bytes_written = serialize::write(i, buffer);

        REQUIRE(bytes_written == sizeof(i));
        REQUIRE(payload[0] == 0x23);
        REQUIRE(payload[1] == 0x64);
    }

    SECTION("uint16_t") {
        const uint16_t i = 0x2364;
        unsigned char payload[1024] = {0, 0};

        auto buffer = std::span<unsigned char>{payload};
        std::size_t bytes_written = serialize::write(i, buffer);

        REQUIRE(bytes_written == sizeof(i));
        REQUIRE(payload[0] == 0x23);
        REQUIRE(payload[1] == 0x64);
    }
    SECTION("int16_t") {
        const int16_t i = -5234;
        unsigned char payload[1024] = {0, 0};

        auto buffer = std::span<unsigned char>{payload};
        std::size_t bytes_written = serialize::write(i, buffer);

        REQUIRE(bytes_written == sizeof(i));
        REQUIRE(payload[0] == 0xEB);
        REQUIRE(payload[1] == 0x8E);
    }

    SECTION("uint32_t") {
        const uint32_t i = 0x23644376;
        unsigned char payload[1024] = {0, 0};

        auto buffer = std::span<unsigned char>{payload};
        std::size_t bytes_written = serialize::write(i, buffer);

        REQUIRE(bytes_written == sizeof(i));
        REQUIRE(payload[3] == 0x76);
        REQUIRE(payload[2] == 0x43);
        REQUIRE(payload[1] == 0x64);
        REQUIRE(payload[0] == 0x23);
    }

    SECTION("int32_t") {
        const int32_t i = -324232;
        unsigned char payload[1024] = {0, 0};

        auto buffer = std::span<unsigned char>{payload};
        std::size_t bytes_written = serialize::write(i, buffer);

        REQUIRE(bytes_written == sizeof(i));
        REQUIRE(payload[3] == 0x78);
        REQUIRE(payload[2] == 0x0D);
        REQUIRE(payload[1] == 0xFB);
        REQUIRE(payload[0] == 0xFF);
    }

    SECTION("int32_t chained") {
        const int32_t i = -324232;
        unsigned char payload[1024] = {0, 0};

        auto buffer = std::span<unsigned char>{payload};
        std::size_t bytes_written = serialize::write(i, buffer);
        bytes_written += serialize::write(i, buffer);

        REQUIRE(bytes_written == sizeof(i) * 2);
        REQUIRE(payload[3] == 0x78);
        REQUIRE(payload[2] == 0x0D);
        REQUIRE(payload[1] == 0xFB);
        REQUIRE(payload[0] == 0xFF);
        REQUIRE(payload[7] == 0x78);
        REQUIRE(payload[6] == 0x0D);
        REQUIRE(payload[5] == 0xFB);
        REQUIRE(payload[4] == 0xFF);
    }

}

TEST_CASE("Serialize Enum", "Serialize") {

    SECTION("enum uint8_t") {
        enum class TestEnum : uint8_t { A, B=50, C };
        const auto input = TestEnum::B;

        unsigned char payload[1024] = {0, 0};
        auto buffer = std::span<unsigned char>{payload};
        std::size_t bytes_written = serialize::write(input, buffer);

        REQUIRE(bytes_written == sizeof(uint8_t));
        REQUIRE(payload[0] == 50);
    }

    SECTION("enum uint32_t") {
        enum class TestEnum : uint32_t { A, B=300, C };
        const auto input = TestEnum::B;

        unsigned char payload[1024] = {0, 0};
        auto buffer = std::span<unsigned char>{payload};
        std::size_t bytes_written = serialize::write(input, buffer);

        REQUIRE(bytes_written == sizeof(uint32_t));
        REQUIRE(payload[0] == 0);
        REQUIRE(payload[1] == 0);
        REQUIRE(payload[2] == 0x1);
        REQUIRE(payload[3] == 0x2C);
    }

}

#include <fuse-mqtt/better-enums/enum.hpp>

BETTER_ENUM(TestBetterEnum1_uint8_t, uint8_t, A, B, C);
BETTER_ENUM(TestBetterEnum2_uint32_t, uint32_t, A, B, C);

TEST_CASE("Serialize Better Enum", "Serialize") {

    SECTION("enum uint8_t") {

        const auto input = TestBetterEnum1_uint8_t::B;

        unsigned char payload[1024] = {0, 0};
        auto buffer = std::span<unsigned char>{payload};
        std::size_t bytes_written = serialize::write(input, buffer);

        REQUIRE(bytes_written == sizeof(uint8_t));
        REQUIRE(payload[0] == 1);
    }

    SECTION("enum uint32_t") {
        const auto input = TestBetterEnum2_uint32_t::C;

        unsigned char payload[1024] = {0, 0};
        auto buffer = std::span<unsigned char>{payload};
        std::size_t bytes_written = serialize::write(input, buffer);

        REQUIRE(bytes_written == sizeof(uint32_t));
        REQUIRE(payload[0] == 0);
        REQUIRE(payload[1] == 0);
        REQUIRE(payload[2] == 0);
        REQUIRE(payload[3] == 2);
    }

}

TEST_CASE("Serialize String", "Serialize") {

    SECTION("String 1") {
        const std::string str = "ABCDEF";

        unsigned char payload[1024];
        auto buffer = std::span<unsigned char>{payload};
        std::size_t bytes_written = serialize::write(str, buffer);

        REQUIRE(bytes_written == 8);
        REQUIRE(payload[0] == 0x00);
        REQUIRE(payload[1] == 0x06);
        REQUIRE(payload[2] == 'A');
        REQUIRE(payload[3] == 'B');
        REQUIRE(payload[4] == 'C');
        REQUIRE(payload[5] == 'D');
        REQUIRE(payload[6] == 'E');
        REQUIRE(payload[7] == 'F');
        REQUIRE(buffer.size() == sizeof(payload) - bytes_written);
    }

    SECTION("String 1 chained") {
        const std::string str = "ABCDEF";

        unsigned char payload[1024];
        auto buffer = std::span<unsigned char>{payload};
        std::size_t bytes_written = serialize::write(str, buffer);
        bytes_written += serialize::write(str, buffer);

        REQUIRE(bytes_written == 16);
        REQUIRE(payload[0] == 0x00);
        REQUIRE(payload[1] == 0x06);
        REQUIRE(payload[2] == 'A');
        REQUIRE(payload[3] == 'B');
        REQUIRE(payload[4] == 'C');
        REQUIRE(payload[5] == 'D');
        REQUIRE(payload[6] == 'E');
        REQUIRE(payload[7] == 'F');

        REQUIRE(payload[8] == 0x00);
        REQUIRE(payload[9] == 0x06);
        REQUIRE(payload[10] == 'A');
        REQUIRE(payload[11] == 'B');
        REQUIRE(payload[12] == 'C');
        REQUIRE(payload[13] == 'D');
        REQUIRE(payload[14] == 'E');
        REQUIRE(payload[15] == 'F');

        REQUIRE(buffer.size() == sizeof(payload) - bytes_written);
    }

}

TEST_CASE("Serialize Union Bitfield", "Serialize") {

    SECTION("Bitfield uint8_t") {
        union {
            struct {
                bool a :1;
                bool b :1;
            } bits;
            uint8_t value;
        } bitfield_test;

        bitfield_test.value = 5;

        unsigned char payload[1024];
        auto buffer = std::span<unsigned char>{payload};
        std::size_t bytes_written = serialize::write(bitfield_test, buffer);

        REQUIRE(bytes_written == 1);
        REQUIRE(payload[0] == 5);
    }

    SECTION("Bitfield uint32_t") {
        union {
            struct {
                bool a :1;
                bool b :1;
            } bits;
            uint32_t value;
        } bitfield_test;

        bitfield_test.value = 5;

        unsigned char payload[1024];
        auto buffer = std::span<unsigned char>{payload};
        std::size_t bytes_written = serialize::write(bitfield_test, buffer);

        REQUIRE(bytes_written == 4);
        REQUIRE(payload[0] == 0);
        REQUIRE(payload[1] == 0);
        REQUIRE(payload[2] == 0);
        REQUIRE(payload[3] == 5);
    }

    SECTION("Bitfield uint32_t chained") {
        union {
            struct {
                bool a :1;
                bool b :1;
            } bits;
            uint32_t value;
        } bitfield_test;

        bitfield_test.value = 5;

        unsigned char payload[1024];
        auto buffer = std::span<unsigned char>{payload};
        std::size_t bytes_written = serialize::write(bitfield_test, buffer);
        bytes_written += serialize::write(bitfield_test, buffer);

        REQUIRE(bytes_written == 8);
        REQUIRE(payload[0] == 0);
        REQUIRE(payload[1] == 0);
        REQUIRE(payload[2] == 0);
        REQUIRE(payload[3] == 5);
        REQUIRE(payload[4] == 0);
        REQUIRE(payload[5] == 0);
        REQUIRE(payload[6] == 0);
        REQUIRE(payload[7] == 5);
    }

}

TEST_CASE("Serialize std::optional", "Serialize") {

    SECTION("Test integer present") {
        const auto optional = std::make_optional<int>(5);

        unsigned char payload[1024];
        auto buffer = std::span<unsigned char>{payload};
        std::size_t bytes_written = serialize::write(optional, buffer);

        REQUIRE(bytes_written == 4);
        REQUIRE(payload[0] == 0);
        REQUIRE(payload[1] == 0);
        REQUIRE(payload[2] == 0);
        REQUIRE(payload[3] == 5);
    }

    SECTION("Test integer not present") {
        const std::optional<int> optional;

        unsigned char payload[1024];
        auto buffer = std::span<unsigned char>{payload};
        std::size_t bytes_written = serialize::write(optional, buffer);

        REQUIRE(bytes_written == 0);
        REQUIRE(buffer.size() == sizeof(payload));
    }

    SECTION("Test integer present chained") {
        const auto optional = std::make_optional<int>(5);

        unsigned char payload[1024];
        auto buffer = std::span<unsigned char>{payload};
        std::size_t bytes_written = serialize::write(optional, buffer);
        bytes_written += serialize::write(optional, buffer);

        REQUIRE(bytes_written == 8);
        REQUIRE(payload[0] == 0);
        REQUIRE(payload[1] == 0);
        REQUIRE(payload[2] == 0);
        REQUIRE(payload[3] == 5);
        REQUIRE(payload[4] == 0);
        REQUIRE(payload[5] == 0);
        REQUIRE(payload[6] == 0);
        REQUIRE(payload[7] == 5);
    }
}

#include <boost/fusion/include/define_struct.hpp>

BOOST_FUSION_DEFINE_STRUCT(
    (test), struct1,
    (std::string, A)
    (int, B)
    (char, C))

TEST_CASE("Fusion Serialize", "Serialize") {

    const auto input = test::struct1{"ABCD", 23423, 'V'};

    // Manual
    unsigned char payload_manual[1024];
    auto buffer_manual = std::span<unsigned char>{payload_manual};

    std::size_t bytes_written_manual = serialize::write(input.A, buffer_manual);
    bytes_written_manual += serialize::write(input.B, buffer_manual);
    bytes_written_manual += serialize::write(input.C, buffer_manual);

    // Fusion
    unsigned char payload_fusion[1024];
    auto buffer_fusion = std::span<unsigned char>{payload_fusion};
    std::size_t bytes_written_fusion = serialize::write(input, buffer_fusion);

    REQUIRE(bytes_written_manual == bytes_written_fusion);
    for(unsigned int i = 0; i < bytes_written_manual; i += 1) {
        REQUIRE(payload_manual[i] == payload_fusion[i]);
    }
}

TEST_CASE("span serialize", "Serialize") {
    unsigned char data[] = { 1, 2, 3, 4 };
    auto input = std::span<unsigned char>{data};

    // Manual
    unsigned char payload[1024];
    auto buffer = std::span<unsigned char>{payload};
    std::size_t bytes_written = serialize::write(input, buffer);

    REQUIRE(bytes_written == 6);
    REQUIRE(payload[0] == 0);
    REQUIRE(payload[1] == 4);
    REQUIRE(payload[2] == 1);
    REQUIRE(payload[3] == 2);
    REQUIRE(payload[4] == 3);
    REQUIRE(payload[5] == 4);
}

TEST_CASE("Payload serialize", "Serialize") {

    Payload input{4};
    input.span[0] = 1;
    input.span[1] = 2;
    input.span[2] = 3;
    input.span[3] = 4;

    // Manual
    unsigned char payload[1024];
    auto buffer = std::span<unsigned char>{payload};
    std::size_t bytes_written = serialize::write(input, buffer);

    REQUIRE(bytes_written == 6);
    REQUIRE(payload[0] == 0);
    REQUIRE(payload[1] == 4);
    REQUIRE(payload[2] == 1);
    REQUIRE(payload[3] == 2);
    REQUIRE(payload[4] == 3);
    REQUIRE(payload[5] == 4);
}