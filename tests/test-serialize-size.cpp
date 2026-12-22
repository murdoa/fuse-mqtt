#include <catch2/catch_test_macros.hpp>
#include <boost/fusion/include/for_each.hpp>

#include <fuse-mqtt/serialize-size.hpp>
#include <fuse-mqtt/packets/fusion-packets.hpp>

#include <span>

using namespace fusemqtt;

TEST_CASE("Serialize sizer Integer", "Serialize sizer") {

    SECTION("uint8_t") {
        const uint8_t i = 121;
        REQUIRE(serialize::size(i) == sizeof(i));
    }

    SECTION("int8_t") {
        const int8_t i = -121;
        REQUIRE(serialize::size(i) == sizeof(i));
    }

    SECTION("uint16_t") {
        const uint16_t i = 0x2364;
        REQUIRE(serialize::size(i) == sizeof(i));
    }

    SECTION("uint16_t") {
        const uint16_t i = 0x2364;
        REQUIRE(serialize::size(i) == sizeof(i));
    }

    SECTION("int16_t") {
        const int16_t i = -5234;
        REQUIRE(serialize::size(i) == sizeof(i));
    }

    SECTION("uint32_t") {
        const uint32_t i = 0x23644376;
        REQUIRE(serialize::size(i) == sizeof(i));
    }

    SECTION("int32_t") {
        const int32_t i = -324232;
        REQUIRE(serialize::size(i) == sizeof(i));
    }

    SECTION("int32_t chained") {
        const int32_t i = -324232;
        REQUIRE(serialize::size(i) == sizeof(i));
    }

}

TEST_CASE("Serialize sizer Enum", "Serialize sizer") {

    SECTION("enum uint8_t") {
        enum class TestEnum : uint8_t { A, B=50, C };
        const auto input = TestEnum::B;
        REQUIRE(serialize::size(input) == sizeof(uint8_t));
    }

    SECTION("enum uint32_t") {
        enum class TestEnum : uint32_t { A, B=300, C };
        const auto input = TestEnum::B;
        REQUIRE(serialize::size(input) == sizeof(uint32_t));
    }

}

#include <fuse-mqtt/better-enums/enum.hpp>

BETTER_ENUM(TestBetterEnum1_uint8_t, uint8_t, A, B, C);
BETTER_ENUM(TestBetterEnum2_uint32_t, uint32_t, A, B, C);

TEST_CASE("Serialize sizer Better Enum", "Serialize sizer") {

    SECTION("enum uint8_t") {

        const auto input = TestBetterEnum1_uint8_t::B;
        REQUIRE(serialize::size(input) == sizeof(uint8_t));
    }

    SECTION("enum uint32_t") {
        const auto input = TestBetterEnum2_uint32_t::C;
        REQUIRE(serialize::size(input) == sizeof(uint32_t));
    }

}

TEST_CASE("Serialize sizer String", "Serialize sizer") {
    SECTION("String 1") {
        const std::string input = "ABCDEF";
        REQUIRE(serialize::size(input) == 8);
    }
}

TEST_CASE("Serialize sizer Union Bitfield", "Serialize sizer") {

    SECTION("Bitfield uint8_t") {
        union {
            struct {
                bool a :1;
                bool b :1;
            } bits;
            uint8_t value;
        } bitfield_test;

        REQUIRE(serialize::size(bitfield_test) == 1);
    }

    SECTION("Bitfield uint32_t") {
        union {
            struct {
                bool a :1;
                bool b :1;
            } bits;
            uint32_t value;
        } bitfield_test;

        REQUIRE(serialize::size(bitfield_test) == 4);
    }
}

TEST_CASE("Serialize sizer std::optional", "Serialize sizer") {

    SECTION("Test integer present") {
        const auto optional = std::make_optional<int>(5);
        REQUIRE(serialize::size(optional) == 4);
    }

    SECTION("Test integer not present") {
        const std::optional<int> optional;
        REQUIRE(serialize::size(optional) == 0);
    }
}

#include <boost/fusion/include/define_struct.hpp>

BOOST_FUSION_DEFINE_STRUCT(
    (test), struct1,
    (std::string, A)
    (int, B)
    (char, C))

TEST_CASE("Fusion Serialize sizer", "Serialize sizer") {

    const auto input = test::struct1{"ABCD", 23423, 'V'};

    std::size_t bytes_written_manual = serialize::size(input.A);
    bytes_written_manual += serialize::size(input.B);
    bytes_written_manual += serialize::size(input.C);

    // Fusion
    std::size_t bytes_written_fusion = serialize::size(input);

    REQUIRE(bytes_written_manual == bytes_written_fusion);
}

