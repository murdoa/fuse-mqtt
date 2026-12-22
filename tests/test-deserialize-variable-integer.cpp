#include <catch2/catch_test_macros.hpp>

#include <fmt/format.h>
#include <fuse-mqtt/types.hpp>
#include <fuse-mqtt/serialize-read.hpp>

using namespace fusemqtt;

TEST_CASE("VariableByteInteger decoding", "VariableByteInteger") {

	const auto test_varint = [](unsigned int require, unsigned int reqlen, unsigned char val1, unsigned char val2, unsigned char val3, unsigned char val4) {
		VariableByteInteger varInt; 

		unsigned char buffer[4] = {val1, val2, val3, val4};
		auto span = std::span<unsigned char>{buffer};
		bool success = serialize::read(varInt, span);

		SECTION(fmt::format("Decode {:#X},{:#X},{:#X},{:#X}", val1, val2, val3, val4)) {
			REQUIRE(success);
			REQUIRE(varInt.value == require);
		}
	};

	test_varint(0, 			1, 0x00, 0x00, 0x00, 0x00);
	test_varint(1, 			1, 0x01, 0x00, 0x00, 0x00);
	test_varint(127, 		1, 0x7F, 0x00, 0x00, 0x00);
	test_varint(128, 		2, 0x80, 0x01, 0x00, 0x00);
	test_varint(256, 		2, 0x80, 0x02, 0x00, 0x00);
	test_varint(16383, 		2, 0xFF, 0x7F, 0x00, 0x00);
	test_varint(16384, 		3, 0x80, 0x80, 0x01, 0x00);
	test_varint(2097151, 	3, 0xFF, 0xFF, 0x7F, 0x00);
	test_varint(2097152, 	4, 0x80, 0x80, 0x80, 0x01);
	test_varint(268435455, 	4, 0xFF, 0xFF, 0xFF, 0x7F);
}

