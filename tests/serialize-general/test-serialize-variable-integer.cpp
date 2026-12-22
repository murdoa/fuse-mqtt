#include <catch2/catch_test_macros.hpp>

#include <fmt/format.h>
#include <fuse-mqtt/types.hpp>
#include <fuse-mqtt/serialize/write.hpp>

using namespace fusemqtt;

TEST_CASE("VariableByteInteger encoding", "VariableByteInteger") {

	const auto test_varint = [](unsigned int x, unsigned int reqlen, unsigned char req1, unsigned char req2, unsigned char req3, unsigned char req4) {
		auto varInt = VariableByteInteger{x};

		unsigned char buffer[4] = {0,0,0,0};
		auto span = std::span<unsigned char>{buffer};
		unsigned long len = serialize::write(varInt, span);

		SECTION(fmt::format("Encode {}", x)) {
			REQUIRE(len == reqlen);
			REQUIRE(buffer[0] == req1);
			REQUIRE(buffer[1] == req2);
			REQUIRE(buffer[2] == req3);
			REQUIRE(buffer[3] == req4);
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

