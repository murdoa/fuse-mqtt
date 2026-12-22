#include <catch2/catch_test_macros.hpp>

#include <array>
#include <vector>

#include <fuse-mqtt/core/codec.hpp>

using namespace fusemqtt;
using bytes = std::vector<std::uint8_t>;

static std::span<const std::uint8_t> as_span(std::string_view s) {
    return { reinterpret_cast<const std::uint8_t*>(s.data()), s.size() };
}

TEST_CASE("varint encoding matches the spec examples", "[codec]") {
    struct Case { std::uint32_t v; bytes enc; };
    const Case cases[] = {
        { 0, { 0x00 } }, { 127, { 0x7F } }, { 128, { 0x80, 0x01 } }, { 16'383, { 0xFF, 0x7F } },
        { 16'384, { 0x80, 0x80, 0x01 } }, { 2'097'151, { 0xFF, 0xFF, 0x7F } },
        { 2'097'152, { 0x80, 0x80, 0x80, 0x01 } }, { 268'435'455, { 0xFF, 0xFF, 0xFF, 0x7F } },
    };
    for (const auto& c : cases) {
        std::array<std::uint8_t, 4> out {};
        const auto n = codec::write_varint(out.data(), c.v);
        REQUIRE(n == c.enc.size());
        REQUIRE(codec::varint_size(c.v) == c.enc.size());
        REQUIRE(bytes(out.begin(), out.begin() + static_cast<long>(n)) == c.enc);
    }
}

TEST_CASE("parse_header", "[codec]") {
    codec::Header h {};
    SECTION("needs at least two bytes") {
        const bytes b { 0x30 };
        REQUIRE(codec::parse_header(b, h) == codec::ParseStatus::NeedMore);
    }
    SECTION("needs the whole varint") {
        const bytes b { 0x30, 0x80 };
        REQUIRE(codec::parse_header(b, h) == codec::ParseStatus::NeedMore);
    }
    SECTION("multi-byte remaining length") {
        const bytes b { 0x32, 0x80, 0x01 };
        REQUIRE(codec::parse_header(b, h) == codec::ParseStatus::Ok);
        REQUIRE(h.type == codec::PacketType::PUBLISH);
        REQUIRE(h.flags == 0x2);
        REQUIRE(h.remaining_length == 128);
        REQUIRE(h.header_length == 3);
    }
    SECTION("five-byte varint is malformed") {
        const bytes b { 0x30, 0x80, 0x80, 0x80, 0x80, 0x01 };
        REQUIRE(codec::parse_header(b, h) == codec::ParseStatus::Malformed);
    }
    SECTION("type 0 is reserved; type 15 is AUTH (MQTT 5), left to the client to reject in 3.1.1") {
        REQUIRE(codec::parse_header(bytes { 0x00, 0x00 }, h) == codec::ParseStatus::Malformed);
        REQUIRE(codec::parse_header(bytes { 0xF0, 0x00 }, h) == codec::ParseStatus::Ok);
        REQUIRE(h.type == codec::PacketType::AUTH);
    }
}

TEST_CASE("PUBLISH round trip", "[codec]") {
    std::array<std::uint8_t, 64> buf {};
    SECTION("QoS 0") {
        const auto n = codec::encode_publish(buf, "a/b", as_span("hello"), 0, true, false, 0);
        REQUIRE(n == codec::publish_size(3, 5, 0));
        REQUIRE(bytes(buf.begin(), buf.begin() + static_cast<long>(n)) == bytes { 0x31, 10, 0, 3, 'a', '/', 'b', 'h', 'e', 'l', 'l', 'o' });
        codec::Header h {};
        REQUIRE(codec::parse_header({ buf.data(), n }, h) == codec::ParseStatus::Ok);
        const auto p = codec::decode_publish(h.flags, { buf.data() + h.header_length, h.remaining_length });
        REQUIRE(p);
        REQUIRE(p->topic == "a/b");
        REQUIRE(p->qos == 0);
        REQUIRE(p->retain);
        REQUIRE(p->packet_id == 0);
        REQUIRE(std::string_view(reinterpret_cast<const char*>(p->payload.data()), p->payload.size()) == "hello");
    }
    SECTION("QoS 1 with DUP") {
        const auto n = codec::encode_publish(buf, "t", as_span("x"), 1, false, true, 0x1234);
        REQUIRE(bytes(buf.begin(), buf.begin() + static_cast<long>(n)) == bytes { 0x3A, 6, 0, 1, 't', 0x12, 0x34, 'x' });
        codec::Header h {};
        REQUIRE(codec::parse_header({ buf.data(), n }, h) == codec::ParseStatus::Ok);
        const auto p = codec::decode_publish(h.flags, { buf.data() + h.header_length, h.remaining_length });
        REQUIRE(p);
        REQUIRE(p->dup);
        REQUIRE(p->qos == 1);
        REQUIRE(p->packet_id == 0x1234);
    }
    SECTION("does not overflow the output") {
        std::array<std::uint8_t, 8> small {};
        REQUIRE(codec::encode_publish(small, "topic", as_span("payload"), 0, false, false, 0) == 0);
    }
    SECTION("empty payload") {
        const auto n = codec::encode_publish(buf, "t", {}, 0, false, false, 0);
        REQUIRE(n == 5);
    }
}

TEST_CASE("decode_publish rejects malformed bodies", "[codec]") {
    REQUIRE_FALSE(codec::decode_publish(0x0, bytes { 0x00 }));
    REQUIRE_FALSE(codec::decode_publish(0x0, bytes { 0x00, 0x05, 'a' }));     // topic past end
    REQUIRE_FALSE(codec::decode_publish(0x0, bytes { 0x00, 0x00 }));          // empty topic
    REQUIRE_FALSE(codec::decode_publish(0x2, bytes { 0x00, 0x01, 'a', 0x00 })); // missing packet id byte
    REQUIRE_FALSE(codec::decode_publish(0x2, bytes { 0x00, 0x01, 'a', 0x00, 0x00 })); // packet id 0
    REQUIRE_FALSE(codec::decode_publish(0x6, bytes { 0x00, 0x01, 'a' }));     // QoS 3
    // Topic names from the broker must not contain wildcards or NUL (found by fuzzing).
    REQUIRE_FALSE(codec::decode_publish(0x0, bytes { 0x00, 0x03, 'a', 0x00, 'b' }));
    REQUIRE_FALSE(codec::decode_publish(0x0, bytes { 0x00, 0x03, 'a', '/', '+' }));
    REQUIRE_FALSE(codec::decode_publish(0x0, bytes { 0x00, 0x01, '#' }));
    REQUIRE(codec::decode_publish(0x0, bytes { 0x00, 0x03, '$', '/', 'a' }));
}

TEST_CASE("control packets", "[codec]") {
    std::array<std::uint8_t, 8> b {};
    REQUIRE(codec::encode_puback(b, 0xABCD) == 4);
    REQUIRE(bytes(b.begin(), b.begin() + 4) == bytes { 0x40, 0x02, 0xAB, 0xCD });
    REQUIRE(codec::encode_pingreq(b) == 2);
    REQUIRE(bytes(b.begin(), b.begin() + 2) == bytes { 0xC0, 0x00 });
    REQUIRE(codec::encode_disconnect(b) == 2);
    REQUIRE(bytes(b.begin(), b.begin() + 2) == bytes { 0xE0, 0x00 });
}

TEST_CASE("SUBSCRIBE and UNSUBSCRIBE", "[codec]") {
    std::array<std::uint8_t, 32> b {};
    auto n = codec::encode_subscribe(b, 7, "a/+", 1);
    REQUIRE(n == codec::subscribe_size(3));
    REQUIRE(bytes(b.begin(), b.begin() + static_cast<long>(n)) == bytes { 0x82, 8, 0, 7, 0, 3, 'a', '/', '+', 1 });
    n = codec::encode_unsubscribe(b, 8, "a/#");
    REQUIRE(bytes(b.begin(), b.begin() + static_cast<long>(n)) == bytes { 0xA2, 7, 0, 8, 0, 3, 'a', '/', '#' });
}

TEST_CASE("CONNECT", "[codec]") {
    std::array<std::uint8_t, 128> b {};
    SECTION("minimal") {
        codec::ConnectFields c;
        c.client_id = "id";
        c.keep_alive = 60;
        c.clean_session = true;
        const auto n = codec::encode_connect(b, c);
        REQUIRE(bytes(b.begin(), b.begin() + static_cast<long>(n))
            == bytes { 0x10, 14, 0, 4, 'M', 'Q', 'T', 'T', 4, 0x02, 0, 60, 0, 2, 'i', 'd' });
    }
    SECTION("will, user name and password") {
        codec::ConnectFields c;
        c.client_id = "c";
        c.keep_alive = 10;
        c.clean_session = false;
        c.will = codec::Will { "w", as_span("bye"), 1, true };
        c.username = "u";
        c.password = "p";
        const auto n = codec::encode_connect(b, c);
        REQUIRE(n == codec::connect_size(c));
        REQUIRE(b[9] == (0x80 | 0x40 | 0x20 | 0x08 | 0x04)); // flags
        const bytes payload(b.begin() + 12, b.begin() + static_cast<long>(n));
        REQUIRE(payload == bytes { 0, 1, 'c', 0, 1, 'w', 0, 3, 'b', 'y', 'e', 0, 1, 'u', 0, 1, 'p' });
    }
}

TEST_CASE("acknowledgement decoders", "[codec]") {
    auto c = codec::decode_connack(bytes { 0x01, 0x00 });
    REQUIRE(c);
    REQUIRE(c->session_present);
    REQUIRE(c->return_code == 0);
    REQUIRE_FALSE(codec::decode_connack(bytes { 0x02, 0x00 }));
    REQUIRE_FALSE(codec::decode_connack(bytes { 0x00 }));

    REQUIRE(codec::decode_packet_id(bytes { 0x01, 0x02 }) == std::optional<std::uint16_t> { 0x0102 });
    REQUIRE_FALSE(codec::decode_packet_id(bytes { 0x01 }));

    auto s = codec::decode_suback(bytes { 0x00, 0x05, 0x80 });
    REQUIRE(s);
    REQUIRE(s->packet_id == 5);
    REQUIRE(s->return_code == 0x80);
    REQUIRE_FALSE(codec::decode_suback(bytes { 0x00, 0x05, 0x03 }));
}
