#include <catch2/catch_test_macros.hpp>

#include <string>
#include <vector>

#include <fuse-mqtt/core/codec5.hpp>
#include <fuse-mqtt/core/wire.hpp>

// The Boost.Fusion layer the codecs are built on: a body struct is walked in
// member order, and each wire type has the format and presence rule wire.hpp
// documents.

namespace test_wire {
struct Inner {
    std::uint16_t a = 0;
    std::string_view s;
};
struct Body {
    std::uint8_t b = 0;
    std::uint32_t u = 0;
    fusemqtt::codec::wire::Varint v;
    fusemqtt::codec::wire::Gated<std::uint16_t> gated;
    Inner inner;
    fusemqtt::codec::wire::Binary bin;
    std::optional<std::uint8_t> trailing;
};
struct Tail {
    std::uint8_t b = 0;
    fusemqtt::codec::wire::Rest rest;
};
} // namespace test_wire

BOOST_FUSION_ADAPT_STRUCT(test_wire::Inner, a, s)
BOOST_FUSION_ADAPT_STRUCT(test_wire::Body, b, u, v, gated, inner, bin, trailing)
BOOST_FUSION_ADAPT_STRUCT(test_wire::Tail, b, rest)

using namespace fusemqtt::codec;
using bytes = std::vector<std::uint8_t>;

static bytes encode(const auto& body) {
    bytes out(wire::body_size(body));
    wire::Writer w { out.data() };
    wire::put(w, body);
    REQUIRE(w.p == out.data() + out.size()); // the count and the write agree
    return out;
}

TEST_CASE("wire: members are written in order, in their wire types", "[wire]") {
    const std::uint8_t data[] = { 0xAA, 0xBB };
    test_wire::Body b;
    b.b = 0x01;
    b.u = 0x02030405;
    b.v.value = 300; // 0xAC 0x02
    b.gated = { true, 0x0607 };
    b.inner = { 0x0809, "hi" };
    b.bin.data = data;
    b.trailing = 0x0A;
    CHECK(encode(b)
        == bytes { 0x01, 0x02, 0x03, 0x04, 0x05, 0xAC, 0x02, 0x06, 0x07, 0x08, 0x09, 0x00, 0x02, 'h', 'i', 0x00, 0x02, 0xAA, 0xBB,
            0x0A });

    // A gate that is off and an empty optional write nothing.
    b.gated.on = false;
    b.trailing.reset();
    CHECK(encode(b) == bytes { 0x01, 0x02, 0x03, 0x04, 0x05, 0xAC, 0x02, 0x08, 0x09, 0x00, 0x02, 'h', 'i', 0x00, 0x02, 0xAA, 0xBB });
}

TEST_CASE("wire: decoding reads the same layout back as views", "[wire]") {
    const bytes in { 0x01, 0x02, 0x03, 0x04, 0x05, 0xAC, 0x02, 0x06, 0x07, 0x08, 0x09, 0x00, 0x02, 'h', 'i', 0x00, 0x02, 0xAA, 0xBB, 0x0A };
    test_wire::Body b;
    b.gated.on = true; // set from the packet's flags before reading
    REQUIRE(wire::decode(in, b));
    CHECK(b.b == 0x01);
    CHECK(b.u == 0x02030405);
    CHECK(b.v.value == 300);
    CHECK(b.gated.value == 0x0607);
    CHECK(b.inner.a == 0x0809);
    CHECK(b.inner.s == "hi");
    CHECK(b.inner.s.data() == reinterpret_cast<const char*>(in.data() + 13)); // a view, not a copy
    CHECK(b.bin.data.size() == 2);
    CHECK(b.bin.data.data() == in.data() + 17);
    REQUIRE(b.trailing);
    CHECK(*b.trailing == 0x0A);

    // A trailing optional is absent when the bytes run out.
    test_wire::Body c;
    c.gated.on = true;
    REQUIRE(wire::decode(std::span { in }.first(in.size() - 1), c));
    CHECK_FALSE(c.trailing);

    // With the gate off the same bytes no longer parse: everything shifts by two.
    test_wire::Body d;
    CHECK_FALSE(wire::decode(in, d));
}

TEST_CASE("wire: truncated, overlong and leftover input is refused", "[wire]") {
    const bytes in { 0x01, 0x02, 0x03, 0x04, 0x05, 0xAC, 0x02, 0x06, 0x07, 0x08, 0x09, 0x00, 0x02, 'h', 'i', 0x00, 0x02, 0xAA, 0xBB, 0x0A };
    for (std::size_t n = 0; n < 19; ++n) { // every cut before the trailing byte
        test_wire::Body b;
        b.gated.on = true;
        CHECK_FALSE(wire::decode(std::span { in }.first(n), b));
    }
    // A string length past the end.
    test_wire::Inner i;
    CHECK_FALSE(wire::decode(bytes { 0x00, 0x01, 0x00, 0x05, 'a' }, i));
    // Bytes left over.
    CHECK_FALSE(wire::decode(bytes { 0x00, 0x01, 0x00, 0x01, 'a', 0xFF }, i));
    CHECK(wire::decode(bytes { 0x00, 0x01, 0x00, 0x01, 'a' }, i));
    // A variable byte integer longer than four bytes.
    const bytes five { 0x80, 0x80, 0x80, 0x80, 0x01 };
    wire::Reader r { five };
    (void)r.varint();
    CHECK_FALSE(r.ok);
}

TEST_CASE("wire: Rest takes every remaining byte, including none", "[wire]") {
    const bytes in { 0x07, 1, 2, 3 };
    test_wire::Tail t;
    REQUIRE(wire::decode(in, t));
    CHECK(t.b == 0x07);
    CHECK(t.rest.data.size() == 3);
    CHECK(t.rest.data.data() == in.data() + 1);
    REQUIRE(wire::decode(bytes { 0x07 }, t));
    CHECK(t.rest.data.empty());
}

TEST_CASE("wire: encode_packet adds the fixed header and refuses what does not fit", "[wire]") {
    test_wire::Tail t;
    t.b = 0x42;
    const bytes payload(200, 0x11);
    t.rest.data = payload;
    bytes out(300);
    const std::size_t n = wire::encode_packet(out, 0x30, t);
    REQUIRE(n == 1 + 2 + 201); // remaining length 201 takes two bytes
    CHECK(out[0] == 0x30);
    CHECK(out[1] == (201 % 128 | 0x80));
    CHECK(out[2] == 201 / 128);
    CHECK(out[3] == 0x42);
    CHECK(wire::packet_size(t) == n);
    CHECK(wire::encode_packet(std::span { out }.first(n - 1), 0x30, t) == 0);
}

TEST_CASE("wire: associative properties are written in member order, unset ones left out", "[wire][codec5]") {
    namespace v5 = fusemqtt::codec::v5;
    v5::ConnectProperties p;
    std::vector<std::uint8_t> out(64);
    CHECK(v5::detail::properties_size(p) == 0); // nothing set: an empty block

    p.receive_maximum = 20;
    p.session_expiry = 0x0100;
    p.request_problem_information = false; // an optional set to false is still sent
    const std::size_t n = v5::detail::properties_size(p);
    wire::Writer w { out.data() };
    v5::detail::put_properties(w, p);
    out.resize(n);
    CHECK(out == bytes { 0x11, 0x00, 0x00, 0x01, 0x00, 0x21, 0x00, 0x14, 0x17, 0x00 });

    // Read back through the same keys.
    std::size_t pos = 0;
    bytes block { static_cast<std::uint8_t>(n) };
    block.insert(block.end(), out.begin(), out.end());
    const auto props = v5::read_properties(block, pos, v5::Context::connect);
    REQUIRE(props);
    v5::Connack c;
    v5::detail::take_properties(*props, c); // receive_maximum is keyed in v5::Connack too
    CHECK(c.receive_maximum == 20);
    CHECK(c.session_expiry == 0x0100u);
}

TEST_CASE("wire: a will's topic alias is dropped, its delay comes first", "[wire][codec5]") {
    namespace v5 = fusemqtt::codec::v5;
    v5::Will will;
    will.delay = 5;
    will.properties.topic_alias = 9; // not allowed in a will
    will.properties.message_expiry = 7;
    bytes out(32);
    wire::Writer w { out.data() };
    v5::detail::put_properties(w, will);
    out.resize(static_cast<std::size_t>(w.p - out.data()));
    CHECK(out == bytes { 0x18, 0x00, 0x00, 0x00, 0x05, 0x02, 0x00, 0x00, 0x00, 0x07 });
}
