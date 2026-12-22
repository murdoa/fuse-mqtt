// MQTT 5 codec, checked against byte sequences written out by hand from the
// specification.
#include <catch2/catch_test_macros.hpp>

#include <array>
#include <string>
#include <utility>
#include <vector>

#include <fuse-mqtt/core/codec5.hpp>

using namespace fusemqtt;
namespace v5 = fusemqtt::codec::v5;
using bytes = std::vector<std::uint8_t>;

namespace {

template <typename F>
bytes encoded(F&& f) {
    std::array<std::uint8_t, 512> buf {};
    const std::size_t n = f(std::span<std::uint8_t> { buf });
    return { buf.begin(), buf.begin() + static_cast<std::ptrdiff_t>(n) };
}

bytes cat(std::initializer_list<bytes> parts) {
    bytes out;
    for (const auto& p : parts)
        out.insert(out.end(), p.begin(), p.end());
    return out;
}

bytes str(std::string_view s) {
    bytes b { static_cast<std::uint8_t>(s.size() >> 8), static_cast<std::uint8_t>(s.size() & 0xFF) };
    b.insert(b.end(), s.begin(), s.end());
    return b;
}

std::span<const std::uint8_t> as_bytes(std::string_view s) { return { reinterpret_cast<const std::uint8_t*>(s.data()), s.size() }; }

} // namespace

TEST_CASE("v5 CONNECT encoding", "[codec5]") {
    SECTION("client id, keep alive and connect properties") {
        v5::ConnectFields c;
        c.client_id = "c";
        c.keep_alive = 30;
        c.properties.session_expiry = 60;
        c.properties.receive_maximum = 10;
        c.properties.maximum_packet_size = 1024;
        const bytes expect = cat({ { 0x10, 27 }, str("MQTT"), { 5, 0x02, 0x00, 30 },
            { 13, 0x11, 0, 0, 0, 60, 0x21, 0, 10, 0x27, 0, 0, 4, 0 }, str("c") });
        REQUIRE(encoded([&](auto out) { return v5::encode_connect(out, c); }) == expect);
        REQUIRE(v5::connect_size(c) == expect.size());
    }
    SECTION("will with properties, user name and password") {
        const v5::UserProperty up[] { { "k", "v" } };
        v5::ConnectFields c;
        c.client_id = "id";
        c.clean_start = false;
        c.properties.user_properties = up;
        v5::Will w;
        w.topic = "w";
        w.payload = as_bytes("bye");
        w.qos = 1;
        w.retain = true;
        w.delay = 5;
        w.properties.message_expiry = 9;
        w.properties.topic_alias = 3; // not allowed in a will: dropped
        c.will = w;
        c.username = "u";
        c.password = as_bytes("p");
        const bytes expect = cat({ { 0x10, 47 }, str("MQTT"), { 5, 0x80 | 0x40 | 0x20 | 0x08 | 0x04, 0x00, 60 },
            { 7, 0x26 }, str("k"), str("v"), str("id"), { 10, 0x18, 0, 0, 0, 5, 0x02, 0, 0, 0, 9 }, str("w"), str("bye"),
            str("u"), str("p") });
        REQUIRE(encoded([&](auto out) { return v5::encode_connect(out, c); }) == expect);
        REQUIRE(v5::connect_size(c) == expect.size());
    }
    SECTION("too small a buffer, or a field too long, gives 0") {
        v5::ConnectFields c;
        c.client_id = "c";
        std::array<std::uint8_t, 10> small {};
        REQUIRE(v5::encode_connect(small, c) == 0);
        const std::string huge(70'000, 'x');
        c.client_id = huge;
        REQUIRE(v5::connect_size(c) == 0);
    }
}

TEST_CASE("v5 CONNACK decoding", "[codec5]") {
    SECTION("no properties: the specification's defaults") {
        const auto c = v5::decode_connack(bytes { 0x01, 0x00, 0x00 });
        REQUIRE(c);
        REQUIRE(c->session_present);
        REQUIRE(c->reason_code == 0);
        REQUIRE(c->receive_maximum == 65'535);
        REQUIRE(c->maximum_qos == 2);
        REQUIRE(c->retain_available);
        REQUIRE(c->maximum_packet_size == 0);
        REQUIRE(c->topic_alias_maximum == 0);
        REQUIRE_FALSE(c->session_expiry);
        REQUIRE_FALSE(c->server_keep_alive);
    }
    SECTION("limits and identifiers") {
        const bytes props = cat({ { 0x21, 0, 5, 0x24, 1, 0x25, 0, 0x27, 0, 0, 0x10, 0, 0x22, 0, 8, 0x12 }, str("id"),
            { 0x13, 0, 60, 0x11, 0, 0, 1, 0 }, { 0x26 }, str("k"), str("v"), { 0x1F }, str("ok") });
        const bytes packet = cat({ { 0x00, 0x00, static_cast<std::uint8_t>(props.size()) }, props }); // outlives the views
        const auto c = v5::decode_connack(packet);
        REQUIRE(c);
        REQUIRE_FALSE(c->session_present);
        REQUIRE(c->receive_maximum == 5);
        REQUIRE(c->maximum_qos == 1);
        REQUIRE_FALSE(c->retain_available);
        REQUIRE(c->maximum_packet_size == 4096);
        REQUIRE(c->topic_alias_maximum == 8);
        REQUIRE(c->assigned_client_identifier == "id");
        REQUIRE(c->server_keep_alive == 60);
        REQUIRE(c->session_expiry == 256);
        REQUIRE(c->reason_string == "ok");
        std::vector<std::pair<std::string, std::string>> ups;
        v5::for_each_user_property(c->properties, [&](std::string_view k, std::string_view v) { ups.emplace_back(k, v); });
        REQUIRE(ups == std::vector<std::pair<std::string, std::string>> { { "k", "v" } });
    }
    SECTION("a refused connection") {
        const auto c = v5::decode_connack(bytes { 0x00, 0x86, 0x00 });
        REQUIRE(c);
        REQUIRE(c->reason_code == v5::reason::bad_user_name_or_password);
    }
    SECTION("malformed") {
        REQUIRE_FALSE(v5::decode_connack(bytes { 0x00, 0x00 }));                        // no properties length
        REQUIRE_FALSE(v5::decode_connack(bytes { 0x02, 0x00, 0x00 }));                  // reserved flag
        REQUIRE_FALSE(v5::decode_connack(bytes { 0x01, 0x80, 0x00 }));                  // session present with an error
        REQUIRE_FALSE(v5::decode_connack(bytes { 0x00, 0x01, 0x00 }));                  // not a CONNACK reason code
        REQUIRE_FALSE(v5::decode_connack(bytes { 0x00, 0x00, 0x00, 0x00 }));            // trailing byte
        REQUIRE_FALSE(v5::decode_connack(bytes { 0x00, 0x00, 0x05, 0x21, 0, 1 }));      // block longer than the packet
        REQUIRE_FALSE(v5::decode_connack(bytes { 0x00, 0x00, 0x02, 0x21, 0 }));         // value cut short
        REQUIRE_FALSE(v5::decode_connack(bytes { 0x00, 0x00, 0x06, 0x21, 0, 1, 0x21, 0, 2 })); // duplicate
        REQUIRE_FALSE(v5::decode_connack(bytes { 0x00, 0x00, 0x03, 0x23, 0, 1 }));      // topic alias: not in CONNACK
        REQUIRE_FALSE(v5::decode_connack(bytes { 0x00, 0x00, 0x02, 0x25, 2 }));         // boolean out of range
        REQUIRE_FALSE(v5::decode_connack(bytes { 0x00, 0x00, 0x03, 0x21, 0, 0 }));      // receive maximum 0
        REQUIRE_FALSE(v5::decode_connack(bytes { 0x00, 0x00, 0x05, 0x27, 0, 0, 0, 0 })); // maximum packet size 0
        REQUIRE_FALSE(v5::decode_connack(bytes { 0x00, 0x00, 0x02, 0x7F, 0 }));         // unknown identifier
        REQUIRE_FALSE(v5::decode_connack(cat({ { 0x00, 0x00, 0x04, 0x12 }, { 0, 1, 0 } }))); // NUL in a string
    }
}

TEST_CASE("v5 PUBLISH", "[codec5]") {
    SECTION("encoding against a hand-written packet") {
        v5::PublishProperties p;
        p.message_expiry = 10;
        const bytes expect = cat({ { 0x32, 15 }, str("a/b"), { 0, 7, 5, 0x02, 0, 0, 0, 10 }, { 'h', 'i' } });
        REQUIRE(encoded([&](auto out) { return v5::encode_publish(out, "a/b", as_bytes("hi"), 1, false, false, 7, p); }) == expect);
        REQUIRE(v5::publish_size("a/b", 2, 1, p) == expect.size());
    }
    SECTION("QoS 0 without properties has an empty block") {
        const bytes expect = cat({ { 0x31, 7 }, str("t"), { 0 }, { 'x', 'y', 'z' } });
        REQUIRE(encoded([&](auto out) { return v5::encode_publish(out, "t", as_bytes("xyz"), 0, true, false, 0); }) == expect);
    }
    SECTION("every property survives a round trip") {
        const std::uint8_t corr[] { 1, 2, 3 };
        const v5::UserProperty ups[] { { "a", "1" }, { "a", "2" }, { "b", "" } };
        v5::PublishProperties p;
        p.payload_format = 1;
        p.message_expiry = 3600;
        p.topic_alias = 4;
        p.content_type = "text/plain";
        p.response_topic = "reply/here";
        p.correlation_data = std::span<const std::uint8_t> { corr };
        p.user_properties = ups;
        const auto pkt = encoded([&](auto out) { return v5::encode_publish(out, "s/1", as_bytes("payload"), 1, true, true, 42, p); });
        REQUIRE(pkt.size() == v5::publish_size("s/1", 7, 1, p));
        codec::Header h {};
        REQUIRE(codec::parse_header(pkt, h) == codec::ParseStatus::Ok);
        const auto v = v5::decode_publish(h.flags, std::span { pkt }.subspan(h.header_length));
        REQUIRE(v);
        REQUIRE(v->topic == "s/1");
        REQUIRE(v->qos == 1);
        REQUIRE(v->retain);
        REQUIRE(v->dup);
        REQUIRE(v->packet_id == 42);
        REQUIRE(v->topic_alias == 4);
        REQUIRE(std::string_view { reinterpret_cast<const char*>(v->payload.data()), v->payload.size() } == "payload");
        REQUIRE(v->properties.find(v5::PropertyId::payload_format_indicator)->integer == 1);
        REQUIRE(v->properties.find(v5::PropertyId::message_expiry_interval)->integer == 3600);
        REQUIRE(v->properties.find(v5::PropertyId::content_type)->text == "text/plain");
        REQUIRE(v->properties.find(v5::PropertyId::response_topic)->text == "reply/here");
        const auto cd = v->properties.find(v5::PropertyId::correlation_data)->data;
        REQUIRE(bytes(cd.begin(), cd.end()) == bytes { 1, 2, 3 });
        std::vector<std::pair<std::string, std::string>> got;
        v5::for_each_user_property(v->properties, [&](std::string_view k, std::string_view val) { got.emplace_back(k, val); });
        REQUIRE(got == std::vector<std::pair<std::string, std::string>> { { "a", "1" }, { "a", "2" }, { "b", "" } });
    }
    SECTION("topic aliases") {
        v5::PublishProperties p;
        p.topic_alias = 2;
        const auto pkt = encoded([&](auto out) { return v5::encode_publish(out, "", as_bytes("x"), 0, false, false, 0, p); });
        REQUIRE_FALSE(pkt.empty());
        const auto v = v5::decode_publish(0, std::span { pkt }.subspan(2));
        REQUIRE(v);
        REQUIRE(v->topic.empty());
        REQUIRE(v->topic_alias == 2);
        // an empty topic without an alias cannot be encoded or decoded
        REQUIRE(encoded([&](auto out) { return v5::encode_publish(out, "", as_bytes("x"), 0, false, false, 0); }).empty());
        REQUIRE_FALSE(v5::decode_publish(0, bytes { 0, 0, 0, 'x' }));
        // alias 0 is a protocol error
        REQUIRE_FALSE(v5::decode_publish(0, bytes { 0, 1, 't', 3, 0x23, 0, 0 }));
    }
    SECTION("subscription identifiers may repeat; other properties may not") {
        REQUIRE(v5::decode_publish(0, bytes { 0, 1, 't', 4, 0x0B, 1, 0x0B, 2 }));
        REQUIRE_FALSE(v5::decode_publish(0, bytes { 0, 1, 't', 4, 0x0B, 0, 0x0B, 2 })); // identifier 0
        REQUIRE_FALSE(v5::decode_publish(0, bytes { 0, 1, 't', 4, 0x01, 0, 0x01, 1 }));  // payload format twice
    }
    SECTION("malformed") {
        REQUIRE_FALSE(v5::decode_publish(0, bytes { 0, 1, 't' }));                         // no properties length
        REQUIRE_FALSE(v5::decode_publish(0, bytes { 0, 1, '+', 0 }));                      // wildcard in topic
        REQUIRE_FALSE(v5::decode_publish(0x02, bytes { 0, 1, 't', 0, 0, 0 }));             // packet id 0
        REQUIRE_FALSE(v5::decode_publish(0x06, bytes { 0, 1, 't', 0, 1, 0 }));             // QoS 3
        REQUIRE_FALSE(v5::decode_publish(0, bytes { 0, 1, 't', 5, 0x11, 0, 0, 0, 1 }));    // session expiry: not in PUBLISH
        REQUIRE_FALSE(v5::decode_publish(0, bytes { 0, 1, 't', 2, 0x01, 2 }));             // payload format 2
        REQUIRE_FALSE(v5::decode_publish(0, bytes { 0, 5, 't' }));                         // topic cut short
    }
    SECTION("sizes that cannot be represented") {
        const std::string long_topic(70'000, 't');
        REQUIRE(v5::publish_size(long_topic, 1, 0) == 0);
        const std::string long_type(70'000, 'c');
        v5::PublishProperties p;
        p.content_type = long_type;
        REQUIRE(v5::publish_size("t", 1, 0, p) == 0);
        p = {};
        p.payload_format = 2;
        REQUIRE(v5::publish_size("t", 1, 0, p) == 0);
    }
}

TEST_CASE("v5 PUBACK", "[codec5]") {
    REQUIRE(encoded([](auto out) { return v5::encode_puback(out, 7); }) == bytes { 0x40, 0x02, 0, 7 });
    REQUIRE(encoded([](auto out) { return v5::encode_puback(out, 7, 0x10); }) == bytes { 0x40, 0x03, 0, 7, 0x10 });

    auto a = v5::decode_ack(bytes { 0, 7 });
    REQUIRE((a && a->packet_id == 7 && a->reason_code == 0));
    a = v5::decode_ack(bytes { 0, 7, 0x97 });
    REQUIRE((a && a->reason_code == v5::reason::quota_exceeded));
    const bytes with_reason = cat({ { 0, 7, 0x80, 5, 0x1F }, str("no") });
    a = v5::decode_ack(with_reason);
    REQUIRE((a && a->properties.find(v5::PropertyId::reason_string)->text == "no"));
    REQUIRE_FALSE(v5::decode_ack(bytes { 0, 0 }));                // packet id 0
    REQUIRE_FALSE(v5::decode_ack(bytes { 0 }));                   // cut short
    REQUIRE_FALSE(v5::decode_ack(bytes { 0, 7, 0, 3, 0x21, 0, 1 })); // receive maximum: not in PUBACK
    REQUIRE_FALSE(v5::decode_ack(bytes { 0, 7, 0, 0, 9 }));       // trailing byte
}

TEST_CASE("v5 SUBSCRIBE, UNSUBSCRIBE and their acknowledgements", "[codec5]") {
    v5::SubscribeOptions o;
    o.qos = 1;
    o.no_local = true;
    o.retain_as_published = true;
    o.retain_handling = v5::RetainHandling::do_not_send;
    const bytes sub = cat({ { 0x82, 9, 0, 1, 0 }, str("a/#"), { 0x2D } });
    REQUIRE(encoded([&](auto out) { return v5::encode_subscribe(out, 1, "a/#", o); }) == sub);
    REQUIRE(v5::subscribe_size(3) == sub.size());

    const v5::UserProperty up[] { { "k", "v" } };
    const auto with_up = encoded([&](auto out) { return v5::encode_subscribe(out, 1, "a", {}, up); });
    REQUIRE(with_up == cat({ { 0x82, 14, 0, 1, 7, 0x26 }, str("k"), str("v"), str("a"), { 0 } }));

    const bytes unsub = cat({ { 0xA2, 8, 0, 2, 0 }, str("a/#") });
    REQUIRE(encoded([&](auto out) { return v5::encode_unsubscribe(out, 2, "a/#"); }) == unsub);
    REQUIRE(v5::unsubscribe_size(3) == unsub.size());

    const bytes granted = { 0, 1, 0, 1 }; // decoded views point into it
    auto s = v5::decode_suback(granted);
    REQUIRE((s && s->packet_id == 1 && s->reason_codes.size() == 1 && s->reason_codes[0] == 1));
    const bytes refused = cat({ { 0, 1, 5, 0x1F }, str("no"), { 0x87 } });
    s = v5::decode_suback(refused);
    REQUIRE((s && s->reason_codes[0] == v5::reason::not_authorized));
    REQUIRE_FALSE(v5::decode_suback(bytes { 0, 1, 0 }));     // no reason code
    REQUIRE_FALSE(v5::decode_suback(bytes { 0, 1, 0, 3 }));  // not a SUBACK reason code
    REQUIRE_FALSE(v5::decode_suback(bytes { 0, 1, 0, 0x11 })); // UNSUBACK-only code

    const bytes none_existed = { 0, 2, 0, 0x11 };
    auto u = v5::decode_unsuback(none_existed);
    REQUIRE((u && u->reason_codes[0] == v5::reason::no_subscription_existed));
    REQUIRE_FALSE(v5::decode_unsuback(bytes { 0, 2, 0, 0x01 }));

    REQUIRE(encoded([&](auto out) { v5::SubscribeOptions bad; bad.qos = 3; return v5::encode_subscribe(out, 1, "a", bad); }).empty());
}

TEST_CASE("v5 DISCONNECT and AUTH", "[codec5]") {
    REQUIRE(encoded([](auto out) { return v5::encode_disconnect(out); }) == bytes { 0xE0, 0x00 });
    REQUIRE(encoded([](auto out) { return v5::encode_disconnect(out, 0x04); }) == bytes { 0xE0, 0x01, 0x04 });
    REQUIRE(encoded([](auto out) { return v5::encode_disconnect(out, 0, 0u); }) == bytes { 0xE0, 0x07, 0, 5, 0x11, 0, 0, 0, 0 });
    REQUIRE(encoded([](auto out) { return v5::encode_disconnect(out, 0x04, 30u); }).size() <= v5::disconnect_max_size);

    auto d = v5::decode_disconnect(bytes {});
    REQUIRE((d && d->reason_code == 0));
    d = v5::decode_disconnect(bytes { 0x8B });
    REQUIRE((d && d->reason_code == v5::reason::server_shutting_down));
    const bytes moved = cat({ { 0x9C, 11, 0x1F }, str("go"), { 0x1C }, str("b:1") });
    d = v5::decode_disconnect(moved);
    REQUIRE(d);
    REQUIRE(d->reason_code == v5::reason::use_another_server);
    REQUIRE(d->reason_string == "go");
    REQUIRE(d->server_reference == "b:1");
    REQUIRE_FALSE(v5::decode_disconnect(bytes { 0x01 }));                // not a DISCONNECT reason code
    REQUIRE_FALSE(v5::decode_disconnect(bytes { 0x00, 3, 0x21, 0, 1 })); // receive maximum: not in DISCONNECT

    REQUIRE(v5::decode_auth(0, bytes {}));
    const bytes auth = cat({ { 0x18, 8, 0x15 }, str("SCRAM") });
    auto a = v5::decode_auth(0, auth);
    REQUIRE((a && a->reason_code == v5::reason::continue_authentication));
    REQUIRE_FALSE(v5::decode_auth(1, bytes {}));       // reserved flags
    REQUIRE_FALSE(v5::decode_auth(0, bytes { 0x01 })); // not an AUTH reason code
}

TEST_CASE("v5 properties iterate in order and find the first", "[codec5]") {
    const bytes block = cat({ { 0x26 }, str("x"), str("1"), { 0x02, 0, 0, 0, 5, 0x26 }, str("y"), str("2") });
    const bytes body = cat({ { static_cast<std::uint8_t>(block.size()) }, block });
    std::size_t pos = 0;
    const auto props = v5::read_properties(body, pos, v5::Context::publish);
    REQUIRE(props);
    REQUIRE(pos == body.size());
    std::vector<v5::PropertyId> ids;
    for (const auto& p : *props)
        ids.push_back(p.id);
    REQUIRE(ids == std::vector { v5::PropertyId::user_property, v5::PropertyId::message_expiry_interval, v5::PropertyId::user_property });
    REQUIRE(props->find(v5::PropertyId::user_property)->text == "x");
    REQUIRE_FALSE(props->find(v5::PropertyId::content_type));
    // the same block is not valid where message expiry is not allowed
    pos = 0;
    REQUIRE_FALSE(v5::read_properties(body, pos, v5::Context::ack));
}

TEST_CASE("codec5: stored properties re-encode identically, and properties are found in an encoded PUBLISH", "[codec5]") {
    using namespace fusemqtt::codec::v5;
    const UserProperty ups[] { { "a", "b" } };
    PublishProperties p;
    p.payload_format = 1;
    p.message_expiry = 300;
    p.content_type = "ct";
    p.user_properties = ups;
    std::uint8_t direct[128] {};
    const std::string_view topic = "x/y";
    const std::uint8_t payload[] { 1, 2, 3 };
    const auto n = encode_publish(direct, topic, payload, 1, false, false, 7, p);
    REQUIRE(n > 0);

    // Message Expiry's value is found where it is, and can be rewritten.
    const auto off = property_value_offset({ direct, n }, PropertyId::message_expiry_interval);
    REQUIRE(off > 0);
    REQUIRE(direct[off - 1] == 0x02);
    REQUIRE(direct[off + 3] == 300 % 256);
    REQUIRE(property_value_offset({ direct, n }, PropertyId::response_topic) == 0);

    // Everything but the expiry, stored, then re-encoded with a new expiry
    // in front: same properties.
    auto rest = p;
    rest.message_expiry.reset();
    std::uint8_t blob[64] {};
    const auto bn = write_properties(blob, rest);
    REQUIRE(bn == properties_size(rest));
    PublishProperties again;
    again.message_expiry = 300;
    again.raw = { blob, bn };
    std::uint8_t re[128] {};
    const auto rn = encode_publish(re, topic, payload, 1, false, false, 7, again);
    REQUIRE(rn == n);
    const auto a = decode_publish(direct[0] & 0x0F, std::span<const std::uint8_t> { direct + 2, n - 2 });
    const auto b = decode_publish(re[0] & 0x0F, std::span<const std::uint8_t> { re + 2, rn - 2 });
    REQUIRE(a);
    REQUIRE(b);
    for (auto id : { PropertyId::payload_format_indicator, PropertyId::message_expiry_interval, PropertyId::content_type }) {
        REQUIRE(a->properties.find(id));
        REQUIRE(b->properties.find(id));
        REQUIRE(a->properties.find(id)->integer == b->properties.find(id)->integer);
        REQUIRE(a->properties.find(id)->text == b->properties.find(id)->text);
    }

    // The layout of the encoded packet.
    const auto l = publish_layout({ direct, n });
    REQUIRE(l);
    REQUIRE(l->header_length == 2);
    REQUIRE(l->topic_length == 3);
    REQUIRE(l->packet_id_length == 2);
    REQUIRE(l->payload_offset == n - 3);
    REQUIRE_FALSE(publish_layout({ direct, n - 1 })); // truncated
}
