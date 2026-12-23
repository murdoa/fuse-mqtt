// core::Session driven by a scripted broker and a fake clock: no sockets,
// no threads, no Asio.

#include <catch2/catch_test_macros.hpp>

#include <cstring>
#include <string>
#include <vector>

#include <fuse-mqtt/core/session.hpp>

using namespace fusemqtt;
using bytes = std::vector<std::uint8_t>;

namespace {

struct Recorder : core::SessionEvents {
    virtual ~Recorder() = default;
    int connects = 0;
    bool session_present = false;
    std::vector<core::Error> lost;
    struct Got {
        std::string topic;
        std::string payload;
        std::uint8_t qos;
        bool matched;
        std::uint64_t tag;
        std::string content_type;
    };
    std::vector<Got> messages;
    std::vector<std::pair<std::uint64_t, std::uint8_t>> subscribed;
    std::vector<std::string> unsubscribed;
    std::vector<std::pair<std::string, std::uint8_t>> refused;
    int space = 0;
    int drained = 0;

    void on_connect(bool sp) override {
        ++connects;
        session_present = sp;
    }
    void on_connection_lost(core::Error e) override { lost.push_back(e); }
    void on_message(const Message& m) override {
        messages.push_back({ std::string { m.topic }, std::string { m.payload_view() }, m.qos, m.matched, m.tag,
            std::string { m.content_type().value_or("") } });
    }
    void on_subscribe_result(std::uint64_t tag, std::string_view, std::uint8_t rc) override { subscribed.emplace_back(tag, rc); }
    void on_unsubscribe_result(std::string_view f, std::uint8_t) override { unsubscribed.emplace_back(f); }
    void on_publish_refused(std::string_view t, std::uint8_t rc) override { refused.emplace_back(std::string { t }, rc); }
    void on_space() override { ++space; }
    void on_drained() override { ++drained; }
};

// A packet the session wrote.
struct Packet {
    codec::PacketType type;
    std::uint8_t flags;
    bytes body;
};

struct Rig {
    core::SessionOptions opts;
    Recorder ev;
    core::NullLock lock;
    std::vector<std::byte> mem;
    std::byte* aligned = nullptr;
    std::unique_ptr<core::Session<>> s;
    std::int64_t now = 1000;

    explicit Rig(core::SessionOptions o)
        : opts { o } {
        const auto need = core::Session<>::memory_needed(opts);
        REQUIRE(need > 0);
        mem.resize(need + core::max_align);
        aligned = reinterpret_cast<std::byte*>(
            (reinterpret_cast<std::uintptr_t>(mem.data()) + core::max_align - 1) / core::max_align * core::max_align);
        s = std::make_unique<core::Session<>>(opts, std::span<std::byte> { aligned, need }, ev, lock);
        REQUIRE(s->error() == core::ConfigError::None);
    }

    // Everything the session wants to send now, `chunk` bytes per write.
    std::vector<Packet> out(std::size_t chunk = 1 << 20) {
        bytes wire;
        for (;;) {
            const auto bufs = s->write_buffers(now);
            if (bufs.empty())
                break;
            std::size_t total = 0;
            bytes all;
            for (const auto& b : bufs)
                all.insert(all.end(), b.data, b.data + b.size);
            total = all.size() < chunk ? all.size() : chunk;
            wire.insert(wire.end(), all.begin(), all.begin() + static_cast<std::ptrdiff_t>(total));
            s->wrote(total, now);
        }
        std::vector<Packet> packets;
        std::span<const std::uint8_t> rest { wire };
        while (!rest.empty()) {
            codec::Header h {};
            REQUIRE(codec::parse_header(rest, h) == codec::ParseStatus::Ok);
            REQUIRE(rest.size() >= h.total_length());
            const auto body = rest.subspan(h.header_length, h.remaining_length);
            packets.push_back({ h.type, h.flags, bytes { body.begin(), body.end() } });
            rest = rest.subspan(h.total_length());
        }
        return packets;
    }

    void in(const bytes& b) {
        std::size_t pos = 0;
        while (pos < b.size()) {
            REQUIRE(s->wants_read());
            auto space = s->read_space();
            const std::size_t n = std::min(space.size(), b.size() - pos);
            std::memcpy(space.data(), b.data() + pos, n);
            pos += n;
            s->received(n, now);
        }
    }

    void advance(std::int64_t ms) {
        const std::int64_t end = now + ms;
        while (now < end) {
            now = std::min(end, now + 100);
            s->tick(now);
        }
    }

    // start, CONNECT, CONNACK.
    void connect(bytes connack = { 0x20, 0x02, 0x00, 0x00 }, bool requested = false) {
        if (!requested && !s->take_connect_request()) {
            s->start(now);
            REQUIRE(s->take_connect_request());
        }
        s->transport_connected(now);
        const auto p = out();
        REQUIRE(p.size() == 1);
        REQUIRE(p[0].type == codec::PacketType::CONNECT);
        in(connack);
        REQUIRE(s->connected());
    }
};

bytes payload(std::string_view s) { return { s.begin(), s.end() }; }

bytes publish_packet(std::string_view topic, std::string_view body, std::uint8_t qos, std::uint16_t id) {
    bytes b(5 + topic.size() + body.size() + 8);
    const auto n = codec::encode_publish(b, topic, payload(body), qos, false, false, id);
    b.resize(n);
    return b;
}

bytes puback(std::uint16_t id) { return { 0x40, 0x02, static_cast<std::uint8_t>(id >> 8), static_cast<std::uint8_t>(id) }; }

std::uint16_t id_of_publish(const Packet& p) {
    const auto v = codec::decode_publish(p.flags, p.body);
    REQUIRE(v);
    return v->packet_id;
}

core::SessionOptions basic(Protocol p = Protocol::V311) {
    core::SessionOptions o;
    o.protocol = p;
    o.client_id = "rig";
    o.outbound_slots = 8;
    o.outbound_slot_size = 256;
    o.receive_buffer_size = 512;
    o.keep_alive_seconds = 10;
    return o;
}

} // namespace

TEST_CASE("session: connect, publish QoS 1, PUBACK, drained", "[session]") {
    Rig r { basic() };
    r.connect();
    CHECK(r.ev.connects == 1);
    REQUIRE(r.s->publish("a/b", payload("hi"), 1, false, r.now) == PublishResult::Queued);
    const auto p = r.out();
    REQUIRE(p.size() == 1);
    CHECK(p[0].type == codec::PacketType::PUBLISH);
    const auto id = id_of_publish(p[0]);
    CHECK(r.ev.drained == 0);
    r.in(puback(id));
    CHECK(r.ev.drained == 1);
    {
        const auto st = r.s->stats_locked();
        CHECK(st.acked == 1);
        CHECK(st.queued == 0);
        CHECK(st.packet_ids_in_use == 0);
    }
}

TEST_CASE("session: writes may go a byte at a time", "[session]") {
    Rig r { basic() };
    r.connect();
    for (int i = 0; i < 3; ++i)
        REQUIRE(r.s->publish("t", payload("xyz"), 0, false, r.now) == PublishResult::Queued);
    const auto p = r.out(1);
    REQUIRE(p.size() == 3);
    for (const auto& k : p)
        CHECK(k.type == codec::PacketType::PUBLISH);
    CHECK(r.ev.drained == 1);
}

TEST_CASE("session: subscribe, SUBACK, deliver with tag, PUBACK incoming QoS 1", "[session]") {
    Rig r { basic() };
    r.connect();
    REQUIRE(r.s->subscribe("s/+", 1, 42) == SubscribeResult::Ok);
    auto p = r.out();
    REQUIRE(p.size() == 1);
    REQUIRE(p[0].type == codec::PacketType::SUBSCRIBE);
    const std::uint16_t sid = static_cast<std::uint16_t>((p[0].body[0] << 8) | p[0].body[1]);
    r.in({ 0x90, 0x03, static_cast<std::uint8_t>(sid >> 8), static_cast<std::uint8_t>(sid), 0x01 });
    REQUIRE(r.ev.subscribed.size() == 1);
    CHECK(r.ev.subscribed[0] == std::pair<std::uint64_t, std::uint8_t> { 42, 1 });

    r.in(publish_packet("s/x", "hello", 1, 77));
    REQUIRE(r.ev.messages.size() == 1);
    CHECK(r.ev.messages[0].topic == "s/x");
    CHECK(r.ev.messages[0].payload == "hello");
    CHECK(r.ev.messages[0].matched);
    CHECK(r.ev.messages[0].tag == 42);
    p = r.out();
    REQUIRE(p.size() == 1);
    CHECK(p[0].type == codec::PacketType::PUBACK);
    CHECK(p[0].body == bytes { 0, 77 });

    REQUIRE(r.s->unsubscribe("s/+") == SubscribeResult::Ok);
    p = r.out();
    REQUIRE(p.size() == 1);
    REQUIRE(p[0].type == codec::PacketType::UNSUBSCRIBE);
    r.in({ 0xB0, 0x02, p[0].body[0], p[0].body[1] });
    REQUIRE(r.ev.unsubscribed == std::vector<std::string> { "s/+" });
}

TEST_CASE("session: packets split across reads, and several in one read", "[session]") {
    Rig r { basic() };
    r.connect();
    bytes both = publish_packet("a", "1", 0, 0);
    const auto second = publish_packet("b", "22", 0, 0);
    both.insert(both.end(), second.begin(), second.end());
    for (const auto byte : both)
        r.in({ byte });
    REQUIRE(r.ev.messages.size() == 2);
    r.in(both);
    REQUIRE(r.ev.messages.size() == 4);
    CHECK(r.ev.messages[3].payload == "22");
}

TEST_CASE("session: keep alive pings, then gives up on a silent broker", "[session]") {
    Rig r { basic() };
    r.connect();
    r.advance(5000);
    auto p = r.out();
    REQUIRE(p.size() == 1);
    CHECK(p[0].type == codec::PacketType::PINGREQ);
    r.in({ 0xD0, 0x00 }); // PINGRESP
    const auto epoch = r.s->epoch();
    r.advance(14'900);
    CHECK(r.s->connected());
    r.advance(1000);
    CHECK_FALSE(r.s->connected());
    CHECK(r.s->epoch() != epoch);
    REQUIRE(r.ev.lost.size() == 1);
    CHECK(r.ev.lost[0].code == errc::keepalive_timeout);
}

TEST_CASE("session: next_deadline says when tick has work", "[session]") {
    Rig r { basic() };
    r.connect();
    const auto d = r.s->next_deadline();
    CHECK(d == r.now + 5000);
    r.now = d;
    r.s->tick(r.now);
    REQUIRE(r.out().size() == 1); // the PINGREQ
}

TEST_CASE("session: QoS 1 is resent with DUP after a reconnect, QoS 0 in flight is dropped", "[session]") {
    Rig r { basic() };
    r.connect();
    REQUIRE(r.s->publish("q1", payload("one"), 1, false, r.now) == PublishResult::Queued);
    auto p = r.out();
    REQUIRE(p.size() == 1);
    const auto id = id_of_publish(p[0]);

    r.s->transport_closed(r.now);
    REQUIRE(r.ev.lost.size() == 1);
    CHECK(r.ev.lost[0].code == errc::transport);
    CHECK_FALSE(r.s->take_connect_request());
    r.advance(r.opts.reconnect_delay_min_ms);
    REQUIRE(r.s->take_connect_request());
    r.connect({ 0x20, 0x02, 0x01, 0x00 }, true);
    CHECK(r.ev.session_present);
    p = r.out();
    REQUIRE(p.size() == 1);
    CHECK((p[0].flags & 0x08) != 0); // DUP
    CHECK(id_of_publish(p[0]) == id);
    r.in(puback(id));
    CHECK(r.s->stats_locked().resent == 1);
    CHECK(r.ev.drained == 1);
}

TEST_CASE("session: reconnect backoff doubles up to the maximum", "[session]") {
    auto o = basic();
    o.reconnect_delay_min_ms = 100;
    o.reconnect_delay_max_ms = 400;
    Rig r { o };
    r.s->start(r.now);
    const std::int64_t expected[] = { 100, 200, 400, 400 };
    for (const auto delay : expected) {
        REQUIRE(r.s->take_connect_request());
        r.s->transport_closed(r.now);
        r.advance(delay - 100);
        CHECK_FALSE(r.s->take_connect_request());
        r.advance(100);
    }
}

TEST_CASE("session: CONNACK refusal and connect timeout", "[session]") {
    Rig r { basic() };
    r.s->start(r.now);
    REQUIRE(r.s->take_connect_request());
    r.s->transport_connected(r.now);
    r.out();
    r.in({ 0x20, 0x02, 0x00, 0x05 });
    REQUIRE(r.ev.lost.size() == 1);
    CHECK(r.ev.lost[0].code == errc::connack_refused_not_authorized);

    r.advance(r.opts.reconnect_delay_min_ms);
    REQUIRE(r.s->take_connect_request());
    r.advance(r.opts.connect_timeout_ms + 200);
    REQUIRE(r.ev.lost.size() == 2);
    CHECK(r.ev.lost[1].code == errc::connect_timeout);
}

TEST_CASE("session: stop sends DISCONNECT, then is stopped", "[session]") {
    Rig r { basic() };
    r.connect();
    const auto epoch = r.s->epoch();
    r.s->stop(r.now);
    const auto p = r.out();
    REQUIRE(p.size() == 1);
    CHECK(p[0].type == codec::PacketType::DISCONNECT);
    CHECK(r.s->stopped());
    CHECK(r.s->epoch() != epoch);
    CHECK(r.s->publish("t", payload("x"), 0, false, r.now) == PublishResult::Stopped);
    CHECK(r.ev.lost.empty());
}

TEST_CASE("session: overflow policies", "[session]") {
    auto o = basic();
    o.outbound_slots = 2;
    SECTION("drop oldest") {
        Rig r { o };
        CHECK(r.s->publish("t", payload("1"), 0, false, r.now) == PublishResult::Queued);
        CHECK(r.s->publish("t", payload("2"), 0, false, r.now) == PublishResult::Queued);
        CHECK(r.s->publish("t", payload("3"), 0, false, r.now) == PublishResult::QueuedDroppedOldest);
    }
    SECTION("reject new") {
        o.overflow = OverflowPolicy::RejectNew;
        Rig r { o };
        r.s->publish("t", payload("1"), 0, false, r.now);
        r.s->publish("t", payload("2"), 0, false, r.now);
        CHECK(r.s->publish("t", payload("3"), 0, false, r.now) == PublishResult::Rejected);
    }
    SECTION("block on one thread would deadlock") {
        o.overflow = OverflowPolicy::Block;
        Rig r { o };
        r.s->publish("t", payload("1"), 0, false, r.now);
        r.s->publish("t", payload("2"), 0, false, r.now);
        CHECK(r.s->publish("t", payload("3"), 0, false, r.now) == PublishResult::WouldDeadlock);
    }
}

TEST_CASE("session: invalid publishes", "[session]") {
    Rig r { basic() };
    CHECK(r.s->publish("a/+", payload("x"), 0, false, r.now) == PublishResult::InvalidTopic);
    CHECK(r.s->publish("a", payload("x"), 2, false, r.now) == PublishResult::InvalidQoS);
    CHECK(r.s->publish("a", bytes(300), 0, false, r.now) == PublishResult::TooLarge);
    PublishOptions po;
    po.content_type = "x";
    CHECK(r.s->publish("a", payload("x"), 0, false, po, r.now) == PublishResult::PropertiesNotSupported);
}

TEST_CASE("session: an oversize incoming QoS 1 message is acked and skipped", "[session]") {
    Rig r { basic() };
    r.connect();
    r.in(publish_packet("big", std::string(2000, 'z'), 1, 9));
    r.in(publish_packet("small", "ok", 0, 0));
    REQUIRE(r.ev.messages.size() == 1);
    CHECK(r.ev.messages[0].topic == "small");
    CHECK(r.s->stats_locked().skipped_oversize == 1);
    const auto p = r.out();
    REQUIRE(p.size() == 1);
    CHECK(p[0].type == codec::PacketType::PUBACK);
    CHECK(p[0].body == bytes { 0, 9 });
}

TEST_CASE("session: malformed input closes the connection", "[session]") {
    Rig r { basic() };
    r.connect();
    r.in({ 0x00, 0x00 }); // reserved packet type
    REQUIRE(r.ev.lost.size() == 1);
    CHECK(r.ev.lost[0].code == errc::protocol_error);
}

TEST_CASE("session: reading pauses when PUBACKs cannot be queued", "[session]") {
    auto o = basic();
    o.max_pending_acks = 2;
    Rig r { o };
    r.connect();
    bytes three;
    for (std::uint16_t id = 1; id <= 3; ++id) {
        const auto p = publish_packet("t", "x", 1, id);
        three.insert(three.end(), p.begin(), p.end());
    }
    auto space = r.s->read_space();
    std::memcpy(space.data(), three.data(), three.size());
    r.s->received(three.size(), r.now);
    CHECK(r.ev.messages.size() == 2);
    CHECK_FALSE(r.s->wants_read());
    const auto p = r.out(); // PUBACKs go, the third message is delivered, its PUBACK follows
    CHECK(r.ev.messages.size() == 3);
    CHECK(p.size() == 3);
    CHECK(r.s->wants_read());
}

// ---- MQTT 5 -------------------------------------------------------------------

namespace {
// CONNACK with properties: receive maximum, maximum QoS, retain available, topic alias maximum.
bytes connack5(std::uint16_t receive_max, std::uint8_t max_qos, bool retain, std::uint16_t alias_max) {
    bytes props { 0x21, static_cast<std::uint8_t>(receive_max >> 8), static_cast<std::uint8_t>(receive_max), 0x24, max_qos, 0x25,
        static_cast<std::uint8_t>(retain), 0x22, static_cast<std::uint8_t>(alias_max >> 8), static_cast<std::uint8_t>(alias_max) };
    bytes b { 0x20, static_cast<std::uint8_t>(3 + props.size()), 0x00, 0x00, static_cast<std::uint8_t>(props.size()) };
    b.insert(b.end(), props.begin(), props.end());
    return b;
}
}

TEST_CASE("session v5: the broker's limits refuse publishes", "[session][v5]") {
    Rig r { basic(Protocol::V5) };
    r.connect(connack5(10, 0, false, 0));
    CHECK(r.s->publish("t", payload("x"), 1, false, r.now) == PublishResult::QoSNotSupported);
    CHECK(r.s->publish("t", payload("x"), 0, true, r.now) == PublishResult::RetainNotSupported);
    CHECK(r.s->publish("t", payload("x"), 0, false, r.now) == PublishResult::Queued);
    const auto st = r.s->stats_locked();
    CHECK(st.server_receive_maximum == 10);
    CHECK(st.server_maximum_qos == 0);
}

TEST_CASE("session v5: receive maximum limits QoS 1 in flight", "[session][v5]") {
    Rig r { basic(Protocol::V5) };
    r.connect(connack5(2, 1, true, 0));
    for (int i = 0; i < 4; ++i)
        REQUIRE(r.s->publish("t", payload("x"), 1, false, r.now) == PublishResult::Queued);
    auto p = r.out();
    REQUIRE(p.size() == 2);
    r.in({ 0x40, 0x02, 0x00, static_cast<std::uint8_t>(id_of_publish(p[0])) });
    p = r.out();
    CHECK(p.size() == 1);
}

TEST_CASE("session v5: a refusing PUBACK is reported", "[session][v5]") {
    Rig r { basic(Protocol::V5) };
    r.connect(connack5(10, 1, true, 0));
    REQUIRE(r.s->publish("no/go", payload("x"), 1, false, r.now) == PublishResult::Queued);
    const auto p = r.out();
    const auto id = id_of_publish(p[0]);
    r.in({ 0x40, 0x03, static_cast<std::uint8_t>(id >> 8), static_cast<std::uint8_t>(id), 0x87 });
    REQUIRE(r.ev.refused.size() == 1);
    CHECK(r.ev.refused[0].first == "no/go");
    CHECK(r.ev.refused[0].second == 0x87);
    CHECK(r.ev.drained == 1);
}

TEST_CASE("session v5: outgoing topic aliases replace repeated topics", "[session][v5]") {
    auto o = basic(Protocol::V5);
    o.topic_aliases_out = 2;
    Rig r { o };
    r.connect(connack5(10, 1, true, 5));
    REQUIRE(r.s->publish("long/topic", payload("1"), 0, false, r.now) == PublishResult::Queued);
    REQUIRE(r.s->publish("long/topic", payload("2"), 0, false, r.now) == PublishResult::Queued);
    const auto p = r.out();
    REQUIRE(p.size() == 2);
    const auto first = codec::v5::decode_publish(p[0].flags, p[0].body);
    const auto second = codec::v5::decode_publish(p[1].flags, p[1].body);
    REQUIRE(first);
    REQUIRE(second);
    CHECK(first->topic == "long/topic");
    CHECK(first->topic_alias == 1);
    CHECK(second->topic.empty());
    CHECK(second->topic_alias == 1);
    CHECK(std::string(reinterpret_cast<const char*>(second->payload.data()), second->payload.size()) == "2");
}

TEST_CASE("session v5: incoming topic aliases and properties", "[session][v5]") {
    auto o = basic(Protocol::V5);
    o.topic_aliases_in = 3;
    Rig r { o };
    r.connect(connack5(10, 1, true, 0));
    auto pub = [](std::string_view topic, std::uint16_t alias, std::string_view ct) {
        codec::v5::PublishProperties pp;
        pp.topic_alias = alias;
        if (!ct.empty())
            pp.content_type = ct;
        bytes b(256);
        b.resize(codec::v5::encode_publish(b, topic, payload("p"), 0, false, false, 0, pp));
        return b;
    };
    r.in(pub("x/y", 2, "text/plain"));
    r.in(pub("", 2, ""));
    REQUIRE(r.ev.messages.size() == 2);
    CHECK(r.ev.messages[0].content_type == "text/plain");
    CHECK(r.ev.messages[1].topic == "x/y");
    r.in(pub("", 3, "")); // never defined
    REQUIRE(r.ev.lost.size() == 1);
}

TEST_CASE("session v5: DISCONNECT from the broker", "[session][v5]") {
    Rig r { basic(Protocol::V5) };
    r.connect(connack5(10, 1, true, 0));
    r.in({ 0xE0, 0x01, 0x8B }); // server shutting down
    REQUIRE(r.ev.lost.size() == 1);
    CHECK(r.ev.lost[0].reason == 0x8B);
    CHECK(r.s->stats_locked().broker_disconnects == 1);
}

TEST_CASE("session v5: message expiry drops a message queued too long", "[session][v5]") {
    Rig r { basic(Protocol::V5) };
    PublishOptions po;
    po.message_expiry = 1;
    REQUIRE(r.s->publish("t", payload("x"), 0, false, po, r.now) == PublishResult::Queued);
    r.now += 2000;
    r.connect(connack5(10, 1, true, 0));
    CHECK(r.out().empty());
    CHECK(r.s->stats_locked().dropped_expired == 1);
    CHECK(r.ev.refused.empty());
}

TEST_CASE("session: configuration errors and memory", "[session]") {
    auto o = basic();
    o.client_id = "";
    o.clean_session = false;
    CHECK(core::Session<>::check(o) == core::ConfigError::EmptyClientIdNeedsCleanSession);
    CHECK(core::Session<>::memory_needed(o) == 0);
    o = basic();
    o.outbound_slots = 0;
    CHECK(core::Session<>::check(o) == core::ConfigError::InvalidSizes);

    o = basic();
    const auto need = core::Session<>::memory_needed(o);
    static core::Block<64 * 1024> block;
    REQUIRE(need <= sizeof block.bytes);
    Recorder ev;
    core::NullLock lock;
    core::Session<> short_one { o, block.span().first(need - 1), ev, lock };
    CHECK(short_one.error() == core::ConfigError::OutOfMemory);
    core::Session<> exact { o, block.span().first(need), ev, lock };
    CHECK(exact.error() == core::ConfigError::None);
}
