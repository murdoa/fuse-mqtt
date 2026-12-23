// MQTT 5 message properties, Message Expiry and topic aliases (V4), against
// mosquitto and against ScriptBroker where the exact bytes matter.
#include <catch2/catch_test_macros.hpp>

#include <algorithm>
#include <atomic>
#include <cstdlib>
#include <filesystem>
#include <mutex>
#include <string>
#include <vector>

#include <fuse-mqtt/client.hpp>

#include "broker.hpp"
#include "helpers.hpp"
#include "script_broker.hpp"

using namespace fusemqtt;
using namespace std::chrono_literals;

namespace {

#define REQUIRE_BROKER()      \
    if (!Broker::available()) \
        SKIP("mosquitto not available");

#define REQUIRE_V5()                       \
    if (test_protocol() != Protocol::V5) \
        SKIP("MQTT 5 only");

using Bytes = ScriptBroker::Bytes;

std::span<const std::uint8_t> bytes_of(std::string_view s) { return { reinterpret_cast<const std::uint8_t*>(s.data()), s.size() }; }

// A broker that accepts the connection (with these CONNACK properties) and
// acknowledges QoS 1 messages; the test reads what it received.
ScriptBroker::Respond accepting(Bytes connack_props = {}) {
    return [connack_props](const ScriptBroker::Packet& p) -> ScriptBroker::Reply {
        if (p.type == codec::PacketType::CONNECT) {
            Bytes body { 0, 0, static_cast<std::uint8_t>(connack_props.size()) };
            body.insert(body.end(), connack_props.begin(), connack_props.end());
            return { ScriptBroker::packet(0x20, body) };
        }
        if (p.type == codec::PacketType::PUBLISH && ((p.flags >> 1) & 3) == 1) {
            const auto v = codec::v5::decode_publish(p.flags, p.body);
            return { ScriptBroker::packet(0x40, { static_cast<std::uint8_t>(v->packet_id >> 8), static_cast<std::uint8_t>(v->packet_id) }) };
        }
        return {};
    };
}

// The PUBLISH packets a ScriptBroker received, decoded (views into `store`).
struct Received {
    std::vector<ScriptBroker::Packet> store;
    std::vector<codec::v5::PublishView> publishes;
    explicit Received(const ScriptBroker& sb)
        : store { sb.received() } {
        for (const auto& p : store)
            if (p.type == codec::PacketType::PUBLISH) {
                auto v = codec::v5::decode_publish(p.flags, p.body);
                REQUIRE(v);
                publishes.push_back(*v);
            }
    }
};

std::size_t publish_count(const ScriptBroker& sb) {
    std::size_t n = 0;
    for (const auto& p : sb.received())
        n += p.type == codec::PacketType::PUBLISH;
    return n;
}

struct TempDir {
    std::filesystem::path path;
    TempDir() {
        const char* tmp = std::getenv("TMPDIR");
        std::string t = std::string(tmp ? tmp : "/tmp") + "/fuse-mqtt-v5-XXXXXX";
        std::vector<char> buf(t.begin(), t.end());
        buf.push_back('\0');
        if (!::mkdtemp(buf.data()))
            throw std::runtime_error("mkdtemp");
        path = buf.data();
    }
    ~TempDir() {
        std::error_code ec;
        std::filesystem::remove_all(path, ec);
    }
};

} // namespace

TEST_CASE("publish options: MQTT 3.1.1 refuses them, a bad Response Topic is refused", "[integration][props]") {
    IoThread t;
    auto c = TcpClient::create(t.io, local_options("1", "opts"), {});
    PublishOptions po;
    po.content_type = "text/plain";
    if (test_protocol() == Protocol::V5) {
        REQUIRE(c->publish("a", "x", 0, false, po) == PublishResult::Queued);
        PublishOptions bad;
        bad.response_topic = "reply/+";
        REQUIRE(c->publish("a", "x", 0, false, bad) == PublishResult::InvalidProperties);
    } else {
        REQUIRE(c->publish("a", "x", 0, false, po) == PublishResult::PropertiesNotSupported);
        REQUIRE(c->publish("a", "x", 0, false, PublishOptions {}) == PublishResult::Queued);
    }
}

TEST_CASE("MQTT 5: message properties reach the subscriber through mosquitto", "[integration][mqtt5][props]") {
    REQUIRE_BROKER();
    REQUIRE_V5();
    Broker broker;
    IoThread t;
    std::atomic<int> subacks { 0 };
    std::mutex m;
    std::atomic<bool> got { false };
    std::string content_type, response_topic, correlation, users;
    std::optional<std::uint32_t> expiry;
    std::optional<bool> utf8;
    ClientCallbacks cb;
    cb.on_suback = [&](std::uint64_t, std::string_view, bool) { ++subacks; };
    cb.on_message = [&](const Message& msg) {
        std::lock_guard l { m };
        content_type = msg.content_type().value_or("");
        response_topic = msg.response_topic().value_or("");
        const auto cd = msg.correlation_data();
        correlation = cd ? std::string { reinterpret_cast<const char*>(cd->data()), cd->size() } : "";
        expiry = msg.message_expiry();
        utf8 = msg.payload_utf8();
        msg.for_each_user_property([&](std::string_view k, std::string_view v) {
            users += std::string { k } + "=" + std::string { v } + ";";
        });
        got = true;
    };
    auto c = TcpClient::create(t.io, local_options(broker.port_str(), "props"), cb);
    c->start();
    c->subscribe("p/#", 1);
    REQUIRE(wait_for([&] { return subacks.load() == 1; }));

    const codec::v5::UserProperty ups[] { { "unit", "C" }, { "unit", "F" }, { "site", "roof" } };
    PublishOptions po;
    po.message_expiry = 3600;
    po.payload_utf8 = true;
    po.content_type = "application/json";
    po.response_topic = "reply/me";
    po.correlation_data = bytes_of("req-42");
    po.user_properties = ups;
    REQUIRE(c->publish("p/t", "{\"t\":21}", 1, false, po) == PublishResult::Queued);
    REQUIRE(wait_for([&] { return got.load(); }));
    std::lock_guard l { m };
    REQUIRE(content_type == "application/json");
    REQUIRE(response_topic == "reply/me");
    REQUIRE(correlation == "req-42");
    REQUIRE(utf8 == true);
    REQUIRE(expiry.has_value());
    REQUIRE(*expiry <= 3600);
    REQUIRE(*expiry >= 3590);
    REQUIRE(users == "unit=C;unit=F;site=roof;"); // order and repeats kept
    stop_client(c);
}

TEST_CASE("MQTT 5: Message Expiry counts down while queued, and expired messages are never sent", "[integration][mqtt5][expiry]") {
    REQUIRE_V5();
    ScriptBroker sb { accepting() };
    IoThread t;
    auto c = TcpClient::create(t.io, local_options(sb.port_str(), "expiry"), {});
    PublishOptions short_lived;
    short_lived.message_expiry = 1;
    PublishOptions long_lived;
    long_lived.message_expiry = 10;
    REQUIRE(c->publish("gone", "x", 1, false, short_lived) == PublishResult::Queued);
    REQUIRE(c->publish("kept", "x", 1, false, long_lived) == PublishResult::Queued);
    REQUIRE(c->publish("plain", "x", 0) == PublishResult::Queued);
    std::this_thread::sleep_for(2100ms); // not connected yet: both wait, one expires
    c->start();
    REQUIRE(c->wait_until_drained(5s));
    REQUIRE(wait_for([&] { return publish_count(sb) == 2; }));
    Received r { sb };
    REQUIRE(r.publishes.size() == 2);
    REQUIRE(r.publishes[0].topic == "kept");
    const auto e = r.publishes[0].properties.find(codec::v5::PropertyId::message_expiry_interval);
    REQUIRE(e);
    REQUIRE(e->integer == 8); // 10 s less the 2.1 s it waited, rounded up
    REQUIRE(r.publishes[1].topic == "plain");
    REQUIRE(!r.publishes[1].properties.find(codec::v5::PropertyId::message_expiry_interval));
    REQUIRE(c->stats().dropped_expired == 1);
    stop_client(c);
}

TEST_CASE("MQTT 5: the spool keeps message properties and Message Expiry across a restart", "[integration][mqtt5][expiry][spool]") {
    REQUIRE_V5();
    TempDir d;
    auto o = local_options("1", "spooled"); // nothing listens: the messages stay spooled
    o.spool.path = (d.path / "spool").string();
    o.spool.mode = SpoolOptions::Mode::WriteAhead;
    o.spool.capacity_bytes = 1u << 20;
    const codec::v5::UserProperty ups[] { { "k", "v" } };
    {
        IoThread t;
        auto c = TcpClient::create(t.io, o, {});
        PublishOptions po;
        po.content_type = "text/plain";
        po.user_properties = ups;
        po.message_expiry = 30;
        REQUIRE(c->publish("with/props", "hello", 1, false, po) == PublishResult::Queued);
        PublishOptions brief;
        brief.message_expiry = 1;
        REQUIRE(c->publish("brief", "x", 1, false, brief) == PublishResult::Queued);
        REQUIRE(c->publish("bare", "y", 1) == PublishResult::Queued);
    }
    std::this_thread::sleep_for(2100ms); // "brief" expires while the client is gone

    ScriptBroker sb { accepting() };
    o.port = sb.port_str();
    IoThread t;
    auto c = TcpClient::create(t.io, o, {});
    c->start();
    REQUIRE(c->wait_until_drained(5s));
    REQUIRE(wait_for([&] { return publish_count(sb) == 2; }));
    Received r { sb };
    REQUIRE(r.publishes.size() == 2);
    REQUIRE(r.publishes[0].topic == "with/props");
    REQUIRE(r.publishes[0].properties.find(codec::v5::PropertyId::content_type)->text == "text/plain");
    std::string users;
    codec::v5::for_each_user_property(r.publishes[0].properties, [&](std::string_view k, std::string_view v) {
        users += std::string { k } + "=" + std::string { v };
    });
    REQUIRE(users == "k=v");
    const auto e = r.publishes[0].properties.find(codec::v5::PropertyId::message_expiry_interval)->integer;
    REQUIRE(e <= 28);
    REQUIRE(e >= 26);
    REQUIRE(r.publishes[1].topic == "bare");
    REQUIRE(c->stats().dropped_expired == 1);
    stop_client(c);
}

TEST_CASE("MQTT 5: outgoing topic aliases replace repeated topics, least recently used first", "[integration][mqtt5][alias]") {
    REQUIRE_V5();
    ScriptBroker sb { accepting({ 0x22, 0, 2 }) }; // Topic Alias Maximum 2
    IoThread t;
    std::atomic<bool> connected { false };
    ClientCallbacks cb;
    cb.on_connect = [&](bool) { connected = true; };
    auto o = local_options(sb.port_str(), "alias-out");
    o.topic_aliases_out = 8; // limited to the broker's 2
    auto c = TcpClient::create(t.io, o, cb);
    c->start();
    REQUIRE(wait_for([&] { return connected.load(); }));
    const char* topics[] { "a/1", "a/1", "b/2", "a/1", "c/3", "c/3", "b/2" };
    int k = 0;
    for (const char* tp : topics) {
        const std::uint8_t qos = k % 2 ? 1 : 0;
        REQUIRE(c->publish(tp, std::to_string(k), qos) == PublishResult::Queued);
        ++k;
        REQUIRE(c->wait_until_drained(5s)); // one at a time, so the order of aliasing is fixed
    }
    REQUIRE(wait_for([&] { return publish_count(sb) == 7; }));
    Received r { sb };
    struct Want {
        std::string_view topic; // empty: alias only
        std::uint16_t alias;
    };
    const Want want[] {
        { "a/1", 1 }, // new: a/1 -> 1
        { "", 1 },    // reused
        { "b/2", 2 }, // new: b/2 -> 2
        { "", 1 },    // a/1 again
        { "c/3", 2 }, // new: replaces b/2, the least recently used
        { "", 2 },    // c/3 again
        { "b/2", 1 }, // b/2 is gone: it takes a/1's alias
    };
    for (std::size_t i = 0; i < 7; ++i) {
        INFO("publish " << i);
        REQUIRE(r.publishes[i].topic == want[i].topic);
        REQUIRE(r.publishes[i].topic_alias == want[i].alias);
        REQUIRE(std::string(reinterpret_cast<const char*>(r.publishes[i].payload.data()), r.publishes[i].payload.size()) == std::to_string(i));
    }
    stop_client(c);
}

TEST_CASE("MQTT 5: aliases restart with each connection, and nothing is lost through mosquitto", "[integration][mqtt5][alias]") {
    REQUIRE_BROKER();
    REQUIRE_V5();
    Broker broker; // mosquitto allows 10 aliases from a client
    IoThread t;
    std::atomic<int> subacks { 0 };
    std::mutex m;
    std::vector<std::string> got;
    ClientCallbacks cb;
    cb.on_suback = [&](std::uint64_t, std::string_view, bool) { ++subacks; };
    cb.on_message = [&](const Message& msg) {
        std::lock_guard l { m };
        got.emplace_back(std::string { msg.topic } + ":" + std::string { msg.payload_view() });
    };
    auto o = local_options(broker.port_str(), "alias-real");
    o.topic_aliases_out = 3;
    o.reconnect_delay_min = 50ms;
    o.overflow = OverflowPolicy::Block; // nothing may be dropped
    auto c = TcpClient::create(t.io, o, cb);
    c->start();
    c->subscribe("al/#", 1);
    REQUIRE(wait_for([&] { return subacks.load() == 1; }));
    std::vector<std::string> want;
    for (int round = 0; round < 3; ++round) {
        for (int k = 0; k < 300; ++k) {
            const std::string tp = "al/" + std::to_string(k % 5); // 5 topics, 3 aliases
            const std::string pl = std::to_string(round) + "." + std::to_string(k);
            REQUIRE(c->publish(tp, pl, 1) == PublishResult::Queued);
            want.push_back(tp + ":" + pl);
        }
        REQUIRE(c->wait_until_drained(10s));
        if (round < 2) {
            broker.restart(); // a new connection: the broker forgot every alias
            REQUIRE(wait_for([&] { return c->stats().connects == static_cast<std::uint64_t>(round + 2); }));
            REQUIRE(wait_for([&] { return c->active_subscriptions() == 1; }));
        }
    }
    REQUIRE(wait_for([&] {
        std::lock_guard l { m };
        return got.size() >= want.size();
    }));
    std::lock_guard l { m };
    for (const auto& w : want) // every message arrived with its own topic
        REQUIRE(std::find(got.begin(), got.end(), w) != got.end());
    stop_client(c);
}

TEST_CASE("MQTT 5: incoming topic aliases are resolved, and misuse drops the connection", "[integration][mqtt5][alias]") {
    REQUIRE_V5();
    // PUBLISH QoS 0 with a topic (may be empty) and a topic alias.
    const auto pub = [](std::string_view topic_name, std::uint16_t alias, char payload) {
        Bytes b { static_cast<std::uint8_t>(topic_name.size() >> 8), static_cast<std::uint8_t>(topic_name.size()) };
        b.insert(b.end(), topic_name.begin(), topic_name.end());
        b.insert(b.end(), { 3, 0x23, static_cast<std::uint8_t>(alias >> 8), static_cast<std::uint8_t>(alias), static_cast<std::uint8_t>(payload) });
        return ScriptBroker::packet(0x30, b);
    };
    struct Case {
        const char* what;
        Bytes stream;
        std::vector<std::string> want; // topic:payload
        int error = 0;                 // reason code the connection is dropped with, if any
    };
    const Case cases[] {
        { "defined, then used, then redefined",
            ScriptBroker::cat({ pub("s/1", 1, 'a'), pub("", 1, 'b'), pub("s/2", 2, 'c'), pub("", 2, 'd'), pub("s/3", 1, 'e'), pub("", 1, 'f') }),
            { "s/1:a", "s/1:b", "s/2:c", "s/2:d", "s/3:e", "s/3:f" } },
        { "used before it was defined", ScriptBroker::cat({ pub("s/1", 1, 'a'), pub("", 2, 'b') }), { "s/1:a" }, 0x82 },
        { "above our Topic Alias Maximum", pub("s/1", 3, 'a'), {}, 0x94 },
        { "a topic too long to keep, then its alias used",
            ScriptBroker::cat({ pub(std::string(40, 'x'), 1, 'a'), pub("", 1, 'b') }), { std::string(40, 'x') + ":a" }, 0x82 },
    };
    for (const auto& k : cases) {
        INFO(k.what);
        ScriptBroker sb { [&](const ScriptBroker::Packet& p) -> ScriptBroker::Reply {
            if (p.type == codec::PacketType::CONNECT)
                return { ScriptBroker::cat({ ScriptBroker::packet(0x20, { 0, 0, 0 }), k.stream }) };
            return {};
        } };
        IoThread t;
        std::mutex m;
        std::vector<std::string> got;
        std::atomic<int> lost { 0 };
        boost::system::error_code first_error;
        ClientCallbacks cb;
        cb.on_message = [&](const Message& msg) {
            std::lock_guard l { m };
            got.emplace_back(std::string { msg.topic } + ":" + std::string { msg.payload_view() });
        };
        cb.on_connection_lost = [&](const boost::system::error_code& ec) {
            std::lock_guard l { m };
            if (lost++ == 0)
                first_error = ec;
        };
        auto o = local_options(sb.port_str(), "alias-in");
        o.topic_aliases_in = 2;
        o.topic_alias_length = 32;
        auto c = TcpClient::create(t.io, o, cb);
        c->start();
        if (k.error) {
            REQUIRE(wait_for([&] { return lost.load() > 0; }));
            std::lock_guard l { m };
            REQUIRE(first_error == boost::system::error_code { k.error, reason_category() });
        } else {
            REQUIRE(wait_for([&] {
                std::lock_guard l { m };
                return got.size() == k.want.size();
            }));
        }
        stop_client(c);
        std::lock_guard l { m };
        REQUIRE(got == k.want);
        // We told the broker how many aliases it may use.
        const auto conn = sb.received().at(0);
        std::size_t pos = 10;
        const auto props = codec::v5::read_properties(conn.body, pos, codec::v5::Context::connect);
        REQUIRE(props->find(codec::v5::PropertyId::topic_alias_maximum)->integer == 2);
    }
}
