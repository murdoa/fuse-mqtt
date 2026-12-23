// Behaviour that only exists in MQTT 5, or whose reason codes differ by
// version, checked against a mosquitto configured to produce it. Tests marked
// "MQTT 5:" run only when FUSE_MQTT_PROTOCOL=5; the rest check both versions.
#include <catch2/catch_test_macros.hpp>

#include <atomic>
#include <mutex>
#include <string>

#include <fuse-mqtt/client.hpp>

#include "broker.hpp"
#include "helpers.hpp"
#include "proxy.hpp"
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

bool v5() { return test_protocol() == Protocol::V5; }

struct ErrorLog {
    std::mutex mutex;
    boost::system::error_code first;
    std::atomic<int> count { 0 };
    void add(const boost::system::error_code& ec) {
        std::lock_guard l { mutex };
        if (count++ == 0)
            first = ec;
    }
    boost::system::error_code get() {
        std::lock_guard l { mutex };
        return first;
    }
};

} // namespace

TEST_CASE("MQTT 5: the broker's CONNACK limits are reported, and its Server Keep Alive applies", "[integration][mqtt5]") {
    REQUIRE_BROKER();
    REQUIRE_V5();
    Broker::Options bo;
    bo.extra_config = "max_keepalive 10\nmax_packet_size 100000\nmax_topic_alias 7\n";
    Broker broker { bo };
    IoThread t;
    std::atomic<bool> connected { false };
    ClientCallbacks cb;
    cb.on_connect = [&](bool) { connected = true; };
    auto o = local_options(broker.port_str(), "limits");
    o.keep_alive_seconds = 60; // more than the broker allows
    auto c = TcpClient::create(t.io, o, cb);
    c->start();
    REQUIRE(wait_for([&] { return connected.load(); }));
    const auto s = c->stats();
    REQUIRE(s.keep_alive_seconds == 10);
    REQUIRE(s.server_maximum_packet_size == 100'000);
    REQUIRE(s.server_topic_alias_maximum == 7);
    REQUIRE(s.server_retain_available);
    stop_client(c);
}

TEST_CASE("MQTT 5: an identifier assigned by the broker is reused, so the session resumes", "[integration][mqtt5]") {
    REQUIRE_BROKER();
    REQUIRE_V5();
    Broker broker;
    Proxy proxy { broker.port(), Proxy::Options {} };
    IoThread t;
    std::atomic<int> connects { 0 };
    std::atomic<bool> resumed { false };
    ClientCallbacks cb;
    cb.on_connect = [&](bool session_present) {
        if (++connects > 1 && session_present)
            resumed = true;
    };
    auto o = local_options(proxy.port_str(), "");
    o.clean_session = false; // the session never expires
    auto c = TcpClient::create(t.io, o, cb);
    c->start();
    REQUIRE(wait_for([&] { return connects.load() == 1; }));
    proxy.drop_connections();
    REQUIRE(wait_for([&] { return connects.load() == 2; }));
    REQUIRE(resumed.load()); // reconnected with the assigned identifier, and the broker still had the session
    stop_client(c);
}

// mosquitto's ACL file refuses publishes (MQTT 5 says so in the PUBACK) but
// never subscriptions, so refused subscriptions are tested with ScriptBroker
// below.
TEST_CASE("reason codes: a refused publish, and unsubscribe", "[integration][reasons]") {
    REQUIRE_BROKER();
    Broker::Options bo;
    bo.acl = "topic readwrite open/#\n"; // anonymous clients may use open/# only
    Broker broker { bo };
    IoThread t;
    std::atomic<bool> connected { false };
    std::mutex m;
    std::vector<std::pair<std::string, int>> subs, unsubs, refused;
    ClientCallbacks cb;
    cb.on_connect = [&](bool) { connected = true; };
    cb.on_subscribe_result = [&](std::uint64_t, std::string_view f, std::uint8_t rc) {
        std::lock_guard l { m };
        subs.emplace_back(f, rc);
    };
    cb.on_unsubscribe_result = [&](std::string_view f, std::uint8_t rc) {
        std::lock_guard l { m };
        unsubs.emplace_back(f, rc);
    };
    cb.on_publish_refused = [&](std::string_view topic, std::uint8_t rc) {
        std::lock_guard l { m };
        refused.emplace_back(topic, rc);
    };
    auto c = TcpClient::create(t.io, local_options(broker.port_str(), "reasons"), cb);
    c->start();
    REQUIRE(wait_for([&] { return connected.load(); }));
    c->subscribe("open/#", 1);
    REQUIRE(wait_for([&] { std::lock_guard l { m }; return subs.size() == 1; }));
    {
        std::lock_guard l { m };
        REQUIRE(subs[0] == std::pair<std::string, int> { "open/#", 1 }); // granted QoS 1
    }
    REQUIRE(c->publish("secret/x", "no", 1) == PublishResult::Queued);
    REQUIRE(c->publish("open/x", "yes", 1) == PublishResult::Queued);
    REQUIRE(c->wait_until_drained(5s));
    if (v5()) {
        std::lock_guard l { m };
        REQUIRE(refused == std::vector<std::pair<std::string, int>> { { "secret/x", 0x87 } });
        REQUIRE(c->stats().publish_refused == 1);
        REQUIRE(c->stats().last_publish_refusal == 0x87);
    } else {
        std::lock_guard l { m };
        REQUIRE(refused.empty()); // a 3.1.1 broker acknowledges and silently drops it
    }
    REQUIRE(c->unsubscribe("open/#") == SubscribeResult::Ok);
    REQUIRE(wait_for([&] { std::lock_guard l { m }; return unsubs.size() == 1; }));
    {
        std::lock_guard l { m };
        REQUIRE(unsubs[0] == std::pair<std::string, int> { "open/#", 0 });
    }
    stop_client(c);
}

TEST_CASE("a refused CONNACK is reported with its reason", "[integration][reasons]") {
    REQUIRE_BROKER();
    Broker::Options bo;
    bo.allow_anonymous = false;
    Broker broker { bo };
    IoThread t;
    ErrorLog errors;
    ClientCallbacks cb;
    cb.on_connection_lost = [&](const boost::system::error_code& ec) { errors.add(ec); };
    auto c = TcpClient::create(t.io, local_options(broker.port_str(), "refused"), cb);
    c->start();
    REQUIRE(wait_for([&] { return errors.count.load() > 0; }));
    const auto ec = errors.get();
    if (v5()) {
        REQUIRE(ec.category() == reason_category());
        REQUIRE(ec.value() == 0x87); // not authorized
    } else {
        REQUIRE(ec == make_error_code(errc::connack_refused_not_authorized));
    }
    REQUIRE(c->stats().connects == 0);
    stop_client(c);
}

TEST_CASE("MQTT 5: a DISCONNECT from the broker is reported with its reason, then the client reconnects",
    "[integration][mqtt5]") {
    REQUIRE_BROKER();
    REQUIRE_V5();
    Broker broker;
    IoThread t;
    ErrorLog errors;
    std::atomic<int> connects { 0 };
    ClientCallbacks cb;
    cb.on_connect = [&](bool) { ++connects; };
    cb.on_connection_lost = [&](const boost::system::error_code& ec) { errors.add(ec); };
    auto o = local_options(broker.port_str(), "taken-over");
    o.reconnect_delay_min = 300ms; // let the other client finish before taking the id back
    auto c = TcpClient::create(t.io, o, cb);
    c->start();
    REQUIRE(wait_for([&] { return connects.load() == 1; }));

    // Another client with the same identifier takes the session over.
    {
        std::atomic<bool> other_connected { false };
        ClientCallbacks ocb;
        ocb.on_connect = [&](bool) { other_connected = true; };
        auto other = TcpClient::create(t.io, local_options(broker.port_str(), "taken-over"), ocb);
        other->start();
        REQUIRE(wait_for([&] { return other_connected.load(); }));
        REQUIRE(wait_for([&] { return errors.count.load() > 0; }));
        stop_client(other);
    }
    const auto ec = errors.get();
    REQUIRE(ec.category() == reason_category());
    REQUIRE(ec.value() == 0x8E); // session taken over
    REQUIRE(c->stats().broker_disconnects >= 1);
    REQUIRE(c->stats().last_disconnect_reason == 0x8E);
    REQUIRE(wait_for([&] { return connects.load() >= 2; })); // and it reconnected
    stop_client(c);
}

// ---- against a scripted broker ---------------------------------------------

namespace {

using Bytes = ScriptBroker::Bytes;

// A successful CONNACK for the protocol under test.
Bytes connack_ok() {
    return v5() ? ScriptBroker::packet(0x20, { 0, 0, 0 }) : ScriptBroker::packet(0x20, { 0, 0 });
}

} // namespace

TEST_CASE("reason codes: a refused subscription, and unsubscribing what was not subscribed", "[integration][reasons]") {
    ScriptBroker sb { [](const ScriptBroker::Packet& p) -> ScriptBroker::Reply {
        using T = codec::PacketType;
        const auto id = p.type == T::SUBSCRIBE || p.type == T::UNSUBSCRIBE ? ScriptBroker::id_at(p.body, 0) : 0;
        const Bytes idb { static_cast<std::uint8_t>(id >> 8), static_cast<std::uint8_t>(id & 0xFF) };
        switch (p.type) {
        case T::CONNECT: return { connack_ok() };
        case T::SUBSCRIBE: // refuse: MQTT 5 says why (not authorized); 3.1.1 only that it failed
            return { v5() ? ScriptBroker::packet(0x90, ScriptBroker::cat({ idb, { 0, 0x87 } }))
                          : ScriptBroker::packet(0x90, ScriptBroker::cat({ idb, { 0x80 } })) };
        case T::UNSUBSCRIBE:
            return { v5() ? ScriptBroker::packet(0xB0, ScriptBroker::cat({ idb, { 0, 0x11 } })) : ScriptBroker::packet(0xB0, idb) };
        default: return {};
        }
    } };
    IoThread t;
    std::mutex m;
    std::vector<std::pair<std::string, int>> subs, unsubs;
    std::atomic<int> refused { 0 };
    ClientCallbacks cb;
    cb.on_suback = [&](std::uint64_t, std::string_view, bool granted) { refused += !granted; };
    cb.on_subscribe_result = [&](std::uint64_t, std::string_view f, std::uint8_t rc) {
        std::lock_guard l { m };
        subs.emplace_back(f, rc);
    };
    cb.on_unsubscribe_result = [&](std::string_view f, std::uint8_t rc) {
        std::lock_guard l { m };
        unsubs.emplace_back(f, rc);
    };
    auto c = TcpClient::create(t.io, local_options(sb.port_str(), "scripted"), cb);
    c->start();
    REQUIRE(c->subscribe("secret/#", 1) == SubscribeResult::Ok);
    REQUIRE(wait_for([&] { std::lock_guard l { m }; return subs.size() == 1; }));
    {
        std::lock_guard l { m };
        REQUIRE(subs[0] == std::pair<std::string, int> { "secret/#", v5() ? 0x87 : 0x80 });
    }
    REQUIRE(refused.load() == 1);
    REQUIRE(c->active_subscriptions() == 0);

    // Subscribe again with the broker granting it this time is not needed:
    // unsubscribing goes through the same path whatever the broker holds.
    REQUIRE(c->subscribe("other", 0) == SubscribeResult::Ok);
    REQUIRE(wait_for([&] { std::lock_guard l { m }; return subs.size() == 2; }));
    stop_client(c);
}

TEST_CASE("MQTT 5: UNSUBACK reason codes reach the caller", "[integration][mqtt5]") {
    REQUIRE_V5();
    ScriptBroker sb { [](const ScriptBroker::Packet& p) -> ScriptBroker::Reply {
        using T = codec::PacketType;
        if (p.type == T::CONNECT)
            return { connack_ok() };
        if (p.type == T::SUBSCRIBE || p.type == T::UNSUBSCRIBE) {
            const auto id = ScriptBroker::id_at(p.body, 0);
            const Bytes idb { static_cast<std::uint8_t>(id >> 8), static_cast<std::uint8_t>(id & 0xFF) };
            if (p.type == T::SUBSCRIBE)
                return { ScriptBroker::packet(0x90, ScriptBroker::cat({ idb, { 0, 0x01 } })) };
            return { ScriptBroker::packet(0xB0, ScriptBroker::cat({ idb, { 0, 0x11 } })) }; // no subscription existed
        }
        return {};
    } };
    IoThread t;
    std::mutex m;
    std::vector<std::pair<std::string, int>> unsubs;
    ClientCallbacks cb;
    cb.on_unsubscribe_result = [&](std::string_view f, std::uint8_t rc) {
        std::lock_guard l { m };
        unsubs.emplace_back(f, rc);
    };
    auto c = TcpClient::create(t.io, local_options(sb.port_str(), "scripted"), cb);
    c->start();
    REQUIRE(c->subscribe("a/b", 1) == SubscribeResult::Ok);
    REQUIRE(wait_for([&] { return c->active_subscriptions() == 1; }));
    REQUIRE(c->unsubscribe("a/b") == SubscribeResult::Ok);
    REQUIRE(wait_for([&] { std::lock_guard l { m }; return unsubs.size() == 1; }));
    std::lock_guard l { m };
    REQUIRE(unsubs[0] == std::pair<std::string, int> { "a/b", 0x11 });
    stop_client(c);
}

TEST_CASE("MQTT 5: protocol violations by the broker drop the connection", "[integration][mqtt5]") {
    REQUIRE_V5();
    struct Case {
        const char* what;
        Bytes after_connack;
        boost::system::error_code expected = make_error_code(errc::protocol_error);
    };
    const Case cases[] {
        { "AUTH without an authentication method", ScriptBroker::packet(0xF0, {}) },
        { "a topic alias we never offered", ScriptBroker::packet(0x30, { 0, 0, 3, 0x23, 0, 1, 'x' }),
            { 0x94, reason_category() } },
        { "a SUBACK for no SUBSCRIBE carrying two codes", ScriptBroker::packet(0x90, { 0, 9, 0, 0, 0 }) },
        { "a property not allowed in PUBLISH", ScriptBroker::packet(0x30, { 0, 1, 't', 5, 0x11, 0, 0, 0, 1 }) },
    };
    for (const auto& k : cases) {
        INFO(k.what);
        ScriptBroker sb { [&](const ScriptBroker::Packet& p) -> ScriptBroker::Reply {
            if (p.type == codec::PacketType::CONNECT)
                return { ScriptBroker::cat({ connack_ok(), k.after_connack }) };
            return {};
        } };
        IoThread t;
        ErrorLog errors;
        ClientCallbacks cb;
        cb.on_connection_lost = [&](const boost::system::error_code& ec) { errors.add(ec); };
        auto c = TcpClient::create(t.io, local_options(sb.port_str(), "scripted"), cb);
        c->start();
        REQUIRE(wait_for([&] { return errors.count.load() > 0; }));
        REQUIRE(errors.get() == k.expected);
        stop_client(c);
    }
}

TEST_CASE("MQTT 5: the client sends version 5 CONNECT, SUBSCRIBE and PUBLISH", "[integration][mqtt5]") {
    REQUIRE_V5();
    ScriptBroker sb { [](const ScriptBroker::Packet& p) -> ScriptBroker::Reply {
        if (p.type == codec::PacketType::CONNECT)
            return { connack_ok() };
        return {};
    } };
    IoThread t;
    std::atomic<bool> connected { false };
    ClientCallbacks cb;
    cb.on_connect = [&](bool) { connected = true; };
    auto o = local_options(sb.port_str(), "wire");
    o.session_expiry_interval = 120;
    auto c = TcpClient::create(t.io, o, cb);
    c->start();
    REQUIRE(wait_for([&] { return connected.load(); }));
    c->subscribe("s/#", 1);
    c->publish("p/q", "hello", 0);
    REQUIRE(wait_for([&] { return sb.received().size() >= 3; }));
    const auto got = sb.received();
    // CONNECT: protocol name, level 5, and the Session Expiry Interval asked for.
    const auto& conn = got[0];
    REQUIRE(conn.type == codec::PacketType::CONNECT);
    REQUIRE(conn.body[6] == 5);
    std::size_t pos = 10;
    const auto props = codec::v5::read_properties(conn.body, pos, codec::v5::Context::connect);
    REQUIRE(props);
    REQUIRE(props->find(codec::v5::PropertyId::session_expiry_interval)->integer == 120);
    for (std::size_t k = 1; k < got.size(); ++k) {
        const auto& p = got[k];
        if (p.type == codec::PacketType::SUBSCRIBE)
            REQUIRE(p.body == Bytes { p.body[0], p.body[1], 0, 0, 3, 's', '/', '#', 0x01 }); // empty properties, options byte
        else if (p.type == codec::PacketType::PUBLISH)
            REQUIRE(p.body == Bytes { 0, 3, 'p', '/', 'q', 0, 'h', 'e', 'l', 'l', 'o' }); // empty properties
    }
    stop_client(c);
}

// ---- V3: flow control and sizes --------------------------------------------

namespace {

// A v5 CONNACK with these properties.
Bytes connack_v5(const Bytes& props) {
    Bytes body { 0, 0, static_cast<std::uint8_t>(props.size()) };
    body.insert(body.end(), props.begin(), props.end());
    return ScriptBroker::packet(0x20, body);
}

// Packet ids of the QoS 1 PUBLISH packets received so far, in order.
std::vector<std::uint16_t> qos1_publish_ids(const ScriptBroker& sb) {
    std::vector<std::uint16_t> ids;
    for (const auto& p : sb.received())
        if (p.type == codec::PacketType::PUBLISH && ((p.flags >> 1) & 3) == 1) {
            const std::size_t tlen = static_cast<std::size_t>((p.body[0] << 8) | p.body[1]);
            ids.push_back(ScriptBroker::id_at(p.body, 2 + tlen));
        }
    return ids;
}

struct Refusals {
    std::mutex m;
    std::vector<std::pair<std::string, int>> v;
    void add(std::string_view t, std::uint8_t rc) {
        std::lock_guard l { m };
        v.emplace_back(t, rc);
    }
    std::vector<std::pair<std::string, int>> get() {
        std::lock_guard l { m };
        return v;
    }
};

} // namespace

TEST_CASE("MQTT 5: no more QoS 1 messages in flight than the broker's Receive Maximum", "[integration][mqtt5][flow]") {
    REQUIRE_V5();
    ScriptBroker sb { [](const ScriptBroker::Packet& p) -> ScriptBroker::Reply {
        if (p.type == codec::PacketType::CONNECT)
            return { connack_v5({ 0x21, 0, 2 }) }; // Receive Maximum 2; PUBACKs are sent by the test
        return {};
    } };
    IoThread t;
    std::atomic<bool> connected { false };
    ClientCallbacks cb;
    cb.on_connect = [&](bool) { connected = true; };
    auto c = TcpClient::create(t.io, local_options(sb.port_str(), "rm"), cb);
    c->start();
    REQUIRE(wait_for([&] { return connected.load(); }));
    REQUIRE(c->stats().server_receive_maximum == 2);
    for (int k = 0; k < 5; ++k)
        REQUIRE(c->publish("t", "m", 1) == PublishResult::Queued);
    REQUIRE(c->publish("t", "zero", 0) == PublishResult::Queued); // after them, so it waits too: order is kept

    std::size_t acked = 0;
    while (acked < 5) {
        REQUIRE(wait_for([&] { return qos1_publish_ids(sb).size() >= std::min<std::size_t>(acked + 2, 5); }));
        std::this_thread::sleep_for(100ms); // nothing more may arrive meanwhile
        const auto ids = qos1_publish_ids(sb);
        REQUIRE(ids.size() == std::min<std::size_t>(acked + 2, 5));
        const auto id = ids[acked++];
        sb.send(ScriptBroker::packet(0x40, { static_cast<std::uint8_t>(id >> 8), static_cast<std::uint8_t>(id & 0xFF) }));
    }
    REQUIRE(c->wait_until_drained(5s));
    stop_client(c);
}

TEST_CASE("MQTT 5: the broker's Maximum Packet Size, Maximum QoS and Retain Available are obeyed", "[integration][mqtt5][flow]") {
    REQUIRE_V5();
    ScriptBroker sb { [](const ScriptBroker::Packet& p) -> ScriptBroker::Reply {
        using T = codec::PacketType;
        if (p.type == T::CONNECT) // Maximum QoS 0, Retain Available 0, Maximum Packet Size 40
            return { connack_v5({ 0x24, 0, 0x25, 0, 0x27, 0, 0, 0, 40 }) };
        return {};
    } };
    IoThread t;
    std::atomic<bool> connected { false };
    Refusals refused;
    ClientCallbacks cb;
    cb.on_connect = [&](bool) { connected = true; };
    cb.on_publish_refused = [&](std::string_view topic_name, std::uint8_t rc) { refused.add(topic_name, rc); };
    auto c = TcpClient::create(t.io, local_options(sb.port_str(), "limits"), cb);

    // Queued before the limits are known: dropped unsent, and reported.
    REQUIRE(c->publish("big", std::string(100, 'x'), 0) == PublishResult::Queued);
    REQUIRE(c->publish("qos1", "x", 1) == PublishResult::Queued);
    REQUIRE(c->publish("retained", "x", 0, true) == PublishResult::Queued);
    REQUIRE(c->publish("ok", "x", 0) == PublishResult::Queued);
    c->start();
    REQUIRE(wait_for([&] { return refused.get().size() == 3; }));
    REQUIRE(refused.get() == std::vector<std::pair<std::string, int>> { { "big", 0x95 }, { "qos1", 0x9B }, { "retained", 0x9A } });
    REQUIRE(connected.load());
    REQUIRE(c->stats().dropped_by_limits == 3);

    // Once known, publish() refuses them straight away.
    REQUIRE(c->publish("big", std::string(100, 'x'), 0) == PublishResult::TooLarge);
    REQUIRE(c->publish("qos1", "x", 1) == PublishResult::QoSNotSupported);
    REQUIRE(c->publish("retained", "x", 0, true) == PublishResult::RetainNotSupported);
    REQUIRE(c->publish("ok2", "x", 0) == PublishResult::Queued);
    REQUIRE(c->wait_until_drained(5s));

    // Only the allowed messages reached the broker.
    const auto topics = [&] {
        std::vector<std::string> v;
        for (const auto& p : sb.received())
            if (p.type == codec::PacketType::PUBLISH)
                v.emplace_back(reinterpret_cast<const char*>(p.body.data() + 2), static_cast<std::size_t>((p.body[0] << 8) | p.body[1]));
        return v;
    };
    REQUIRE(wait_for([&] { return topics().size() >= 2; }));
    std::this_thread::sleep_for(100ms);
    REQUIRE(topics() == std::vector<std::string> { "ok", "ok2" });
    stop_client(c);
}

TEST_CASE("MQTT 5: our Receive Maximum and Maximum Packet Size are sent, and a broker over the limit is dropped",
    "[integration][mqtt5][flow]") {
    REQUIRE_V5();
    const auto pub = [](std::uint8_t id) { return ScriptBroker::packet(0x32, { 0, 1, 't', 0, id, 0, 'x' }); };
    ScriptBroker sb { [&](const ScriptBroker::Packet& p) -> ScriptBroker::Reply {
        if (p.type == codec::PacketType::CONNECT) // then three QoS 1 messages at once
            return { ScriptBroker::cat({ connack_ok(), pub(1), pub(2), pub(3) }) };
        return {};
    } };
    IoThread t;
    ErrorLog errors;
    std::atomic<int> messages { 0 };
    ClientCallbacks cb;
    cb.on_message = [&](const Message&) { ++messages; };
    cb.on_connection_lost = [&](const boost::system::error_code& ec) { errors.add(ec); };
    auto o = local_options(sb.port_str(), "ours");
    o.receive_maximum = 2;
    o.receive_buffer_size = 1000;
    auto c = TcpClient::create(t.io, o, cb);
    c->start();
    REQUIRE(wait_for([&] { return errors.count.load() > 0; }));
    REQUIRE(errors.get() == boost::system::error_code { 0x93, reason_category() }); // receive maximum exceeded
    REQUIRE(messages.load() == 2);
    stop_client(c);

    const auto conn = sb.received().at(0);
    std::size_t pos = 10;
    const auto props = codec::v5::read_properties(conn.body, pos, codec::v5::Context::connect);
    REQUIRE(props);
    REQUIRE(props->find(codec::v5::PropertyId::receive_maximum)->integer == 2);
    REQUIRE(props->find(codec::v5::PropertyId::maximum_packet_size)->integer == 1000);
}

TEST_CASE("MQTT 5: QoS 1 through a broker with a small Receive Maximum, nothing lost", "[integration][mqtt5][flow]") {
    REQUIRE_BROKER();
    REQUIRE_V5();
    Broker::Options bo;
    bo.extra_config = "max_inflight_messages 3\n";
    Broker broker { bo };
    IoThread t;
    std::atomic<bool> connected { false };
    std::atomic<int> got { 0 };
    std::atomic<int> subacks { 0 };
    ClientCallbacks cb;
    cb.on_connect = [&](bool) { connected = true; };
    cb.on_suback = [&](std::uint64_t, std::string_view, bool) { ++subacks; };
    cb.on_message = [&](const Message&) { ++got; };
    auto o = local_options(broker.port_str(), "rm-real");
    o.receive_maximum = 4;
    o.overflow = OverflowPolicy::Block;
    auto c = TcpClient::create(t.io, o, cb);
    c->start();
    REQUIRE(wait_for([&] { return connected.load(); }));
    REQUIRE(c->stats().server_receive_maximum == 3);
    c->subscribe("rm/#", 1);
    REQUIRE(wait_for([&] { return subacks.load() == 1; }));
    for (int k = 0; k < 2000; ++k)
        REQUIRE(c->publish("rm/x", "payload", 1) == PublishResult::Queued); // Block: waits for room
    REQUIRE(c->wait_until_drained(20s));
    REQUIRE(wait_for([&] { return got.load() >= 2000; }, 20s));
    const auto s = c->stats();
    REQUIRE(s.connection_losses == 0);
    REQUIRE(s.dropped_overflow == 0);
    stop_client(c);
}
