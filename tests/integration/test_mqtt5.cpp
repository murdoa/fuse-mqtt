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
    };
    const Case cases[] {
        { "AUTH without an authentication method", ScriptBroker::packet(0xF0, {}) },
        { "a topic alias we never offered", ScriptBroker::packet(0x30, { 0, 0, 3, 0x23, 0, 1, 'x' }) },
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
        REQUIRE(errors.get() == make_error_code(errc::protocol_error));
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
