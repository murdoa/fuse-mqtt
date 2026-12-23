#include <catch2/catch_test_macros.hpp>

#include <array>
#include <atomic>
#include <cstdio>
#include <cstring>
#include <mutex>
#include <set>
#include <string>
#include <thread>
#include <vector>

#include <fuse-mqtt/client.hpp>

#include "alloc_counter.hpp"
#include "broker.hpp"
#include "helpers.hpp"
#include "proxy.hpp"

using namespace fusemqtt;
using namespace std::chrono_literals;

#define REQUIRE_BROKER()                       \
    if (!Broker::available())                  \
        SKIP("mosquitto not available");

namespace {

// Encodes a sequence number into a fixed 8-byte payload without allocating.
std::array<std::uint8_t, 8> seq_payload(std::uint64_t n) {
    std::array<std::uint8_t, 8> p {};
    std::memcpy(p.data(), &n, sizeof n);
    return p;
}

std::uint64_t seq_of(const Message& m) {
    std::uint64_t n = 0;
    if (m.payload.size() == sizeof n)
        std::memcpy(&n, m.payload.data(), sizeof n);
    return n;
}

// Records which sequence numbers arrived.
struct SeqSink {
    std::mutex mutex;
    std::vector<std::uint8_t> seen;
    std::atomic<std::uint64_t> unique { 0 };
    std::atomic<std::uint64_t> total { 0 };

    explicit SeqSink(std::size_t n)
        : seen(n, 0) { }

    void add(std::uint64_t n) {
        total.fetch_add(1);
        std::lock_guard lock { mutex };
        if (n < seen.size() && !seen[n]) {
            seen[n] = 1;
            unique.fetch_add(1);
        }
    }
};

std::shared_ptr<TcpClient> make_sink_client(IoThread& t, const std::string& port, const std::string& id, SeqSink& sink,
    std::atomic<int>* subacks = nullptr, bool clean = true) {
    auto o = local_options(port, id);
    o.clean_session = clean;
    o.outbound_slots = 64;
    ClientCallbacks cb;
    cb.on_message = [&sink](const Message& m) { sink.add(seq_of(m)); };
    if (subacks)
        cb.on_suback = [subacks](std::uint64_t, std::string_view, bool granted) {
            if (granted)
                subacks->fetch_add(1);
        };
    return TcpClient::create(t.io, o, cb);
}

} // namespace

TEST_CASE("connect, publish and receive own messages", "[integration]") {
    REQUIRE_BROKER();
    Broker broker;
    IoThread t;
    std::atomic<int> received { 0 };
    std::atomic<bool> connected { false };
    ClientCallbacks cb;
    cb.on_connect = [&](bool) { connected = true; };
    cb.on_message = [&](const Message& m) {
        if (m.topic == "basic/x" && m.payload_view() == "hello" && m.matched && m.tag == 5)
            received.fetch_add(1);
    };
    auto c = TcpClient::create(t.io, local_options(broker.port_str(), "basic"), cb);
    c->start();
    REQUIRE(wait_for([&] { return connected.load(); }));
    REQUIRE(c->subscribe("basic/#", 1, 5) == SubscribeResult::Ok);
    REQUIRE(wait_for([&] { return c->active_subscriptions() == 1; }));
    REQUIRE(c->publish("basic/x", "hello", 0) == PublishResult::Queued);
    REQUIRE(c->publish("basic/x", "hello", 1) == PublishResult::Queued);
    REQUIRE(wait_for([&] { return received.load() == 2; }));
    REQUIRE(c->wait_until_drained(5s));
    REQUIRE(c->stats().acked == 1);

    SECTION("invalid input is rejected without touching the queue") {
        REQUIRE(c->publish("a/+", "x") == PublishResult::InvalidTopic);
        REQUIRE(c->publish("", "x") == PublishResult::InvalidTopic);
        REQUIRE(c->publish("a", "x", 2) == PublishResult::InvalidQoS);
        REQUIRE(c->publish("a", std::string(2000, 'x')) == PublishResult::TooLarge);
        REQUIRE(c->subscribe("a/#/b") == SubscribeResult::InvalidFilter);
    }
    SECTION("unsubscribe stops delivery") {
        REQUIRE(c->unsubscribe("basic/#") == SubscribeResult::Ok);
        REQUIRE(wait_for([&] { return c->active_subscriptions() == 0; }));
        std::this_thread::sleep_for(100ms);
        c->publish("basic/x", "hello", 1);
        REQUIRE(c->wait_until_drained(5s));
        std::this_thread::sleep_for(200ms);
        REQUIRE(received.load() == 2);
    }
    stop_client(c);
}

TEST_CASE("message views stay intact for the whole callback, whatever it calls", "[integration][views]") {
    // on_message gets views into the receive buffer. Nothing may write to
    // that buffer until the callback returns, even if the callback publishes,
    // subscribes, reads stats or takes long enough for more data to arrive.
    // A small receive buffer makes the client reuse and compact it constantly.
    REQUIRE_BROKER();
    Broker broker;
    IoThread t;
    constexpr int N = 2000;
    std::atomic<int> received { 0 };
    std::atomic<int> damaged { 0 };
    std::atomic<bool> connected { false };
    std::shared_ptr<TcpClient> rx;
    ClientCallbacks cb;
    cb.on_connect = [&](bool) { connected = true; };
    cb.on_message = [&](const Message& m) {
        // Copy what was received, call into the client, wait, compare.
        std::array<char, 128> topic {};
        std::array<char, 128> payload {};
        const auto tn = std::min(m.topic.size(), topic.size());
        const auto pn = std::min(m.payload.size(), payload.size());
        std::memcpy(topic.data(), m.topic.data(), tn);
        std::memcpy(payload.data(), m.payload.data(), pn);
        rx->publish("views/echo", m.payload_view(), 1);
        rx->subscribe("views/unused", 0);
        (void)rx->stats();
        std::this_thread::sleep_for(50us); // let more packets reach the socket
        if (std::memcmp(topic.data(), m.topic.data(), tn) != 0 || std::memcmp(payload.data(), m.payload.data(), pn) != 0
            || m.payload_view().substr(0, m.topic.size()) != m.topic)
            damaged.fetch_add(1);
        received.fetch_add(1);
    };
    auto o = local_options(broker.port_str(), "views-rx");
    o.receive_buffer_size = 256;
    o.outbound_slots = 4096;
    rx = TcpClient::create(t.io, o, cb);
    rx->start();
    REQUIRE(wait_for([&] { return connected.load(); }));
    REQUIRE(rx->subscribe("views/in/#", 1) == SubscribeResult::Ok);
    REQUIRE(wait_for([&] { return rx->active_subscriptions() == 1; }));

    ClientCallbacks none;
    auto txo = local_options(broker.port_str(), "views-tx");
    txo.outbound_slots = N;
    auto tx = TcpClient::create(t.io, txo, none);
    tx->start();
    for (int k = 0; k < N; ++k) {
        // The payload starts with the topic, so a mix-up between messages shows.
        const std::string topic = "views/in/" + std::to_string(k);
        const std::string payload = topic + std::string(static_cast<std::size_t>(k % 60), char('a' + k % 26));
        REQUIRE(tx->publish(topic, payload, static_cast<std::uint8_t>(k % 2)) == PublishResult::Queued);
    }
    const bool all_received = wait_for([&] { return received.load() == N; }, 60s);
    REQUIRE(damaged.load() == 0);
    REQUIRE(all_received);
    REQUIRE(rx->wait_until_drained(10s));
    stop_client(tx);
    stop_client(rx);
}

TEST_CASE("no heap allocations after connect", "[integration][alloc]") {
    REQUIRE_BROKER();
    Broker broker;
    IoThread t;

    constexpr std::uint64_t N = 10'000;
    std::atomic<std::uint64_t> received0 { 0 };
    std::atomic<std::uint64_t> received1 { 0 };
    std::atomic<int> subacks { 0 };
    std::atomic<bool> connected { false };

    auto o = local_options(broker.port_str(), "alloc");
    o.outbound_slots = 1024;
    o.overflow = OverflowPolicy::Block;
    const bool v5 = o.protocol == Protocol::V5;
    if (v5)
        o.topic_aliases_out = 4; // MQTT 5: aliases and properties are allocation-free too
    ClientCallbacks cb;
    cb.on_connect = [&](bool) { connected = true; };
    cb.on_suback = [&](std::uint64_t, std::string_view, bool granted) { subacks += granted; };
    std::atomic<std::uint64_t> mismatched { 0 };
    cb.on_message = [&](const Message& m) {
        // Wildcard dispatch: each message must match its own subscription.
        if (!m.matched || m.tag != m.qos)
            mismatched.fetch_add(1, std::memory_order_relaxed);
        if (v5 && m.qos == 1) { // its properties came through
            int users = 0;
            m.for_each_user_property([&](std::string_view, std::string_view) { ++users; });
            if (m.content_type() != "text/plain" || users != 2 || !m.message_expiry())
                mismatched.fetch_add(1, std::memory_order_relaxed);
        }
        (m.qos == 0 ? received0 : received1).fetch_add(1, std::memory_order_relaxed);
    };
    auto c = TcpClient::create(t.io, o, cb);
    c->start();
    REQUIRE(wait_for([&] { return connected.load(); }));

    // Everything from here on must be allocation-free.
    const auto before = alloc_counter::snapshot();

    c->subscribe("alloc/+/q0", 0, 0); // single-level wildcard
    c->subscribe("alloc/q1/#", 1, 1); // multi-level wildcard
    const bool subscribed = wait_for([&] { return subacks.load() == 2; });
    const char payload[] = "payload-0123456789-payload-0123456789";
    const codec::v5::UserProperty ups[] { { "unit", "C" }, { "site", "roof" } };
    PublishOptions po;
    if (v5) {
        po.message_expiry = 600;
        po.content_type = "text/plain";
        po.user_properties = ups;
    }
    std::uint64_t ok = 0;
    for (std::uint64_t k = 0; k < N; ++k) {
        ok += queued(c->publish("alloc/sensor/q0", payload, 0));
        ok += queued(c->publish("alloc/q1/sensor/temp", payload, 1, false, po));
    }
    const bool all_received = wait_for([&] { return received0.load() >= N && received1.load() >= N; }, 60s);
    const bool drained = c->wait_until_drained(30s);

    const auto after = alloc_counter::snapshot();
    const auto stats = c->stats();

    std::printf("[alloc] %llu publishes, %llu+%llu received, %llu heap allocations (%s-level), %llu handler fallbacks\n",
        static_cast<unsigned long long>(ok), static_cast<unsigned long long>(received0.load()),
        static_cast<unsigned long long>(received1.load()),
        static_cast<unsigned long long>(after.allocations - before.allocations), alloc_counter::level_name(),
        static_cast<unsigned long long>(stats.handler_heap_fallbacks));

    REQUIRE(subscribed);
    REQUIRE(ok == 2 * N);
    REQUIRE(all_received);
    REQUIRE(drained);
    REQUIRE(after.allocations - before.allocations == 0);
    REQUIRE(stats.handler_heap_fallbacks == 0);
    REQUIRE(mismatched.load() == 0);
    stop_client(c);
}

TEST_CASE("memory does not grow while the broker is down", "[integration][ceiling]") {
    REQUIRE_BROKER();
    Broker broker;
    IoThread t;
    std::atomic<bool> connected { false };
    auto o = local_options(broker.port_str(), "ceiling");
    o.outbound_slots = 128;
    o.reconnect_delay_max = 100ms;
    ClientCallbacks cb;
    cb.on_connect = [&](bool) { connected = true; };
    cb.on_connection_lost = [&](const boost::system::error_code&) { connected = false; };
    auto c = TcpClient::create(t.io, o, cb);
    c->start();
    REQUIRE(wait_for([&] { return connected.load(); }));

    broker.kill();
    REQUIRE(wait_for([&] { return !connected.load(); }));
    std::this_thread::sleep_for(500ms); // a few failed reconnect attempts
    const auto before = alloc_counter::snapshot();

    const char payload[] = "reading";
    std::uint64_t dropped = 0;
    for (int k = 0; k < 50'000; ++k)
        dropped += c->publish("ceiling/x", payload, 1) == PublishResult::QueuedDroppedOldest;
    std::this_thread::sleep_for(2s); // ~20 more reconnect attempts

    const auto after = alloc_counter::snapshot();
    const auto s = c->stats();
    std::printf("[ceiling] live heap before %lld, after %lld bytes; %llu allocations made by reconnect attempts\n",
        static_cast<long long>(before.live_bytes), static_cast<long long>(after.live_bytes),
        static_cast<unsigned long long>(after.allocations - before.allocations));

    REQUIRE(s.queued == 128);
    REQUIRE(s.dropped_overflow == 50'000 - 128);
    REQUIRE(dropped == 50'000 - 128);
    // Reconnect attempts allocate transiently (DNS, sockets) but must not grow.
    REQUIRE(after.live_bytes - before.live_bytes < 16 * 1024);

    // The surviving 128 messages are delivered once the broker is back.
    broker.start();
    REQUIRE(wait_for([&] { return connected.load(); }));
    REQUIRE(c->wait_until_drained(10s));
    stop_client(c);
}

TEST_CASE("QoS 1: nothing lost across a graceful broker restart", "[integration][qos1]") {
    REQUIRE_BROKER();
    Broker::Options bo;
    bo.persistence = true;
    Broker broker { bo };
    IoThread t;

    constexpr std::uint64_t N = 5'000;
    SeqSink sink { N };
    std::atomic<int> subacks { 0 };
    auto sub = make_sink_client(t, broker.port_str(), "qos1-sub", sink, &subacks, false);
    sub->start();
    sub->subscribe("seq/#", 1);
    REQUIRE(wait_for([&] { return subacks.load() == 1; }));

    std::atomic<int> connects { 0 };
    std::atomic<bool> session_present_after_restart { false };
    auto o = local_options(broker.port_str(), "qos1-pub");
    o.clean_session = false;
    o.outbound_slots = 8192;
    ClientCallbacks cb;
    cb.on_connect = [&](bool sp) {
        if (connects.fetch_add(1) > 0)
            session_present_after_restart = sp;
    };
    auto pub = TcpClient::create(t.io, o, cb);
    pub->start();
    REQUIRE(wait_for([&] { return connects.load() == 1; }));

    for (std::uint64_t k = 0; k < N; ++k) {
        const auto p = seq_payload(k);
        REQUIRE(pub->publish("seq/a", p, 1) == PublishResult::Queued);
        if (k == N / 2)
            broker.restart(); // SIGTERM, persistence flushed, restart on the same port
    }
    REQUIRE(wait_for([&] { return connects.load() >= 2; }));
    REQUIRE(pub->wait_until_drained(30s));
    REQUIRE(wait_for([&] { return sink.unique.load() == N; }, 30s));
    REQUIRE(session_present_after_restart.load());
    std::printf("[qos1] %llu unique, %llu total deliveries (%llu duplicates), %llu resent\n",
        static_cast<unsigned long long>(sink.unique.load()), static_cast<unsigned long long>(sink.total.load()),
        static_cast<unsigned long long>(sink.total.load() - sink.unique.load()),
        static_cast<unsigned long long>(pub->stats().resent));
    stop_client(pub);
    stop_client(sub);
}

TEST_CASE("subscriptions are restored when the broker loses the session", "[integration][resubscribe]") {
    REQUIRE_BROKER();
    Broker broker; // no persistence: SIGKILL loses every session
    IoThread t;
    std::atomic<int> received { 0 };
    std::atomic<int> connects { 0 };
    std::atomic<bool> last_session_present { true };
    std::atomic<int> subacks { 0 };
    ClientCallbacks cb;
    cb.on_connect = [&](bool sp) {
        last_session_present = sp;
        connects.fetch_add(1);
    };
    cb.on_suback = [&](std::uint64_t, std::string_view, bool g) { subacks += g; };
    cb.on_message = [&](const Message&) { received.fetch_add(1); };
    auto c = TcpClient::create(t.io, local_options(broker.port_str(), "resub"), cb);
    c->start();
    REQUIRE(wait_for([&] { return connects.load() == 1; }));
    c->subscribe("resub/a", 1);
    c->subscribe("resub/b/+", 0);
    REQUIRE(wait_for([&] { return subacks.load() == 2; }));

    broker.kill();
    broker.start();
    REQUIRE(wait_for([&] { return connects.load() == 2; }));
    REQUIRE_FALSE(last_session_present.load());
    REQUIRE(wait_for([&] { return subacks.load() == 4; })); // both re-sent automatically

    c->publish("resub/a", "1", 1);
    c->publish("resub/b/c", "2", 1);
    REQUIRE(wait_for([&] { return received.load() == 2; }));
    stop_client(c);
}

TEST_CASE("oversized incoming messages are skipped without disconnecting", "[integration][oversize]") {
    REQUIRE_BROKER();
    Broker broker;
    IoThread t;
    std::atomic<int> small { 0 };
    std::atomic<int> subacks { 0 };
    auto o = local_options(broker.port_str(), "oversize");
    o.receive_buffer_size = 256;
    o.outbound_slot_size = 4096;
    ClientCallbacks cb;
    cb.on_suback = [&](std::uint64_t, std::string_view, bool g) { subacks += g; };
    cb.on_message = [&](const Message& m) {
        if (m.payload.size() < 100)
            small.fetch_add(1);
    };
    auto c = TcpClient::create(t.io, o, cb);
    c->start();
    c->subscribe("big/#", 1);
    REQUIRE(wait_for([&] { return subacks.load() == 1; }));

    const std::string big(3000, 'B');
    for (int k = 0; k < 3; ++k) {
        REQUIRE(c->publish("big/x", big, 1) == PublishResult::Queued);
        REQUIRE(c->publish("big/x", big, 0) == PublishResult::Queued);
        REQUIRE(c->publish("big/x", "small", 1) == PublishResult::Queued);
    }
    REQUIRE(wait_for([&] { return small.load() == 3; }));
    REQUIRE(c->wait_until_drained(5s));
    std::this_thread::sleep_for(300ms);
    const auto s = c->stats();
    // MQTT 5 tells the broker the largest packet we take (Maximum Packet
    // Size), so the broker drops them; 3.1.1 can only skip them on arrival.
    REQUIRE(s.skipped_oversize == (o.protocol == Protocol::V5 ? 0u : 6u));
    REQUIRE(s.connection_losses == 0);
    REQUIRE(s.connects == 1);
    stop_client(c);
}

TEST_CASE("overflow policies", "[integration][overflow]") {
    REQUIRE_BROKER();
    Broker broker;
    IoThread t;
    auto o = local_options(broker.port_str(), "overflow");
    o.outbound_slots = 10;

    SECTION("RejectNew") {
        o.overflow = OverflowPolicy::RejectNew;
        auto c = TcpClient::create(t.io, o, {});
        for (int k = 0; k < 10; ++k)
            REQUIRE(c->publish("o/x", "m", 1) == PublishResult::Queued);
        REQUIRE(c->publish("o/x", "m", 1) == PublishResult::Rejected);
        REQUIRE(c->stats().rejected == 1);
        c->start();
        REQUIRE(c->wait_until_drained(5s));
        REQUIRE(c->publish("o/x", "m", 1) == PublishResult::Queued);
        stop_client(c);
    }
    SECTION("DropOldest") {
        o.overflow = OverflowPolicy::DropOldest;
        auto c = TcpClient::create(t.io, o, {});
        for (int k = 0; k < 10; ++k)
            REQUIRE(c->publish("o/x", "m", 1) == PublishResult::Queued);
        REQUIRE(c->publish("o/x", "m", 1) == PublishResult::QueuedDroppedOldest);
        REQUIRE(c->stats().dropped_overflow == 1);
        stop_client(c);
    }
    SECTION("Block waits for room") {
        o.overflow = OverflowPolicy::Block;
        auto c = TcpClient::create(t.io, o, {});
        for (int k = 0; k < 10; ++k)
            REQUIRE(c->publish("o/x", "m", 1) == PublishResult::Queued);
        std::atomic<bool> done { false };
        PublishResult r {};
        std::thread blocked([&] {
            r = c->publish("o/x", "m", 1);
            done = true;
        });
        std::this_thread::sleep_for(200ms);
        REQUIRE_FALSE(done.load()); // still waiting: the client is not connected
        c->start();
        blocked.join();
        REQUIRE(r == PublishResult::Queued);
        REQUIRE(c->wait_until_drained(5s));
        stop_client(c);
    }
    SECTION("Block returns Stopped when the client stops") {
        o.overflow = OverflowPolicy::Block;
        auto c = TcpClient::create(t.io, o, {});
        for (int k = 0; k < 10; ++k)
            c->publish("o/x", "m", 1);
        PublishResult r {};
        std::thread blocked([&] { r = c->publish("o/x", "m", 1); });
        std::this_thread::sleep_for(100ms);
        c->stop();
        blocked.join();
        REQUIRE(r == PublishResult::Stopped);
    }
}

TEST_CASE("packet ids wrap around safely", "[integration][wrap]") {
    REQUIRE_BROKER();
    Broker broker;
    IoThread t;
    constexpr std::uint64_t N = 70'000; // more than 65,535 packet ids
    SeqSink sink { N };
    std::atomic<int> subacks { 0 };
    auto sub = make_sink_client(t, broker.port_str(), "wrap-sub", sink, &subacks);
    sub->start();
    sub->subscribe("wrap/#", 1);
    REQUIRE(wait_for([&] { return subacks.load() == 1; }));

    auto o = local_options(broker.port_str(), "wrap-pub");
    o.outbound_slots = 2048;
    o.overflow = OverflowPolicy::Block;
    auto pub = TcpClient::create(t.io, o, {});
    pub->start();
    for (std::uint64_t k = 0; k < N; ++k)
        REQUIRE(pub->publish("wrap/x", seq_payload(k), 1) == PublishResult::Queued);
    REQUIRE(pub->wait_until_drained(60s));
    REQUIRE(wait_for([&] { return sink.unique.load() == N; }, 60s));
    const auto s = pub->stats();
    REQUIRE(s.acked == N);
    REQUIRE(s.dropped_overflow == 0);
    stop_client(pub);
    stop_client(sub);
}

TEST_CASE("poor link: latency and tiny fragments", "[integration][link]") {
    REQUIRE_BROKER();
    Broker broker;
    Proxy proxy { broker.port(), Proxy::Options { .chunk = 7, .delay = 1ms } };
    IoThread t;
    constexpr std::uint64_t N = 300;
    SeqSink sink { N };
    std::atomic<int> subacks { 0 };
    // Subscriber goes through the degraded link too.
    auto sub = make_sink_client(t, proxy.port_str(), "link-sub", sink, &subacks);
    sub->start();
    sub->subscribe("link/#", 1);
    REQUIRE(wait_for([&] { return subacks.load() == 1; }));

    auto o = local_options(proxy.port_str(), "link-pub");
    o.outbound_slots = 512;
    auto pub = TcpClient::create(t.io, o, {});
    pub->start();
    for (std::uint64_t k = 0; k < N; ++k)
        REQUIRE(pub->publish("link/x", seq_payload(k), 1) == PublishResult::Queued);
    REQUIRE(pub->wait_until_drained(60s));
    REQUIRE(wait_for([&] { return sink.unique.load() == N; }, 60s));
    REQUIRE(pub->stats().connection_losses == 0);
    stop_client(pub);
    stop_client(sub);
}

TEST_CASE("poor link: a black-holed connection is detected and recovered", "[integration][link]") {
    REQUIRE_BROKER();
    Broker broker;
    Proxy proxy { broker.port(), Proxy::Options {} };
    IoThread t;
    constexpr std::uint64_t N = 200;
    SeqSink sink { N };
    std::atomic<int> subacks { 0 };
    auto sub = make_sink_client(t, broker.port_str(), "hole-sub", sink, &subacks); // direct
    sub->start();
    sub->subscribe("hole/#", 1);
    REQUIRE(wait_for([&] { return subacks.load() == 1; }));

    std::atomic<int> connects { 0 };
    std::atomic<int> timeouts { 0 };
    auto o = local_options(proxy.port_str(), "hole-pub");
    o.keep_alive_seconds = 1;
    o.clean_session = false;
    ClientCallbacks cb;
    cb.on_connect = [&](bool) { connects.fetch_add(1); };
    cb.on_connection_lost = [&](const boost::system::error_code& ec) {
        if (ec == make_error_code(errc::keepalive_timeout))
            timeouts.fetch_add(1);
    };
    auto pub = TcpClient::create(t.io, o, cb);
    pub->start();
    REQUIRE(wait_for([&] { return connects.load() == 1; }));

    for (std::uint64_t k = 0; k < N / 2; ++k)
        pub->publish("hole/x", seq_payload(k), 1);
    REQUIRE(pub->wait_until_drained(5s));
    proxy.set_blackhole(true); // traffic stops; nothing is closed
    const auto holed_at = std::chrono::steady_clock::now();
    for (std::uint64_t k = N / 2; k < N; ++k)
        pub->publish("hole/x", seq_payload(k), 1);

    REQUIRE(wait_for([&] { return timeouts.load() >= 1; }, 5s));
    const auto detected_after = std::chrono::steady_clock::now() - holed_at;
    // Detected after 1.5 x keep alive without traffic (100 ms timer resolution).
    REQUIRE(detected_after >= 1000ms);
    REQUIRE(detected_after <= 2500ms);
    proxy.drop_connections();
    proxy.set_blackhole(false);
    REQUIRE(wait_for([&] { return connects.load() >= 2; }, 10s));
    REQUIRE(pub->wait_until_drained(10s));
    REQUIRE(wait_for([&] { return sink.unique.load() == N; }, 10s));
    stop_client(pub);
    stop_client(sub);
}

TEST_CASE("keep alive holds an idle connection open", "[integration][keepalive]") {
    REQUIRE_BROKER();
    Broker broker;
    IoThread t;
    std::atomic<int> connects { 0 };
    auto o = local_options(broker.port_str(), "idle");
    o.keep_alive_seconds = 1; // mosquitto drops clients silent for 1.5 s
    ClientCallbacks cb;
    cb.on_connect = [&](bool) { connects.fetch_add(1); };
    auto c = TcpClient::create(t.io, o, cb);
    c->start();
    REQUIRE(wait_for([&] { return connects.load() == 1; }));
    std::this_thread::sleep_for(3500ms);
    const auto s = c->stats();
    REQUIRE(s.connection_losses == 0);
    REQUIRE(s.connects == 1);
    REQUIRE(c->connected());
    stop_client(c);
}

TEST_CASE("QoS 1: broker killed mid-stream, every message is eventually acknowledged", "[integration][qos1]") {
    REQUIRE_BROKER();
    Broker broker; // SIGKILL: the broker loses everything it had not delivered
    IoThread t;
    constexpr std::uint64_t N = 20'000;
    SeqSink sink { N };
    std::atomic<int> subacks { 0 };
    std::atomic<int> sub_connects { 0 };
    auto sub_opts = local_options(broker.port_str(), "kill-sub");
    ClientCallbacks sub_cb;
    sub_cb.on_message = [&](const Message& m) { sink.add(seq_of(m)); };
    sub_cb.on_suback = [&](std::uint64_t, std::string_view, bool g) { subacks += g; };
    sub_cb.on_connect = [&](bool) { sub_connects.fetch_add(1); };
    auto sub = TcpClient::create(t.io, sub_opts, sub_cb);
    sub->start();
    sub->subscribe("kill/#", 1);
    REQUIRE(wait_for([&] { return subacks.load() == 1; }));

    std::atomic<int> connects { 0 };
    auto o = local_options(broker.port_str(), "kill-pub");
    o.outbound_slots = 32'000; // room for everything: nothing may be dropped
    ClientCallbacks cb;
    cb.on_connect = [&](bool) { connects.fetch_add(1); };
    auto pub = TcpClient::create(t.io, o, cb);
    pub->start();
    REQUIRE(wait_for([&] { return connects.load() == 1; }));

    for (std::uint64_t k = 0; k < N; ++k) {
        REQUIRE(pub->publish("kill/x", seq_payload(k), 1) == PublishResult::Queued);
        if (k == N / 2) {
            broker.kill();
            broker.start();
        }
    }
    REQUIRE(wait_for([&] { return connects.load() >= 2; }));
    REQUIRE(pub->wait_until_drained(30s)); // the new broker acknowledged every message left
    const auto s = pub->stats();
    REQUIRE(s.dropped_overflow == 0);
    REQUIRE(s.queued == 0);

    // The subscriber resubscribed by itself, and everything published once
    // the new broker had its subscription arrives.
    REQUIRE(wait_for([&] { return sub_connects.load() >= 2 && subacks.load() >= 2; }));
    pub->publish("kill/x", seq_payload(N - 1), 1);
    REQUIRE(wait_for([&] { std::lock_guard l { sink.mutex }; return sink.seen[N - 1] == 1; }));
    std::printf("[kill] acked %llu, resent %llu, subscriber saw %llu unique\n",
        static_cast<unsigned long long>(s.acked), static_cast<unsigned long long>(s.resent),
        static_cast<unsigned long long>(sink.unique.load()));
    stop_client(pub);
    stop_client(sub);
}
