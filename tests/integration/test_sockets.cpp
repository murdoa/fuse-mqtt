// The sockets adapter (sockets.hpp): core::Session over POSIX sockets,
// without Asio, against a real mosquitto. Everything runs on this thread.
#include <catch2/catch_test_macros.hpp>

#include <cstdio>
#include <cstring>
#include <string>
#include <vector>

#include <fuse-mqtt/sockets.hpp>

#include "alloc_counter.hpp"
#include "broker.hpp"
#include "helpers.hpp"

using namespace fusemqtt;
using namespace std::chrono_literals;

#define REQUIRE_BROKER()                       \
    if (!Broker::available())                  \
        SKIP("mosquitto not available");

namespace {

struct Events final : core::SessionEvents {
    int connects = 0;
    int losses = 0;
    bool session_present = false;
    int subacks = 0;
    std::uint64_t received[2] {};
    std::uint64_t mismatched = 0;
    bool check_properties = false;
    std::vector<bool>* seen = nullptr; // sequence numbers received, if tracking
    std::uint64_t unique = 0;

    void on_connect(bool sp) override {
        ++connects;
        session_present = sp;
    }
    void on_connection_lost(core::Error) override { ++losses; }
    void on_subscribe_result(std::uint64_t, std::string_view, std::uint8_t rc) override { subacks += rc < 0x80; }
    void on_message(const Message& m) override {
        if (!m.matched)
            ++mismatched;
        if (check_properties && m.qos == 1) {
            int users = 0;
            m.for_each_user_property([&](std::string_view, std::string_view) { ++users; });
            if (m.content_type() != "text/plain" || users != 2 || !m.message_expiry())
                ++mismatched;
        }
        if (seen && m.payload.size() == 8) {
            std::uint64_t k = 0;
            std::memcpy(&k, m.payload.data(), 8);
            if (k < seen->size() && !(*seen)[k]) {
                (*seen)[k] = true;
                ++unique;
            }
        }
        ++received[m.qos];
    }
};

SocketClient::Options socket_options(const Broker& broker, const char* client_id) {
    SocketClient::Options o;
    o.host = "localhost"; // resolves to ::1 and 127.0.0.1: the adapter tries each
    o.port = broker.port_str();
    o.session.protocol = test_protocol();
    o.session.client_id = client_id;
    o.session.keep_alive_seconds = 30;
    o.session.reconnect_delay_min_ms = 50;
    o.session.reconnect_delay_max_ms = 500;
    return o;
}

// Run the client until pred() holds (true), or the timeout passes (false).
template <typename Pred>
bool run_until(SocketClient& c, Pred pred, std::chrono::milliseconds timeout = 20s) {
    const auto end = std::chrono::steady_clock::now() + timeout;
    while (!pred()) {
        if (std::chrono::steady_clock::now() > end)
            return false;
        c.run_for(10ms);
    }
    return true;
}

} // namespace

TEST_CASE("sockets: connect, subscribe, publish and receive own messages", "[integration][sockets]") {
    REQUIRE_BROKER();
    Broker broker;
    Events ev;
    auto o = socket_options(broker, "sock-basic");
    o.session.overflow = OverflowPolicy::RejectNew;
    SocketClient c { o, ev };
    c.start();
    REQUIRE(run_until(c, [&] { return ev.connects == 1; }));
    REQUIRE(c.session().subscribe("sock/#", 1, 7) == SubscribeResult::Ok);
    REQUIRE(run_until(c, [&] { return ev.subacks == 1; }));

    constexpr std::uint64_t N = 2'000;
    std::uint64_t sent = 0;
    const std::uint8_t payload[] = { 'h', 'e', 'l', 'l', 'o' };
    REQUIRE(run_until(c, [&] {
        while (sent < 2 * N) {
            const auto r = c.session().publish(sent % 2 ? "sock/q1" : "sock/q0", payload, static_cast<std::uint8_t>(sent % 2), false,
                SocketClient::now());
            if (r == PublishResult::Rejected)
                break; // queue full: run, then carry on
            REQUIRE(r == PublishResult::Queued);
            ++sent;
        }
        return sent == 2 * N && ev.received[0] == N && ev.received[1] == N;
    }));
    REQUIRE(run_until(c, [&] { return c.session().drained_locked(); }));
    CHECK(ev.mismatched == 0);
    CHECK(ev.losses == 0);
    const auto st = c.session().stats_locked();
    CHECK(st.acked == N);
    CHECK(st.received == 2 * N);
    c.stop();
    REQUIRE(run_until(c, [&] { return c.stopped(); }));
}

TEST_CASE("sockets: no heap allocations after connect", "[integration][sockets][alloc]") {
    REQUIRE_BROKER();
    Broker broker;
    Events ev;
    auto o = socket_options(broker, "sock-alloc");
    o.session.outbound_slots = 1024;
    o.session.overflow = OverflowPolicy::RejectNew;
    const bool v5 = o.session.protocol == Protocol::V5;
    if (v5) {
        o.session.topic_aliases_out = 4; // aliases and properties are allocation-free too
        ev.check_properties = true;
    }
    SocketClient c { o, ev };
    c.start();
    REQUIRE(run_until(c, [&] { return ev.connects == 1; }));

    // Everything from here on must be allocation-free.
    const auto before = alloc_counter::snapshot();

    c.session().subscribe("alloc/+/q0", 0, 0);
    c.session().subscribe("alloc/q1/#", 1, 1);
    const bool subscribed = run_until(c, [&] { return ev.subacks == 2; });
    constexpr std::uint64_t N = 10'000;
    const char text[] = "payload-0123456789-payload-0123456789";
    const std::span<const std::uint8_t> payload { reinterpret_cast<const std::uint8_t*>(text), sizeof text - 1 };
    const codec::v5::UserProperty ups[] { { "unit", "C" }, { "site", "roof" } };
    PublishOptions po;
    if (v5) {
        po.message_expiry = 600;
        po.content_type = "text/plain";
        po.user_properties = ups;
    }
    std::uint64_t sent = 0;
    const bool all = run_until(c, [&] {
        while (sent < 2 * N) {
            const bool q1 = sent % 2;
            const auto r = q1 ? c.session().publish("alloc/q1/sensor/temp", payload, 1, false, po, SocketClient::now())
                              : c.session().publish("alloc/sensor/q0", payload, 0, false, SocketClient::now());
            if (!queued(r))
                break;
            ++sent;
        }
        return sent == 2 * N && ev.received[0] >= N && ev.received[1] >= N;
    }, 60s);
    const bool drained = run_until(c, [&] { return c.session().drained_locked(); });
    const auto after = alloc_counter::snapshot();

    std::printf("[sockets alloc] %llu publishes, %llu+%llu received, %llu heap allocations (%s-level)\n",
        static_cast<unsigned long long>(sent), static_cast<unsigned long long>(ev.received[0]),
        static_cast<unsigned long long>(ev.received[1]), static_cast<unsigned long long>(after.allocations - before.allocations),
        alloc_counter::level_name());
    REQUIRE(subscribed);
    REQUIRE(all);
    REQUIRE(drained);
    REQUIRE(after.allocations - before.allocations == 0);
    REQUIRE(ev.mismatched == 0);
    c.stop();
    run_until(c, [&] { return c.stopped(); });
}

TEST_CASE("sockets: QoS 1, nothing lost across a broker restart", "[integration][sockets][qos1]") {
    REQUIRE_BROKER();
    Broker::Options bo;
    bo.persistence = true;
    Broker broker { bo };
    constexpr std::uint64_t N = 2'000;
    std::vector<bool> seen(N);
    Events ev;
    ev.seen = &seen;
    auto o = socket_options(broker, "sock-restart");
    o.session.clean_session = false; // the broker keeps the session and the subscription
    o.session.outbound_slots = 4096;
    SocketClient c { o, ev };
    c.start();
    REQUIRE(run_until(c, [&] { return ev.connects == 1; }));
    c.session().subscribe("seq/#", 1);
    REQUIRE(run_until(c, [&] { return ev.subacks == 1; }));

    for (std::uint64_t k = 0; k < N; ++k) {
        std::uint8_t p[8];
        std::memcpy(p, &k, 8);
        REQUIRE(c.session().publish("seq/a", p, 1, false, SocketClient::now()) == PublishResult::Queued);
        if (k % 64 == 0)
            c.run_for(0ms);
        if (k == N / 2)
            broker.restart(); // SIGTERM, persistence flushed, same port
    }
    REQUIRE(run_until(c, [&] { return ev.connects >= 2 && c.session().drained_locked() && ev.unique == N; }, 60s));
    CHECK(ev.session_present);
    const auto st = c.session().stats_locked();
    std::printf("[sockets qos1] %llu unique of %llu, %llu resent, %d connects\n", static_cast<unsigned long long>(ev.unique),
        static_cast<unsigned long long>(N), static_cast<unsigned long long>(st.resent), ev.connects);
    c.stop();
    run_until(c, [&] { return c.stopped(); });
}

TEST_CASE("sockets: reconnects while the broker is down, then delivers", "[integration][sockets]") {
    REQUIRE_BROKER();
    Broker broker;
    Events ev;
    auto o = socket_options(broker, "sock-down");
    SocketClient c { o, ev };
    c.start();
    REQUIRE(run_until(c, [&] { return ev.connects == 1; }));
    broker.kill();
    REQUIRE(run_until(c, [&] { return ev.losses == 1; }));
    c.run_for(500ms); // several failed connection attempts
    CHECK_FALSE(c.connected());
    broker.start();
    REQUIRE(run_until(c, [&] { return ev.connects == 2; }));
    c.session().subscribe("back/#", 1);
    REQUIRE(run_until(c, [&] { return ev.subacks == 1; }));
    const std::uint8_t p[] = { 1 };
    c.session().publish("back/x", p, 1, false, SocketClient::now());
    REQUIRE(run_until(c, [&] { return ev.received[1] == 1; }));
    c.stop();
    REQUIRE(run_until(c, [&] { return c.stopped(); }));
    // on_connection_lost also reports each failed attempt while the broker
    // was down; one established connection was lost.
    CHECK(ev.losses > 1);
    CHECK(c.session().stats_locked().connection_losses == 1);
}

TEST_CASE("sockets: keep alive holds an idle connection open", "[integration][sockets][keepalive]") {
    REQUIRE_BROKER();
    Broker broker;
    Events ev;
    auto o = socket_options(broker, "sock-keepalive");
    o.session.keep_alive_seconds = 1; // the broker drops us after 1.5 s of silence; we give up after 1.5 s without a reply
    SocketClient c { o, ev };
    c.start();
    REQUIRE(run_until(c, [&] { return ev.connects == 1; }));
    c.run_for(3500ms); // nothing to send: only PINGREQ and PINGRESP keep it alive
    CHECK(c.connected());
    CHECK(ev.losses == 0);
    CHECK(c.session().stats_locked().keep_alive_seconds == 1);
    c.stop();
    REQUIRE(run_until(c, [&] { return c.stopped(); }));
}
