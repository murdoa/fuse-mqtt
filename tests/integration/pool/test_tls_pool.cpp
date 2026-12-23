// TLS with openssl_pool installed (see main.cpp): after the handshake, a
// connection makes no heap allocations at all, OpenSSL included.
#include <catch2/catch_test_macros.hpp>

#include <atomic>
#include <cstdio>
#include <string>

#include <boost/asio/ssl/context.hpp>

#include <fuse-mqtt/client.hpp>
#include <fuse-mqtt/openssl_pool.hpp>

#include "../alloc_counter.hpp"
#include "../broker.hpp"
#include "../helpers.hpp"

using namespace fusemqtt;
using namespace std::chrono_literals;

namespace {

#define REQUIRE_BROKER()      \
    if (!Broker::available()) \
        SKIP("mosquitto not available");

Broker::Options tls_broker() {
    Broker::Options o;
    o.tls = true;
    return o;
}

boost::asio::ssl::context trusting(const Broker& broker) {
    boost::asio::ssl::context ctx { boost::asio::ssl::context::tls_client };
    ctx.set_verify_mode(boost::asio::ssl::verify_peer);
    ctx.load_verify_file(broker.ca_file().string());
    return ctx;
}

ClientOptions tls_options(const Broker& broker, const std::string& id) {
    auto o = local_options(broker.port_str(), id);
    o.host = "localhost"; // the certificate is for "localhost"
    return o;
}

void print(const char* what, const BlockPool::Stats& s) {
    std::printf("[openssl-pool] %s: %llu OpenSSL blocks live; %llu reused, %llu malloc calls, %llu free calls; "
                "%llu blocks (%llu bytes) on the free lists\n",
        what, static_cast<unsigned long long>(s.live), static_cast<unsigned long long>(s.reused),
        static_cast<unsigned long long>(s.malloc_calls), static_cast<unsigned long long>(s.free_calls),
        static_cast<unsigned long long>(s.cached_blocks), static_cast<unsigned long long>(s.cached_bytes));
}

} // namespace

TEST_CASE("openssl_pool: installed before OpenSSL was used, and only once", "[integration][tls][pool]") {
    REQUIRE(openssl_pool::installed());
    REQUIRE_FALSE(openssl_pool::install());
}

TEST_CASE("openssl_pool: no heap allocations at all after a TLS connect", "[integration][tls][pool][alloc]") {
    REQUIRE_BROKER();
    Broker broker { tls_broker() };
    auto ctx = trusting(broker);
    IoThread t;

    constexpr std::uint64_t N = 10'000;
    std::atomic<std::uint64_t> received0 { 0 };
    std::atomic<std::uint64_t> received1 { 0 };
    std::atomic<int> subacks { 0 };
    std::atomic<bool> connected { false };
    auto o = tls_options(broker, "pool-alloc");
    o.outbound_slots = 1024;
    o.overflow = OverflowPolicy::Block;
    ClientCallbacks cb;
    cb.on_connect = [&](bool) { connected = true; };
    cb.on_suback = [&](std::uint64_t, std::string_view, bool g) { subacks += g; };
    cb.on_message = [&](const Message& m) { (m.qos == 0 ? received0 : received1).fetch_add(1, std::memory_order_relaxed); };
    auto c = TlsClient::create(t.io, o, cb, ctx);
    c->start();
    REQUIRE(wait_for([&] { return connected.load(); }));

    const auto pool_before = openssl_pool::stats();
    alloc_counter::reset_peak();
    const auto before = alloc_counter::snapshot();
    if (const char* every = std::getenv("FUSE_MQTT_TRACE_ALLOC")) // debugging aid: print sampled stacks
        alloc_counter::trace_every(std::strtoull(every, nullptr, 10));
    c->subscribe("pool/+/q0", 0, 0);
    c->subscribe("pool/q1/#", 1, 1);
    const bool subscribed = wait_for([&] { return subacks.load() == 2; });
    const char payload[] = "payload-0123456789-payload-0123456789";
    std::uint64_t ok = 0;
    for (std::uint64_t k = 0; k < N; ++k) {
        ok += c->publish("pool/sensor/q0", payload, 0) == PublishResult::Queued;
        ok += c->publish("pool/q1/sensor/temp", payload, 1) == PublishResult::Queued;
    }
    const bool all_received = wait_for([&] { return received0.load() >= N && received1.load() >= N; }, 60s);
    const bool drained = c->wait_until_drained(30s);
    const auto after = alloc_counter::snapshot();
    alloc_counter::trace_every(0);
    const auto pool_after = openssl_pool::stats();

    const auto total = after.allocations - before.allocations;
    std::printf("[openssl-pool] %llu publishes, %llu+%llu received: %llu heap allocations (%s-level); "
                "%llu OpenSSL blocks served from the pool\n",
        static_cast<unsigned long long>(ok), static_cast<unsigned long long>(received0.load()),
        static_cast<unsigned long long>(received1.load()), static_cast<unsigned long long>(total),
        alloc_counter::level_name(),
        static_cast<unsigned long long>(pool_after.reused - pool_before.reused));
    print("after connect", pool_before);
    print("after traffic", pool_after);

    REQUIRE(subscribed);
    REQUIRE(ok == 2 * N);
    REQUIRE(all_received);
    REQUIRE(drained);
    REQUIRE(c->stats().handler_heap_fallbacks == 0);
    REQUIRE(total == 0);
    REQUIRE(pool_after.malloc_calls == pool_before.malloc_calls);
    REQUIRE(pool_after.free_calls == pool_before.free_calls);
    REQUIRE(pool_after.reused - pool_before.reused >= N); // OpenSSL did allocate, from the free lists
    REQUIRE(pool_after.live == pool_before.live);         // and gave every block back
    stop_client(c);
}

TEST_CASE("openssl_pool: reconnecting returns every block to the pool", "[integration][tls][pool]") {
    REQUIRE_BROKER();
    Broker broker { tls_broker() };
    auto ctx = trusting(broker);
    IoThread t;

    std::atomic<int> connects { 0 };
    std::atomic<std::uint64_t> received { 0 };
    auto o = tls_options(broker, "pool-reconnect");
    o.reconnect_delay_min = 50ms;
    o.reconnect_delay_max = 200ms;
    ClientCallbacks cb;
    cb.on_connect = [&](bool) { ++connects; };
    cb.on_message = [&](const Message&) { ++received; };
    auto c = TlsClient::create(t.io, o, cb, ctx);
    c->start();
    REQUIRE(wait_for([&] { return connects.load() == 1; }));

    // Each connection: subscribe, exchange some traffic, record what the pool
    // holds, then restart the broker so the client has to reconnect.
    std::uint64_t first_live = 0;
    constexpr int rounds = 5;
    for (int round = 0; round < rounds; ++round) {
        c->subscribe("pool/reconnect", 1, static_cast<std::uint64_t>(round));
        const auto target = received.load() + 100;
        for (int k = 0; k < 100; ++k)
            REQUIRE(c->publish("pool/reconnect", "x", 1) == PublishResult::Queued);
        REQUIRE(wait_for([&] { return received.load() >= target; }));
        REQUIRE(c->wait_until_drained(10s));
        const auto s = openssl_pool::stats();
        if (round == 0)
            first_live = s.live;
        else
            REQUIRE(s.live == first_live); // the previous connection's blocks all came back
        if (round + 1 < rounds) {
            broker.restart();
            REQUIRE(wait_for([&] { return connects.load() == round + 2; }));
        }
    }
    print("after reconnects", openssl_pool::stats());
    stop_client(c);
}
