// The client over TLS, against mosquitto with a certificate signed by a
// throwaway CA generated for each test.
#include <catch2/catch_test_macros.hpp>

#include <atomic>
#include <cstdio>
#include <cstdlib>
#include <mutex>
#include <string>

#include <boost/asio/ssl/context.hpp>

#include <fuse-mqtt/client.hpp>

#include "alloc_counter.hpp"
#include "broker.hpp"
#include "helpers.hpp"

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

ClientOptions tls_options(const Broker& broker, const std::string& id, const char* host = "localhost") {
    auto o = local_options(broker.port_str(), id);
    o.host = host; // the certificate is for "localhost"
    return o;
}

// Records the first connection error, from the io thread.
struct ErrorLog {
    std::mutex mutex;
    boost::system::error_code first;
    std::atomic<int> count { 0 };
    void add(const boost::system::error_code& ec) {
        std::lock_guard l { mutex };
        if (count++ == 0)
            first = ec;
    }
    std::string message() {
        std::lock_guard l { mutex };
        return first.category().name() + std::string(": ") + first.message();
    }
};

} // namespace

TEST_CASE("TLS: publish and receive with a verified certificate", "[integration][tls]") {
    REQUIRE_BROKER();
    Broker broker { tls_broker() };
    auto ctx = trusting(broker);
    IoThread t;

    constexpr std::uint64_t N = 2'000;
    std::atomic<std::uint64_t> received { 0 };
    std::atomic<int> subacks { 0 };
    std::atomic<int> connects { 0 };
    ClientCallbacks cb;
    cb.on_connect = [&](bool) { ++connects; };
    cb.on_suback = [&](std::uint64_t, std::string_view, bool g) { subacks += g; };
    cb.on_message = [&](const Message&) { received.fetch_add(1); };
    auto o = tls_options(broker, "tls-basic");
    o.outbound_slots = N; // room for everything: this test is not about overflow
    auto c = TlsClient::create(t.io, o, cb, ctx);
    c->subscribe("tls/#", 1);
    c->start();
    REQUIRE(wait_for([&] { return connects.load() == 1 && subacks.load() == 1; }));

    for (std::uint64_t k = 0; k < N; ++k)
        REQUIRE(c->publish("tls/x", "over tls", k % 2) == PublishResult::Queued);
    REQUIRE(c->wait_until_drained(20s));
    const bool all = wait_for([&] { return received.load() >= N; });
    const auto st = c->stats();
    std::printf("[tls] received %llu of %llu, losses %llu, skipped %llu\n", static_cast<unsigned long long>(received.load()),
        static_cast<unsigned long long>(N), static_cast<unsigned long long>(st.connection_losses),
        static_cast<unsigned long long>(st.skipped_oversize));
    REQUIRE(all);
    REQUIRE(st.connection_losses == 0);
    stop_client(c);
}

TEST_CASE("TLS: a certificate that does not match the host name is rejected", "[integration][tls]") {
    REQUIRE_BROKER();
    Broker broker { tls_broker() };
    auto ctx = trusting(broker);
    IoThread t;

    std::atomic<int> connects { 0 };
    ErrorLog errors;
    ClientCallbacks cb;
    cb.on_connect = [&](bool) { ++connects; };
    cb.on_connection_lost = [&](const boost::system::error_code& ec) { errors.add(ec); };
    // Same broker, reached by IP: the certificate names only "localhost".
    auto c = TlsClient::create(t.io, tls_options(broker, "tls-wrong-host", "127.0.0.1"), cb, ctx);
    c->start();
    REQUIRE(wait_for([&] { return errors.count.load() >= 2; }, 10s)); // keeps retrying, keeps failing
    const auto message = errors.message();
    std::printf("[tls] wrong host: %s\n", message.c_str());
    REQUIRE(connects.load() == 0);
    REQUIRE(message.find("certificate verify failed") != std::string::npos);
    stop_client(c);
}

TEST_CASE("TLS: a certificate from an untrusted CA is rejected", "[integration][tls]") {
    REQUIRE_BROKER();
    Broker broker { tls_broker() };
    boost::asio::ssl::context ctx { boost::asio::ssl::context::tls_client };
    ctx.set_verify_mode(boost::asio::ssl::verify_peer); // no trust anchors loaded
    IoThread t;

    std::atomic<int> connects { 0 };
    ErrorLog errors;
    ClientCallbacks cb;
    cb.on_connect = [&](bool) { ++connects; };
    cb.on_connection_lost = [&](const boost::system::error_code& ec) { errors.add(ec); };
    auto c = TlsClient::create(t.io, tls_options(broker, "tls-untrusted"), cb, ctx);
    c->start();
    REQUIRE(wait_for([&] { return errors.count.load() >= 2; }, 10s));
    const auto message = errors.message();
    std::printf("[tls] untrusted CA: %s\n", message.c_str());
    REQUIRE(connects.load() == 0);
    REQUIRE(message.find("certificate verify failed") != std::string::npos);
    stop_client(c);
}

TEST_CASE("TLS: no C++ allocations after connect, and no heap growth", "[integration][tls][alloc]") {
    // fuse-mqtt and Asio allocate nothing. OpenSSL 3 allocates and frees a few
    // small blocks per TLS record (see transport.hpp); they are reported here
    // and must not accumulate.
    REQUIRE_BROKER();
    Broker broker { tls_broker() };
    auto ctx = trusting(broker);
    IoThread t;

    constexpr std::uint64_t N = 10'000;
    std::atomic<std::uint64_t> received0 { 0 };
    std::atomic<std::uint64_t> received1 { 0 };
    std::atomic<int> subacks { 0 };
    std::atomic<bool> connected { false };
    auto o = tls_options(broker, "tls-alloc");
    o.outbound_slots = 1024;
    o.overflow = OverflowPolicy::Block;
    ClientCallbacks cb;
    cb.on_connect = [&](bool) { connected = true; };
    cb.on_suback = [&](std::uint64_t, std::string_view, bool g) { subacks += g; };
    cb.on_message = [&](const Message& m) { (m.qos == 0 ? received0 : received1).fetch_add(1, std::memory_order_relaxed); };
    auto c = TlsClient::create(t.io, o, cb, ctx);
    c->start();
    REQUIRE(wait_for([&] { return connected.load(); }));

    alloc_counter::reset_peak();
    const auto before = alloc_counter::snapshot();
    if (const char* every = std::getenv("FUSE_MQTT_TRACE_ALLOC")) // debugging aid: print sampled stacks
        alloc_counter::trace_every(std::strtoull(every, nullptr, 10));
    c->subscribe("tls/+/q0", 0, 0);
    c->subscribe("tls/q1/#", 1, 1);
    const bool subscribed = wait_for([&] { return subacks.load() == 2; });
    const char payload[] = "payload-0123456789-payload-0123456789";
    std::uint64_t ok = 0;
    for (std::uint64_t k = 0; k < N; ++k) {
        ok += c->publish("tls/sensor/q0", payload, 0) == PublishResult::Queued;
        ok += c->publish("tls/q1/sensor/temp", payload, 1) == PublishResult::Queued;
    }
    const bool all_received = wait_for([&] { return received0.load() >= N && received1.load() >= N; }, 60s);
    const bool drained = c->wait_until_drained(30s);
    const auto after = alloc_counter::snapshot();
    alloc_counter::trace_every(0);
    const auto stats = c->stats();

    const auto total = after.allocations - before.allocations;
    const auto cxx = after.new_calls - before.new_calls;
    const auto live_change = after.live_bytes - before.live_bytes;
    const auto peak_growth = after.peak_bytes - before.live_bytes;
    std::printf("[tls-alloc] %llu publishes, %llu+%llu received: %llu C++ allocations; OpenSSL %llu (%s-level, "
                "%.2f per message); live heap change %lld bytes, peak growth %lld bytes\n",
        static_cast<unsigned long long>(ok), static_cast<unsigned long long>(received0.load()),
        static_cast<unsigned long long>(received1.load()), static_cast<unsigned long long>(cxx),
        static_cast<unsigned long long>(total - cxx), alloc_counter::level_name(),
        static_cast<double>(total - cxx) / static_cast<double>(4 * N), static_cast<long long>(live_change),
        static_cast<long long>(peak_growth));

    REQUIRE(subscribed);
    REQUIRE(ok == 2 * N);
    REQUIRE(all_received);
    REQUIRE(drained);
    REQUIRE(stats.handler_heap_fallbacks == 0);
    REQUIRE(cxx == 0);
    REQUIRE(live_change < 4096);   // nothing accumulates
    REQUIRE(peak_growth < 65536);  // transient blocks are tiny and short-lived
    stop_client(c);
}

TEST_CASE("TLS: broker killed mid-stream, QoS 1 messages are all acknowledged after reconnect", "[integration][tls][qos1]") {
    REQUIRE_BROKER();
    Broker broker { tls_broker() };
    auto ctx = trusting(broker);
    IoThread t;

    constexpr std::uint64_t N = 5'000;
    std::atomic<int> connects { 0 };
    auto o = tls_options(broker, "tls-kill");
    o.outbound_slots = 8'000;
    ClientCallbacks cb;
    cb.on_connect = [&](bool) { ++connects; };
    auto c = TlsClient::create(t.io, o, cb, ctx);
    c->start();
    REQUIRE(wait_for([&] { return connects.load() == 1; }));

    for (std::uint64_t k = 0; k < N; ++k) {
        REQUIRE(c->publish("tls/kill", "x", 1) == PublishResult::Queued);
        if (k == N / 2) {
            broker.kill();
            broker.start();
        }
    }
    REQUIRE(wait_for([&] { return connects.load() >= 2; }));
    REQUIRE(c->wait_until_drained(30s));
    const auto s = c->stats();
    std::printf("[tls-kill] acked %llu, resent %llu, reconnects %llu\n", static_cast<unsigned long long>(s.acked),
        static_cast<unsigned long long>(s.resent), static_cast<unsigned long long>(s.connects - 1));
    REQUIRE(s.dropped_overflow == 0);
    REQUIRE(s.dropped_on_disconnect == 0);
    REQUIRE(s.acked == N);
    stop_client(c);
}

