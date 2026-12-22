// fuse-mqtt vs Boost.MQTT5: throughput and heap use against a private mosquitto.
//
//   fuse_mqtt_benchmark [--messages N] [--payload BYTES]
//
// Scenarios, run for each library in turn:
//   qos0    publish N messages at QoS 0; done when all are written
//   qos1    publish N messages at QoS 1; done when all are acknowledged
//   outage  broker down; publish N QoS 1 messages; report heap growth
//
// Each library is used as designed: fuse-mqtt's publish() is called from the
// producer thread; Boost.MQTT5 calls are posted to its executor.

#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <string>
#include <string_view>
#include <thread>

#include <boost/asio.hpp>

#include <fuse-mqtt/client.hpp>

#if __has_include(<boost/mqtt5.hpp>)
#include <boost/mqtt5/mqtt_client.hpp>
#include <boost/mqtt5/types.hpp>
#define HAVE_BOOST_MQTT5 1
#endif

#include "alloc_counter.hpp"
#include "broker.hpp"

using namespace std::chrono_literals;
using clock_type = std::chrono::steady_clock;

namespace {

std::int64_t g_fuse_footprint = 0;

struct Result {
    double seconds = 0;
    std::uint64_t messages = 0;
    std::uint64_t allocations = 0;
    std::int64_t peak_heap_growth = 0;
    bool complete = false;
};

void print(const char* lib, const char* scenario, const Result& r) {
    char rate[32] = "-";
    if (std::string_view(scenario) != "outage")
        std::snprintf(rate, sizeof rate, "%.0f", static_cast<double>(r.messages) / r.seconds);
    std::printf("| %-23s | %-6s | %9llu | %12s | %10.2f | %14.1f | %s\n", lib, scenario,
        static_cast<unsigned long long>(r.messages), rate,
        static_cast<double>(r.allocations) / static_cast<double>(r.messages ? r.messages : 1),
        static_cast<double>(r.peak_heap_growth) / 1024.0, r.complete ? "" : "INCOMPLETE");
    std::fflush(stdout);
}

template <typename Pred>
bool wait_for(Pred pred, std::chrono::milliseconds timeout) {
    const auto deadline = clock_type::now() + timeout;
    while (!pred()) {
        if (clock_type::now() > deadline)
            return false;
        std::this_thread::sleep_for(1ms);
    }
    return true;
}

struct Measure {
    alloc_counter::Snapshot before;
    clock_type::time_point start;
    Measure() {
        alloc_counter::reset_peak();
        before = alloc_counter::snapshot();
        start = clock_type::now();
    }
    Result finish(std::uint64_t n, bool complete) const {
        const auto end = clock_type::now();
        const auto after = alloc_counter::snapshot();
        return { std::chrono::duration<double>(end - start).count(), n, after.allocations - before.allocations,
            after.peak_bytes - before.live_bytes, complete };
    }
};

// ---- fuse-mqtt ---------------------------------------------------------------

Result run_fuse(Broker& broker, const char* scenario, std::uint64_t n, const std::string& payload) {
    boost::asio::io_context io;
    auto guard = boost::asio::make_work_guard(io);
    std::thread t([&] { io.run(); });

    const bool outage = std::string_view(scenario) == "outage";
    fusemqtt::ClientOptions o;
    o.host = "127.0.0.1";
    o.port = broker.port_str();
    o.client_id = std::string("fuse-bench-") + scenario;
    o.outbound_slots = 4096;
    o.outbound_slot_size = 64 + payload.size();
    o.overflow = outage ? fusemqtt::OverflowPolicy::DropOldest : fusemqtt::OverflowPolicy::Block;
    std::atomic<bool> connected { false };
    fusemqtt::ClientCallbacks cb;
    cb.on_connect = [&](bool) { connected = true; };
    cb.on_connection_lost = [&](const boost::system::error_code&) { connected = false; };
    const auto pre = alloc_counter::snapshot();
    auto c = fusemqtt::TcpClient::create(io, o, cb);
    g_fuse_footprint = alloc_counter::snapshot().live_bytes - pre.live_bytes;
    c->start();
    wait_for([&] { return connected.load(); }, 5s);
    if (outage) {
        broker.kill();
        wait_for([&] { return !connected.load(); }, 5s);
    }

    const std::uint8_t qos = std::string_view(scenario) == "qos0" ? 0 : 1;
    Measure m;
    for (std::uint64_t k = 0; k < n; ++k)
        c->publish("bench/topic/with/some/levels", payload, qos);
    const bool complete = outage ? true : c->wait_until_drained(120s);
    auto r = m.finish(n, complete);

    if (outage)
        broker.start();
    c->stop();
    std::this_thread::sleep_for(50ms);
    guard.reset();
    io.stop();
    t.join();
    return r;
}

// ---- Boost.MQTT5 -------------------------------------------------------------

#ifdef HAVE_BOOST_MQTT5
Result run_mqtt5(Broker& broker, const char* scenario, std::uint64_t n, const std::string& payload, bool from_io_thread) {
    namespace mqtt5 = boost::mqtt5;
    boost::asio::io_context io;
    auto guard = boost::asio::make_work_guard(io);
    const bool outage = std::string_view(scenario) == "outage";

    auto client = std::make_unique<mqtt5::mqtt_client<boost::asio::ip::tcp::socket>>(io);
    client->brokers("127.0.0.1", broker.port()).credentials(std::string("mqtt5-bench-") + scenario).async_run(boost::asio::detached);
    std::thread t([&] { io.run(); });

    // Wait until connected: a QoS 1 publish completes only once acknowledged.
    std::atomic<bool> ready { false };
    boost::asio::post(io, [&] {
        client->async_publish<mqtt5::qos_e::at_least_once>("bench/warmup", "x", mqtt5::retain_e::no, mqtt5::publish_props {},
            [&](mqtt5::error_code, mqtt5::reason_code, mqtt5::puback_props) { ready = true; });
    });
    wait_for([&] { return ready.load(); }, 5s);
    if (outage) {
        broker.kill();
        std::this_thread::sleep_for(300ms);
    }

    std::atomic<std::uint64_t> done { 0 };
    const bool qos0 = std::string_view(scenario) == "qos0";
    auto publish_one = [&] {
        if (qos0)
            client->async_publish<mqtt5::qos_e::at_most_once>("bench/topic/with/some/levels", payload, mqtt5::retain_e::no,
                mqtt5::publish_props {}, [&](mqtt5::error_code) { done.fetch_add(1, std::memory_order_relaxed); });
        else
            client->async_publish<mqtt5::qos_e::at_least_once>("bench/topic/with/some/levels", payload, mqtt5::retain_e::no,
                mqtt5::publish_props {}, [&](mqtt5::error_code, mqtt5::reason_code, mqtt5::puback_props) { done.fetch_add(1, std::memory_order_relaxed); });
    };
    Measure m;
    if (from_io_thread) {
        boost::asio::post(io, [&] {
            for (std::uint64_t k = 0; k < n; ++k)
                publish_one();
        });
    } else {
        for (std::uint64_t k = 0; k < n; ++k)
            boost::asio::post(io, publish_one);
    }
    bool complete = true;
    if (outage)
        std::this_thread::sleep_for(200ms); // let the posted publishes be queued
    else
        complete = wait_for([&] { return done.load() == n; }, 120s);
    auto r = m.finish(n, complete);

    if (outage)
        broker.start();
    boost::asio::post(io, [&] { client->cancel(); });
    std::this_thread::sleep_for(100ms);
    guard.reset();
    io.stop();
    t.join();
    client.reset();
    return r;
}
#endif

} // namespace

int main(int argc, char** argv) {
    std::uint64_t n = 100'000;
    std::size_t payload_size = 64;
    for (int i = 1; i + 1 < argc; i += 2) {
        const std::string_view a = argv[i];
        if (a == "--messages")
            n = std::strtoull(argv[i + 1], nullptr, 10);
        else if (a == "--payload")
            payload_size = std::strtoul(argv[i + 1], nullptr, 10);
    }
    if (!Broker::available()) {
        std::fprintf(stderr, "mosquitto not found (set MOSQUITTO or PATH)\n");
        return 1;
    }
    const std::string payload(payload_size, 'p');
    Broker broker;

    std::printf("%llu messages, %zu-byte payload, topic of 28 bytes\n\n", static_cast<unsigned long long>(n), payload_size);
    std::printf("| %-23s | %-6s | %9s | %12s | %10s | %14s |\n", "library", "test", "messages", "msgs/s", "allocs/msg", "peak heap KiB");
    std::printf("|-------------------------|--------|-----------|--------------|------------|----------------|\n");
    for (const char* scenario : { "qos0", "qos1", "outage" }) {
        print("fuse-mqtt", scenario, run_fuse(broker, scenario, n, payload));
#ifdef HAVE_BOOST_MQTT5
        print("Boost.MQTT5 (posted)", scenario, run_mqtt5(broker, scenario, n, payload, false));
        print("Boost.MQTT5 (io thread)", scenario, run_mqtt5(broker, scenario, n, payload, true));
#endif
    }
    std::printf("\nfuse-mqtt allocates its fixed footprint once, at construction: %.1f KiB\n"
                "(4096 outbound slots of %zu bytes, receive buffer, subscription table).\n",
        static_cast<double>(g_fuse_footprint) / 1024.0, 64 + payload_size);
}
