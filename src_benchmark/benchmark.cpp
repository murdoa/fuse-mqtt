// fuse-mqtt vs Boost.MQTT5: throughput and heap use against a private mosquitto.
//
//   fuse_mqtt_benchmark [--messages N] [--payload BYTES] [--tls] [--openssl-pool] [--mqtt5]
//
//   --mqtt5         fuse-mqtt speaks MQTT 5 too (Boost.MQTT5 always does);
//                   without it fuse-mqtt uses MQTT 3.1.1
//   --tls           connect over TLS (TLS 1.3, certificate and host name
//                   verified by both libraries)
//   --openssl-pool  install fuse-mqtt's optional OpenSSL pool first; it is
//                   process-wide, so both libraries' OpenSSL calls use it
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
#include <functional>
#include <string>
#include <string_view>
#include <thread>

#include <boost/asio.hpp>
#include <boost/asio/ssl.hpp>

#include <fuse-mqtt/client.hpp>
#include <fuse-mqtt/openssl_pool.hpp>

#if __has_include(<boost/mqtt5.hpp>)
#include <boost/mqtt5/mqtt_client.hpp>
#include <boost/mqtt5/ssl.hpp>
#include <boost/mqtt5/types.hpp>
#define HAVE_BOOST_MQTT5 1

// Boost.MQTT5 leaves these to the user for asio::ssl::stream (as in its
// examples). Host name verification is added here so both libraries check
// the same things.
namespace boost::mqtt5 {
template <typename StreamBase>
struct tls_handshake_type<boost::asio::ssl::stream<StreamBase>> {
    static constexpr auto client = boost::asio::ssl::stream_base::client;
    static constexpr auto server = boost::asio::ssl::stream_base::server;
};
template <typename StreamBase>
void assign_tls_sni(const authority_path& ap, boost::asio::ssl::context&, boost::asio::ssl::stream<StreamBase>& stream) {
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wold-style-cast"
    SSL_set_tlsext_host_name(stream.native_handle(), ap.host.c_str()); // OpenSSL macro
#pragma GCC diagnostic pop
    stream.set_verify_callback(boost::asio::ssl::host_name_verification(ap.host));
}
} // namespace boost::mqtt5
#endif

#include "alloc_counter.hpp"
#include "broker.hpp"

using namespace std::chrono_literals;
using clock_type = std::chrono::steady_clock;

namespace {

std::int64_t g_fuse_footprint = 0;
bool g_tls = false;
bool g_mqtt5 = false; // fuse-mqtt protocol

const char* host() { return g_tls ? "localhost" : "127.0.0.1"; } // the certificate is for "localhost"

boost::asio::ssl::context client_context(const Broker& broker) {
    boost::asio::ssl::context ctx { boost::asio::ssl::context::tls_client };
    ctx.set_verify_mode(boost::asio::ssl::verify_peer);
    ctx.load_verify_file(broker.ca_file().string());
    return ctx;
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

struct Result {
    double seconds = 0;
    std::uint64_t messages = 0;
    std::uint64_t allocations = 0;
    std::int64_t peak_heap_growth = 0;
    bool complete = false;
    std::uint64_t failed = 0;    // refused, dropped or completed with an error on the client side
    std::int64_t delivered = -1; // messages a separate subscriber received (-1: not checked)
};

// A separate fuse-mqtt client subscribed to the run's topic, on its own
// thread, counting what the broker actually delivers.
class Subscriber {
public:
    Subscriber(Broker& broker, const std::string& topic) {
        // Plain TCP even in a TLS run, so the checker's own OpenSSL work is
        // not counted against the library being measured.
        fusemqtt::ClientOptions o;
        o.host = "127.0.0.1";
        o.port = std::to_string(broker.plain_port());
        o.client_id = "verify-" + topic;
        o.receive_buffer_size = 64 * 1024;
        fusemqtt::ClientCallbacks cb;
        cb.on_suback = [this](std::uint64_t, std::string_view, bool g) { subscribed_ = g; };
        cb.on_message = [this](const fusemqtt::Message&) { count_.fetch_add(1, std::memory_order_relaxed); };
        client_ = fusemqtt::TcpClient::create(io_, o, cb);
        client_->subscribe(topic, 1);
        client_->start();
        thread_ = std::thread([this] { io_.run(); });
        wait_for([this] { return subscribed_.load(); }, 5s);
    }
    ~Subscriber() {
        client_->stop();
        std::this_thread::sleep_for(20ms);
        guard_.reset();
        io_.stop();
        thread_.join();
    }
    // Wait until `n` messages arrived or nothing new arrives for 2 s.
    std::int64_t wait_for_count(std::uint64_t n) {
        std::uint64_t last = 0;
        auto last_change = clock_type::now();
        while (count_.load() < n && clock_type::now() - last_change < 2s) {
            std::this_thread::sleep_for(5ms);
            if (count_.load() != last) {
                last = count_.load();
                last_change = clock_type::now();
            }
        }
        return static_cast<std::int64_t>(count_.load());
    }

private:
    boost::asio::io_context io_;
    boost::asio::executor_work_guard<boost::asio::io_context::executor_type> guard_ { io_.get_executor() };
    std::shared_ptr<fusemqtt::TcpClient> client_;
    std::thread thread_;
    std::atomic<bool> subscribed_ { false };
    std::atomic<std::uint64_t> count_ { 0 };
};

void print(const char* lib, const char* scenario, const Result& r) {
    char delivered[32] = "-";
    if (r.delivered >= 0)
        std::snprintf(delivered, sizeof delivered, "%lld", static_cast<long long>(r.delivered));
    char rate[32] = "-";
    if (std::string_view(scenario) != "outage")
        std::snprintf(rate, sizeof rate, "%.0f", static_cast<double>(r.messages) / r.seconds);
    std::printf("| %-23s | %-6s | %9llu | %12s | %10.2f | %14.1f | %6llu | %9s | %s\n", lib, scenario,
        static_cast<unsigned long long>(r.messages), rate,
        static_cast<double>(r.allocations) / static_cast<double>(r.messages ? r.messages : 1),
        static_cast<double>(r.peak_heap_growth) / 1024.0, static_cast<unsigned long long>(r.failed), delivered,
        r.complete ? "" : "INCOMPLETE");
    std::fflush(stdout);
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

template <typename ClientT, typename... TransportArgs>
Result run_fuse_with(Broker& broker, const char* scenario, std::uint64_t n, const std::string& payload, TransportArgs&... targs) {
    boost::asio::io_context io;
    auto guard = boost::asio::make_work_guard(io);
    std::thread t([&] { io.run(); });

    const bool outage = std::string_view(scenario) == "outage";
    fusemqtt::ClientOptions o;
    o.host = host();
    o.port = broker.port_str();
    o.client_id = std::string("fuse-bench-") + scenario;
    o.protocol = g_mqtt5 ? fusemqtt::Protocol::V5 : fusemqtt::Protocol::V311;
    o.outbound_slots = 4096;
    o.outbound_slot_size = 64 + payload.size();
    o.overflow = outage ? fusemqtt::OverflowPolicy::DropOldest : fusemqtt::OverflowPolicy::Block;
    std::atomic<bool> connected { false };
    fusemqtt::ClientCallbacks cb;
    cb.on_connect = [&](bool) { connected = true; };
    cb.on_connection_lost = [&](const boost::system::error_code&) { connected = false; };
    const auto pre = alloc_counter::snapshot();
    auto c = ClientT::create(io, o, cb, targs...);
    g_fuse_footprint = alloc_counter::snapshot().live_bytes - pre.live_bytes;
    c->start();
    wait_for([&] { return connected.load(); }, 5s);
    if (outage) {
        broker.kill();
        wait_for([&] { return !connected.load(); }, 5s);
    }

    const std::uint8_t qos = std::string_view(scenario) == "qos0" ? 0 : 1;
    const std::string topic = std::string("bench/fuse/") + scenario;
    std::unique_ptr<Subscriber> sub;
    if (!outage)
        sub = std::make_unique<Subscriber>(broker, topic);
    std::uint64_t not_queued = 0;
    Measure m;
    for (std::uint64_t k = 0; k < n; ++k)
        not_queued += c->publish(topic, payload, qos) != fusemqtt::PublishResult::Queued;
    const bool complete = outage ? true : c->wait_until_drained(120s);
    auto r = m.finish(n, complete);
    const auto st = c->stats();
    r.failed = not_queued + st.dropped_on_disconnect + st.rejected + st.connection_losses;
    if (outage)
        r.failed = not_queued; // drops are the expected outcome here
    if (sub)
        r.delivered = sub->wait_for_count(n);

    if (outage)
        broker.start();
    c->stop();
    std::this_thread::sleep_for(50ms);
    guard.reset();
    io.stop();
    t.join();
    return r;
}

Result run_fuse(Broker& broker, const char* scenario, std::uint64_t n, const std::string& payload) {
    if (!g_tls)
        return run_fuse_with<fusemqtt::TcpClient>(broker, scenario, n, payload);
    auto ctx = client_context(broker);
    return run_fuse_with<fusemqtt::TlsClient>(broker, scenario, n, payload, ctx);
}

// ---- Boost.MQTT5 -------------------------------------------------------------

#ifdef HAVE_BOOST_MQTT5
template <typename MqttClient, typename... ClientArgs>
Result run_mqtt5_with(Broker& broker, const char* scenario, std::uint64_t n, const std::string& payload, bool from_io_thread,
    ClientArgs&&... cargs) {
    namespace mqtt5 = boost::mqtt5;
    boost::asio::io_context io;
    auto guard = boost::asio::make_work_guard(io);
    const bool outage = std::string_view(scenario) == "outage";

    auto client = std::make_unique<MqttClient>(io, std::forward<ClientArgs>(cargs)...);
    client->brokers(host(), broker.port()).credentials(std::string("mqtt5-bench-") + scenario).async_run(boost::asio::detached);
    std::thread t([&] { io.run(); });

    // Wait until connected: a QoS 1 publish completes only once acknowledged.
    std::atomic<bool> ready { false };
    boost::asio::post(io, [&] {
        client->template async_publish<mqtt5::qos_e::at_least_once>("bench/warmup", "x", mqtt5::retain_e::no, mqtt5::publish_props {},
            [&](mqtt5::error_code, mqtt5::reason_code, mqtt5::puback_props) { ready = true; });
    });
    wait_for([&] { return ready.load(); }, 5s);
    if (outage) {
        broker.kill();
        std::this_thread::sleep_for(300ms);
    }

    std::atomic<std::uint64_t> done { 0 };
    std::atomic<std::uint64_t> errors { 0 };
    const bool qos0 = std::string_view(scenario) == "qos0";
    const std::string topic = std::string("bench/mqtt5-") + (from_io_thread ? "io/" : "posted/") + scenario;
    std::unique_ptr<Subscriber> sub;
    if (!outage)
        sub = std::make_unique<Subscriber>(broker, topic);
    std::uint64_t started = 0; // io-thread mode only
    std::function<void()> publish_one;
    auto refill = [&] {
        if (from_io_thread && !outage && started < n) {
            ++started;
            publish_one();
        }
    };
    publish_one = [&] {
        if (qos0)
            client->template async_publish<mqtt5::qos_e::at_most_once>(topic, payload, mqtt5::retain_e::no,
                mqtt5::publish_props {}, [&](mqtt5::error_code ec) {
                    if (ec)
                        errors.fetch_add(1, std::memory_order_relaxed);
                    done.fetch_add(1, std::memory_order_relaxed);
                    refill();
                });
        else
            client->template async_publish<mqtt5::qos_e::at_least_once>(topic, payload, mqtt5::retain_e::no,
                mqtt5::publish_props {}, [&](mqtt5::error_code ec, mqtt5::reason_code rc, mqtt5::puback_props) {
                    if (ec || rc)
                        errors.fetch_add(1, std::memory_order_relaxed);
                    done.fetch_add(1, std::memory_order_relaxed);
                    refill();
                });
    };
    Measure m;
    if (from_io_thread) {
        // Same window, refilled from completion handlers on the io thread.
        boost::asio::post(io, [&] {
            const std::uint64_t first = outage ? n : std::min<std::uint64_t>(n, 4096);
            for (std::uint64_t k = 0; k < first; ++k)
                publish_one();
            started = first;
        });
    } else {
        // Keep at most `window` publishes outstanding, matching fuse-mqtt's
        // 4096 slots (and staying inside the 65,535 packet ids).
        constexpr std::uint64_t window = 4096;
        for (std::uint64_t k = 0; k < n; ++k) {
            while (!outage && k - done.load(std::memory_order_relaxed) >= window)
                std::this_thread::yield();
            boost::asio::post(io, publish_one);
        }
    }
    bool complete = true;
    if (outage)
        std::this_thread::sleep_for(200ms); // let the posted publishes be queued
    else
        complete = wait_for([&] { return done.load() == n; }, 120s);
    auto r = m.finish(n, complete);
    r.failed = errors.load();
    if (sub)
        r.delivered = sub->wait_for_count(n);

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

Result run_mqtt5(Broker& broker, const char* scenario, std::uint64_t n, const std::string& payload, bool from_io_thread) {
    namespace mqtt5 = boost::mqtt5;
    if (!g_tls)
        return run_mqtt5_with<mqtt5::mqtt_client<boost::asio::ip::tcp::socket>>(broker, scenario, n, payload, from_io_thread);
    return run_mqtt5_with<mqtt5::mqtt_client<boost::asio::ssl::stream<boost::asio::ip::tcp::socket>, boost::asio::ssl::context>>(
        broker, scenario, n, payload, from_io_thread, client_context(broker));
}
#endif

} // namespace

int main(int argc, char** argv) {
    std::uint64_t n = 100'000;
    std::size_t payload_size = 64;
    bool pool = false;
    for (int i = 1; i < argc; ++i) {
        const std::string_view a = argv[i];
        if (a == "--messages" && i + 1 < argc)
            n = std::strtoull(argv[++i], nullptr, 10);
        else if (a == "--payload" && i + 1 < argc)
            payload_size = std::strtoul(argv[++i], nullptr, 10);
        else if (a == "--tls")
            g_tls = true;
        else if (a == "--openssl-pool")
            pool = true;
        else if (a == "--mqtt5")
            g_mqtt5 = true;
        else {
            std::fprintf(stderr, "unknown argument: %s\n", argv[i]);
            return 2;
        }
    }
    // Before anything touches OpenSSL (the broker generates its certificate).
    if (pool && !fusemqtt::openssl_pool::install()) {
        std::fprintf(stderr, "openssl_pool::install() failed\n");
        return 1;
    }
    if (!Broker::available()) {
        std::fprintf(stderr, "mosquitto not found (set MOSQUITTO or PATH)\n");
        return 1;
    }
    const std::string payload(payload_size, 'p');
    Broker::Options bo;
    bo.tls = g_tls;
    bo.plain_listener = g_tls; // for the delivery checker
    Broker broker { bo };

    std::printf("%llu messages, %zu-byte payload, topic of 28 bytes, %s%s; fuse-mqtt speaks MQTT %s, Boost.MQTT5 MQTT 5\n\n",
        static_cast<unsigned long long>(n), payload_size, g_tls ? "TLS" : "plain TCP",
        pool ? ", OpenSSL pool installed (both libraries)" : "", g_mqtt5 ? "5" : "3.1.1");
    std::printf("| %-23s | %-6s | %9s | %12s | %10s | %14s | %6s | %9s |\n", "library", "test", "messages", "msgs/s", "allocs/msg", "peak heap KiB", "failed", "delivered");
    std::printf("|-------------------------|--------|-----------|--------------|------------|----------------|--------|-----------|\n");
    for (const char* scenario : { "qos0", "qos1", "outage" }) {
        print(g_mqtt5 ? "fuse-mqtt (MQTT 5)" : "fuse-mqtt (MQTT 3.1.1)", scenario, run_fuse(broker, scenario, n, payload));
#ifdef HAVE_BOOST_MQTT5
        print("Boost.MQTT5 (posted)", scenario, run_mqtt5(broker, scenario, n, payload, false));
        print("Boost.MQTT5 (io thread)", scenario, run_mqtt5(broker, scenario, n, payload, true));
#endif
    }
    std::printf("\nfuse-mqtt allocates its fixed footprint once, at construction: %.1f KiB\n"
                "(4096 outbound slots of %zu bytes, receive buffer, subscription table).\n",
        static_cast<double>(g_fuse_footprint) / 1024.0, 64 + payload_size);
}
