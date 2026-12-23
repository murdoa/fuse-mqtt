// The optional disk spool, against a real broker.
#include <catch2/catch_test_macros.hpp>

#include <array>
#include <atomic>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include <sys/wait.h>
#include <unistd.h>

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

struct TempDir {
    std::filesystem::path path;
    TempDir() {
        const char* tmp = std::getenv("TMPDIR");
        std::string t = std::string(tmp ? tmp : "/tmp") + "/fuse-mqtt-spool-it-XXXXXX";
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

std::array<std::uint8_t, 8> seq_payload(std::uint64_t n) {
    std::array<std::uint8_t, 8> p {};
    std::memcpy(p.data(), &n, sizeof n);
    return p;
}

// Records which sequence numbers arrived, and whether they arrived in order
// (ignoring redeliveries).
struct OrderedSink {
    std::mutex mutex;
    std::vector<std::uint8_t> seen;
    std::atomic<std::uint64_t> unique { 0 };
    std::uint64_t highest = 0;
    bool any = false;
    std::uint64_t out_of_order = 0;

    explicit OrderedSink(std::size_t n)
        : seen(n, 0) { }

    void add(const Message& m) {
        std::uint64_t n = 0;
        if (m.payload.size() != sizeof n)
            return;
        std::memcpy(&n, m.payload.data(), sizeof n);
        std::lock_guard l { mutex };
        if (n >= seen.size() || seen[n])
            return;
        seen[n] = 1;
        if (any && n < highest)
            ++out_of_order;
        highest = any ? std::max(highest, n) : n;
        any = true;
        unique.fetch_add(1);
    }
};

// A subscriber with a persistent session, so the broker keeps its messages
// while it is away (the broker runs with persistence).
std::shared_ptr<TcpClient> persistent_subscriber(IoThread& t, Broker& broker, const std::string& filter, OrderedSink& sink) {
    auto o = local_options(broker.port_str(), "spool-sub");
    o.clean_session = false;
    o.max_pending_acks = 256;
    ClientCallbacks cb;
    cb.on_message = [&sink](const Message& m) { sink.add(m); };
    auto sub = TcpClient::create(t.io, o, cb);
    sub->subscribe(filter, 1);
    sub->start();
    return sub;
}

ClientOptions spooled(Broker& broker, const std::string& id, const TempDir& d, SpoolOptions::Mode mode) {
    auto o = local_options(broker.port_str(), id);
    o.clean_session = false;
    o.outbound_slots = 64;
    o.outbound_slot_size = 128;
    o.spool.path = (d.path / "spool").string();
    o.spool.capacity_bytes = 4u << 20;
    o.spool.mode = mode;
    return o;
}

Broker::Options persistent() {
    Broker::Options o;
    o.persistence = true;
    return o;
}

} // namespace

TEST_CASE("spool (overflow): an outage longer than memory loses nothing, without allocating", "[integration][spool]") {
    REQUIRE_BROKER();
    TempDir d;
    Broker broker { persistent() };
    IoThread t;
    constexpr std::uint64_t N = 20'000; // far more than the 64 slots in memory
    OrderedSink sink { N };
    {
        // Subscribe once, then go away: the broker keeps the session and
        // queues messages for it. (A client left running would make
        // reconnect attempts, which allocate, during the measurement.)
        auto first = persistent_subscriber(t, broker, "spool/#", sink);
        REQUIRE(wait_for([&] { return first->active_subscriptions() == 1; }));
        stop_client(first);
    }
    broker.stop(); // graceful: the session is saved

    std::atomic<int> losses { 0 };
    std::atomic<int> connects { 0 };
    auto o = spooled(broker, "spool-pub", d, SpoolOptions::Mode::Overflow);
    o.reconnect_delay_min = 3s; // no reconnect attempt (which allocates) while measuring
    o.reconnect_delay_max = 3s;
    ClientCallbacks cb;
    cb.on_connection_lost = [&](const boost::system::error_code&) { ++losses; };
    cb.on_connect = [&](bool) { ++connects; };
    auto pub = TcpClient::create(t.io, o, cb);
    pub->start();
    REQUIRE(wait_for([&] { return losses.load() >= 1; })); // first attempt failed: broker down

    const auto before = alloc_counter::snapshot();
    std::uint64_t ok = 0;
    for (std::uint64_t k = 0; k < N; ++k)
        ok += pub->publish("spool/x", seq_payload(k), 1) == PublishResult::Queued;
    const auto after = alloc_counter::snapshot();
    const auto s = pub->stats();
    std::printf("[spool] %llu published while down: %zu in memory, %llu on disk (%llu KiB), %llu allocations\n",
        static_cast<unsigned long long>(ok), s.queued, static_cast<unsigned long long>(s.spool_stored),
        static_cast<unsigned long long>(s.spool_bytes_used / 1024),
        static_cast<unsigned long long>(after.allocations - before.allocations));
    REQUIRE(ok == N);
    REQUIRE(s.queued == 64);
    REQUIRE(s.spool_stored == N - 64);
    REQUIRE(s.dropped_overflow == 0);
    REQUIRE(after.allocations - before.allocations == 0);

    broker.start();
    auto sub = persistent_subscriber(t, broker, "spool/#", sink);
    REQUIRE(wait_for([&] { return connects.load() >= 1; }));
    REQUIRE(pub->wait_until_drained(60s));
    REQUIRE(wait_for([&] { return sink.unique.load() == N; }, 30s));
    const auto s2 = pub->stats();
    REQUIRE(s2.spool_stored == 0);
    REQUIRE(s2.spool_bytes_used == 0);
    {
        std::lock_guard l { sink.mutex };
        REQUIRE(sink.out_of_order == 0);
    }
    stop_client(pub);
    stop_client(sub);
}

TEST_CASE("spool (write-ahead): messages survive the client being restarted", "[integration][spool]") {
    REQUIRE_BROKER();
    TempDir d;
    Broker broker { persistent() };
    constexpr std::uint64_t N = 3'000;
    {
        // First run: broker unreachable, publish, shut down.
        broker.stop();
        IoThread t;
        auto pub = TcpClient::create(t.io, spooled(broker, "spool-wa", d, SpoolOptions::Mode::WriteAhead), {});
        pub->start();
        for (std::uint64_t k = 0; k < N; ++k)
            REQUIRE(pub->publish("wa/x", seq_payload(k), k % 2) == PublishResult::Queued);
        REQUIRE(pub->stats().spool_stored == N);
        stop_client(pub);
    }
    broker.start();
    IoThread t;
    OrderedSink sink { N };
    auto sub = persistent_subscriber(t, broker, "wa/#", sink);
    REQUIRE(wait_for([&] { return sub->active_subscriptions() == 1; }));

    // Second run: everything from the first is still there and gets sent.
    auto pub = TcpClient::create(t.io, spooled(broker, "spool-wa", d, SpoolOptions::Mode::WriteAhead), {});
    REQUIRE(pub->stats().spool_recovered == N);
    pub->start();
    REQUIRE(pub->wait_until_drained(30s));
    REQUIRE(wait_for([&] { return sink.unique.load() == N; }, 20s));
    REQUIRE(pub->stats().spool_stored == 0);
    stop_client(pub);
    stop_client(sub);
}

TEST_CASE("spool (write-ahead): messages survive the process crashing", "[integration][spool]") {
    REQUIRE_BROKER();
    TempDir d;
    Broker broker { persistent() };
    broker.stop();
    constexpr std::uint64_t N = 2'000;
    const auto opts = spooled(broker, "spool-crash", d, SpoolOptions::Mode::WriteAhead);

    // A child process publishes with the broker down, then dies without
    // running any destructor: nothing gets a chance to flush or tidy up.
    const pid_t child = ::fork();
    REQUIRE(child >= 0);
    if (child == 0) {
        boost::asio::io_context io;
        auto pub = TcpClient::create(io, opts, {});
        for (std::uint64_t k = 0; k < N; ++k)
            if (pub->publish("crash/x", seq_payload(k), 1) != PublishResult::Queued)
                ::_exit(2);
        ::_exit(0);
    }
    int status = 0;
    REQUIRE(::waitpid(child, &status, 0) == child);
    REQUIRE(WIFEXITED(status));
    REQUIRE(WEXITSTATUS(status) == 0);

    broker.start();
    IoThread t;
    OrderedSink sink { N };
    auto sub = persistent_subscriber(t, broker, "crash/#", sink);
    REQUIRE(wait_for([&] { return sub->active_subscriptions() == 1; }));
    auto pub = TcpClient::create(t.io, opts, {});
    const auto recovered = pub->stats().spool_recovered;
    std::printf("[spool] after the crash: %llu of %llu messages recovered\n", static_cast<unsigned long long>(recovered),
        static_cast<unsigned long long>(N));
    REQUIRE(recovered == N);
    pub->start();
    REQUIRE(pub->wait_until_drained(30s));
    REQUIRE(wait_for([&] { return sink.unique.load() == N; }, 20s));
    stop_client(pub);
    stop_client(sub);
}

TEST_CASE("spool: overflow policies apply when the spool is full too", "[integration][spool]") {
    REQUIRE_BROKER();
    TempDir d;
    Broker broker;
    broker.stop();
    IoThread t;

    auto o = spooled(broker, "spool-full", d, SpoolOptions::Mode::Overflow);
    o.outbound_slots = 8;
    o.spool.capacity_bytes = 64 * 1024; // about 1,300 records of 48 bytes
    o.spool.sync = SpoolOptions::Sync::None;

    SECTION("RejectNew") {
        o.overflow = OverflowPolicy::RejectNew;
        auto pub = TcpClient::create(t.io, o, {});
        std::uint64_t accepted = 0, rejected = 0;
        for (std::uint64_t k = 0; k < 5'000; ++k) {
            const auto r = pub->publish("full/x", seq_payload(k), 1);
            (r == PublishResult::Queued ? accepted : rejected) += 1;
        }
        const auto s = pub->stats();
        REQUIRE(rejected > 0);
        REQUIRE(accepted == s.queued + s.spool_stored);
        REQUIRE(s.rejected == rejected);
    }
    SECTION("DropOldest") {
        o.overflow = OverflowPolicy::DropOldest;
        auto pub = TcpClient::create(t.io, o, {});
        std::uint64_t dropped_results = 0;
        for (std::uint64_t k = 0; k < 5'000; ++k) {
            const auto r = pub->publish("full/x", seq_payload(k), 1);
            REQUIRE(queued(r));
            dropped_results += r == PublishResult::QueuedDroppedOldest;
        }
        const auto s = pub->stats();
        REQUIRE(s.spool_dropped > 0);
        // One publish may drop more than one record (small ones, or where
        // the ring wraps), but every drop is counted.
        REQUIRE(dropped_results > 0);
        REQUIRE(s.spool_dropped >= dropped_results);
        REQUIRE(s.queued + s.spool_stored + s.spool_dropped == 5'000);
    }
}

TEST_CASE("spool (write-ahead): no allocations while connected", "[integration][spool][alloc]") {
    REQUIRE_BROKER();
    TempDir d;
    Broker broker;
    IoThread t;
    constexpr std::uint64_t N = 5'000;
    std::atomic<std::uint64_t> received { 0 };
    std::atomic<int> subacks { 0 };
    auto o = spooled(broker, "spool-alloc", d, SpoolOptions::Mode::WriteAhead);
    // MQTT 5: with properties and Message Expiry, which the spool stores too.
    const fusemqtt::codec::v5::UserProperty ups[] { { "k", "v" } };
    PublishOptions po;
    if (o.protocol == Protocol::V5) {
        po.message_expiry = 600;
        po.content_type = "application/octet-stream";
        po.user_properties = ups;
    }
    o.clean_session = true;
    o.spool.sync = SpoolOptions::Sync::Periodic;
    o.spool.sync_interval = 100ms; // exercise syncing during the run
    ClientCallbacks cb;
    cb.on_suback = [&](std::uint64_t, std::string_view, bool g) { subacks += g; };
    cb.on_message = [&](const Message&) { received.fetch_add(1, std::memory_order_relaxed); };
    auto c = TcpClient::create(t.io, o, cb);
    c->subscribe("alloc/#", 1);
    c->start();
    REQUIRE(wait_for([&] { return subacks.load() == 1; }));

    const auto before = alloc_counter::snapshot();
    std::uint64_t ok = 0;
    for (std::uint64_t k = 0; k < N; ++k)
        ok += c->publish("alloc/x", seq_payload(k), static_cast<std::uint8_t>(k % 2), false, po) == PublishResult::Queued;
    const bool drained = c->wait_until_drained(30s);
    const bool all = wait_for([&] { return received.load() >= N; }, 30s);
    const auto after = alloc_counter::snapshot();
    std::printf("[spool-alloc] %llu published through the write-ahead spool, %llu received, %llu allocations\n",
        static_cast<unsigned long long>(ok), static_cast<unsigned long long>(received.load()),
        static_cast<unsigned long long>(after.allocations - before.allocations));
    REQUIRE(ok == N);
    REQUIRE(drained);
    REQUIRE(all);
    REQUIRE(after.allocations - before.allocations == 0);
    stop_client(c);
}
