// Soak test: rounds of QoS 1 traffic with a random fault injected in each,
// checking after every round that nothing was lost and that memory, file
// descriptors and packet ids are back where they were.
//
// Hidden from the default run. To run it:
//   FUSE_MQTT_SOAK_SECONDS=3600 fuse_mqtt_integration_tests '[soak]'
// FUSE_MQTT_SOAK_SEED repeats a run; the seed is printed at the start.
#include <catch2/catch_test_macros.hpp>

#include <array>
#include <atomic>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <dirent.h>
#include <mutex>
#include <random>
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

namespace {

int open_fds() {
    int n = 0;
    if (DIR* d = ::opendir("/proc/self/fd")) {
        while (::readdir(d))
            ++n;
        ::closedir(d);
    }
    return n - 3; // ".", ".." and the directory itself
}

std::uint64_t env_or(const char* name, std::uint64_t fallback) {
    const char* v = std::getenv(name);
    return v ? std::strtoull(v, nullptr, 10) : fallback;
}

// Payload: round number and sequence number within the round.
std::array<std::uint8_t, 16> payload(std::uint64_t round, std::uint64_t seq) {
    std::array<std::uint8_t, 16> p {};
    std::memcpy(p.data(), &round, 8);
    std::memcpy(p.data() + 8, &seq, 8);
    return p;
}

// Which sequence numbers of the current round arrived. Reused every round,
// so it does not allocate after construction.
struct RoundSink {
    std::mutex mutex;
    std::uint64_t round = 0;
    std::vector<std::uint8_t> seen;
    std::uint64_t unique = 0;
    std::uint64_t duplicates = 0;
    std::uint64_t stale = 0; // from an earlier round (late redelivery)

    explicit RoundSink(std::size_t max)
        : seen(max, 0) { }

    void begin(std::uint64_t r) {
        std::lock_guard l { mutex };
        round = r;
        std::fill(seen.begin(), seen.end(), std::uint8_t { 0 });
        unique = 0;
    }
    void add(const Message& m) {
        std::uint64_t r = 0, s = 0;
        if (m.payload.size() != 16)
            return;
        std::memcpy(&r, m.payload.data(), 8);
        std::memcpy(&s, m.payload.data() + 8, 8);
        std::lock_guard l { mutex };
        if (r != round) {
            ++stale;
            return;
        }
        if (s < seen.size()) {
            if (seen[s])
                ++duplicates;
            else {
                seen[s] = 1;
                ++unique;
            }
        }
    }
    std::uint64_t unique_count() {
        std::lock_guard l { mutex };
        return unique;
    }
};

enum class Fault { DropLink, BlackHole, SlowLink, GracefulRestart, Kill, None };
const char* name(Fault f) {
    switch (f) {
    case Fault::DropLink: return "drop link";
    case Fault::BlackHole: return "black hole";
    case Fault::SlowLink: return "slow link";
    case Fault::GracefulRestart: return "broker restart";
    case Fault::Kill: return "broker SIGKILL";
    case Fault::None: return "none";
    }
    return "?";
}

struct Checkpoint {
    std::int64_t live_bytes;
    int fds;
    std::size_t packet_ids;
    std::size_t queued;
};

} // namespace

TEST_CASE("soak: random faults for a long time", "[.][soak][integration]") {
    if (!Broker::available())
        SKIP("mosquitto not available");
    const auto seconds = env_or("FUSE_MQTT_SOAK_SECONDS", 60);
    const auto seed = env_or("FUSE_MQTT_SOAK_SEED", std::random_device {}());
    std::printf("[soak] %llu s, seed %llu\n", static_cast<unsigned long long>(seconds), static_cast<unsigned long long>(seed));
    std::mt19937_64 rng { seed };

    Broker::Options bo;
    bo.persistence = true; // sessions survive graceful restarts
    Broker broker { bo };
    Proxy proxy { broker.port(), Proxy::Options {} };
    IoThread t;

    constexpr std::size_t max_round = 5'000;
    RoundSink sink { max_round };
    std::atomic<int> sub_acks { 0 };
    auto so = local_options(proxy.port_str(), "soak-sub");
    so.clean_session = false;
    so.keep_alive_seconds = 1;
    so.outbound_slots = 16;
    so.max_pending_acks = 256;
    ClientCallbacks scb;
    scb.on_message = [&](const Message& m) { sink.add(m); };
    scb.on_suback = [&](std::uint64_t, std::string_view, bool g) { sub_acks += g; };
    auto sub = TcpClient::create(t.io, so, scb);
    sub->subscribe("soak/#", 1);
    sub->start();
    REQUIRE(wait_for([&] { return sub_acks.load() >= 1; }));

    auto po = local_options(proxy.port_str(), "soak-pub");
    po.clean_session = false;
    po.keep_alive_seconds = 1;
    po.outbound_slots = 1'024;
    po.overflow = OverflowPolicy::Block;
    if (po.protocol == Protocol::V5)
        po.topic_aliases_out = 4; // MQTT 5: aliases must survive every fault too
    std::atomic<int> pub_connects { 0 };
    ClientCallbacks pcb;
    pcb.on_connect = [&](bool) { ++pub_connects; };
    auto pub = TcpClient::create(t.io, po, pcb);
    pub->start();
    REQUIRE(wait_for([&] { return pub_connects.load() >= 1; }));

    std::vector<Checkpoint> checkpoints;
    checkpoints.reserve(100'000);
    std::uint64_t published = 0, lost_after_kill = 0, rounds = 0, incomplete = 0;
    std::array<std::uint64_t, 6> fault_counts {};
    const auto end = std::chrono::steady_clock::now() + std::chrono::seconds { seconds };

    for (std::uint64_t round = 1; std::chrono::steady_clock::now() < end; ++round) {
        const auto fault = static_cast<Fault>(std::uniform_int_distribution<int> { 0, 5 }(rng));
        const auto delay = std::chrono::milliseconds { std::uniform_int_distribution<int> { 0, 300 }(rng) };
        const auto count = std::uniform_int_distribution<std::uint64_t> { 200, max_round }(rng);
        ++fault_counts[static_cast<std::size_t>(fault)];
        sink.begin(round);

        std::thread injector([&, fault, delay] {
            std::this_thread::sleep_for(delay);
            switch (fault) {
            case Fault::DropLink:
                proxy.drop_connections();
                break;
            case Fault::BlackHole: // longer than 1.5 x keep alive
                proxy.set_blackhole(true);
                std::this_thread::sleep_for(2500ms);
                proxy.drop_connections();
                proxy.set_blackhole(false);
                break;
            case Fault::SlowLink:
                proxy.set_link(7, 1ms);
                std::this_thread::sleep_for(1000ms);
                proxy.set_link(1 << 16, 0ms);
                break;
            case Fault::GracefulRestart:
                broker.restart();
                break;
            case Fault::Kill:
                broker.kill();
                broker.start();
                break;
            case Fault::None:
                break;
            }
        });
        for (std::uint64_t k = 0; k < count; ++k)
            if (pub->publish("soak/data", payload(round, k), 1) == PublishResult::Queued)
                ++published;
        injector.join();

        const bool drained = pub->wait_until_drained(60s);
        const bool complete = wait_for([&] { return sink.unique_count() == count; }, 30s);
        if (!complete && fault == Fault::Kill)
            lost_after_kill += count - sink.unique_count(); // the broker lost what it had accepted
        else if (!complete || !drained) {
            ++incomplete;
            std::printf("[soak] round %llu (%s): drained %d, received %llu of %llu\n",
                static_cast<unsigned long long>(round), name(fault), drained,
                static_cast<unsigned long long>(sink.unique_count()), static_cast<unsigned long long>(count));
        }

        std::this_thread::sleep_for(200ms); // let the last acks settle
        const auto st = pub->stats();
        checkpoints.push_back({ alloc_counter::snapshot().live_bytes, open_fds(), st.packet_ids_in_use, st.queued });
        rounds = round;
    }

    const auto ps = pub->stats();
    const auto ss = sub->stats();
    const auto& first = checkpoints.at(std::min<std::size_t>(1, checkpoints.size() - 1)); // after warm-up
    const auto& last = checkpoints.back();
    std::int64_t max_live = 0;
    int max_fds = 0;
    for (const auto& c : checkpoints) {
        max_live = std::max(max_live, c.live_bytes);
        max_fds = std::max(max_fds, c.fds);
    }
    std::printf("[soak] %llu rounds, %llu published, %llu acked, %llu resent, %llu reconnects (pub), %llu (sub)\n",
        static_cast<unsigned long long>(rounds), static_cast<unsigned long long>(published),
        static_cast<unsigned long long>(ps.acked), static_cast<unsigned long long>(ps.resent),
        static_cast<unsigned long long>(ps.connects - 1), static_cast<unsigned long long>(ss.connects - 1));
    std::printf("[soak] faults: drop %llu, black hole %llu, slow %llu, restart %llu, kill %llu, none %llu\n",
        static_cast<unsigned long long>(fault_counts[0]), static_cast<unsigned long long>(fault_counts[1]),
        static_cast<unsigned long long>(fault_counts[2]), static_cast<unsigned long long>(fault_counts[3]),
        static_cast<unsigned long long>(fault_counts[4]), static_cast<unsigned long long>(fault_counts[5]));
    std::printf("[soak] subscriber: %llu duplicates, %llu stale; %llu lost to broker SIGKILL (not stored by the broker)\n",
        static_cast<unsigned long long>(sink.duplicates), static_cast<unsigned long long>(sink.stale),
        static_cast<unsigned long long>(lost_after_kill));
    std::printf("[soak] live heap after round 2: %lld, last: %lld, max: %lld bytes; fds %d -> %d (max %d)\n",
        static_cast<long long>(first.live_bytes), static_cast<long long>(last.live_bytes), static_cast<long long>(max_live),
        first.fds, last.fds, max_fds);

    REQUIRE(incomplete == 0);
    REQUIRE(ps.acked == published);
    REQUIRE(ps.dropped_overflow == 0);
    REQUIRE(ps.dropped_on_disconnect == 0);
    REQUIRE(ps.handler_heap_fallbacks == 0);
    REQUIRE(ss.handler_heap_fallbacks == 0);
    REQUIRE(last.queued == 0);
    REQUIRE(last.packet_ids == 0);
    REQUIRE(last.fds <= first.fds);
    // The heap includes the in-process proxy's buffers (64 KiB per direction
    // per connection), so allow it some slack; the clients themselves are fixed.
    REQUIRE(last.live_bytes <= first.live_bytes + 256 * 1024);
    stop_client(pub);
    stop_client(sub);
}
