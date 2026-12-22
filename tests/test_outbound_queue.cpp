#include <catch2/catch_test_macros.hpp>

#include <string>
#include <vector>

#include "owned.hpp"

using namespace fusemqtt;
using test::OutboundQueue;
using Index = OutboundQueue::Index;

namespace {

struct Fixture {
    PacketIds ids;
    OutboundQueue q;
    explicit Fixture(std::size_t slots, std::size_t slot_size = 64)
        : q { slots, slot_size } { }

    // Enqueue a message whose payload is `tag`; returns its packet id.
    std::uint16_t add(const std::string& tag, std::uint8_t qos, bool evict = true, OutboundQueue::Reserve* r = nullptr) {
        Index i {};
        const auto res = q.reserve(evict, ids, i);
        if (r)
            *r = res;
        if (res == OutboundQueue::Reserve::Full)
            return 0;
        const std::uint16_t id = qos ? ids.acquire() : 0;
        const auto n = codec::encode_publish(q.slot_data(i), "t",
            { reinterpret_cast<const std::uint8_t*>(tag.data()), tag.size() }, qos, false, false, id);
        q.commit(i, n, qos, id);
        return id;
    }

    // Payload of slot i (the last bytes of the encoding).
    std::string payload(Index i) {
        auto e = q.encoded(i);
        codec::Header h {};
        codec::parse_header(e, h);
        auto p = codec::decode_publish(h.flags, e.subspan(h.header_length));
        return { reinterpret_cast<const char*>(p->payload.data()), p->payload.size() };
    }

    std::vector<std::string> write_all(std::vector<Index>* items = nullptr) {
        std::vector<Index> buf(q.capacity());
        const auto n = q.take_for_write(buf.data(), buf.size(), 1 << 20);
        buf.resize(n);
        std::vector<std::string> out;
        for (auto i : buf)
            out.push_back(payload(i));
        if (items)
            *items = buf;
        return out;
    }
};

}

TEST_CASE("messages are written in publish order", "[queue]") {
    Fixture f { 4 };
    f.add("a", 0);
    f.add("b", 1);
    f.add("c", 0);
    std::vector<Index> items;
    REQUIRE(f.write_all(&items) == std::vector<std::string> { "a", "b", "c" });
    f.q.write_done(items.data(), items.size(), f.ids);
    REQUIRE(f.q.size() == 1); // only the QoS 1 message waits for its ack
}

TEST_CASE("QoS 1 messages stay until acknowledged", "[queue]") {
    Fixture f { 4 };
    const auto id = f.add("a", 1);
    std::vector<Index> items;
    f.write_all(&items);
    f.q.write_done(items.data(), items.size(), f.ids);
    REQUIRE(f.q.size() == 1);
    REQUIRE(f.ids.in_use(id));
    REQUIRE(f.q.ack(id, f.ids));
    REQUIRE(f.q.empty());
    REQUIRE_FALSE(f.ids.in_use(id));
    REQUIRE_FALSE(f.q.ack(id, f.ids));
    REQUIRE(f.q.counters().unknown_acks == 1);
}

TEST_CASE("an ack that arrives before the write completes", "[queue]") {
    Fixture f { 4 };
    const auto id = f.add("a", 1);
    std::vector<Index> items;
    f.write_all(&items);
    REQUIRE(f.q.ack(id, f.ids));
    REQUIRE(f.q.size() == 1);
    f.q.write_done(items.data(), items.size(), f.ids);
    REQUIRE(f.q.empty());
}

TEST_CASE("connection loss re-queues unacknowledged QoS 1 with DUP, in order", "[queue]") {
    Fixture f { 8 };
    f.add("q1-a", 1);
    f.add("q0-b", 0);
    f.add("q1-c", 1);
    std::vector<Index> first;
    f.write_all(&first);
    f.q.write_done(first.data(), first.size(), f.ids);
    f.add("q1-d", 1); // pending, never written
    f.add("q0-e", 0);

    // A second write is in flight when the connection drops.
    std::vector<Index> second;
    {
        std::vector<Index> buf(1);
        buf.resize(f.q.take_for_write(buf.data(), 1, 1 << 20)); // only "q1-d"
        second = buf;
    }
    f.q.connection_lost(f.ids);

    std::vector<Index> again;
    REQUIRE(f.write_all(&again) == std::vector<std::string> { "q1-a", "q1-c", "q1-d", "q0-e" });
    for (std::size_t k = 0; k < 3; ++k)
        REQUIRE((f.q.encoded(again[k])[0] & codec::publish_dup_flag) != 0);
    REQUIRE((f.q.encoded(again[3])[0] & codec::publish_dup_flag) == 0);
    REQUIRE(f.q.counters().resent == 3);
}

TEST_CASE("QoS 0 caught mid-write is dropped on connection loss", "[queue]") {
    Fixture f { 4 };
    f.add("a", 0);
    std::vector<Index> items;
    f.write_all(&items);
    f.q.connection_lost(f.ids);
    REQUIRE(f.q.empty());
    REQUIRE(f.q.counters().dropped_on_disconnect == 1);
}

TEST_CASE("DropOldest evicts the oldest message that is not being written", "[queue]") {
    Fixture f { 3 };
    f.add("a", 1);
    f.add("b", 1);
    std::vector<Index> items;
    {
        std::vector<Index> buf(1);
        buf.resize(f.q.take_for_write(buf.data(), 1, 1 << 20)); // "a" is being written
        items = buf;
    }
    f.add("c", 0);
    OutboundQueue::Reserve r {};
    f.add("d", 0, true, &r);
    REQUIRE(r == OutboundQueue::Reserve::Evicted);
    REQUIRE(f.q.counters().dropped_overflow == 1);
    REQUIRE(f.write_all() == std::vector<std::string> { "c", "d" }); // "b" was evicted
}

TEST_CASE("RejectNew refuses when full", "[queue]") {
    Fixture f { 2 };
    f.add("a", 0, false);
    f.add("b", 0, false);
    OutboundQueue::Reserve r {};
    f.add("c", 0, false, &r);
    REQUIRE(r == OutboundQueue::Reserve::Full);
    REQUIRE(f.write_all() == std::vector<std::string> { "a", "b" });
}

TEST_CASE("take_for_write respects the byte budget but always takes one", "[queue]") {
    Fixture f { 4 };
    f.add("aaaa", 0);
    f.add("bbbb", 0);
    std::vector<Index> buf(4);
    REQUIRE(f.q.take_for_write(buf.data(), 4, 1) == 1);
    REQUIRE(f.q.take_for_write(buf.data(), 4, 1 << 20) == 1);
}

TEST_CASE("memory never grows: a full queue cycles through its slots", "[queue]") {
    Fixture f { 16 };
    for (int k = 0; k < 10'000; ++k)
        f.add("m" + std::to_string(k), static_cast<std::uint8_t>(k % 2));
    REQUIRE(f.q.size() == 16);
    REQUIRE(f.q.counters().dropped_overflow == 10'000 - 16);
    REQUIRE(f.ids.in_use_count() == 8);
}

TEST_CASE("packet ids skip ids in use and wrap", "[queue]") {
    PacketIds ids;
    REQUIRE(ids.acquire() == 1);
    REQUIRE(ids.acquire() == 2);
    ids.release(1);
    for (int k = 3; k <= 65'535; ++k)
        REQUIRE(ids.acquire() == k);
    REQUIRE(ids.acquire() == 1); // wrapped, 2 is still in use
    REQUIRE(ids.acquire() == 0); // exhausted
}

TEST_CASE("send limits: QoS 1 messages in flight stop at Receive Maximum, in order", "[queue][limits]") {
    Fixture f { 8 };
    const auto a = f.add("a", 1);
    const auto b = f.add("b", 1);
    f.add("c", 1);
    f.add("z", 0); // behind c, so it waits for c
    OutboundQueue::SendLimits l;
    l.max_qos1_inflight = 2;
    std::vector<Index> buf(8);
    auto n = f.q.take_for_write(buf.data(), buf.size(), 1 << 20, l);
    REQUIRE(n == 2);
    REQUIRE(f.q.qos1_inflight() == 2);
    f.q.write_done(buf.data(), n, f.ids);
    REQUIRE(f.q.take_for_write(buf.data(), buf.size(), 1 << 20, l) == 0);
    REQUIRE(f.q.ack(a, f.ids));
    REQUIRE(f.q.qos1_inflight() == 1);
    n = f.q.take_for_write(buf.data(), buf.size(), 1 << 20, l);
    REQUIRE(n == 2); // c, then the QoS 0 message
    REQUIRE(f.payload(buf[0]) == "c");
    REQUIRE(f.payload(buf[1]) == "z");
    f.q.write_done(buf.data(), n, f.ids);
    REQUIRE(f.q.qos1_inflight() == 2);
    // A lost connection puts them back as pending: no longer in flight.
    f.q.connection_lost(f.ids);
    REQUIRE(f.q.qos1_inflight() == 0);
    (void)b;
}

TEST_CASE("send limits: messages the broker forbids are named and dropped, never written", "[queue][limits]") {
    Fixture f { 8 };
    PacketIds& ids = f.ids;
    Index i {};
    REQUIRE(f.q.reserve(false, ids, i) == OutboundQueue::Reserve::Ok);
    const std::string big(40, 'x');
    auto n = codec::encode_publish(f.q.slot_data(i), "big", { reinterpret_cast<const std::uint8_t*>(big.data()), big.size() }, 0, false, false, 0);
    f.q.commit(i, n, 0, 0);
    REQUIRE(f.q.reserve(false, ids, i) == OutboundQueue::Reserve::Ok);
    n = codec::encode_publish(f.q.slot_data(i), "ret", {}, 0, true, false, 0);
    f.q.commit(i, n, 0, 0);
    f.add("q1", 1);
    f.add("ok", 0);

    OutboundQueue::SendLimits l;
    l.max_packet_size = 30;
    l.max_qos = 0;
    l.retain = false;
    std::vector<Index> buf(8);
    std::vector<std::pair<std::string, int>> dropped;
    for (;;) {
        REQUIRE(f.q.take_for_write(buf.data(), buf.size(), 1 << 20, l) == 0); // a forbidden one is first
        std::string_view t;
        const auto v = f.q.pending_head_violation(l, t);
        if (!v)
            break;
        dropped.emplace_back(t, v);
        f.q.drop_pending_head(ids, v);
        if (dropped.size() == 3)
            break;
    }
    REQUIRE(dropped == std::vector<std::pair<std::string, int>> { { "big", 0x95 }, { "ret", 0x9A }, { "t", 0x9B } });
    REQUIRE(f.q.counters().dropped_by_limits == 3);
    REQUIRE(ids.in_use_count() == 0); // the QoS 1 message's packet id was released
    REQUIRE(f.q.take_for_write(buf.data(), buf.size(), 1 << 20, l) == 1);
    REQUIRE(f.payload(buf[0]) == "ok");
}
