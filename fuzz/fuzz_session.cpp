// libFuzzer target: core::Session alone, no I/O. The input is a script of
// operations (bytes from the broker in any chunking, partial writes, time
// passing, publishes with MQTT 5 options, subscribe/unsubscribe, a closed
// connection, reconnects, stop), so state interleavings the client fuzzer
// cannot reach run here. Checks: everything written is well-formed MQTT,
// packet ids never leak past the queue's capacity, stats stay consistent,
// and nothing hangs.
#include <algorithm>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <string>
#include <vector>

#include <fuzzer/FuzzedDataProvider.h>

#include <fuse-mqtt/core/session.hpp>

using namespace fusemqtt;

namespace {

void check(bool ok) {
    if (!ok)
        std::abort();
}

struct Events final : core::SessionEvents {
    std::size_t messages = 0;
    void on_message(const Message& m) override {
        // Views must be readable during the call.
        volatile std::size_t sum = 0;
        for (auto b : m.payload)
            sum = sum + b;
        for (auto c : m.topic)
            sum = sum + static_cast<std::uint8_t>(c);
        m.for_each_user_property([&](std::string_view k, std::string_view v) { sum = sum + k.size() + v.size(); });
        ++messages;
    }
};

// Parse what the session wrote: whole packets, valid headers, client packets only.
struct WireCheck {
    std::vector<std::uint8_t> bytes;
    void add(const std::uint8_t* p, std::size_t n) {
        bytes.insert(bytes.end(), p, p + n);
        std::size_t pos = 0;
        for (;;) {
            codec::Header h {};
            const auto st = codec::parse_header({ bytes.data() + pos, bytes.size() - pos }, h);
            check(st != codec::ParseStatus::Malformed);
            if (st == codec::ParseStatus::NeedMore || bytes.size() - pos < h.total_length())
                break;
            check(h.type != codec::PacketType::CONNACK && h.type != codec::PacketType::SUBACK);
            pos += h.total_length();
        }
        bytes.erase(bytes.begin(), bytes.begin() + static_cast<std::ptrdiff_t>(pos));
    }
    void reset() { bytes.clear(); }
};

// A well-formed broker packet with fuzzer-chosen fields, so the states
// behind CONNACK (SUBACK, PUBACK, incoming PUBLISH, aliases, DISCONNECT)
// are reached as often as raw bytes reach the parser's corners.
std::vector<std::uint8_t> broker_packet(FuzzedDataProvider& in, bool v5) {
    auto u8 = [&] { return in.ConsumeIntegral<std::uint8_t>(); };
    auto bit = [&] { return static_cast<std::uint8_t>(in.ConsumeBool() ? 1 : 0); };
    const std::uint8_t id_lo = in.ConsumeIntegralInRange<std::uint8_t>(1, 24); // ids are handed out low first
    std::vector<std::uint8_t> b;
    switch (in.ConsumeIntegralInRange<int>(0, 6)) {
    case 0: // CONNACK
        if (!v5)
            return { 0x20, 0x02, bit(), static_cast<std::uint8_t>(in.ConsumeBool() ? 0 : u8() % 6) };
        {
            const std::uint8_t sp = bit();
            const std::uint8_t rc = in.ConsumeBool() ? 0 : u8();
            const std::uint8_t rm = in.ConsumeIntegralInRange<std::uint8_t>(1, 8);
            const std::uint8_t mq = in.ConsumeIntegralInRange<std::uint8_t>(0, 1);
            const std::uint8_t ra = in.ConsumeIntegralInRange<std::uint8_t>(0, 1);
            const std::uint8_t am = in.ConsumeIntegralInRange<std::uint8_t>(0, 4);
            return { 0x20, 13, sp, rc, 10, 0x21, 0, rm, 0x24, mq, 0x25, ra, 0x22, 0, am };
        }
    case 1: // SUBACK
        if (v5)
            return { 0x90, 0x04, 0, id_lo, 0, u8() };
        return { 0x90, 0x03, 0, id_lo, u8() };
    case 2: // UNSUBACK
        if (v5)
            return { 0xB0, 0x04, 0, id_lo, 0, u8() };
        return { 0xB0, 0x02, 0, id_lo };
    case 3: // PUBACK
        if (v5 && in.ConsumeBool())
            return { 0x40, 0x03, 0, id_lo, u8() };
        return { 0x40, 0x02, 0, id_lo };
    case 4: { // PUBLISH
        static const char* const topics[] = { "a", "a/b", "x/y/z", "" };
        const std::string_view topic = topics[in.ConsumeIntegralInRange<std::size_t>(0, 3)];
        const auto payload = in.ConsumeBytes<std::uint8_t>(in.ConsumeIntegralInRange<std::size_t>(0, 40));
        const std::uint8_t qos = in.ConsumeIntegralInRange<std::uint8_t>(0, 1);
        b.resize(64 + topic.size() + payload.size());
        std::size_t n = 0;
        if (v5) {
            codec::v5::PublishProperties pp;
            pp.topic_alias = in.ConsumeIntegralInRange<std::uint16_t>(0, 4);
            if (in.ConsumeBool())
                pp.content_type = "c";
            n = codec::v5::encode_publish(b, topic, payload, qos, in.ConsumeBool(), false, qos ? id_lo : 0, pp);
        } else {
            n = codec::encode_publish(b, topic.empty() ? "e" : topic, payload, qos, in.ConsumeBool(), false, qos ? id_lo : 0);
        }
        b.resize(n);
        return b;
    }
    case 5:
        return { 0xD0, 0x00 }; // PINGRESP
    default: // DISCONNECT
        if (v5)
            return { 0xE0, 0x01, u8() };
        return { 0xE0, 0x00 };
    }
}

} // namespace

extern "C" int LLVMFuzzerTestOneInput(const std::uint8_t* data, std::size_t size) {
    FuzzedDataProvider in { data, size };
    core::SessionOptions o;
    o.protocol = in.ConsumeBool() ? Protocol::V5 : Protocol::V311;
    o.client_id = "fuzz";
    o.outbound_slots = in.ConsumeIntegralInRange<std::size_t>(1, 16);
    o.outbound_slot_size = in.ConsumeIntegralInRange<std::size_t>(16, 512);
    o.receive_buffer_size = in.ConsumeIntegralInRange<std::size_t>(16, 1024);
    o.max_pending_acks = in.ConsumeIntegralInRange<std::size_t>(1, 8);
    o.max_write_batch = in.ConsumeIntegralInRange<std::size_t>(1, 8);
    o.max_subscriptions = 4;
    o.max_filter_length = 32;
    o.keep_alive_seconds = in.ConsumeIntegralInRange<std::uint16_t>(0, 5);
    o.overflow = static_cast<OverflowPolicy>(in.ConsumeIntegralInRange<int>(0, 2));
    if (o.protocol == Protocol::V5) {
        o.topic_aliases_out = in.ConsumeIntegralInRange<std::uint16_t>(0, 3);
        o.topic_aliases_in = in.ConsumeIntegralInRange<std::uint16_t>(0, 3);
        o.topic_alias_length = 16;
        if (in.ConsumeBool())
            o.receive_maximum = in.ConsumeIntegralInRange<std::uint16_t>(1, 4);
    }
    const auto need = core::Session<>::memory_needed(o);
    check(need > 0);
    alignas(core::max_align) static std::byte block[256 * 1024];
    check(need <= sizeof block);
    Events ev;
    core::NullLock lock;
    core::Session<> s { o, { block, need }, ev, lock };
    check(s.error() == core::ConfigError::None);

    static const char* const topics[] = { "a", "a/b", "long/topic/name", "x/y/z", "a/+", "" };
    WireCheck wire;
    std::int64_t now = 1;
    s.start(now);
    std::uint64_t epoch = s.epoch();

    while (in.remaining_bytes() > 0) {
        if (s.epoch() != epoch) { // the adapter closes the connection
            epoch = s.epoch();
            wire.reset();
        }
        switch (in.ConsumeIntegralInRange<int>(0, 11)) {
        case 0: // connect
            if (s.take_connect_request()) {
                if (in.ConsumeBool())
                    s.transport_connected(now);
                else
                    s.transport_closed(now);
            }
            break;
        case 1:
        case 2: { // bytes from the broker
            if (!s.wants_read())
                break;
            auto space = s.read_space();
            check(!space.empty());
            const auto chunk = in.ConsumeBytes<std::uint8_t>(in.ConsumeIntegralInRange<std::size_t>(1, space.size()));
            if (chunk.empty())
                break;
            std::memcpy(space.data(), chunk.data(), chunk.size());
            s.received(chunk.size(), now);
            break;
        }
        case 3: { // a write, maybe partial
            const auto bufs = s.write_buffers(now);
            std::size_t total = 0;
            for (const auto& b : bufs)
                total += b.size;
            if (total == 0)
                break;
            const std::size_t n = in.ConsumeIntegralInRange<std::size_t>(1, total);
            std::size_t left = n;
            for (const auto& b : bufs) {
                const std::size_t k = left < b.size ? left : b.size;
                wire.add(b.data, k);
                left -= k;
                if (left == 0)
                    break;
            }
            s.wrote(n, now);
            break;
        }
        case 4: // time passes
            now += in.ConsumeIntegralInRange<std::int64_t>(1, 3000);
            s.tick(now);
            break;
        case 5:
        case 6: { // publish
            const char* t = topics[in.ConsumeIntegralInRange<std::size_t>(0, 5)];
            const auto payload = in.ConsumeBytes<std::uint8_t>(in.ConsumeIntegralInRange<std::size_t>(0, 64));
            PublishOptions po;
            std::string ct;
            if (o.protocol == Protocol::V5 && in.ConsumeBool()) {
                po.message_expiry = in.ConsumeIntegralInRange<std::uint32_t>(0, 3);
                ct = in.ConsumeRandomLengthString(8);
                po.content_type = ct;
            }
            const auto r = s.publish(t, payload, in.ConsumeIntegralInRange<std::uint8_t>(0, 2), in.ConsumeBool(), po, now);
            if (s.stopped_locked()) // validation errors come first; nothing is queued
                check(!queued(r));
            break;
        }
        case 7: { // subscribe / unsubscribe
            const char* f = topics[in.ConsumeIntegralInRange<std::size_t>(0, 5)];
            if (in.ConsumeBool())
                s.subscribe(f, in.ConsumeIntegralInRange<std::uint8_t>(0, 1), 1);
            else
                s.unsubscribe(f);
            break;
        }
        case 8:
            s.transport_closed(now);
            break;
        case 9:
            if (in.ConsumeIntegralInRange<int>(0, 7) == 0)
                s.stop(now);
            break;
        default: { // a well-formed packet from the broker
            const auto pkt = broker_packet(in, o.protocol == Protocol::V5);
            std::size_t pos = 0;
            while (pos < pkt.size() && s.wants_read()) {
                auto space = s.read_space();
                const std::size_t n = std::min(space.size(), pkt.size() - pos);
                std::memcpy(space.data(), pkt.data() + pos, n);
                pos += n;
                s.received(n, now);
            }
            break;
        }
        }
        const auto st = s.stats_locked();
        check(st.queued <= st.capacity);
        check(st.packet_ids_in_use <= st.capacity + o.max_subscriptions);
        if (const auto d = s.next_deadline(); d != 0)
            check(d > 0);
    }
    return 0;
}
