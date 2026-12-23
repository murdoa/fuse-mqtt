// Uses every core part, so the core-rules check (check_core.cmake) sees the
// code a microcontroller build would contain. Built with -fno-exceptions
// -fno-rtti; never run. Inputs come through extern "C" parameters so nothing
// is folded away.

#include <fuse-mqtt/core/arena.hpp>
#include <fuse-mqtt/core/codec.hpp>
#include <fuse-mqtt/core/codec5.hpp>
#include <fuse-mqtt/core/errors.hpp>
#include <fuse-mqtt/core/outbound_queue.hpp>
#include <fuse-mqtt/core/packet_ids.hpp>
#include <fuse-mqtt/core/session.hpp>
#include <fuse-mqtt/core/subscription_table.hpp>
#include <fuse-mqtt/core/topic.hpp>
#include <fuse-mqtt/core/wire.hpp>

using namespace fusemqtt;

namespace {
core::Block<64 * 1024> block;
PacketIds ids;
}

extern "C" std::size_t core_rules_codec(const std::uint8_t* in, std::size_t n, std::uint8_t* out, std::size_t cap) {
    const std::span<const std::uint8_t> body { in, n };
    const std::span<std::uint8_t> o { out, cap };
    std::size_t r = 0;
    codec::Header h {};
    r += codec::parse_header(body, h) == codec::ParseStatus::Ok;
    if (auto p = codec::decode_publish(in[0], body))
        r += p->payload.size();
    if (auto c = codec::decode_connack(body))
        r += c->return_code;
    if (auto s = codec::decode_suback(body))
        r += s->return_code;
    r += codec::decode_packet_id(body).value_or(0);
    codec::ConnectFields cf;
    cf.client_id = { reinterpret_cast<const char*>(in), n };
    r += codec::encode_connect(o, cf);
    r += codec::encode_publish(o, "t", body, 1, false, false, 7);
    r += codec::encode_subscribe(o, 1, "a/#", 1) + codec::encode_unsubscribe(o, 1, "a/#");
    r += codec::encode_puback(o, 1) + codec::encode_pingreq(o) + codec::encode_disconnect(o);

    namespace v5 = codec::v5;
    if (auto p = v5::decode_publish(in[0], body))
        r += p->topic_alias + p->properties.raw().size();
    if (auto c = v5::decode_connack(body))
        r += c->receive_maximum;
    if (auto a = v5::decode_ack(body))
        r += a->reason_code;
    if (auto s = v5::decode_suback(body))
        r += s->reason_codes.size();
    if (auto s = v5::decode_unsuback(body))
        r += s->reason_codes.size();
    if (auto d = v5::decode_disconnect(body))
        r += d->reason_code;
    if (auto a = v5::decode_auth(0, body))
        r += a->reason_code;
    v5::ConnectFields c5;
    c5.client_id = cf.client_id;
    c5.properties.session_expiry = 60;
    c5.will = v5::Will {};
    r += v5::encode_connect(o, c5);
    v5::PublishProperties pp;
    pp.message_expiry = 9;
    pp.content_type = "x";
    r += v5::encode_publish(o, "t", body, 1, true, false, 7, pp) + v5::properties_size(pp);
    r += v5::property_value_offset(o, v5::PropertyId::message_expiry_interval);
    r += v5::encode_subscribe(o, 1, "a/#", v5::SubscribeOptions {}) + v5::encode_unsubscribe(o, 1, "a/#");
    r += v5::encode_puback(o, 1, in[0]) + v5::encode_disconnect(o, in[0], 5);
    v5::for_each_user_property(v5::Properties { body }, [&](std::string_view k, std::string_view) { r += k.size(); });
    return r;
}

extern "C" std::size_t core_rules_parts(const std::uint8_t* in, std::size_t n) {
    core::Arena arena { block.span() };
    core::OutboundQueue q { arena, in[0] + 1u, 256 };
    core::SubscriptionTable t { arena, in[1] + 1u, 64 };
    if (!arena.ok() || !q.valid() || !t.valid())
        return 0;
    std::size_t r = 0;
    core::OutboundQueue::Index i {};
    if (q.reserve(true, ids, i) != core::OutboundQueue::Reserve::Full) {
        const auto id = ids.acquire();
        q.commit(i, codec::encode_publish(q.slot_data(i), "a/b", { in, n }, 1, false, false, id), 1, id);
    }
    core::OutboundQueue::Index batch[8];
    const auto k = q.take_for_write(batch, 8, 4096, core::OutboundQueue::SendLimits {});
    q.write_done(batch, k, ids);
    r += q.ack(static_cast<std::uint16_t>(in[2]), ids);
    q.connection_lost(ids);
    r += q.topic_of(1).size();
    r += t.subscribe({ reinterpret_cast<const char*>(in), n }, 1, 7) == core::SubscriptionTable::Result::Ok;
    std::uint64_t tag = 0;
    r += t.match("a/b", tag) + static_cast<std::size_t>(tag);
    r += topic::matches("a/+", { reinterpret_cast<const char*>(in), n });
    r += static_cast<std::size_t>(core::connack_error(in[0]).code);
    return r;
}

namespace {
struct Events final : core::SessionEvents {
    std::size_t n = 0;
    void on_message(const Message& m) override { n += m.payload.size(); }
};
core::Block<32 * 1024> session_block;
}

// The whole session, both protocols, driven with bytes from `in`.
extern "C" std::size_t core_rules_session(const std::uint8_t* in, std::size_t n, int v5) {
    core::SessionOptions o;
    o.protocol = v5 ? Protocol::V5 : Protocol::V311;
    o.client_id = "c";
    o.outbound_slots = 8;
    o.outbound_slot_size = 256;
    o.receive_buffer_size = 1024;
    o.topic_aliases_out = 4;
    o.topic_aliases_in = 4;
    Events ev;
    core::NullLock lock;
    if (core::Session<>::memory_needed(o) > sizeof session_block.bytes)
        return 0;
    core::Session<> s { o, session_block.span(), ev, lock };
    if (s.error() != core::ConfigError::None)
        return 0;
    std::int64_t now = 1;
    s.start(now);
    if (s.take_connect_request())
        s.transport_connected(now);
    s.subscribe("a/#", 1, 3);
    PublishOptions po;
    po.message_expiry = 5;
    s.publish("a/b", { in, n }, 1, false, po, now);
    std::size_t r = 0;
    for (std::size_t i = 0; i < n; ++i) {
        for (auto b : s.write_buffers(now)) {
            r += b.size;
            s.wrote(b.size, now);
        }
        if (s.wants_read()) {
            auto space = s.read_space();
            space[0] = in[i];
            s.received(1, now);
        }
        s.tick(now += 50);
    }
    s.stop(now);
    return r + ev.n + static_cast<std::size_t>(s.stats_locked().received) + static_cast<std::size_t>(s.next_deadline());
}
