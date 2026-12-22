// libFuzzer target: packet decoding (MQTT 3.1.1 and 5) and topic matching on
// arbitrary bytes. The first byte chooses: bit 0 topics, else bit 1 MQTT 5.
//
// Every decoder must reject malformed input without reading out of bounds,
// and anything a decoder accepts must survive re-encoding unchanged.
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <span>
#include <string_view>

#include <fuse-mqtt/core/codec.hpp>
#include <fuse-mqtt/core/codec5.hpp>
#include <fuse-mqtt/core/topic.hpp>

using namespace fusemqtt;

namespace {

void check(bool ok) {
    if (!ok)
        std::abort();
}

void fuzz_packets(std::span<const std::uint8_t> in) {
    // Parse a stream of packets the way the client does.
    while (!in.empty()) {
        codec::Header h {};
        const auto st = codec::parse_header(in, h);
        if (st != codec::ParseStatus::Ok)
            return;
        check(h.total_length() >= h.header_length);
        if (h.total_length() > in.size())
            return; // incomplete: the client would wait for more
        const auto body = in.subspan(h.header_length, h.remaining_length);
        (void)codec::decode_connack(body);
        (void)codec::decode_packet_id(body);
        (void)codec::decode_suback(body);
        if (auto p = codec::decode_publish(h.flags, body)) {
            check(p->qos <= 1 || p->qos == 2);
            check(p->topic.data() >= reinterpret_cast<const char*>(body.data()));
            check(p->payload.data() + p->payload.size() <= body.data() + body.size());
            // Round trip: re-encoding an accepted PUBLISH gives the same bytes.
            if (p->qos <= 1) {
                static std::uint8_t out[300 * 1024];
                const auto n = codec::encode_publish(out, p->topic, p->payload, p->qos, p->retain, p->dup, p->packet_id);
                if (n != 0) {
                    codec::Header h2 {};
                    check(codec::parse_header({ out, n }, h2) == codec::ParseStatus::Ok);
                    auto p2 = codec::decode_publish(h2.flags, std::span<const std::uint8_t> { out, n }.subspan(h2.header_length));
                    check(p2 && p2->topic == p->topic && p2->qos == p->qos && p2->packet_id == p->packet_id
                        && p2->payload.size() == p->payload.size()
                        && std::memcmp(p2->payload.data(), p->payload.data(), p->payload.size()) == 0);
                }
            }
        }
        in = in.subspan(h.total_length());
    }
}

namespace v5 = codec::v5;

bool inside(std::span<const std::uint8_t> outer, const void* p, std::size_t n) {
    const auto* b = static_cast<const std::uint8_t*>(p);
    return n == 0 || (b >= outer.data() && b + n <= outer.data() + outer.size());
}

// An accepted properties block: iterating it visits every byte, and every
// view stays inside the packet.
void check_properties(std::span<const std::uint8_t> body, const v5::Properties& props) {
    check(inside(body, props.raw().data(), props.raw().size()));
    std::size_t count = 0;
    for (const auto& p : props) {
        ++count;
        check(inside(body, p.text.data(), p.text.size()));
        check(inside(body, p.value.data(), p.value.size()));
        check(inside(body, p.data.data(), p.data.size()));
    }
    check(props.raw().empty() == (count == 0));
}

// Rebuild what a client could send from an accepted PUBLISH.
struct Rebuilt {
    v5::UserProperty users[16];
    v5::PublishProperties props;
    bool ok = true;
};

Rebuilt rebuild(const v5::PublishView& v) {
    Rebuilt r;
    std::size_t nu = 0;
    for (const auto& p : v.properties) {
        using P = v5::PropertyId;
        switch (p.id) {
        case P::payload_format_indicator: r.props.payload_format = static_cast<std::uint8_t>(p.integer); break;
        case P::message_expiry_interval: r.props.message_expiry = p.integer; break;
        case P::topic_alias: r.props.topic_alias = static_cast<std::uint16_t>(p.integer); break;
        case P::content_type: r.props.content_type = p.text; break;
        case P::response_topic: r.props.response_topic = p.text; break;
        case P::correlation_data: r.props.correlation_data = p.data; break;
        case P::user_property:
            if (nu == 16)
                r.ok = false;
            else
                r.users[nu++] = { p.text, p.value };
            break;
        default: r.ok = false; break; // subscription identifiers: not sent by a client
        }
    }
    r.props.user_properties = { r.users, nu };
    return r;
}

void fuzz_packets_v5(std::span<const std::uint8_t> in) {
    while (!in.empty()) {
        codec::Header h {};
        if (codec::parse_header(in, h) != codec::ParseStatus::Ok || h.total_length() > in.size())
            return;
        const auto body = in.subspan(h.header_length, h.remaining_length);
        if (auto c = v5::decode_connack(body)) {
            check_properties(body, c->properties);
            check(c->receive_maximum > 0 && c->maximum_qos <= 1 + 1);
        }
        if (auto a = v5::decode_ack(body))
            check_properties(body, a->properties);
        if (auto a = v5::decode_suback(body)) {
            check_properties(body, a->properties);
            check(!a->reason_codes.empty() && inside(body, a->reason_codes.data(), a->reason_codes.size()));
        }
        if (auto a = v5::decode_unsuback(body))
            check_properties(body, a->properties);
        if (auto d = v5::decode_disconnect(body))
            check_properties(body, d->properties);
        if (auto a = v5::decode_auth(h.flags, body))
            check_properties(body, a->properties);
        if (auto p = v5::decode_publish(h.flags, body)) {
            check_properties(body, p->properties);
            check(inside(body, p->topic.data(), p->topic.size()) && inside(body, p->payload.data(), p->payload.size()));
            check(!p->topic.empty() || p->topic_alias != 0);
            // Round trip: what the client would send for this decodes to the
            // same message, and encoding that again gives the same bytes.
            const Rebuilt r = rebuild(*p);
            if (r.ok && p->qos <= 1) {
                static std::uint8_t out1[300 * 1024];
                static std::uint8_t out2[300 * 1024];
                const auto n1 = v5::encode_publish(out1, p->topic, p->payload, p->qos, p->retain, p->dup, p->packet_id, r.props);
                check(n1 == v5::publish_size(p->topic, p->payload.size(), p->qos, r.props));
                if (n1 != 0) {
                    codec::Header h1 {};
                    check(codec::parse_header({ out1, n1 }, h1) == codec::ParseStatus::Ok && h1.total_length() == n1);
                    const auto q = v5::decode_publish(h1.flags, std::span<const std::uint8_t> { out1, n1 }.subspan(h1.header_length));
                    check(q && q->topic == p->topic && q->qos == p->qos && q->retain == p->retain && q->dup == p->dup
                        && q->packet_id == p->packet_id && q->topic_alias == p->topic_alias
                        && q->payload.size() == p->payload.size()
                        && std::memcmp(q->payload.data(), p->payload.data(), p->payload.size()) == 0);
                    const Rebuilt r2 = rebuild(*q);
                    check(r2.ok);
                    const auto n2 = v5::encode_publish(out2, q->topic, q->payload, q->qos, q->retain, q->dup, q->packet_id, r2.props);
                    check(n2 == n1 && std::memcmp(out1, out2, n1) == 0);

                    // The layout found matches the decoded packet, and the
                    // properties stored and re-encoded through `raw` (as the
                    // spool does) give the same bytes.
                    const auto l = v5::publish_layout({ out1, n1 });
                    check(l && l->topic_length == q->topic.size() && n1 - l->payload_offset == q->payload.size()
                        && l->properties_length == q->properties.raw().size());
                    if (const auto off = v5::property_value_offset({ out1, n1 }, v5::PropertyId::message_expiry_interval))
                        check(q->properties.find(v5::PropertyId::message_expiry_interval) && off + 4 <= l->payload_offset);
                    static std::uint8_t blob[300 * 1024];
                    static std::uint8_t out3[300 * 1024];
                    const auto bn = v5::write_properties(blob, r2.props);
                    check(bn == q->properties.raw().size());
                    v5::PublishProperties raw;
                    raw.raw = { blob, bn };
                    if (bn > 0 && !q->topic.empty()) { // alias-only needs topic_alias as a field, not in raw
                        const auto n3 = v5::encode_publish(out3, q->topic, q->payload, q->qos, q->retain, q->dup, q->packet_id, raw);
                        check(n3 == n1 && std::memcmp(out1, out3, n1) == 0);
                    }
                }
            }
        }
        in = in.subspan(h.total_length());
    }
}

void fuzz_topics(std::span<const std::uint8_t> in) {
    const std::string_view all { reinterpret_cast<const char*>(in.data()), in.size() };
    const auto split = all.find('\0');
    const auto filter = all.substr(0, split);
    const auto topic = split == std::string_view::npos ? std::string_view {} : all.substr(split + 1);
    const bool vf = topic::valid_filter(filter);
    const bool vn = topic::valid_name(topic);
    if (vf && vn) {
        const bool m = topic::matches(filter, topic);
        // A filter without wildcards matches exactly itself.
        if (filter.find_first_of("+#") == std::string_view::npos)
            check(m == (filter == topic));
        // "#" matches every topic not starting with '$'.
        if (filter == "#")
            check(m == (topic.empty() || topic[0] != '$'));
    }
    if (vn)
        check(topic::valid_filter(topic)); // a valid name is a valid filter
}

} // namespace

extern "C" int LLVMFuzzerTestOneInput(const std::uint8_t* data, std::size_t size) {
    if (size == 0)
        return 0;
    const std::span<const std::uint8_t> in { data + 1, size - 1 };
    if (data[0] & 1)
        fuzz_topics(in);
    else if (data[0] & 2)
        fuzz_packets_v5(in);
    else
        fuzz_packets(in);
    return 0;
}
