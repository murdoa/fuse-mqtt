// libFuzzer target: packet decoding and topic matching on arbitrary bytes.
//
// Every decoder must reject malformed input without reading out of bounds,
// and anything a decoder accepts must survive re-encoding unchanged.
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <span>
#include <string_view>

#include <fuse-mqtt/codec.hpp>
#include <fuse-mqtt/topic.hpp>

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
    else
        fuzz_packets(in);
    return 0;
}
