#ifndef FUSE_MQTT_CODEC_HPP
#define FUSE_MQTT_CODEC_HPP

// Allocation-free MQTT 3.1.1 encoder/decoder working on caller-provided spans.
//
// Each packet body is a struct of views adapted with Boost.Fusion (see
// wire.hpp): the struct lists the fields in wire order, and one generic walk
// counts, writes or reads them.

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <optional>
#include <span>
#include <string_view>

#include "topic.hpp"
#include "wire.hpp"

namespace fusemqtt::codec {

enum class PacketType : std::uint8_t {
    CONNECT = 1,
    CONNACK = 2,
    PUBLISH = 3,
    PUBACK = 4,
    PUBREC = 5,
    PUBREL = 6,
    PUBCOMP = 7,
    SUBSCRIBE = 8,
    SUBACK = 9,
    UNSUBSCRIBE = 10,
    UNSUBACK = 11,
    PINGREQ = 12,
    PINGRESP = 13,
    DISCONNECT = 14,
    AUTH = 15, // MQTT 5 only; a 3.1.1 client treats it as a protocol error
};

inline constexpr std::uint8_t publish_dup_flag = 0x08;

// ---- fixed header parsing --------------------------------------------------

struct Header {
    PacketType type;
    std::uint8_t flags;
    std::uint32_t remaining_length;
    std::size_t header_length; // fixed header bytes (1 + varint)

    std::size_t total_length() const { return header_length + remaining_length; }
};

enum class ParseStatus { Ok, NeedMore, Malformed };

inline ParseStatus parse_header(std::span<const std::uint8_t> in, Header& out) {
    if (in.size() < 2)
        return ParseStatus::NeedMore;
    const std::uint8_t type = static_cast<std::uint8_t>(in[0] >> 4);
    if (type < 1)
        return ParseStatus::Malformed;

    std::uint32_t value = 0;
    std::uint32_t multiplier = 1;
    std::size_t i = 1;
    while (true) {
        if (i >= in.size())
            return ParseStatus::NeedMore;
        if (i > 4)
            return ParseStatus::Malformed;
        const std::uint8_t byte = in[i++];
        value += (byte & 0x7Fu) * multiplier;
        if ((byte & 0x80u) == 0)
            break;
        multiplier *= 128u;
    }
    out.type = static_cast<PacketType>(type);
    out.flags = static_cast<std::uint8_t>(in[0] & 0x0Fu);
    out.remaining_length = value;
    out.header_length = i;
    return ParseStatus::Ok;
}

// ---- packet bodies, in wire order -------------------------------------------

namespace body {
    struct Publish {
        std::string_view topic;
        wire::Gated<std::uint16_t> packet_id; // QoS 1 and 2 only
        wire::Rest payload;
    };
    struct PacketId { // PUBACK, UNSUBACK (and PUBREC, PUBREL, PUBCOMP)
        std::uint16_t packet_id = 0;
    };
    struct Subscribe {
        std::uint16_t packet_id = 0;
        std::string_view filter;
        std::uint8_t qos = 0;
    };
    struct Unsubscribe {
        std::uint16_t packet_id = 0;
        std::string_view filter;
    };
    struct Will {
        std::string_view topic;
        wire::Binary payload;
    };
    struct Connect {
        std::string_view protocol_name;
        std::uint8_t protocol_level = 0;
        std::uint8_t flags = 0;
        std::uint16_t keep_alive = 0;
        std::string_view client_id;
        std::optional<Will> will;
        std::optional<std::string_view> username;
        std::optional<std::string_view> password;
    };
    struct Connack {
        std::uint8_t flags = 0;
        std::uint8_t return_code = 0;
    };
    struct Suback {
        std::uint16_t packet_id = 0;
        std::uint8_t return_code = 0;
    };
} // namespace body

} // namespace fusemqtt::codec

BOOST_FUSION_ADAPT_STRUCT(fusemqtt::codec::body::Publish, topic, packet_id, payload)
BOOST_FUSION_ADAPT_STRUCT(fusemqtt::codec::body::PacketId, packet_id)
BOOST_FUSION_ADAPT_STRUCT(fusemqtt::codec::body::Subscribe, packet_id, filter, qos)
BOOST_FUSION_ADAPT_STRUCT(fusemqtt::codec::body::Unsubscribe, packet_id, filter)
BOOST_FUSION_ADAPT_STRUCT(fusemqtt::codec::body::Will, topic, payload)
BOOST_FUSION_ADAPT_STRUCT(fusemqtt::codec::body::Connect, protocol_name, protocol_level, flags, keep_alive, client_id, will,
    username, password)
BOOST_FUSION_ADAPT_STRUCT(fusemqtt::codec::body::Connack, flags, return_code)
BOOST_FUSION_ADAPT_STRUCT(fusemqtt::codec::body::Suback, packet_id, return_code)

namespace fusemqtt::codec {

namespace detail {
    inline std::uint16_t read_u16(const std::uint8_t* p) {
        return static_cast<std::uint16_t>((p[0] << 8) | p[1]);
    }

    inline std::uint8_t publish_first_byte(std::uint8_t qos, bool retain, bool dup) {
        return static_cast<std::uint8_t>((3u << 4) | (dup ? publish_dup_flag : 0u) | ((qos & 0x3u) << 1) | (retain ? 1u : 0u));
    }
}

// ---- PUBLISH ---------------------------------------------------------------

inline std::size_t publish_remaining_length(std::size_t topic_len, std::size_t payload_len, std::uint8_t qos) {
    return 2 + topic_len + (qos > 0 ? 2 : 0) + payload_len;
}

// Total encoded size, or 0 if the packet cannot be represented. (From the
// lengths alone, to size a slot before there is anything to encode.)
inline std::size_t publish_size(std::size_t topic_len, std::size_t payload_len, std::uint8_t qos) {
    if (topic_len > max_string_length)
        return 0;
    const std::size_t rl = publish_remaining_length(topic_len, payload_len, qos);
    if (rl > max_remaining_length)
        return 0;
    return 1 + varint_size(static_cast<std::uint32_t>(rl)) + rl;
}

// Returns bytes written, or 0 if it does not fit in `out`.
inline std::size_t encode_publish(std::span<std::uint8_t> out, std::string_view topic, std::span<const std::uint8_t> payload,
    std::uint8_t qos, bool retain, bool dup, std::uint16_t packet_id) {
    if (topic.size() > max_string_length)
        return 0;
    const body::Publish b { topic, { qos > 0, packet_id }, { payload } };
    return wire::encode_packet(out, detail::publish_first_byte(qos, retain, dup), b);
}

// ---- simple control packets -----------------------------------------------

inline constexpr std::size_t puback_size = 4;
inline constexpr std::size_t pingreq_size = 2;
inline constexpr std::size_t disconnect_size = 2;

inline std::size_t encode_puback(std::span<std::uint8_t> out, std::uint16_t packet_id) {
    return wire::encode_packet(out, 0x40, body::PacketId { packet_id });
}

inline std::size_t encode_pingreq(std::span<std::uint8_t> out) {
    return wire::encode_packet(out, 0xC0, boost::fusion::vector<> {});
}

inline std::size_t encode_disconnect(std::span<std::uint8_t> out) {
    return wire::encode_packet(out, 0xE0, boost::fusion::vector<> {});
}

// ---- SUBSCRIBE / UNSUBSCRIBE (one filter per packet) ----------------------

inline std::size_t subscribe_size(std::size_t filter_len) {
    const std::size_t rl = 2 + 2 + filter_len + 1;
    return 1 + varint_size(static_cast<std::uint32_t>(rl)) + rl;
}

inline std::size_t encode_subscribe(std::span<std::uint8_t> out, std::uint16_t packet_id, std::string_view filter, std::uint8_t qos) {
    if (filter.size() > max_string_length)
        return 0;
    return wire::encode_packet(out, 0x82, body::Subscribe { packet_id, filter, static_cast<std::uint8_t>(qos & 0x3u) });
}

inline std::size_t unsubscribe_size(std::size_t filter_len) {
    const std::size_t rl = 2 + 2 + filter_len;
    return 1 + varint_size(static_cast<std::uint32_t>(rl)) + rl;
}

inline std::size_t encode_unsubscribe(std::span<std::uint8_t> out, std::uint16_t packet_id, std::string_view filter) {
    if (filter.size() > max_string_length)
        return 0;
    return wire::encode_packet(out, 0xA2, body::Unsubscribe { packet_id, filter });
}

// ---- CONNECT ---------------------------------------------------------------

struct Will {
    std::string_view topic;
    std::span<const std::uint8_t> payload;
    std::uint8_t qos = 0;
    bool retain = false;
};

struct ConnectFields {
    std::string_view client_id;
    std::uint16_t keep_alive = 60;
    bool clean_session = true;
    std::optional<Will> will;
    std::optional<std::string_view> username;
    std::optional<std::string_view> password;
};

namespace detail {
    inline body::Connect connect_body(const ConnectFields& c) {
        std::uint8_t flags = 0;
        if (c.clean_session)
            flags |= 0x02;
        if (c.will) {
            flags |= 0x04;
            flags = static_cast<std::uint8_t>(flags | ((c.will->qos & 0x3u) << 3));
            if (c.will->retain)
                flags |= 0x20;
        }
        if (c.password)
            flags |= 0x40;
        if (c.username)
            flags |= 0x80;
        body::Connect b { "MQTT", 4, flags, c.keep_alive, c.client_id, std::nullopt, c.username, c.password };
        if (c.will)
            b.will = body::Will { c.will->topic, { c.will->payload } };
        return b;
    }
}

inline std::size_t connect_remaining_length(const ConnectFields& c) {
    return wire::body_size(detail::connect_body(c));
}

inline std::size_t connect_size(const ConnectFields& c) {
    return wire::packet_size(detail::connect_body(c));
}

inline std::size_t encode_connect(std::span<std::uint8_t> out, const ConnectFields& c) {
    return wire::encode_packet(out, 0x10, detail::connect_body(c));
}

// ---- decoders (operate on the packet body after the fixed header) ---------

struct Connack {
    bool session_present;
    std::uint8_t return_code;
};

inline std::optional<Connack> decode_connack(std::span<const std::uint8_t> body) {
    body::Connack b;
    if (!wire::decode(body, b) || (b.flags & 0xFEu) != 0)
        return std::nullopt;
    return Connack { (b.flags & 0x01u) != 0, b.return_code };
}

// PUBACK, UNSUBACK (and PUBREC/PUBREL/PUBCOMP) carry only a packet id.
inline std::optional<std::uint16_t> decode_packet_id(std::span<const std::uint8_t> body) {
    body::PacketId b;
    if (!wire::decode(body, b))
        return std::nullopt;
    return b.packet_id;
}

struct Suback {
    std::uint16_t packet_id;
    std::uint8_t return_code; // 0x00..0x02 granted QoS, 0x80 failure
};

inline std::optional<Suback> decode_suback(std::span<const std::uint8_t> body) {
    body::Suback b;
    if (!wire::decode(body, b) || (b.return_code > 2 && b.return_code != 0x80))
        return std::nullopt;
    return Suback { b.packet_id, b.return_code };
}

struct PublishView {
    std::string_view topic;
    std::span<const std::uint8_t> payload;
    std::uint8_t qos;
    bool retain;
    bool dup;
    std::uint16_t packet_id; // 0 for QoS 0
};

inline std::optional<PublishView> decode_publish(std::uint8_t flags, std::span<const std::uint8_t> body) {
    PublishView v {};
    v.dup = (flags & publish_dup_flag) != 0;
    v.qos = static_cast<std::uint8_t>((flags >> 1) & 0x3u);
    v.retain = (flags & 0x1u) != 0;
    if (v.qos == 3)
        return std::nullopt;
    body::Publish b;
    b.packet_id.on = v.qos > 0;
    if (!wire::decode(body, b) || b.topic.empty())
        return std::nullopt;
    v.topic = b.topic;
    // A topic name must not contain wildcards or NUL [MQTT-3.3.2-2, MQTT-1.5.3-2];
    // the receiver must treat it as a protocol violation. (Not checked: that
    // the rest is well-formed UTF-8.)
    if (!topic::valid_name(v.topic))
        return std::nullopt;
    if (v.qos > 0) {
        if (b.packet_id.value == 0)
            return std::nullopt;
        v.packet_id = b.packet_id.value;
    }
    v.payload = b.payload.data;
    return v;
}

} // namespace fusemqtt::codec

#endif
