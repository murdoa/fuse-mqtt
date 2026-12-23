#ifndef FUSE_MQTT_CODEC_HPP
#define FUSE_MQTT_CODEC_HPP

// Allocation-free MQTT 3.1.1 encoder/decoder working on caller-provided spans.

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <optional>
#include <span>
#include <string_view>

#include "topic.hpp"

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

inline constexpr std::uint32_t max_remaining_length = 268'435'455;
inline constexpr std::uint8_t publish_dup_flag = 0x08;
inline constexpr std::size_t max_string_length = 65'535;

// ---- variable byte integer -------------------------------------------------

constexpr std::size_t varint_size(std::uint32_t v) {
    return v < 128u ? 1 : v < 16'384u ? 2 : v < 2'097'152u ? 3 : 4;
}

inline std::size_t write_varint(std::uint8_t* p, std::uint32_t v) {
    std::size_t i = 0;
    do {
        std::uint8_t byte = static_cast<std::uint8_t>(v % 128u);
        v /= 128u;
        if (v > 0)
            byte = static_cast<std::uint8_t>(byte | 0x80u);
        p[i++] = byte;
    } while (v > 0 && i < 4);
    return i;
}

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

// ---- small writer helper ---------------------------------------------------

namespace detail {
    struct Writer {
        std::uint8_t* p;
        std::uint8_t* end;

        void u8(std::uint8_t v) { *p++ = v; }
        void u16(std::uint16_t v) {
            *p++ = static_cast<std::uint8_t>(v >> 8);
            *p++ = static_cast<std::uint8_t>(v & 0xFFu);
        }
        void bytes(const void* data, std::size_t n) {
            if (n)
                std::memcpy(p, data, n);
            p += n;
        }
        void str(std::string_view s) {
            u16(static_cast<std::uint16_t>(s.size()));
            bytes(s.data(), s.size());
        }
        void varint(std::uint32_t v) { p += write_varint(p, v); }
    };

    inline std::uint16_t read_u16(const std::uint8_t* p) {
        return static_cast<std::uint16_t>((p[0] << 8) | p[1]);
    }
}

// ---- PUBLISH ---------------------------------------------------------------

inline std::size_t publish_remaining_length(std::size_t topic_len, std::size_t payload_len, std::uint8_t qos) {
    return 2 + topic_len + (qos > 0 ? 2 : 0) + payload_len;
}

// Total encoded size, or 0 if the packet cannot be represented.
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
    const std::size_t total = publish_size(topic.size(), payload.size(), qos);
    if (total == 0 || total > out.size())
        return 0;
    detail::Writer w { out.data(), out.data() + out.size() };
    w.u8(static_cast<std::uint8_t>((3u << 4) | (dup ? publish_dup_flag : 0u) | ((qos & 0x3u) << 1) | (retain ? 1u : 0u)));
    w.varint(static_cast<std::uint32_t>(publish_remaining_length(topic.size(), payload.size(), qos)));
    w.str(topic);
    if (qos > 0)
        w.u16(packet_id);
    w.bytes(payload.data(), payload.size());
    return total;
}

// ---- simple control packets -----------------------------------------------

inline constexpr std::size_t puback_size = 4;
inline constexpr std::size_t pingreq_size = 2;
inline constexpr std::size_t disconnect_size = 2;

inline std::size_t encode_puback(std::span<std::uint8_t> out, std::uint16_t packet_id) {
    if (out.size() < puback_size)
        return 0;
    out[0] = 0x40;
    out[1] = 0x02;
    out[2] = static_cast<std::uint8_t>(packet_id >> 8);
    out[3] = static_cast<std::uint8_t>(packet_id & 0xFFu);
    return puback_size;
}

inline std::size_t encode_pingreq(std::span<std::uint8_t> out) {
    if (out.size() < pingreq_size)
        return 0;
    out[0] = 0xC0;
    out[1] = 0x00;
    return pingreq_size;
}

inline std::size_t encode_disconnect(std::span<std::uint8_t> out) {
    if (out.size() < disconnect_size)
        return 0;
    out[0] = 0xE0;
    out[1] = 0x00;
    return disconnect_size;
}

// ---- SUBSCRIBE / UNSUBSCRIBE (one filter per packet) ----------------------

inline std::size_t subscribe_size(std::size_t filter_len) {
    const std::size_t rl = 2 + 2 + filter_len + 1;
    return 1 + varint_size(static_cast<std::uint32_t>(rl)) + rl;
}

inline std::size_t encode_subscribe(std::span<std::uint8_t> out, std::uint16_t packet_id, std::string_view filter, std::uint8_t qos) {
    const std::size_t total = subscribe_size(filter.size());
    if (filter.size() > max_string_length || total > out.size())
        return 0;
    detail::Writer w { out.data(), out.data() + out.size() };
    w.u8(0x82);
    w.varint(static_cast<std::uint32_t>(2 + 2 + filter.size() + 1));
    w.u16(packet_id);
    w.str(filter);
    w.u8(static_cast<std::uint8_t>(qos & 0x3u));
    return total;
}

inline std::size_t unsubscribe_size(std::size_t filter_len) {
    const std::size_t rl = 2 + 2 + filter_len;
    return 1 + varint_size(static_cast<std::uint32_t>(rl)) + rl;
}

inline std::size_t encode_unsubscribe(std::span<std::uint8_t> out, std::uint16_t packet_id, std::string_view filter) {
    const std::size_t total = unsubscribe_size(filter.size());
    if (filter.size() > max_string_length || total > out.size())
        return 0;
    detail::Writer w { out.data(), out.data() + out.size() };
    w.u8(0xA2);
    w.varint(static_cast<std::uint32_t>(2 + 2 + filter.size()));
    w.u16(packet_id);
    w.str(filter);
    return total;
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

inline std::size_t connect_remaining_length(const ConnectFields& c) {
    std::size_t rl = 10; // protocol name (6) + level (1) + flags (1) + keep alive (2)
    rl += 2 + c.client_id.size();
    if (c.will)
        rl += 2 + c.will->topic.size() + 2 + c.will->payload.size();
    if (c.username)
        rl += 2 + c.username->size();
    if (c.password)
        rl += 2 + c.password->size();
    return rl;
}

inline std::size_t connect_size(const ConnectFields& c) {
    const std::size_t rl = connect_remaining_length(c);
    return 1 + varint_size(static_cast<std::uint32_t>(rl)) + rl;
}

inline std::size_t encode_connect(std::span<std::uint8_t> out, const ConnectFields& c) {
    const std::size_t total = connect_size(c);
    if (total > out.size())
        return 0;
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

    detail::Writer w { out.data(), out.data() + out.size() };
    w.u8(0x10);
    w.varint(static_cast<std::uint32_t>(connect_remaining_length(c)));
    w.str("MQTT");
    w.u8(4); // protocol level 3.1.1
    w.u8(flags);
    w.u16(c.keep_alive);
    w.str(c.client_id);
    if (c.will) {
        w.str(c.will->topic);
        w.u16(static_cast<std::uint16_t>(c.will->payload.size()));
        w.bytes(c.will->payload.data(), c.will->payload.size());
    }
    if (c.username)
        w.str(*c.username);
    if (c.password)
        w.str(*c.password);
    return total;
}

// ---- decoders (operate on the packet body after the fixed header) ---------

struct Connack {
    bool session_present;
    std::uint8_t return_code;
};

inline std::optional<Connack> decode_connack(std::span<const std::uint8_t> body) {
    if (body.size() != 2 || (body[0] & 0xFEu) != 0)
        return std::nullopt;
    return Connack { (body[0] & 0x01u) != 0, body[1] };
}

// PUBACK, UNSUBACK (and PUBREC/PUBREL/PUBCOMP) carry only a packet id.
inline std::optional<std::uint16_t> decode_packet_id(std::span<const std::uint8_t> body) {
    if (body.size() != 2)
        return std::nullopt;
    return detail::read_u16(body.data());
}

struct Suback {
    std::uint16_t packet_id;
    std::uint8_t return_code; // 0x00..0x02 granted QoS, 0x80 failure
};

inline std::optional<Suback> decode_suback(std::span<const std::uint8_t> body) {
    if (body.size() != 3)
        return std::nullopt;
    const std::uint8_t rc = body[2];
    if (rc > 2 && rc != 0x80)
        return std::nullopt;
    return Suback { detail::read_u16(body.data()), rc };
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
    if (body.size() < 2)
        return std::nullopt;
    const std::size_t topic_len = detail::read_u16(body.data());
    std::size_t pos = 2 + topic_len;
    if (pos > body.size() || topic_len == 0)
        return std::nullopt;
    v.topic = std::string_view { reinterpret_cast<const char*>(body.data() + 2), topic_len };
    // A topic name must not contain wildcards or NUL [MQTT-3.3.2-2, MQTT-1.5.3-2];
    // the receiver must treat it as a protocol violation. (Not checked: that
    // the rest is well-formed UTF-8.)
    if (!topic::valid_name(v.topic))
        return std::nullopt;
    if (v.qos > 0) {
        if (pos + 2 > body.size())
            return std::nullopt;
        v.packet_id = detail::read_u16(body.data() + pos);
        if (v.packet_id == 0)
            return std::nullopt;
        pos += 2;
    }
    v.payload = body.subspan(pos);
    return v;
}

} // namespace fusemqtt::codec

#endif
