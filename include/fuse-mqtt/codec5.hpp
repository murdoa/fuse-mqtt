#ifndef FUSE_MQTT_CODEC5_HPP
#define FUSE_MQTT_CODEC5_HPP

// Allocation-free MQTT 5 encoder/decoder working on caller-provided spans.
//
// The fixed header, strings and variable byte integers are as in MQTT 3.1.1
// (codec.hpp). MQTT 5 adds a properties block to almost every packet and
// reason codes to the acknowledgements. Properties are never copied: decoders
// return views into the packet, and read_properties() checks a block in one
// pass (known identifier, allowed in this packet, right type and length,
// value in range, no duplicates) before anything uses it.

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <initializer_list>
#include <optional>
#include <span>
#include <string_view>

#include "codec.hpp"
#include "topic.hpp"

namespace fusemqtt::codec::v5 {

inline constexpr std::uint8_t protocol_level = 5;

// ---- reason codes ----------------------------------------------------------

namespace reason {
    inline constexpr std::uint8_t success = 0x00; // also: normal disconnection, granted QoS 0
    inline constexpr std::uint8_t granted_qos_1 = 0x01;
    inline constexpr std::uint8_t granted_qos_2 = 0x02;
    inline constexpr std::uint8_t disconnect_with_will = 0x04;
    inline constexpr std::uint8_t no_matching_subscribers = 0x10;
    inline constexpr std::uint8_t no_subscription_existed = 0x11;
    inline constexpr std::uint8_t continue_authentication = 0x18;
    inline constexpr std::uint8_t reauthenticate = 0x19;
    inline constexpr std::uint8_t unspecified_error = 0x80;
    inline constexpr std::uint8_t malformed_packet = 0x81;
    inline constexpr std::uint8_t protocol_error = 0x82;
    inline constexpr std::uint8_t implementation_specific_error = 0x83;
    inline constexpr std::uint8_t unsupported_protocol_version = 0x84;
    inline constexpr std::uint8_t client_identifier_not_valid = 0x85;
    inline constexpr std::uint8_t bad_user_name_or_password = 0x86;
    inline constexpr std::uint8_t not_authorized = 0x87;
    inline constexpr std::uint8_t server_unavailable = 0x88;
    inline constexpr std::uint8_t server_busy = 0x89;
    inline constexpr std::uint8_t banned = 0x8A;
    inline constexpr std::uint8_t server_shutting_down = 0x8B;
    inline constexpr std::uint8_t bad_authentication_method = 0x8C;
    inline constexpr std::uint8_t keep_alive_timeout = 0x8D;
    inline constexpr std::uint8_t session_taken_over = 0x8E;
    inline constexpr std::uint8_t topic_filter_invalid = 0x8F;
    inline constexpr std::uint8_t topic_name_invalid = 0x90;
    inline constexpr std::uint8_t packet_identifier_in_use = 0x91;
    inline constexpr std::uint8_t packet_identifier_not_found = 0x92;
    inline constexpr std::uint8_t receive_maximum_exceeded = 0x93;
    inline constexpr std::uint8_t topic_alias_invalid = 0x94;
    inline constexpr std::uint8_t packet_too_large = 0x95;
    inline constexpr std::uint8_t message_rate_too_high = 0x96;
    inline constexpr std::uint8_t quota_exceeded = 0x97;
    inline constexpr std::uint8_t administrative_action = 0x98;
    inline constexpr std::uint8_t payload_format_invalid = 0x99;
    inline constexpr std::uint8_t retain_not_supported = 0x9A;
    inline constexpr std::uint8_t qos_not_supported = 0x9B;
    inline constexpr std::uint8_t use_another_server = 0x9C;
    inline constexpr std::uint8_t server_moved = 0x9D;
    inline constexpr std::uint8_t shared_subscriptions_not_supported = 0x9E;
    inline constexpr std::uint8_t connection_rate_exceeded = 0x9F;
    inline constexpr std::uint8_t maximum_connect_time = 0xA0;
    inline constexpr std::uint8_t subscription_identifiers_not_supported = 0xA1;
    inline constexpr std::uint8_t wildcard_subscriptions_not_supported = 0xA2;

    // Reason codes below 0x80 mean success.
    constexpr bool is_error(std::uint8_t rc) { return rc >= 0x80; }
} // namespace reason

// ---- properties ------------------------------------------------------------

enum class PropertyId : std::uint8_t {
    payload_format_indicator = 0x01,
    message_expiry_interval = 0x02,
    content_type = 0x03,
    response_topic = 0x08,
    correlation_data = 0x09,
    subscription_identifier = 0x0B,
    session_expiry_interval = 0x11,
    assigned_client_identifier = 0x12,
    server_keep_alive = 0x13,
    authentication_method = 0x15,
    authentication_data = 0x16,
    request_problem_information = 0x17,
    will_delay_interval = 0x18,
    request_response_information = 0x19,
    response_information = 0x1A,
    server_reference = 0x1C,
    reason_string = 0x1F,
    receive_maximum = 0x21,
    topic_alias_maximum = 0x22,
    topic_alias = 0x23,
    maximum_qos = 0x24,
    retain_available = 0x25,
    user_property = 0x26,
    maximum_packet_size = 0x27,
    wildcard_subscription_available = 0x28,
    subscription_identifier_available = 0x29,
    shared_subscription_available = 0x2A,
};

// Where a properties block appears. Each property is allowed in some of these.
enum class Context : std::uint16_t {
    connect = 1u << 0,
    connack = 1u << 1,
    publish = 1u << 2,
    will = 1u << 3,
    ack = 1u << 4, // PUBACK, PUBREC, PUBREL, PUBCOMP
    subscribe = 1u << 5,
    suback = 1u << 6,
    unsubscribe = 1u << 7,
    unsuback = 1u << 8,
    disconnect = 1u << 9,
    auth = 1u << 10,
};

enum class PropertyType : std::uint8_t { byte, u16, u32, varint, string, binary, string_pair };

namespace detail {
    struct PropertyInfo {
        PropertyType type = PropertyType::byte;
        std::uint16_t contexts = 0; // 0: unknown identifier
        bool repeatable = false;
        bool boolean = false;  // byte that must be 0 or 1
        bool non_zero = false; // integer that must not be 0
    };

    constexpr std::uint16_t ctx(std::initializer_list<Context> cs) {
        std::uint16_t m = 0;
        for (Context c : cs)
            m = static_cast<std::uint16_t>(m | static_cast<std::uint16_t>(c));
        return m;
    }

    constexpr PropertyInfo property_info(std::uint32_t id) {
        using C = Context;
        using T = PropertyType;
        constexpr std::uint16_t all = 0x07FF;
        constexpr std::uint16_t with_reason_string
            = ctx({ C::connack, C::ack, C::suback, C::unsuback, C::disconnect, C::auth });
        switch (id) {
        case 0x01: return { T::byte, ctx({ C::publish, C::will }), false, true, false };
        case 0x02: return { T::u32, ctx({ C::publish, C::will }) };
        case 0x03: return { T::string, ctx({ C::publish, C::will }) };
        case 0x08: return { T::string, ctx({ C::publish, C::will }) };
        case 0x09: return { T::binary, ctx({ C::publish, C::will }) };
        case 0x0B: return { T::varint, ctx({ C::publish, C::subscribe }), true, false, true };
        case 0x11: return { T::u32, ctx({ C::connect, C::connack, C::disconnect }) };
        case 0x12: return { T::string, ctx({ C::connack }) };
        case 0x13: return { T::u16, ctx({ C::connack }) };
        case 0x15: return { T::string, ctx({ C::connect, C::connack, C::auth }) };
        case 0x16: return { T::binary, ctx({ C::connect, C::connack, C::auth }) };
        case 0x17: return { T::byte, ctx({ C::connect }), false, true, false };
        case 0x18: return { T::u32, ctx({ C::will }) };
        case 0x19: return { T::byte, ctx({ C::connect }), false, true, false };
        case 0x1A: return { T::string, ctx({ C::connack }) };
        case 0x1C: return { T::string, ctx({ C::connack, C::disconnect }) };
        case 0x1F: return { T::string, with_reason_string };
        case 0x21: return { T::u16, ctx({ C::connect, C::connack }), false, false, true };
        case 0x22: return { T::u16, ctx({ C::connect, C::connack }) };
        case 0x23: return { T::u16, ctx({ C::publish }), false, false, true };
        case 0x24: return { T::byte, ctx({ C::connack }), false, true, false };
        case 0x25: return { T::byte, ctx({ C::connack }), false, true, false };
        case 0x26: return { T::string_pair, all, true };
        case 0x27: return { T::u32, ctx({ C::connect, C::connack }), false, false, true };
        case 0x28: return { T::byte, ctx({ C::connack }), false, true, false };
        case 0x29: return { T::byte, ctx({ C::connack }), false, true, false };
        case 0x2A: return { T::byte, ctx({ C::connack }), false, true, false };
        default: return {};
        }
    }

    // Variable byte integer at in[pos]; advances pos. False if malformed or
    // truncated.
    inline bool read_varint(std::span<const std::uint8_t> in, std::size_t& pos, std::uint32_t& out) {
        std::uint32_t value = 0;
        std::uint32_t multiplier = 1;
        for (int i = 0; i < 4; ++i) {
            if (pos >= in.size())
                return false;
            const std::uint8_t b = in[pos++];
            value += (b & 0x7Fu) * multiplier;
            if ((b & 0x80u) == 0) {
                out = value;
                return true;
            }
            multiplier *= 128u;
        }
        return false;
    }

    inline bool read_u16(std::span<const std::uint8_t> in, std::size_t& pos, std::uint16_t& out) {
        if (pos > in.size() || in.size() - pos < 2)
            return false;
        out = codec::detail::read_u16(in.data() + pos);
        pos += 2;
        return true;
    }

    inline bool read_u32(std::span<const std::uint8_t> in, std::size_t& pos, std::uint32_t& out) {
        if (pos > in.size() || in.size() - pos < 4)
            return false;
        out = (std::uint32_t { in[pos] } << 24) | (std::uint32_t { in[pos + 1] } << 16) | (std::uint32_t { in[pos + 2] } << 8)
            | std::uint32_t { in[pos + 3] };
        pos += 4;
        return true;
    }

    // Two-byte length, then that many bytes.
    inline bool read_bytes(std::span<const std::uint8_t> in, std::size_t& pos, std::span<const std::uint8_t>& out) {
        std::uint16_t n = 0;
        if (!read_u16(in, pos, n) || in.size() - pos < n)
            return false;
        out = in.subspan(pos, n);
        pos += n;
        return true;
    }

    inline std::string_view as_text(std::span<const std::uint8_t> b) {
        return { reinterpret_cast<const char*>(b.data()), b.size() };
    }

    // MQTT strings must not contain U+0000 [MQTT-1.5.4-2]. (Full UTF-8
    // validation is not done, as in the 3.1.1 codec.)
    inline bool valid_string(std::span<const std::uint8_t> b) {
        return std::memchr(b.data(), 0, b.size()) == nullptr;
    }
} // namespace detail

// One decoded property. Which fields are meaningful depends on its type.
struct Property {
    PropertyId id {};
    std::uint32_t integer = 0;          // byte, u16, u32, varint
    std::string_view text;              // string; name of a string pair
    std::string_view value;             // value of a string pair
    std::span<const std::uint8_t> data; // binary
};

// A properties block, already checked by read_properties(). Iterating it
// cannot fail.
class Properties {
public:
    Properties() = default;
    explicit Properties(std::span<const std::uint8_t> raw)
        : raw_ { raw } { }

    std::span<const std::uint8_t> raw() const { return raw_; }
    bool empty() const { return raw_.empty(); }

    class iterator {
    public:
        using value_type = Property;
        using difference_type = std::ptrdiff_t;
        iterator() = default;
        iterator(std::span<const std::uint8_t> raw, std::size_t pos)
            : raw_ { raw }
            , pos_ { pos } {
            load();
        }
        const Property& operator*() const { return current_; }
        const Property* operator->() const { return &current_; }
        iterator& operator++() {
            pos_ = next_;
            load();
            return *this;
        }
        iterator operator++(int) {
            iterator old = *this;
            ++*this;
            return old;
        }
        bool operator==(const iterator& o) const { return pos_ == o.pos_; }

    private:
        void load();
        std::span<const std::uint8_t> raw_;
        std::size_t pos_ = 0;
        std::size_t next_ = 0;
        Property current_ {};
    };

    iterator begin() const { return { raw_, 0 }; }
    iterator end() const { return { raw_, raw_.size() }; }

    // The first property with this identifier, if any.
    std::optional<Property> find(PropertyId id) const {
        for (const Property& p : *this)
            if (p.id == id)
                return p;
        return std::nullopt;
    }

private:
    std::span<const std::uint8_t> raw_;
};

namespace detail {
    // Decode the property at in[pos]; advances pos. Checks the identifier is
    // known and allowed in `context`, the value's length and range.
    inline bool read_property(std::span<const std::uint8_t> in, std::size_t& pos, std::uint16_t context, Property& out) {
        std::uint32_t id = 0;
        if (!read_varint(in, pos, id))
            return false;
        const PropertyInfo info = property_info(id);
        if ((info.contexts & context) == 0)
            return false;
        out = Property {};
        out.id = static_cast<PropertyId>(id);
        switch (info.type) {
        case PropertyType::byte:
            if (pos >= in.size())
                return false;
            out.integer = in[pos++];
            break;
        case PropertyType::u16: {
            std::uint16_t v = 0;
            if (!read_u16(in, pos, v))
                return false;
            out.integer = v;
            break;
        }
        case PropertyType::u32:
            if (!read_u32(in, pos, out.integer))
                return false;
            break;
        case PropertyType::varint:
            if (!read_varint(in, pos, out.integer))
                return false;
            break;
        case PropertyType::string: {
            std::span<const std::uint8_t> b;
            if (!read_bytes(in, pos, b) || !valid_string(b))
                return false;
            out.text = as_text(b);
            break;
        }
        case PropertyType::binary:
            if (!read_bytes(in, pos, out.data))
                return false;
            break;
        case PropertyType::string_pair: {
            std::span<const std::uint8_t> k, v;
            if (!read_bytes(in, pos, k) || !read_bytes(in, pos, v) || !valid_string(k) || !valid_string(v))
                return false;
            out.text = as_text(k);
            out.value = as_text(v);
            break;
        }
        }
        if (info.boolean && out.integer > 1)
            return false;
        if (info.non_zero && out.integer == 0)
            return false;
        return true;
    }
} // namespace detail

inline void Properties::iterator::load() {
    if (pos_ >= raw_.size()) {
        pos_ = next_ = raw_.size();
        return;
    }
    next_ = pos_;
    // Checked already; a block that somehow fails ends the iteration.
    if (!detail::read_property(raw_, next_, 0x07FF, current_))
        pos_ = next_ = raw_.size();
}

// Read the properties block starting at body[pos] (its length, then the
// properties) and check every property for `context`. On success advances
// pos past the block.
inline std::optional<Properties> read_properties(std::span<const std::uint8_t> body, std::size_t& pos, Context context) {
    std::uint32_t len = 0;
    if (pos > body.size() || !detail::read_varint(body, pos, len) || body.size() - pos < len)
        return std::nullopt;
    const auto raw = body.subspan(pos, len);
    std::uint64_t seen = 0; // identifiers are below 64
    std::size_t p = 0;
    while (p < raw.size()) {
        Property prop;
        if (!detail::read_property(raw, p, static_cast<std::uint16_t>(context), prop))
            return std::nullopt;
        const auto id = static_cast<std::uint32_t>(prop.id);
        const std::uint64_t bit = std::uint64_t { 1 } << id;
        if ((seen & bit) != 0 && !detail::property_info(id).repeatable)
            return std::nullopt; // a property other than these may appear once [MQTT-2.2.2-2]
        seen |= bit;
    }
    pos += len;
    return Properties { raw };
}

// ---- writing ---------------------------------------------------------------

namespace detail {
    // Counts what a Writer would write, so sizes and encoding share code.
    struct Counter {
        std::size_t n = 0;
        void u8(std::uint8_t) { n += 1; }
        void u16(std::uint16_t) { n += 2; }
        void u32(std::uint32_t) { n += 4; }
        void varint(std::uint32_t v) { n += varint_size(v); }
        void bytes(const void*, std::size_t k) { n += k; }
        void str(std::string_view s) { n += 2 + s.size(); }
        void bin(std::span<const std::uint8_t> b) { n += 2 + b.size(); }
    };

    struct Writer : codec::detail::Writer {
        void u32(std::uint32_t v) {
            u16(static_cast<std::uint16_t>(v >> 16));
            u16(static_cast<std::uint16_t>(v & 0xFFFFu));
        }
        void bin(std::span<const std::uint8_t> b) {
            u16(static_cast<std::uint16_t>(b.size()));
            bytes(b.data(), b.size());
        }
    };

    template <typename Sink>
    void prop_u8(Sink& s, PropertyId id, std::uint8_t v) {
        s.varint(static_cast<std::uint8_t>(id));
        s.u8(v);
    }
    template <typename Sink>
    void prop_u16(Sink& s, PropertyId id, std::uint16_t v) {
        s.varint(static_cast<std::uint8_t>(id));
        s.u16(v);
    }
    template <typename Sink>
    void prop_u32(Sink& s, PropertyId id, std::uint32_t v) {
        s.varint(static_cast<std::uint8_t>(id));
        s.u32(v);
    }
    template <typename Sink>
    void prop_str(Sink& s, PropertyId id, std::string_view v) {
        s.varint(static_cast<std::uint8_t>(id));
        s.str(v);
    }
    template <typename Sink>
    void prop_bin(Sink& s, PropertyId id, std::span<const std::uint8_t> v) {
        s.varint(static_cast<std::uint8_t>(id));
        s.bin(v);
    }
} // namespace detail

struct UserProperty {
    std::string_view name;
    std::string_view value;
};

namespace detail {
    template <typename Sink>
    void user_properties(Sink& s, std::span<const UserProperty> ups) {
        for (const auto& u : ups) {
            s.varint(static_cast<std::uint8_t>(PropertyId::user_property));
            s.str(u.name);
            s.str(u.value);
        }
    }

    // Size of a properties block's contents, written by `f(sink)`.
    template <typename F>
    std::size_t props_size(F&& f) {
        Counter c;
        f(c);
        return c.n;
    }

    // A properties block: its length, then its contents.
    template <typename Sink, typename F>
    void props_block(Sink& s, F&& f) {
        const std::size_t n = props_size(f);
        s.varint(static_cast<std::uint32_t>(n));
        f(s);
    }

    inline bool fits_string(std::string_view s) { return s.size() <= max_string_length; }
    inline bool fits_string(std::span<const std::uint8_t> b) { return b.size() <= max_string_length; }
    inline bool fits_user_properties(std::span<const UserProperty> ups) {
        for (const auto& u : ups)
            if (!fits_string(u.name) || !fits_string(u.value))
                return false;
        return true;
    }

    // Header byte, remaining length and body written by `body(sink)`: returns
    // the bytes written, or 0 if too large for MQTT or for `out`.
    template <typename F>
    std::size_t encode_packet(std::span<std::uint8_t> out, std::uint8_t first_byte, F&& body) {
        Counter c;
        body(c);
        if (c.n > max_remaining_length)
            return 0;
        const std::size_t total = 1 + varint_size(static_cast<std::uint32_t>(c.n)) + c.n;
        if (total > out.size())
            return 0;
        Writer w { { out.data(), out.data() + out.size() } };
        w.u8(first_byte);
        w.varint(static_cast<std::uint32_t>(c.n));
        body(w);
        return total;
    }

    template <typename F>
    std::size_t packet_size(F&& body) {
        Counter c;
        body(c);
        if (c.n > max_remaining_length)
            return 0;
        return 1 + varint_size(static_cast<std::uint32_t>(c.n)) + c.n;
    }
} // namespace detail

// ---- PUBLISH ---------------------------------------------------------------

// Properties a client may put on a PUBLISH (and on a will message, which
// also allows will_delay).
struct PublishProperties {
    std::optional<std::uint8_t> payload_format;     // 0: bytes, 1: UTF-8 text
    std::optional<std::uint32_t> message_expiry;    // seconds
    std::uint16_t topic_alias = 0;                  // 0: none
    std::optional<std::string_view> content_type;
    std::optional<std::string_view> response_topic;
    std::optional<std::span<const std::uint8_t>> correlation_data;
    std::span<const UserProperty> user_properties;
    // Properties already encoded (by write_properties), written last as is.
    std::span<const std::uint8_t> raw;

    bool fits() const {
        return (!content_type || detail::fits_string(*content_type)) && (!response_topic || detail::fits_string(*response_topic))
            && (!correlation_data || detail::fits_string(*correlation_data)) && detail::fits_user_properties(user_properties)
            && (!payload_format || *payload_format <= 1) && raw.size() <= max_remaining_length;
    }

    template <typename Sink>
    void write(Sink& s) const {
        using P = PropertyId;
        if (payload_format)
            detail::prop_u8(s, P::payload_format_indicator, *payload_format);
        if (message_expiry)
            detail::prop_u32(s, P::message_expiry_interval, *message_expiry);
        if (topic_alias)
            detail::prop_u16(s, P::topic_alias, topic_alias);
        if (content_type)
            detail::prop_str(s, P::content_type, *content_type);
        if (response_topic)
            detail::prop_str(s, P::response_topic, *response_topic);
        if (correlation_data)
            detail::prop_bin(s, P::correlation_data, *correlation_data);
        detail::user_properties(s, user_properties);
        s.bytes(raw.data(), raw.size());
    }
};

// The contents of a PublishProperties block (no length prefix): its size,
// and writing it to `out` (returns bytes written, 0 if it does not fit or
// cannot be represented). Used to store properties and re-encode them later
// through PublishProperties::raw.
inline std::size_t properties_size(const PublishProperties& props) {
    return props.fits() ? detail::props_size([&](auto& k) { props.write(k); }) : 0;
}
inline std::size_t write_properties(std::span<std::uint8_t> out, const PublishProperties& props) {
    const std::size_t n = properties_size(props);
    if (n == 0 || n > out.size())
        return 0;
    detail::Writer w { { out.data(), out.data() + out.size() } };
    props.write(w);
    return n;
}

// The layout of an encoded PUBLISH, for rewriting it on the way out.
struct PublishLayout {
    std::size_t header_length = 0;     // first byte and remaining length
    std::size_t topic_length = 0;      // the topic, without its 2-byte length
    std::size_t packet_id_length = 0;  // 2 for QoS 1 and 2, else 0
    std::size_t properties_offset = 0; // start of the properties' length
    std::uint32_t properties_length = 0;
    std::size_t properties_begin = 0;  // first byte of the properties
    std::size_t payload_offset = 0;
};

// Layout of a well-formed encoded PUBLISH (as written by encode_publish).
inline std::optional<PublishLayout> publish_layout(std::span<const std::uint8_t> packet) {
    PublishLayout l;
    std::size_t pos = 1;
    std::uint32_t rl = 0;
    if (packet.empty() || !detail::read_varint(packet, pos, rl) || packet.size() - pos != rl)
        return std::nullopt;
    l.header_length = pos;
    std::span<const std::uint8_t> topic;
    if (!detail::read_bytes(packet, pos, topic))
        return std::nullopt;
    l.topic_length = topic.size();
    l.packet_id_length = ((packet[0] >> 1) & 0x3u) ? 2 : 0;
    pos += l.packet_id_length;
    l.properties_offset = pos;
    if (pos > packet.size() || !detail::read_varint(packet, pos, l.properties_length) || packet.size() - pos < l.properties_length)
        return std::nullopt;
    l.properties_begin = pos;
    l.payload_offset = pos + l.properties_length;
    return l;
}

// Offset within an encoded PUBLISH of the value of property `id` (the first
// one), or 0 if absent.
inline std::size_t property_value_offset(std::span<const std::uint8_t> packet, PropertyId id) {
    const auto l = publish_layout(packet);
    if (!l)
        return 0;
    const auto raw = packet.subspan(l->properties_begin, l->properties_length);
    std::size_t p = 0;
    while (p < raw.size()) {
        const std::size_t at = p;
        Property prop;
        if (!detail::read_property(raw, p, 0x07FF, prop))
            return 0;
        if (prop.id == id) {
            std::size_t v = at;
            std::uint32_t ignored = 0;
            detail::read_varint(raw, v, ignored); // past the identifier
            return l->properties_begin + v;
        }
    }
    return 0;
}

namespace detail {
    template <typename Sink>
    void publish_body(Sink& s, std::string_view topic, std::span<const std::uint8_t> payload, std::uint8_t qos,
        std::uint16_t packet_id, const PublishProperties& props) {
        s.str(topic);
        if (qos > 0)
            s.u16(packet_id);
        props_block(s, [&](auto& k) { props.write(k); });
        s.bytes(payload.data(), payload.size());
    }
} // namespace detail

// Total encoded size, or 0 if the packet cannot be represented.
inline std::size_t publish_size(std::string_view topic, std::size_t payload_len, std::uint8_t qos, const PublishProperties& props = {}) {
    if (!detail::fits_string(topic) || !props.fits())
        return 0;
    detail::Counter c;
    c.str(topic);
    if (qos > 0)
        c.u16(0);
    const std::size_t pn = detail::props_size([&](auto& k) { props.write(k); });
    c.varint(static_cast<std::uint32_t>(pn));
    c.n += pn + payload_len;
    if (c.n > max_remaining_length)
        return 0;
    return 1 + varint_size(static_cast<std::uint32_t>(c.n)) + c.n;
}

// An empty topic is allowed only with a topic alias. Returns bytes written,
// or 0 if it cannot be represented or does not fit in `out`.
inline std::size_t encode_publish(std::span<std::uint8_t> out, std::string_view topic, std::span<const std::uint8_t> payload,
    std::uint8_t qos, bool retain, bool dup, std::uint16_t packet_id, const PublishProperties& props = {}) {
    if (!detail::fits_string(topic) || !props.fits() || (topic.empty() && props.topic_alias == 0))
        return 0;
    const auto first = static_cast<std::uint8_t>((3u << 4) | (dup ? publish_dup_flag : 0u) | ((qos & 0x3u) << 1) | (retain ? 1u : 0u));
    return detail::encode_packet(
        out, first, [&](auto& s) { detail::publish_body(s, topic, payload, qos, packet_id, props); });
}

struct PublishView {
    std::string_view topic; // empty if the broker sent only a topic alias
    std::span<const std::uint8_t> payload;
    std::uint8_t qos = 0;
    bool retain = false;
    bool dup = false;
    std::uint16_t packet_id = 0; // 0 for QoS 0
    std::uint16_t topic_alias = 0;
    Properties properties;
};

inline std::optional<PublishView> decode_publish(std::uint8_t flags, std::span<const std::uint8_t> body) {
    PublishView v {};
    v.dup = (flags & publish_dup_flag) != 0;
    v.qos = static_cast<std::uint8_t>((flags >> 1) & 0x3u);
    v.retain = (flags & 0x1u) != 0;
    if (v.qos == 3)
        return std::nullopt;
    std::size_t pos = 0;
    std::span<const std::uint8_t> topic;
    if (!detail::read_bytes(body, pos, topic))
        return std::nullopt;
    v.topic = detail::as_text(topic);
    if (!v.topic.empty() && !topic::valid_name(v.topic))
        return std::nullopt;
    if (v.qos > 0) {
        if (!detail::read_u16(body, pos, v.packet_id) || v.packet_id == 0)
            return std::nullopt;
    }
    const auto props = read_properties(body, pos, Context::publish);
    if (!props)
        return std::nullopt;
    v.properties = *props;
    if (const auto a = props->find(PropertyId::topic_alias))
        v.topic_alias = static_cast<std::uint16_t>(a->integer);
    if (v.topic.empty() && v.topic_alias == 0)
        return std::nullopt; // no topic at all [MQTT-3.3.2-1]
    v.payload = body.subspan(pos);
    return v;
}

// ---- acknowledgements: PUBACK (and PUBREC, PUBREL, PUBCOMP) ----------------

struct Ack {
    std::uint16_t packet_id = 0;
    std::uint8_t reason_code = reason::success;
    Properties properties;
};

// With reason code 0 and no properties, the short form (packet id only).
inline std::size_t encode_puback(std::span<std::uint8_t> out, std::uint16_t packet_id, std::uint8_t reason_code = reason::success) {
    return detail::encode_packet(out, 0x40, [&](auto& s) {
        s.u16(packet_id);
        if (reason_code != reason::success)
            s.u8(reason_code);
    });
}

inline constexpr std::size_t puback_max_size = 5; // with a reason code, without properties

inline std::optional<Ack> decode_ack(std::span<const std::uint8_t> body) {
    Ack a {};
    std::size_t pos = 0;
    if (!detail::read_u16(body, pos, a.packet_id) || a.packet_id == 0)
        return std::nullopt;
    if (pos == body.size())
        return a; // short form: success, no properties
    a.reason_code = body[pos++];
    if (pos == body.size())
        return a; // reason code, no properties
    const auto props = read_properties(body, pos, Context::ack);
    if (!props || pos != body.size())
        return std::nullopt;
    a.properties = *props;
    return a;
}

// ---- SUBSCRIBE / UNSUBSCRIBE (one filter per packet) -----------------------

enum class RetainHandling : std::uint8_t {
    send_on_subscribe = 0,            // send retained messages on every subscribe
    send_on_new_subscription = 1,     // only if the subscription did not exist
    do_not_send = 2,
};

struct SubscribeOptions {
    std::uint8_t qos = 0;
    bool no_local = false;            // do not receive our own publications
    bool retain_as_published = false; // keep the retain flag as the publisher set it
    RetainHandling retain_handling = RetainHandling::send_on_subscribe;

    std::uint8_t byte() const {
        return static_cast<std::uint8_t>((qos & 0x3u) | (no_local ? 0x04u : 0u) | (retain_as_published ? 0x08u : 0u)
            | (static_cast<std::uint8_t>(retain_handling) << 4));
    }
};

inline std::size_t encode_subscribe(std::span<std::uint8_t> out, std::uint16_t packet_id, std::string_view filter,
    const SubscribeOptions& o, std::span<const UserProperty> user_properties = {}) {
    if (!detail::fits_string(filter) || !detail::fits_user_properties(user_properties) || o.qos > 2
        || static_cast<std::uint8_t>(o.retain_handling) > 2)
        return 0;
    return detail::encode_packet(out, 0x82, [&](auto& s) {
        s.u16(packet_id);
        detail::props_block(s, [&](auto& k) { detail::user_properties(k, user_properties); });
        s.str(filter);
        s.u8(o.byte());
    });
}

inline std::size_t subscribe_size(std::size_t filter_len) {
    const std::size_t rl = 2 + 1 + 2 + filter_len + 1;
    return 1 + varint_size(static_cast<std::uint32_t>(rl)) + rl;
}

inline std::size_t encode_unsubscribe(std::span<std::uint8_t> out, std::uint16_t packet_id, std::string_view filter,
    std::span<const UserProperty> user_properties = {}) {
    if (!detail::fits_string(filter) || !detail::fits_user_properties(user_properties))
        return 0;
    return detail::encode_packet(out, 0xA2, [&](auto& s) {
        s.u16(packet_id);
        detail::props_block(s, [&](auto& k) { detail::user_properties(k, user_properties); });
        s.str(filter);
    });
}

inline std::size_t unsubscribe_size(std::size_t filter_len) {
    const std::size_t rl = 2 + 1 + 2 + filter_len;
    return 1 + varint_size(static_cast<std::uint32_t>(rl)) + rl;
}

// SUBACK and UNSUBACK: packet id, properties, one reason code per filter.
struct SubAck {
    std::uint16_t packet_id = 0;
    Properties properties;
    std::span<const std::uint8_t> reason_codes;
};

namespace detail {
    inline bool valid_suback_code(std::uint8_t rc) {
        switch (rc) {
        case 0x00: case 0x01: case 0x02: case 0x80: case 0x83: case 0x87: case 0x8F: case 0x91: case 0x97: case 0x9E:
        case 0xA1: case 0xA2: return true;
        default: return false;
        }
    }
    inline bool valid_unsuback_code(std::uint8_t rc) {
        switch (rc) {
        case 0x00: case 0x11: case 0x80: case 0x83: case 0x87: case 0x8F: case 0x91: return true;
        default: return false;
        }
    }

    inline std::optional<SubAck> decode_suback_like(std::span<const std::uint8_t> body, Context context, bool (*valid)(std::uint8_t)) {
        SubAck a {};
        std::size_t pos = 0;
        if (!read_u16(body, pos, a.packet_id) || a.packet_id == 0)
            return std::nullopt;
        const auto props = read_properties(body, pos, context);
        if (!props || pos == body.size())
            return std::nullopt; // at least one reason code
        a.properties = *props;
        a.reason_codes = body.subspan(pos);
        for (std::uint8_t rc : a.reason_codes)
            if (!valid(rc))
                return std::nullopt;
        return a;
    }
} // namespace detail

inline std::optional<SubAck> decode_suback(std::span<const std::uint8_t> body) {
    return detail::decode_suback_like(body, Context::suback, detail::valid_suback_code);
}

inline std::optional<SubAck> decode_unsuback(std::span<const std::uint8_t> body) {
    return detail::decode_suback_like(body, Context::unsuback, detail::valid_unsuback_code);
}

// ---- CONNECT ---------------------------------------------------------------

struct ConnectProperties {
    std::uint32_t session_expiry = 0;     // seconds; 0: session ends with the connection
    std::uint16_t receive_maximum = 0;    // 0: not sent (65,535)
    std::uint32_t maximum_packet_size = 0; // 0: not sent (no limit)
    std::uint16_t topic_alias_maximum = 0; // 0: not sent (no aliases)
    std::optional<bool> request_response_information;
    std::optional<bool> request_problem_information;
    std::optional<std::string_view> authentication_method;
    std::optional<std::span<const std::uint8_t>> authentication_data;
    std::span<const UserProperty> user_properties;

    bool fits() const {
        return (!authentication_method || detail::fits_string(*authentication_method))
            && (!authentication_data || detail::fits_string(*authentication_data)) && detail::fits_user_properties(user_properties);
    }

    template <typename Sink>
    void write(Sink& s) const {
        using P = PropertyId;
        if (session_expiry)
            detail::prop_u32(s, P::session_expiry_interval, session_expiry);
        if (receive_maximum)
            detail::prop_u16(s, P::receive_maximum, receive_maximum);
        if (maximum_packet_size)
            detail::prop_u32(s, P::maximum_packet_size, maximum_packet_size);
        if (topic_alias_maximum)
            detail::prop_u16(s, P::topic_alias_maximum, topic_alias_maximum);
        if (request_response_information)
            detail::prop_u8(s, P::request_response_information, *request_response_information ? 1 : 0);
        if (request_problem_information)
            detail::prop_u8(s, P::request_problem_information, *request_problem_information ? 1 : 0);
        if (authentication_method)
            detail::prop_str(s, P::authentication_method, *authentication_method);
        if (authentication_data)
            detail::prop_bin(s, P::authentication_data, *authentication_data);
        detail::user_properties(s, user_properties);
    }
};

struct Will {
    std::string_view topic;
    std::span<const std::uint8_t> payload;
    std::uint8_t qos = 0;
    bool retain = false;
    std::uint32_t delay = 0; // will delay interval, seconds
    PublishProperties properties; // topic_alias is not allowed here and is ignored

    template <typename Sink>
    void write_properties(Sink& s) const {
        if (delay)
            detail::prop_u32(s, PropertyId::will_delay_interval, delay);
        PublishProperties p = properties;
        p.topic_alias = 0;
        p.write(s);
    }
};

struct ConnectFields {
    std::string_view client_id;
    std::uint16_t keep_alive = 60;
    bool clean_start = true;
    ConnectProperties properties;
    std::optional<Will> will;
    std::optional<std::string_view> username;
    std::optional<std::span<const std::uint8_t>> password;

    bool fits() const {
        return detail::fits_string(client_id) && properties.fits() && (!username || detail::fits_string(*username))
            && (!password || detail::fits_string(*password))
            && (!will
                || (detail::fits_string(will->topic) && detail::fits_string(will->payload) && will->properties.fits()
                    && will->qos <= 2));
    }
};

namespace detail {
    template <typename Sink>
    void connect_body(Sink& s, const ConnectFields& c) {
        std::uint8_t flags = 0;
        if (c.clean_start)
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
        s.str("MQTT");
        s.u8(protocol_level);
        s.u8(flags);
        s.u16(c.keep_alive);
        props_block(s, [&](auto& k) { c.properties.write(k); });
        s.str(c.client_id);
        if (c.will) {
            props_block(s, [&](auto& k) { c.will->write_properties(k); });
            s.str(c.will->topic);
            s.bin(c.will->payload);
        }
        if (c.username)
            s.str(*c.username);
        if (c.password)
            s.bin(*c.password);
    }
} // namespace detail

inline std::size_t connect_size(const ConnectFields& c) {
    if (!c.fits())
        return 0;
    return detail::packet_size([&](auto& s) { detail::connect_body(s, c); });
}

inline std::size_t encode_connect(std::span<std::uint8_t> out, const ConnectFields& c) {
    if (!c.fits())
        return 0;
    return detail::encode_packet(out, 0x10, [&](auto& s) { detail::connect_body(s, c); });
}

// ---- CONNACK ---------------------------------------------------------------

// What the broker says in its CONNACK, with the specification's defaults for
// anything it leaves out.
struct Connack {
    bool session_present = false;
    std::uint8_t reason_code = reason::success;
    std::optional<std::uint32_t> session_expiry;  // overrides the client's request
    std::uint16_t receive_maximum = 65'535;       // QoS 1 publishes we may have unacknowledged
    std::uint8_t maximum_qos = 2;
    bool retain_available = true;
    std::uint32_t maximum_packet_size = 0;        // 0: no limit
    std::string_view assigned_client_identifier;
    std::uint16_t topic_alias_maximum = 0;        // aliases we may use
    std::string_view reason_string;
    bool wildcard_subscription_available = true;
    bool subscription_identifier_available = true;
    bool shared_subscription_available = true;
    std::optional<std::uint16_t> server_keep_alive; // overrides the client's keep alive
    std::string_view response_information;
    std::string_view server_reference;
    std::optional<std::string_view> authentication_method;
    Properties properties; // everything, including user properties
};

namespace detail {
    inline bool valid_connack_code(std::uint8_t rc) {
        switch (rc) {
        case 0x00: case 0x80: case 0x81: case 0x82: case 0x83: case 0x84: case 0x85: case 0x86: case 0x87: case 0x88:
        case 0x89: case 0x8A: case 0x8C: case 0x90: case 0x95: case 0x97: case 0x99: case 0x9A: case 0x9B: case 0x9C:
        case 0x9D: case 0x9F: return true;
        default: return false;
        }
    }
} // namespace detail

inline std::optional<Connack> decode_connack(std::span<const std::uint8_t> body) {
    if (body.size() < 3 || (body[0] & 0xFEu) != 0)
        return std::nullopt;
    Connack c {};
    c.session_present = (body[0] & 0x01u) != 0;
    c.reason_code = body[1];
    if (!detail::valid_connack_code(c.reason_code))
        return std::nullopt;
    if (c.session_present && c.reason_code != reason::success)
        return std::nullopt; // [MQTT-3.2.2-6]
    std::size_t pos = 2;
    const auto props = read_properties(body, pos, Context::connack);
    if (!props || pos != body.size())
        return std::nullopt;
    c.properties = *props;
    using P = PropertyId;
    for (const Property& p : *props) {
        switch (p.id) {
        case P::session_expiry_interval: c.session_expiry = p.integer; break;
        case P::receive_maximum: c.receive_maximum = static_cast<std::uint16_t>(p.integer); break;
        case P::maximum_qos: c.maximum_qos = static_cast<std::uint8_t>(p.integer); break;
        case P::retain_available: c.retain_available = p.integer != 0; break;
        case P::maximum_packet_size: c.maximum_packet_size = p.integer; break;
        case P::assigned_client_identifier: c.assigned_client_identifier = p.text; break;
        case P::topic_alias_maximum: c.topic_alias_maximum = static_cast<std::uint16_t>(p.integer); break;
        case P::reason_string: c.reason_string = p.text; break;
        case P::wildcard_subscription_available: c.wildcard_subscription_available = p.integer != 0; break;
        case P::subscription_identifier_available: c.subscription_identifier_available = p.integer != 0; break;
        case P::shared_subscription_available: c.shared_subscription_available = p.integer != 0; break;
        case P::server_keep_alive: c.server_keep_alive = static_cast<std::uint16_t>(p.integer); break;
        case P::response_information: c.response_information = p.text; break;
        case P::server_reference: c.server_reference = p.text; break;
        case P::authentication_method: c.authentication_method = p.text; break;
        default: break;
        }
    }
    return c;
}

// ---- DISCONNECT ------------------------------------------------------------

inline std::size_t encode_disconnect(std::span<std::uint8_t> out, std::uint8_t reason_code = reason::success,
    std::optional<std::uint32_t> session_expiry = std::nullopt) {
    return detail::encode_packet(out, 0xE0, [&](auto& s) {
        if (reason_code == reason::success && !session_expiry)
            return; // short form
        s.u8(reason_code);
        if (session_expiry)
            detail::props_block(s, [&](auto& k) { detail::prop_u32(k, PropertyId::session_expiry_interval, *session_expiry); });
    });
}

inline constexpr std::size_t disconnect_max_size = 2 + 1 + 1 + 5; // reason, session expiry

struct Disconnect {
    std::uint8_t reason_code = reason::success;
    std::string_view reason_string;
    std::string_view server_reference;
    std::optional<std::uint32_t> session_expiry;
    Properties properties;
};

namespace detail {
    inline bool valid_disconnect_code(std::uint8_t rc) {
        switch (rc) {
        case 0x00: case 0x04: case 0x80: case 0x81: case 0x82: case 0x83: case 0x87: case 0x89: case 0x8B: case 0x8D:
        case 0x8E: case 0x8F: case 0x90: case 0x93: case 0x94: case 0x95: case 0x96: case 0x97: case 0x98: case 0x99:
        case 0x9A: case 0x9B: case 0x9C: case 0x9D: case 0x9E: case 0x9F: case 0xA0: case 0xA1: case 0xA2: return true;
        default: return false;
        }
    }
} // namespace detail

inline std::optional<Disconnect> decode_disconnect(std::span<const std::uint8_t> body) {
    Disconnect d {};
    if (body.empty())
        return d; // normal disconnection
    d.reason_code = body[0];
    if (!detail::valid_disconnect_code(d.reason_code))
        return std::nullopt;
    if (body.size() == 1)
        return d;
    std::size_t pos = 1;
    const auto props = read_properties(body, pos, Context::disconnect);
    if (!props || pos != body.size())
        return std::nullopt;
    d.properties = *props;
    for (const Property& p : *props) {
        if (p.id == PropertyId::reason_string)
            d.reason_string = p.text;
        else if (p.id == PropertyId::server_reference)
            d.server_reference = p.text;
        else if (p.id == PropertyId::session_expiry_interval)
            d.session_expiry = p.integer;
    }
    return d;
}

// ---- AUTH (decoded only: enhanced authentication is not supported) ---------

struct Auth {
    std::uint8_t reason_code = reason::success;
    Properties properties;
};

inline std::optional<Auth> decode_auth(std::uint8_t flags, std::span<const std::uint8_t> body) {
    if (flags != 0)
        return std::nullopt;
    Auth a {};
    if (body.empty())
        return a;
    a.reason_code = body[0];
    if (a.reason_code != reason::success && a.reason_code != reason::continue_authentication && a.reason_code != reason::reauthenticate)
        return std::nullopt;
    std::size_t pos = 1;
    if (pos == body.size())
        return a;
    const auto props = read_properties(body, pos, Context::auth);
    if (!props || pos != body.size())
        return std::nullopt;
    a.properties = *props;
    return a;
}

// ---- user properties of a received block -----------------------------------

// Calls f(name, value) for each user property, in order.
template <typename F>
void for_each_user_property(const Properties& props, F&& f) {
    for (const Property& p : props)
        if (p.id == PropertyId::user_property)
            f(p.text, p.value);
}

} // namespace fusemqtt::codec::v5

#endif
