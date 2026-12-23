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
//
// Packet bodies are structs adapted with Boost.Fusion (see wire.hpp), and
// properties are associative Fusion structs keyed by property identifier.

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <initializer_list>
#include <optional>
#include <span>
#include <string_view>
#include <type_traits>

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


// ---- what is written: properties ------------------------------------------
//
// A properties struct is adapted with BOOST_FUSION_ADAPT_ASSOC_STRUCT: each
// member is keyed by its property identifier, and the property table above
// gives the wire type. Writing walks the members in order and writes those
// that are set (an empty optional, or an integer 0, is not sent). Reading
// walks the members for each received property and stores the one with the
// same key.

namespace key {
    template <PropertyId I>
    struct prop : std::integral_constant<PropertyId, I> { };

    using payload_format_indicator = prop<PropertyId::payload_format_indicator>;
    using message_expiry_interval = prop<PropertyId::message_expiry_interval>;
    using content_type = prop<PropertyId::content_type>;
    using response_topic = prop<PropertyId::response_topic>;
    using correlation_data = prop<PropertyId::correlation_data>;
    using session_expiry_interval = prop<PropertyId::session_expiry_interval>;
    using assigned_client_identifier = prop<PropertyId::assigned_client_identifier>;
    using server_keep_alive = prop<PropertyId::server_keep_alive>;
    using authentication_method = prop<PropertyId::authentication_method>;
    using authentication_data = prop<PropertyId::authentication_data>;
    using request_problem_information = prop<PropertyId::request_problem_information>;
    using will_delay_interval = prop<PropertyId::will_delay_interval>;
    using request_response_information = prop<PropertyId::request_response_information>;
    using response_information = prop<PropertyId::response_information>;
    using server_reference = prop<PropertyId::server_reference>;
    using reason_string = prop<PropertyId::reason_string>;
    using receive_maximum = prop<PropertyId::receive_maximum>;
    using topic_alias_maximum = prop<PropertyId::topic_alias_maximum>;
    using topic_alias = prop<PropertyId::topic_alias>;
    using maximum_qos = prop<PropertyId::maximum_qos>;
    using retain_available = prop<PropertyId::retain_available>;
    using maximum_packet_size = prop<PropertyId::maximum_packet_size>;
    using wildcard_subscription_available = prop<PropertyId::wildcard_subscription_available>;
    using subscription_identifier_available = prop<PropertyId::subscription_identifier_available>;
    using shared_subscription_available = prop<PropertyId::shared_subscription_available>;

    struct user_properties { }; // a span of UserProperty, each written as 0x26
    struct raw { };             // properties already encoded, written as they are
    struct will_publish { };    // a will's PublishProperties (topic alias dropped)
} // namespace key

struct UserProperty {
    std::string_view name;
    std::string_view value;
};

namespace detail {
    inline bool fits_string(std::string_view s) { return s.size() <= max_string_length; }
    inline bool fits_string(std::span<const std::uint8_t> b) { return b.size() <= max_string_length; }
    inline bool fits_user_properties(std::span<const UserProperty> ups) {
        for (const auto& u : ups)
            if (!fits_string(u.name) || !fits_string(u.value))
                return false;
        return true;
    }
} // namespace detail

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
};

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
};

struct Will {
    std::string_view topic;
    std::span<const std::uint8_t> payload;
    std::uint8_t qos = 0;
    bool retain = false;
    std::uint32_t delay = 0; // will delay interval, seconds
    PublishProperties properties; // topic_alias is not allowed here and is ignored
};

// SUBSCRIBE and UNSUBSCRIBE carry only user properties.
struct UserProperties {
    std::span<const UserProperty> user_properties;
};

struct DisconnectProperties {
    std::optional<std::uint32_t> session_expiry;
};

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

struct Disconnect {
    std::uint8_t reason_code = reason::success;
    std::string_view reason_string;
    std::string_view server_reference;
    std::optional<std::uint32_t> session_expiry;
    Properties properties;
};

} // namespace fusemqtt::codec::v5

BOOST_FUSION_ADAPT_ASSOC_STRUCT(fusemqtt::codec::v5::PublishProperties,
    (payload_format, fusemqtt::codec::v5::key::payload_format_indicator)
    (message_expiry, fusemqtt::codec::v5::key::message_expiry_interval)
    (topic_alias, fusemqtt::codec::v5::key::topic_alias)
    (content_type, fusemqtt::codec::v5::key::content_type)
    (response_topic, fusemqtt::codec::v5::key::response_topic)
    (correlation_data, fusemqtt::codec::v5::key::correlation_data)
    (user_properties, fusemqtt::codec::v5::key::user_properties)
    (raw, fusemqtt::codec::v5::key::raw))

BOOST_FUSION_ADAPT_ASSOC_STRUCT(fusemqtt::codec::v5::ConnectProperties,
    (session_expiry, fusemqtt::codec::v5::key::session_expiry_interval)
    (receive_maximum, fusemqtt::codec::v5::key::receive_maximum)
    (maximum_packet_size, fusemqtt::codec::v5::key::maximum_packet_size)
    (topic_alias_maximum, fusemqtt::codec::v5::key::topic_alias_maximum)
    (request_response_information, fusemqtt::codec::v5::key::request_response_information)
    (request_problem_information, fusemqtt::codec::v5::key::request_problem_information)
    (authentication_method, fusemqtt::codec::v5::key::authentication_method)
    (authentication_data, fusemqtt::codec::v5::key::authentication_data)
    (user_properties, fusemqtt::codec::v5::key::user_properties))

BOOST_FUSION_ADAPT_ASSOC_STRUCT(fusemqtt::codec::v5::Will,
    (delay, fusemqtt::codec::v5::key::will_delay_interval)
    (properties, fusemqtt::codec::v5::key::will_publish))

BOOST_FUSION_ADAPT_ASSOC_STRUCT(fusemqtt::codec::v5::UserProperties,
    (user_properties, fusemqtt::codec::v5::key::user_properties))

BOOST_FUSION_ADAPT_ASSOC_STRUCT(fusemqtt::codec::v5::DisconnectProperties,
    (session_expiry, fusemqtt::codec::v5::key::session_expiry_interval))

BOOST_FUSION_ADAPT_ASSOC_STRUCT(fusemqtt::codec::v5::Connack,
    (session_expiry, fusemqtt::codec::v5::key::session_expiry_interval)
    (receive_maximum, fusemqtt::codec::v5::key::receive_maximum)
    (maximum_qos, fusemqtt::codec::v5::key::maximum_qos)
    (retain_available, fusemqtt::codec::v5::key::retain_available)
    (maximum_packet_size, fusemqtt::codec::v5::key::maximum_packet_size)
    (assigned_client_identifier, fusemqtt::codec::v5::key::assigned_client_identifier)
    (topic_alias_maximum, fusemqtt::codec::v5::key::topic_alias_maximum)
    (reason_string, fusemqtt::codec::v5::key::reason_string)
    (wildcard_subscription_available, fusemqtt::codec::v5::key::wildcard_subscription_available)
    (subscription_identifier_available, fusemqtt::codec::v5::key::subscription_identifier_available)
    (shared_subscription_available, fusemqtt::codec::v5::key::shared_subscription_available)
    (server_keep_alive, fusemqtt::codec::v5::key::server_keep_alive)
    (response_information, fusemqtt::codec::v5::key::response_information)
    (server_reference, fusemqtt::codec::v5::key::server_reference)
    (authentication_method, fusemqtt::codec::v5::key::authentication_method))

BOOST_FUSION_ADAPT_ASSOC_STRUCT(fusemqtt::codec::v5::Disconnect,
    (reason_string, fusemqtt::codec::v5::key::reason_string)
    (server_reference, fusemqtt::codec::v5::key::server_reference)
    (session_expiry, fusemqtt::codec::v5::key::session_expiry_interval))

namespace fusemqtt::codec::v5 {

namespace detail {
    // One property's identifier and value, in the wire type the table gives.
    template <PropertyId I, typename Sink, typename V>
    void put_property_value(Sink& s, const V& v) {
        constexpr PropertyInfo info = property_info(static_cast<std::uint32_t>(I));
        static_assert(info.contexts != 0, "unknown property");
        s.varint(static_cast<std::uint8_t>(I));
        if constexpr (info.type == PropertyType::byte)
            s.u8(static_cast<std::uint8_t>(v));
        else if constexpr (info.type == PropertyType::u16)
            s.u16(static_cast<std::uint16_t>(v));
        else if constexpr (info.type == PropertyType::u32)
            s.u32(static_cast<std::uint32_t>(v));
        else if constexpr (info.type == PropertyType::varint)
            s.varint(static_cast<std::uint32_t>(v));
        else if constexpr (info.type == PropertyType::string)
            s.str(v);
        else if constexpr (info.type == PropertyType::binary)
            s.bin(v);
        else
            static_assert(info.type != PropertyType::string_pair, "user properties have their own key");
    }

    template <typename Sink, typename Props>
    void put_properties(Sink& s, const Props& props);

    // A member keyed by a property: sent if set.
    template <typename Sink, PropertyId I, typename V>
    void put_property(Sink& s, key::prop<I>, const V& v) {
        if constexpr (wire::is_optional<V>::value) {
            if (v)
                put_property_value<I>(s, *v);
        } else if (v != V {}) {
            put_property_value<I>(s, v);
        }
    }
    template <typename Sink>
    void put_property(Sink& s, key::user_properties, std::span<const UserProperty> ups) {
        for (const auto& u : ups) {
            s.varint(static_cast<std::uint8_t>(PropertyId::user_property));
            s.str(u.name);
            s.str(u.value);
        }
    }
    template <typename Sink>
    void put_property(Sink& s, key::raw, std::span<const std::uint8_t> raw) {
        s.bytes(raw.data(), raw.size());
    }
    template <typename Sink>
    void put_property(Sink& s, key::will_publish, const PublishProperties& p) {
        PublishProperties without_alias = p;
        without_alias.topic_alias = 0;
        put_properties(s, without_alias);
    }

    // The contents of a properties block (no length prefix).
    template <typename Sink, typename Props>
    void put_properties(Sink& s, const Props& props) {
        wire::for_each_keyed(props, [&s](auto k, const auto& member) { put_property(s, k, member); });
    }

    template <typename Props>
    std::size_t properties_size(const Props& props) {
        wire::Counter c;
        put_properties(c, props);
        return c.n;
    }

    // Store a received property in the member keyed by it.
    template <typename M>
    void assign(M& m, const Property& p) {
        if constexpr (wire::is_optional<M>::value) {
            typename M::value_type v {};
            assign(v, p);
            m = v;
        } else if constexpr (std::is_same_v<M, bool>)
            m = p.integer != 0;
        else if constexpr (std::is_same_v<M, std::string_view>)
            m = p.text;
        else
            m = static_cast<M>(p.integer);
    }

    template <typename S>
    void take_properties(const Properties& props, S& out) {
        for (const Property& p : props)
            wire::for_each_keyed(out, [&p](auto k, auto& member) {
                if (decltype(k)::value == p.id)
                    assign(member, p);
            });
    }
} // namespace detail

// ---- what is written: packet bodies ----------------------------------------

namespace wire5 {
    // A properties block on the way out: its length, then its contents.
    template <typename Props>
    struct PropertiesOut {
        const Props* props = nullptr;

        template <typename Sink>
        void put_wire(Sink& s) const {
            s.varint(static_cast<std::uint32_t>(detail::properties_size(*props)));
            detail::put_properties(s, *props);
        }
    };

    // A properties block on the way in, checked for packet context C.
    template <Context C>
    struct PropertiesIn {
        Properties value;

        void get_wire(wire::Reader& r) {
            const auto p = read_properties(r.in, r.pos, C);
            if (p)
                value = *p;
            else
                r.ok = false;
        }
    };
} // namespace wire5

namespace body {
    struct PublishOut {
        std::string_view topic;
        wire::Gated<std::uint16_t> packet_id; // QoS 1 and 2 only
        wire5::PropertiesOut<PublishProperties> properties;
        wire::Rest payload;
    };
    struct PublishIn {
        std::string_view topic;
        wire::Gated<std::uint16_t> packet_id;
        wire5::PropertiesIn<Context::publish> properties;
        wire::Rest payload;
    };
    struct AckOut {
        std::uint16_t packet_id = 0;
        wire::Gated<std::uint8_t> reason_code; // left out when success
    };
    struct AckIn {
        std::uint16_t packet_id = 0;
        std::optional<std::uint8_t> reason_code;
        std::optional<wire5::PropertiesIn<Context::ack>> properties;
    };
    struct SubscribeOut {
        std::uint16_t packet_id = 0;
        wire5::PropertiesOut<UserProperties> properties;
        std::string_view filter;
        std::uint8_t options = 0;
    };
    struct UnsubscribeOut {
        std::uint16_t packet_id = 0;
        wire5::PropertiesOut<UserProperties> properties;
        std::string_view filter;
    };
    struct SubackIn {
        std::uint16_t packet_id = 0;
        wire5::PropertiesIn<Context::suback> properties;
        wire::Rest reason_codes;
    };
    struct UnsubackIn {
        std::uint16_t packet_id = 0;
        wire5::PropertiesIn<Context::unsuback> properties;
        wire::Rest reason_codes;
    };
    struct WillOut {
        wire5::PropertiesOut<Will> properties;
        std::string_view topic;
        wire::Binary payload;
    };
    struct ConnectOut {
        std::string_view protocol_name;
        std::uint8_t protocol_level = 0;
        std::uint8_t flags = 0;
        std::uint16_t keep_alive = 0;
        wire5::PropertiesOut<ConnectProperties> properties;
        std::string_view client_id;
        std::optional<WillOut> will;
        std::optional<std::string_view> username;
        std::optional<wire::Binary> password;
    };
    struct ConnackIn {
        std::uint8_t flags = 0;
        std::uint8_t reason_code = 0;
        wire5::PropertiesIn<Context::connack> properties;
    };
    struct DisconnectOut {
        wire::Gated<std::uint8_t> reason_code; // left out in the short form
        wire::Gated<wire5::PropertiesOut<DisconnectProperties>> properties;
    };
    struct DisconnectIn {
        std::optional<std::uint8_t> reason_code;
        std::optional<wire5::PropertiesIn<Context::disconnect>> properties;
    };
    struct AuthIn {
        std::optional<std::uint8_t> reason_code;
        std::optional<wire5::PropertiesIn<Context::auth>> properties;
    };
} // namespace body

} // namespace fusemqtt::codec::v5

BOOST_FUSION_ADAPT_STRUCT(fusemqtt::codec::v5::body::PublishOut, topic, packet_id, properties, payload)
BOOST_FUSION_ADAPT_STRUCT(fusemqtt::codec::v5::body::PublishIn, topic, packet_id, properties, payload)
BOOST_FUSION_ADAPT_STRUCT(fusemqtt::codec::v5::body::AckOut, packet_id, reason_code)
BOOST_FUSION_ADAPT_STRUCT(fusemqtt::codec::v5::body::AckIn, packet_id, reason_code, properties)
BOOST_FUSION_ADAPT_STRUCT(fusemqtt::codec::v5::body::SubscribeOut, packet_id, properties, filter, options)
BOOST_FUSION_ADAPT_STRUCT(fusemqtt::codec::v5::body::UnsubscribeOut, packet_id, properties, filter)
BOOST_FUSION_ADAPT_STRUCT(fusemqtt::codec::v5::body::SubackIn, packet_id, properties, reason_codes)
BOOST_FUSION_ADAPT_STRUCT(fusemqtt::codec::v5::body::UnsubackIn, packet_id, properties, reason_codes)
BOOST_FUSION_ADAPT_STRUCT(fusemqtt::codec::v5::body::WillOut, properties, topic, payload)
BOOST_FUSION_ADAPT_STRUCT(fusemqtt::codec::v5::body::ConnectOut, protocol_name, protocol_level, flags, keep_alive, properties,
    client_id, will, username, password)
BOOST_FUSION_ADAPT_STRUCT(fusemqtt::codec::v5::body::ConnackIn, flags, reason_code, properties)
BOOST_FUSION_ADAPT_STRUCT(fusemqtt::codec::v5::body::DisconnectOut, reason_code, properties)
BOOST_FUSION_ADAPT_STRUCT(fusemqtt::codec::v5::body::DisconnectIn, reason_code, properties)
BOOST_FUSION_ADAPT_STRUCT(fusemqtt::codec::v5::body::AuthIn, reason_code, properties)

namespace fusemqtt::codec::v5 {

// ---- PUBLISH ---------------------------------------------------------------

// The contents of a PublishProperties block (no length prefix): its size,
// and writing it to `out` (returns bytes written, 0 if it does not fit or
// cannot be represented). Used to store properties and re-encode them later
// through PublishProperties::raw.
inline std::size_t properties_size(const PublishProperties& props) {
    return props.fits() ? detail::properties_size(props) : 0;
}
inline std::size_t write_properties(std::span<std::uint8_t> out, const PublishProperties& props) {
    const std::size_t n = properties_size(props);
    if (n == 0 || n > out.size())
        return 0;
    wire::Writer w { out.data() };
    detail::put_properties(w, props);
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

// Total encoded size, or 0 if the packet cannot be represented. (From the
// payload's length alone, to size a slot before there is anything to encode.)
inline std::size_t publish_size(std::string_view topic, std::size_t payload_len, std::uint8_t qos, const PublishProperties& props = {}) {
    if (!detail::fits_string(topic) || !props.fits())
        return 0;
    const body::PublishOut b { topic, { qos > 0, 0 }, { &props }, {} };
    const std::size_t n = wire::body_size(b) + payload_len;
    if (n > max_remaining_length)
        return 0;
    return 1 + varint_size(static_cast<std::uint32_t>(n)) + n;
}

// An empty topic is allowed only with a topic alias. Returns bytes written,
// or 0 if it cannot be represented or does not fit in `out`.
inline std::size_t encode_publish(std::span<std::uint8_t> out, std::string_view topic, std::span<const std::uint8_t> payload,
    std::uint8_t qos, bool retain, bool dup, std::uint16_t packet_id, const PublishProperties& props = {}) {
    if (!detail::fits_string(topic) || !props.fits() || (topic.empty() && props.topic_alias == 0))
        return 0;
    const auto first = static_cast<std::uint8_t>((3u << 4) | (dup ? publish_dup_flag : 0u) | ((qos & 0x3u) << 1) | (retain ? 1u : 0u));
    return wire::encode_packet(out, first, body::PublishOut { topic, { qos > 0, packet_id }, { &props }, { payload } });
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
    body::PublishIn b;
    b.packet_id.on = v.qos > 0;
    if (!wire::decode(body, b))
        return std::nullopt;
    v.topic = b.topic;
    if (!v.topic.empty() && !topic::valid_name(v.topic))
        return std::nullopt;
    if (v.qos > 0) {
        if (b.packet_id.value == 0)
            return std::nullopt;
        v.packet_id = b.packet_id.value;
    }
    v.properties = b.properties.value;
    if (const auto a = v.properties.find(PropertyId::topic_alias))
        v.topic_alias = static_cast<std::uint16_t>(a->integer);
    if (v.topic.empty() && v.topic_alias == 0)
        return std::nullopt; // no topic at all [MQTT-3.3.2-1]
    v.payload = b.payload.data;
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
    return wire::encode_packet(out, 0x40, body::AckOut { packet_id, { reason_code != reason::success, reason_code } });
}

inline constexpr std::size_t puback_max_size = 5; // with a reason code, without properties

inline std::optional<Ack> decode_ack(std::span<const std::uint8_t> body) {
    body::AckIn b;
    if (!wire::decode(body, b) || b.packet_id == 0)
        return std::nullopt;
    Ack a {};
    a.packet_id = b.packet_id;
    a.reason_code = b.reason_code.value_or(reason::success);
    if (b.properties)
        a.properties = b.properties->value;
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
    const UserProperties props { user_properties };
    return wire::encode_packet(out, 0x82, body::SubscribeOut { packet_id, { &props }, filter, o.byte() });
}

inline std::size_t subscribe_size(std::size_t filter_len) {
    const std::size_t rl = 2 + 1 + 2 + filter_len + 1;
    return 1 + varint_size(static_cast<std::uint32_t>(rl)) + rl;
}

inline std::size_t encode_unsubscribe(std::span<std::uint8_t> out, std::uint16_t packet_id, std::string_view filter,
    std::span<const UserProperty> user_properties = {}) {
    if (!detail::fits_string(filter) || !detail::fits_user_properties(user_properties))
        return 0;
    const UserProperties props { user_properties };
    return wire::encode_packet(out, 0xA2, body::UnsubscribeOut { packet_id, { &props }, filter });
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

    template <typename Body>
    std::optional<SubAck> decode_suback_like(std::span<const std::uint8_t> body, bool (*valid)(std::uint8_t)) {
        Body b;
        if (!wire::decode(body, b) || b.packet_id == 0 || b.reason_codes.data.empty())
            return std::nullopt; // at least one reason code
        for (std::uint8_t rc : b.reason_codes.data)
            if (!valid(rc))
                return std::nullopt;
        return SubAck { b.packet_id, b.properties.value, b.reason_codes.data };
    }
} // namespace detail

inline std::optional<SubAck> decode_suback(std::span<const std::uint8_t> body) {
    return detail::decode_suback_like<body::SubackIn>(body, detail::valid_suback_code);
}

inline std::optional<SubAck> decode_unsuback(std::span<const std::uint8_t> body) {
    return detail::decode_suback_like<body::UnsubackIn>(body, detail::valid_unsuback_code);
}

// ---- CONNECT ---------------------------------------------------------------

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
    // Views into `c`, which must outlive the result.
    inline body::ConnectOut connect_body(const ConnectFields& c) {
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
        body::ConnectOut b { "MQTT", protocol_level, flags, c.keep_alive, { &c.properties }, c.client_id, std::nullopt, c.username,
            std::nullopt };
        if (c.will)
            b.will = body::WillOut { { &*c.will }, c.will->topic, { c.will->payload } };
        if (c.password)
            b.password = wire::Binary { *c.password };
        return b;
    }
} // namespace detail

inline std::size_t connect_size(const ConnectFields& c) {
    if (!c.fits())
        return 0;
    return wire::packet_size(detail::connect_body(c));
}

inline std::size_t encode_connect(std::span<std::uint8_t> out, const ConnectFields& c) {
    if (!c.fits())
        return 0;
    return wire::encode_packet(out, 0x10, detail::connect_body(c));
}

// ---- CONNACK ---------------------------------------------------------------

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
    body::ConnackIn b;
    if (body.size() < 3 || !wire::decode(body, b) || (b.flags & 0xFEu) != 0)
        return std::nullopt;
    Connack c {};
    c.session_present = (b.flags & 0x01u) != 0;
    c.reason_code = b.reason_code;
    if (!detail::valid_connack_code(c.reason_code))
        return std::nullopt;
    if (c.session_present && c.reason_code != reason::success)
        return std::nullopt; // [MQTT-3.2.2-6]
    c.properties = b.properties.value;
    detail::take_properties(c.properties, c);
    return c;
}

// ---- DISCONNECT ------------------------------------------------------------

inline std::size_t encode_disconnect(std::span<std::uint8_t> out, std::uint8_t reason_code = reason::success,
    std::optional<std::uint32_t> session_expiry = std::nullopt) {
    const DisconnectProperties props { session_expiry };
    const bool short_form = reason_code == reason::success && !session_expiry;
    return wire::encode_packet(
        out, 0xE0, body::DisconnectOut { { !short_form, reason_code }, { session_expiry.has_value(), { &props } } });
}

inline constexpr std::size_t disconnect_max_size = 2 + 1 + 1 + 5; // reason, session expiry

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
    body::DisconnectIn b;
    if (!wire::decode(body, b))
        return std::nullopt;
    Disconnect d {};
    d.reason_code = b.reason_code.value_or(reason::success); // empty: normal disconnection
    if (!detail::valid_disconnect_code(d.reason_code))
        return std::nullopt;
    if (b.properties) {
        d.properties = b.properties->value;
        detail::take_properties(d.properties, d);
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
    body::AuthIn b;
    if (!wire::decode(body, b))
        return std::nullopt;
    Auth a {};
    a.reason_code = b.reason_code.value_or(reason::success);
    if (a.reason_code != reason::success && a.reason_code != reason::continue_authentication && a.reason_code != reason::reauthenticate)
        return std::nullopt;
    if (b.properties)
        a.properties = b.properties->value;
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
