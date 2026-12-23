#ifndef FUSE_MQTT_ERRORS_HPP
#define FUSE_MQTT_ERRORS_HPP

#include <boost/system/error_code.hpp>
#include <cstdint>
#include <string>

namespace fusemqtt {

enum class errc {
    connack_refused_protocol = 1,  // CONNACK return code 1
    connack_refused_identifier,    // 2
    connack_refused_server_unavailable, // 3
    connack_refused_credentials,   // 4
    connack_refused_not_authorized, // 5
    connack_refused_unknown,
    protocol_error,       // malformed or unexpected packet from the broker
    keepalive_timeout,    // nothing received for 1.5 x keep alive
    connect_timeout,      // no CONNACK within the connect timeout
    stopped,              // the client was stopped
    disconnected_by_broker, // MQTT 5: the broker sent DISCONNECT with reason code 0 (normal)
};

#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wnon-virtual-dtor"
class error_category_impl : public boost::system::error_category {
public:
    const char* name() const noexcept override { return "fuse-mqtt"; }
    std::string message(int ev) const override {
        switch (static_cast<errc>(ev)) {
        case errc::connack_refused_protocol: return "connection refused: unacceptable protocol version";
        case errc::connack_refused_identifier: return "connection refused: identifier rejected";
        case errc::connack_refused_server_unavailable: return "connection refused: server unavailable";
        case errc::connack_refused_credentials: return "connection refused: bad user name or password";
        case errc::connack_refused_not_authorized: return "connection refused: not authorized";
        case errc::connack_refused_unknown: return "connection refused: unknown return code";
        case errc::protocol_error: return "protocol error";
        case errc::keepalive_timeout: return "keep alive timeout";
        case errc::connect_timeout: return "connect timeout";
        case errc::stopped: return "client stopped";
        case errc::disconnected_by_broker: return "disconnected by the broker";
        }
        return "unknown error";
    }
};

// MQTT 5 reason codes from the broker (a refused CONNACK, or a DISCONNECT):
// the error's value is the reason code.
class reason_category_impl : public boost::system::error_category {
public:
    const char* name() const noexcept override { return "mqtt5-reason"; }
    std::string message(int ev) const override {
        switch (ev) {
        case 0x04: return "disconnect with will message";
        case 0x80: return "unspecified error";
        case 0x81: return "malformed packet";
        case 0x82: return "protocol error";
        case 0x83: return "implementation specific error";
        case 0x84: return "unsupported protocol version";
        case 0x85: return "client identifier not valid";
        case 0x86: return "bad user name or password";
        case 0x87: return "not authorized";
        case 0x88: return "server unavailable";
        case 0x89: return "server busy";
        case 0x8A: return "banned";
        case 0x8B: return "server shutting down";
        case 0x8C: return "bad authentication method";
        case 0x8D: return "keep alive timeout";
        case 0x8E: return "session taken over";
        case 0x8F: return "topic filter invalid";
        case 0x90: return "topic name invalid";
        case 0x93: return "receive maximum exceeded";
        case 0x94: return "topic alias invalid";
        case 0x95: return "packet too large";
        case 0x96: return "message rate too high";
        case 0x97: return "quota exceeded";
        case 0x98: return "administrative action";
        case 0x99: return "payload format invalid";
        case 0x9A: return "retain not supported";
        case 0x9B: return "QoS not supported";
        case 0x9C: return "use another server";
        case 0x9D: return "server moved";
        case 0x9E: return "shared subscriptions not supported";
        case 0x9F: return "connection rate exceeded";
        case 0xA0: return "maximum connect time";
        case 0xA1: return "subscription identifiers not supported";
        case 0xA2: return "wildcard subscriptions not supported";
        default: return "unknown reason code";
        }
    }
};
#pragma GCC diagnostic pop

inline const boost::system::error_category& error_category() {
    static const error_category_impl instance;
    return instance;
}

inline boost::system::error_code make_error_code(errc e) {
    return { static_cast<int>(e), error_category() };
}

inline const boost::system::error_category& reason_category() {
    static const reason_category_impl instance;
    return instance;
}

// An MQTT 5 reason code as an error. Reason code 0 (success, or a normal
// disconnection) is not an error value, so it maps to `success_as`.
inline boost::system::error_code reason_error(std::uint8_t reason_code, errc success_as) {
    if (reason_code == 0)
        return make_error_code(success_as);
    return { reason_code, reason_category() };
}

inline boost::system::error_code connack_error(std::uint8_t return_code) {
    if (return_code >= 1 && return_code <= 5)
        return make_error_code(static_cast<errc>(return_code));
    return make_error_code(errc::connack_refused_unknown);
}

} // namespace fusemqtt

template <>
struct boost::system::is_error_code_enum<fusemqtt::errc> : std::true_type { };

#endif
