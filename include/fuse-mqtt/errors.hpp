#ifndef FUSE_MQTT_ERRORS_HPP
#define FUSE_MQTT_ERRORS_HPP

#include <boost/system/error_code.hpp>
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
        }
        return "unknown error";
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

inline boost::system::error_code connack_error(std::uint8_t return_code) {
    if (return_code >= 1 && return_code <= 5)
        return make_error_code(static_cast<errc>(return_code));
    return make_error_code(errc::connack_refused_unknown);
}

} // namespace fusemqtt

template <>
struct boost::system::is_error_code_enum<fusemqtt::errc> : std::true_type { };

#endif
