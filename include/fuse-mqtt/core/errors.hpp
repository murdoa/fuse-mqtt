#ifndef FUSE_MQTT_CORE_ERRORS_HPP
#define FUSE_MQTT_CORE_ERRORS_HPP

// Why a connection ended, without any platform error type. The Asio client
// turns these into boost::system::error_code (errors.hpp).

#include <cstdint>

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
    transport,            // the platform's connection failed (its own error says why)
};

namespace core {

    // The end of a connection: `code`, or, when `reason` is non-zero, the
    // MQTT 5 reason code the broker sent (a refused CONNACK, a DISCONNECT)
    // or the one we detected (e.g. 0x94 topic alias invalid).
    struct Error {
        errc code = errc::protocol_error;
        std::uint8_t reason = 0;

        friend bool operator==(const Error&, const Error&) = default;
    };

    // A 3.1.1 CONNACK refusal.
    constexpr Error connack_error(std::uint8_t return_code) {
        if (return_code >= 1 && return_code <= 5)
            return { static_cast<errc>(return_code), 0 };
        return { errc::connack_refused_unknown, 0 };
    }

    // An MQTT 5 reason code; 0 (success, normal disconnection) is `success_as`.
    constexpr Error reason_error(std::uint8_t reason_code, errc success_as) {
        return { success_as, reason_code };
    }

} // namespace core
} // namespace fusemqtt

#endif
