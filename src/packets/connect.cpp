#include <fuse-mqtt/packets/connect.hpp>

namespace fusemqtt {

CONNECT::CONNECT(const std::string client_id_, const bool clean_session_, const uint16_t keepAlive_, const std::optional<Will> will_,
    const std::optional<std::string> username_, const std::optional<std::string> password_)
    : keep_alive { keepAlive_ }
    , client_id { client_id_ }
    , will { will_ }
    , username { username_ }
    , password { password_ } {

    flags.value = 0;
    flags.bits.clean_session = clean_session_;

    if (will_) {
        flags.bits.will_flag = true;
        flags.bits.will_qos = will_->QOS & 0x3;
        flags.bits.will_retain = will_->retain;
    } else {
        flags.bits.will_flag = false;
        flags.bits.will_qos = 0;
        flags.bits.will_retain = 0;
    }

    flags.bits.username = username_.has_value();
    flags.bits.password = password.has_value();
}
}