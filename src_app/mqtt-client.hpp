#ifndef MQTT_CLIENT_HPP
#define MQTT_CLIENT_HPP

#include <memory>

#include <boost/asio.hpp>
#include <boost/asio/ip/tcp.hpp>

#include <fuse-mqtt/packets/fusion-packets.hpp>
#include <fuse-mqtt/serialize-packet.hpp>
#include <fuse-mqtt/packets/connect.hpp>

#include <spdlog/spdlog.h>

template <typename T>
concept SocketWrapper = requires(T x) {
    x.socket;
    x.create;
    x.connect;
};

using namespace fusemqtt;

template <SocketWrapper Socket>
class MQTTClient : std::enable_shared_from_this<MQTTClient<Socket>>  {

    boost::asio::io_context& io_context;

    const std::string host;
    const std::string port;

    Socket socket;

    CONNECT connect_packet;
    unsigned char write_buffer[1024];

public:
    MQTTClient(boost::asio::io_context& io_context_, const std::string host_, const std::string port_, const std::string client_id_, const bool clean_session_, const uint16_t keepAlive_, const std::optional<CONNECT::Will> will_,
        const std::optional<std::string> username_, const std::optional<std::string> password_)
        : io_context { io_context_ }
        , host { host_ }
        , port { port_ }
        , socket { io_context_ }
        , connect_packet { client_id_, clean_session_, keepAlive_, will_, username_, password_ } {
        (void)io_context;
        (void)socket;
    }

    [[nodiscard]] static std::shared_ptr<MQTTClient<Socket>> create(boost::asio::io_context& io_context_, const std::string host_, const std::string port_, const std::string client_id_, const bool clean_session_, const uint16_t keepAlive_, const std::optional<CONNECT::Will> will_,
        const std::optional<std::string> username_, const std::optional<std::string> password_) {
        return std::make_shared<MQTTClient<Socket>>(io_context_, host_, port_, client_id_, clean_session_, keepAlive_, will_, username_, password_);
    }

    void start_connect() {
        socket.connect(host, port, [&](const boost::system::error_code err, const std::string stage){
            if(!err) {
                auto buffer = std::span<unsigned char>{write_buffer};
                std::size_t bytes_written = serialize::write_packet(connect_packet, buffer);
                socket.socket.write_some(boost::asio::const_buffer{write_buffer, bytes_written});
            } else {
                spdlog::error("Error connecting: {} {} {}", stage, err.value(), err.what());
            }
        });
    }
};

#endif