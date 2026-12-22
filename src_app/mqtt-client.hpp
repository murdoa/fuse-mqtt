#ifndef MQTT_CLIENT_HPP
#define MQTT_CLIENT_HPP

#include <atomic>
#include <memory>

#include <boost/asio.hpp>
#include <boost/asio/ip/tcp.hpp>

#include <fuse-mqtt/packets/fusion-packets.hpp>
#include <fuse-mqtt/serialize-packet.hpp>

#include <spdlog/spdlog.h>

template <typename T>
concept SocketWrapper = requires(T x) {
    x.socket;
    x.create;
    x.connect;
};

using namespace fusemqtt;

template <SocketWrapper Socket>
class MQTTClient : public std::enable_shared_from_this<MQTTClient<Socket>> {

    boost::asio::io_context& io_context;
    boost::asio::io_context::strand strand;

    const std::string host;
    const std::string port;

    Socket socket;
    CONNECT connect_packet;

    boost::asio::deadline_timer timer_keepAlive_send;

    unsigned char write_buffer[1024];
    unsigned char read_buffer[8192];

public:
    const int keepAliveResponseTime = 2;
    boost::asio::deadline_timer timer_keepAlive_recv;

    std::atomic<bool> connection_state { false };
    std::atomic<uint16_t> packet_identifier { 1 };

    MQTTClient(boost::asio::io_context& io_context_, const std::string host_, const std::string port_, const std::string client_id_, const bool clean_session_, const uint16_t keepAlive_, const std::optional<CONNECT::Will> will_,
        const std::optional<std::string> username_, const std::optional<std::string> password_)
        : io_context { io_context_ }
        , strand { io_context_ }
        , host { host_ }
        , port { port_ }
        , socket { io_context_ }
        , connect_packet { client_id_, clean_session_, keepAlive_, will_, username_, password_ }
        , timer_keepAlive_send { io_context_, boost::posix_time::seconds(2) }
        , timer_keepAlive_recv { io_context_, boost::posix_time::seconds(2) } {
        (void)io_context;
        (void)socket;
    }

    [[nodiscard]] static std::shared_ptr<MQTTClient<Socket>> create(boost::asio::io_context& io_context_, const std::string host_, const std::string port_, const std::string client_id_, const bool clean_session_, const uint16_t keepAlive_, const std::optional<CONNECT::Will> will_,
        const std::optional<std::string> username_, const std::optional<std::string> password_) {
        return std::make_shared<MQTTClient<Socket>>(io_context_, host_, port_, client_id_, clean_session_, keepAlive_, will_, username_, password_);
    }

    void start_connect() {
        socket.connect(host, port, [me = this->shared_from_this()](const boost::system::error_code err, const std::string stage) {
            if (!err) {
                me->handle_connect();
            } else {
                spdlog::error("Error connecting: {} {} {}", stage, err.value(), err.what());
            }
        });
    }

    void handle_connect() {
        write_packet(connect_packet, [me = this->shared_from_this()](const bool success, const boost::system::error_code& err) {
            if (!success) {
                spdlog::error("Error sending connect packet: {} {}", err.value(), err.what());
            } else {
                me->start_read_header();
            }
        });
    }

    void start_read_header() {
        boost::asio::async_read(socket.socket, boost::asio::mutable_buffer { read_buffer, 2 },
            [me = this->shared_from_this()](const boost::system::error_code& err, std::size_t bytes_transferred) {
                me->handle_read_header(err, bytes_transferred);
            });
    }

    template <MQTTPacket T>
    bool handle_packet(const T& packet) {
        spdlog::info("Packet received: {}", PacketType::_from_index_nothrow(static_cast<uint8_t>(packet.packet_type))->_to_string());
    }

    template <>
    bool handle_packet(const CONNACK& packet) {
        if (packet.return_code == +CONNACK_ReturnCode::Accepted) {
            spdlog::info("MQTT successfully connected to broker");
            connection_state.store(true);
            start_keep_alive_timer();
            return true;
        } else {
            spdlog::error("MQTT error connecting to broker: {}", packet.return_code._to_string());
            // TODO: RETRY
            return false;
        }
    }

    template <MQTTPacket T>
    void handle_read_packet(const FixedHeader header, std::size_t payload_len, std::size_t bytes_transferred) {
        auto read_data = std::span<unsigned char> { read_buffer, bytes_transferred };
        const auto packet = serialize::read_create_consume<T>(read_data);

        if (packet) {
            if (handle_packet(packet.value())) {
                start_read_header();
            }
        }
    }

    void handle_read_header(const boost::system::error_code& err, std::size_t bytes_transferred) {
        if (err) {
            spdlog::error("Error reading packet header: {} {}", err.value(), err.what());
        } else {
            auto read_data = std::span<unsigned char> { read_buffer, bytes_transferred };

            const auto header = serialize::read_create_consume<FixedHeader>(read_data);
            const auto payload_len_var = serialize::read_create_consume<VariableByteInteger>(read_data);
            const auto packet_type = header->get_packet_type();

            spdlog::error("Packet received {}", packet_type->_to_string());


            if (header && payload_len_var && packet_type) {
                const auto payload_len = static_cast<std::size_t>(payload_len_var->value);

                boost::asio::async_read(socket.socket, boost::asio::mutable_buffer { read_buffer, payload_len }, [=, me = this->shared_from_this()](const boost::system::error_code& err, std::size_t bytes_transferred) {
                    if (!err) {
                        switch (packet_type.value()) {
                        case +PacketType::CONNACK:
                            me->template handle_read_packet<CONNACK>(header.value(), payload_len, bytes_transferred);
                            break;
                        case +PacketType::PINGRESP:
                            me->timer_keepAlive_recv.cancel(); break;
                        default:
                            spdlog::error("Received packet handle not implemented: {}", packet_type->_to_string());
                            break;
                        }

                        start_read_header();
                    } else {
                        spdlog::error("Error reading packet.");
                    }
                });
            }
        }
    }

    template <MQTTPacket T, typename Callable>
    void write_packet(const T& packet, Callable callback) {
        auto buffer = std::span<unsigned char> { write_buffer };
        std::size_t bytes_written = serialize::write_packet(packet, buffer);

        strand.post([=]() {
            boost::asio::async_write(socket.socket, boost::asio::const_buffer { write_buffer, bytes_written },
                [=](const boost::system::error_code& err, std::size_t bytes_transferred) {
                    callback((!err) && bytes_written == bytes_transferred, err);
                });
        });
    }

    uint16_t increment_packet_id() {
        uint16_t max = std::numeric_limits<uint16_t>::max();
        if(packet_identifier.compare_exchange_strong(max, static_cast<uint16_t>(1))) {
            return 1;
        } else {
           return packet_identifier.fetch_add(1, std::memory_order::seq_cst);
        }
    }

    template <typename Callable>
    void send_message(const std::string_view& topic, const std::string_view message, const QoS_t qos, Callable callback) {
        if (qos == +QoS_t::QoS0) {
            const auto publish = fusemqtt::PUBLISH_QOS_0 { topic, message };
            write_packet(publish, [=](const bool success, const boost::system::error_code&) { callback(success); });
        } else if (qos == +QoS_t::QoS1) {
            const uint16_t packet_id = increment_packet_id();
            const auto publish = fusemqtt::PUBLISH_QOS_1 { topic, message, packet_id };
            write_packet(publish, [=](const bool success, const boost::system::error_code&) { callback(success); });
        } else if (qos == +QoS_t::QoS2) {
            const uint16_t packet_id = increment_packet_id();
            const auto publish = fusemqtt::PUBLISH_QOS_2 { topic, message, packet_id };
            write_packet(publish, [=](const bool success, const boost::system::error_code&) { callback(success); });
        }
    }

    void send_message(const std::string_view& topic, const std::string_view message, const QoS_t qos) {
        send_message(topic, message, qos, [](bool) {});
    }

    void start_keep_alive_timer() {
        timer_keepAlive_send.expires_from_now(boost::posix_time::seconds(connect_packet.keep_alive));
        timer_keepAlive_send.async_wait([me = this->shared_from_this()](const boost::system::error_code& err) {
            if (!err) {
                const auto pingreq = PINGREQ {};
                me->write_packet(pingreq, [](const bool, const boost::system::error_code&) {});

                me->timer_keepAlive_recv.expires_from_now(boost::posix_time::seconds(me->keepAliveResponseTime));
                me->timer_keepAlive_recv.async_wait([](const boost::system::error_code& err){
                    // TODO: handle missed pingresp
                    if (!err) {
                        spdlog::error("MQTT Missed PINGRESP");
                    }
                });

                me->start_keep_alive_timer();
            } else {
                // TODO: think about timer error
                spdlog::error("MQTT Timer error");
            }
        });
    }
};

#endif