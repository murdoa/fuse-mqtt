#ifndef MQTT_CLIENT_HPP
#define MQTT_CLIENT_HPP

#include <atomic>
#include <functional>
#include <memory>

#include <boost/asio.hpp>
#include <boost/asio/ip/tcp.hpp>

#include <fuse-mqtt/client/msg_queue.hpp>
#include <fuse-mqtt/packets/fusion-packets.hpp>
#include <fuse-mqtt/serialize/packet.hpp>

#include "socket-base.hpp"

#include <spdlog/spdlog.h>

namespace fusemqtt {

namespace Callbacks {
    using Connect = NamedType<std::function<void(void*, bool, std::string)>, struct CallbackConnect_>;
    using Disconnect = NamedType<std::function<void(void*)>, struct CallbackDisconnect_>;
}

// TODO: io_context priority?

template <SocketWrapper Socket>
class MQTTClient : public std::enable_shared_from_this<MQTTClient<Socket>> {
    boost::asio::io_context& io_context;
    boost::asio::io_context::strand strand;
    Socket socket;

    const std::string host;
    const std::string port;

    CONNECT connect_packet;

    boost::asio::deadline_timer timer_keepAlive_send;

    unsigned char write_buffer[1024];
    unsigned char read_buffer[8192];

public:
    const int keepAliveResponseTime = 2;
    boost::asio::deadline_timer timer_keepAlive_recv;

    std::atomic<bool> connection_state { false };
    std::atomic<uint16_t> packet_identifier { 1 };

    std::function<void(void*, bool, std::string)> callback_connect;
    std::function<void(void*)> callback_disconnect;

    std::atomic<unsigned int> writes_in_progress { 0 };
    unsigned int max_writes_in_progress = 1000;

    MsgQueue<PUBLISH_QOS_1> msg_queue_qos1;
    MsgQueue<PUBLISH_QOS_2> msg_queue_qos2;

    boost::asio::deadline_timer timer_QoS;
    unsigned int timer_QoS_wait_ms = 100;

    MQTTClient(boost::asio::io_context& io_context_, Socket&& socket_, const std::string host_, const std::string port_, const std::string client_id_, const bool clean_session_, const uint16_t keepAlive_, const std::optional<CONNECT::Will> will_,
        const std::optional<std::string> username_, const std::optional<std::string> password_)
        : io_context { io_context_ }
        , strand { io_context_ }
        , socket { std::move(socket_) }
        , host { host_ }
        , port { port_ }
        , connect_packet { client_id_, clean_session_, keepAlive_, will_, username_, password_ }
        , timer_keepAlive_send { io_context_ }
        , timer_keepAlive_recv { io_context_ }
        , timer_QoS { io_context_ } {
        (void)io_context;
        (void)socket;
    }

    ~MQTTClient() {
        if (connection_state.load())
            handle_disconnect();
    }

    void register_callback(const Callbacks::Connect callback) {
        callback_connect = callback.get();
    }
    void register_callback(const Callbacks::Disconnect callback) {
        callback_disconnect = callback.get();
    }

    void call_callback_connect(const bool success, const std::string msg) {
        if (callback_connect)
            callback_connect(reinterpret_cast<void*>(this), success, msg);
    }
    void call_callback_disconnect() {
        if (callback_disconnect)
            callback_disconnect(reinterpret_cast<void*>(this));
    }

    void start_connect() {
        socket.create();
        socket.connect(host, port, [me = this->shared_from_this()](const boost::system::error_code err, const SocketConnectStage stage) {
            if (!err) {
                me->handle_connect();
            } else {
                me->call_callback_connect(false, fmt::format("{}: {} {}", stage._to_string(), err.value(), err.what()));
            }
        });
    }

    void handle_disconnect() {
        connection_state.store(false);

        timer_QoS.cancel();
        timer_keepAlive_recv.cancel();
        timer_keepAlive_send.cancel();

        msg_queue_qos1.clear();
        msg_queue_qos2.clear();

        socket.close();
        call_callback_disconnect();
    }

    void handle_connect() {
        this->write_packet(connect_packet, [me = this->shared_from_this()](const bool success, const boost::system::error_code& err) {
            if (!success) {
                me->call_callback_connect(false, fmt::format("Failed to send CONNECT packet {} {}", err.value(), err.what()));
            } else {
                me->start_read_header();
            }
        });
    }

    void start_read_header() {
        boost::asio::async_read(socket, boost::asio::mutable_buffer { read_buffer, 2 },
            [me = this->shared_from_this()](const boost::system::error_code& err, std::size_t bytes_transferred) {
                me->handle_read_header(err, bytes_transferred);
            });
    }

    void handle_read_header(const boost::system::error_code& err, std::size_t bytes_transferred) {
        if (err) {
            spdlog::error("Error reading packet header: {} {}", err.value(), err.what());
            handle_disconnect();
        } else {
            auto read_data = std::span<unsigned char> { read_buffer, bytes_transferred };

            const auto header = serialize::read_create_consume<FixedHeader>(read_data);
            if (!header) {
                handle_disconnect();
                return;
            }

            const auto payload_len_var = serialize::read_create_consume<VariableByteInteger>(read_data);
            if (!payload_len_var) {
                handle_disconnect();
                return;
            }

            const auto packet_type = header->get_packet_type();
            if (!packet_type) {
                handle_disconnect();
                return;
            }

            // spdlog::info("Recv packet: {}", packet_type->_to_string());
            const auto payload_len = static_cast<std::size_t>(payload_len_var->value);

            boost::asio::async_read(socket, boost::asio::mutable_buffer { read_buffer, payload_len },
                [=, me = this->shared_from_this()](const boost::system::error_code& err_read, std::size_t bytes_read) {
                    if (!err_read) {
                        switch (packet_type.value()) {
                        case +PacketType::CONNACK:
                            me->template handle_read_packet<CONNACK>(header.value(), payload_len, bytes_read);
                            break;
                        case +PacketType::PINGRESP:
                            me->template handle_read_packet<PINGRESP>(header.value(), payload_len, bytes_read);
                            break;
                        case +PacketType::PUBACK:
                            me->template handle_read_packet<PUBACK>(header.value(), payload_len, bytes_read);
                            break;
                        case +PacketType::PUBREC:
                            me->template handle_read_packet<PUBREC>(header.value(), payload_len, bytes_read);
                            break;
                        case +PacketType::PUBREL:
                            me->template handle_read_packet<PUBREC>(header.value(), payload_len, bytes_read);
                            break;
                        case +PacketType::PUBCOMP:
                            me->template handle_read_packet<PUBCOMP>(header.value(), payload_len, bytes_read);
                            break;
                        default:
                            spdlog::error("Received packet handle not implemented: {}", packet_type->_to_string());
                            start_read_header();
                            break;
                        }
                    } else {
                        spdlog::error("Error reading packet.");
                        handle_disconnect();
                    }
                });
        }
    }

    bool handle_packet(const CONNACK& packet) {
        if (packet.return_code == +CONNACK_ReturnCode::Accepted) {
            connection_state.store(true);
            call_callback_connect(true, "");
            start_keep_alive_timer();
            start_qos_timer();
            return true;
        } else {
            call_callback_connect(false, fmt::format("Error connecting: {}", packet.return_code._to_string()));
            // TODO: AUTO RECONNECT FEATURE

            socket.close();
            connection_state.store(false);
            start_connect();

            return false;
        }
    }

    bool handle_packet(const PUBACK& packet) {
        msg_queue_qos1.erase_by_packet_id(packet.packetIdentifier);
        return true;
    }

    bool handle_packet(const PUBREC& packet) {
        if (auto msg_packet = msg_queue_qos2.get_by_packet_id(packet.packetIdentifier); msg_packet) {
            (void)msg_packet; // STATE PUBREC recvd
            msg_packet->pubrec_recv = true;
            msg_packet->pubrec_time = std::chrono::steady_clock::now();
            write_packet(PUBREL { packet.packetIdentifier }, [](const bool, const boost::system::error_code&) {});
        }
        return true;
    }

    bool handle_packet(const PUBCOMP& packet) {
        // spdlog::info("PUBCOMP: {}", packet.packetIdentifier);
        //  spdlog::info("Packet ID: {}", packet.packetIdentifier);
        msg_queue_qos2.erase_by_packet_id(packet.packetIdentifier);
        return true;
    }

    bool handle_packet(const PINGRESP& packet) {
        this->timer_keepAlive_recv.cancel();
        return true;
    }

    template <MQTTPacket T>
    void handle_read_packet(const FixedHeader header, std::size_t payload_len, std::size_t bytes_transferred) {
        auto read_data = std::span<unsigned char> { read_buffer, bytes_transferred };
        const auto packet = serialize::read_create_consume<T>(read_data);

        if (packet && handle_packet(packet.value())) {
            start_read_header();
        } else {
            handle_disconnect();
        }
    }

    template <MQTTPacket T, typename Callable>
    bool write_packet(T&& packet, Callable callback) {
        if (writes_in_progress.load() >= max_writes_in_progress)
            return false;

        writes_in_progress.fetch_add(1, std::memory_order_seq_cst);

        strand.post([=, me = this->shared_from_this(), packet_mv = std::move(packet)]() {
            // Reset keep alive timer
            if (connection_state.load())
                me->start_keep_alive_timer();

            auto buffer = std::span<unsigned char> { me->write_buffer };
            std::size_t bytes_written = serialize::write_packet(packet_mv, buffer);

            boost::asio::async_write(me->socket, boost::asio::const_buffer { me->write_buffer, bytes_written },
                [=](const boost::system::error_code& err, std::size_t bytes_transferred) {
                    me->writes_in_progress.fetch_sub(1, std::memory_order_seq_cst);
                    callback((!err) && bytes_written == bytes_transferred, err);
                });
        });
        return true;
    }

    template <MQTTPacket T, typename Callable>
    bool write_packet(const T& packet, Callable callback) {
        if (writes_in_progress.load() >= max_writes_in_progress)
            return false;

        writes_in_progress.fetch_add(1, std::memory_order_seq_cst);

        strand.post([=, me = this->shared_from_this(), &packet]() {
            // Reset keep alive timer
            if (connection_state.load())
                me->start_keep_alive_timer();

            auto buffer = std::span<unsigned char> { me->write_buffer };
            std::size_t bytes_written = serialize::write_packet(packet, buffer);

            boost::asio::async_write(socket, boost::asio::const_buffer { me->write_buffer, bytes_written },
                [=](const boost::system::error_code& err, std::size_t bytes_transferred) {
                    me->writes_in_progress.fetch_sub(1, std::memory_order_seq_cst);
                    callback((!err) && bytes_written == bytes_transferred, err);
                });
        });
        return true;
    }

    uint16_t increment_packet_id() {
        uint16_t max = std::numeric_limits<uint16_t>::max();
        if (packet_identifier.compare_exchange_strong(max, static_cast<uint16_t>(1))) {
            return 1;
        } else {
            return packet_identifier.fetch_add(1, std::memory_order_seq_cst);
        }
    }

    template <typename Callable>
    bool send_message(const std::string_view& topic, const std::string_view message, const QoS_t qos, Callable callback) {

        if (!connection_state.load())
            return false;

        if (qos == +QoS_t::QoS0) {
            write_packet(fusemqtt::PUBLISH_QOS_0 { topic, Payload::CreateOwning(message) }, [=](const bool success, const boost::system::error_code&) { callback(success); });
        } else if (qos == +QoS_t::QoS1) {
            const uint16_t packet_id = increment_packet_id();
            const auto& entry = msg_queue_qos1.push_back(fusemqtt::PUBLISH_QOS_1 { topic, Payload::CreateOwning(message), packet_id });
            write_packet(entry.packet, [=](const bool success, const boost::system::error_code&) {
                callback(success);
            });
        } else if (qos == +QoS_t::QoS2) {
            const uint16_t packet_id = increment_packet_id();
            const auto& entry = msg_queue_qos2.push_back(fusemqtt::PUBLISH_QOS_2 { topic, Payload::CreateOwning(message), packet_id });
            write_packet(entry.packet, [=](const bool success, const boost::system::error_code&) {
                callback(success);
            });
        }
        return true;
    }

    bool send_message(const std::string_view& topic, const std::string_view message, const QoS_t qos) {
        return send_message(topic, message, qos, [](bool) {});
    }
    template <typename Callable>

    bool send_message_non_owning(const std::string_view& topic, const std::string_view message, const QoS_t qos, Callable callback) {

        if (!connection_state.load())
            return false;

        if (qos == +QoS_t::QoS0) {
            write_packet(fusemqtt::PUBLISH_QOS_0 { topic, Payload::CreateNonOwning(message) }, [=](const bool success, const boost::system::error_code&) { callback(success); });
        } else if (qos == +QoS_t::QoS1) {
            const uint16_t packet_id = increment_packet_id();
            const auto& entry = msg_queue_qos1.push_back(fusemqtt::PUBLISH_QOS_1 { topic, Payload::CreateNonOwning(message), packet_id });
            write_packet(entry.packet, [=, me = this->shared_from_this()](const bool success, const boost::system::error_code&) {
                if (success)
                    me->msg_queue_qos1.mark_sent(packet_id);
                callback(success);
            });
        } else if (qos == +QoS_t::QoS2) {
            const uint16_t packet_id = increment_packet_id();
            const auto& entry = msg_queue_qos2.push_back(fusemqtt::PUBLISH_QOS_2 { topic, Payload::CreateNonOwning(message), packet_id });
            write_packet(entry.packet, [=](const bool success, const boost::system::error_code&) {
                callback(success);
            });
        }
        return true;
    }

    bool send_message_non_owning(const std::string_view& topic, const std::string_view message, const QoS_t qos) {
        return send_message_non_owning(topic, message, qos, [](bool) {});
    }

    void start_keep_alive_timer() {
        timer_keepAlive_send.cancel();
        timer_keepAlive_send.expires_from_now(boost::posix_time::seconds(connect_packet.keep_alive));
        timer_keepAlive_send.async_wait([me = this->shared_from_this()](const boost::system::error_code& err) {
            if (!err) {
                const auto pingreq = PINGREQ {};
                me->write_packet(pingreq, [](const bool, const boost::system::error_code&) {});

                me->timer_keepAlive_recv.expires_from_now(boost::posix_time::seconds(me->keepAliveResponseTime));
                me->timer_keepAlive_recv.async_wait([=](const boost::system::error_code& err_recv) {
                    if (!err_recv) {
                        me->timer_keepAlive_send.cancel();
                        me->timer_keepAlive_recv.cancel();

                        spdlog::error("Missed PINGRESP");
                        me->handle_disconnect();
                    }
                });

                me->start_keep_alive_timer();
            }
        });
    }

    void start_qos_timer() {
        timer_QoS.cancel();
        timer_QoS.expires_from_now(boost::posix_time::milliseconds(100));

        timer_QoS.async_wait([me = this->shared_from_this()](const boost::system::error_code& err) {
            if (!err) {

                me->msg_queue_qos1.remove_stale();
                me->msg_queue_qos2.remove_stale();

                if (auto entry = me->msg_queue_qos1.get_resend(); entry) {
                    entry->packet.DUP = true;
                    me->write_packet(entry->packet, [=](const bool success, const boost::system::error_code&) {});
                    entry->sent_time = std::chrono::steady_clock::now();
                    entry->sent_cnt += 1;
                }
                if (auto entry = me->msg_queue_qos2.get_resend(); entry) {
                    entry->packet.DUP = true;
                    me->write_packet(entry->packet, [=](const bool success, const boost::system::error_code&) {});
                    entry->sent_time = std::chrono::steady_clock::now();
                    entry->sent_cnt += 1;
                }
                if (auto entry = me->msg_queue_qos2.get_resend_pubrel(); entry) {
                    me->write_packet(PUBREL { entry->packet.packetIdentifier }, [=](const bool success, const boost::system::error_code&) {});
                    entry->pubrel_time = std::chrono::steady_clock::now();
                    entry->pubrel_cnt += 1;
                }

                if (const auto qos1_size = me->msg_queue_qos1.size(); qos1_size > 50) {
                    spdlog::error("MSG QoS1 QUEUE SIZE: {}", qos1_size);
                }
                if (const auto qos2_size = me->msg_queue_qos2.size(); qos2_size > 6) {
                    spdlog::error("MSG QoS2 QUEUE SIZE: {}", qos2_size);
                }
                // spdlog::info("QUEUE SIZE: {}", me->msg_queue_qos2.size());

                // me->msg_queue_qos1.iterate([](const auto& entry){
                // if (!entry.sent)
                // spdlog::info("ITERATE ID: {} sent: {}", entry.packet.packetIdentifier, entry.sent);
                //});

                me->start_qos_timer();
            }
        });
    }

    Socket& get_socket() {
        return socket;
    }
};

template <typename Socket>
[[nodiscard]] static std::shared_ptr<MQTTClient<Socket>> CreateClient(boost::asio::io_context& io_context_, Socket&& socket, const std::string host_, const std::string port_, const std::string client_id_, const bool clean_session_, const uint16_t keepAlive_, const std::optional<CONNECT::Will> will_,
    const std::optional<std::string> username_, const std::optional<std::string> password_) {
    return std::make_shared<MQTTClient<Socket>>(io_context_, std::move(socket), host_, port_, client_id_, clean_session_, keepAlive_, will_, username_, password_);
}

}
#endif