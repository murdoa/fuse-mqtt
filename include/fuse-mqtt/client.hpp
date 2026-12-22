#ifndef FUSEMQTT_CLIENT_HPP
#define FUSEMQTT_CLIENT_HPP

#include <algorithm>
#include <chrono>
#include <memory>

#include <boost/asio.hpp>

#include "client/buffer.hpp"
#include "client/messagepoolv2.hpp"

#include "packets/connect.hpp"
#include "socket/socket-base.hpp"

#include <fmt/format.h>

#include "serialize/packet.hpp"

namespace fusemqtt {

namespace system = boost::system;
namespace asio = boost::asio;

namespace krn = std::chrono;
using namespace std::literals;

struct ConnectionInfo {
    const std::string host;
    const std::string port;

    packets::CONNECT connectPacket;

    ConnectionInfo(const std::string host_, const std::string port_, const std::string client_id_, const bool clean_session_, const uint16_t keepAlive_, const std::optional<packets::CONNECT::Will> will_,
        const std::optional<std::string> username_, const std::optional<std::string> password_)
        : host { host_ }
        , port { port_ }
        , connectPacket { client_id_, clean_session_, keepAlive_, will_, username_, password_ } { }
};

struct Callback {
    void* client;
    void* user_data;
    // client, success, err_msg, user_data
    std::function<void(void*, const bool, const std::string_view, void*)> callback;

    Callback()
        : client { nullptr }
        , user_data { nullptr }
        , callback { nullptr } { }
    Callback(void* client_, void* user_data_, std::function<void(void*, const bool, const std::string_view, void*)> callback_)
        : client { client_ }
        , user_data { user_data_ }
        , callback { callback_ } { }

    void operator()(const bool success, const std::string_view err) {
        if (callback)
            callback(client, success, err, user_data);
    }
};

struct KeepAliveHandler {
    asio::steady_timer timer;
    const unsigned int keepAliveTime;

    KeepAliveHandler(asio::io_context& io_context_, unsigned int keepAliveTime_)
        : timer { io_context_ }
        , keepAliveTime { keepAliveTime_ } { }

    void register_(auto client) {
        timer.expires_after(std::chrono::seconds(keepAliveTime));

        timer.async_wait([=, this](const system::error_code& err) {
            if (err) {
                return;
            } else {
                client->write_packet(packets::PINGREQ {}, [=, this](const bool success, const system::error_code) {
                    if (success) {
                        this->register_(client);
                    }
                });
            }
        });
    }

    // call on write as keepalive timer should be reset
    void reset(auto client) {
        timer.cancel();
        register_(client);
    }

    void deregister() {
        timer.cancel();
    }
};

struct DisconnectHandler {

    asio::steady_timer timer;
    krn::duration<int> delay_time;
    krn::time_point<krn::steady_clock> timeLastAttempted;
    krn::time_point<krn::steady_clock> timeLastConnected;

    DisconnectHandler(asio::io_context& io_context_)
        : timer { io_context_ }
        , delay_time { 0s }
        , timeLastAttempted { krn::steady_clock::now() - 24h }
        , timeLastConnected { krn::steady_clock::now() - 24h } { }

    ~DisconnectHandler() {
        timer.cancel();
    }

    template <class Callable>
    void attempt_reconnect(Callable callable) {
        if (timeLastConnected > timeLastAttempted)
            delay_time = 0s;

        spdlog::info("Attempting reconnect delay time: {}s", delay_time.count());
        timer.expires_after(std::chrono::seconds(delay_time.count()));

        timer.async_wait([=, this](const system::error_code& err) {
            if (err) {
                // TODO:: think about error should just be on cancel
            } else {
                if (this->delay_time < 10s) {
                    this->delay_time += 1s;
                } else if (this->delay_time < 60s) {
                    this->delay_time += 5s;
                }
                this->timeLastAttempted = krn::steady_clock::now();
                callable();
            }
        });
    }

    void reset_connect_time() {
        timeLastConnected = krn::steady_clock::now();
    }
};

template <SocketWrapper Socket>
class Client : public std::enable_shared_from_this<Client<Socket>> {
public:
    asio::io_context& io_context;
    asio::io_context::strand strand;
    Socket& socket;

    Buffer bufferRead { 30720 };
    Buffer bufferWrite { 8388800 };

    ConnectionInfo connectionInfo;
    DisconnectHandler dcHandler;
    KeepAliveHandler keepAliveHandler;

    std::atomic<bool> isConnected { false };
    std::atomic<bool> isPlannedDC { false };

    std::atomic<unsigned int> writesInProgress { 0 };
    const unsigned int maxWritesInProgress = 1000; // TODO: quantify

    Callback callbackConnect;
    Callback callbackDisconnect;

    uint16_t packet_id = 1;

    TieredMessagePool pool { { 59, 10 }, { 4096, 10 } };

public:
    Client(asio::io_context& io_context_, Socket& socket_, const ConnectionInfo& connectionInfo_)
        : io_context { io_context_ }
        , strand { io_context_ }
        , socket { socket_ }
        , connectionInfo { connectionInfo_ }
        , dcHandler { io_context }
        , keepAliveHandler { io_context_, connectionInfo_.connectPacket.keep_alive }
        , isConnected { false } { }

    void handle_disconnect(const bool call_callback, const std::string reason) {
        const bool planned = isPlannedDC.load();
        isPlannedDC.store(false);

        keepAliveHandler.deregister();
        connectionInfo.connectPacket.flags.bits.clean_session = false;

        isConnected.store(false);
        socket.close();
        if (call_callback)
            callbackDisconnect(planned, reason);
        if (!planned)
            dcHandler.attempt_reconnect([&, this]() {
                this->try_connect();
            });
    }

    // callback client_ptr, success, err, user_data
    void register_connect_callback(std::function<void(void*, const bool, const std::string_view, void*)> callback, void* user_data) {
        callbackConnect = Callback(reinterpret_cast<void*>(this), user_data, callback);
    }
    // callback client_ptr, planned, reason, user_data
    void register_disconnect_callback(std::function<void(void*, const bool, const std::string_view, void*)> callback, void* user_data) {
        callbackDisconnect = Callback(reinterpret_cast<void*>(this), user_data, callback);
    }

    void disconnect() {
        isPlannedDC.store(true);
        // socket is not thread safe wrap close in strand
        asio::post(strand, [me = this->shared_from_this()]() {
            me->socket.close();
        });
    }

    // external facing API sets clean session
    void start_connect() {
        connectionInfo.connectPacket.flags.bits.clean_session = true;
        try_connect();
    }

    // attempt connection to broker
    void try_connect() {
        socket.create();
        socket.connect(connectionInfo.host, connectionInfo.port,
            [me = this->shared_from_this()](const system::error_code err, const SocketConnectStage stage) {
                if (!err) {
                    me->handle_connect();
                } else {
                    me->callbackConnect(false, fmt::format("{}: {} {}", stage._to_string(), err.value(), err.what()));
                    me->handle_disconnect(false, fmt::format("{}: {} {}", stage._to_string(), err.value(), err.what()));
                }
            });
    }

    // handle attempted conntection
    void handle_connect() {
        this->write_packet(connectionInfo.connectPacket, [me = this->shared_from_this()](const bool success, const system::error_code& err) {
            if (!success) {
                me->callbackConnect(false, fmt::format("Failed to send CONNECT packet {} {}", err.value(), err.what()));
                me->handle_disconnect(false, fmt::format("Failed to send CONNECT packet {} {}", err.value(), err.what()));
            } else {
                me->start_read_header();
            }
        });
    }

    // read any header sent to client
    void start_read_header() {
        asio::async_read(socket, bufferRead.get_buffer(2),
            [me = this->shared_from_this()](const system::error_code& err, std::size_t bytes_transferred) {
                if (err) {
                    me->handle_disconnect(true, fmt::format("Error reading packet header: {} {}", err.value(), err.what()));
                } else if (bytes_transferred < 2) {
                    me->handle_disconnect(true, "Attempting to read header less than 2 bytes recv'd.");
                } else {
                    me->handle_read_header(bytes_transferred);
                }
            });
    }

    // handle packet header
    void handle_read_header(std::size_t bytes_transferred) {
        auto read_data = bufferRead.get_span(2);

        const auto header = serialize::read_create_consume<FixedHeader>(read_data);
        if (!header) {
            handle_disconnect(true, "Failed to deserialize header");
            return;
        }

        const auto payload_len_var = serialize::read_create_consume<VariableByteInteger>(read_data);
        if (!payload_len_var) {
            handle_disconnect(true, "Failed to deserialize payload length");
            return;
        }

        const auto packet_type = header->get_packet_type();
        if (!packet_type) {
            handle_disconnect(true, "Error packet type unrecognised");
            return;
        }

        const auto payload_len = static_cast<std::size_t>(payload_len_var->value);

        boost::asio::async_read(socket, bufferRead.get_buffer(payload_len),
            [=, me = this->shared_from_this()](const system::error_code& err, const std::size_t bytes_read) {
                if (err) {
                    me->handle_disconnect(true, fmt::format("Error receiving payload body: {} {}", err.value(), err.what()));
                } else {
                    me->handle_payload_body(packet_type.value(), bytes_read);
                }
            });
    }

    void handle_payload_body(const PacketType type, const std::size_t bytes_read) {
        auto read_span = bufferRead.get_span(bytes_read);
        serialize::read_packet(type, read_span, *this);
        start_read_header();
    }

    void operator()(const packets::CONNACK& packet) {
        keepAliveHandler.register_(this);

        dcHandler.reset_connect_time();
        isConnected.store(true);
        callbackConnect(true, "");

        // TODO: write all non ACK'd packets
        // TODO: check session present ?
        if (connectionInfo.connectPacket.flags.bits.clean_session) {
            pool.clear();
        } else {

            pool.for_each([&](auto& unsent_msg) {
                // Set the DUP flag for resend
                // msg.buffer.get()[0] |= (1<<3);
                asio::post(strand, [=, me = this->shared_from_this(), packet_id = unsent_msg.packet_id]() {
                    me->pool.find(packet_id, [&](auto& msg) {
                        auto buffer_span = msg.payload.get_buffer_const(msg.payload_len);
                        boost::asio::async_write(me->socket, buffer_span, [=](const boost::system::error_code&, std::size_t) {});
                    });
                });
            });
        }
    }

    void operator()(const packets::PINGRESP& packet) {
    }

    void operator()(const packets::PUBACK& packet) {
        asio::post(strand, [=, me = this->shared_from_this(), id = packet.packet_id]() {
            auto removed = me->pool.remove(id);
            if (removed == 0)
                spdlog::error("Not removed {}", id);
        });
    }
    void operator()(const packets::PUBREC& packet) {
        spdlog::info("MQTT Client PUBREC recv'd");
    }
    void operator()(const packets::PUBREL& packet) {
        spdlog::info("MQTT Client PUBREL recv'd");
    }
    void operator()(const packets::PUBCOMP& packet) {
        spdlog::info("MQTT Client PUBCOMP recv'd");
    }

    void operator()(const std::string& err) {
        spdlog::error("MQTT Client: ", err);
        //: TODO handle error
    }

    template <MQTTPacket T, typename Callable>
    bool write_packet_no_check(T&& payload, Callable callback) {
        writesInProgress.fetch_add(1, std::memory_order_seq_cst);
        asio::post(strand, [me = this->shared_from_this(), packet = std::move(payload), callback = callback]() {
            me->keepAliveHandler.reset(me.get());

            auto write_span = me->bufferWrite.template get_full_span<unsigned char>();
            std::size_t bytes_written = serialize::write_packet(packet, write_span);

            auto buffer_span = me->bufferWrite.get_buffer_const(bytes_written);
            boost::asio::async_write(me->socket, buffer_span,
                [=](const boost::system::error_code& err, std::size_t bytes_transferred) {
                    me->writesInProgress.fetch_sub(1, std::memory_order_seq_cst);
                    callback((!err) && bytes_written == bytes_transferred, err);
                });
        });
        return true;
    }

    template <MQTTPacket T, typename Callable>
    bool write_packet(T&& payload, Callable callback) {
        const auto writesInProgressI = writesInProgress.load();
        if (writesInProgressI >= maxWritesInProgress) {
            spdlog::error("MQTT write queue overloaded: {}/{}", writesInProgressI, maxWritesInProgress);
            return false;
        }
        return write_packet_no_check(payload, callback);
    }

    template <typename Callback>
    bool send_message_no_check(const std::string_view topic, const std::string_view msg, Callback callback) {
        write_packet_no_check(packets::PUBLISH_QOS_0 { topic, fusemqtt::Payload::CreateNonOwning(msg) }, [=](const bool, const system::error_code& ec) {
            callback();
        });
        return true;
    }

    template <typename Callback>
    bool send_message(const std::string_view topic, const std::string_view msg, Callback callback) {
        if (topic.length() == 0)
            return false;

        write_packet(packets::PUBLISH_QOS_0 { topic, fusemqtt::Payload::CreateNonOwning(msg) }, [=](const bool, const system::error_code& ec) {
            callback();
        });
        return true;
    }

    bool send_message_qos1(const std::string_view topic, const std::string_view msg) {
        if (topic.length() == 0)
            return false;

        const auto writesInProgressI = writesInProgress.load();
        if (writesInProgressI >= maxWritesInProgress) {
            spdlog::error("MQTT write queue overloaded: {}/{}", writesInProgressI, maxWritesInProgress);
            return false;
        }

        writesInProgress.fetch_add(1, std::memory_order_seq_cst);
        asio::post(strand, [me = this->shared_from_this(), topic, packet = packets::PUBLISH_QOS_1 { topic, fusemqtt::Payload::CreateOwning(msg), 0 }]() mutable {
            packet.packet_id = me->packet_id++;
            if (me->packet_id == 0)
                me->packet_id = 1;

            const auto payload_size = topic.length() + packet.payload.size() + 50;

            const auto lambda_write_buffer = [&](auto& slot) {
                auto serialize_buf = slot.payload.get_full_span();
                const std::size_t bytes_written = serialize::write_packet(packet, serialize_buf);
                slot.payload_len = bytes_written;
                slot.packet_id = packet.packet_id;

                const auto payload_buf = slot.payload.get_buffer_const(bytes_written);
                boost::asio::async_write(me->socket, payload_buf,
                    [=](const boost::system::error_code& err, std::size_t bytes_transferred) {
                        if (err) {
                            spdlog::info("{} {}", err.what(), bytes_transferred);
                            return;
                        }
                        me->writesInProgress.fetch_sub(1, std::memory_order_seq_cst);
                    });
            };

            if (!me->pool.add_msg(payload_size, lambda_write_buffer))
                spdlog::error("Not sending packet too big");
        });

        return true;
    }
};

template <typename Socket>
[[nodiscard]] static std::shared_ptr<Client<Socket>> CreateClient(asio::io_context& io_context_, Socket& socket_, const ConnectionInfo& connectionInfo_) {
    return std::make_shared<Client<Socket>>(io_context_, socket_, connectionInfo_);
}

}

#endif