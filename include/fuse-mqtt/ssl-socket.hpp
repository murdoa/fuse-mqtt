#ifndef MQTT_SSL_SOCKET_HPP
#define MQTT_SSL_SOCKET_HPP

#include <boost/asio.hpp>
#include <boost/asio/ip/tcp.hpp>
#include <boost/asio/ssl.hpp>

#include "socket-base.hpp"


namespace fusemqtt {

namespace ssl = boost::asio::ssl;

class SSLSocket : public SocketWrapperBase {
    boost::asio::ip::tcp::resolver resolver;
    ssl::context ctx;
    ssl::stream<boost::asio::ip::tcp::socket> socket;
public:

    SSLSocket(boost::asio::io_context& io_context_)
        : SocketWrapperBase { io_context_ }
        , resolver { io_context_ }
        , ctx { ssl::context::sslv23 }
        , socket { io_context_, ctx } {

        (void)(io_context);
    }

    bool create() {
        close();
        socket = ssl::stream<boost::asio::ip::tcp::socket> { io_context, ctx };
        return true;
    }

    template <SocketConnectCallback Callable>
    void connect(const std::string host, const std::string port, Callable callback) {
        boost::asio::ip::tcp::resolver::query query(host, port);

        resolver.async_resolve(query, [=, this](const boost::system::error_code& err, boost::asio::ip::tcp::resolver::results_type results) {
            if (err) {
                callback(err, SocketConnectStage::Resolver);
                return;
            } else {
                boost::asio::async_connect(socket.lowest_layer(), results, [=, this](const boost::system::error_code& err1, const boost::asio::ip::tcp::endpoint&) {
                    if (err1) {
                        callback(err1, SocketConnectStage::Connect);
                        return;
                    } else {
                        boost::system::error_code err_ssl;
                        socket.set_verify_mode(ssl::verify_none, err_ssl);
                        if (err_ssl) {
                            callback(err_ssl, SocketConnectStage::SSL_SetVerifyMode);
                            return;
                        }
                        socket.set_verify_callback(ssl::host_name_verification(host), err_ssl);
                        if (err_ssl) {
                            callback(err_ssl, SocketConnectStage::SSL_SetVerifyCallback);
                            return;
                        }
                        socket.handshake(ssl::stream_base::client, err_ssl);
                        if (err_ssl) {
                            callback(err_ssl, SocketConnectStage::SSL_Handshake);
                            return;
                        }
                        callback({}, SocketConnectStage::Finished);
                    }
                });
            }
        });
    }

    void close() {
        if (socket.lowest_layer().is_open())
            socket.lowest_layer().close();
    }

    template <typename MutableBufferSequence, typename ReadHandler>
    auto async_read_some(const MutableBufferSequence& buffers, ReadHandler&& handler) {
        return socket.async_read_some(buffers, handler);
    }

    template <typename ConstBufferSequence, typename WriteHandler>
    auto async_write_some(const ConstBufferSequence& buffers, WriteHandler&& handler) {
        return socket.async_write_some(buffers, handler);
    }
};

}

#endif