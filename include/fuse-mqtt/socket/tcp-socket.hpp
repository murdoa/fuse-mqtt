#ifndef FUSE_MQTT_TCP_SOCKET
#define FUSE_MQTT_TCP_SOCKET

#include <boost/asio.hpp>
#include <boost/asio/ip/tcp.hpp>
#include <boost/asio/ssl.hpp>

#include "socket-base.hpp"


namespace fusemqtt {

namespace ssl = boost::asio::ssl;

class TCPSocket : public SocketWrapperBase {
    boost::asio::ip::tcp::resolver resolver;
    boost::asio::ip::tcp::socket socket;
    boost::system::error_code ec;
public:

    TCPSocket(boost::asio::io_context& io_context_)
        : SocketWrapperBase { io_context_ }
        , resolver { io_context_ }
        , socket { io_context_ } {

        (void)(io_context);
    }

    bool create() {
        socket = boost::asio::ip::tcp::socket { io_context };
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
                boost::asio::async_connect(socket.lowest_layer(), results, [=](const boost::system::error_code& err1, const boost::asio::ip::tcp::endpoint&) {
                    if (err1) {
                        callback(err, SocketConnectStage::Connect);
                        return;
                    } else {
                        callback({}, SocketConnectStage::Finished);
                    }
                });
            }
        });
    }

    void close() {
        if (socket.is_open())
            socket.close(ec);
        socket = boost::asio::ip::tcp::socket { io_context };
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