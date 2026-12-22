#ifndef MQTT_SSL_SOCKET_HPP
#define MQTT_SSL_SOCKET_HPP

#include <boost/asio.hpp>
#include <boost/asio/ssl.hpp>
#include <boost/asio/ip/tcp.hpp>

#include <spdlog/spdlog.h>

namespace ssl = boost::asio::ssl;

class Socket {
    boost::asio::io_context& io_context;
    boost::asio::ip::tcp::resolver resolver;
public:
    boost::asio::ip::tcp::socket socket;

    Socket(boost::asio::io_context& io_context_) : 
        io_context{io_context_},
        resolver{io_context_},
        socket{io_context_} {

        (void)(io_context);
    }

    bool create() {
        socket =  boost::asio::ip::tcp::socket{io_context};
        return true;
    }
    
    template<typename Callable>
    void connect(const std::string host, const std::string port, Callable callback) {
        boost::asio::ip::tcp::resolver::query query(host, port);

        resolver.async_resolve(query, [=](const boost::system::error_code& err, boost::asio::ip::tcp::resolver::results_type results) {
            if (err) {
                callback(err, "resolver");
                return;
            } else {
                boost::asio::async_connect(socket.lowest_layer(), results, [=]( const boost::system::error_code& err1, const boost::asio::ip::tcp::endpoint&) {
                    if (err1) {
                        callback(err, "connect");
                        return;
                    } else {
                        callback({}, "");
                    }

                });

            }
        });
    }


};

class SSLSocket {
    boost::asio::io_context& io_context;
    boost::asio::ip::tcp::resolver resolver;

    ssl::context ctx;

public:
    ssl::stream<boost::asio::ip::tcp::socket> socket;

    SSLSocket(boost::asio::io_context& io_context_) : 
        io_context{io_context_},
        resolver{io_context_},
        ctx{ssl::context::sslv23},
        socket{io_context_, ctx} {

        (void)(io_context);
    }

    bool create() {
        socket =  ssl::stream<boost::asio::ip::tcp::socket>{io_context, ctx};
        return true;
    }

    template<typename Callable>
    void connect(const std::string host, const std::string port, Callable callback) {
        boost::asio::ip::tcp::resolver::query query(host, port);

        resolver.async_resolve(query, [=](const boost::system::error_code& err, boost::asio::ip::tcp::resolver::results_type results) {
            if (err) {
                callback(err, "resolver");
                return;
            } else {
                boost::asio::async_connect(socket.lowest_layer(), results, [=]( const boost::system::error_code& err1, const boost::asio::ip::tcp::endpoint&) {
                    if (err1) {
                        callback(err, "connect");
                        return;
                    } else {
                        boost::system::error_code err_ssl;
                        socket.set_verify_mode(ssl::verify_none, err_ssl);
                        if (err_ssl) {
                            callback(err, "ssl_set_verify_mode"); return;
                        }
                        socket.set_verify_callback(ssl::host_name_verification(host), err_ssl);
                        if (err_ssl) {
                            callback(err, "ssl_set_verify_callback"); return;
                        }
                        socket.handshake(ssl::stream_base::client, err_ssl);
                        if (err_ssl) {
                            callback(err, "ssl_handshake"); return;
                        }
                        callback({}, "");
                    }

                });

            }
        });
    }
};

#endif