#ifndef FUSE_MQTT_TRANSPORT_HPP
#define FUSE_MQTT_TRANSPORT_HPP

// Byte-stream transports for the client: plain TCP and TLS.
//
// A transport provides:
//   executor_type get_executor();
//   void async_connect(std::string_view host, std::string_view port, Handler h); // h(error_code)
//   void close();
//   async_read_some / async_write_some (an Asio AsyncReadStream/AsyncWriteStream)
//
// Connecting resolves the host and may allocate; that only happens while
// (re)connecting. Reads and writes forward the caller's handler unchanged, so
// its associated allocator is honoured.
//
// TLS: OpenSSL itself allocates and frees a few small blocks for every TLS
// record it encrypts or decrypts (OpenSSL 3 record layer). They are
// short-lived and memory does not grow, but they are heap allocations, unless
// the optional openssl_pool (openssl_pool.hpp) is installed to recycle them.
// TlsTransport keeps them to a minimum: OpenSSL keeps its record buffers for
// the life of the connection, and a write batch is copied into one fixed
// staging buffer so it goes out as one record rather than one per message.

#include <algorithm>
#include <cstdint>
#include <cstring>
#include <memory>
#include <optional>
#include <string>
#include <string_view>

#include <boost/asio/any_io_executor.hpp>
#include <boost/asio/connect.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/ip/tcp.hpp>
#include <boost/asio/ssl.hpp>

namespace fusemqtt {

namespace detail {
    template <typename Socket, typename Handler>
    void resolve_and_connect(boost::asio::ip::tcp::resolver& resolver, Socket& socket, std::string_view host, std::string_view port, Handler&& handler) {
        resolver.async_resolve(std::string(host), std::string(port),
            [&socket, handler = std::forward<Handler>(handler)](const boost::system::error_code& ec, boost::asio::ip::tcp::resolver::results_type results) mutable {
                if (ec) {
                    handler(ec);
                    return;
                }
                boost::asio::async_connect(socket, results,
                    [&socket, handler = std::move(handler)](const boost::system::error_code& ec2, const boost::asio::ip::tcp::endpoint&) mutable {
                        if (!ec2) {
                            boost::system::error_code ignored;
                            socket.set_option(boost::asio::ip::tcp::no_delay(true), ignored);
                        }
                        handler(ec2);
                    });
            });
    }
}

class TcpTransport {
public:
    using executor_type = boost::asio::any_io_executor;

    explicit TcpTransport(boost::asio::io_context& io)
        : resolver_ { io }
        , socket_ { io } { }

    executor_type get_executor() { return socket_.get_executor(); }

    template <typename Handler>
    void async_connect(std::string_view host, std::string_view port, Handler&& handler) {
        close();
        detail::resolve_and_connect(resolver_, socket_, host, port, std::forward<Handler>(handler));
    }

    void close() {
        boost::system::error_code ignored;
        resolver_.cancel();
        if (socket_.is_open()) {
            socket_.shutdown(boost::asio::ip::tcp::socket::shutdown_both, ignored);
            socket_.close(ignored);
        }
    }

    template <typename MutableBufferSequence, typename ReadHandler>
    auto async_read_some(const MutableBufferSequence& buffers, ReadHandler&& handler) {
        return socket_.async_read_some(buffers, std::forward<ReadHandler>(handler));
    }

    template <typename ConstBufferSequence, typename WriteHandler>
    auto async_write_some(const ConstBufferSequence& buffers, WriteHandler&& handler) {
        return socket_.async_write_some(buffers, std::forward<WriteHandler>(handler));
    }

private:
    boost::asio::ip::tcp::resolver resolver_;
    boost::asio::ip::tcp::socket socket_;
};

// TLS over TCP. The caller owns and configures the ssl::context (trusted CAs,
// client certificates, verify mode). When `verify_host_name` is set the
// broker certificate must match the host name, and SNI is sent.
class TlsTransport {
public:
    using executor_type = boost::asio::any_io_executor;
    using stream_type = boost::asio::ssl::stream<boost::asio::ip::tcp::socket>;

    // Largest TLS record payload: a write batch up to this size becomes one record.
    static constexpr std::size_t staging_size = 16 * 1024;

    TlsTransport(boost::asio::io_context& io, boost::asio::ssl::context& ctx, bool verify_host_name = true)
        : io_ { io }
        , ctx_ { ctx }
        , resolver_ { io }
        , verify_host_name_ { verify_host_name }
        , staging_ { std::make_unique<std::uint8_t[]>(staging_size) } {
        new_stream();
    }

    executor_type get_executor() { return io_.get_executor(); }

    template <typename Handler>
    void async_connect(std::string_view host, std::string_view port, Handler&& handler) {
        close();
        // A TLS stream cannot be reused after a connection, so start afresh.
        new_stream();
        host_ = host;
        if (verify_host_name_) {
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wold-style-cast"
            SSL_set_tlsext_host_name(stream_->native_handle(), host_.c_str()); // OpenSSL macro
#pragma GCC diagnostic pop
            stream_->set_verify_callback(boost::asio::ssl::host_name_verification(host_));
        }
        detail::resolve_and_connect(resolver_, stream_->next_layer(), host, port,
            [this, handler = std::forward<Handler>(handler)](const boost::system::error_code& ec) mutable {
                if (ec) {
                    handler(ec);
                    return;
                }
                stream_->async_handshake(boost::asio::ssl::stream_base::client, std::move(handler));
            });
    }

    void close() {
        boost::system::error_code ignored;
        resolver_.cancel();
        auto& sock = stream_->next_layer();
        if (sock.is_open()) {
            sock.shutdown(boost::asio::ip::tcp::socket::shutdown_both, ignored);
            sock.close(ignored);
        }
    }

    template <typename MutableBufferSequence, typename ReadHandler>
    auto async_read_some(const MutableBufferSequence& buffers, ReadHandler&& handler) {
        return stream_->async_read_some(buffers, std::forward<ReadHandler>(handler));
    }

    // Asio's TLS stream encrypts only the first buffer of a sequence per call,
    // so gather the sequence into the staging buffer first. Bytes reported
    // written are a prefix of `buffers`, as for any write_some.
    template <typename ConstBufferSequence, typename WriteHandler>
    auto async_write_some(const ConstBufferSequence& buffers, WriteHandler&& handler) {
        std::size_t n = 0;
        for (auto it = boost::asio::buffer_sequence_begin(buffers); it != boost::asio::buffer_sequence_end(buffers) && n < staging_size; ++it) {
            const boost::asio::const_buffer b { *it };
            const std::size_t take = std::min(b.size(), staging_size - n);
            std::memcpy(staging_.get() + n, b.data(), take);
            n += take;
        }
        return stream_->async_write_some(boost::asio::buffer(staging_.get(), n), std::forward<WriteHandler>(handler));
    }

private:
    void new_stream() {
        stream_.emplace(io_, ctx_);
        // Asio asks OpenSSL to free its record buffers whenever idle, which
        // means a free and a fresh allocation for nearly every record.
        SSL_clear_mode(stream_->native_handle(), SSL_MODE_RELEASE_BUFFERS);
    }

    boost::asio::io_context& io_;
    boost::asio::ssl::context& ctx_;
    boost::asio::ip::tcp::resolver resolver_;
    std::optional<stream_type> stream_;
    std::string host_;
    bool verify_host_name_;
    std::unique_ptr<std::uint8_t[]> staging_;
};

} // namespace fusemqtt

#endif
