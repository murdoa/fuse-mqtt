#ifndef FUSE_MQTT_TESTS_PROXY_HPP
#define FUSE_MQTT_TESTS_PROXY_HPP

#include <atomic>
#include <chrono>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include <boost/asio.hpp>

// A TCP proxy between the client and the broker that degrades the link:
// it forwards at most `chunk` bytes at a time, waits `delay` before each
// chunk, and can black-hole traffic (stop forwarding without closing) or
// drop every connection.
class Proxy {
public:
    struct Options {
        std::size_t chunk = 1 << 16;
        std::chrono::milliseconds delay { 0 };
    };

    Proxy(unsigned short target_port, Options opts)
        : chunk_ { opts.chunk }
        , delay_ms_ { opts.delay.count() }
        , target_port_ { target_port }
        , acceptor_ { io_, { boost::asio::ip::make_address("127.0.0.1"), 0 } } {
        accept();
        thread_ = std::thread([this] { io_.run(); });
    }

    ~Proxy() {
        boost::asio::post(io_, [this] { close_all(); acceptor_.close(); });
        work_.reset();
        io_.stop();
        thread_.join();
    }

    std::string port_str() const { return std::to_string(acceptor_.local_endpoint().port()); }

    void set_blackhole(bool on) { blackhole_.store(on); }

    // Change link quality for data forwarded from now on.
    void set_link(std::size_t chunk, std::chrono::milliseconds delay) {
        chunk_.store(chunk);
        delay_ms_.store(delay.count());
    }

    void drop_connections() {
        boost::asio::post(io_, [this] { close_all(); });
    }

private:
    struct Pipe : std::enable_shared_from_this<Pipe> {
        boost::asio::ip::tcp::socket client;
        boost::asio::ip::tcp::socket server;
        explicit Pipe(boost::asio::io_context& io)
            : client { io }
            , server { io } { }
        void close() {
            boost::system::error_code ec;
            client.close(ec);
            server.close(ec);
        }
    };

    void accept() {
        acceptor_.async_accept([this](const boost::system::error_code& ec, boost::asio::ip::tcp::socket s) {
            if (ec)
                return;
            auto pipe = std::make_shared<Pipe>(io_);
            pipe->client = std::move(s);
            std::erase_if(pipes_, [](const std::weak_ptr<Pipe>& w) { return w.expired(); });
            pipes_.push_back(pipe);
            pipe->server.async_connect({ boost::asio::ip::make_address("127.0.0.1"), target_port_ },
                [this, pipe](const boost::system::error_code& ec2) {
                    if (ec2) {
                        pipe->close();
                        return;
                    }
                    pump(pipe, pipe->client, pipe->server);
                    pump(pipe, pipe->server, pipe->client);
                });
            accept();
        });
    }

    void pump(std::shared_ptr<Pipe> pipe, boost::asio::ip::tcp::socket& from, boost::asio::ip::tcp::socket& to) {
        auto buf = std::make_shared<std::vector<char>>(chunk_.load());
        from.async_read_some(boost::asio::buffer(*buf), [this, pipe, buf, &from, &to](const boost::system::error_code& ec, std::size_t n) {
            if (ec) {
                if (blackhole_.load()) {
                    // A black hole does not pass closes on either.
                    boost::system::error_code ignored;
                    from.close(ignored);
                    return;
                }
                pipe->close();
                return;
            }
            forward(pipe, buf, n, from, to);
        });
    }

    void forward(std::shared_ptr<Pipe> pipe, std::shared_ptr<std::vector<char>> buf, std::size_t n,
        boost::asio::ip::tcp::socket& from, boost::asio::ip::tcp::socket& to) {
        auto timer = std::make_shared<boost::asio::steady_timer>(io_);
        timer->expires_after(blackhole_.load() ? std::chrono::milliseconds { 50 } : std::chrono::milliseconds { delay_ms_.load() });
        timer->async_wait([this, pipe, buf, n, timer, &from, &to](const boost::system::error_code&) {
            if (!from.is_open())
                return;
            if (blackhole_.load()) {
                forward(pipe, buf, n, from, to); // hold the data until released
                return;
            }
            boost::asio::async_write(to, boost::asio::buffer(buf->data(), n),
                [this, pipe, &from, &to](const boost::system::error_code& ec, std::size_t) {
                    if (ec) {
                        pipe->close();
                        return;
                    }
                    pump(pipe, from, to);
                });
        });
    }

    void close_all() {
        for (auto& w : pipes_)
            if (auto p = w.lock())
                p->close();
        pipes_.clear();
    }

    std::atomic<std::size_t> chunk_;
    std::atomic<std::chrono::milliseconds::rep> delay_ms_;
    unsigned short target_port_;
    boost::asio::io_context io_;
    boost::asio::executor_work_guard<boost::asio::io_context::executor_type> work_ { io_.get_executor() };
    boost::asio::ip::tcp::acceptor acceptor_;
    std::vector<std::weak_ptr<Pipe>> pipes_;
    std::atomic<bool> blackhole_ { false };
    std::thread thread_;
};

#endif
