#ifndef FUSE_MQTT_TESTS_SCRIPT_BROKER_HPP
#define FUSE_MQTT_TESTS_SCRIPT_BROKER_HPP

// A broker that does what the test says: it accepts connections on
// 127.0.0.1, parses the packets the client sends, records them, and answers
// each with the bytes returned by the test's `respond` function. Used for
// behaviour a real broker will not produce on demand (refused subscriptions,
// AUTH, protocol violations, limits). One connection at a time; a new one
// replaces the old.

#include <condition_variable>
#include <cstdint>
#include <functional>
#include <mutex>
#include <span>
#include <string>
#include <thread>
#include <vector>

#include <boost/asio/ip/tcp.hpp>
#include <boost/asio/read.hpp>
#include <boost/asio/write.hpp>

#include <fuse-mqtt/core/codec.hpp>

class ScriptBroker {
public:
    using Bytes = std::vector<std::uint8_t>;
    struct Packet {
        fusemqtt::codec::PacketType type;
        std::uint8_t flags;
        Bytes body;
    };
    // The reply to a packet: bytes to send (possibly several packets, or
    // none). Return `close` to drop the connection instead.
    struct Reply {
        Bytes bytes;
        bool close = false;
    };
    using Respond = std::function<Reply(const Packet&)>;

    explicit ScriptBroker(Respond respond)
        : respond_ { std::move(respond) }
        , acceptor_ { io_, { boost::asio::ip::make_address("127.0.0.1"), 0 } } {
        thread_ = std::thread([this] { run(); });
    }

    ~ScriptBroker() {
        {
            std::lock_guard l { mutex_ };
            stopping_ = true;
        }
        close_socket(); // wakes a read in progress
        // A blocking accept() is not woken by closing the acceptor from another
        // thread; a connection wakes it, and run() then sees stopping_.
        {
            boost::asio::io_context io;
            boost::asio::ip::tcp::socket poke { io };
            boost::system::error_code ec;
            poke.connect(acceptor_.local_endpoint(), ec);
        }
        thread_.join();
        boost::system::error_code ec;
        acceptor_.close(ec);
    }

    std::string port_str() const { return std::to_string(acceptor_.local_endpoint().port()); }

    // Send bytes on the current connection, unprompted.
    void send(const Bytes& b) {
        std::lock_guard l { write_mutex_ };
        boost::system::error_code ec;
        if (socket_)
            boost::asio::write(*socket_, boost::asio::buffer(b), ec);
    }

    std::vector<Packet> received() const {
        std::lock_guard l { mutex_ };
        return received_;
    }

    std::size_t connections() const {
        std::lock_guard l { mutex_ };
        return connections_;
    }

    // Helpers for building replies.
    static Bytes packet(std::uint8_t first_byte, const Bytes& body) {
        Bytes out { first_byte };
        std::uint32_t n = static_cast<std::uint32_t>(body.size());
        do {
            std::uint8_t b = static_cast<std::uint8_t>(n % 128);
            n /= 128;
            if (n)
                b = static_cast<std::uint8_t>(b | 0x80);
            out.push_back(b);
        } while (n);
        out.insert(out.end(), body.begin(), body.end());
        return out;
    }
    static Bytes cat(std::initializer_list<Bytes> parts) {
        Bytes out;
        for (const auto& p : parts)
            out.insert(out.end(), p.begin(), p.end());
        return out;
    }
    // The packet id at the start of a SUBSCRIBE, UNSUBSCRIBE or PUBLISH body
    // (after the topic, for PUBLISH).
    static std::uint16_t id_at(const Bytes& body, std::size_t pos) {
        return static_cast<std::uint16_t>((body[pos] << 8) | body[pos + 1]);
    }

private:
    void run() {
        for (;;) {
            auto s = std::make_shared<boost::asio::ip::tcp::socket>(io_);
            boost::system::error_code ec;
            acceptor_.accept(*s, ec);
            if (ec)
                return;
            {
                std::lock_guard l { mutex_ };
                if (stopping_)
                    return;
                ++connections_;
            }
            {
                std::lock_guard l { write_mutex_ };
                socket_ = s;
            }
            serve(*s);
            close_socket();
        }
    }

    void serve(boost::asio::ip::tcp::socket& s) {
        for (;;) {
            Packet p {};
            std::uint8_t first = 0;
            boost::system::error_code ec;
            boost::asio::read(s, boost::asio::buffer(&first, 1), ec);
            if (ec)
                return;
            std::uint32_t len = 0, mult = 1;
            for (int i = 0; i < 4; ++i) {
                std::uint8_t b = 0;
                boost::asio::read(s, boost::asio::buffer(&b, 1), ec);
                if (ec)
                    return;
                len += (b & 0x7Fu) * mult;
                mult *= 128;
                if ((b & 0x80u) == 0)
                    break;
            }
            p.type = static_cast<fusemqtt::codec::PacketType>(first >> 4);
            p.flags = static_cast<std::uint8_t>(first & 0x0F);
            p.body.resize(len);
            if (len)
                boost::asio::read(s, boost::asio::buffer(p.body), ec);
            if (ec)
                return;
            {
                std::lock_guard l { mutex_ };
                received_.push_back(p);
            }
            const Reply r = respond_(p);
            if (!r.bytes.empty())
                send(r.bytes);
            if (r.close)
                return;
        }
    }

    void close_socket() {
        std::lock_guard l { write_mutex_ };
        if (socket_) {
            boost::system::error_code ec;
            socket_->shutdown(boost::asio::ip::tcp::socket::shutdown_both, ec);
            socket_->close(ec);
            socket_.reset();
        }
    }

    Respond respond_;
    boost::asio::io_context io_;
    boost::asio::ip::tcp::acceptor acceptor_;
    std::thread thread_;
    std::mutex write_mutex_;
    std::shared_ptr<boost::asio::ip::tcp::socket> socket_;
    mutable std::mutex mutex_;
    std::vector<Packet> received_;
    std::size_t connections_ = 0;
    bool stopping_ = false;
};

#endif
