#ifndef FUSE_MQTT_SOCKETS_HPP
#define FUSE_MQTT_SOCKETS_HPP

// fuse-mqtt without Asio: core::Session over POSIX sockets, on one thread,
// with poll(). For programs that have their own loop, small Linux systems
// that do not want Boost.Asio, and as the reference for porting the core to
// another platform (the loop below is the whole port).
//
//   struct App : fusemqtt::core::SessionEvents { ... };     // results
//   App app;
//   fusemqtt::SocketClient::Options o;
//   o.host = "broker"; o.session.client_id = "dev-1";
//   fusemqtt::SocketClient client { o, app };
//   client.session().subscribe("cmd/#", 1);
//   client.start();
//   for (;;) {
//       client.run_for(std::chrono::milliseconds { 100 });
//       client.session().publish("t", payload, 1, false, client.now());
//   }
//
// Memory: one block of Session::memory_needed() bytes, allocated in the
// constructor (or provided by the caller). Connecting resolves the host
// name, which allocates briefly; once connected nothing is allocated.
// Single-threaded: call everything from the thread that runs run_for().

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <new>
#include <span>
#include <stdexcept>
#include <string>

#include <cerrno>
#include <fcntl.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <sys/uio.h>
#include <unistd.h>

#include "core/session.hpp"

namespace fusemqtt {

class SocketClient {
public:
    using Session = core::Session<core::NullLock>;

    struct Options {
        std::string host = "localhost";
        std::string port = "1883";
        core::SessionOptions session; // its strings are views: keep them alive
    };

    // With a block of memory of its own.
    SocketClient(const Options& o, core::SessionEvents& events)
        : SocketClient { o, events, nullptr } { }

    // In the caller's block: Session::memory_needed(o.session) bytes, aligned
    // to core::max_align.
    SocketClient(const Options& o, core::SessionEvents& events, std::span<std::byte> memory)
        : SocketClient { o, events, &memory } { }

    ~SocketClient() {
        close_socket();
        free_addresses();
    }

    SocketClient(const SocketClient&) = delete;
    SocketClient& operator=(const SocketClient&) = delete;

    Session& session() { return session_; }
    const Session& session() const { return session_; }

    // Milliseconds on the clock the session runs on.
    static std::int64_t now() {
        return std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now().time_since_epoch()).count() + 1;
    }

    void start() { session_.start(now()); }

    // Send DISCONNECT if connected, then close; run_for() until stopped().
    void stop() { session_.stop(now()); }

    bool connected() const { return session_.connected(); }
    bool stopped() const { return session_.stopped(); }

    // The socket (-1 if none), for a caller polling it in its own loop
    // (then call run_for(0) when it is ready, or at session().next_deadline()).
    int fd() const { return fd_; }

    // Drive the session for up to `timeout`: connect, read, write and keep
    // time, waiting in poll() when there is nothing to do.
    void run_for(std::chrono::milliseconds timeout) {
        const std::int64_t end = now() + timeout.count();
        for (;;) {
            step();
            const std::int64_t t = now();
            if (t >= end || session_.stopped())
                return;
            wait(end - t);
        }
    }

private:
    SocketClient(const Options& o, core::SessionEvents& events, std::span<std::byte>* memory)
        : host_ { o.host }
        , port_ { o.port }
        , block_ { memory ? nullptr : allocate(o.session) }
        , session_ { o.session, memory ? *memory : std::span<std::byte> { block_.get(), Session::memory_needed(o.session) }, events, lock_ } {
        if (session_.error() != core::ConfigError::None)
            throw std::invalid_argument(core::message(session_.error()));
    }

    struct Free {
        void operator()(std::byte* p) const { ::operator delete(p, std::align_val_t { core::max_align }); }
    };

    static std::unique_ptr<std::byte, Free> allocate(const core::SessionOptions& s) {
        const std::size_t n = Session::memory_needed(s);
        if (n == 0)
            throw std::invalid_argument(core::message(Session::check(s)));
        return std::unique_ptr<std::byte, Free> { static_cast<std::byte*>(::operator new(n, std::align_val_t { core::max_align })) };
    }

    // Everything that can be done now, without waiting.
    void step() {
        std::int64_t t = now();
        if (session_.epoch() != epoch_) { // the session ended the connection
            epoch_ = session_.epoch();
            close_socket();
            free_addresses();
        }
        if (session_.take_connect_request())
            begin_connect(t);
        if (connecting_)
            check_connect(t);
        if (fd_ >= 0 && !connecting_)
            service(t);
        t = now();
        session_.tick(t);
        if (session_.epoch() == epoch_ && fd_ >= 0 && !connecting_)
            service(t); // a PINGREQ the tick asked for
    }

    // Move bytes until neither direction makes progress.
    void service(std::int64_t t) {
        for (bool progress = true; progress && session_.epoch() == epoch_;) {
            progress = false;
            if (session_.wants_read()) {
                const auto space = session_.read_space();
                const ssize_t n = ::recv(fd_, space.data(), space.size(), MSG_DONTWAIT);
                if (n == 0 || (n < 0 && errno != EAGAIN && errno != EWOULDBLOCK && errno != EINTR)) {
                    session_.transport_closed(t);
                    return;
                }
                if (n > 0) {
                    session_.received(static_cast<std::size_t>(n), t);
                    progress = true;
                }
            }
            if (session_.epoch() != epoch_)
                return;
            const auto bufs = session_.write_buffers(t);
            if (!bufs.empty()) {
                iovec iov[max_iov];
                const std::size_t k = bufs.size() < max_iov ? bufs.size() : max_iov;
                for (std::size_t i = 0; i < k; ++i)
                    iov[i] = iovec { const_cast<std::uint8_t*>(bufs[i].data), bufs[i].size };
                msghdr msg {};
                msg.msg_iov = iov;
                msg.msg_iovlen = k;
                const ssize_t n = ::sendmsg(fd_, &msg, MSG_DONTWAIT | MSG_NOSIGNAL);
                if (n < 0 && errno != EAGAIN && errno != EWOULDBLOCK && errno != EINTR) {
                    session_.transport_closed(t);
                    return;
                }
                if (n > 0) {
                    session_.wrote(static_cast<std::size_t>(n), t);
                    progress = true;
                } else {
                    want_write_ = true;
                }
            }
        }
    }

    // Sleep in poll() until the socket is ready, the session has a
    // deadline, or `limit` ms pass.
    void wait(std::int64_t limit) {
        std::int64_t ms = limit < 100 ? limit : 100;
        const std::int64_t deadline = session_.next_deadline();
        if (deadline != 0) {
            const std::int64_t d = deadline - now();
            ms = d < ms ? (d > 0 ? d : 0) : ms;
        }
        if (fd_ < 0) {
            ::poll(nullptr, 0, static_cast<int>(ms));
            return;
        }
        pollfd p { fd_, 0, 0 };
        if (connecting_ || want_write_)
            p.events |= POLLOUT;
        if (!connecting_ && session_.wants_read())
            p.events |= POLLIN;
        want_write_ = false;
        ::poll(&p, 1, static_cast<int>(ms));
    }

    // ---- connecting ---------------------------------------------------------

    void begin_connect(std::int64_t t) {
        close_socket();
        free_addresses();
        addrinfo hints {};
        hints.ai_family = AF_UNSPEC;
        hints.ai_socktype = SOCK_STREAM;
        if (::getaddrinfo(host_.c_str(), port_.c_str(), &hints, &addresses_) != 0) {
            addresses_ = nullptr;
            session_.transport_closed(t);
            return;
        }
        next_ = addresses_;
        try_next_address(t);
    }

    // Start a non-blocking connect to the next address; when none is left,
    // the connection failed.
    void try_next_address(std::int64_t t) {
        close_socket();
        while (next_) {
            fd_ = ::socket(next_->ai_family, next_->ai_socktype | SOCK_NONBLOCK | SOCK_CLOEXEC, next_->ai_protocol);
            if (fd_ < 0) {
                next_ = next_->ai_next;
                continue;
            }
            const int one = 1;
            ::setsockopt(fd_, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
            const int r = ::connect(fd_, next_->ai_addr, next_->ai_addrlen);
            next_ = next_->ai_next; // tried next if this one fails
            if (r == 0) {
                connected_now(t);
                return;
            }
            if (errno == EINPROGRESS) {
                connecting_ = true;
                return;
            }
            close_socket();
        }
        free_addresses();
        session_.transport_closed(t);
    }

    void check_connect(std::int64_t t) {
        pollfd p { fd_, POLLOUT, 0 };
        if (::poll(&p, 1, 0) <= 0)
            return; // still connecting (the session times it out)
        int err = 0;
        socklen_t len = sizeof err;
        if (::getsockopt(fd_, SOL_SOCKET, SO_ERROR, &err, &len) != 0 || err != 0) {
            connecting_ = false;
            try_next_address(t);
            return;
        }
        connected_now(t);
    }

    void connected_now(std::int64_t t) {
        connecting_ = false;
        free_addresses();
        session_.transport_connected(t);
    }

    void close_socket() {
        if (fd_ >= 0)
            ::close(fd_);
        fd_ = -1;
        connecting_ = false;
        want_write_ = false;
    }

    void free_addresses() {
        if (addresses_)
            ::freeaddrinfo(addresses_);
        addresses_ = nullptr;
        next_ = nullptr;
    }

    static constexpr std::size_t max_iov = 64;

    std::string host_;
    std::string port_;
    core::NullLock lock_;
    std::unique_ptr<std::byte, Free> block_;
    Session session_;
    std::uint64_t epoch_ = 0;
    int fd_ = -1;
    bool connecting_ = false;
    bool want_write_ = false;
    addrinfo* addresses_ = nullptr;
    addrinfo* next_ = nullptr;
};

} // namespace fusemqtt

#endif
