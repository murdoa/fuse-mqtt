#ifndef FUSE_MQTT_TESTS_HELPERS_HPP
#define FUSE_MQTT_TESTS_HELPERS_HPP

#include <atomic>
#include <chrono>
#include <memory>
#include <string>
#include <thread>

#include <boost/asio/executor_work_guard.hpp>
#include <boost/asio/io_context.hpp>

#include <fuse-mqtt/client.hpp>

// An io_context running on its own thread.
struct IoThread {
    boost::asio::io_context io;
    boost::asio::executor_work_guard<boost::asio::io_context::executor_type> guard { io.get_executor() };
    std::thread thread { [this] { io.run(); } };

    ~IoThread() { stop(); }
    void stop() {
        if (thread.joinable()) {
            guard.reset();
            io.stop();
            thread.join();
        }
    }
};

// Poll `pred` until it holds or `timeout` passes. Does not allocate.
template <typename Pred>
bool wait_for(Pred pred, std::chrono::milliseconds timeout = std::chrono::seconds { 20 }) {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (!pred()) {
        if (std::chrono::steady_clock::now() > deadline)
            return false;
        std::this_thread::sleep_for(std::chrono::milliseconds { 2 });
    }
    return true;
}

inline fusemqtt::ClientOptions local_options(const std::string& port, const std::string& client_id) {
    fusemqtt::ClientOptions o;
    o.host = "127.0.0.1";
    o.port = port;
    o.client_id = client_id;
    o.keep_alive_seconds = 30;
    o.reconnect_delay_min = std::chrono::milliseconds { 50 };
    o.reconnect_delay_max = std::chrono::milliseconds { 500 };
    return o;
}

// Stop a client and give it time to send DISCONNECT.
template <typename C>
void stop_client(const std::shared_ptr<C>& c) {
    c->stop();
    std::this_thread::sleep_for(std::chrono::milliseconds { 50 });
}

#endif
