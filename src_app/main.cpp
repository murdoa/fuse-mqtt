#include <fmt/format.h>
#include <spdlog/spdlog.h>

#include <array>
#include <chrono>
#include <span>
#include <string_view>
#include <thread>

#include <boost/asio.hpp>
#include <boost/asio/ip/tcp.hpp>
#include <boost/asio/ssl.hpp>

#include "mqtt-client.hpp"
#include "mqtt-ssl-socket.hpp"

#include <fuse-mqtt/packets/connect.hpp>
#include <fuse-mqtt/packets/publish.hpp>

using boost::asio::ip::tcp;
namespace ssl = boost::asio::ssl;

int main(void) {
    const std::string host = "mqtt.phasora.io";
    const std::string port = "443";
    //const std::string host = "localhost";
    //const std::string port = "1883";

    boost::asio::io_context io_context;
    boost::asio::executor_work_guard<boost::asio::io_context::executor_type> work_guard(io_context.get_executor());

    auto client = MQTTClient<SSLSocket>::create(io_context, host, port, "ClientID", true, 20, {}, "pmu1", "ePqh4vnzXhp6YvRBvKHsYPPopxG");

    client->register_callback(Callbacks::Connect{ [](const bool success, const std::string msg) {
        if (!success) {
            spdlog::error("MQTT Error connecting to broker: {}", msg);
        } else {
            spdlog::info("MQTT successfully connected to broker");
        }
    } });

    auto thread = std::thread([&]() {
        io_context.run();
    });

    client->start_connect();

    while (!client->connection_state.load()) {
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(100));

    spdlog::info("Sending {} on topic {}", "/topic",  "Message");

    const auto msg = fmt::format("Message: {}", 1);

    const auto start = std::chrono::steady_clock::now();

    client->send_message_non_owning("/topic", msg, QoS_t::QoS0);

    const auto end = std::chrono::steady_clock::now();
    spdlog::info("Time passed: {} ns",  std::chrono::duration_cast<std::chrono::nanoseconds>(end-start).count() );

    std::this_thread::sleep_for(std::chrono::milliseconds(1));

    io_context.stop();
    thread.join();
}