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
    // const std::string host = "mqtt.phasora.io";
    // const std::string port = "4210";
    const std::string host = "localhost";
    const std::string port = "1883";

    boost::asio::io_context io_context;
    boost::asio::executor_work_guard<boost::asio::io_context::executor_type> work_guard(io_context.get_executor());

    auto client = MQTTClient<Socket>::create(io_context, host, port, "ClientID", true, 20, {}, "pmu1", "ePqh4vnzXhp6YvRBvKHsYPPopxG");

    auto thread = std::thread([&]() {
        io_context.run();
    });

    client->start_connect();

    while (!client->connection_state.load()) {
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(100));

    spdlog::info("Sending {} on topic {}", "/topic",  "Message");

    client->send_message("/topic",  "Message", QoS_t::QoS0);

    std::this_thread::sleep_for(std::chrono::seconds(100));

    io_context.stop();

    thread.join();
}