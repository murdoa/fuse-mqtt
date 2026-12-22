#include <fmt/format.h>
#include <spdlog/spdlog.h>

#include <array>
#include <string_view>
#include <span>
#include <thread>
#include <chrono>


#include <boost/asio.hpp>
#include <boost/asio/ssl.hpp>
#include <boost/asio/ip/tcp.hpp>

#include "mqtt-client.hpp"
#include "mqtt-ssl-socket.hpp"

#include <fuse-mqtt/packets/connect.hpp>
#include <fuse-mqtt/packets/fusion-packets.hpp>
#include <fuse-mqtt/serialize-packet.hpp>

#include <fuse-mqtt/packets/connack.hpp>
#include <fuse-mqtt/serialize-read.hpp>

using boost::asio::ip::tcp;
namespace ssl = boost::asio::ssl;

int main(void) {
    const std::string host = "mqtt.phasora.io";
    const std::string port = "4210";
    //const std::string host = "localhost";
    //const std::string port = "1883";

    boost::asio::io_context io_context;
    boost::asio::executor_work_guard<boost::asio::io_context::executor_type> work_guard(io_context.get_executor());
    
    auto client = MQTTClient<SSLSocket>::create(io_context, host, port, "ClientID", true, 20, {}, "pmu1", "ePqh4vnzXhp6YvRBvKHsYPPopxG");

    auto thread = std::thread([&](){
        io_context.run();
    });

    client->start_connect();

    std::this_thread::sleep_for(std::chrono::seconds(5));

    io_context.stop();

    thread.join();
}