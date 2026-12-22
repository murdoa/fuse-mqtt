#include <fmt/format.h>

#include <fuse-mqtt/client.hpp>
#include <fuse-mqtt/tcp-socket.hpp>

using boost::asio::ip::tcp;
//namespace ssl = boost::asio::ssl;
namespace krn = std::chrono;

int main(void) {
    //const std::string host = "mqtt.phasora.io";
    //const std::string port = "443";
    const std::string host = "localhost";
    const std::string port = "1883";
    
    boost::asio::io_context io_context;
    boost::asio::executor_work_guard<boost::asio::io_context::executor_type> work_guard(io_context.get_executor());

    auto thread = std::thread([&]() {
        io_context.run();
    });



    auto connectInfo = fusemqtt::ConnectionInfo{host, port, "clientID", true, 10, {}, {}, {}};
    auto socket = fusemqtt::TCPSocket{io_context};
    auto client = fusemqtt::CreateClient(io_context, socket, connectInfo);  

    client->register_connect_callback([](void*, const bool success, const std::string_view err, void*) {
        spdlog::error("{} {}", success, err);
    }, nullptr);

    client->register_disconnect_callback([](void*, const bool success, const std::string_view err, void*) {
        spdlog::error("{} {}", success, err);
    }, nullptr);


    client->try_connect();

    while(!client->isConnected.load()) { 
        spdlog::info("Waiting to connect");
        std::this_thread::sleep_for(krn::seconds(1));
    }

    client->send_message("topic", "msg");

    thread.join();
}