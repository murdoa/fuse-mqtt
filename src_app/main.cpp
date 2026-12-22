#include <fmt/format.h>

#include <fuse-mqtt/client.hpp>
#include <fuse-mqtt/socket/tcp-socket.hpp>

using boost::asio::ip::tcp;
//namespace ssl = boost::asio::ssl;
namespace krn = std::chrono;


int main(void) {
    //const std::string host = "mqtt.phasora.io";
    //const std::string port = "443";
    //const std::string host = "192.168.1.202";

    // Change waiting to connect logging if servernnot available
    const std::string host = "192.168.0.17";
    const std::string port = "1883";
    
    boost::asio::io_context io_context;
    boost::asio::executor_work_guard<boost::asio::io_context::executor_type> work_guard(io_context.get_executor());

    auto thread = std::thread([&]() {
        io_context.run();
    });

    auto connectInfo = fusemqtt::ConnectionInfo{host, port, "clientID", true, 10, { { 1, "/Will", "Message", false } }, {}, {}};
    auto socket = fusemqtt::TCPSocket{io_context};
    auto client = fusemqtt::CreateClient(io_context, socket, connectInfo);  

    using ClientType = std::remove_pointer<decltype(client.get())>::type;

    client->register_connect_callback([](void* client_ptr, const bool success, const std::string_view err, void*) {
        ClientType& client_ = *reinterpret_cast<ClientType*>(client_ptr);

        if (success)
            spdlog::info("Sucessfully connected to MQTT Broker {}:{}", client_.connectionInfo.host, client_.connectionInfo.port);
        else 
            spdlog::error("Connection to MQTT Broker failed {}", err);

    }, nullptr);

    client->register_disconnect_callback([](void*, const bool planned, const std::string_view err, void*) {
        if (planned)
            spdlog::info("Successfully disconnected from MQTT Broker");
        else
            spdlog::error("Unexpectedly disconnected from MQTT broker {}", err);
    }, nullptr);


    client->try_connect();

    spdlog::info("Waiting to connect");
    while(!client->isConnected.load()) { 
        std::this_thread::sleep_for(krn::milliseconds(100));
    }

    std::atomic<bool> sent{false};
    for(unsigned int i = 0; i < 10; i++) {
        auto str = "ABC";
        client->send_message_qos1("/topic", str);
    }
    std::this_thread::sleep_for(krn::milliseconds(1000));

    /*auto start = krn::steady_clock::now();
    while(msg_cnt < 50000) { 

        auto s = sent.load();
        if (s) {
            sent.store(false);
             client->send_message("/topic", "msg", [&](){
                sent.store(true);
            });
            msg_cnt++;
        }

        //std::this_thread::sleep_for(krn::microseconds(1));
    }
    auto end = krn::steady_clock::now();
    auto duration = static_cast<double>(krn::duration_cast<krn::microseconds>(end-start).count()) / 1000000.0;*/

    //spdlog::info("Send {} messages in {:.3f}s\t{} msg/s", msg_cnt, duration, msg_cnt / duration);

    client->disconnect();

    work_guard.reset();
    thread.join();
}