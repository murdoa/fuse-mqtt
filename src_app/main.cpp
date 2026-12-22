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

#include <fuse-mqtt/mqtt-client.hpp>
#include <fuse-mqtt/tcp-socket.hpp>

#include <fuse-mqtt/packets/connect.hpp>
#include <fuse-mqtt/packets/publish.hpp>

using boost::asio::ip::tcp;
namespace ssl = boost::asio::ssl;

int main(void) {
    //const std::string host = "mqtt.phasora.io";
    //const std::string port = "443";
    //const std::string host = "localhost";
    //const std::string port = "1883";
    const std::string host = "192.168.1.202";
    const std::string port = "1883";

    boost::asio::io_context io_context;
    boost::asio::executor_work_guard<boost::asio::io_context::executor_type> work_guard(io_context.get_executor());

    auto thread = std::thread([&]() {
        io_context.run();
    });

    {
        auto client = fusemqtt::CreateClient(io_context, fusemqtt::TCPSocket{io_context}, host, port, "ClientID", true, 20, {}, "pmu1", "ePqh4vnzXhp6YvRBvKHsYPPopxG");

        client->register_callback(fusemqtt::Callbacks::Connect { [](void* client_ptr, const bool success, const std::string msg) {
            if (!success) {
                spdlog::error("MQTT Error connecting to broker: {}", msg);
                fusemqtt::MQTTClient<fusemqtt::TCPSocket>& mqtt_client = *reinterpret_cast<fusemqtt::MQTTClient<fusemqtt::TCPSocket>*>(client_ptr);
                std::this_thread::sleep_for(std::chrono::seconds(1));
                mqtt_client.start_connect();
            } else {
                spdlog::info("MQTT successfully connected to broker");
            }
        } });
        client->register_callback(fusemqtt::Callbacks::Disconnect { [](void* client_ptr) {
            fusemqtt::MQTTClient<fusemqtt::TCPSocket>& mqtt_client = *reinterpret_cast<fusemqtt::MQTTClient<fusemqtt::TCPSocket>*>(client_ptr);
            spdlog::info("MQTT disconnected from broker");
            std::this_thread::sleep_for(std::chrono::seconds(1));
            mqtt_client.start_connect();
        }});

        client->start_connect();

        while (!client->connection_state.load()) {
            std::this_thread::sleep_for(std::chrono::milliseconds(20));
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(100));

        std::vector<std::string> msgs;

        const unsigned int N = 50;

        std::generate_n(std::back_inserter(msgs), N,  [i=0]() mutable {
            return std::string(512, std::to_string(i++).back() );
        });

        spdlog::info("Sending {} on topic {}", "/topic", "Message");

        std::atomic<bool> sent{false};

        const auto start = std::chrono::steady_clock::now();

        while(true) {
            for(unsigned int i = 0; i < N; i += 1) {
                client->send_message("/topic", msgs[i], fusemqtt::QoS_t::QoS1, [&](bool) {});
                std::this_thread::sleep_for(std::chrono::milliseconds(20));
            }
        }
        client->send_message("/topic", msgs[N-1], fusemqtt::QoS_t::QoS1, [&](bool) { sent.store(true); });

        while(!sent.load()) {
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }

        spdlog::info("Start: {}", start.time_since_epoch().count());

        const auto end = std::chrono::steady_clock::now();
        spdlog::info("Time passed: {:.2f} us", static_cast<double>(std::chrono::duration_cast<std::chrono::nanoseconds>(end - start).count()) / 1000 );

        thread.join();
    }

    io_context.stop();
}