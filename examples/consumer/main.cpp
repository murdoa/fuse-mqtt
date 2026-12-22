// Publishes one message and prints what comes back on the same topic.
//   consumer [host] [port]
#include <chrono>
#include <cstdio>
#include <thread>

#include <fuse-mqtt/client.hpp>

int main(int argc, char** argv) {
    boost::asio::io_context io;
    auto work = boost::asio::make_work_guard(io);
    std::thread io_thread([&] { io.run(); });

    fusemqtt::ClientOptions options;
    options.host = argc > 1 ? argv[1] : "localhost";
    options.port = argc > 2 ? argv[2] : "1883";
    options.client_id = "fuse-mqtt-consumer";
    options.outbound_slots = 64; // memory: 64 x 1024 bytes, fixed

    fusemqtt::ClientCallbacks callbacks;
    callbacks.on_message = [](const fusemqtt::Message& m) {
        std::printf("received %.*s: %.*s\n", static_cast<int>(m.topic.size()), m.topic.data(),
            static_cast<int>(m.payload.size()), reinterpret_cast<const char*>(m.payload.data()));
    };

    auto client = fusemqtt::TcpClient::create(io, options, callbacks);
    client->subscribe("example/#", 1);
    client->publish("example/hello", "hello from fuse-mqtt", 1);
    client->start();

    const bool delivered = client->wait_until_drained(std::chrono::seconds { 5 });
    std::this_thread::sleep_for(std::chrono::milliseconds { 200 });
    std::printf("delivered: %s\n", delivered ? "yes" : "no (is a broker running?)");

    client->stop();
    std::this_thread::sleep_for(std::chrono::milliseconds { 50 });
    work.reset();
    io.stop();
    io_thread.join();
    return delivered ? 0 : 1;
}
