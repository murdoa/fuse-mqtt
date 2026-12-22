#include <benchmark/benchmark.h>

#include <chrono>
#include <thread>

#include <fuse-mqtt/client.hpp>
#include <fuse-mqtt/socket/tcp-socket.hpp>

static void benchmark_client_send_msg(benchmark::State& state) {
    const std::string host = "localhost";
    const std::string port = "1883";

    boost::asio::io_context io_context;

    auto connectInfo = fusemqtt::ConnectionInfo{host, port, "clientID", true, 10, { { 1, "/Will", "Message", false } }, {}, {}};
    auto socket = fusemqtt::TCPSocket{io_context};
    auto client = fusemqtt::CreateClient(io_context, socket, connectInfo);  

    for (auto _ : state) {
        auto send_msg = client->send_message_no_check("/topic", "msg", [](){  });
    }
}

BENCHMARK(benchmark_client_send_msg);


BENCHMARK_MAIN();