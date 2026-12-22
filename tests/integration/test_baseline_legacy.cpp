// M1 baseline: measures the legacy client's allocations per publish.
// Reports numbers only; it does not assert the zero-allocation goal.
#include <catch2/catch_test_macros.hpp>

#include <chrono>
#include <cstdio>
#include <thread>

#include <fuse-mqtt/client.hpp>
#include <fuse-mqtt/socket/tcp-socket.hpp>

#include "alloc_counter.hpp"
#include "broker.hpp"

TEST_CASE("legacy client allocation baseline", "[baseline][integration]") {
    if (!Broker::available())
        SKIP("mosquitto not available");
    Broker broker;

    boost::asio::io_context io;
    auto guard = boost::asio::make_work_guard(io);
    std::thread t([&] { io.run(); });

    auto info = fusemqtt::ConnectionInfo { "127.0.0.1", broker.port_str(), "baseline", true, 30, {}, {}, {} };
    fusemqtt::TCPSocket socket { io };
    auto client = fusemqtt::CreateClient(io, socket, info);
    client->start_connect();

    for (int i = 0; i < 500 && !client->isConnected.load(); ++i)
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    REQUIRE(client->isConnected.load());

    constexpr int N = 10000;
    auto before = alloc_counter::snapshot();
    int accepted0 = 0;
    for (int i = 0; i < N; ++i) {
        accepted0 += client->send_message("baseline/topic", "payload-0123456789", [] { });
        if (i % 500 == 0)
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(300));
    auto mid = alloc_counter::snapshot();
    int accepted1 = 0;
    for (int i = 0; i < N; ++i) {
        accepted1 += client->send_message_qos1("baseline/topic", "payload-0123456789");
        if (i % 500 == 0)
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(300));
    auto after = alloc_counter::snapshot();

    std::printf("[baseline] QoS0: %d/%d accepted, %llu allocations (%.2f per publish)\n", accepted0, N,
        static_cast<unsigned long long>(mid.allocations - before.allocations),
        static_cast<double>(mid.allocations - before.allocations) / N);
    std::printf("[baseline] QoS1: %d/%d accepted, %llu allocations (%.2f per publish)\n", accepted1, N,
        static_cast<unsigned long long>(after.allocations - mid.allocations),
        static_cast<double>(after.allocations - mid.allocations) / N);

    client->disconnect();
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    guard.reset();
    io.stop();
    t.join();
}
