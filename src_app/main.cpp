// fuse-mqtt example: publish a reading every second and print messages
// received on a topic filter.
//
//   fuse_mqtt_app [--host H] [--port P] [--id CLIENT_ID] [--sub FILTER] [--pub TOPIC]

#include <chrono>
#include <csignal>
#include <cstdio>
#include <cstring>
#include <string>
#include <thread>

#include <fuse-mqtt/client.hpp>

namespace {
volatile std::sig_atomic_t g_stop = 0;
void on_signal(int) { g_stop = 1; }

void usage(const char* argv0) {
    std::fprintf(stderr, "usage: %s [--host H] [--port P] [--id CLIENT_ID] [--sub FILTER] [--pub TOPIC]\n", argv0);
}
}

int main(int argc, char** argv) {
    fusemqtt::ClientOptions opts;
    opts.client_id = "fuse-mqtt-app";
    std::string sub_filter = "fuse-mqtt/#";
    std::string pub_topic = "fuse-mqtt/app/reading";

    for (int i = 1; i < argc; ++i) {
        const auto arg = std::string_view { argv[i] };
        auto value = [&]() -> std::string {
            if (i + 1 >= argc) {
                usage(argv[0]);
                std::exit(2);
            }
            return argv[++i];
        };
        if (arg == "--host")
            opts.host = value();
        else if (arg == "--port")
            opts.port = value();
        else if (arg == "--id")
            opts.client_id = value();
        else if (arg == "--sub")
            sub_filter = value();
        else if (arg == "--pub")
            pub_topic = value();
        else {
            usage(argv[0]);
            return 2;
        }
    }

    std::signal(SIGINT, on_signal);
    std::signal(SIGTERM, on_signal);

    boost::asio::io_context io;
    auto work = boost::asio::make_work_guard(io);
    std::thread io_thread([&] { io.run(); });

    fusemqtt::ClientCallbacks cb;
    cb.on_connect = [&](bool session_present) {
        std::printf("connected to %s:%s (session present: %s)\n", opts.host.c_str(), opts.port.c_str(), session_present ? "yes" : "no");
    };
    cb.on_connection_lost = [](const boost::system::error_code& ec) {
        std::printf("connection lost: %s\n", ec.message().c_str());
    };
    cb.on_message = [](const fusemqtt::Message& m) {
        std::printf("%.*s: %.*s\n", static_cast<int>(m.topic.size()), m.topic.data(),
            static_cast<int>(m.payload.size()), reinterpret_cast<const char*>(m.payload.data()));
    };
    auto client = fusemqtt::TcpClient::create(io, opts, cb);
    client->subscribe(sub_filter, 1);
    client->start();

    for (unsigned n = 0; !g_stop; ++n) {
        char payload[32];
        const int len = std::snprintf(payload, sizeof payload, "reading %u", n);
        client->publish(pub_topic, std::string_view { payload, static_cast<std::size_t>(len) }, 1);
        for (int k = 0; k < 10 && !g_stop; ++k)
            std::this_thread::sleep_for(std::chrono::milliseconds { 100 });
    }

    client->wait_until_drained(std::chrono::seconds { 2 });
    client->stop();
    std::this_thread::sleep_for(std::chrono::milliseconds { 100 });
    work.reset();
    io.stop();
    io_thread.join();
}
