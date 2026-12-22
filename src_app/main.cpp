#include <fmt/format.h>
#include <spdlog/spdlog.h>

#include <array>
#include <string_view>
#include <span>
#include <thread>
#include <chrono>


#include <boost/asio.hpp>
#include <boost/asio/ssl.hpp>

#include <fuse-mqtt/packets/connect.hpp>
#include <fuse-mqtt/packets/fusion-packets.hpp>
#include <fuse-mqtt/serialize-write.hpp>

#include <fuse-mqtt/packets/connack.hpp>
#include <fuse-mqtt/serialize-read.hpp>

using boost::asio::ip::tcp;
namespace ssl = boost::asio::ssl;

int main(void) {
    const std::string host = "mqtt.phasora.io";
    const std::string port = "4210";
    //const std::string host = "localhost";
    //const std::string port = "1883";

    try {
        boost::asio::io_context io_context;

        tcp::resolver resolver(io_context);
        tcp::resolver::results_type endpoints = resolver.resolve(host, port);

        //tcp::socket sock{io_context};
        ssl::context ctx(ssl::context::sslv23);
        ssl::stream<tcp::socket> sock(io_context, ctx);
        boost::asio::connect(sock.lowest_layer(), endpoints);

        auto thread = std::thread([&](){
            io_context.run();
        });

        sock.set_verify_mode(ssl::verify_none);
        sock.set_verify_callback(ssl::host_name_verification(host));
        sock.handshake(ssl::stream_base::client);

        
        unsigned char payload[1024];
        auto buffer = std::span<unsigned char>{payload};

        const auto connect = fusemqtt::CONNECT{"TestClient", true, 20, {}, "pmu1", "ePqh4vnzXhp6YvRBvKHsYPPopxG"};      
        const auto header = fusemqtt::FixedHeader{connect};  
        const std::size_t packet_size = fusemqtt::serialize::write(connect, buffer);
        const auto length = fusemqtt::VariableByteInteger{static_cast<uint32_t>(packet_size)};

        spdlog::info("Connecting to {}:{} with ID {}", host, port, connect.client_id);

        buffer = std::span<unsigned char>{payload};
        std::size_t bytes_written = fusemqtt::serialize::write(header, buffer);
        bytes_written += fusemqtt::serialize::write(length, buffer);
        bytes_written += fusemqtt::serialize::write(connect, buffer);

        sock.write_some(boost::asio::const_buffer{payload, bytes_written});

        for (;;) {
            std::array<unsigned char, 1024> buf;
            boost::system::error_code error;

            size_t len = sock.read_some(boost::asio::buffer(buf), error);

            if (error == boost::asio::error::eof) {
                spdlog::error("Server closed  connection");
                break; // Connection closed cleanly by peer.
            }
            else if (error)
                throw boost::system::system_error(error); // Some other error.


            auto read_buffer = std::span<unsigned char>{buf.data(), len};

            fusemqtt::FixedHeader fixed_header;
            if (fusemqtt::serialize::read(fixed_header, read_buffer)) {

                fusemqtt::PacketType type = fixed_header.bitfield.bits.type;
                spdlog::info("Packet type: {}", type);

                fusemqtt::VariableByteInteger varint;
                fusemqtt::serialize::read(varint, read_buffer);

                if (type == fusemqtt::PacketType::CONNACK) {
                    fusemqtt::CONNACK connack;

                    if (fusemqtt::serialize::read(connack, read_buffer)) {
                        spdlog::info("Connack: {}\t{}", connack.session_present, connack.return_code._to_string());

                        if(connack.return_code == +fusemqtt::CONNACK_ReturnCode::Accepted) {
                            spdlog::info("MQTT Broker Accepted connection");
                        }
                    } else {
                        spdlog::error("Failed to read connack");
                    }

                }
            } else {
                spdlog::error("Failed to read packet info");
            }


        }

        thread.join();
    } catch (std::exception& e) {
        spdlog::error("{}", e.what());
    }
}