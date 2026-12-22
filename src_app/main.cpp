#include <fmt/format.h>
#include <spdlog/spdlog.h>

#include <array>
#include <string_view>
#include <span>

#include <boost/asio.hpp>

#include <fuse-mqtt/packets/connect.hpp>
#include <fuse-mqtt/packets/fusion-packets.hpp>
#include <fuse-mqtt/serialize-write.hpp>

#include <fuse-mqtt/packets/connack.hpp>
#include <fuse-mqtt/serialize-read.hpp>

using boost::asio::ip::tcp;

int main(void) {

    const std::string host = "localhost";
    const std::string port = "1883";

    try {
        boost::asio::io_context io_context;

        tcp::resolver resolver(io_context);
        tcp::resolver::results_type endpoints = resolver.resolve(host, port);

        tcp::socket socket(io_context);
        boost::asio::connect(socket, endpoints);

        
        unsigned char payload[1024];
        auto buffer = std::span<unsigned char>{payload};

        const auto connect = fusemqtt::CONNECT{"ClientID", true, 20, {}, {}, {}};      
        const auto header = fusemqtt::FixedHeader{connect};  
        const std::size_t packet_size = fusemqtt::serialize::write(connect, buffer);
        const auto length = fusemqtt::VariableByteInteger{static_cast<uint32_t>(packet_size)};

        buffer = std::span<unsigned char>{payload};
        std::size_t bytes_written = fusemqtt::serialize::write(header, buffer);
        bytes_written += fusemqtt::serialize::write(length, buffer);
        bytes_written += fusemqtt::serialize::write(connect, buffer);

        socket.write_some(boost::asio::const_buffer{payload, bytes_written});

        for (;;) {
            std::array<unsigned char, 1024> buf;
            boost::system::error_code error;

            size_t len = socket.read_some(boost::asio::buffer(buf), error);

            if (error == boost::asio::error::eof)
                break; // Connection closed cleanly by peer.
            else if (error)
                throw boost::system::system_error(error); // Some other error.


            auto read_buffer = std::span<unsigned char>{buf.data(), len};

            fusemqtt::FixedHeader fixed_header;
            if (fusemqtt::serialize::read(fixed_header, read_buffer)) {

                fusemqtt::PacketType type = fixed_header.bitfield.bits.type;
                spdlog::info("Packet type: {}", type);

                if (type == fusemqtt::PacketType::CONNACK) {
                    fusemqtt::CONNACK connack;

                    if (fusemqtt::serialize::read(connack, read_buffer)) {
                        spdlog::info("Connack: {}\t{}", connack.session_present, connack.return_code);

                        if(connack.return_code == fusemqtt::CONNACK::ReturnCode::Accepted) {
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
        io_context.run();
    } catch (std::exception& e) {
        spdlog::error("{}", e.what());
    }
}