#ifndef FUSE_MQTT_SERIALIZE_PACKET_HPP
#define FUSE_MQTT_SERIALIZE_PACKET_HPP

#include "serialize-size.hpp"
#include "serialize-write.hpp"

namespace fusemqtt {

namespace serialize {

    template<MQTTPacket T>
    std::size_t write_packet(const T& packet, std::span<unsigned char>& buffer) {
        const auto header = FixedHeader{packet};
        const auto payload_size = VariableByteInteger{static_cast<uint32_t>(size(packet))};

        std::size_t bytes_written = write(header, buffer);
        bytes_written += write(payload_size, buffer);
        bytes_written += write(packet, buffer);

        return bytes_written;
    }

}

}

#endif