#ifndef FUSE_MQTT_SERIALIZE_PACKET_HPP
#define FUSE_MQTT_SERIALIZE_PACKET_HPP

#include "serialize-read.hpp"
#include "serialize-size.hpp"
#include "serialize-write.hpp"

namespace fusemqtt {

namespace serialize {

    template <MQTTPacket T>
    std::size_t write_packet(const T& packet, std::span<unsigned char>& buffer) {
        const auto header = FixedHeader { packet };
        const auto payload_size = VariableByteInteger { static_cast<uint32_t>(size(packet)) };

        std::size_t bytes_written = write(header, buffer);
        bytes_written += write(payload_size, buffer);
        bytes_written += write(packet, buffer);

        return bytes_written;
    }

    template <typename T>
    std::optional<T> read_create_consume(std::span<unsigned char>& buffer) {
        T t {};
        if (read(t, buffer))
            return { t };
        else
            return {};
    }

    template <typename T>
    std::optional<T> read_create(const std::span<unsigned char> buffer) {
        T t {};
        std::span<unsigned char> buffer_copy = buffer;
        if (read(t, buffer_copy))
            return { t };
        else
            return {};
    }

}

}

#endif