#ifndef FUSE_MQTT_SERIALIZE_PACKET_HPP
#define FUSE_MQTT_SERIALIZE_PACKET_HPP

#include "read.hpp"
#include "size.hpp"
#include "write.hpp"

#include "../types.hpp"
#include "../packets/fusion-packets.hpp"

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


    template <typename T, typename Visitor>
    void read_packet_impl(std::span<unsigned char>& buffer, Visitor& visitor) {
        T t {};
        if (read(t, buffer))
            return visitor(t);
    }

    template <typename Visitor>
    void read_packet(PacketType type, std::span<unsigned char>& buffer, Visitor& visitor) {
        switch (type) {
        case +PacketType::CONNACK:
            read_packet_impl<packets::CONNACK>(buffer, visitor);
            break;
        case +PacketType::PINGRESP:
            read_packet_impl<packets::PINGRESP>(buffer, visitor);
            break;
        case +PacketType::PUBACK:
            read_packet_impl<packets::PUBACK>(buffer, visitor);
            break;
        case +PacketType::PUBREC:
            read_packet_impl<packets::PUBREC>(buffer, visitor);
            break;
        case +PacketType::PUBREL:
            read_packet_impl<packets::PUBREL>(buffer, visitor);
            break;
        case +PacketType::PUBCOMP:
            read_packet_impl<packets::PUBCOMP>(buffer, visitor);
            break;
        default:
            visitor(fmt::format("Received packet handle not implemented: {}", type._to_string()));
            break;
        }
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