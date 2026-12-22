#ifndef FUSE_MQTT_SERIALIZE_SIZE_HPP
#define FUSE_MQTT_SERIALIZE_SIZE_HPP

#include "types.hpp"

#include <optional>
#include <string>

#include "serialize-concepts.hpp"

namespace fusemqtt {
namespace serialize {

    template <FusionSequence T>
    std::size_t size(const T& val);

    constexpr std::size_t size(const VariableByteInteger& val) {
        unsigned int x = val.value;
        std::size_t i = 0;

        for (; i < 4; i += 1) {
            x /= 128;
            if (x == 0) {
                break;
            }
        }
        return i + 1;
    }

    template <Integral T>
    constexpr std::size_t size(const T&) {
        return sizeof(T);
    }

    template <Union T>
    constexpr std::size_t size(const T& val) {
        return size(val.value);
    }

    constexpr std::size_t size(const std::string& val) {
        const uint16_t len = static_cast<uint16_t>(val.length());
        return serialize::size(len) + val.length();
    }

    template <typename T>
    std::size_t size(const std::optional<T>& val) {
        if (val) {
            return size(val.value());
        }
        return 0;
    }

    template <Enum T>
    std::size_t size(const T& val) {
        return size(static_cast<std::underlying_type_t<T>>(val));
    }

    std::size_t size(const std::span<unsigned char>& val) {
        return sizeof(uint16_t) + val.size();
    }

    template <typename T>
    std::size_t size(const Payload& val) {
        uint16_t len;
        T tmp{};
        return size(len) + size(tmp) * val.span.size();
    }

    template <FusionSequence T>
    std::size_t size(const T& val) {

        std::size_t bytes_written = 0;

        boost::fusion::for_each(val, [&](auto& v) {
            std::size_t bytes_l = serialize::size(v);
            bytes_written += bytes_l;
        });

        return bytes_written;
    }
}
}

#endif