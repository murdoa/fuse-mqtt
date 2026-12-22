#ifndef FUSE_MQTT_SERIALIZE_WRITE_HPP
#define FUSE_MQTT_SERIALIZE_WRITE_HPP

#include "../types.hpp"

#include <string>
#include <optional>

#include "concepts.hpp"

namespace fusemqtt {
    namespace serialize {

        template<FusionSequence T>
        std::size_t write(const T& val, std::span<unsigned char>& buffer);

        std::size_t write(const VariableByteInteger& val, std::span<unsigned char>& buffer);

        template<Integral T>
        std::size_t write(const T& val, std::span<unsigned char>& buffer) { 
            union {
                unsigned char arr[sizeof(T)];
                T val;
            } swap;

            swap.val = val;
            std::copy(std::rbegin(swap.arr), std::rend(swap.arr), buffer.begin());

            const std::size_t bytes_written = sizeof(T);
            buffer = buffer.subspan(bytes_written);
            return bytes_written;
        }

        template<Union T>
        std::size_t write(const T& val, std::span<unsigned char>& buffer) { 
            return write(val.value, buffer);
        }

        std::size_t write(const std::string& val, std::span<unsigned char>& buffer);

        template<typename T>
        std::size_t write(const std::optional<T>& val, std::span<unsigned char>& buffer) { 
            if (val) {
                return write(val.value(), buffer);
            }
            return 0;
        }

        template<BetterEnum T>
        bool write(const T& val, std::span<unsigned char>& buffer) {
            typename T::_enumerated better_enum = val;
            return write(better_enum, buffer);
        }

        template<Enum T>
        std::size_t write(const T& val, std::span<unsigned char>& buffer) { 
            return write(static_cast<std::underlying_type_t<T>>(val), buffer);
        }

        std::size_t write(const std::span<const unsigned char>& val, std::span<unsigned char>& buffer);
        
        std::size_t write(const Payload& val, std::span<unsigned char>& buffer);
        
        template<FusionSequence T>
        std::size_t write(const T& val, std::span<unsigned char>& buffer) { 

            std::size_t bytes_written = 0;

            boost::fusion::for_each(val, [&](auto& v) {
                std::size_t bytes_l = serialize::write(v, buffer);
                bytes_written += bytes_l;
            });

            return bytes_written;
        }
    }
}


#endif