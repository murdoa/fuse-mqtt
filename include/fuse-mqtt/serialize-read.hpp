#ifndef FUSE_MQTT_SERIALIZE_READ_HPP
#define FUSE_MQTT_SERIALIZE_READ_HPP

#include "types.hpp"

#include <string>
#include <optional>

#include "serialize-concepts.hpp"

namespace fusemqtt {
    namespace serialize {

        template<FusionSequence T>
        bool read(T& val, std::span<unsigned char>& buffer);

        bool read(VariableByteInteger& val, std::span<unsigned char>& buffer);

        template<Integral T>
        bool read(T& val, std::span<unsigned char>& buffer) { 
            union {
                unsigned char arr[sizeof(T)];
                T val;
            } swap;

            if (buffer.size() < sizeof(T))
                return false; 

            std::copy(std::rend(buffer) - sizeof(T) , std::rend(buffer), std::begin(swap.arr));
            val = swap.val;

            buffer = buffer.subspan(sizeof(T));

            return true;
        }

        template<Union T>
        bool read(T& val, std::span<unsigned char>& buffer) { 
            return read(val.value, buffer);
        }

        template<Enum T>
        bool read(T& val, std::span<unsigned char>& buffer) {
            std::underlying_type_t<T> tmp;
            bool success = read(tmp, buffer);
            val = static_cast<T>(tmp);
            return success;
        }

        template<BetterEnum T>
        bool read(T& val, std::span<unsigned char>& buffer) {
            typename T::_enumerated better_enum;
            const bool success = read(better_enum, buffer);
            val = better_enum;
            return success;
        }

        bool read(std::string& val, std::span<unsigned char>& buffer);

        template<FusionSequence T>
        bool read(T& val, std::span<unsigned char>& buffer) { 

            bool success = true;

            boost::fusion::for_each(val, [&](auto& v) {
                if (success) {
                    success &= serialize::read(v, buffer);
                }
            });

            return success;
        }
    }
}


#endif