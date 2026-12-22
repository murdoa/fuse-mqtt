#include <fuse-mqtt/serialize-write.hpp>

namespace fusemqtt {

namespace serialize {

    std::size_t write(const VariableByteInteger& val, std::span<unsigned char>& buffer) {
        unsigned int x = val.value;
        std::size_t i = 0;

        for (; i < 4; i += 1) {
            buffer[i] = x % 128;
            x /= 128;

            if (x > 0) {
                buffer[i] |= 128;
            } else {
                break;
            }
        }

        buffer = buffer.subspan(i+1);

        return i + 1;

    }

    std::size_t write(const std::string& val, std::span<unsigned char>& buffer) { 
        // Length
        const uint16_t len = static_cast<uint16_t>(val.length());
        serialize::write(len, buffer);

        // Data
        std::copy(val.begin(), val.end(), buffer.begin());
        buffer = buffer.subspan(val.length());

        const std::size_t bytes_written = val.length() + sizeof(uint16_t);
        return bytes_written;
    }

    std::size_t write(const std::span<unsigned char>& val, std::span<unsigned char>& buffer) { 
        // Length
        const uint16_t len = static_cast<uint16_t>(val.size());
        serialize::write(len, buffer);

        std::copy(std::begin(val), std::end(val), std::begin(buffer));
        buffer = buffer.subspan(val.size());

        return val.size() + sizeof(uint16_t);
    }

    std::size_t write(const Payload& val, std::span<unsigned char>& buffer) {
        return write(val.span, buffer);
    }
}
}