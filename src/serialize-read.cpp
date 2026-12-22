#include <fuse-mqtt/serialize/read.hpp>

namespace fusemqtt {

namespace serialize {

    bool read(VariableByteInteger& val, std::span<unsigned char>& buffer) {
        val.value = 0;
        uint32_t multiplier = 1;

        uint8_t tmp;
        do {
            if(!read(tmp, buffer))
                return false;

            if(multiplier > 128*128*128)
                return false;

            val.value += static_cast<uint32_t>(tmp & 0x7F) * multiplier;
            multiplier *= 128;
        } while(tmp > 127);

        return true;
    }

    bool read(std::string& val, std::span<unsigned char>& buffer) { 
        // Length
        uint16_t len;
        if(!serialize::read(len, buffer))
            return false;

        if (buffer.size() < len)
            return false;

        // Data
        val = std::string{reinterpret_cast<char*>(buffer.data()), len};
        buffer = buffer.subspan(val.length());

        return true;
    }

}
}