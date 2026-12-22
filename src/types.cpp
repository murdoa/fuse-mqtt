#include <fuse-mqtt/types.hpp>

namespace fusemqtt {

VariableByteInteger::VariableByteInteger(unsigned int val_)
    : value { val_ } {
    (void)value;
}

}