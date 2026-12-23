// The same firmware without MQTT: startup, board stubs, an idle loop. Its
// size is subtracted from the example's to give what fuse-mqtt costs.

#include "board.hpp"

int main() {
    for (;;)
        board_idle(board_net_recv(nullptr, 0) + board_millis());
}
