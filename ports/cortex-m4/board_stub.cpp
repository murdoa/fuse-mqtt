// Do-nothing board functions, so the example links. Each is weak: define
// your own and the linker takes it instead.

#include "board.hpp"

extern "C" {
[[gnu::weak]] std::int64_t board_millis() {
    static std::int64_t t = 0;
    return ++t;
}
[[gnu::weak]] void board_net_connect() { }
[[gnu::weak]] int board_net_connect_status() { return -1; }
[[gnu::weak]] long board_net_send(const std::uint8_t*, std::size_t) { return -1; }
[[gnu::weak]] long board_net_recv(std::uint8_t*, std::size_t) { return -1; }
[[gnu::weak]] void board_net_close() { }
[[gnu::weak]] void board_idle(std::int64_t) { }
}
