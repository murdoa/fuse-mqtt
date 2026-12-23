#ifndef FUSE_MQTT_PORT_BOARD_HPP
#define FUSE_MQTT_PORT_BOARD_HPP

// What a board provides to run the MQTT session: a millisecond clock and a
// non-blocking TCP connection (from lwIP, a modem's AT socket, a vendor
// SDK...). board_stub.cpp has do-nothing versions so the example links;
// replace them with your board's.

#include <cstddef>
#include <cstdint>

extern "C" {
// Milliseconds since boot, monotonic.
std::int64_t board_millis();
// Start connecting to the broker; returns at once.
void board_net_connect();
// 0: still connecting, 1: connected, -1: failed.
int board_net_connect_status();
// Send up to n bytes without blocking: how many went (0 if none could), or -1 if the connection failed.
long board_net_send(const std::uint8_t* data, std::size_t n);
// Receive up to n bytes without blocking: how many arrived (0 if none), or -1 if the connection closed.
long board_net_recv(std::uint8_t* data, std::size_t n);
void board_net_close();
// Wait for something to happen (an interrupt), at most ms milliseconds.
void board_idle(std::int64_t ms);
}

#endif
