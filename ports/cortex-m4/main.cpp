// Example firmware: an MQTT client on a microcontroller, with no heap, no
// exceptions and no RTOS. One loop drives core::Session with the board's
// clock and its non-blocking TCP connection (board.hpp). This is the whole
// port: a new platform needs only what this file does.

#include <cstdint>
#include <cstring>

#include <fuse-mqtt/core/session.hpp>

#include "board.hpp"

using namespace fusemqtt;

namespace {

// What the application does with the session's results.
struct App final : core::SessionEvents {
    std::uint32_t messages = 0;
    bool connected = false;
    void on_connect(bool) override { connected = true; }
    void on_connection_lost(core::Error) override { connected = false; }
    void on_message(const Message& m) override {
        // topic and payload are views into the receive buffer: use them here.
        if (m.topic == "led/set" && !m.payload.empty())
            ++messages;
    }
};

core::SessionOptions options() {
    core::SessionOptions o;
#if FUSE_MQTT_CORE_V5
    o.protocol = Protocol::V5;
#else
    o.protocol = Protocol::V311;
#endif
    o.client_id = "sensor-1";
    o.keep_alive_seconds = 30;
    o.outbound_slots = 8;
    o.outbound_slot_size = 256;
    o.receive_buffer_size = 1024;
    o.max_subscriptions = 4;
    o.max_filter_length = 64;
    o.max_pending_acks = 8;
    o.max_write_batch = 4;
    return o;
}

// All the session's memory, sized at build time (check: memory_needed()).
core::Block<FUSE_MQTT_PORT_BLOCK_SIZE> memory;
App app;
core::NullLock lock;

// Move bytes between the session and the connection until neither can
// make progress.
void service(core::Session<>& s, std::int64_t now) {
    for (bool progress = true; progress;) {
        progress = false;
        if (s.wants_read()) {
            auto space = s.read_space();
            const long n = board_net_recv(space.data(), space.size());
            if (n < 0) {
                s.transport_closed(now);
                return;
            }
            if (n > 0) {
                s.received(static_cast<std::size_t>(n), now);
                progress = true;
            }
        }
        const auto bufs = s.write_buffers(now);
        if (!bufs.empty()) {
            const long n = board_net_send(bufs[0].data, bufs[0].size);
            if (n < 0) {
                s.transport_closed(now);
                return;
            }
            if (n > 0) {
                s.wrote(static_cast<std::size_t>(n), now);
                progress = true;
            }
        }
    }
}

} // namespace

int main() {
    const auto o = options();
    if (core::Session<>::memory_needed(o) > sizeof memory.bytes)
        for (;;) { } // FUSE_MQTT_PORT_BLOCK_SIZE too small
    static core::Session<> session { o, memory.span(), app, lock };
    if (session.error() != core::ConfigError::None)
        for (;;) { }

    session.subscribe("led/set", 1);
    session.start(board_millis());
    std::uint64_t epoch = session.epoch();
    bool connecting = false;
    std::uint32_t reading = 0;

    for (;;) {
        const std::int64_t now = board_millis();
        if (session.epoch() != epoch) { // the session ended the connection
            epoch = session.epoch();
            board_net_close();
            connecting = false;
        }
        if (session.take_connect_request()) {
            board_net_connect();
            connecting = true;
        }
        if (connecting) {
            const int st = board_net_connect_status();
            if (st != 0) {
                connecting = false;
                if (st > 0)
                    session.transport_connected(now);
                else
                    session.transport_closed(now);
            }
        }
        service(session, now);
        session.tick(now);

        // Publish a reading every few seconds while connected.
        if (app.connected && now / 5000 != reading) {
            reading = static_cast<std::uint32_t>(now / 5000);
            char text[12];
            std::uint32_t v = reading, k = 0;
            do
                text[k++] = static_cast<char>('0' + v % 10);
            while ((v /= 10) != 0 && k < sizeof text);
            for (std::uint32_t a = 0, b = k - 1; a < b; ++a, --b) {
                const char t = text[a];
                text[a] = text[b];
                text[b] = t;
            }
            session.publish("sensor/1/reading", { reinterpret_cast<const std::uint8_t*>(text), k }, 1, false, now);
        }

        const std::int64_t next = session.next_deadline();
        board_idle(next == 0 ? 100 : (next > now ? (next - now < 100 ? next - now : 100) : 0));
    }
}
