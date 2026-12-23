# fuse-mqtt

An MQTT 3.1.1 and MQTT 5 client for long-running devices, built on
Boost.Asio. It publishes and subscribes at QoS 0 and 1.

All of its memory is allocated when the client is created. Once connected it
makes no heap allocations, and its memory use does not grow, however long the
broker is unreachable. When the outbound queue is full, an overflow policy you
choose decides what happens, and every dropped message is counted.

These properties are checked by tests that run against a real mosquitto
broker, including broker crashes and a degraded network link. See
[ROADMAP.md](ROADMAP.md) for the full list and [BENCHMARKS.md](BENCHMARKS.md)
for a comparison with Boost.MQTT5.

Not supported: QoS 2, MQTT 5 enhanced authentication (AUTH), subscription
identifiers, WebSockets, and platforms without an OS.

## Example

```cpp
#include <fuse-mqtt/client.hpp>

boost::asio::io_context io;

fusemqtt::ClientOptions options;
options.host = "broker.local";
options.client_id = "sensor-17";
options.outbound_slots = 512;      // up to 512 queued messages...
options.outbound_slot_size = 256;  // ...of up to 256 bytes each (128 KiB, fixed)
options.overflow = fusemqtt::OverflowPolicy::DropOldest;

fusemqtt::ClientCallbacks callbacks;
callbacks.on_message = [](const fusemqtt::Message& m) {
    // m.topic (std::string_view), m.payload (std::span) and m.payload_view()
    // (std::string_view) point into the receive buffer: no copy, no lock
    // needed, valid until this call returns. Dispatch on m.tag, the number
    // given to subscribe(), rather than comparing topic strings.
};

auto client = fusemqtt::TcpClient::create(io, options, callbacks);
client->subscribe("commands/sensor-17/#", 1);
client->start();

// publish() is thread-safe and never allocates.
client->publish("telemetry/sensor-17", "21.5", 1);

io.run();
```

`examples/consumer/` is a complete program that publishes one message and
prints what comes back. `src_app/` is a longer example with command-line
options.

## TLS

```cpp
boost::asio::ssl::context ctx { boost::asio::ssl::context::tls_client };
ctx.set_verify_mode(boost::asio::ssl::verify_peer);
ctx.set_default_verify_paths();          // or ctx.load_verify_file("ca.pem")
auto client = fusemqtt::TlsClient::create(io, options, callbacks, ctx);
```

The broker's certificate must be trusted by `ctx` and must match
`options.host`; tests check that a wrong host name or an unknown CA is
refused. The context must outlive the client.

Over TLS, fuse-mqtt and Asio still allocate nothing after connecting, but
OpenSSL 3 does: it allocates and frees a few small blocks for every TLS record,
about 2.4 per message sent or received in the tests. They are freed at once,
and heap use does not grow (the tests check this).

### Zero allocations over TLS (optional)

To remove those too, install the OpenSSL pool at the start of `main`, before
anything uses OpenSSL:

```cpp
#include <fuse-mqtt/openssl_pool.hpp>

int main() {
    if (!fusemqtt::openssl_pool::install())   // false: OpenSSL was already in use
        return 1;
    ...
}
```

It sets OpenSSL's allocator (`CRYPTO_set_mem_functions`) to one that rounds
requests up to size classes (32 to 1024 bytes) and keeps freed blocks on a
per-class free list instead of returning them to `malloc`. The handshake
fills the free lists with exactly the blocks the record layer reuses, so
after connecting no heap allocations are made at all; a test checks this at
the `malloc` level over 20,000 TLS messages and across reconnects.

It is off by default because it is process-wide: it applies to every OpenSSL
user in the process, it must be installed before OpenSSL's first allocation,
and memory OpenSSL hands out must be released with `OPENSSL_free` (as OpenSSL
already requires; each block has a 16-byte header). The free lists are
bounded (`max_cached_bytes_per_class`, 64 KiB per class by default), and
`openssl_pool::stats()` shows how many requests still reach `malloc`.

## MQTT 5

Set `ClientOptions::protocol = fusemqtt::Protocol::V5`. The default is 3.1.1.
The memory and allocation guarantees are the same for both versions, and every
integration test runs under each.

```cpp
o.protocol = fusemqtt::Protocol::V5;
o.session_expiry_interval = 3600; // unset: 0 with clean_session, else never expires
o.topic_aliases_out = 8;          // optional: send repeated topics as 2-byte aliases

const fusemqtt::codec::v5::UserProperty units[] { { "unit", "C" } };
fusemqtt::PublishOptions po;
po.message_expiry = 300; // dropped unsent if still queued after 5 minutes
po.content_type = "text/plain";
po.user_properties = units;
client->publish("sensors/temp", "21.5", 1, false, po);

cb.on_message = [](const fusemqtt::Message& m) {
    auto type = m.content_type(); // std::optional<std::string_view>, a view like m.topic
    m.for_each_user_property([](std::string_view name, std::string_view value) { /* ... */ });
};
cb.on_publish_refused = [](std::string_view topic, std::uint8_t reason) { /* e.g. 0x87 not authorized */ };
```

What the client does with MQTT 5:

- **Broker limits.** It obeys the limits in the CONNACK:
  - Receive Maximum: the number of QoS 1 messages in flight.
  - Maximum Packet Size, Maximum QoS and Retain Available. Once these are
    known, `publish()` refuses messages that break them (`TooLarge`,
    `QoSNotSupported`, `RetainNotSupported`). Messages queued earlier are
    dropped unsent and reported to `on_publish_refused`.
  - Server Keep Alive.
  - An assigned client identifier, which is reused on reconnect.
- **Its own limits.** It sends its own limits too:
  - Maximum Packet Size, equal to `receive_buffer_size`.
  - `receive_maximum`, if set.
  - `topic_aliases_in`.
- **Reason codes.**
  - A refused CONNACK, or a DISCONNECT from the broker, reaches
    `on_connection_lost` as an error in `reason_category()`. The client then
    reconnects as usual.
  - PUBACK errors go to `on_publish_refused`.
  - SUBACK and UNSUBACK codes go to `on_subscribe_result` and
    `on_unsubscribe_result`.
- **Message Expiry.** The client counts it down while a message is queued or
  spooled, and drops the message once it expires (`stats().dropped_expired`).
- **Topic aliases.** These are off by default.
  - Outgoing aliases are applied as each message is written, so queued
    messages are never re-encoded.
  - Incoming aliases resolve into a fixed table.
- **Message properties.** These are views into the receive buffer, valid
  during the callback, the same as `topic` and `payload`.
- **Shared subscriptions.** `$share/...` filters work as plain filters.

## Threading

- One thread runs the `io_context`. Callbacks run on that thread.
- The views in a `Message` need no locking: the receive buffer is not written
  while `on_message` runs (a test checks this while the callback publishes,
  subscribes and stalls). Do not hand them to another thread; copy instead.
- `publish`, `subscribe`, `unsubscribe`, `stats` and `stop` may be called from
  any thread.
- `wait_until_drained` must not be called on the `io_context` thread.
- With the `Block` policy, `publish` waits for space. Called on the
  `io_context` thread it cannot wait, so it returns `WouldDeadlock` instead.

## Memory

The client allocates, once:

| What | Size |
|---|---|
| Outbound queue | `outbound_slots × outbound_slot_size` |
| Receive buffer | `receive_buffer_size` (larger incoming messages are skipped) |
| Subscription table | `max_subscriptions × max_filter_length` |
| MQTT 5 topic aliases (if enabled) | `(topic_aliases_out + topic_aliases_in) × topic_alias_length` |
| Asio handler memory | 4 × 1 KiB |
| TLS write staging buffer (TLS only) | 16 KiB |

`stats()` reports how many messages are queued (`queued`) out of
`capacity`. Choose `outbound_slots` for
the longest outage you need to ride out: at 1 message a second, 3,600 slots
cover an hour.

Reconnecting performs a DNS lookup, which allocates briefly. Memory use does
not grow.

## Overflow policies

| Policy | When the queue is full |
|---|---|
| `DropOldest` (default) | The oldest message is dropped. `publish` returns `QueuedDroppedOldest`. |
| `RejectNew` | The new message is refused. `publish` returns `Rejected`. |
| `Block` | `publish` waits until there is room or the client stops. |

`stats()` counts drops, rejections, resends, skipped messages and connection
losses.

## Disk spool (optional)

Off by default. When `options.spool.path` is set, the client also keeps
messages in a fixed-size ring buffer in that file:

```cpp
options.spool.path = "/var/lib/sensor/mqtt.spool";
options.spool.capacity_bytes = 64 << 20;                       // fixed; allocated on disk up front
options.spool.mode = fusemqtt::SpoolOptions::Mode::WriteAhead; // or Overflow
options.spool.sync = fusemqtt::SpoolOptions::Sync::Periodic;   // or None, EveryWrite
```

| Mode | What goes to disk | What survives a restart or crash |
|---|---|---|
| `Overflow` | Only messages that do not fit in memory; they move back as memory frees up | What had spilled to disk |
| `WriteAhead` | Every message, until it is sent (QoS 0) or acknowledged (QoS 1) | Everything `publish` accepted |

Messages found in the file when the client is created are sent once it
connects. Some may be delivered twice after a crash (QoS 1 allows that).
`sync` decides when data is flushed: `None` survives a crash of the process,
`EveryWrite` a power cut too, and `Periodic` loses at most `sync_interval` of
messages to a power cut.

What changes when it is on:

- Memory and the no-allocation guarantee are unchanged; the file's size is
  fixed by `capacity_bytes`.
- `publish` writes to the file, so it waits for the disk; with
  `Sync::EveryWrite` it waits for each flush.
- The overflow policy applies when the spool is full as well. In
  `WriteAhead`, `DropOldest` cannot drop messages that are already being sent;
  it rejects instead.
- The file is in the host's byte order and cannot be moved between machines
  of different architectures.

`stats()` reports how much is spooled, recovered and dropped.

## How packets are encoded

Packets are serialized with Boost.Fusion (`include/fuse-mqtt/wire.hpp`).
Each packet body is a struct of views adapted with `BOOST_FUSION_ADAPT_STRUCT`,
listing its fields in wire order:

```cpp
struct Publish {                         // MQTT 3.1.1 PUBLISH body
    std::string_view topic;              // 2-byte length, then the bytes
    wire::Gated<std::uint16_t> packet_id; // only at QoS 1 and 2
    wire::Rest payload;                  // the rest of the packet
};
BOOST_FUSION_ADAPT_STRUCT(Publish, topic, packet_id, payload)
```

One generic walk counts the bytes, writes them, or reads them back as views
into the received packet, so nothing is copied or allocated. MQTT 5 property
sets (`PublishProperties`, `ConnectProperties`, the decoded `Connack`) are
associative Fusion structs keyed by property identifier: the property table
in `codec5.hpp` gives each one's wire type, writing skips what is not set, and
decoding stores each received property in the member with its key.

## Using it in a project

The library is header-only. It needs a C++20 compiler, Boost 1.79 or later
(headers: Asio, Fusion, System), and OpenSSL.

Installed (`cmake --install`, or the Nix package):

```cmake
find_package(fuse_mqtt 1.0 REQUIRED)
target_link_libraries(my_app PRIVATE fuse_mqtt::fuse_mqtt)
```

From a source checkout or a git submodule:

```cmake
add_subdirectory(fuse-mqtt)
target_link_libraries(my_app PRIVATE fuse_mqtt::fuse_mqtt)
```

Nix flake:

```nix
inputs.fuse-mqtt.url = "path:/path/to/fuse-mqtt";
# buildInputs = [ fuse-mqtt.packages.${system}.default ];
```

## Building and testing

```sh
nix build          # builds and runs every test, including against mosquitto
nix build .#aarch64  # cross-compiles for aarch64 and runs the tests under qemu
nix flake check    # also builds examples/consumer both ways
nix develop        # shell with compilers, Boost, Catch2, mosquitto
```

Without Nix:

```sh
cmake -B build -G Ninja -DFUSE_MQTT_ENABLE_TESTING=ON
cmake --build build
ctest --test-dir build   # integration tests need mosquitto on PATH
```

Other options: `FUSE_MQTT_BUILD_APP`, `FUSE_MQTT_BUILD_BENCHMARK`, and
`ENABLE_SANITIZER_ADDRESS` / `ENABLE_SANITIZER_UNDEFINED_BEHAVIOR`.

CTest runs the integration binaries twice: once with MQTT 3.1.1 and once with
MQTT 5. To run them directly, set `FUSE_MQTT_PROTOCOL=5`, or 311 for MQTT
3.1.1.

Soak test (hidden from the default run): `FUSE_MQTT_SOAK_SECONDS=3600
fuse_mqtt_integration_tests '[soak]'`.

Fuzzing (Clang): `nix build .#fuzz` builds and briefly runs both fuzzers; for
a longer run, `result/bin/fuzz_client -max_total_time=3600 corpus-dir
fuzz/corpus/client`. See `fuzz/CMakeLists.txt`.
