# fuse-mqtt

[![CI](https://github.com/murdoa/fuse-mqtt/actions/workflows/ci.yml/badge.svg)](https://github.com/murdoa/fuse-mqtt/actions/workflows/ci.yml)
[![License: Apache 2.0](https://img.shields.io/badge/license-Apache%202.0-blue.svg)](LICENSE)
![C++20](https://img.shields.io/badge/C%2B%2B-20-informational.svg)
![MQTT 3.1.1 and 5](https://img.shields.io/badge/MQTT-3.1.1%20%7C%205-informational.svg)
![Header-only](https://img.shields.io/badge/header--only-yes-informational.svg)

**An MQTT client with a fixed memory budget: no heap allocations once
connected, and every dropped message counted.**

fuse-mqtt is a header-only C++20 MQTT 3.1.1 and MQTT 5 client. It
publishes and subscribes at QoS 0 and 1, over TCP or TLS, on Linux with
Boost.Asio, over plain POSIX sockets, or on a microcontroller with no
operating system. All of its memory is sized when the client is created
and does not grow while the broker is unreachable. The guarantees are
checked by tests against a real broker; see [how they are
tested](#how-the-guarantees-are-tested) for what is covered and what is
not.

```cpp
auto client = fusemqtt::TcpClient::create(io, options, callbacks);
client->subscribe("commands/sensor-17/#", 1);
client->start();
client->publish("telemetry/sensor-17", "21.5", 1);   // thread-safe, never allocates
```

## Contents

- [Why fuse-mqtt](#why-fuse-mqtt)
- [Features](#features)
- [Quick start](#quick-start)
- [Usage](#usage)
  - [Publishing](#publishing)
  - [Subscribing and receiving](#subscribing-and-receiving)
  - [Threading](#threading)
  - [Memory and overflow](#memory-and-overflow)
  - [TLS](#tls)
  - [MQTT 5](#mqtt-5)
  - [Disk spool](#disk-spool-optional)
  - [Statistics](#statistics)
- [Without Asio: the core](#without-asio-the-core)
  - [SocketClient: POSIX sockets](#socketclient-posix-sockets)
  - [Microcontrollers](#microcontrollers)
  - [Porting to a new platform](#porting-to-a-new-platform)
- [How the guarantees are tested](#how-the-guarantees-are-tested)
- [Performance](#performance)
- [Design](#design)
- [Building and testing](#building-and-testing)
- [Limitations](#limitations)
- [Contributing](#contributing)
- [Security](#security)
- [License](#license)

## Why fuse-mqtt

A client that allocates per message and queues without limit is fine on a
server, but on a small device its memory use depends on how long the network
is down. Boost.MQTT5, for example, used about 32 MiB holding messages during
a broker outage in [the benchmark](BENCHMARKS.md).

fuse-mqtt takes the opposite approach:

- **Memory is a decision you make once.** You choose how many messages to
  hold and how large they may be; the client allocates exactly that at
  construction and nothing more.
- **Overload is explicit.** When the queue is full, a policy you choose
  drops the oldest message, refuses the new one, or makes the publisher
  wait, and every drop is counted.
- **QoS 1 is kept until acknowledged.** QoS 1 messages stay queued until the broker
  acknowledges them, are re-sent after a reconnect, and survive a process
  crash if you enable the disk spool.
- **The protocol is portable.** The MQTT engine has no heap, exceptions,
  threads or OS calls, so the same code runs in a Linux service and in
  12 KB of flash on a Cortex-M4.

## Features

- MQTT 3.1.1 and MQTT 5, chosen per client; QoS 0 and 1; publish and
  subscribe with `+` and `#` wildcards.
- **Fixed memory:** no heap allocations after connect, checked at the
  `malloc` level, including over TLS with the optional OpenSSL pool.
- **Bounded queue** with three overflow policies: drop oldest, reject new,
  or block.
- **Zero-copy receive:** messages are delivered as views into the receive
  buffer.
- **Reliable reconnects:** exponential backoff, QoS 1 resend with DUP,
  session resumption, automatic restore of subscriptions the broker lost.
- **Dead-link detection:** keep alive with PINGREQ, plus connect timeouts,
  so a black-holed connection is noticed and replaced.
- **TLS** with certificate and host name verification.
- **MQTT 5:** message properties, user properties, Message Expiry, topic
  aliases in both directions, reason codes, and the broker's flow-control
  limits (Receive Maximum, Maximum Packet Size, Maximum QoS, Retain
  Available).
- **Optional disk spool:** a fixed-size file that holds messages through
  long outages, or every message until acknowledged, across restarts and
  crashes.
- **Three ways to run:** Boost.Asio (`Client`), POSIX sockets with
  `poll()` (`SocketClient`), or your own loop on a microcontroller
  (`core::Session`).
- Header-only, thread-safe publishing, and statistics for everything that
  can go wrong.

## Quick start

### Requirements

| | Asio client (`Client`) | Sockets client (`SocketClient`) | Core only (`core::Session`) |
|---|---|---|---|
| Language | C++20 | C++20 | C++20; builds with `-fno-exceptions -fno-rtti` |
| Boost | 1.79+ headers: Asio, System, Fusion | Fusion headers | Fusion headers |
| Other | OpenSSL, threads | POSIX sockets | none: no heap, no OS |

Tested with GCC 16 and Clang 21 on Linux, and with Arm GCC 14 for
Cortex-M4.

### Adding it to a project

The library is header-only.

With CMake, from a source checkout or a git submodule:

```cmake
add_subdirectory(fuse-mqtt)
target_link_libraries(my_app PRIVATE fuse_mqtt::fuse_mqtt)
```

After `cmake --install`, or from the Nix package:

```cmake
find_package(fuse_mqtt REQUIRED)
target_link_libraries(my_app PRIVATE fuse_mqtt::fuse_mqtt)
```

With Nix flakes:

```nix
inputs.fuse-mqtt.url = "path:/path/to/fuse-mqtt";
# buildInputs = [ fuse-mqtt.packages.${system}.default ];
```

### A complete program

```cpp
#include <fuse-mqtt/client.hpp>

int main() {
    boost::asio::io_context io;

    fusemqtt::ClientOptions options;
    options.host = "broker.local";
    options.client_id = "sensor-17";
    options.outbound_slots = 512;      // up to 512 queued messages...
    options.outbound_slot_size = 256;  // ...of up to 256 bytes each: 128 KiB, fixed
    options.overflow = fusemqtt::OverflowPolicy::DropOldest;

    fusemqtt::ClientCallbacks callbacks;
    callbacks.on_connect = [](bool session_present) { /* connected */ };
    callbacks.on_message = [](const fusemqtt::Message& m) {
        // m.topic and m.payload point into the receive buffer: no copy, no
        // lock, valid until this call returns. m.tag says which
        // subscription matched.
    };

    auto client = fusemqtt::TcpClient::create(io, options, callbacks);
    client->subscribe("commands/sensor-17/#", 1, /*tag=*/1);
    client->start();
    client->publish("telemetry/sensor-17", "21.5", 1);

    io.run();
}
```

More examples:

- [`examples/consumer/`](examples/consumer/main.cpp): publishes one message
  and prints what comes back; also shows how to build against an installed
  copy.
- [`src_app/`](src_app/main.cpp): a command-line publisher and subscriber.
- [`ports/cortex-m4/`](ports/cortex-m4/main.cpp): firmware for a
  microcontroller with no OS.

## Usage

### Publishing

```cpp
fusemqtt::PublishResult r = client->publish("topic", payload, /*qos=*/1, /*retain=*/false);
if (!fusemqtt::queued(r)) { /* see the table */ }
```

`payload` may be a `std::string_view` or a `std::span<const std::uint8_t>`.
The message is encoded into a queue slot at once, so the caller's buffer can
be reused as soon as `publish` returns. `publish` may be called from any
thread.

| Result | Meaning |
|---|---|
| `Queued` | Accepted. |
| `QueuedDroppedOldest` | Accepted; the oldest queued message was dropped to make room (`DropOldest`). |
| `Rejected` | The queue is full and the policy is `RejectNew`. |
| `TooLarge` | The encoded message is larger than `outbound_slot_size` (or the broker's Maximum Packet Size). |
| `InvalidTopic`, `InvalidQoS` | Wildcards in the topic, or QoS 2. |
| `Stopped` | `stop()` was called. |
| `WouldDeadlock` | `Block` policy, full queue, called on the `io_context` thread. |
| `QoSNotSupported`, `RetainNotSupported` | MQTT 5: the broker does not allow it. |
| `PropertiesNotSupported`, `InvalidProperties` | MQTT 5 options given to a 3.1.1 client, or invalid. |

To deliver everything before exiting:

```cpp
client->wait_until_drained(std::chrono::seconds { 10 });  // not on the io_context thread
client->stop();                                          // sends DISCONNECT
```

### Subscribing and receiving

```cpp
client->subscribe("sensors/+/temperature", /*qos=*/1, /*tag=*/42);
client->unsubscribe("sensors/+/temperature");
```

Subscriptions may be made before or after `start()`; they are sent when
connected and restored automatically if the broker loses the session. Each
`Message` carries the `tag` of the first subscription that matched, so you
can dispatch on a number instead of comparing topic strings.

`on_message` receives views into the receive buffer: `m.topic`,
`m.payload` (or `m.payload_view()` as a string), and in MQTT 5 the
properties. They are valid until the callback returns; copy anything you
need to keep. Incoming messages larger than `receive_buffer_size` are
skipped (and acknowledged if QoS 1) without dropping the connection.

Callbacks (all optional):

| Callback | When |
|---|---|
| `on_connect(bool session_present)` | Connected and CONNACK accepted. |
| `on_connection_lost(error_code)` | A connection, or an attempt to connect, ended. The client reconnects by itself. |
| `on_message(const Message&)` | A message arrived. |
| `on_suback(tag, filter, granted)`, `on_subscribe_result(tag, filter, code)` | The broker answered a subscription. |
| `on_unsubscribe_result(filter, code)` | The broker answered an unsubscribe. |
| `on_publish_refused(topic, reason)` | MQTT 5: the broker refused a message, or its limits forbid one already queued. |

### Threading

- One thread runs the `io_context`; callbacks run on that thread and may
  call back into the client.
- `publish`, `subscribe`, `unsubscribe`, `stats` and `stop` may be called
  from any thread.
- The views in a `Message` need no locking: the receive buffer is not
  written while `on_message` runs (a test checks this while the callback
  publishes, subscribes and stalls). Do not hand them to another thread;
  copy instead.
- `wait_until_drained` must not be called on the `io_context` thread.
- With the `Block` policy, `publish` waits for room; on the `io_context`
  thread it cannot wait, so it returns `WouldDeadlock`.

### Memory and overflow

The client allocates once, at construction:

| What | Size |
|---|---|
| Outbound queue | `outbound_slots × outbound_slot_size` |
| Receive buffer | `receive_buffer_size` (larger incoming messages are skipped) |
| Subscription table | `max_subscriptions × max_filter_length` |
| MQTT 5 topic aliases (if enabled) | `(topic_aliases_out + topic_aliases_in) × topic_alias_length` |
| Packet id map | 8 KiB |
| Asio handler memory | 4 × 1 KiB |
| TLS write staging buffer (TLS only) | 16 KiB |

Choose `outbound_slots` for the longest outage you need to ride out: at one
message a second, 3,600 slots hold an hour. Reconnecting performs a DNS
lookup, which allocates briefly; memory use does not grow.

When the queue is full:

| Policy | Effect |
|---|---|
| `DropOldest` (default) | The oldest message not being written is dropped; `publish` returns `QueuedDroppedOldest`. |
| `RejectNew` | The new message is refused; `publish` returns `Rejected`. |
| `Block` | `publish` waits until there is room or the client stops. |

### TLS

```cpp
boost::asio::ssl::context ctx { boost::asio::ssl::context::tls_client };
ctx.set_verify_mode(boost::asio::ssl::verify_peer);
ctx.set_default_verify_paths();          // or ctx.load_verify_file("ca.pem")
auto client = fusemqtt::TlsClient::create(io, options, callbacks, ctx);
```

The broker's certificate must be trusted by `ctx` and match
`options.host`; tests check that a wrong host name or an unknown CA is
refused. The context must outlive the client.

Over TLS, fuse-mqtt and Asio still allocate nothing after connecting, but
OpenSSL 3 allocates and frees a few small blocks per TLS record (about 2.4
per message in the tests). Heap use does not grow. To remove those
allocations too, install the OpenSSL pool at the start of `main`, before
anything uses OpenSSL:

```cpp
#include <fuse-mqtt/openssl_pool.hpp>

int main() {
    if (!fusemqtt::openssl_pool::install())   // false: OpenSSL was already in use
        return 1;
    // ...
}
```

The pool sets OpenSSL's allocator to one that keeps freed blocks on
per-size free lists (32 to 1024 bytes, at most 64 KiB per size by default).
The handshake fills them with exactly the blocks the record layer reuses, so
no allocations are made after connecting; a test checks this at the `malloc`
level over 20,000 messages and across reconnects. It is off by default
because it is process-wide: it applies to every OpenSSL user in the process
and must be installed before OpenSSL's first allocation.
`openssl_pool::stats()` shows how many requests still reach `malloc`.

### MQTT 5

```cpp
options.protocol = fusemqtt::Protocol::V5;     // default: Protocol::V311
options.session_expiry_interval = 3600;        // unset: 0 with clean_session, else never
options.topic_aliases_out = 8;                 // optional: repeated topics as 2-byte aliases

const fusemqtt::codec::v5::UserProperty units[] { { "unit", "C" } };
fusemqtt::PublishOptions po;
po.message_expiry = 300;                       // dropped unsent if still queued after 5 minutes
po.content_type = "text/plain";
po.user_properties = units;
client->publish("sensors/temp", "21.5", 1, false, po);

callbacks.on_message = [](const fusemqtt::Message& m) {
    auto type = m.content_type();              // std::optional<std::string_view>
    m.for_each_user_property([](std::string_view name, std::string_view value) { /* ... */ });
};
callbacks.on_publish_refused = [](std::string_view topic, std::uint8_t reason) { /* e.g. 0x87 not authorized */ };
```

The memory and allocation guarantees are the same as for 3.1.1, and every
integration test runs under both protocols. With MQTT 5 the client:

- **obeys the broker's CONNACK limits.** Receive Maximum caps the QoS 1
  messages in flight. Once Maximum Packet Size, Maximum QoS and Retain
  Available are known, `publish` refuses messages that break them, and
  messages queued earlier are dropped unsent and reported to
  `on_publish_refused`. Server Keep Alive is applied, and an identifier the
  broker assigns is reused on reconnect.
- **states its own limits:** Maximum Packet Size (`receive_buffer_size`),
  `receive_maximum` if set, and `topic_aliases_in`. A broker that exceeds
  them is disconnected.
- **reports reason codes.** A refused CONNACK or a DISCONNECT from the
  broker reaches `on_connection_lost` as an error in `reason_category()`;
  PUBACK errors go to `on_publish_refused`; SUBACK and UNSUBACK codes to
  `on_subscribe_result` and `on_unsubscribe_result`.
- **counts Message Expiry down** while a message is queued or spooled, and
  drops it unsent once it expires (`stats().dropped_expired`).
- **uses topic aliases if enabled.** Outgoing aliases are applied as each
  message is written, so queued messages are never re-encoded; incoming
  aliases resolve into a fixed table.

`$share/...` shared subscriptions work as plain filters.

### Disk spool (optional)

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
connects; after a crash some may be delivered twice, as QoS 1 allows.
`sync` decides durability: `None` survives a crash of the process,
`EveryWrite` a power cut too, and `Periodic` loses at most `sync_interval`
of messages to a power cut.

Trade-offs: memory and the no-allocation guarantee are unchanged, but
`publish` now waits for the disk (and for each flush with `EveryWrite`).
The overflow policy also applies when the spool is full; in `WriteAhead`,
`DropOldest` cannot drop messages already being sent, so it rejects
instead. The file uses the host's byte order.

### Statistics

`client->stats()` returns a `ClientStats` snapshot, safe from any thread.
Among its counters:

| Field | Meaning |
|---|---|
| `queued`, `capacity` | Messages held now, out of `outbound_slots`. |
| `enqueued`, `acked`, `resent` | Accepted, acknowledged (QoS 1), re-sent after reconnecting. |
| `dropped_overflow`, `rejected`, `too_large` | Lost to the overflow policy, refused, too big. |
| `dropped_on_disconnect` | QoS 0 messages being written when a connection dropped. |
| `received`, `skipped_oversize` | Incoming messages, and those too large for the receive buffer. |
| `connects`, `connection_losses` | Connections established, and established connections lost. |
| `publish_refused`, `dropped_by_limits`, `dropped_expired` | MQTT 5 refusals, limits and expiry. |
| `spool_*` | Disk spool contents, recoveries, drops and I/O errors. |
| `server_*`, `keep_alive_seconds` | The limits the broker announced, and the keep alive in effect. |

## Without Asio: the core

Everything MQTT lives in [`include/fuse-mqtt/core/`](include/fuse-mqtt/core):
the codecs, topic matching, the outbound queue, the subscription table and
`core::Session`, the protocol engine (connect, keep alive, reconnect
backoff, QoS 1 resend, subscription restore, MQTT 5 limits, topic aliases,
Message Expiry). The core does no I/O and uses no heap, exceptions, RTTI,
threads, atomics or platform headers; the only Boost it uses is Fusion. A
test enforces this on every build.

`Client` is the session driven by Boost.Asio. Two other drivers ship with
the library.

### SocketClient: POSIX sockets

[`sockets.hpp`](include/fuse-mqtt/sockets.hpp) runs the session over POSIX
sockets with `poll()`, on one thread, without Asio or OpenSSL. It suits
programs with their own event loop and small Linux systems.

```cpp
#include <fuse-mqtt/sockets.hpp>

struct App final : fusemqtt::core::SessionEvents {   // results, on your thread
    void on_connect(bool session_present) override { /* ... */ }
    void on_message(const fusemqtt::Message& m) override { /* m.topic, m.payload */ }
};

int main() {
    App app;
    fusemqtt::SocketClient::Options o;
    o.host = "broker.local";
    o.session.client_id = "sensor-17";           // session strings are views: keep them alive
    fusemqtt::SocketClient client { o, app };    // allocates its memory once, here

    client.session().subscribe("commands/#", 1);
    client.start();
    const std::uint8_t reading[] = { '2', '1', '.', '5' };
    for (;;) {
        client.run_for(std::chrono::seconds { 1 });   // connect, read, write, keep time
        client.session().publish("telemetry/sensor-17", reading, 1, false, client.now());
    }
}
```

`client.fd()` and `session().next_deadline()` let you fold it into an
existing `poll` or `epoll` loop instead. It passes its own integration
tests against mosquitto for both protocols: QoS 0 and 1, no allocations
after connect, QoS 1 across a broker restart, reconnecting, and keep alive.

### Microcontrollers

[`ports/cortex-m4/`](ports/cortex-m4) is example firmware for a Cortex-M4
with no OS: startup code, a linker script for an STM32F407-class part, and
a main loop that drives the session through a few board functions
([`board.hpp`](ports/cortex-m4/board.hpp)) that lwIP, a modem's AT sockets
or a vendor SDK can provide. It builds with Arm's `arm-none-eabi-gcc` and
newlib-nano (`nix build .#cortex-m4`).

Size of fuse-mqtt in that firmware (`-Os`; the firmware minus a baseline
without MQTT):

| | Flash | RAM |
|---|--:|--:|
| MQTT 3.1.1 only (`FUSE_MQTT_CORE_V5=0`) | 12,428 B | 13,828 B |
| MQTT 3.1.1 and 5 | 25,836 B | 13,828 B |

RAM is the session object (9,192 B, of which 8 KiB is the packet id map:
ids cycle through all 65,535 values so a late acknowledgement can never
match a newer message) plus its memory block, here 4,608 B for 8 outbound
slots of 256 bytes, a 1 KiB receive buffer and 4 subscriptions. The block
scales with those options. Defining `FUSE_MQTT_CORE_V5=0` compiles MQTT 5
out. The core's tests also run on 32-bit ARM under qemu.

### Porting to a new platform

A port is one loop. The session measures the memory it needs, and takes it
from a block you provide:

```cpp
#include <fuse-mqtt/core/session.hpp>
using namespace fusemqtt;

struct App final : core::SessionEvents {
    void on_message(const Message& m) override { /* m.topic, m.payload */ }
};

core::Block<4608> memory;               // static: no heap anywhere
App app;
core::NullLock lock;                    // one thread; pass a mutex type to publish from others

int main() {
    core::SessionOptions o;             // strings are views
    o.client_id = "sensor-1";
    o.outbound_slots = 8;               // the options that size the block
    o.outbound_slot_size = 256;
    o.receive_buffer_size = 1024;
    o.max_subscriptions = 4;
    o.max_filter_length = 64;
    o.max_pending_acks = 8;
    o.max_write_batch = 4;
    if (core::Session<>::memory_needed(o) > sizeof memory.bytes)
        return 1;                       // make the block bigger
    static core::Session<> session { o, memory.span(), app, lock };
    if (session.error() != core::ConfigError::None)
        return 1;
    session.start(/*now=*/1);
    // ... the loop below
}
```

Then drive it with your connection and a millisecond clock:

| When | Do |
|---|---|
| `session.take_connect_request()` is true | Open a TCP connection; then `transport_connected(now)`, or `transport_closed(now)` if it fails. |
| `session.wants_read()` | Receive into `read_space()`, then `received(n, now)`. |
| `session.write_buffers(now)` is not empty | Send them, any number of bytes at a time, then `wrote(n, now)`. |
| The connection fails | `transport_closed(now)`. |
| `session.epoch()` has changed | Close the connection. |
| Always | `tick(now)` at least every 100 ms, or at `next_deadline()`. |

Publish and subscribe with `session.publish(...)` and
`session.subscribe(...)`. Results arrive through `SessionEvents`.
[`ports/cortex-m4/main.cpp`](ports/cortex-m4/main.cpp) and
[`sockets.hpp`](include/fuse-mqtt/sockets.hpp) are complete examples of this
loop.

## How the guarantees are tested

Each claim above has a test. The integration tests start a private
mosquitto and run twice, once per protocol version.

| Claim | Tested by |
|---|---|
| No heap allocations after connect | Every `malloc` in the process counted while thousands of messages flow: Asio client, TLS with the pool, write-ahead spool, sockets client |
| Memory does not grow during an outage | Live heap tracked while the broker is down and the queue overflows |
| QoS 1: nothing lost | Broker restarted gracefully, and killed with SIGKILL mid-stream, over TCP and TLS; every message acknowledged |
| Dead links are detected | A proxy black-holes the connection; the client notices and reconnects. The keep-alive tests fail if pings are disabled |
| Poor networks are handled | Added latency and tiny fragments through a proxy |
| Subscriptions survive | The broker loses the session; subscriptions are restored |
| Message views stay valid | The callback publishes, subscribes and stalls while the buffer is checked |
| Spool durability | The client restarted, and the process killed, with messages in flight |
| TLS verification | A wrong host name and an untrusted CA are refused |
| MQTT 5 behaviour | Limits, reason codes, aliases, expiry and properties against mosquitto, plus a scripted broker for misbehaviour |
| Stability under faults | A soak test injecting random faults (drops, black holes, slow links, broker restarts and kills) checks that heap and file descriptors stay flat. It runs for as long as you set; it has so far been run for minutes, not days |
| Parser robustness | Four libFuzzer targets (codec, client, spool, session) under AddressSanitizer and UBSan |
| The core is MCU-safe | A check rejects any non-core include, and any heap, exception, RTTI, thread or atomic symbol in a `-fno-exceptions -fno-rtti` build |
| Portability | Tests run on x86-64, and on aarch64 and 32-bit ARM under qemu; the Cortex-M4 firmware links with no heap or exception code |

Not yet covered: the Cortex-M4 firmware is built and measured but has not
run on real hardware or against a broker, the soak test has not been run
for days, and the library has no production deployments yet.

## Performance

Against Boost.MQTT5 on the same machine and broker (100,000 messages of 64
bytes over loopback, median of three runs):

| | fuse-mqtt | Boost.MQTT5 |
|---|--:|--:|
| QoS 0 throughput | 527k msgs/s | 407k–467k msgs/s |
| QoS 1 throughput | 115k msgs/s | 37.9k–38.7k msgs/s |
| Heap allocations per message | 0 | 13–18 |
| Heap growth during a broker outage | 0 (fixed queue; oldest dropped and counted) | about 32 MiB |

The 3.0 client, rebuilt on the portable core, is as fast as 2.0. Full
results, including TLS, MQTT 5, 1 KiB payloads and the method, are in
[BENCHMARKS.md](BENCHMARKS.md).

## Design

```
include/fuse-mqtt/
├── core/                 portable: no heap, exceptions, threads or OS
│   ├── session.hpp       the MQTT engine (no I/O)
│   ├── codec.hpp         MQTT 3.1.1 packets
│   ├── codec5.hpp        MQTT 5 packets and properties
│   ├── wire.hpp          Boost.Fusion serialization
│   ├── outbound_queue.hpp, subscription_table.hpp, packet_ids.hpp, topic.hpp
│   └── arena.hpp         memory from one caller-provided block
├── client.hpp            Client<Transport>: the session on Boost.Asio
├── sockets.hpp           SocketClient: the session on POSIX sockets
├── transport.hpp         TCP and TLS transports
├── spool.hpp             optional disk spool
└── openssl_pool.hpp      optional allocation-free OpenSSL
ports/cortex-m4/          microcontroller example firmware
```

**Packets are serialized with Boost.Fusion.** Each packet body is a struct
of views listing its fields in wire order:

```cpp
struct Publish {                          // MQTT 3.1.1 PUBLISH body
    std::string_view topic;               // 2-byte length, then the bytes
    wire::Gated<std::uint16_t> packet_id; // only at QoS 1 and 2
    wire::Rest payload;                   // the rest of the packet
};
BOOST_FUSION_ADAPT_STRUCT(Publish, topic, packet_id, payload)
```

One generic walk counts the bytes, writes them, or reads them back as views
into the received packet, so nothing is copied or allocated. MQTT 5
property sets are associative Fusion structs keyed by property identifier;
a table gives each property's wire type.

**The session does no I/O.** It takes bytes, time and connection events,
and gives back buffers to write, a timer deadline and events. That makes it
testable with scripted bytes and a fake clock, and portable to any network
stack. Writes are scatter-gather: queued messages are sent straight from
their slots, without copying.

See [ROADMAP.md](ROADMAP.md) for the history of design decisions and what is
planned.

## Building and testing

With Nix, everything is pinned:

```sh
nix develop               # shell with compilers, Boost, Catch2, mosquitto
nix build                 # build and run every test, including against mosquitto
nix flake check           # everything below, plus the example consumer
nix build .#aarch64       # cross-compile for aarch64, tests under qemu
nix build .#core-armv7    # the core's tests on 32-bit ARM, under qemu
nix build .#cortex-m4     # the Cortex-M4 firmware; result/sizes.md has its size
nix build .#fuzz          # build and briefly run the four fuzzers
```

Without Nix (integration tests need `mosquitto` on `PATH`):

```sh
cmake -B build -G Ninja -DFUSE_MQTT_ENABLE_TESTING=ON
cmake --build build
ctest --test-dir build
```

| CMake option | Effect |
|---|---|
| `FUSE_MQTT_ENABLE_TESTING` | Unit and integration tests. |
| `FUSE_MQTT_CORE_ONLY` | Only the core and its tests: no Asio, OpenSSL or threads. |
| `FUSE_MQTT_BUILD_APP` | The `src_app` command-line example. |
| `FUSE_MQTT_BUILD_BENCHMARK` | The comparison with Boost.MQTT5 (part of Boost). |
| `FUSE_MQTT_BUILD_FUZZERS` | libFuzzer targets (Clang). |
| `ENABLE_SANITIZER_ADDRESS`, `ENABLE_SANITIZER_UNDEFINED_BEHAVIOR` | Sanitizers. |

CTest runs the integration tests once per protocol; to run them directly,
set `FUSE_MQTT_PROTOCOL=5` (or `311`). The soak test is hidden from the
default run: `FUSE_MQTT_SOAK_SECONDS=3600 fuse_mqtt_integration_tests
'[soak]'`. For a longer fuzzing run: `result/bin/fuzz_session
-max_total_time=3600 corpus-dir fuzz/corpus/session`.

## Limitations

- QoS 2 is not supported.
- MQTT 5 enhanced authentication (AUTH) and subscription identifiers are not
  supported.
- No WebSocket transport.
- No TLS on microcontrollers yet: the core runs there, but the example
  transport is plain TCP.
- One topic filter per SUBSCRIBE packet.
- The spool file is not portable between machines of different byte order.

## Contributing

Contributions are welcome. Before sending a change:

1. Run `nix flake check`, or at least the unit and integration tests for
   both protocols. CI runs every flake check on each pull request, on x86-64
   and natively on aarch64.
2. Add a test for any behaviour you add or fix. A claim in this README
   needs a test that would fail without it.
3. Keep the guarantees: no allocations after connect, fixed memory, and
   nothing in `include/fuse-mqtt/core/` that the core-rules test rejects.
4. Keep optional features (spool, OpenSSL pool, topic aliases) off by
   default.
5. Format with the repository's `.clang-format`.

## Security

If you find a vulnerability, for example a packet that crashes the client
or makes it allocate, please report it privately to the maintainer rather
than in a public issue, with the bytes or steps that reproduce it. The
fuzzers in `fuzz/` are a good starting point for reproducing parser issues.

## License

Copyright 2026 murdoa.

Licensed under the [Apache License, Version 2.0](LICENSE). Unless you state
otherwise, any contribution you submit for inclusion in this project is
licensed under the same terms, without additional conditions (section 5 of
the license).
