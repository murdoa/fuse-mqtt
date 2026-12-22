# fuse-mqtt roadmap

## Goal: fuse-mqtt 1.0

An Asio-based MQTT 3.1.1 client for long-running devices, with a **hard,
up-front memory bound** and **zero heap allocations after connect**, that
publishes and subscribes correctly through broker restarts and bad links.

## Definition of done

Every item is enforced by a test, not by intent.

1. **Zero allocations after connect.** A test replaces global `operator new`,
   connects, then publishes 10k messages (QoS 0 and 1) and receives 10k
   messages on subscribed topics; the allocation count must stay at 0.
2. **Known memory ceiling.** All memory is sized at construction: outbound pool
   (slots × slot size), one fixed receive buffer, a fixed subscription table
   (max filters × max filter length). Nothing grows while the broker is down.
3. **Chosen overflow policy.** When the outbound pool is full the caller's
   policy applies: drop-oldest, reject-new, or block. Drops are counted and
   reported.
4. **QoS 1 publish correctness.** Unacked messages are resent with DUP set after
   reconnect; session-present is honoured; packet ids wrap safely; no message
   lost or double-acked.
5. **Subscribe.**
   - SUBSCRIBE / SUBACK / UNSUBSCRIBE / UNSUBACK at max QoS 0 or 1 (the broker
     then never sends QoS 2 to us).
   - Incoming messages are delivered as non-owning `string_view` / `span`
     valid for the duration of the callback.
   - `+` / `#` wildcard dispatch without allocation.
   - Incoming QoS 1 messages are PUBACKed.
   - Messages larger than the receive buffer are skipped (bytes drained, counter
     incremented) without dropping the connection.
   - Subscriptions are restored on reconnect when the session was not kept.
6. **Integration tests in `nix build`.** Against a real mosquitto: connect,
   publish, subscribe/receive, broker kill and restart mid-stream, and a shaped
   bad link.
7. **Measured.** Throughput and memory figures recorded alongside Boost.MQTT5
   doing the same job.

## Non-goals

QoS 2, MQTT 5, WebSockets, bare-metal microcontrollers. If you need these,
use Boost.MQTT5.

## Status

The client was rebuilt around fixed-size parts (M2 to M5 landed together):

| Part | File |
|---|---|
| MQTT 3.1.1 encoder/decoder on spans | `include/fuse-mqtt/core/codec.hpp` |
| Boost.Fusion serialization the codecs are built on | `include/fuse-mqtt/core/wire.hpp` |
| Topic validation and `+`/`#` matching | `include/fuse-mqtt/core/topic.hpp` |
| Outbound queue, overflow policies, QoS 1 state | `include/fuse-mqtt/core/outbound_queue.hpp` |
| Packet id allocator | `include/fuse-mqtt/core/packet_ids.hpp` |
| Subscription table | `include/fuse-mqtt/core/subscription_table.hpp` |
| Fixed memory for Asio handlers | `include/fuse-mqtt/handler_memory.hpp` |
| TCP and TLS transports | `include/fuse-mqtt/transport.hpp` |
| Client | `include/fuse-mqtt/client.hpp` |

Definition-of-done items 1 to 6 are enforced by `tests/integration/test_client.cpp`,
which `nix build` runs against mosquitto.

## Milestones

- [x] **M1 Measure.** Allocation-counting test and mosquitto integration
      harness. These report the current state; failures are expected.
      Baseline (legacy client, 10k publishes, 14-char topic):
      QoS 0 had 0 allocations per publish, but only because of a non-owning
      payload and the small-string optimisation (longer topics allocate).
      QoS 1 had 1.00 allocations per publish, and the 10-slot pool overwrote
      unacknowledged messages, losing them. The legacy write path also
      serializes every packet into one shared buffer while earlier writes
      may still be in flight.
- [x] **M2 Zero-copy publish.** Serialize PUBLISH straight into a pool slot
      (one copy, no `std::string`, no owning payload).
- [x] **M3 QoS 1 correctness.** Resend with DUP on reconnect; session present.
- [x] **M4 Subscribe.** Packets, fixed subscription table, wildcard matching,
      receive buffer, oversize skipping, resubscribe on reconnect.
- [x] **M5 Overflow policies** and drop and oversize reporting.
- [x] **M6 Cleanup.** Remove `messagepool` v1, CLI arguments for `src_app`,
      stop forcing `-O3`, remove GCC 8 workarounds (`-fconcepts`, tcb_span).
- [x] **M7 Benchmark** against Boost.MQTT5 and record the results here.
      See [BENCHMARKS.md](BENCHMARKS.md). With every message delivered and
      the same 4,096-message window: QoS 1 about 2.5 to 3 times faster,
      QoS 0 roughly even (ranges overlap), 0 allocations per message
      (counted at the malloc level) against 13 to 18, and no heap growth.

## After 1.0

Agreed 2026-12-21, in this order:

1. [x] Remove legacy code no longer used by the client (the old serializer
       and containers). A differential test showed the new codec produces
       identical bytes before the old one was removed.
2. [x] Make it consumable: header-only `fuse_mqtt::fuse_mqtt` CMake target,
       `find_package(fuse_mqtt)`, version 1.0.0, README, and
       `examples/consumer` built both ways by `nix flake check`.
3. [x] TLS integration tests: round trip, wrong host name, untrusted CA,
       broker SIGKILL. The allocation counter now hooks `malloc`, so
       allocations inside C libraries are seen. Over TLS, C++ code makes no
       allocations; OpenSSL makes about 2.4 short-lived ones per message,
       with no heap growth.
4. [x] Fuzz the codec and the whole client (fed bytes as if from a broker)
       with libFuzzer under ASan and UBSan; `nix flake check` runs both from
       the committed corpus. Found: PUBLISH topic names from the broker were
       not validated, so a NUL or wildcard reached the callback. Now a
       protocol error, as MQTT 3.1.1 requires.
5. [x] Soak test (`[soak]`, hidden; `FUSE_MQTT_SOAK_SECONDS`): rounds of QoS 1
       traffic, each with a random fault (link drop, black hole, slow link,
       broker restart, broker SIGKILL). Checks every message is acknowledged
       and delivered, and that heap, file descriptors and packet ids return
       to their starting level after every round. A 30-minute run: 1,748
       rounds, 4,588,098 messages all acknowledged, fds 16 to 16, heap within
       1 KiB of its starting level.
6. [x] aarch64: `nix build .#aarch64` cross-compiles and runs the whole test
       suite under qemu user-mode emulation (also a flake check on x86_64).
7. [x] Optional disk spool (`include/fuse-mqtt/spool.hpp`): a fixed-size
       ring file in Overflow or WriteAhead mode, with CRC-checked records and
       recovery that discards torn writes. Off by default; when on, memory
       and allocation guarantees still hold (tested), and tests cover an
       outage longer than memory, a client restart, a real process crash
       (fork and `_exit`), and full-spool policies. Fuzzed with random file
       damage. Found while testing: messages moved in from the spool after
       a PUBACK were not written until the next keep-alive.

8. [x] Optional zero allocations over TLS (`include/fuse-mqtt/openssl_pool.hpp`).
       Every per-record OpenSSL allocation was traced to `WPACKET_init`
       in the record layer (no option avoids it). `openssl_pool::install()`
       sets OpenSSL's allocator to size-class free lists that recycle freed
       blocks, bounded per class. A separate test binary installs it before
       OpenSSL starts and checks 0 `malloc` calls over 20,000 TLS messages,
       and that reconnecting gives every block back. Off by default because
       it is process-wide. A fixed arena was tried first and rejected:
       OpenSSL's long-lived blocks (about 10,000 at start-up) filled it.
9. [x] TLS benchmark against Boost.MQTT5 (`--tls`, `--openssl-pool`), recorded
       in BENCHMARKS.md: QoS 1 about 2.4 to 2.6 times faster, QoS 0 roughly
       even; with the pool, 0 allocations per message against 13 to 22.

## Goal: MQTT 5 (fuse-mqtt 2.0)

Agreed 2026-12-22. MQTT 5 as a second protocol version, chosen per client
(`ClientOptions::protocol`, default 3.1.1), with **the same guarantees**: a
fixed memory footprint sized at construction, zero heap allocations after
connect, and every claim enforced by a test. The aim is the MQTT 5 features
that matter on a device, not the whole specification.

### Definition of done

1. **Codec.** Every MQTT 5 packet the client sends or receives is encoded and
   decoded with properties, read through non-owning views (no copies, no
   allocation). Malformed properties (duplicates, wrong type, bad lengths)
   are protocol errors. Fuzzed.
2. **Connect and limits.** The client sends Receive Maximum and Maximum
   Packet Size (from its receive buffer), and honours what the CONNACK says:
   Receive Maximum (inflight limit), Maximum Packet Size (larger publishes
   are refused or dropped, counted), Maximum QoS, Retain Available, Topic
   Alias Maximum, Server Keep Alive, Assigned Client Identifier, Session
   Expiry. A rejected CONNACK's reason code is reported.
3. **Reason codes.** PUBACK, SUBACK, UNSUBACK and DISCONNECT reason codes
   reach the caller (callback or stats). A DISCONNECT from the broker is
   handled and reported, then reconnect proceeds as usual.
4. **Sessions.** Session Expiry Interval replaces clean session; QoS 1
   messages and subscriptions survive a reconnect as in 3.1.1.
5. **Message properties.** Publish with Message Expiry, Content Type,
   Payload Format, Response Topic, Correlation Data and user properties.
   Received messages expose the same as views, user properties through an
   iterator over the raw bytes.
6. **Topic aliases.** Outgoing: a fixed-size alias table, used within the
   broker's Topic Alias Maximum. Incoming: a fixed table of the size the
   client advertises, with topics copied into fixed storage.
7. **Both versions tested.** The integration suite runs against mosquitto for
   3.1.1 and 5, including the zero-allocation tests (TCP, TLS with the pool,
   spool), broker restart and kill, bad links and the soak test. aarch64
   under qemu as well.
8. **Measured like for like.** The benchmark compares fuse-mqtt and
   Boost.MQTT5 both speaking MQTT 5.

Out of scope unless asked for: QoS 2, enhanced authentication (AUTH packets;
the client disconnects if the broker starts it), subscription identifiers,
request/response helpers beyond passing the properties through, will delay
beyond passing the property through, WebSockets. Shared subscriptions work as
plain filters (`$share/...`) without special handling.

### Milestones

- [x] **V1 Codec:** properties reader and writer; MQTT 5 CONNECT, CONNACK,
      PUBLISH, PUBACK, SUBSCRIBE (options byte), SUBACK, UNSUBSCRIBE,
      UNSUBACK, DISCONNECT, AUTH (decode only). Unit tests from hand-written
      byte vectors; codec fuzzer covers both versions.
      Done 2026-12-22: `include/fuse-mqtt/core/codec5.hpp`. One table drives
      property checks (identifier known, allowed in that packet, type,
      length, range, duplicates); decoders return views only. Encoders share
      one body function for sizing and writing, so the two cannot disagree.
      The fuzzer's MQTT 5 mode re-encodes every accepted PUBLISH and checks
      the result decodes to the same message and re-encodes to the same
      bytes: 13 million inputs, no failures.
- [x] **V2 Client core:** `ClientOptions::protocol`; connect, publish,
      subscribe and receive over MQTT 5; CONNACK limits honoured; reason
      codes reported; broker DISCONNECT handled. Existing integration suite
      parameterised over both versions.
      Done 2026-12-22. One client, switched at run time; only encoding,
      decoding and the handling of CONNACK, acks and DISCONNECT differ.
      Server Keep Alive and an assigned client identifier are used; the
      other CONNACK limits are recorded in stats (enforced in V3). Reason
      codes: refused CONNACK and broker DISCONNECT as errors in
      `reason_category()`, `on_publish_refused`, `on_subscribe_result`,
      `on_unsubscribe_result`. CTest runs both integration binaries under
      3.1.1 and 5 (`FUSE_MQTT_PROTOCOL`). New tests against mosquitto
      (limits, takeover DISCONNECT, refused CONNACK and publish, session
      resumed with an assigned id) and against `ScriptBroker`, a scripted
      in-process broker for what mosquitto will not do (refused SUBACK,
      UNSUBACK codes, AUTH, unoffered topic alias, malformed properties,
      the bytes of CONNECT, SUBSCRIBE and PUBLISH). The client fuzzer runs
      both versions; it found an undefined `memcpy` from a NULL topic for a
      refused PUBACK with an unknown packet id (fixed, input kept).
- [x] **V3 Flow control and sizes:** Receive Maximum both ways; Maximum
      Packet Size both ways; Maximum QoS and Retain Available enforced.
      Done 2026-12-22. The queue counts QoS 1 messages in flight and stops
      at the broker's Receive Maximum (order kept: later QoS 0 messages
      wait too). Messages the CONNACK forbids (too large, QoS, retain) are
      refused by `publish()` once the limits are known
      (`TooLarge`, `QoSNotSupported`, `RetainNotSupported`); ones queued
      before are dropped unsent and reported through `on_publish_refused`
      with the reason (0x95, 0x9B, 0x9A) and `stats().dropped_by_limits`.
      The client sends Maximum Packet Size = `receive_buffer_size` and,
      if set, `receive_maximum`; a broker exceeding it is disconnected
      (0x93). Tests: queue unit tests; scripted-broker tests for each
      limit; 2000 QoS 1 messages round trip through mosquitto with
      `max_inflight_messages 3`.
- [x] **V4 Properties and aliases:** publish options and received message
      properties; Session and Message Expiry; topic aliases both ways.
      Done 2026-12-22. `PublishOptions` (Message Expiry, Payload Format,
      Content Type, Response Topic, Correlation Data, user properties) is
      encoded into the slot once; 3.1.1 refuses it
      (`PropertiesNotSupported`). `Message::properties` is a view with
      accessors and `for_each_user_property`. Message Expiry is enforced
      client-side: an expired message is dropped unsent
      (`stats().dropped_expired`), and the interval sent is the time left,
      rewritten in place on every write. The spool stores properties and
      the expiry as a time, so both survive a restart; records without
      them keep the old layout and checksum. Outgoing aliases (`topic_aliases_out`, LRU within the
      broker's maximum) are applied at write time by scatter-gather around
      the unchanged slot, so resends after a reconnect need no re-encoding;
      incoming aliases (`topic_aliases_in`) resolve into a fixed table.
      Both are off by default. Tests: properties end to end through
      mosquitto; expiry countdown and drop; spool with properties and
      expiry across a restart; alias wire bytes (establish, reuse, LRU
      replacement); 900 aliased QoS 1 messages through mosquitto across
      two broker restarts; incoming alias resolution and misuse. The
      zero-allocation tests (TCP, spool) use aliases and properties in
      MQTT 5. Fuzzers cover aliases both ways and the layout and raw
      properties helpers.
- [x] **V5 Hardening:** client fuzzer over MQTT 5; zero-allocation tests (TCP,
      TLS + pool, spool) and soak in MQTT 5; aarch64.
      Done 2026-12-22.
      - Fuzzing: the client fuzzer has run both versions since V2, with
        aliases, properties and limits added in V3–V4. It found one bug, an
        undefined `memcpy` (fixed).
      - Integration: CTest runs the integration and OpenSSL-pool binaries
        under 3.1.1 and 5, on x86 and on aarch64 (qemu) in
        `nix flake check`.
      - Zero allocations: the tests (TCP, TLS with the pool, spool) hold in
        MQTT 5. The TCP and spool tests use topic aliases, message
        properties and Message Expiry.
      - Soak: the MQTT 5 soak uses topic aliases. It ran 900 s: 839 rounds of
        random faults, 2,126,160 QoS 1 messages published and all acked,
        558 reconnects, heap flat at 4.78 MB, fds 16 → 16. The 3.1.1 soak
        ran 600 s and passed as well.
- [x] **V6 Measured:** benchmark against Boost.MQTT5 in MQTT 5; README and
      BENCHMARKS updated.
      Done 2026-12-22. `fuse_mqtt_benchmark --mqtt5` (BENCHMARKS.md,
      "MQTT 5"; median of 5). Both libraries speaking MQTT 5:
      - Plain TCP: QoS 1 at 55.8k vs 22.7–23.3k msgs/s, and fuse-mqtt's
        3.1.1 rate in the same session is equal within noise.
      - TLS: QoS 1 at 30.3k vs 17.8–18.2k msgs/s; with the pool, 31.9k vs
        16.6–19.1k.
      - Allocations: fuse-mqtt makes 0 (2.4–2.8 per message from OpenSSL
        without the pool); Boost.MQTT5 makes 13–26 per message.
      - README documents MQTT 5.

## Boost.Fusion codec (merged 2026-12-22)

The project began with a Boost.Fusion serializer (2022) that the 1.0 rebuild
replaced with hand-written span codecs, because its packet structs owned
`std::string` copies. Fusion is back without giving anything
up: packet bodies are structs of views adapted with `BOOST_FUSION_ADAPT_STRUCT`
(`include/fuse-mqtt/core/wire.hpp`), and MQTT 5 property sets are associative
Fusion structs keyed by property identifier. The codec API is unchanged.

- Every packet in both protocols goes through Fusion: CONNECT, PUBLISH, PUBACK,
  SUBSCRIBE, UNSUBSCRIBE, PINGREQ, DISCONNECT out; CONNACK, PUBLISH, PUBACK,
  SUBACK, UNSUBACK, DISCONNECT, AUTH in. CONNACK and DISCONNECT properties are
  stored by key instead of a hand-written switch.
- Same bytes: a differential fuzzer ran the Fusion codec against the
  hand-written one (2.6 million inputs, ASan and UBSan, every encoder and
  decoder) with no difference. It caught a planted change to property order.
- Unit tests for the wire layer: `tests/test_wire.cpp`.
- Speed, codec alone (GCC `-O3`, calls not inlined into the loop): MQTT 5
  PUBLISH encoding 18.2 vs 22.9 ns, 3.1.1 PUBLISH encoding 9.4 vs 9.2 ns,
  3.1.1 PUBLISH decoding 16.4 vs 15.8 ns, short PUBACK decoding 3.9 vs 2.7 ns.
  The encode and decode entry points are `[[gnu::flatten]]`: without it GCC
  leaves part of the walk out of line and MQTT 5 is slower.
- End to end (benchmark, 7 alternating runs against master, 64 B): QoS 1
  113.4k vs 113.7k msgs/s (3.1.1) and 113.9k vs 113.0k (MQTT 5); QoS 0 within
  noise. 0 allocations per message, every message delivered.
- Integration suite (both protocols, zero allocations, TLS with the pool,
  spool) and `nix flake check` pass.

## Goal: MCU-ready core (fuse-mqtt 3.0)

Agreed 2026-12-22. Split the library into a **core** that runs anywhere,
including a microcontroller with no OS, and **adapters** that connect it to a
platform. The Linux client keeps its API, its guarantees and its speed; the
core gains a second home on bare-metal and RTOS targets. Packets stay
serialized with Boost.Fusion (`wire.hpp`).

### Definition of done

1. **Core rules.** Everything under `include/fuse-mqtt/core/` (codecs, wire
   layer, topic matching, packet ids, outbound queue, subscription table,
   session engine) builds with `-fno-exceptions -fno-rtti`, uses no heap at
   all (memory is a compile-time capacity or a buffer the caller hands in),
   no threads, mutexes or atomics, no `std::string` or `std::function`, and
   no headers from Asio, OpenSSL or POSIX. Boost is limited to Fusion. Errors
   are the library's own enum. A test compiles every core header under these
   flags and fails on any forbidden include.
2. **Session engine.** The MQTT logic now in `client.hpp` (connect, keep
   alive, QoS 1 resend and acks, subscriptions and restore, flow control,
   topic aliases, message expiry, both protocol versions) moves into a
   `Session` that does no I/O. It takes received bytes, the time, connection
   up/down and the caller's publish/subscribe calls, and gives back buffers
   to write, the next timer deadline and events. It handles partial writes
   (the stack accepts N bytes of a batch) and keeps write batching and
   scatter-gather. Unit-tested with scripted bytes and fake time; fuzzed.
3. **Linux client unchanged.** `Client<Transport>` is a thin Asio adapter on
   `Session` with the same public API. The whole integration suite passes for
   3.1.1 and 5 (zero allocations, TLS with the pool, spool, broker kill and
   restart, bad links, soak), and the benchmark shows no slowdown against
   2.0 (median of alternating runs).
4. **Builds for an MCU.** A `nix flake check` target cross-compiles the core
   and a small example with `arm-none-eabi-gcc` for Cortex-M4 (`-Os`,
   `-fno-exceptions -fno-rtti`, newlib-nano), links it, and records flash and
   RAM use in the README. MQTT 5 can be compiled out to save flash, and the
   size table shows both.
5. **32-bit clean.** The core's unit tests and the Session tests also run on
   32-bit ARM (armv7 under qemu), where `size_t` is 32 bits.
6. **A second adapter.** A plain-sockets adapter with no Asio (blocking or
   `poll()`, single thread, the API lwIP and Zephyr sockets also offer)
   drives `Session` and passes a core subset of the integration tests
   against mosquitto: connect, publish and subscribe at QoS 0 and 1, broker
   restart with QoS 1 resend, keep alive, zero allocations.

Out of scope unless asked for: a vendor SDK port (ESP-IDF, STM32Cube, Zephyr
module), TLS on the MCU (mbedTLS adapter), a flash-backed spool, MQTT-SN.
These build on the adapter interface once it exists.

### Milestones

- [x] **C1 Core cleanup:** move the platform-free headers to `core/`;
      constructors no longer throw (checked construction with an error
      result); caller-provided or fixed-capacity memory; own error enum (the
      Asio client maps it to `error_code`); the core-rules compile test.
      Done 2026-12-22: `include/fuse-mqtt/core/` holds the codecs, wire
      layer, topic matching, packet ids, outbound queue and subscription
      table; the old paths forward to it. Core parts take their memory from
      a `core::Arena` over a caller's block (the same code measures the size
      needed) and report bad sizes through `valid()`; the Linux
      `OutboundQueue`/`SubscriptionTable` own one heap block and keep
      throwing. `errc` and `core::Error` live in `core/errors.hpp`;
      `to_error_code()` maps them. `PacketIds` no longer uses `std::bitset`
      (it pulls in `<string>`). The `fuse_mqtt_core_rules` test checks every
      core include against an allowed list and the symbols of a
      `-fno-exceptions -fno-rtti` build of every core part (no heap,
      exceptions, RTTI, threads or atomics); it found `string_view::substr`
      in topic matching (can throw), now replaced. A planted `<mutex>` and a
      planted `new` both fail it.
- [x] **C2 Session engine:** extract the protocol state machine from
      `client.hpp` into `core/session.hpp`, both protocol versions, with
      partial-write handling. Unit tests with scripted bytes and fake time;
      a session fuzzer replaces the client fuzzer's protocol coverage.
      Done 2026-12-22: `core::Session<Lock>` holds connect/CONNACK, keep
      alive, reconnect backoff, QoS 1 resend, subscription restore, PUBACK
      batching with read pausing, oversize skipping, the MQTT 5 limits,
      topic aliases both ways, Message Expiry and broker DISCONNECT. It
      takes all its memory from one caller block (`memory_needed()`), does
      no I/O (the adapter moves bytes through `read_space`/`received` and
      `write_buffers`/`wrote`, any number of bytes at a time) and fires
      `SessionEvents` with the lock released. `Lock` is `NullLock` on one
      thread; the Linux client will pass `std::mutex`. `test_session.cpp`:
      23 cases, 407 assertions (byte-at-a-time writes and reads, backoff
      doubling, DUP resend, read pause, aliases, refusals, expiry, exact
      memory). `fuzz_session` scripts operations, including well-formed
      broker packets so SUBACK, PUBACK refusals and aliases are reached;
      3M runs under ASan and UBSan clean, seed corpus committed. The
      session passes the core-rules check.
- [x] **C3 Asio client on Session:** `Client<Transport>` rebuilt as an
      adapter; integration suite, soak, aarch64 and fuzzers pass;
      benchmark against 2.0 recorded.
      Done 2026-12-22: `client.hpp` drives `core::Session<std::mutex>`
      (824 lines, from 1,741): Asio connect, read, write and a 100 ms
      timer, a generation counter for operations outliving a connection,
      condition variables for `Block` and `wait_until_drained`, the disk
      spool as the session's `Backlog`. Same public API, options, stats,
      callbacks and exception messages; `Message`, `PublishOptions` and the
      result enums moved to `core/types.hpp`. The integration suite passes
      for 3.1.1 and 5 unchanged (zero allocations, TLS with the pool, spool,
      broker kill and restart, bad links), soak 2 x 120 s clean, the four
      fuzzers clean (client 100k, session 500k runs). Benchmark against 2.0
      in BENCHMARKS.md: no slowdown (medians 1.00 to 1.27 of 2.0's), 0
      allocations per message.
- [x] **C4 MCU build:** arm-none-eabi Cortex-M4 cross-build in the flake,
      example firmware linked, flash and RAM table (with and without MQTT 5);
      armv7 qemu run of the core and Session tests.
      Done 2026-12-22: `ports/cortex-m4/` (startup, STM32F407 linker
      script, board hooks with weak stubs, a main loop driving the session)
      builds with Arm's toolchain 15.3 and newlib-nano as `.#cortex-m4`:
      12,428 B flash for 3.1.1 only (`FUSE_MQTT_CORE_V5=0` compiles MQTT 5
      out), 25,836 B with MQTT 5, 13,828 B RAM (session 9,192 B, 8 KiB of it
      the packet id map; block 4,608 B). The firmware holds no heap,
      exception or thread symbols. `.#core-armv7` builds the core's tests
      (`FUSE_MQTT_CORE_ONLY`) for armv7l and runs them under qemu-arm: 71
      cases, 66,414 assertions, and the core rules. It found two casts that
      are useless where `size_t` is 32 bits and an alignment-increasing
      cast in the arena, now fixed. Not done: shrinking the packet id map
      (it guards against a late PUBACK matching a newer message).
- [x] **C5 Sockets adapter:** non-Asio adapter and its integration tests
      against mosquitto, including zero allocations; README section on
      porting the core to a new platform.
      Done 2026-12-22: `sockets.hpp`, `SocketClient`: POSIX sockets and
      `poll()` on one thread, non-blocking connect trying each resolved
      address, `sendmsg` scatter-gather, partial writes. Its integration
      tests pass for 3.1.1 and 5: QoS 0 and 1 to itself, no heap
      allocations after connect (20,000 messages, malloc-level count),
      QoS 1 across a broker restart (all 2,000 delivered), reconnecting
      while the broker is down, keep alive on an idle connection (fails
      with pings disabled). README: "The core: microcontrollers and other
      platforms", with the porting loop and the size table.
