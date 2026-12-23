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
| MQTT 3.1.1 encoder/decoder on spans | `include/fuse-mqtt/codec.hpp` |
| Topic validation and `+`/`#` matching | `include/fuse-mqtt/topic.hpp` |
| Outbound queue, overflow policies, QoS 1 state | `include/fuse-mqtt/outbound_queue.hpp` |
| Packet id allocator | `include/fuse-mqtt/packet_ids.hpp` |
| Subscription table | `include/fuse-mqtt/subscription_table.hpp` |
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
