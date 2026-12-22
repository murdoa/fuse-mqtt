# Benchmarks: fuse-mqtt vs Boost.MQTT5

Run with:

```sh
nix develop
cmake -B build -G Ninja -DCMAKE_BUILD_TYPE=Release -DFUSE_MQTT_BUILD_BENCHMARK=ON
cmake --build build
./build/src_benchmark/fuse_mqtt_benchmark --messages 100000 --payload 64
```

The benchmark starts a private mosquitto on localhost, publishes 100,000
messages with a 64-byte payload to a 28-byte topic, and counts every heap
allocation in the process (global `operator new`).

- **qos0**: publish everything at QoS 0; done when every message is written.
- **qos1**: publish everything at QoS 1; done when every PUBACK has arrived.
- **outage**: kill the broker, then publish everything at QoS 1.

Each library is used as designed. fuse-mqtt's `publish()` is called from the
producer thread. Boost.MQTT5 is not thread-safe, so its calls are posted to its
executor ("posted"). The "io thread" rows remove that cost by running the whole
publish loop inside one handler on its thread.

## Results

AMD Ryzen 9 5950X, Linux 6.12, GCC 16.2 `-O3` (Release), Boost 1.91,
mosquitto 2.1.4, loopback. Representative of two runs.

| library                 | test   |  messages |       msgs/s | allocs/msg |  peak heap KiB |
|-------------------------|--------|-----------|--------------|------------|----------------|
| fuse-mqtt               | qos0   |    100000 |      1334214 |       0.00 |            0.0 |
| Boost.MQTT5 (posted)    | qos0   |    100000 |       394367 |      13.00 |        35009.8 |
| Boost.MQTT5 (io thread) | qos0   |    100000 |       438182 |      13.00 |        35156.0 |
| fuse-mqtt               | qos1   |    100000 |       301596 |       0.00 |            0.0 |
| Boost.MQTT5 (posted)    | qos1   |    100000 |        48000 |       9.86 |        24651.2 |
| Boost.MQTT5 (io thread) | qos1   |    100000 |        47737 |       9.86 |        24831.5 |
| fuse-mqtt               | outage |    100000 |            - |       0.00 |            0.0 |
| Boost.MQTT5 (posted)    | outage |    100000 |            - |       9.21 |        20992.0 |
| Boost.MQTT5 (io thread) | outage |    100000 |            - |       9.21 |        22015.9 |

fuse-mqtt allocates a fixed 614 KiB at construction (4,096 outbound slots of
128 bytes, the receive buffer and the subscription table) and nothing after.
"Peak heap" is growth above the heap in use when the run started.

## Reading the results

- **Throughput.** fuse-mqtt is about 3x faster at QoS 0 and 6x faster at QoS 1
  here. Batching several messages into one write, with no per-message
  allocation, accounts for most of it.
- **Memory.** Boost.MQTT5 allocates 9 to 13 times per message and its heap
  grows with the number of messages it is holding. fuse-mqtt's heap does not
  move.
- **Outage trade-off.** During the outage Boost.MQTT5 keeps all 100,000
  messages (about 21 MiB) and would deliver them all later; its memory use is
  unbounded. fuse-mqtt keeps the newest 4,096, drops the oldest 95,904 and
  reports every drop. That is the intended behaviour: a hard memory ceiling,
  with the overflow policy chosen by the caller. Size `outbound_slots` for the
  outage you need to ride out.
- **Not like for like.** Boost.MQTT5 speaks MQTT 5 and offers far more:
  QoS 2, properties, WebSockets, multiple brokers, an any-thread-via-executor
  model. Use it when you need those.
