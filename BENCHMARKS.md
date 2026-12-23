# Benchmarks: fuse-mqtt vs Boost.MQTT5

Run with:

```sh
nix develop
cmake -B build -G Ninja -DCMAKE_BUILD_TYPE=Release -DFUSE_MQTT_BUILD_BENCHMARK=ON
cmake --build build
./build/src_benchmark/fuse_mqtt_benchmark --messages 100000 --payload 64
```

The benchmark starts a private mosquitto on localhost and counts every heap
allocation in the process at the `malloc` level, so allocations inside C
libraries count too. A separate fuse-mqtt client subscribes to each run's
topic and counts what the broker actually delivers.

- **qos0**: publish everything at QoS 0; done when every message is written.
- **qos1**: publish everything at QoS 1; done when every PUBACK has arrived.
- **outage**: kill the broker, then publish 100,000 messages at QoS 1.

Each library is used as designed. fuse-mqtt's `publish()` is called from the
producer thread. Boost.MQTT5 is not thread-safe, so its calls are posted to its
executor ("posted"); the "io thread" rows instead publish from completion
handlers on its own thread. Both libraries are limited to 4,096 messages in
flight: fuse-mqtt by its 4,096 slots (Block policy), Boost.MQTT5 by a window in
the benchmark.

Columns: **failed** counts messages refused, dropped or completed with an error
on the client side; **delivered** is what the subscriber received.

## Results

AMD Ryzen 9 5950X, Linux 6.12, GCC 16.2 `-O3` (Release), Boost 1.91,
mosquitto 2.1.4, loopback, run 2026-12-22. Median of three runs (range in
brackets). Every run: 0 failed, every message delivered.

### 100,000 messages, 64-byte payload

| library                 | test   | msgs/s                   | allocs/msg | peak heap KiB |
|-------------------------|--------|--------------------------|------------|---------------|
| fuse-mqtt               | qos0   | 527k (517k to 674k)      | 0          | 0             |
| Boost.MQTT5 (posted)    | qos0   | 407k (378k to 525k)      | 15         | 1,627         |
| Boost.MQTT5 (io thread) | qos0   | 467k (463k to 570k)      | 13         | 1,841         |
| fuse-mqtt               | qos1   | 115k (115k to 117k)      | 0          | 0             |
| Boost.MQTT5 (posted)    | qos1   | 37.9k (37.4k to 38.4k)   | 17.9       | 1,796         |
| Boost.MQTT5 (io thread) | qos1   | 38.7k (36.9k to 39.4k)   | 16.9       | 1,841         |

### 50,000 messages, 1 KiB payload

| library                 | test   | msgs/s                   | allocs/msg | peak heap KiB |
|-------------------------|--------|--------------------------|------------|---------------|
| fuse-mqtt               | qos0   | 236k (235k to 239k)      | 0          | 0             |
| Boost.MQTT5 (posted)    | qos0   | 201k (195k to 216k)      | 15         | 5,456         |
| Boost.MQTT5 (io thread) | qos0   | 219k (218k to 224k)      | 13         | 5,683         |
| fuse-mqtt               | qos1   | 96.5k (94.5k to 97.9k)   | 0          | 0             |
| Boost.MQTT5 (posted)    | qos1   | 37.1k (36.9k to 37.5k)   | 17.8       | 5,653         |
| Boost.MQTT5 (io thread) | qos1   | 38.5k (36.3k to 40.0k)   | 16.7       | 5,823         |

### Outage: broker down, 100,000 QoS 1 publishes, 64-byte payload

| library      | held in memory | failed / dropped                     | peak heap KiB |
|--------------|----------------|--------------------------------------|---------------|
| fuse-mqtt    | newest 4,096   | 95,904 oldest dropped (counted)      | 0             |
| Boost.MQTT5  | first 65,535   | 34,465 failed (packet ids exhausted) | about 32,700  |

fuse-mqtt allocates a fixed footprint once, at construction: 614 KiB for
4,096 slots of 128 bytes, or 4.4 MiB for 4,096 slots of 1,088 bytes.
"Peak heap" is growth above the heap in use when the run started. With the
optional disk spool, fuse-mqtt could hold far more during an outage, on disk,
still without allocating (see README).

## Reading the results

- **QoS 1:** fuse-mqtt is about 2.5 to 3 times faster. Each write carries a
  batch of queued messages, and nothing is allocated per message.
- **QoS 0:** no clear winner. The run-to-run ranges overlap (fuse-mqtt is
  ahead on the medians, by 1.1 to 1.3 times). With a subscriber attached,
  mosquitto's forwarding is likely the limit.
- **Memory:** Boost.MQTT5 allocates 13 to 18 times per message, and its heap
  grows with the messages it holds. fuse-mqtt makes no allocations at all,
  counted at the `malloc` level, and its heap does not move.
- **Outage:** neither library keeps everything in memory. Boost.MQTT5 holds up
  to 65,535 messages (one per packet id), using about 32 MiB here, and fails
  the rest. fuse-mqtt holds what its slots allow and drops the oldest,
  reporting each drop. Size `outbound_slots` for the outage you need to ride
  out, or turn on the disk spool.
- **Not like for like:** Boost.MQTT5 speaks MQTT 5 and offers far more: QoS 2,
  properties, WebSockets, multiple brokers. Use it when you need those.

## Correction

An earlier version of this file compared the libraries without a subscriber
and without checking errors. Its Boost.MQTT5 QoS 1 runs posted 100,000
publishes at once; 34,465 of them failed immediately when packet ids ran out,
and those failures were counted as completions. It also claimed Boost.MQTT5
kept all 100,000 messages during the outage; it keeps 65,535.
