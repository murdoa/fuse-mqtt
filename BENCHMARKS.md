# Benchmarks: fuse-mqtt vs Boost.MQTT5

Run with:

```sh
nix develop
cmake -B build -G Ninja -DCMAKE_BUILD_TYPE=Release -DFUSE_MQTT_BUILD_BENCHMARK=ON
cmake --build build
./build/src_benchmark/fuse_mqtt_benchmark --messages 100000 --payload 64
```

The benchmark starts a private mosquitto on localhost and counts every heap
allocation in the process (global `operator new`). A separate fuse-mqtt client
subscribes to each run's topic and counts what the broker actually delivers.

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
mosquitto 2.1.4, loopback. Median of three runs (range in brackets).

### 100,000 messages, 64-byte payload

| library                 | test   | msgs/s                   | allocs/msg | peak heap KiB | failed | delivered |
|-------------------------|--------|--------------------------|------------|---------------|--------|-----------|
| fuse-mqtt               | qos0   | 577k (478k to 629k)      | 0          | 0             | 0      | 100000    |
| Boost.MQTT5 (posted)    | qos0   | 442k (441k to 535k)      | 14         | 1,437         | 0      | 100000    |
| Boost.MQTT5 (io thread) | qos0   | 486k                     | 13         | 1,504         | 0      | 100000    |
| fuse-mqtt               | qos1   | 115k (114k to 117k)      | 0          | 0             | 0      | 100000    |
| Boost.MQTT5 (posted)    | qos1   | 39.8k (39.3k to 40.2k)   | 16.9       | 1,620         | 0      | 100000    |
| Boost.MQTT5 (io thread) | qos1   | 39.7k (38.9k to 39.8k)   | 15.9       | 1,610         | 0      | 100000    |

### 50,000 messages, 1 KiB payload

| library                 | test   | msgs/s                   | allocs/msg | peak heap KiB | failed | delivered |
|-------------------------|--------|--------------------------|------------|---------------|--------|-----------|
| fuse-mqtt               | qos0   | 243k (238k to 243k)      | 0          | 0             | 0      | 50000     |
| Boost.MQTT5 (posted)    | qos0   | 227k (227k to 229k)      | 14         | 5,277         | 0      | 50000     |
| Boost.MQTT5 (io thread) | qos0   | 228k (228k to 230k)      | 13         | 5,346         | 0      | 50000     |
| fuse-mqtt               | qos1   | 105k (102k to 113k)      | 0          | 0             | 0      | 50000     |
| Boost.MQTT5 (posted)    | qos1   | 39.5k (39.5k to 39.8k)   | 16.8       | 5,459         | 0      | 50000     |
| Boost.MQTT5 (io thread) | qos1   | 40.3k (39.4k to 40.4k)   | 15.8       | 5,400         | 0      | 50000     |

### Outage: broker down, 100,000 QoS 1 publishes, 64-byte payload

| library      | held in memory | failed / dropped                 | peak heap KiB |
|--------------|----------------|----------------------------------|---------------|
| fuse-mqtt    | newest 4,096   | 95,904 oldest dropped (counted)  | 0             |
| Boost.MQTT5  | first 65,535   | 34,465 failed (packet ids exhausted) | 23,040 to 23,901 |

fuse-mqtt allocates a fixed footprint once, at construction: 614 KiB for
4,096 slots of 128 bytes, or 4.4 MiB for 4,096 slots of 1,088 bytes.
"Peak heap" is growth above the heap in use when the run started.

## Reading the results

- **QoS 1:** fuse-mqtt is about 2.6 to 2.9 times faster. Each write carries a
  batch of queued messages, and nothing is allocated per message.
- **QoS 0:** the two are close: fuse-mqtt is 1.07 to 1.3 times faster. With a
  subscriber attached, mosquitto's forwarding is likely the limit. Without a
  subscriber (the broker discards messages) fuse-mqtt reached 1.3M msgs/s,
  but that is not a realistic setup.
- **Memory:** Boost.MQTT5 allocates 13 to 17 times per message, and its heap
  grows with the messages it holds. fuse-mqtt's heap does not move.
- **Outage:** neither library keeps everything. Boost.MQTT5 holds up to
  65,535 messages (one per packet id), using about 23 MiB here, and fails the
  rest. fuse-mqtt holds what its slots allow and drops the oldest, reporting
  each drop. Size `outbound_slots` for the outage you need to ride out.
- **Not like for like:** Boost.MQTT5 speaks MQTT 5 and offers far more: QoS 2,
  properties, WebSockets, multiple brokers. Use it when you need those.

## Correction

An earlier version of this file compared the libraries without a subscriber
and without checking errors. Its Boost.MQTT5 QoS 1 runs posted 100,000
publishes at once; 34,465 of them failed immediately when packet ids ran out,
and those failures were counted as completions. It also claimed Boost.MQTT5
kept all 100,000 messages during the outage; it keeps 65,535.
