# Benchmarks: fuse-mqtt vs Boost.MQTT5

Run with:

```sh
nix develop
cmake -B build -G Ninja -DCMAKE_BUILD_TYPE=Release -DFUSE_MQTT_BUILD_BENCHMARK=ON
cmake --build build
./build/src_benchmark/fuse_mqtt_benchmark --messages 100000 --payload 64
./build/src_benchmark/fuse_mqtt_benchmark --messages 100000 --tls                  # over TLS
./build/src_benchmark/fuse_mqtt_benchmark --messages 100000 --tls --openssl-pool   # with the OpenSSL pool
./build/src_benchmark/fuse_mqtt_benchmark --messages 100000 --mqtt5                # fuse-mqtt speaks MQTT 5 too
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

## TLS

Same scenarios over TLS 1.3. Both libraries check the broker's certificate
against a generated CA and check the host name (the benchmark adds host name
checking to Boost.MQTT5 in the TLS hooks it leaves to the user). The checking
subscriber connects to a second, plain listener on the same broker, so its own
OpenSSL work is not counted against the library being measured.

`--openssl-pool` installs fuse-mqtt's optional OpenSSL pool (see README). It
is process-wide, so it applies to both libraries' OpenSSL calls.

Same machine and versions, OpenSSL 3.5.9, run 2026-12-22. Median of five runs
(range in brackets). Every run: 0 failed, every message delivered.

### 100,000 messages, 64-byte payload, TLS

| library                 | test   | msgs/s                 | allocs/msg | allocs/msg with pool | peak heap KiB |
|-------------------------|--------|------------------------|------------|----------------------|---------------|
| fuse-mqtt               | qos0   | 494k (291k to 679k)    | 0.19       | 0                    | 0.1           |
| Boost.MQTT5 (posted)    | qos0   | 405k (403k to 411k)    | 15.3       | 15.1                 | 1,631         |
| Boost.MQTT5 (io thread) | qos0   | 451k (304k to 453k)    | 13.3       | 13.1                 | 1,841         |
| fuse-mqtt               | qos1   | 73.7k (61.4k to 77.1k) | 2.71       | 0                    | 0.1           |
| Boost.MQTT5 (posted)    | qos1   | 30.8k (28.2k to 39.1k) | 25.7       | 21.8                 | 1,790         |
| Boost.MQTT5 (io thread) | qos1   | 30.6k (29.0k to 35.5k) | 24.7       | 20.8                 | 1,822         |

### 50,000 messages, 1 KiB payload, TLS

| library                 | test   | msgs/s                 | allocs/msg | allocs/msg with pool | peak heap KiB |
|-------------------------|--------|------------------------|------------|----------------------|---------------|
| fuse-mqtt               | qos0   | 235k (142k to 240k)    | 0.28       | 0                    | 0.1           |
| Boost.MQTT5 (posted)    | qos0   | 173k (143k to 217k)    | 15.5       | 15.1                 | 5,473         |
| Boost.MQTT5 (io thread) | qos0   | 200k (134k to 223k)    | 13.5       | 13.1                 | 5,683         |
| fuse-mqtt               | qos1   | 74.5k (41.9k to 75.6k) | 2.44       | 0                    | 0.1           |
| Boost.MQTT5 (posted)    | qos1   | 29.9k (28.2k to 40.7k) | 25.4       | 21.7                 | 5,644         |
| Boost.MQTT5 (io thread) | qos1   | 28.1k (26.3k to 32.9k) | 24.4       | 20.6                 | 5,698         |

With the pool installed, throughput was the same within the run-to-run
ranges (fuse-mqtt QoS 1: 79.0k and 74.4k messages/s). The outage scenario
behaves as over plain TCP: fuse-mqtt keeps its newest 4,096 messages with no
heap growth; Boost.MQTT5 grows its heap by about 32 MiB (64-byte payloads)
or 65 MiB (1 KiB payloads, 50,000 messages, all held).

### Reading the TLS results

- **QoS 1:** fuse-mqtt is about 2.4 to 2.6 times faster, much as over plain
  TCP. TLS costs both libraries about the same share.
- **QoS 0:** fuse-mqtt is ahead on the medians (1.1 to 1.4 times), but the
  ranges overlap widely, so treat it as roughly even.
- **Allocations without the pool:** fuse-mqtt's are all inside OpenSSL. A QoS 0
  write batch goes out as one large TLS record, so there are few records and
  few allocations (0.2 to 0.3 per message). At QoS 1 each PUBACK arrives in a
  small record of its own, and each record costs OpenSSL a few short-lived
  blocks (about 2.5 per message). Heap use does not grow either way.
- **With the pool:** fuse-mqtt makes no allocations at all. Boost.MQTT5 drops
  by about 4 per message at QoS 1, the share that was OpenSSL's; the rest are
  its own.

## Reading the plain TCP results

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

## MQTT 5

Boost.MQTT5 speaks only MQTT 5. In the tables above, fuse-mqtt spoke 3.1.1.
Here both libraries speak MQTT 5 (`--mqtt5`). Each figure is the median of 5
runs of 100,000 messages with a 64-byte payload, run on 2026-12-22 on the same
machine as above.

The machine was busier than for the TLS tables, so absolute rates are lower.
Compare figures within one table only. The plain-TCP table includes runs taken
in the same session with fuse-mqtt on 3.1.1, to show that the protocol version
makes no measurable difference.

```sh
fuse_mqtt_benchmark --mqtt5
fuse_mqtt_benchmark --mqtt5 --tls
fuse_mqtt_benchmark --mqtt5 --tls --openssl-pool
```

Every run delivered every message. No run failed one, except where the outage
column shows drops (see below).

### Plain TCP

| library | QoS 0 msgs/s | QoS 1 msgs/s | allocs/msg (QoS 0 / 1) | peak heap KiB (QoS 1) |
|---|---|---|---|---|
| fuse-mqtt, MQTT 5 | 282k | 55.8k | 0 / 0 | 0 |
| fuse-mqtt, MQTT 3.1.1 (same session) | 281k | 57.5k | 0 / 0 | 0 |
| Boost.MQTT5 (posted) | 266k | 22.7k | 15.0 / 17.9 | 1,800 |
| Boost.MQTT5 (io thread) | 289k | 23.3k | 13.0 / 16.9 | 1,846 |

### TLS

| library | QoS 0 msgs/s | QoS 1 msgs/s | allocs/msg (QoS 0 / 1) |
|---|---|---|---|
| fuse-mqtt, MQTT 5 | 246k | 30.3k | 0.19 / 2.4–2.8 |
| Boost.MQTT5 (posted) | 215k | 18.2k | 15.3 / 25.6 |
| Boost.MQTT5 (io thread) | 238k | 17.8k | 13.3 / 24.7 |
| *with the OpenSSL pool installed (both libraries):* | | | |
| fuse-mqtt, MQTT 5 | 260k | 31.9k | 0 / 0 |
| Boost.MQTT5 (posted) | 239k | 19.1k | 15.1 / 21.8 |
| Boost.MQTT5 (io thread) | 250k | 16.6k | 13.1 / 21.0 |

### Outage (broker down, 100,000 QoS 1 messages)

- **fuse-mqtt:** its 4,096 slots fill, and the policy drops the oldest
  95,904 messages, all of them counted. It makes 0 allocations, the same as
  in 3.1.1.
- **Boost.MQTT5:** it queues every message, with a peak heap of 29–31 MiB.

### Reading the MQTT 5 results

- **QoS 0.** Rates overlap between the libraries and from run to run. The
  ranges are wide; for example, fuse-mqtt's plain-TCP runs spanned
  262k–484k. QoS 0 is bounded by the broker and the socket, not the client.
- **QoS 1.**
  - fuse-mqtt is about 2.4× faster on plain TCP and 1.7× faster on TLS, with
    no overlap between the ranges.
  - Its MQTT 5 and 3.1.1 rates are the same within noise. The only
    difference on the wire is the empty properties byte in each packet.
  - Boost.MQTT5's QoS 1 rates are close to its own figures in the tables
    above, where fuse-mqtt spoke 3.1.1, so the protocol switch did not change
    the comparison.
- **Allocations.**
  - fuse-mqtt makes 0 allocations in MQTT 5, as in 3.1.1.
  - Over TLS without the pool, the only allocations are OpenSSL's own record
    layer, as in 3.1.1. With the pool, there are none.
  - Boost.MQTT5 makes 13–26 allocations per message.

## 3.0 against 2.0

3.0 moved the protocol into `core::Session` and made `Client` an Asio driver
of it. To check that this cost nothing, the 2.0 client (commit `0f40ef4`)
and the 3.0 client ran alternately, 5 runs each, 100,000 messages of 64
bytes, plain TCP, mosquitto on loopback, run 2026-12-22. Median, with all
five runs in brackets:

| Test | 2.0 msgs/s | 3.0 msgs/s | 3.0 / 2.0 |
|------|-----------:|-----------:|----------:|
| QoS 0, MQTT 3.1.1 | 437,096 (336k–612k) | 441,939 (423k–642k) | 1.01 |
| QoS 0, MQTT 5 | 382,054 (336k–408k) | 487,060 (438k–630k) | 1.27 |
| QoS 1, MQTT 3.1.1 | 68,882 (50k–81k) | 74,545 (69k–83k) | 1.08 |
| QoS 1, MQTT 5 | 70,453 (65k–77k) | 70,595 (64k–75k) | 1.00 |

- No slowdown: every median is at or above 2.0's. The ranges overlap, so
  the gains are within noise, not a speed-up.
- Allocations per message: 0 in both, in every test, including the outage.
- Fixed footprint for the benchmark's options, allocated once at
  construction: 699.1 KiB in 3.0 against 696.5 KiB in 2.0.
- These QoS 1 rates are lower than in the tables above on the same machine:
  the machine was busier. Only the alternating comparison counts here.
