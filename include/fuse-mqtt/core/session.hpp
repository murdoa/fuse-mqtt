#ifndef FUSE_MQTT_CORE_SESSION_HPP
#define FUSE_MQTT_CORE_SESSION_HPP

// The MQTT client protocol without any I/O: MQTT 3.1.1 or 5, QoS 0/1,
// publish and subscribe, keep alive, reconnect with backoff, QoS 1 resend,
// subscription restore, the broker's limits, topic aliases, Message Expiry.
//
// A platform adapter (the Asio client, a sockets loop, an RTOS task) owns
// the connection and the clock, and drives the session:
//
//   start(now)                      begin connecting
//   take_connect_request()          true: open a connection to the broker,
//                                   then call transport_connected(now), or
//                                   transport_closed(now) if it failed
//   read_space(), received(n, now)  read into read_space() while wants_read()
//   write_buffers(now), wrote(n, now)
//                                   send write_buffers() (in order; any
//                                   number of bytes at a time) and report
//                                   how many bytes went
//   transport_closed(now)           the connection failed or closed
//   tick(now)                       at least every 100 ms, or at
//                                   next_deadline()
//   epoch()                         changes whenever the connection must be
//                                   closed (lost, timed out, stopped)
//
// `now` is milliseconds on a monotonic clock, never 0. Results come back
// through SessionEvents.
//
// Memory: everything is taken from one block the caller provides, of
// memory_needed(options) bytes, aligned to core::max_align. Nothing is
// allocated, ever. The strings in SessionOptions are views and must outlive
// the session.
//
// Threads: the session is single-threaded, except that the publishing side
// (the *_locked calls) may be used from other threads if the adapter passes
// a real lock (e.g. std::mutex) as Lock and holds it around those calls. The
// session takes the lock itself, briefly, where its I/O side touches state
// the publishing side shares, and never holds it while calling an event, so
// events may call back into the publishing side. On one thread, Lock is
// NullLock.

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <optional>
#include <span>
#include <string_view>

#include "arena.hpp"
#include "codec.hpp"
#include "codec5.hpp"
#include "errors.hpp"
#include "outbound_queue.hpp"
#include "packet_ids.hpp"
#include "subscription_table.hpp"
#include "topic.hpp"
#include "types.hpp"

// FUSE_MQTT_CORE_V5=0 builds the session for MQTT 3.1.1 only: the MQTT 5
// code is compiled out (smaller firmware), and Protocol::V5 is refused.
#ifndef FUSE_MQTT_CORE_V5
#define FUSE_MQTT_CORE_V5 1
#endif

namespace fusemqtt::core {

inline constexpr bool with_v5 = FUSE_MQTT_CORE_V5 != 0;

// A lock for a session used from one thread only.
struct NullLock {
    void lock() { }
    void unlock() { }
};

template <typename Lock>
class Guard {
public:
    explicit Guard(Lock& l)
        : l_ { l } {
        l_.lock();
    }
    ~Guard() { l_.unlock(); }
    Guard(const Guard&) = delete;
    Guard& operator=(const Guard&) = delete;

private:
    Lock& l_;
};

// Bytes to send: a piece of a write.
struct Buf {
    const std::uint8_t* data;
    std::size_t size;
};

struct WillView {
    std::string_view topic;
    std::span<const std::uint8_t> payload;
    std::uint8_t qos = 0;
    bool retain = false;
};

struct SessionOptions {
    Protocol protocol = Protocol::V311;

    // Broker and session (views: must outlive the session)
    std::string_view client_id;
    std::uint16_t keep_alive_seconds = 30; // 0 disables keep alive and dead-link detection
    bool clean_session = true;             // first connection only
    std::optional<WillView> will;
    std::optional<std::string_view> username;
    std::optional<std::string_view> password;
    // MQTT 5 (see ClientOptions for each)
    std::optional<std::uint32_t> session_expiry_interval;
    std::optional<std::uint16_t> receive_maximum;
    std::uint16_t topic_aliases_out = 0;
    std::uint16_t topic_aliases_in = 0;
    std::size_t topic_alias_length = 128;

    // Memory bounds
    std::size_t outbound_slots = 256;
    std::size_t outbound_slot_size = 1024; // largest encoded PUBLISH that can be sent
    OverflowPolicy overflow = OverflowPolicy::DropOldest;
    std::size_t receive_buffer_size = 4096; // larger incoming messages are skipped
    std::size_t max_subscriptions = 16;
    std::size_t max_filter_length = 128;
    std::size_t max_pending_acks = 64; // incoming QoS 1 messages awaiting PUBACK write

    // Writes
    std::size_t max_write_batch = 32;          // messages per write
    std::size_t max_write_batch_bytes = 65536; // bytes per write (soft)

    // Timing, milliseconds
    std::int64_t connect_timeout_ms = 10'000;
    std::int64_t reconnect_delay_min_ms = 100;
    std::int64_t reconnect_delay_max_ms = 30'000;
};

enum class ConfigError {
    None,
    EmptyClientIdNeedsCleanSession, // MQTT 3.1.1 only (MQTT 5 brokers assign one)
    InvalidWillTopic,
    ReceiveMaximumZero,
    TopicAliasLengthTooLarge,
    ConnectTooLong,  // CONNECT fields too long to encode
    InvalidSizes,    // outbound slots or subscription table out of range
    V5NotBuilt,      // Protocol::V5 with FUSE_MQTT_CORE_V5=0
    OutOfMemory,     // the block is smaller than memory_needed()
};

inline const char* message(ConfigError e) {
    switch (e) {
    case ConfigError::None: return "ok";
    case ConfigError::EmptyClientIdNeedsCleanSession: return "an empty client_id requires clean_session";
    case ConfigError::InvalidWillTopic: return "invalid will topic";
    case ConfigError::ReceiveMaximumZero: return "receive_maximum must be at least 1";
    case ConfigError::TopicAliasLengthTooLarge: return "topic_alias_length too large";
    case ConfigError::ConnectTooLong: return "CONNECT fields too long";
    case ConfigError::InvalidSizes: return "outbound slots or subscription sizes out of range";
    case ConfigError::OutOfMemory: return "memory block too small";
    case ConfigError::V5NotBuilt: return "MQTT 5 not built (FUSE_MQTT_CORE_V5=0)";
    }
    return "unknown";
}

// What the session reports. Called on the I/O side (from the adapter's calls
// into the session), never with the lock held.
class SessionEvents {
public:
    virtual void on_connect(bool session_present) { (void)session_present; }
    virtual void on_connection_lost(Error e) { (void)e; }
    virtual void on_message(const Message& m) { (void)m; }
    // The broker's SUBACK code: the granted QoS (0 or 1), or a failure (0x80 up).
    virtual void on_subscribe_result(std::uint64_t tag, std::string_view filter, std::uint8_t reason_code) {
        (void)tag, (void)filter, (void)reason_code;
    }
    virtual void on_unsubscribe_result(std::string_view filter, std::uint8_t reason_code) { (void)filter, (void)reason_code; }
    // MQTT 5: refused by the broker's PUBACK, or dropped unsent because the
    // broker's limits forbid it. `topic` is valid during the call.
    virtual void on_publish_refused(std::string_view topic, std::uint8_t reason_code) { (void)topic, (void)reason_code; }
    // Outbound slots were freed (a publisher waiting for room may retry).
    virtual void on_space() { }
    // Everything queued has been delivered.
    virtual void on_drained() { }

protected:
    SessionEvents() = default;
    SessionEvents(const SessionEvents&) = default;
    SessionEvents& operator=(const SessionEvents&) = default;
    ~SessionEvents() = default;
};

// Messages stored beyond the outbound queue (the Linux client's disk spool).
// Called with the lock held.
class Backlog {
public:
    // Move stored messages into free slots (with enqueue_locked). True if
    // any were moved.
    virtual bool refill() = 0;
    virtual bool empty() const = 0;

protected:
    Backlog() = default;
    Backlog(const Backlog&) = default;
    Backlog& operator=(const Backlog&) = default;
    ~Backlog() = default;
};

// Everything the session counts. Read with stats_locked().
struct SessionStats {
    std::size_t queued = 0;
    std::size_t capacity = 0;
    std::uint64_t enqueued = 0;
    std::uint64_t dropped_overflow = 0;
    std::uint64_t rejected = 0;
    std::uint64_t too_large = 0;
    std::uint64_t dropped_on_disconnect = 0;
    std::uint64_t acked = 0;
    std::uint64_t resent = 0;
    std::size_t packet_ids_in_use = 0;
    std::uint64_t received = 0;
    std::uint64_t skipped_oversize = 0;
    std::uint64_t connects = 0;
    std::uint64_t connection_losses = 0;
    std::uint64_t publish_refused = 0;
    std::uint64_t dropped_by_limits = 0;
    std::uint64_t dropped_expired = 0;
    std::uint8_t last_publish_refusal = 0;
    std::uint64_t broker_disconnects = 0;
    std::uint8_t last_disconnect_reason = 0;
    std::uint16_t server_receive_maximum = 65'535;
    std::uint32_t server_maximum_packet_size = 0;
    std::uint8_t server_maximum_qos = 2;
    bool server_retain_available = true;
    std::uint16_t server_topic_alias_maximum = 0;
    std::uint16_t keep_alive_seconds = 0;
};

template <typename Lock = NullLock>
class Session {
public:
    // ---- construction ------------------------------------------------------

    static ConfigError check(const SessionOptions& o) {
        const bool v5 = o.protocol == Protocol::V5;
        if (v5 && !with_v5)
            return ConfigError::V5NotBuilt;
        if (o.client_id.empty() && !o.clean_session && !v5)
            return ConfigError::EmptyClientIdNeedsCleanSession;
        if (o.will && !topic::valid_name(o.will->topic))
            return ConfigError::InvalidWillTopic;
        if (!OutboundQueue::valid_sizes(o.outbound_slots, o.outbound_slot_size)
            || !SubscriptionTable::valid_sizes(o.max_subscriptions, o.max_filter_length))
            return ConfigError::InvalidSizes;
        if (v5) {
            if (o.receive_maximum && *o.receive_maximum == 0)
                return ConfigError::ReceiveMaximumZero;
            if (o.topic_alias_length > 0xFFFF)
                return ConfigError::TopicAliasLengthTooLarge;
        }
        if (connect_capacity(o) == 0)
            return ConfigError::ConnectTooLong;
        return ConfigError::None;
    }

    // Bytes of memory a session with these options needs (0 if check() fails).
    static std::size_t memory_needed(const SessionOptions& o) {
        if (check(o) != ConfigError::None)
            return 0;
        Arena measure;
        OutboundQueue q { measure, o.outbound_slots, o.outbound_slot_size };
        SubscriptionTable t { measure, o.max_subscriptions, o.max_filter_length };
        Buffers b;
        take_buffers(measure, o, b);
        return measure.used();
    }

    // Builds the session in `block` (memory_needed(o) bytes, aligned to
    // max_align). Check error() before use.
    Session(const SessionOptions& o, std::span<std::byte> block, SessionEvents& events, Lock& lock)
        : opts_ { o }
        , events_ { events }
        , lock_ { lock }
        , error_ { check(o) }
        , arena_ { block }
        , queue_ { arena_, error_ == ConfigError::None ? o.outbound_slots : 0, o.outbound_slot_size }
        , subs_ { arena_, error_ == ConfigError::None ? o.max_subscriptions : 0, o.max_filter_length }
        , v5_ { o.protocol == Protocol::V5 }
        , clean_session_ { o.clean_session }
        , keep_alive_ { o.keep_alive_seconds }
        , backoff_ms_ { o.reconnect_delay_min_ms } {
        if (error_ != ConfigError::None)
            return;
        take_buffers(arena_, o, b_);
        if (!arena_.ok() || !queue_.valid() || !subs_.valid()) {
            error_ = ConfigError::OutOfMemory;
            return;
        }
        init_connect();
    }

    Session(const Session&) = delete;
    Session& operator=(const Session&) = delete;

    ConfigError error() const { return error_; }
    const SessionOptions& options() const { return opts_; }
    // MQTT 5 in use. Constant false without FUSE_MQTT_CORE_V5, so the
    // compiler drops every MQTT 5 path.
    bool v5() const { return with_v5 && v5_; }

    // ---- publishing side (lock held by the caller) ---------------------------

    // Validate a publish and check it against the broker's limits. On
    // success returns Queued and the encoded size in `size`.
    PublishResult check_locked(std::string_view topic_name, std::size_t payload_size, std::uint8_t qos, bool retain,
        const codec::v5::PublishProperties& props, std::size_t& size) {
        if (!topic::valid_name(topic_name))
            return PublishResult::InvalidTopic;
        if (qos > 1)
            return PublishResult::InvalidQoS;
        if ((props.response_topic && !topic::valid_name(*props.response_topic)) || !props.fits())
            return PublishResult::InvalidProperties;
        size = publish_size(topic_name, payload_size, qos, props);
        if (size == 0 || size > queue_.slot_size()) {
            ++too_large_;
            return PublishResult::TooLarge;
        }
        if (stopped_)
            return PublishResult::Stopped;
        // The limits of the broker last connected to (none in 3.1.1).
        if (server_.maximum_packet_size != 0 && size > server_.maximum_packet_size) {
            ++too_large_;
            return PublishResult::TooLarge;
        }
        if (qos > server_.maximum_qos)
            return PublishResult::QoSNotSupported;
        if (retain && !server_.retain_available)
            return PublishResult::RetainNotSupported;
        return PublishResult::Queued;
    }

    // Encode a message into a free slot. Evicts the oldest message if the
    // queue is full and `allow_evict` (DropOldest); else Rejected. `tag` is
    // passed to the release hook when the slot is freed.
    PublishResult enqueue_locked(std::string_view topic_name, std::span<const std::uint8_t> payload, std::uint8_t qos, bool retain,
        const codec::v5::PublishProperties& props, std::int64_t now, bool allow_evict, std::uint64_t tag = 0) {
        PublishResult result = PublishResult::Queued;
        OutboundQueue::Index slot {};
        const auto reserved = queue_.reserve(allow_evict, ids_, slot);
        if (reserved == OutboundQueue::Reserve::Full) {
            ++rejected_;
            return PublishResult::Rejected;
        }
        if (reserved == OutboundQueue::Reserve::Evicted)
            result = PublishResult::QueuedDroppedOldest;
        std::uint16_t packet_id = 0;
        if (qos > 0 && (packet_id = ids_.acquire()) == 0) {
            queue_.release(slot);
            ++rejected_;
            return PublishResult::Rejected;
        }
        const std::size_t written = encode_publish(queue_.slot_data(slot), topic_name, payload, qos, retain, packet_id, props);
        if (written == 0) { // cannot happen after check_locked
            if (packet_id)
                ids_.release(packet_id);
            queue_.release(slot);
            ++too_large_;
            return PublishResult::TooLarge;
        }
        queue_.commit(slot, written, qos, packet_id, tag);
        if (props.message_expiry && v5()) {
            const auto offset = codec::v5::property_value_offset(queue_.encoded(slot), codec::v5::PropertyId::message_expiry_interval);
            queue_.set_expiry(slot, offset, now + 1000 * std::int64_t { *props.message_expiry });
        }
        return result;
    }

    // check_locked and enqueue_locked with the configured overflow policy,
    // for one thread (Block on a full queue cannot wait there: WouldDeadlock).
    PublishResult publish_locked(std::string_view topic_name, std::span<const std::uint8_t> payload, std::uint8_t qos, bool retain,
        const PublishOptions& po, std::int64_t now) {
        if (!topic::valid_name(topic_name))
            return PublishResult::InvalidTopic;
        if (qos > 1)
            return PublishResult::InvalidQoS;
        if (!po.empty() && !v5())
            return PublishResult::PropertiesNotSupported;
        const auto props = po.properties();
        std::size_t size = 0;
        const auto r = check_locked(topic_name, payload.size(), qos, retain, props, size);
        if (r != PublishResult::Queued)
            return r;
        if (opts_.overflow == OverflowPolicy::Block && queue_.full())
            return PublishResult::WouldDeadlock;
        return enqueue_locked(topic_name, payload, qos, retain, props, now, opts_.overflow == OverflowPolicy::DropOldest);
    }

    // One thread, no lock to hold: as publish_locked.
    PublishResult publish(std::string_view topic_name, std::span<const std::uint8_t> payload, std::uint8_t qos, bool retain,
        const PublishOptions& po, std::int64_t now) {
        Guard g { lock_ };
        return publish_locked(topic_name, payload, qos, retain, po, now);
    }
    PublishResult publish(std::string_view topic_name, std::span<const std::uint8_t> payload, std::uint8_t qos, bool retain,
        std::int64_t now) {
        return publish(topic_name, payload, qos, retain, PublishOptions {}, now);
    }

    SubscribeResult subscribe_locked(std::string_view filter, std::uint8_t qos, std::uint64_t tag) {
        if (stopped_)
            return SubscribeResult::Stopped;
        return to_subscribe_result(subs_.subscribe(filter, qos, tag));
    }
    SubscribeResult unsubscribe_locked(std::string_view filter) {
        if (stopped_)
            return SubscribeResult::Stopped;
        return to_subscribe_result(subs_.unsubscribe(filter));
    }
    SubscribeResult subscribe(std::string_view filter, std::uint8_t qos = 0, std::uint64_t tag = 0) {
        Guard g { lock_ };
        return subscribe_locked(filter, qos, tag);
    }
    SubscribeResult unsubscribe(std::string_view filter) {
        Guard g { lock_ };
        return unsubscribe_locked(filter);
    }

    bool full_locked() const { return queue_.full(); }
    bool drained_locked() const { return queue_.empty() && (!backlog_ || backlog_->empty()); }
    bool stopped_locked() const { return stopped_; }
    std::size_t active_subscriptions_locked() const { return subs_.count(SubscriptionTable::State::Active); }
    std::size_t slot_size() const { return queue_.slot_size(); }

    // The publishing side stops accepting work (stop() follows on the I/O side).
    void stop_locked() { stopped_ = true; }

    SessionStats stats_locked() const {
        SessionStats s;
        const auto& c = queue_.counters();
        s.queued = queue_.size();
        s.capacity = queue_.capacity();
        s.enqueued = c.enqueued;
        s.dropped_overflow = c.dropped_overflow;
        s.dropped_on_disconnect = c.dropped_on_disconnect;
        s.acked = c.acked;
        s.resent = c.resent;
        s.rejected = rejected_;
        s.too_large = too_large_;
        s.packet_ids_in_use = ids_.in_use_count();
        s.received = received_;
        s.skipped_oversize = skipped_oversize_;
        s.connects = connects_;
        s.connection_losses = connection_losses_;
        s.publish_refused = publish_refused_;
        s.dropped_by_limits = c.dropped_by_limits;
        s.dropped_expired = c.dropped_expired;
        s.last_publish_refusal = last_publish_refusal_;
        s.broker_disconnects = broker_disconnects_;
        s.last_disconnect_reason = last_disconnect_reason_;
        s.server_receive_maximum = server_.receive_maximum;
        s.server_maximum_packet_size = server_.maximum_packet_size;
        s.server_maximum_qos = server_.maximum_qos;
        s.server_retain_available = server_.retain_available;
        s.server_topic_alias_maximum = server_.topic_alias_maximum;
        s.keep_alive_seconds = server_.keep_alive;
        return s;
    }

    // A publish refused by an adapter's own storage (lock held), counted
    // with the session's.
    void count_rejected_locked() { ++rejected_; }
    void count_too_large_locked() { ++too_large_; }

    // Stored messages beyond the queue (lock held). Not owned.
    void set_backlog_locked(Backlog* b) { backlog_ = b; }
    void set_release_hook_locked(OutboundQueue::ReleaseHook hook, void* context) { queue_.set_release_hook(hook, context); }

    // ---- I/O side ----------------------------------------------------------

    void start(std::int64_t now) {
        if (state_ != State::Idle || error_ != ConfigError::None)
            return;
        enter_connecting(now);
    }

    // Send DISCONNECT if connected, then close. Queued messages stay queued.
    void stop(std::int64_t now) {
        {
            Guard g { lock_ };
            stopped_ = true;
        }
        events_.on_space(); // publishers waiting for room give up
        if (state_ == State::Stopped || state_ == State::Stopping)
            return;
        if (state_ == State::Connected) {
            state_ = State::Stopping;
            state_since_ = now;
            disconnect_wanted_ = true;
            return;
        }
        finish_stop();
    }

    bool connected() const { return state_ == State::Connected; }
    bool stopped() const { return state_ == State::Stopped; }

    // Changes whenever the connection must be closed.
    std::uint64_t epoch() const { return epoch_; }

    // True once per connection attempt: open a connection now.
    bool take_connect_request() {
        if (!connect_requested_)
            return false;
        connect_requested_ = false;
        return true;
    }

    void transport_connected(std::int64_t now) {
        if (state_ != State::Connecting)
            return;
        state_ = State::AwaitConnack;
        state_since_ = now;
        rx_len_ = 0;
        skip_remaining_ = 0;
        acks_count_ = 0;
        acks_writing_ = 0;
        ping_outstanding_ = false;
        last_rx_ = last_tx_ = now;
        connect_len_ = encode_connect();
        connect_pending_ = true;
    }

    // The connection failed or closed (from any state).
    void transport_closed(std::int64_t now) { connection_lost({ errc::transport, 0 }, now); }

    bool wants_read() const {
        return (state_ == State::AwaitConnack || state_ == State::Connected || state_ == State::Stopping) && !read_paused_
            && rx_len_ < b_.rx_cap;
    }
    std::span<std::uint8_t> read_space() { return { b_.rx + rx_len_, b_.rx_cap - rx_len_ }; }

    // n bytes were read into read_space().
    void received(std::size_t n, std::int64_t now) {
        if (state_ != State::AwaitConnack && state_ != State::Connected && state_ != State::Stopping)
            return;
        last_rx_ = now;
        ping_outstanding_ = false; // any traffic proves the link is alive
        rx_len_ += n;
        process_rx(now);
    }

    // What to send next: the rest of the write in progress, or a new one
    // (empty: nothing to send). The buffers stay valid until wrote() has
    // accounted for them, or the connection is lost.
    std::span<const Buf> write_buffers(std::int64_t now) {
        if (write_active_)
            return { b_.bufs + cursor_, nbufs_ - cursor_ };
        if (connect_pending_) {
            connect_pending_ = false;
            begin_write(now);
            b_.bufs[0] = Buf { b_.connect, connect_len_ };
            nbufs_ = 1;
            return { b_.bufs, 1 };
        }
        if (state_ != State::Connected && state_ != State::Stopping)
            return {};
        build_batch(now);
        if (nbufs_ == 0) {
            write_active_ = false;
            if (read_paused_)
                resume_read(now);
            return {};
        }
        if (read_paused_)
            resume_read(now);
        if (!write_active_) // the connection was lost while resuming
            return {};
        return { b_.bufs + cursor_, nbufs_ - cursor_ };
    }

    // n bytes of write_buffers() were sent.
    void wrote(std::size_t n, std::int64_t now) {
        if (!write_active_)
            return;
        while (n > 0 && cursor_ < nbufs_) {
            Buf& b = b_.bufs[cursor_];
            const std::size_t k = n < b.size ? n : b.size;
            b.data += k;
            b.size -= k;
            n -= k;
            if (b.size == 0)
                ++cursor_;
        }
        while (cursor_ < nbufs_ && b_.bufs[cursor_].size == 0)
            ++cursor_;
        if (cursor_ == nbufs_)
            finish_write(now);
    }

    void tick(std::int64_t now) {
        switch (state_) {
        case State::Backoff:
            if (now >= reconnect_at_)
                enter_connecting(now);
            break;
        case State::Connecting:
        case State::AwaitConnack:
            if (now - state_since_ > opts_.connect_timeout_ms)
                connection_lost({ errc::connect_timeout, 0 }, now);
            break;
        case State::Connected:
        case State::Stopping: {
            if (keep_alive_ == 0)
                break;
            const std::int64_t ka = 1000 * std::int64_t { keep_alive_ };
            if (now - last_rx_ > ka + ka / 2) {
                connection_lost({ errc::keepalive_timeout, 0 }, now);
                break;
            }
            if (!ping_outstanding_ && (now - last_rx_ >= ka / 2 || now - last_tx_ >= ka / 2))
                ping_wanted_ = true;
            break;
        }
        default:
            break;
        }
    }

    // When tick() next has something to do (0: nothing scheduled). Writes
    // and reads are prompted by write_buffers()/wants_read() instead.
    std::int64_t next_deadline() const {
        switch (state_) {
        case State::Backoff: return reconnect_at_;
        case State::Connecting:
        case State::AwaitConnack: return state_since_ + opts_.connect_timeout_ms + 1;
        case State::Connected:
        case State::Stopping: {
            if (keep_alive_ == 0)
                return 0;
            const std::int64_t ka = 1000 * std::int64_t { keep_alive_ };
            const std::int64_t dead = last_rx_ + ka + ka / 2 + 1;
            if (ping_outstanding_)
                return dead;
            const std::int64_t ping = (last_rx_ < last_tx_ ? last_rx_ : last_tx_) + ka / 2;
            return ping < dead ? ping : dead;
        }
        default: return 0;
        }
    }

private:
    enum class State { Idle, Connecting, AwaitConnack, Connected, Backoff, Stopping, Stopped };

    // Memory taken from the block besides the queue and the table.
    struct Buffers {
        std::size_t rx_cap = 0;
        std::uint8_t* rx = nullptr;
        std::size_t acks_cap = 0;
        std::uint16_t* acks = nullptr;
        std::uint8_t* ctrl = nullptr;
        std::size_t sub_size = 0;
        std::uint8_t* sub = nullptr;
        std::size_t batch_cap = 0;
        OutboundQueue::Index* batch = nullptr;
        Buf* bufs = nullptr;
        std::size_t alias_len = 0;
        std::uint8_t* alias_scratch = nullptr;
        char* alias_out = nullptr;
        std::uint16_t* alias_out_len = nullptr;
        std::uint64_t* alias_out_used = nullptr;
        char* alias_in = nullptr;
        std::uint16_t* alias_in_len = nullptr;
        std::size_t connect_cap = 0;
        std::uint8_t* connect = nullptr;
    };

    static constexpr std::size_t alias_scratch_per_message = 32; // rewritten PUBLISH header
    static constexpr std::size_t assigned_id_cap = 128;          // MQTT 5: identifier assigned by the broker

    static std::size_t max_of(std::size_t a, std::size_t b) { return a > b ? a : b; }

    // CONNECT buffer size (0: cannot be encoded).
    static std::size_t connect_capacity(const SessionOptions& o) {
        if (!with_v5 || o.protocol != Protocol::V5) {
            codec::ConnectFields c;
            fill_connect(o, c);
            return codec::connect_size(c);
        }
        codec::v5::ConnectFields c;
        fill_connect5(o, c, 1);
        // Room for the longest identifier the broker may assign.
        static constexpr char room[assigned_id_cap] {};
        if (c.client_id.size() < assigned_id_cap)
            c.client_id = { room, assigned_id_cap };
        return codec::v5::connect_size(c);
    }

    static void take_buffers(Arena& a, const SessionOptions& o, Buffers& b) {
        const bool v5 = with_v5 && o.protocol == Protocol::V5;
        b.rx_cap = max_of(o.receive_buffer_size, 64);
        b.rx = a.take<std::uint8_t>(b.rx_cap);
        b.acks_cap = max_of(o.max_pending_acks, 1);
        b.acks = a.take<std::uint16_t>(b.acks_cap);
        b.ctrl = a.take<std::uint8_t>(max_of(codec::pingreq_size + codec::puback_size * b.acks_cap, codec::disconnect_size));
        b.sub_size = max_of(codec::subscribe_size(o.max_filter_length), codec::unsubscribe_size(o.max_filter_length));
        if (v5)
            b.sub_size = max_of(b.sub_size, max_of(codec::v5::subscribe_size(o.max_filter_length), codec::v5::unsubscribe_size(o.max_filter_length)));
        b.sub = a.take<std::uint8_t>(b.sub_size);
        b.batch_cap = max_of(o.max_write_batch, 1);
        b.batch = a.take<OutboundQueue::Index>(b.batch_cap);
        b.bufs = a.take<Buf>(2 + 4 * b.batch_cap); // control, (un)subscribe, up to 4 per PUBLISH
        b.alias_len = o.topic_alias_length;
        if (v5 && o.topic_aliases_out > 0) {
            b.alias_scratch = a.take<std::uint8_t>(alias_scratch_per_message * b.batch_cap);
            b.alias_out = a.take<char>(o.topic_aliases_out * b.alias_len);
            b.alias_out_len = a.take<std::uint16_t>(o.topic_aliases_out);
            b.alias_out_used = a.take<std::uint64_t>(o.topic_aliases_out);
        }
        if (v5 && o.topic_aliases_in > 0) {
            b.alias_in = a.take<char>(o.topic_aliases_in * b.alias_len);
            b.alias_in_len = a.take<std::uint16_t>(o.topic_aliases_in);
        }
        b.connect_cap = connect_capacity(o);
        b.connect = a.take<std::uint8_t>(b.connect_cap);
    }

    static void fill_connect(const SessionOptions& o, codec::ConnectFields& c) {
        c.client_id = o.client_id;
        c.keep_alive = o.keep_alive_seconds;
        c.clean_session = o.clean_session;
        if (o.will)
            c.will = codec::Will { o.will->topic, o.will->payload, o.will->qos, o.will->retain };
        c.username = o.username;
        c.password = o.password;
    }

    static void fill_connect5(const SessionOptions& o, codec::v5::ConnectFields& c, std::size_t rx_cap) {
        c.client_id = o.client_id;
        c.keep_alive = o.keep_alive_seconds;
        c.properties.session_expiry = o.session_expiry_interval.value_or(o.clean_session ? 0u : 0xFFFF'FFFFu);
        if (o.receive_maximum)
            c.properties.receive_maximum = *o.receive_maximum;
        c.properties.maximum_packet_size = narrow<std::uint32_t>(rx_cap < 0xFFFF'FFFFu ? rx_cap : 0xFFFF'FFFFu);
        c.properties.topic_alias_maximum = o.topic_aliases_in;
        if (o.will) {
            codec::v5::Will will;
            will.topic = o.will->topic;
            will.payload = o.will->payload;
            will.qos = o.will->qos;
            will.retain = o.will->retain;
            c.will = will;
        }
        c.username = o.username;
        if (o.password)
            c.password = std::span<const std::uint8_t> { reinterpret_cast<const std::uint8_t*>(o.password->data()), o.password->size() };
    }

    void init_connect() {
        if (v5())
            fill_connect5(opts_, connect5_, b_.rx_cap);
        else
            fill_connect(opts_, connect311_);
    }

    std::size_t encode_connect() {
        const std::span<std::uint8_t> out { b_.connect, b_.connect_cap };
        if (!v5()) {
            connect311_.clean_session = clean_session_;
            return codec::encode_connect(out, connect311_);
        }
        connect5_.clean_start = clean_session_;
        if (opts_.client_id.empty() && assigned_id_len_ > 0)
            connect5_.client_id = { assigned_id_, assigned_id_len_ };
        return codec::v5::encode_connect(out, connect5_);
    }

    std::size_t publish_size(std::string_view topic_name, std::size_t payload_len, std::uint8_t qos,
        const codec::v5::PublishProperties& props) const {
        return v5() ? codec::v5::publish_size(topic_name, payload_len, qos, props) : codec::publish_size(topic_name.size(), payload_len, qos);
    }

    std::size_t encode_publish(std::span<std::uint8_t> out, std::string_view topic_name, std::span<const std::uint8_t> payload,
        std::uint8_t qos, bool retain, std::uint16_t packet_id, const codec::v5::PublishProperties& props) const {
        return v5() ? codec::v5::encode_publish(out, topic_name, payload, qos, retain, false, packet_id, props)
                   : codec::encode_publish(out, topic_name, payload, qos, retain, false, packet_id);
    }

    static SubscribeResult to_subscribe_result(SubscriptionTable::Result r) {
        switch (r) {
        case SubscriptionTable::Result::Ok: return SubscribeResult::Ok;
        case SubscriptionTable::Result::InvalidFilter: return SubscribeResult::InvalidFilter;
        case SubscriptionTable::Result::TooLong: return SubscribeResult::TooLong;
        case SubscriptionTable::Result::Full: return SubscribeResult::Full;
        case SubscriptionTable::Result::NotFound: return SubscribeResult::NotFound;
        }
        return SubscribeResult::InvalidFilter;
    }

    // ---- connection lifecycle -------------------------------------------------

    void enter_connecting(std::int64_t now) {
        state_ = State::Connecting;
        state_since_ = now;
        connect_requested_ = true;
    }

    void finish_stop() {
        state_ = State::Stopped;
        ++epoch_;
        connect_requested_ = false;
        reset_write();
    }

    void reset_write() {
        write_active_ = false;
        connect_pending_ = false;
        nbufs_ = cursor_ = 0;
        batch_n_ = 0;
        batch_disconnect_ = false;
        acks_writing_ = 0;
    }

    void connection_lost(Error e, std::int64_t now) {
        if (state_ == State::Backoff || state_ == State::Stopped || state_ == State::Idle)
            return;
        const bool was_stopping = state_ == State::Stopping;
        const bool was_connected = state_ == State::Connected || was_stopping;
        ++epoch_;
        {
            Guard g { lock_ };
            queue_.connection_lost(ids_);
            subs_.connection_lost(ids_);
            if (backlog_)
                backlog_->refill(); // QoS 0 messages lost mid-write freed their slots
            if (was_connected)
                ++connection_losses_;
        }
        events_.on_space();
        reset_write();
        acks_count_ = 0;
        ping_outstanding_ = false;
        ping_wanted_ = false;
        disconnect_wanted_ = false;
        read_paused_ = false;
        connect_requested_ = false;
        if (was_stopping) {
            finish_stop();
            return;
        }
        state_ = State::Backoff;
        state_since_ = now;
        reconnect_at_ = now + backoff_ms_;
        backoff_ms_ = backoff_ms_ * 2 < opts_.reconnect_delay_max_ms ? backoff_ms_ * 2 : opts_.reconnect_delay_max_ms;
        events_.on_connection_lost(e);
    }

    void on_connack(const codec::Connack& c, std::int64_t now) {
        if (c.return_code != 0) {
            connection_lost(connack_error(c.return_code), now);
            return;
        }
        {
            Guard g { lock_ };
            server_ = ServerLimits {};
            server_.keep_alive = opts_.keep_alive_seconds;
        }
        keep_alive_ = opts_.keep_alive_seconds;
        connected_ok(c.session_present);
    }

    void on_connack_v5(const codec::v5::Connack& c, std::int64_t now) {
        if (codec::v5::reason::is_error(c.reason_code)) {
            connection_lost(reason_error(c.reason_code, errc::protocol_error), now);
            return;
        }
        keep_alive_ = c.server_keep_alive.value_or(opts_.keep_alive_seconds);
        {
            Guard g { lock_ };
            server_.receive_maximum = c.receive_maximum;
            server_.maximum_packet_size = c.maximum_packet_size;
            server_.maximum_qos = c.maximum_qos;
            server_.retain_available = c.retain_available;
            server_.topic_alias_maximum = c.topic_alias_maximum;
            server_.keep_alive = keep_alive_;
        }
        reset_aliases(c.topic_alias_maximum);
        // Keep an assigned identifier to resume the session with.
        if (!c.assigned_client_identifier.empty() && c.assigned_client_identifier.size() <= assigned_id_cap) {
            std::memcpy(assigned_id_, c.assigned_client_identifier.data(), c.assigned_client_identifier.size());
            assigned_id_len_ = c.assigned_client_identifier.size();
        }
        connected_ok(c.session_present);
    }

    void connected_ok(bool session_present) {
        state_ = State::Connected;
        clean_session_ = false; // resume the session on reconnect
        backoff_ms_ = opts_.reconnect_delay_min_ms;
        {
            Guard g { lock_ };
            ++connects_;
            subs_.connected(session_present);
        }
        events_.on_connect(session_present);
    }

    // ---- writing ------------------------------------------------------------------

    void begin_write(std::int64_t now) {
        write_active_ = true;
        cursor_ = 0;
        batch_n_ = 0;
        batch_disconnect_ = false;
        last_tx_ = now;
    }

    // The buffers that write the encoded PUBLISH `e` (batch entry k): e
    // itself, or, with an outgoing topic alias, a rewritten header around
    // e's own bytes. Returns how many (at most 4).
    std::size_t publish_buffers(std::span<const std::uint8_t> e, std::size_t k, Buf* out) {
        if (alias_out_count_ == 0) {
            out[0] = Buf { e.data(), e.size() };
            return 1;
        }
        const auto l = codec::v5::publish_layout(e);
        if (!l || l->topic_length == 0 || l->topic_length > b_.alias_len) {
            out[0] = Buf { e.data(), e.size() };
            return 1;
        }
        const std::string_view t { reinterpret_cast<const char*>(e.data() + l->header_length + 2), l->topic_length };
        bool known = false;
        const std::uint16_t alias = alias_for(t, known);

        // [first byte][remaining length] [topic, or none][packet id]
        // [properties length][topic alias][the rest of e: properties, payload]
        const auto rest = e.subspan(l->properties_begin);
        const std::uint32_t pl = l->properties_length + 3;
        const std::size_t topic_field = 2 + (known ? 0 : l->topic_length);
        const std::size_t rl = topic_field + l->packet_id_length + codec::varint_size(pl) + 3 + rest.size();
        std::uint8_t* s = b_.alias_scratch + k * alias_scratch_per_message;
        std::uint8_t* w = s;
        *w++ = e[0];
        w += codec::write_varint(w, static_cast<std::uint32_t>(rl));
        std::size_t n = 0;
        if (known) { // the topic is replaced by the alias
            *w++ = 0;
            *w++ = 0;
            for (std::size_t i = 0; i < l->packet_id_length; ++i)
                *w++ = e[l->header_length + 2 + l->topic_length + i];
        } else { // first use: the topic, and the alias to remember it by
            out[n++] = Buf { s, static_cast<std::size_t>(w - s) };
            out[n++] = Buf { e.data() + l->header_length, 2 + l->topic_length + l->packet_id_length };
            s = w;
        }
        w += codec::write_varint(w, pl);
        *w++ = static_cast<std::uint8_t>(codec::v5::PropertyId::topic_alias);
        *w++ = static_cast<std::uint8_t>(alias >> 8);
        *w++ = static_cast<std::uint8_t>(alias & 0xFFu);
        out[n++] = Buf { s, static_cast<std::size_t>(w - s) };
        out[n++] = Buf { rest.data(), rest.size() };
        return n;
    }

    // Alias for topic t; known is set if the broker already has it (else
    // this write establishes it, replacing the least recently used).
    std::uint16_t alias_for(std::string_view t, bool& known) {
        std::size_t victim = 0;
        for (std::size_t a = 0; a < alias_out_count_; ++a) {
            if (b_.alias_out_len[a] == t.size() && std::memcmp(b_.alias_out + a * b_.alias_len, t.data(), t.size()) == 0) {
                b_.alias_out_used[a] = ++alias_tick_;
                known = true;
                return static_cast<std::uint16_t>(a + 1);
            }
            if (b_.alias_out_used[a] < b_.alias_out_used[victim])
                victim = a;
        }
        std::memcpy(b_.alias_out + victim * b_.alias_len, t.data(), t.size());
        b_.alias_out_len[victim] = static_cast<std::uint16_t>(t.size());
        b_.alias_out_used[victim] = ++alias_tick_;
        known = false;
        return static_cast<std::uint16_t>(victim + 1);
    }

    // A new connection: neither side remembers any alias.
    void reset_aliases(std::uint16_t server_topic_alias_maximum) {
        alias_out_count_ = opts_.topic_aliases_out < server_topic_alias_maximum ? opts_.topic_aliases_out : server_topic_alias_maximum;
        for (std::size_t a = 0; a < opts_.topic_aliases_out; ++a) {
            b_.alias_out_len[a] = 0;
            b_.alias_out_used[a] = 0;
        }
        alias_tick_ = 0;
        for (std::size_t a = 0; a < opts_.topic_aliases_in; ++a)
            b_.alias_in_len[a] = 0;
    }

    // What the broker allows (MQTT 5 CONNACK); no limits in 3.1.1. Lock held.
    OutboundQueue::SendLimits send_limits_locked(std::int64_t now) const {
        OutboundQueue::SendLimits l;
        l.max_qos1_inflight = server_.receive_maximum;
        if (server_.maximum_packet_size != 0)
            l.max_packet_size = server_.maximum_packet_size;
        l.max_qos = server_.maximum_qos;
        l.retain = server_.retain_available;
        l.now_ms = now;
        return l;
    }

    // Slots were freed (lock held): refill from the backlog; true if all is
    // delivered.
    bool after_release_locked() {
        if (backlog_)
            backlog_->refill();
        return drained_locked();
    }

    // Drop queued messages the broker's limits forbid (queued before they
    // were known), reporting each through on_publish_refused.
    void drop_forbidden(std::int64_t now) {
        for (;;) {
            char topic_copy[256];
            std::size_t topic_len = 0;
            std::uint8_t reason = 0;
            bool drained = false;
            {
                Guard g { lock_ };
                std::string_view t;
                reason = queue_.pending_head_violation(send_limits_locked(now), t);
                if (reason == 0)
                    return;
                topic_len = t.size() < sizeof topic_copy ? t.size() : sizeof topic_copy;
                if (topic_len > 0)
                    std::memcpy(topic_copy, t.data(), topic_len);
                queue_.drop_pending_head(ids_, reason);
                drained = after_release_locked();
            }
            events_.on_space();
            if (drained)
                events_.on_drained();
            if (reason != OutboundQueue::expired)
                events_.on_publish_refused({ topic_copy, topic_len }, reason);
        }
    }

    void build_batch(std::int64_t now) {
        nbufs_ = 0;
        begin_write(now);

        if (state_ == State::Stopping && disconnect_wanted_) {
            codec::encode_disconnect({ b_.ctrl, codec::disconnect_size });
            b_.bufs[nbufs_++] = Buf { b_.ctrl, codec::disconnect_size };
            batch_disconnect_ = true;
            disconnect_wanted_ = false;
            return;
        }
        // Control packets: PINGREQ and PUBACKs for received QoS 1 messages.
        std::size_t ctrl_len = 0;
        if (ping_wanted_) {
            ctrl_len += codec::encode_pingreq({ b_.ctrl, codec::pingreq_size });
            ping_wanted_ = false;
            ping_outstanding_ = true;
        }
        for (std::size_t k = 0; k < acks_count_; ++k)
            ctrl_len += codec::encode_puback({ b_.ctrl + ctrl_len, codec::puback_size }, b_.acks[k]);
        acks_writing_ = acks_count_;
        acks_count_ = 0;
        if (ctrl_len)
            b_.bufs[nbufs_++] = Buf { b_.ctrl, ctrl_len };

        drop_forbidden(now);
        if (!write_active_) // an event closed the connection
            return;
        Guard g { lock_ };
        // One SUBSCRIBE or UNSUBSCRIBE per write.
        const auto si = subs_.next_to_send();
        if (si != SubscriptionTable::npos) {
            const std::uint16_t id = ids_.acquire();
            if (id != 0) {
                const auto& e = subs_.entry(si);
                const std::span<std::uint8_t> out { b_.sub, b_.sub_size };
                const bool sub = e.state == SubscriptionTable::State::WantSubscribe;
                std::size_t len = 0;
                if (!v5())
                    len = sub ? codec::encode_subscribe(out, id, subs_.filter(si), e.qos) : codec::encode_unsubscribe(out, id, subs_.filter(si));
                else if (sub)
                    len = codec::v5::encode_subscribe(out, id, subs_.filter(si), codec::v5::SubscribeOptions { .qos = e.qos });
                else
                    len = codec::v5::encode_unsubscribe(out, id, subs_.filter(si));
                subs_.mark_sent(si, id);
                b_.bufs[nbufs_++] = Buf { b_.sub, len };
            }
        }
        batch_n_ = queue_.take_for_write(b_.batch, b_.batch_cap, opts_.max_write_batch_bytes, send_limits_locked(now));
        for (std::size_t k = 0; k < batch_n_; ++k)
            nbufs_ += publish_buffers(queue_.encoded(b_.batch[k]), k, b_.bufs + nbufs_);
    }

    void finish_write(std::int64_t now) {
        write_active_ = false;
        acks_writing_ = 0;
        nbufs_ = cursor_ = 0;
        if (batch_n_ > 0) {
            bool drained = false;
            {
                Guard g { lock_ };
                queue_.write_done(b_.batch, batch_n_, ids_);
                drained = after_release_locked();
            }
            batch_n_ = 0;
            events_.on_space();
            if (drained)
                events_.on_drained();
        }
        if (batch_disconnect_) {
            batch_disconnect_ = false;
            finish_stop();
            return;
        }
        if (read_paused_)
            resume_read(now);
    }

    // ---- reading ---------------------------------------------------------------

    void resume_read(std::int64_t now) {
        read_paused_ = false;
        if (state_ != State::Connected && state_ != State::Stopping)
            return;
        process_rx(now);
    }

    // Parse and handle every complete packet in the receive buffer. Pauses
    // reading (read_paused_) when there is no room to queue more PUBACKs.
    void process_rx(std::int64_t now) {
        const auto epoch = epoch_;
        std::size_t pos = 0;
        while (pos < rx_len_) {
            const std::span<const std::uint8_t> avail { b_.rx + pos, rx_len_ - pos };
            if (skip_remaining_ > 0) {
                const std::size_t n = skip_remaining_ < avail.size() ? skip_remaining_ : avail.size();
                skip_remaining_ -= n;
                pos += n;
                continue;
            }
            codec::Header h {};
            const auto status = codec::parse_header(avail, h);
            if (status == codec::ParseStatus::NeedMore)
                break;
            if (status == codec::ParseStatus::Malformed) {
                connection_lost({ errc::protocol_error, 0 }, now);
                return;
            }
            if (h.total_length() > b_.rx_cap) {
                if (h.type != codec::PacketType::PUBLISH) {
                    connection_lost({ errc::protocol_error, 0 }, now);
                    return;
                }
                // Too big to receive: acknowledge it if QoS 1, then skip it.
                const std::uint8_t qos = static_cast<std::uint8_t>((h.flags >> 1) & 0x3u);
                if (qos > 0) {
                    const std::size_t need = h.header_length + 2;
                    if (avail.size() < need)
                        break;
                    const std::size_t tlen = static_cast<std::size_t>((avail[h.header_length] << 8) | avail[h.header_length + 1]);
                    if (h.header_length + 2 + tlen + 2 > b_.rx_cap) {
                        // Cannot even see the packet id; skip without acking.
                    } else {
                        if (avail.size() < h.header_length + 2 + tlen + 2)
                            break;
                        if (acks_count_ == b_.acks_cap) {
                            read_paused_ = true;
                            break;
                        }
                        const std::size_t id_pos = h.header_length + 2 + tlen;
                        b_.acks[acks_count_++] = static_cast<std::uint16_t>((avail[id_pos] << 8) | avail[id_pos + 1]);
                    }
                }
                {
                    Guard g { lock_ };
                    ++skipped_oversize_;
                }
                skip_remaining_ = h.total_length();
                continue;
            }
            if (avail.size() < h.total_length())
                break;
            if (h.type == codec::PacketType::PUBLISH && ((h.flags >> 1) & 0x3u) > 0 && acks_count_ == b_.acks_cap) {
                read_paused_ = true;
                break;
            }
            handle_packet(h, avail.subspan(h.header_length, h.remaining_length), now);
            if (epoch != epoch_)
                return; // connection closed while handling
            pos += h.total_length();
        }
        if (pos > 0) {
            std::memmove(b_.rx, b_.rx + pos, rx_len_ - pos);
            rx_len_ -= pos;
        }
    }

    void handle_packet(const codec::Header& h, std::span<const std::uint8_t> body, std::int64_t now) {
        using codec::PacketType;
        if (state_ == State::AwaitConnack) {
            if (v5()) {
                const auto c = h.type == PacketType::CONNACK ? codec::v5::decode_connack(body) : std::nullopt;
                if (!c) {
                    connection_lost({ errc::protocol_error, 0 }, now);
                    return;
                }
                on_connack_v5(*c, now);
                return;
            }
            const auto c = h.type == PacketType::CONNACK ? codec::decode_connack(body) : std::nullopt;
            if (!c) {
                connection_lost({ errc::protocol_error, 0 }, now);
                return;
            }
            on_connack(*c, now);
            return;
        }
        if (v5()) {
            handle_packet_v5(h, body, now);
            return;
        }
        switch (h.type) {
        case PacketType::PUBLISH: {
            const auto p = codec::decode_publish(h.flags, body);
            if (!p || p->qos > 1) {
                connection_lost({ errc::protocol_error, 0 }, now);
                return;
            }
            deliver(p->topic, p->payload, p->qos, p->retain, p->dup, p->packet_id);
            break;
        }
        case PacketType::PUBACK: {
            const auto id = codec::decode_packet_id(body);
            if (!id) {
                connection_lost({ errc::protocol_error, 0 }, now);
                return;
            }
            on_puback(*id, codec::v5::reason::success);
            break;
        }
        case PacketType::SUBACK: {
            const auto s = codec::decode_suback(body);
            if (!s) {
                connection_lost({ errc::protocol_error, 0 }, now);
                return;
            }
            on_suback(s->packet_id, s->return_code);
            break;
        }
        case PacketType::UNSUBACK: {
            const auto id = codec::decode_packet_id(body);
            if (!id) {
                connection_lost({ errc::protocol_error, 0 }, now);
                return;
            }
            on_unsuback(*id, codec::v5::reason::success);
            break;
        }
        case PacketType::PINGRESP:
            break;
        default:
            connection_lost({ errc::protocol_error, 0 }, now);
            break;
        }
    }

    void handle_packet_v5(const codec::Header& h, std::span<const std::uint8_t> body, std::int64_t now) {
        using codec::PacketType;
        namespace v5 = codec::v5;
        switch (h.type) {
        case PacketType::PUBLISH: {
            const auto p = v5::decode_publish(h.flags, body);
            if (!p || p->qos > 1) {
                connection_lost({ errc::protocol_error, 0 }, now);
                return;
            }
            std::string_view topic_name = p->topic;
            if (p->topic_alias != 0) {
                if (p->topic_alias > opts_.topic_aliases_in) { // more than we allowed
                    connection_lost(reason_error(v5::reason::topic_alias_invalid, errc::protocol_error), now);
                    return;
                }
                const std::size_t a = p->topic_alias - 1u;
                char* stored = b_.alias_in + a * b_.alias_len;
                if (!topic_name.empty()) { // (re)defines the alias
                    const bool fits = topic_name.size() <= b_.alias_len;
                    if (fits)
                        std::memcpy(stored, topic_name.data(), topic_name.size());
                    b_.alias_in_len[a] = fits ? static_cast<std::uint16_t>(topic_name.size()) : 0;
                } else if (b_.alias_in_len[a] == 0) { // never defined, or too long to keep
                    connection_lost(reason_error(v5::reason::protocol_error, errc::protocol_error), now);
                    return;
                } else {
                    topic_name = { stored, b_.alias_in_len[a] };
                }
            }
            // QoS 1 messages not yet acknowledged, beyond what we allowed.
            if (p->qos == 1 && opts_.receive_maximum && acks_count_ + acks_writing_ >= *opts_.receive_maximum) {
                connection_lost(reason_error(v5::reason::receive_maximum_exceeded, errc::protocol_error), now);
                return;
            }
            deliver(topic_name, p->payload, p->qos, p->retain, p->dup, p->packet_id, p->properties);
            break;
        }
        case PacketType::PUBACK: {
            const auto a = v5::decode_ack(body);
            if (!a) {
                connection_lost({ errc::protocol_error, 0 }, now);
                return;
            }
            on_puback(a->packet_id, a->reason_code);
            break;
        }
        case PacketType::SUBACK: {
            const auto s = v5::decode_suback(body);
            if (!s || s->reason_codes.size() != 1) { // one filter per SUBSCRIBE
                connection_lost({ errc::protocol_error, 0 }, now);
                return;
            }
            on_suback(s->packet_id, s->reason_codes[0]);
            break;
        }
        case PacketType::UNSUBACK: {
            const auto s = v5::decode_unsuback(body);
            if (!s || s->reason_codes.size() != 1) {
                connection_lost({ errc::protocol_error, 0 }, now);
                return;
            }
            on_unsuback(s->packet_id, s->reason_codes[0]);
            break;
        }
        case PacketType::DISCONNECT: {
            const auto d = v5::decode_disconnect(body);
            if (!d) {
                connection_lost({ errc::protocol_error, 0 }, now);
                return;
            }
            {
                Guard g { lock_ };
                ++broker_disconnects_;
                last_disconnect_reason_ = d->reason_code;
            }
            connection_lost(reason_error(d->reason_code, errc::disconnected_by_broker), now);
            break;
        }
        case PacketType::PINGRESP:
            break;
        default: // including AUTH: no authentication method was offered
            connection_lost({ errc::protocol_error, 0 }, now);
            break;
        }
    }

    // A received PUBLISH, either version.
    void deliver(std::string_view topic_name, std::span<const std::uint8_t> payload, std::uint8_t qos, bool retain, bool dup,
        std::uint16_t packet_id, codec::v5::Properties properties = {}) {
        Message m { topic_name, payload, qos, retain, dup, false, 0, properties };
        {
            Guard g { lock_ };
            ++received_;
            m.matched = subs_.match(topic_name, m.tag);
        }
        events_.on_message(m);
        if (qos == 1)
            b_.acks[acks_count_++] = packet_id;
    }

    void on_puback(std::uint16_t packet_id, std::uint8_t reason_code) {
        bool drained = false;
        const bool refused = codec::v5::reason::is_error(reason_code);
        char topic_copy[256]; // a refused message's topic, for the event
        std::size_t topic_len = 0;
        {
            Guard g { lock_ };
            if (refused) {
                ++publish_refused_;
                last_publish_refusal_ = reason_code;
                const auto t = queue_.topic_of(packet_id);
                topic_len = t.size() < sizeof topic_copy ? t.size() : sizeof topic_copy;
                if (topic_len > 0) // empty for an unknown packet id
                    std::memcpy(topic_copy, t.data(), topic_len);
            }
            queue_.ack(packet_id, ids_);
            drained = after_release_locked();
        }
        events_.on_space();
        if (drained)
            events_.on_drained();
        if (refused)
            events_.on_publish_refused({ topic_copy, topic_len }, reason_code);
    }

    void on_suback(std::uint16_t packet_id, std::uint8_t reason_code) {
        const bool granted = reason_code < 0x80;
        std::uint64_t tag = 0;
        std::string_view filter;
        SubscriptionTable::Index i;
        {
            Guard g { lock_ };
            i = subs_.suback(packet_id, granted, ids_);
            if (i != SubscriptionTable::npos) {
                tag = subs_.entry(i).tag;
                filter = subs_.filter(i);
            }
        }
        if (i != SubscriptionTable::npos)
            events_.on_subscribe_result(tag, filter, reason_code);
    }

    void on_unsuback(std::uint16_t packet_id, std::uint8_t reason_code) {
        std::string_view filter;
        SubscriptionTable::Index i;
        {
            Guard g { lock_ };
            i = subs_.unsuback(packet_id, ids_);
            if (i != SubscriptionTable::npos)
                filter = subs_.filter(i);
        }
        if (i != SubscriptionTable::npos)
            events_.on_unsubscribe_result(filter, reason_code);
    }

    // ---- data -------------------------------------------------------------------

    struct ServerLimits {
        std::uint16_t receive_maximum = 65'535;
        std::uint32_t maximum_packet_size = 0;
        std::uint8_t maximum_qos = 2;
        bool retain_available = true;
        std::uint16_t topic_alias_maximum = 0;
        std::uint16_t keep_alive = 0;
    };

    SessionOptions opts_;
    SessionEvents& events_;
    Lock& lock_;
    ConfigError error_;
    Arena arena_;

    // Shared with the publishing side (lock_)
    OutboundQueue queue_;
    SubscriptionTable subs_;
    PacketIds ids_;
    Backlog* backlog_ = nullptr;
    ServerLimits server_;
    bool stopped_ = false;
    std::uint64_t rejected_ = 0;
    std::uint64_t too_large_ = 0;
    std::uint64_t received_ = 0;
    std::uint64_t skipped_oversize_ = 0;
    std::uint64_t connects_ = 0;
    std::uint64_t connection_losses_ = 0;
    std::uint64_t publish_refused_ = 0;
    std::uint8_t last_publish_refusal_ = 0;
    std::uint64_t broker_disconnects_ = 0;
    std::uint8_t last_disconnect_reason_ = 0;

    // I/O side only
    Buffers b_;
    const bool v5_;
    State state_ = State::Idle;
    std::uint64_t epoch_ = 0;
    bool connect_requested_ = false;
    std::int64_t state_since_ = 0;
    std::int64_t reconnect_at_ = 0;
    std::int64_t last_rx_ = 0;
    std::int64_t last_tx_ = 0;

    std::size_t rx_len_ = 0;
    std::size_t skip_remaining_ = 0;
    bool read_paused_ = false;

    std::size_t acks_count_ = 0;
    std::size_t acks_writing_ = 0; // PUBACKs in the write in progress

    bool write_active_ = false;
    std::size_t nbufs_ = 0;
    std::size_t cursor_ = 0;
    std::size_t batch_n_ = 0;
    bool batch_disconnect_ = false;
    bool connect_pending_ = false;
    std::size_t connect_len_ = 0;

    std::size_t alias_out_count_ = 0; // in use on this connection
    std::uint64_t alias_tick_ = 0;

    codec::ConnectFields connect311_;
    codec::v5::ConnectFields connect5_;
    char assigned_id_[assigned_id_cap] {};
    std::size_t assigned_id_len_ = 0;
    bool clean_session_;
    std::uint16_t keep_alive_; // in effect for this connection
    bool ping_wanted_ = false;
    bool ping_outstanding_ = false;
    bool disconnect_wanted_ = false;
    std::int64_t backoff_ms_;
};

} // namespace fusemqtt::core

#endif
