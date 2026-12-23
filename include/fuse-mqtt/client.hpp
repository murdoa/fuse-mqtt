#ifndef FUSE_MQTT_CLIENT_HPP
#define FUSE_MQTT_CLIENT_HPP

// fuse-mqtt client: MQTT 3.1.1 or 5, QoS 0/1, publish and subscribe, with all
// memory sized at construction and no heap allocation once connected.
//
// The protocol itself is core::Session (core/session.hpp), which also runs
// on microcontrollers; this class drives it with Boost.Asio: a transport,
// a timer, worker threads publishing under a mutex.
//
// Threading
//   The client runs on one boost::asio::io_context, which must be run by a
//   single thread. publish(), subscribe(), unsubscribe(), stats() and stop()
//   may be called from any thread. Callbacks run on the io_context thread;
//   they may call back into the client.
//
// Memory
//   - outbound queue: outbound_slots x outbound_slot_size bytes
//   - receive buffer: receive_buffer_size bytes
//   - subscriptions:  max_subscriptions x max_filter_length bytes
//   Asynchronous operations take their memory from fixed per-operation
//   slots (see handler_memory.hpp). Resolving and connecting to the broker
//   may allocate transiently; nothing grows while the broker is unreachable.
//
// Delivery
//   QoS 1 messages stay in the queue until PUBACK. If the connection drops,
//   unacknowledged messages are re-sent with DUP set after reconnecting.
//   The first connection uses `clean_session` as configured; reconnections
//   resume the session (clean_session = 0) so the broker keeps queued
//   messages and subscriptions. If the broker did not keep the session,
//   subscriptions are restored automatically.
//
// MQTT 5 (ClientOptions::protocol)
//   The same client, with MQTT 5 packets. `clean_session` sets Clean Start on
//   the first connection; how long the broker keeps the session is the
//   Session Expiry Interval (`session_expiry_interval`; if unset, 0 with
//   clean_session and "never" without, which matches 3.1.1). Reason codes
//   reach the caller: a refused CONNACK or a DISCONNECT from the broker as
//   the error passed to on_connection_lost (category reason_category()),
//   PUBACK errors through on_publish_refused, SUBACK and UNSUBACK codes
//   through on_subscribe_result and on_unsubscribe_result.


#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <new>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>

#include <boost/asio/bind_allocator.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/post.hpp>
#include <boost/asio/steady_timer.hpp>
#include <boost/asio/write.hpp>

#include "core/session.hpp"
#include "core/types.hpp"
#include "codec.hpp"
#include "codec5.hpp"
#include "errors.hpp"
#include "handler_memory.hpp"
#include "outbound_queue.hpp"
#include "packet_ids.hpp"
#include "spool.hpp"
#include "subscription_table.hpp"
#include "topic.hpp"
#include "transport.hpp"

namespace fusemqtt {

struct WillOptions {
    std::string topic;
    std::string payload;
    std::uint8_t qos = 0;
    bool retain = false;
};

struct ClientOptions {
    Protocol protocol = Protocol::V311;

    // Broker and session
    std::string host = "localhost";
    std::string port = "1883";
    std::string client_id;
    std::uint16_t keep_alive_seconds = 30; // 0 disables keep alive and dead-link detection
    bool clean_session = true;             // first connection only
    std::optional<WillOptions> will;
    std::optional<std::string> username;
    std::optional<std::string> password;
    // MQTT 5: seconds the broker keeps the session after a disconnect
    // (0xFFFFFFFF: never expires). Unset: 0 with clean_session, else never.
    std::optional<std::uint32_t> session_expiry_interval;
    // MQTT 5: most QoS 1 messages the broker may send before we acknowledge
    // them (Receive Maximum). Unset: not sent, so 65,535. A broker that
    // exceeds it is disconnected (0x93). The client also sends Maximum
    // Packet Size = receive_buffer_size, so the broker drops larger messages
    // instead of sending them.
    std::optional<std::uint16_t> receive_maximum;
    // MQTT 5 topic aliases, off unless set. Out: up to this many topics are
    // sent as a 2-byte alias after their first use (within the broker's
    // Topic Alias Maximum; least recently used replaced). In: the Topic Alias
    // Maximum we send, so the broker may do the same. Topics longer than
    // topic_alias_length are never aliased (in: one the broker aliases is
    // then unusable, and the connection is dropped if it is used).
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

    // Optional disk spool (see spool.hpp). Off unless spool.path is set.
    SpoolOptions spool;

    // Timing
    std::chrono::milliseconds connect_timeout { 10'000 };
    std::chrono::milliseconds reconnect_delay_min { 100 };
    std::chrono::milliseconds reconnect_delay_max { 30'000 };
};

struct ClientStats {
    // outbound
    std::size_t queued = 0;   // messages currently held
    std::size_t capacity = 0; // outbound_slots
    std::uint64_t enqueued = 0;
    std::uint64_t dropped_overflow = 0;
    std::uint64_t rejected = 0;
    std::uint64_t too_large = 0;
    std::uint64_t dropped_on_disconnect = 0;
    std::uint64_t acked = 0;
    std::uint64_t resent = 0;
    std::size_t packet_ids_in_use = 0; // outbound QoS 1 messages and subscription requests awaiting an ack
    // disk spool (all zero without one)
    std::uint64_t spool_stored = 0;     // messages in the spool file
    std::uint64_t spool_unread = 0;     // of which not yet moved to memory
    std::uint64_t spool_bytes_used = 0;
    std::uint64_t spool_capacity_bytes = 0;
    std::uint64_t spool_recovered = 0;  // found in the file at start-up
    std::uint64_t spool_dropped = 0;    // dropped from a full spool by DropOldest
    std::uint64_t spool_corrupt = 0;    // lost to a damaged record
    std::uint64_t spool_io_errors = 0;  // failed writes (those messages were rejected)
    // inbound
    std::uint64_t received = 0;
    std::uint64_t skipped_oversize = 0;
    // connection
    std::uint64_t connects = 0;
    std::uint64_t connection_losses = 0;
    // MQTT 5 (zero in 3.1.1)
    std::uint64_t publish_refused = 0;      // PUBACKs with an error reason code (those messages were not accepted)
    std::uint64_t dropped_by_limits = 0;    // queued messages the broker's limits forbid sending (too large, QoS, retain)
    std::uint64_t dropped_expired = 0;      // queued messages whose Message Expiry passed before they were sent
    std::uint8_t last_publish_refusal = 0;  // its reason code
    std::uint64_t broker_disconnects = 0;   // DISCONNECTs received from the broker
    std::uint8_t last_disconnect_reason = 0;
    // What the broker allows, from the last CONNACK (MQTT 5; 3.1.1 brokers
    // state no limits, and the defaults below apply)
    std::uint16_t server_receive_maximum = 65'535;
    std::uint32_t server_maximum_packet_size = 0; // 0: no limit
    std::uint8_t server_maximum_qos = 2;
    bool server_retain_available = true;
    std::uint16_t server_topic_alias_maximum = 0;
    std::uint16_t keep_alive_seconds = 0;         // in effect: ours, or the broker's Server Keep Alive
    // diagnostics: async operations that had to use the heap
    std::uint64_t handler_heap_fallbacks = 0;
};

struct ClientCallbacks {
    std::function<void(bool session_present)> on_connect;
    std::function<void(const boost::system::error_code&)> on_connection_lost;
    std::function<void(const Message&)> on_message;
    // granted is false if the broker refused the subscription
    std::function<void(std::uint64_t tag, std::string_view filter, bool granted)> on_suback;
    // As on_suback, with the broker's code: the granted QoS (0 or 1), or a
    // failure (0x80 and up; in MQTT 5 the reason, e.g. 0x87 not authorized).
    std::function<void(std::uint64_t tag, std::string_view filter, std::uint8_t reason_code)> on_subscribe_result;
    // UNSUBACK: 0 in 3.1.1; in MQTT 5 the reason code (0x11: there was no
    // such subscription).
    std::function<void(std::string_view filter, std::uint8_t reason_code)> on_unsubscribe_result;
    // MQTT 5: the broker acknowledged a QoS 1 message with an error reason
    // code (e.g. 0x87 not authorized, 0x97 quota exceeded), or a queued
    // message was dropped unsent because the broker's CONNACK forbids it
    // (0x95 packet too large, 0x9B QoS not supported, 0x9A retain not
    // supported). The message is not retried. `topic` is a view valid during
    // the call.
    std::function<void(std::string_view topic, std::uint8_t reason_code)> on_publish_refused;
};

template <typename Transport>
class Client : public std::enable_shared_from_this<Client<Transport>> {
    struct Private { };
    using Session = core::Session<std::mutex>;

public:
    using clock = std::chrono::steady_clock;

    template <typename... TransportArgs>
    static std::shared_ptr<Client> create(boost::asio::io_context& io, ClientOptions options, ClientCallbacks callbacks, TransportArgs&&... args) {
        return std::make_shared<Client>(Private {}, io, std::move(options), std::move(callbacks), std::forward<TransportArgs>(args)...);
    }

    template <typename... TransportArgs>
    Client(Private, boost::asio::io_context& io, ClientOptions options, ClientCallbacks callbacks, TransportArgs&&... args)
        : io_ { io }
        , opts_ { std::move(options) }
        , cb_ { std::move(callbacks) }
        , transport_ { io, std::forward<TransportArgs>(args)... }
        , timer_ { io }
        , events_ { *this }
        , sopts_ { session_options(opts_) }
        , block_ { allocate(sopts_) }
        , session_ { sopts_, { block_.get(), Session::memory_needed(sopts_) }, events_, mutex_ }
        , bufs_ { std::make_unique<boost::asio::const_buffer[]>(2 + 4 * std::max<std::size_t>(opts_.max_write_batch, 1)) } {
        if (!opts_.spool.path.empty()) {
            spool_ = std::make_unique<FileSpool>(opts_.spool, opts_.outbound_slot_size, opts_.outbound_slots);
            if (session_.v5())
                props_scratch_ = std::make_unique<std::uint8_t[]>(session_.slot_size());
            std::lock_guard lock { mutex_ };
            if (spool_->mode() == SpoolOptions::Mode::WriteAhead)
                session_.set_release_hook_locked(
                    [](void* self, std::uint64_t seq) { static_cast<Client*>(self)->spool_->release(seq); }, this);
            session_.set_backlog_locked(&backlog_);
            refill_locked(); // messages left from a previous run
        }
    }

    Client(const Client&) = delete;
    Client& operator=(const Client&) = delete;

    // ---- control ----------------------------------------------------------

    // Start connecting. Reconnects automatically until stop().
    void start() {
        boost::asio::post(io_, [self = this->shared_from_this()] { self->do_start(); });
    }

    // Send DISCONNECT if connected, then close. Messages still queued stay
    // queued (call wait_until_drained() first to deliver them).
    void stop() {
        {
            std::lock_guard lock { mutex_ };
            session_.stop_locked();
        }
        space_cv_.notify_all();
        drained_cv_.notify_all();
        boost::asio::post(io_, [self = this->shared_from_this()] { self->do_stop(); });
    }

    bool connected() const { return connected_.load(std::memory_order_acquire); }

    // Wait until every queued message has been written (QoS 0) or
    // acknowledged (QoS 1). Must not be called on the io_context thread.
    bool wait_until_drained(std::chrono::milliseconds timeout) {
        std::unique_lock lock { mutex_ };
        return drained_cv_.wait_for(lock, timeout, [&] { return session_.drained_locked() || session_.stopped_locked(); })
            && session_.drained_locked();
    }

    // ---- publish ----------------------------------------------------------

    PublishResult publish(std::string_view topic_name, std::span<const std::uint8_t> payload, std::uint8_t qos = 0, bool retain = false) {
        return publish(topic_name, payload, qos, retain, PublishOptions {});
    }

    // With MQTT 5 message properties.
    PublishResult publish(std::string_view topic_name, std::span<const std::uint8_t> payload, std::uint8_t qos, bool retain,
        const PublishOptions& po) {
        if (!topic::valid_name(topic_name))
            return PublishResult::InvalidTopic;
        if (qos > 1)
            return PublishResult::InvalidQoS;
        if (!po.empty() && !session_.v5())
            return PublishResult::PropertiesNotSupported;
        const auto props = po.properties();
        const auto now = now_ms();

        PublishResult result = PublishResult::Queued;
        {
            std::unique_lock lock { mutex_ };
            std::size_t size = 0;
            result = session_.check_locked(topic_name, payload.size(), qos, retain, props, size);
            if (result != PublishResult::Queued)
                return result;
            // With a spool: write-ahead sends everything through it; overflow
            // uses it once memory is full, and keeps using it while it holds
            // anything, so messages stay in order.
            if (spool_ && (spool_->mode() == SpoolOptions::Mode::WriteAhead || spool_->has_unread() || session_.full_locked())) {
                result = publish_to_spool(lock, topic_name, payload, qos, retain, props);
                if (!queued(result))
                    return result;
                refill_locked();
                lock.unlock();
                wake();
                return result;
            }
            if (opts_.overflow == OverflowPolicy::Block && session_.full_locked()) {
                if (io_.get_executor().running_in_this_thread())
                    return PublishResult::WouldDeadlock;
                space_cv_.wait(lock, [&] { return !session_.full_locked() || session_.stopped_locked(); });
                if (session_.stopped_locked())
                    return PublishResult::Stopped;
            }
            result = session_.enqueue_locked(topic_name, payload, qos, retain, props, now, opts_.overflow == OverflowPolicy::DropOldest);
            if (!queued(result))
                return result;
        }
        wake();
        return result;
    }

    PublishResult publish(std::string_view topic_name, std::string_view payload, std::uint8_t qos = 0, bool retain = false) {
        return publish(topic_name, std::span<const std::uint8_t> { reinterpret_cast<const std::uint8_t*>(payload.data()), payload.size() }, qos, retain);
    }

    PublishResult publish(std::string_view topic_name, std::string_view payload, std::uint8_t qos, bool retain, const PublishOptions& po) {
        return publish(topic_name, std::span<const std::uint8_t> { reinterpret_cast<const std::uint8_t*>(payload.data()), payload.size() }, qos, retain, po);
    }

    // ---- subscribe --------------------------------------------------------

    // Subscribe to `filter` at QoS 0 or 1. `tag` is passed back with every
    // message that matches this filter, and to on_suback.
    SubscribeResult subscribe(std::string_view filter, std::uint8_t qos = 0, std::uint64_t tag = 0) {
        const auto r = session_.subscribe(filter, qos, tag);
        if (r == SubscribeResult::Ok)
            wake();
        return r;
    }

    SubscribeResult unsubscribe(std::string_view filter) {
        const auto r = session_.unsubscribe(filter);
        if (r == SubscribeResult::Ok)
            wake();
        return r;
    }

    // Number of subscriptions the broker has acknowledged.
    std::size_t active_subscriptions() const {
        std::lock_guard lock { mutex_ };
        return session_.active_subscriptions_locked();
    }

    // ---- stats ------------------------------------------------------------

    ClientStats stats() const {
        ClientStats s;
        core::SessionStats c;
        {
            std::lock_guard lock { mutex_ };
            c = session_.stats_locked();
            if (spool_) {
                const auto& sc = spool_->counters();
                s.spool_stored = spool_->stored();
                s.spool_unread = spool_->unread();
                s.spool_bytes_used = spool_->used_bytes();
                s.spool_capacity_bytes = spool_->capacity();
                s.spool_recovered = sc.recovered;
                s.spool_dropped = sc.dropped;
                s.spool_corrupt = sc.corrupt;
                s.spool_io_errors = sc.io_errors;
            }
            s.dropped_expired = c.dropped_expired + spool_expired_;
        }
        s.queued = c.queued;
        s.capacity = c.capacity;
        s.enqueued = c.enqueued;
        s.dropped_overflow = c.dropped_overflow;
        s.rejected = c.rejected;
        s.too_large = c.too_large;
        s.dropped_on_disconnect = c.dropped_on_disconnect;
        s.acked = c.acked;
        s.resent = c.resent;
        s.packet_ids_in_use = c.packet_ids_in_use;
        s.received = c.received;
        s.skipped_oversize = c.skipped_oversize;
        s.connects = c.connects;
        s.connection_losses = c.connection_losses;
        s.publish_refused = c.publish_refused;
        s.dropped_by_limits = c.dropped_by_limits;
        s.last_publish_refusal = c.last_publish_refusal;
        s.broker_disconnects = c.broker_disconnects;
        s.last_disconnect_reason = c.last_disconnect_reason;
        s.server_receive_maximum = c.server_receive_maximum;
        s.server_maximum_packet_size = c.server_maximum_packet_size;
        s.server_maximum_qos = c.server_maximum_qos;
        s.server_retain_available = c.server_retain_available;
        s.server_topic_alias_maximum = c.server_topic_alias_maximum;
        s.keep_alive_seconds = c.keep_alive_seconds;
        s.handler_heap_fallbacks = read_slot_.fallbacks() + write_slot_.fallbacks() + timer_slot_.fallbacks() + wake_slot_.fallbacks();
        return s;
    }

private:
    // ---- construction -----------------------------------------------------

    // The session's view of the options (strings stay in opts_). Throws
    // std::invalid_argument for options the session refuses, as 2.0 did.
    static core::SessionOptions session_options(const ClientOptions& o) {
        if (o.outbound_slots == 0 || o.outbound_slots > PacketIds::capacity / 2)
            throw std::invalid_argument("OutboundQueue: slots must be in 1..32767");
        if (o.outbound_slot_size < 8)
            throw std::invalid_argument("OutboundQueue: slot_size too small");
        if (!core::SubscriptionTable::valid_sizes(o.max_subscriptions, o.max_filter_length))
            throw std::invalid_argument("SubscriptionTable: sizes must be non-zero");
        core::SessionOptions s;
        s.protocol = o.protocol;
        s.client_id = o.client_id;
        s.keep_alive_seconds = o.keep_alive_seconds;
        s.clean_session = o.clean_session;
        if (o.will)
            s.will = core::WillView { o.will->topic,
                { reinterpret_cast<const std::uint8_t*>(o.will->payload.data()), o.will->payload.size() }, o.will->qos, o.will->retain };
        if (o.username)
            s.username = std::string_view { *o.username };
        if (o.password)
            s.password = std::string_view { *o.password };
        s.session_expiry_interval = o.session_expiry_interval;
        s.receive_maximum = o.receive_maximum;
        s.topic_aliases_out = o.topic_aliases_out;
        s.topic_aliases_in = o.topic_aliases_in;
        s.topic_alias_length = o.topic_alias_length;
        s.outbound_slots = o.outbound_slots;
        s.outbound_slot_size = o.outbound_slot_size;
        s.overflow = o.overflow;
        s.receive_buffer_size = o.receive_buffer_size;
        s.max_subscriptions = o.max_subscriptions;
        s.max_filter_length = o.max_filter_length;
        s.max_pending_acks = o.max_pending_acks;
        s.max_write_batch = o.max_write_batch;
        s.max_write_batch_bytes = o.max_write_batch_bytes;
        s.connect_timeout_ms = o.connect_timeout.count();
        s.reconnect_delay_min_ms = o.reconnect_delay_min.count();
        s.reconnect_delay_max_ms = o.reconnect_delay_max.count();
        if (const auto e = Session::check(s); e != core::ConfigError::None)
            throw std::invalid_argument(core::message(e));
        return s;
    }

    struct FreeBlock {
        void operator()(std::byte* p) const { ::operator delete(p, std::align_val_t { core::max_align }); }
    };
    using Block = std::unique_ptr<std::byte, FreeBlock>;

    // The session's memory: one block, allocated once.
    static Block allocate(const core::SessionOptions& s) {
        return Block { static_cast<std::byte*>(::operator new(Session::memory_needed(s), std::align_val_t { core::max_align })) };
    }

    // ---- session events (io thread, lock not held) -------------------------

    struct Events final : core::SessionEvents {
        explicit Events(Client& client)
            : c { client } { }
        Client& c;
        void on_connect(bool session_present) override {
            c.connected_.store(true, std::memory_order_release);
            if (c.cb_.on_connect)
                c.cb_.on_connect(session_present);
        }
        void on_connection_lost(core::Error e) override {
            c.connected_.store(false, std::memory_order_release);
            if (c.cb_.on_connection_lost)
                c.cb_.on_connection_lost(to_error_code(e, c.transport_error_));
        }
        void on_message(const Message& m) override {
            if (c.cb_.on_message)
                c.cb_.on_message(m);
        }
        void on_subscribe_result(std::uint64_t tag, std::string_view filter, std::uint8_t reason_code) override {
            if (c.cb_.on_suback)
                c.cb_.on_suback(tag, filter, reason_code < 0x80);
            if (c.cb_.on_subscribe_result)
                c.cb_.on_subscribe_result(tag, filter, reason_code);
        }
        void on_unsubscribe_result(std::string_view filter, std::uint8_t reason_code) override {
            if (c.cb_.on_unsubscribe_result)
                c.cb_.on_unsubscribe_result(filter, reason_code);
        }
        void on_publish_refused(std::string_view topic, std::uint8_t reason_code) override {
            if (c.cb_.on_publish_refused)
                c.cb_.on_publish_refused(topic, reason_code);
        }
        void on_space() override { c.space_cv_.notify_all(); }
        void on_drained() override { c.drained_cv_.notify_all(); }
    };

    // The disk spool, as the session's backlog (called with the lock held).
    struct SpoolBacklog final : core::Backlog {
        explicit SpoolBacklog(Client& client)
            : c { client } { }
        Client& c;
        bool refill() override { return c.refill_locked(); }
        bool empty() const override { return !c.spool_ || c.spool_->empty(); }
    };

    // ---- time -------------------------------------------------------------

    static std::int64_t now_ms() {
        return std::chrono::duration_cast<std::chrono::milliseconds>(clock::now().time_since_epoch()).count() + 1; // never 0
    }
    static std::uint32_t wall_seconds() {
        return static_cast<std::uint32_t>(
            std::chrono::duration_cast<std::chrono::seconds>(std::chrono::system_clock::now().time_since_epoch()).count());
    }

    // ---- disk spool (mutex_ held) -------------------------------------------

    PublishResult publish_to_spool(std::unique_lock<std::mutex>& lock, std::string_view topic_name,
        std::span<const std::uint8_t> payload, std::uint8_t qos, bool retain, const codec::v5::PublishProperties& props) {
        // Properties are stored encoded, except Message Expiry, which is
        // stored as the time it expires (so it also counts down across a
        // restart).
        std::span<const std::uint8_t> blob;
        std::uint32_t expires_at = 0;
        if (session_.v5()) {
            auto rest = props;
            rest.message_expiry.reset();
            blob = { props_scratch_.get(), codec::v5::write_properties({ props_scratch_.get(), session_.slot_size() }, rest) };
            if (props.message_expiry)
                expires_at = static_cast<std::uint32_t>(std::min<std::uint64_t>(std::uint64_t { wall_seconds() } + *props.message_expiry, 0xFFFF'FFFFu));
        }
        PublishResult result = PublishResult::Queued;
        for (;;) {
            switch (spool_->append(topic_name, payload, qos, retain, blob, expires_at)) {
            case FileSpool::Append::Ok:
                return result;
            case FileSpool::Append::TooLarge:
                session_.count_too_large_locked();
                return PublishResult::TooLarge;
            case FileSpool::Append::IoError:
                session_.count_rejected_locked();
                return PublishResult::Rejected;
            case FileSpool::Append::Full:
                break;
            }
            // The spool is full too: apply the overflow policy to it.
            switch (opts_.overflow) {
            case OverflowPolicy::DropOldest:
                if (spool_->drop_oldest()) {
                    result = PublishResult::QueuedDroppedOldest;
                    continue;
                }
                session_.count_rejected_locked(); // write-ahead: the oldest are being sent and cannot be dropped
                return PublishResult::Rejected;
            case OverflowPolicy::RejectNew:
                session_.count_rejected_locked();
                return PublishResult::Rejected;
            case OverflowPolicy::Block:
                if (io_.get_executor().running_in_this_thread())
                    return PublishResult::WouldDeadlock;
                space_cv_.wait(lock, [&] {
                    return spool_->can_append(topic_name.size(), blob.size() + payload.size()) || session_.stopped_locked();
                });
                if (session_.stopped_locked())
                    return PublishResult::Stopped;
                continue;
            }
        }
    }

    // Move spooled messages into free memory slots, oldest first. Returns
    // whether any were moved (the caller must then make sure a write follows).
    bool refill_locked() {
        if (!spool_)
            return false;
        bool moved = false;
        const auto now = now_ms();
        while (spool_->has_unread() && !session_.full_locked()) {
            const auto r = spool_->read_next();
            if (!r)
                break;
            std::optional<std::uint32_t> expiry;
            if (r->expires_at != 0) {
                const auto wall = wall_seconds();
                if (wall >= r->expires_at) { // expired while spooled: never sent
                    ++spool_expired_;
                    spool_->release(r->seq);
                    continue;
                }
                expiry = r->expires_at - wall;
            }
            codec::v5::PublishProperties props;
            props.message_expiry = expiry;
            props.raw = r->properties;
            const bool write_ahead = spool_->mode() == SpoolOptions::Mode::WriteAhead;
            const auto res = session_.enqueue_locked(r->topic, r->payload, r->qos, r->retain, props, now, false, write_ahead ? r->seq : 0);
            if (!queued(res)) { // cannot happen: there was a free slot, ids outnumber slots, appended messages fit
                spool_->release(r->seq);
                if (res == PublishResult::Rejected)
                    break;
                continue;
            }
            moved = true;
        }
        if (moved && spool_->mode() == SpoolOptions::Mode::Overflow)
            space_cv_.notify_all(); // reading back freed spool space
        return moved;
    }

    void sync_spool_if_due(clock::time_point now) {
        if (!spool_ || opts_.spool.sync != SpoolOptions::Sync::Periodic || now - last_spool_sync_ < opts_.spool.sync_interval)
            return;
        last_spool_sync_ = now;
        std::lock_guard lock { mutex_ };
        if (spool_->dirty())
            spool_->sync();
    }

    // ---- driving the session (io thread) ------------------------------------

    template <typename Handler>
    auto bind(HandlerSlot& slot, Handler&& h) {
        return boost::asio::bind_allocator(HandlerAllocator<std::byte> { slot }, std::forward<Handler>(h));
    }

    // Ask the io thread to write. At most one wake-up is outstanding.
    void wake() {
        if (wake_pending_.exchange(true, std::memory_order_acq_rel))
            return;
        boost::asio::post(io_, bind(wake_slot_, [self = this->shared_from_this()] {
            self->wake_pending_.store(false, std::memory_order_release);
            self->pump();
        }));
    }

    void do_start() {
        if (started_)
            return;
        started_ = true;
        session_.start(now_ms());
        start_timer();
        pump();
    }

    void do_stop() {
        session_.stop(now_ms());
        pump();
    }

    // Do what the session asks for: close a finished connection, open a new
    // one, write, read. Called after every call into the session.
    void pump() {
        if (session_.epoch() != epoch_) { // the connection must be closed
            epoch_ = session_.epoch();
            ++generation_;
            connected_.store(session_.connected(), std::memory_order_release);
            transport_.close();
            if (session_.stopped()) {
                timer_.cancel();
                return;
            }
        }
        if (session_.take_connect_request()) {
            const auto gen = ++generation_;
            transport_.async_connect(opts_.host, opts_.port, [self = this->shared_from_this(), gen](const boost::system::error_code& ec) {
                self->on_transport_connected(gen, ec);
            });
        }
        if (!write_in_progress_)
            start_write();
        if (!read_in_progress_ && session_.wants_read())
            start_read();
    }

    void on_transport_connected(std::uint64_t gen, const boost::system::error_code& ec) {
        if (gen != generation_)
            return;
        if (ec) {
            transport_error_ = ec;
            session_.transport_closed(now_ms());
        } else {
            transport_error_ = {};
            session_.transport_connected(now_ms());
        }
        pump();
    }

    // One periodic timer drives keep alive, timeouts and reconnect backoff.
    void start_timer() {
        timer_.expires_after(std::chrono::milliseconds { 100 });
        timer_.async_wait(bind(timer_slot_, [self = this->shared_from_this()](const boost::system::error_code& ec) {
            if (ec || self->session_.stopped())
                return;
            self->sync_spool_if_due(clock::now());
            self->session_.tick(now_ms());
            self->pump();
            if (!self->session_.stopped())
                self->start_timer();
        }));
    }

    void start_write() {
        const auto bufs = session_.write_buffers(now_ms());
        if (bufs.empty())
            return;
        std::size_t total = 0;
        for (std::size_t i = 0; i < bufs.size(); ++i) {
            bufs_[i] = boost::asio::const_buffer { bufs[i].data, bufs[i].size };
            total += bufs[i].size;
        }
        write_in_progress_ = true;
        const auto gen = generation_;
        boost::asio::async_write(transport_, BufferSeq { bufs_.get(), bufs.size() },
            bind(write_slot_, [self = this->shared_from_this(), gen, total](const boost::system::error_code& ec, std::size_t) {
                self->on_write_done(gen, total, ec);
            }));
    }

    void on_write_done(std::uint64_t gen, std::size_t total, const boost::system::error_code& ec) {
        write_in_progress_ = false;
        if (gen != generation_) { // a connection since closed
            pump();
            return;
        }
        if (ec) {
            transport_error_ = ec;
            session_.transport_closed(now_ms());
        } else {
            session_.wrote(total, now_ms());
        }
        pump();
    }

    void start_read() {
        const auto space = session_.read_space();
        read_in_progress_ = true;
        const auto gen = generation_;
        transport_.async_read_some(boost::asio::mutable_buffer { space.data(), space.size() },
            bind(read_slot_, [self = this->shared_from_this(), gen](const boost::system::error_code& ec, std::size_t n) {
                self->on_read(gen, ec, n);
            }));
    }

    void on_read(std::uint64_t gen, const boost::system::error_code& ec, std::size_t n) {
        read_in_progress_ = false;
        if (gen != generation_) { // a connection since closed
            pump();
            return;
        }
        if (ec) {
            transport_error_ = ec;
            session_.transport_closed(now_ms());
        } else {
            session_.received(n, now_ms());
        }
        pump();
    }

    // A minimal const buffer sequence over the first n entries of bufs_.
    struct BufferSeq {
        using value_type = boost::asio::const_buffer;
        using const_iterator = const boost::asio::const_buffer*;
        const boost::asio::const_buffer* b;
        std::size_t n;
        const boost::asio::const_buffer* begin() const { return b; }
        const boost::asio::const_buffer* end() const { return b + n; }
    };

    // ---- data -------------------------------------------------------------

    boost::asio::io_context& io_;
    ClientOptions opts_;
    ClientCallbacks cb_;
    Transport transport_;
    boost::asio::steady_timer timer_;

    // Shared with publishing threads: the session's shared state and the
    // spool are guarded by mutex_.
    mutable std::mutex mutex_;
    std::condition_variable space_cv_;
    std::condition_variable drained_cv_;
    Events events_;
    SpoolBacklog backlog_ { *this };
    core::SessionOptions sopts_; // views into opts_
    Block block_;
    Session session_;
    std::unique_ptr<FileSpool> spool_;
    clock::time_point last_spool_sync_ {};
    std::uint64_t spool_expired_ = 0;               // Message Expiry passed while spooled
    std::unique_ptr<std::uint8_t[]> props_scratch_; // MQTT 5 with a spool: properties being stored

    // Handler memory, one slot per kind of outstanding operation.
    HandlerSlot read_slot_;
    HandlerSlot write_slot_;
    HandlerSlot timer_slot_;
    HandlerSlot wake_slot_;
    std::atomic<bool> wake_pending_ { false };

    // io thread only
    std::unique_ptr<boost::asio::const_buffer[]> bufs_;
    bool started_ = false;
    std::uint64_t epoch_ = 0;      // the session's, as last acted on
    std::uint64_t generation_ = 0; // changes with every connection attempt and close
    bool write_in_progress_ = false;
    bool read_in_progress_ = false;
    boost::system::error_code transport_error_; // why the transport failed, for on_connection_lost

    std::atomic<bool> connected_ { false };
};

using TcpClient = Client<TcpTransport>;
using TlsClient = Client<TlsTransport>;

} // namespace fusemqtt

#endif
