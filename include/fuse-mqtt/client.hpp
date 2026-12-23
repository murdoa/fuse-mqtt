#ifndef FUSE_MQTT_CLIENT_HPP
#define FUSE_MQTT_CLIENT_HPP

// fuse-mqtt client: MQTT 3.1.1 or 5, QoS 0/1, publish and subscribe, with all
// memory sized at construction and no heap allocation once connected.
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
#include <array>
#include <atomic>
#include <chrono>
#include <cstring>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <string>
#include <string_view>

#include <boost/asio/bind_allocator.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/post.hpp>
#include <boost/asio/steady_timer.hpp>
#include <boost/asio/write.hpp>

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

enum class Protocol { V311, V5 };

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

enum class PublishResult {
    Queued,
    QueuedDroppedOldest, // queued; the oldest message was dropped to make room
    Rejected,            // queue full and the policy is RejectNew
    TooLarge,            // encoded message exceeds outbound_slot_size (or the broker's Maximum Packet Size)
    InvalidTopic,
    InvalidQoS,
    Stopped,
    WouldDeadlock, // Block policy on the io_context thread with a full queue
    QoSNotSupported,    // MQTT 5: above the broker's Maximum QoS
    RetainNotSupported, // MQTT 5: the broker does not allow retained messages
    PropertiesNotSupported, // PublishOptions given, but the protocol is MQTT 3.1.1
    InvalidProperties,      // e.g. a Response Topic that is not a valid topic name
};

// MQTT 5 message properties for publish(). Views: copied into the message
// when it is queued.
struct PublishOptions {
    std::optional<std::uint32_t> message_expiry; // seconds; unsent once passed, and counted down while queued
    std::optional<bool> payload_utf8;            // Payload Format Indicator
    std::optional<std::string_view> content_type;
    std::optional<std::string_view> response_topic;
    std::optional<std::span<const std::uint8_t>> correlation_data;
    std::span<const codec::v5::UserProperty> user_properties;

    bool empty() const {
        return !message_expiry && !payload_utf8 && !content_type && !response_topic && !correlation_data && user_properties.empty();
    }
};

inline bool queued(PublishResult r) {
    return r == PublishResult::Queued || r == PublishResult::QueuedDroppedOldest;
}

enum class SubscribeResult { Ok, InvalidFilter, TooLong, Full, NotFound, Stopped };

// A received message, passed to on_message. topic and payload are views into
// the client's receive buffer: nothing is copied, and no lock is needed,
// because on_message runs on the io thread and nothing writes to the buffer
// until it returns (calling publish, subscribe, stats or stop from inside it
// is safe; they only post work to the io thread). After it returns the views
// are invalid: copy whatever must be kept, into storage of your own.
struct Message {
    std::string_view topic;
    std::span<const std::uint8_t> payload; // valid only during the callback; see payload_view()
    std::uint8_t qos;
    bool retain;
    bool dup;
    bool matched;          // false if no local subscription matched the topic
    std::uint64_t tag;     // tag of the first matching subscription
    // MQTT 5: the message's properties as received (empty in 3.1.1). Views
    // into the receive buffer, like topic and payload. The accessors below
    // cover the usual ones; iterate `properties` for the rest.
    codec::v5::Properties properties {};

    std::string_view payload_view() const { return { reinterpret_cast<const char*>(payload.data()), payload.size() }; }

    std::optional<std::uint32_t> message_expiry() const { return integer(codec::v5::PropertyId::message_expiry_interval); }
    std::optional<bool> payload_utf8() const {
        const auto v = integer(codec::v5::PropertyId::payload_format_indicator);
        return v ? std::optional<bool> { *v == 1 } : std::nullopt;
    }
    std::optional<std::string_view> content_type() const { return text(codec::v5::PropertyId::content_type); }
    std::optional<std::string_view> response_topic() const { return text(codec::v5::PropertyId::response_topic); }
    std::optional<std::span<const std::uint8_t>> correlation_data() const {
        const auto p = properties.find(codec::v5::PropertyId::correlation_data);
        return p ? std::optional<std::span<const std::uint8_t>> { p->data } : std::nullopt;
    }
    // f(name, value) for each user property, in order.
    template <typename F>
    void for_each_user_property(F&& f) const { codec::v5::for_each_user_property(properties, std::forward<F>(f)); }

private:
    std::optional<std::uint32_t> integer(codec::v5::PropertyId id) const {
        const auto p = properties.find(id);
        return p ? std::optional<std::uint32_t> { p->integer } : std::nullopt;
    }
    std::optional<std::string_view> text(codec::v5::PropertyId id) const {
        const auto p = properties.find(id);
        return p ? std::optional<std::string_view> { p->text } : std::nullopt;
    }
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
        , queue_ { opts_.outbound_slots, opts_.outbound_slot_size }
        , subs_ { opts_.max_subscriptions, opts_.max_filter_length }
        , rx_cap_ { std::max<std::size_t>(opts_.receive_buffer_size, 64) }
        , rx_ { std::make_unique<std::uint8_t[]>(rx_cap_) }
        , acks_ { std::make_unique<std::uint16_t[]>(std::max<std::size_t>(opts_.max_pending_acks, 1)) }
        , acks_cap_ { std::max<std::size_t>(opts_.max_pending_acks, 1) }
        , ctrl_ { std::make_unique<std::uint8_t[]>(
              std::max(codec::pingreq_size + codec::puback_size * acks_cap_, codec::v5::disconnect_max_size)) }
        , sub_buf_size_ { std::max({ codec::subscribe_size(opts_.max_filter_length), codec::unsubscribe_size(opts_.max_filter_length),
              codec::v5::subscribe_size(opts_.max_filter_length), codec::v5::unsubscribe_size(opts_.max_filter_length) }) }
        , sub_buf_ { std::make_unique<std::uint8_t[]>(sub_buf_size_) }
        , batch_cap_ { std::max<std::size_t>(opts_.max_write_batch, 1) }
        , batch_items_ { std::make_unique<OutboundQueue::Index[]>(batch_cap_) }
        , bufs_ { std::make_unique<boost::asio::const_buffer[]>(2 + 4 * batch_cap_) } // control, (un)subscribe, up to 4 per PUBLISH
        , v5_ { opts_.protocol == Protocol::V5 }
        , clean_session_ { opts_.clean_session }
        , keep_alive_ { opts_.keep_alive_seconds }
        , backoff_ { opts_.reconnect_delay_min } {
        // MQTT 5 lets the broker assign an identifier, which is then reused.
        if (opts_.client_id.empty() && !opts_.clean_session && !v5_)
            throw std::invalid_argument("an empty client_id requires clean_session");
        if (!opts_.spool.path.empty()) {
            spool_ = std::make_unique<FileSpool>(opts_.spool, opts_.outbound_slot_size, opts_.outbound_slots);
            if (spool_->mode() == SpoolOptions::Mode::WriteAhead)
                queue_.set_release_hook(
                    [](void* self, std::uint64_t seq) { static_cast<Client*>(self)->spool_->release(seq); }, this);
            refill_locked(); // messages left from a previous run
        }
        if (opts_.will && !topic::valid_name(opts_.will->topic))
            throw std::invalid_argument("invalid will topic");
        if (v5_)
            init_connect_v5();
        else
            init_connect_v311();
        if (v5_) {
            if (opts_.topic_alias_length > 0xFFFF)
                throw std::invalid_argument("topic_alias_length too large");
            alias_len_ = opts_.topic_alias_length;
            if (opts_.topic_aliases_out > 0) {
                alias_scratch_ = std::make_unique<std::uint8_t[]>(alias_scratch_per_message * batch_cap_);
                alias_out_ = std::make_unique<char[]>(opts_.topic_aliases_out * alias_len_);
                alias_out_len_ = std::make_unique<std::uint16_t[]>(opts_.topic_aliases_out);
                alias_out_used_ = std::make_unique<std::uint64_t[]>(opts_.topic_aliases_out);
            }
            if (opts_.topic_aliases_in > 0) {
                alias_in_ = std::make_unique<char[]>(opts_.topic_aliases_in * alias_len_);
                alias_in_len_ = std::make_unique<std::uint16_t[]>(opts_.topic_aliases_in);
            }
            if (spool_)
                props_scratch_ = std::make_unique<std::uint8_t[]>(queue_.slot_size());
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
            stopped_ = true;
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
        return drained_cv_.wait_for(lock, timeout, [&] { return drained_locked() || stopped_; }) && drained_locked();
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
        if (!po.empty() && !v5_)
            return PublishResult::PropertiesNotSupported;
        if (po.response_topic && !topic::valid_name(*po.response_topic))
            return PublishResult::InvalidProperties;
        const auto props = to_properties(po);
        if (!props.fits())
            return PublishResult::InvalidProperties;
        const std::size_t size = publish_size(topic_name, payload.size(), qos, props);
        if (size == 0 || size > queue_.slot_size()) {
            too_large_.fetch_add(1, std::memory_order_relaxed);
            return PublishResult::TooLarge;
        }

        PublishResult result = PublishResult::Queued;
        {
            std::unique_lock lock { mutex_ };
            if (stopped_)
                return PublishResult::Stopped;
            // The limits of the broker last connected to (none in 3.1.1).
            if (server_.maximum_packet_size != 0 && size > server_.maximum_packet_size) {
                too_large_.fetch_add(1, std::memory_order_relaxed);
                return PublishResult::TooLarge;
            }
            if (qos > server_.maximum_qos)
                return PublishResult::QoSNotSupported;
            if (retain && !server_.retain_available)
                return PublishResult::RetainNotSupported;
            // With a spool: write-ahead sends everything through it; overflow
            // uses it once memory is full, and keeps using it while it holds
            // anything, so messages stay in order.
            if (spool_ && (spool_->mode() == SpoolOptions::Mode::WriteAhead || spool_->has_unread() || queue_.full())) {
                result = publish_to_spool(lock, topic_name, payload, qos, retain, props);
                if (!queued(result))
                    return result;
                refill_locked();
                lock.unlock();
                wake();
                return result;
            }
            if (opts_.overflow == OverflowPolicy::Block && queue_.full()) {
                if (io_.get_executor().running_in_this_thread())
                    return PublishResult::WouldDeadlock;
                space_cv_.wait(lock, [&] { return !queue_.full() || stopped_; });
                if (stopped_)
                    return PublishResult::Stopped;
            }
            OutboundQueue::Index slot {};
            const auto reserved = queue_.reserve(opts_.overflow == OverflowPolicy::DropOldest, ids_, slot);
            if (reserved == OutboundQueue::Reserve::Full) {
                ++rejected_;
                return PublishResult::Rejected;
            }
            if (reserved == OutboundQueue::Reserve::Evicted)
                result = PublishResult::QueuedDroppedOldest;

            std::uint16_t packet_id = 0;
            if (qos > 0) {
                packet_id = ids_.acquire();
                if (packet_id == 0) {
                    queue_.release(slot);
                    ++rejected_;
                    return PublishResult::Rejected;
                }
            }
            const std::size_t written = encode_publish(queue_.slot_data(slot), topic_name, payload, qos, retain, packet_id, props);
            queue_.commit(slot, written, qos, packet_id);
            if (props.message_expiry)
                set_expiry_locked(slot, *props.message_expiry);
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
        SubscriptionTable::Result r;
        {
            std::lock_guard lock { mutex_ };
            if (stopped_)
                return SubscribeResult::Stopped;
            r = subs_.subscribe(filter, qos, tag);
        }
        if (r == SubscriptionTable::Result::Ok)
            wake();
        return to_subscribe_result(r);
    }

    SubscribeResult unsubscribe(std::string_view filter) {
        SubscriptionTable::Result r;
        {
            std::lock_guard lock { mutex_ };
            if (stopped_)
                return SubscribeResult::Stopped;
            r = subs_.unsubscribe(filter);
        }
        if (r == SubscriptionTable::Result::Ok)
            wake();
        return to_subscribe_result(r);
    }

    // Number of subscriptions the broker has acknowledged.
    std::size_t active_subscriptions() const {
        std::lock_guard lock { mutex_ };
        return subs_.count(SubscriptionTable::State::Active);
    }

    // ---- stats ------------------------------------------------------------

    ClientStats stats() const {
        ClientStats s;
        {
            std::lock_guard lock { mutex_ };
            const auto& c = queue_.counters();
            s.queued = queue_.size();
            s.capacity = queue_.capacity();
            s.enqueued = c.enqueued;
            s.dropped_overflow = c.dropped_overflow;
            s.dropped_on_disconnect = c.dropped_on_disconnect;
            s.acked = c.acked;
            s.resent = c.resent;
            s.rejected = rejected_;
            s.packet_ids_in_use = ids_.in_use_count();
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
        }
        s.too_large = too_large_.load();
        s.received = received_.load();
        s.skipped_oversize = skipped_oversize_.load();
        s.connects = connects_.load();
        s.connection_losses = connection_losses_.load();
        {
            std::lock_guard lock { mutex_ };
            s.publish_refused = publish_refused_;
            s.dropped_by_limits = queue_.counters().dropped_by_limits;
            s.dropped_expired = queue_.counters().dropped_expired + spool_expired_;
            s.last_publish_refusal = last_publish_refusal_;
            s.broker_disconnects = broker_disconnects_;
            s.last_disconnect_reason = last_disconnect_reason_;
            s.server_receive_maximum = server_.receive_maximum;
            s.server_maximum_packet_size = server_.maximum_packet_size;
            s.server_maximum_qos = server_.maximum_qos;
            s.server_retain_available = server_.retain_available;
            s.server_topic_alias_maximum = server_.topic_alias_maximum;
            s.keep_alive_seconds = server_.keep_alive;
        }
        s.handler_heap_fallbacks = read_slot_.fallbacks() + write_slot_.fallbacks() + timer_slot_.fallbacks() + wake_slot_.fallbacks();
        return s;
    }

private:
    enum class State { Idle, Connecting, AwaitConnack, Connected, Backoff, Stopping, Stopped };

    // ---- protocol version -------------------------------------------------

    std::size_t publish_size(std::string_view topic_name, std::size_t payload_len, std::uint8_t qos,
        const codec::v5::PublishProperties& props = {}) const {
        return v5_ ? codec::v5::publish_size(topic_name, payload_len, qos, props) : codec::publish_size(topic_name.size(), payload_len, qos);
    }

    std::size_t encode_publish(std::span<std::uint8_t> out, std::string_view topic_name, std::span<const std::uint8_t> payload,
        std::uint8_t qos, bool retain, std::uint16_t packet_id, const codec::v5::PublishProperties& props = {}) const {
        return v5_ ? codec::v5::encode_publish(out, topic_name, payload, qos, retain, false, packet_id, props)
                   : codec::encode_publish(out, topic_name, payload, qos, retain, false, packet_id);
    }

    static codec::v5::PublishProperties to_properties(const PublishOptions& po) {
        codec::v5::PublishProperties p;
        if (po.payload_utf8)
            p.payload_format = *po.payload_utf8 ? 1 : 0;
        p.message_expiry = po.message_expiry;
        p.content_type = po.content_type;
        p.response_topic = po.response_topic;
        p.correlation_data = po.correlation_data;
        p.user_properties = po.user_properties;
        return p;
    }

    static std::int64_t now_ms() {
        return std::chrono::duration_cast<std::chrono::milliseconds>(clock::now().time_since_epoch()).count() + 1; // never 0
    }
    static std::uint32_t wall_seconds() {
        return static_cast<std::uint32_t>(
            std::chrono::duration_cast<std::chrono::seconds>(std::chrono::system_clock::now().time_since_epoch()).count());
    }

    // The message just committed to `slot` expires `seconds` from now.
    void set_expiry_locked(OutboundQueue::Index slot, std::uint32_t seconds) {
        const auto offset = codec::v5::property_value_offset(queue_.encoded(slot), codec::v5::PropertyId::message_expiry_interval);
        queue_.set_expiry(slot, offset, now_ms() + 1000 * std::int64_t { seconds });
    }

    void init_connect_v311() {
        connect_fields_.client_id = opts_.client_id;
        connect_fields_.keep_alive = opts_.keep_alive_seconds;
        if (opts_.will) {
            const auto& w = *opts_.will;
            connect_fields_.will = codec::Will { w.topic,
                { reinterpret_cast<const std::uint8_t*>(w.payload.data()), w.payload.size() }, w.qos, w.retain };
        }
        if (opts_.username)
            connect_fields_.username = std::string_view { *opts_.username };
        if (opts_.password)
            connect_fields_.password = std::string_view { *opts_.password };
        connect_buf_size_ = codec::connect_size(connect_fields_);
        connect_buf_ = std::make_unique<std::uint8_t[]>(connect_buf_size_);
    }

    void init_connect_v5() {
        auto& c = connect_fields5_;
        c.client_id = opts_.client_id;
        c.keep_alive = opts_.keep_alive_seconds;
        c.properties.session_expiry
            = opts_.session_expiry_interval.value_or(opts_.clean_session ? 0u : 0xFFFF'FFFFu);
        if (opts_.receive_maximum) {
            if (*opts_.receive_maximum == 0)
                throw std::invalid_argument("receive_maximum must be at least 1");
            c.properties.receive_maximum = *opts_.receive_maximum;
        }
        c.properties.maximum_packet_size = static_cast<std::uint32_t>(std::min<std::size_t>(rx_cap_, 0xFFFF'FFFFu));
        c.properties.topic_alias_maximum = opts_.topic_aliases_in;
        if (opts_.will) {
            const auto& w = *opts_.will;
            codec::v5::Will will;
            will.topic = w.topic;
            will.payload = { reinterpret_cast<const std::uint8_t*>(w.payload.data()), w.payload.size() };
            will.qos = w.qos;
            will.retain = w.retain;
            c.will = will;
        }
        if (opts_.username)
            c.username = std::string_view { *opts_.username };
        if (opts_.password)
            c.password = std::span<const std::uint8_t> { reinterpret_cast<const std::uint8_t*>(opts_.password->data()),
                opts_.password->size() };
        // Room for the longest identifier the broker may assign.
        const auto id = c.client_id;
        c.client_id = std::string_view { assigned_id_.data(), std::max(id.size(), assigned_id_.size()) };
        connect_buf_size_ = codec::v5::connect_size(c);
        c.client_id = id;
        if (connect_buf_size_ == 0)
            throw std::invalid_argument("CONNECT fields too long");
        connect_buf_ = std::make_unique<std::uint8_t[]>(connect_buf_size_);
    }

    std::size_t encode_connect() {
        if (!v5_) {
            connect_fields_.clean_session = clean_session_;
            return codec::encode_connect({ connect_buf_.get(), connect_buf_size_ }, connect_fields_);
        }
        connect_fields5_.clean_start = clean_session_;
        if (opts_.client_id.empty() && assigned_id_len_ > 0)
            connect_fields5_.client_id = { assigned_id_.data(), assigned_id_len_ };
        return codec::v5::encode_connect({ connect_buf_.get(), connect_buf_size_ }, connect_fields5_);
    }

    // ---- disk spool (mutex_ held) -------------------------------------------

    bool drained_locked() const { return queue_.empty() && (!spool_ || spool_->empty()); }

    PublishResult publish_to_spool(std::unique_lock<std::mutex>& lock, std::string_view topic_name,
        std::span<const std::uint8_t> payload, std::uint8_t qos, bool retain, const codec::v5::PublishProperties& props) {
        // Properties are stored encoded, except Message Expiry, which is
        // stored as the time it expires (so it also counts down across a
        // restart).
        std::span<const std::uint8_t> blob;
        std::uint32_t expires_at = 0;
        if (v5_) {
            auto rest = props;
            rest.message_expiry.reset();
            blob = { props_scratch_.get(), codec::v5::write_properties({ props_scratch_.get(), queue_.slot_size() }, rest) };
            if (props.message_expiry)
                expires_at = static_cast<std::uint32_t>(std::min<std::uint64_t>(std::uint64_t { wall_seconds() } + *props.message_expiry, 0xFFFF'FFFFu));
        }
        PublishResult result = PublishResult::Queued;
        for (;;) {
            switch (spool_->append(topic_name, payload, qos, retain, blob, expires_at)) {
            case FileSpool::Append::Ok:
                return result;
            case FileSpool::Append::TooLarge:
                too_large_.fetch_add(1, std::memory_order_relaxed);
                return PublishResult::TooLarge;
            case FileSpool::Append::IoError:
                ++rejected_;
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
                ++rejected_; // write-ahead: the oldest are being sent and cannot be dropped
                return PublishResult::Rejected;
            case OverflowPolicy::RejectNew:
                ++rejected_;
                return PublishResult::Rejected;
            case OverflowPolicy::Block:
                if (io_.get_executor().running_in_this_thread())
                    return PublishResult::WouldDeadlock;
                space_cv_.wait(lock, [&] { return spool_->can_append(topic_name.size(), blob.size() + payload.size()) || stopped_; });
                if (stopped_)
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
        while (spool_->has_unread() && !queue_.full()) {
            const auto r = spool_->read_next();
            if (!r)
                break;
            std::optional<std::uint32_t> expiry;
            if (r->expires_at != 0) {
                const auto now = wall_seconds();
                if (now >= r->expires_at) { // expired while spooled: never sent
                    ++spool_expired_;
                    spool_->release(r->seq);
                    continue;
                }
                expiry = r->expires_at - now;
            }
            OutboundQueue::Index slot {};
            queue_.reserve(false, ids_, slot);
            std::uint16_t packet_id = 0;
            if (r->qos > 0 && (packet_id = ids_.acquire()) == 0) {
                queue_.release(slot); // cannot happen: ids outnumber slots
                spool_->release(r->seq);
                break;
            }
            codec::v5::PublishProperties props;
            props.message_expiry = expiry;
            props.raw = r->properties;
            const auto n = encode_publish(queue_.slot_data(slot), r->topic, r->payload, r->qos, r->retain, packet_id, props);
            if (n == 0) { // cannot happen: appended messages fit a slot
                if (packet_id)
                    ids_.release(packet_id);
                queue_.release(slot);
                spool_->release(r->seq);
                continue;
            }
            const bool write_ahead = spool_->mode() == SpoolOptions::Mode::WriteAhead;
            queue_.commit(slot, n, r->qos, packet_id, write_ahead ? r->seq : 0);
            if (expiry && v5_)
                set_expiry_locked(slot, *expiry);
            moved = true;
        }
        if (moved && spool_->mode() == SpoolOptions::Mode::Overflow)
            space_cv_.notify_all(); // reading back freed spool space
        return moved;
    }

    // Called after the queue freed slots: refill from the spool, and report
    // whether everything is delivered and whether there is new work to write.
    bool after_release_locked(bool& drained) {
        const bool refilled = refill_locked();
        drained = drained_locked();
        return refilled;
    }

    void sync_spool_if_due(clock::time_point now) {
        if (!spool_ || opts_.spool.sync != SpoolOptions::Sync::Periodic || now - last_spool_sync_ < opts_.spool.sync_interval)
            return;
        last_spool_sync_ = now;
        std::lock_guard lock { mutex_ };
        if (spool_->dirty())
            spool_->sync();
    }

    template <typename Handler>
    auto bind(HandlerSlot& slot, Handler&& h) {
        return boost::asio::bind_allocator(HandlerAllocator<std::byte> { slot }, std::forward<Handler>(h));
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

    // Ask the io thread to write. At most one wake-up is outstanding.
    void wake() {
        if (wake_pending_.exchange(true, std::memory_order_acq_rel))
            return;
        boost::asio::post(io_, bind(wake_slot_, [self = this->shared_from_this()] {
            self->wake_pending_.store(false, std::memory_order_release);
            self->pump_write();
        }));
    }

    // ---- connection lifecycle (io thread) ---------------------------------

    void do_start() {
        if (state_ != State::Idle)
            return;
        start_timer();
        begin_connect();
    }

    void do_stop() {
        if (state_ == State::Stopped || state_ == State::Stopping)
            return;
        if (state_ == State::Connected) {
            state_ = State::Stopping;
            disconnect_wanted_ = true;
            pump_write();
            return;
        }
        finish_stop();
    }

    void finish_stop() {
        state_ = State::Stopped;
        ++generation_;
        connected_.store(false, std::memory_order_release);
        transport_.close();
        timer_.cancel();
    }

    void begin_connect() {
        state_ = State::Connecting;
        state_since_ = clock::now();
        const auto gen = ++generation_;
        transport_.async_connect(opts_.host, opts_.port, [self = this->shared_from_this(), gen](const boost::system::error_code& ec) {
            self->on_transport_connected(gen, ec);
        });
    }

    void on_transport_connected(std::uint64_t gen, const boost::system::error_code& ec) {
        if (gen != generation_ || state_ != State::Connecting)
            return;
        if (ec) {
            connection_lost(ec);
            return;
        }
        state_ = State::AwaitConnack;
        state_since_ = clock::now();
        rx_len_ = 0;
        skip_remaining_ = 0;
        acks_count_ = 0;
        acks_writing_ = 0;
        ping_outstanding_ = false;
        last_rx_ = last_tx_ = clock::now();
        start_read();

        connect_len_ = encode_connect();
        if (write_in_progress_)
            connect_write_wanted_ = true; // a write from the old connection is still finishing
        else
            write_connect();
    }

    void write_connect() {
        write_in_progress_ = true;
        write_gen_ = generation_;
        batch_n_ = 0;
        batch_has_sub_ = false;
        last_tx_ = clock::now();
        boost::asio::async_write(transport_, boost::asio::const_buffer { connect_buf_.get(), connect_len_ },
            bind(write_slot_, [self = this->shared_from_this()](const boost::system::error_code& ec, std::size_t) {
                self->on_write_done(ec);
            }));
    }

    void on_connack(const codec::Connack& c) {
        if (c.return_code != 0) {
            connection_lost(connack_error(c.return_code));
            return;
        }
        {
            std::lock_guard lock { mutex_ };
            server_ = ServerLimits {};
            server_.keep_alive = opts_.keep_alive_seconds;
        }
        keep_alive_ = opts_.keep_alive_seconds;
        connected_ok(c.session_present);
    }

    void on_connack_v5(const codec::v5::Connack& c) {
        if (codec::v5::reason::is_error(c.reason_code)) {
            connection_lost(reason_error(c.reason_code, errc::protocol_error));
            return;
        }
        keep_alive_ = c.server_keep_alive.value_or(opts_.keep_alive_seconds);
        {
            std::lock_guard lock { mutex_ };
            server_.receive_maximum = c.receive_maximum;
            server_.maximum_packet_size = c.maximum_packet_size;
            server_.maximum_qos = c.maximum_qos;
            server_.retain_available = c.retain_available;
            server_.topic_alias_maximum = c.topic_alias_maximum;
            server_.keep_alive = keep_alive_;
        }
        reset_aliases(c.topic_alias_maximum);
        // Keep an assigned identifier to resume the session with.
        if (!c.assigned_client_identifier.empty() && c.assigned_client_identifier.size() <= assigned_id_.size()) {
            std::memcpy(assigned_id_.data(), c.assigned_client_identifier.data(), c.assigned_client_identifier.size());
            assigned_id_len_ = c.assigned_client_identifier.size();
        }
        connected_ok(c.session_present);
    }

    void connected_ok(bool session_present) {
        state_ = State::Connected;
        connected_.store(true, std::memory_order_release);
        clean_session_ = false; // resume the session on reconnect
        backoff_ = opts_.reconnect_delay_min;
        connects_.fetch_add(1, std::memory_order_relaxed);
        {
            std::lock_guard lock { mutex_ };
            subs_.connected(session_present);
        }
        if (cb_.on_connect)
            cb_.on_connect(session_present);
        pump_write();
    }

    void connection_lost(const boost::system::error_code& ec) {
        if (state_ == State::Backoff || state_ == State::Stopped || state_ == State::Idle)
            return;
        const bool was_stopping = state_ == State::Stopping;
        const bool was_connected = state_ == State::Connected || was_stopping;
        ++generation_;
        transport_.close();
        connected_.store(false, std::memory_order_release);
        {
            std::lock_guard lock { mutex_ };
            queue_.connection_lost(ids_);
            subs_.connection_lost(ids_);
            refill_locked(); // QoS 0 messages lost mid-write freed their slots
        }
        space_cv_.notify_all();
        acks_count_ = 0;
        acks_writing_ = 0;
        ping_outstanding_ = false;
        disconnect_wanted_ = false;
        if (was_connected)
            connection_losses_.fetch_add(1, std::memory_order_relaxed);
        if (was_stopping) {
            finish_stop();
            return;
        }
        state_ = State::Backoff;
        state_since_ = clock::now();
        reconnect_at_ = state_since_ + backoff_;
        backoff_ = std::min(backoff_ * 2, opts_.reconnect_delay_max);
        if (cb_.on_connection_lost)
            cb_.on_connection_lost(ec);
    }

    // One periodic timer drives keep alive, timeouts and reconnect backoff.
    void start_timer() {
        timer_.expires_after(std::chrono::milliseconds { 100 });
        timer_.async_wait(bind(timer_slot_, [self = this->shared_from_this()](const boost::system::error_code& ec) {
            if (ec || self->state_ == State::Stopped)
                return;
            self->on_tick();
            self->start_timer();
        }));
    }

    void on_tick() {
        const auto now = clock::now();
        sync_spool_if_due(now);
        switch (state_) {
        case State::Backoff:
            if (now >= reconnect_at_)
                begin_connect();
            break;
        case State::Connecting:
        case State::AwaitConnack:
            if (now - state_since_ > opts_.connect_timeout)
                connection_lost(make_error_code(errc::connect_timeout));
            break;
        case State::Connected:
        case State::Stopping: {
            if (keep_alive_ == 0)
                break;
            const auto ka = std::chrono::milliseconds { 1000 * std::int64_t { keep_alive_ } };
            if (now - last_rx_ > ka + ka / 2) {
                connection_lost(make_error_code(errc::keepalive_timeout));
                break;
            }
            if (!ping_outstanding_ && (now - last_rx_ >= ka / 2 || now - last_tx_ >= ka / 2)) {
                ping_wanted_ = true;
                pump_write();
            }
            break;
        }
        default:
            break;
        }
    }

    // ---- writing (io thread) ----------------------------------------------

    // ---- topic aliases (MQTT 5, io thread) ---------------------------------

    // The buffers that write the encoded PUBLISH `e` (batch entry k): e
    // itself, or, with an outgoing topic alias, a rewritten header around
    // e's own bytes. Returns how many (at most 4).
    std::size_t publish_buffers(std::span<const std::uint8_t> e, std::size_t k, boost::asio::const_buffer* out) {
        const auto whole = [&] {
            out[0] = boost::asio::const_buffer { e.data(), e.size() };
            return std::size_t { 1 };
        };
        if (alias_out_count_ == 0)
            return whole();
        const auto l = codec::v5::publish_layout(e);
        if (!l || l->topic_length == 0 || l->topic_length > alias_len_)
            return whole();
        const std::string_view t { reinterpret_cast<const char*>(e.data() + l->header_length + 2), l->topic_length };
        bool known = false;
        const std::uint16_t alias = alias_for(t, known);

        // [first byte][remaining length] [topic, or none][packet id]
        // [properties length][topic alias][the rest of e: properties, payload]
        const auto rest = e.subspan(l->properties_begin);
        const std::uint32_t pl = l->properties_length + 3;
        const std::size_t topic_field = 2 + (known ? 0 : l->topic_length);
        const std::size_t rl = topic_field + l->packet_id_length + codec::varint_size(pl) + 3 + rest.size();
        std::uint8_t* s = alias_scratch_.get() + k * alias_scratch_per_message;
        std::uint8_t* w = s;
        *w++ = e[0];
        w += codec::write_varint(w, static_cast<std::uint32_t>(rl));
        std::size_t n = 0;
        if (known) { // the topic is replaced by the alias
            *w++ = 0;
            *w++ = 0;
            for (std::size_t b = 0; b < l->packet_id_length; ++b)
                *w++ = e[l->header_length + 2 + l->topic_length + b];
        } else { // first use: the topic, and the alias to remember it by
            out[n++] = boost::asio::const_buffer { s, static_cast<std::size_t>(w - s) };
            out[n++] = boost::asio::const_buffer { e.data() + l->header_length, 2 + l->topic_length + l->packet_id_length };
            s = w;
        }
        w += codec::write_varint(w, pl);
        *w++ = static_cast<std::uint8_t>(codec::v5::PropertyId::topic_alias);
        *w++ = static_cast<std::uint8_t>(alias >> 8);
        *w++ = static_cast<std::uint8_t>(alias & 0xFFu);
        out[n++] = boost::asio::const_buffer { s, static_cast<std::size_t>(w - s) };
        out[n++] = boost::asio::const_buffer { rest.data(), rest.size() };
        return n;
    }

    // Alias for topic t; known is set if the broker already has it (else
    // this write establishes it, replacing the least recently used).
    std::uint16_t alias_for(std::string_view t, bool& known) {
        std::size_t victim = 0;
        for (std::size_t a = 0; a < alias_out_count_; ++a) {
            if (alias_out_len_[a] == t.size() && std::memcmp(alias_out_.get() + a * alias_len_, t.data(), t.size()) == 0) {
                alias_out_used_[a] = ++alias_tick_;
                known = true;
                return static_cast<std::uint16_t>(a + 1);
            }
            if (alias_out_used_[a] < alias_out_used_[victim])
                victim = a;
        }
        std::memcpy(alias_out_.get() + victim * alias_len_, t.data(), t.size());
        alias_out_len_[victim] = static_cast<std::uint16_t>(t.size());
        alias_out_used_[victim] = ++alias_tick_;
        known = false;
        return static_cast<std::uint16_t>(victim + 1);
    }

    // A new connection: neither side remembers any alias.
    void reset_aliases(std::uint16_t server_topic_alias_maximum) {
        alias_out_count_ = std::min<std::size_t>(opts_.topic_aliases_out, server_topic_alias_maximum);
        for (std::size_t a = 0; a < opts_.topic_aliases_out; ++a) {
            alias_out_len_[a] = 0;
            alias_out_used_[a] = 0;
        }
        alias_tick_ = 0;
        for (std::size_t a = 0; a < opts_.topic_aliases_in; ++a)
            alias_in_len_[a] = 0;
    }

    // What the broker allows (MQTT 5 CONNACK); no limits in 3.1.1.
    OutboundQueue::SendLimits send_limits_locked() const {
        OutboundQueue::SendLimits l;
        l.max_qos1_inflight = server_.receive_maximum;
        if (server_.maximum_packet_size != 0)
            l.max_packet_size = server_.maximum_packet_size;
        l.max_qos = server_.maximum_qos;
        l.retain = server_.retain_available;
        l.now_ms = now_ms();
        return l;
    }

    // Drop queued messages the broker's limits forbid (queued before they
    // were known), reporting each through on_publish_refused.
    void drop_forbidden() {
        for (;;) {
            std::array<char, 256> topic_copy;
            std::size_t topic_len = 0;
            std::uint8_t reason = 0;
            bool drained = false;
            {
                std::lock_guard lock { mutex_ };
                std::string_view t;
                reason = queue_.pending_head_violation(send_limits_locked(), t);
                if (reason == 0)
                    return;
                topic_len = std::min(t.size(), topic_copy.size());
                if (topic_len > 0)
                    std::memcpy(topic_copy.data(), t.data(), topic_len);
                queue_.drop_pending_head(ids_, reason);
                after_release_locked(drained);
            }
            space_cv_.notify_all();
            if (drained)
                drained_cv_.notify_all();
            if (reason != OutboundQueue::expired && cb_.on_publish_refused)
                cb_.on_publish_refused({ topic_copy.data(), topic_len }, reason);
        }
    }

    void pump_write() {
        if (write_in_progress_)
            return;
        if (state_ != State::Connected && state_ != State::Stopping)
            return;

        std::size_t nbufs = 0;
        batch_n_ = 0;
        batch_has_sub_ = false;
        batch_disconnect_ = false;

        if (state_ == State::Stopping && disconnect_wanted_) {
            codec::encode_disconnect({ ctrl_.get(), codec::disconnect_size });
            bufs_[nbufs++] = boost::asio::const_buffer { ctrl_.get(), codec::disconnect_size };
            batch_disconnect_ = true;
            disconnect_wanted_ = false;
        } else {
            // Control packets: PINGREQ and PUBACKs for received QoS 1 messages.
            std::size_t ctrl_len = 0;
            if (ping_wanted_) {
                ctrl_len += codec::encode_pingreq({ ctrl_.get(), codec::pingreq_size });
                ping_wanted_ = false;
                ping_outstanding_ = true;
            }
            for (std::size_t k = 0; k < acks_count_; ++k)
                ctrl_len += codec::encode_puback({ ctrl_.get() + ctrl_len, codec::puback_size }, acks_[k]);
            acks_writing_ = acks_count_;
            acks_count_ = 0;
            if (ctrl_len)
                bufs_[nbufs++] = boost::asio::const_buffer { ctrl_.get(), ctrl_len };

            drop_forbidden();
            std::lock_guard lock { mutex_ };
            // One SUBSCRIBE or UNSUBSCRIBE per write.
            const auto si = subs_.next_to_send();
            if (si != SubscriptionTable::npos) {
                const std::uint16_t id = ids_.acquire();
                if (id != 0) {
                    const auto& e = subs_.entry(si);
                    const std::span<std::uint8_t> out { sub_buf_.get(), sub_buf_size_ };
                    const bool sub = e.state == SubscriptionTable::State::WantSubscribe;
                    std::size_t len = 0;
                    if (!v5_)
                        len = sub ? codec::encode_subscribe(out, id, subs_.filter(si), e.qos)
                                  : codec::encode_unsubscribe(out, id, subs_.filter(si));
                    else if (sub)
                        len = codec::v5::encode_subscribe(out, id, subs_.filter(si), codec::v5::SubscribeOptions { .qos = e.qos });
                    else
                        len = codec::v5::encode_unsubscribe(out, id, subs_.filter(si));
                    subs_.mark_sent(si, id);
                    bufs_[nbufs++] = boost::asio::const_buffer { sub_buf_.get(), len };
                    batch_has_sub_ = true;
                }
            }
            batch_n_ = queue_.take_for_write(batch_items_.get(), batch_cap_, opts_.max_write_batch_bytes, send_limits_locked());
            for (std::size_t k = 0; k < batch_n_; ++k)
                nbufs += publish_buffers(queue_.encoded(batch_items_[k]), k, &bufs_[nbufs]);
        }

        if (nbufs == 0) {
            if (resume_read_wanted_)
                resume_read();
            return;
        }
        write_in_progress_ = true;
        write_gen_ = generation_;
        last_tx_ = clock::now();
        boost::asio::async_write(transport_, BufferSeq { bufs_.get(), nbufs },
            bind(write_slot_, [self = this->shared_from_this()](const boost::system::error_code& ec, std::size_t) {
                self->on_write_done(ec);
            }));
        if (resume_read_wanted_)
            resume_read();
    }

    void on_write_done(const boost::system::error_code& ec) {
        write_in_progress_ = false;
        acks_writing_ = 0;
        if (write_gen_ != generation_) {
            // Completion for a connection that has since been closed.
            if (connect_write_wanted_) {
                connect_write_wanted_ = false;
                write_connect();
            }
            return;
        }
        if (ec) {
            connection_lost(ec);
            return;
        }
        if (batch_n_ > 0) {
            bool drained = false;
            {
                std::lock_guard lock { mutex_ };
                queue_.write_done(batch_items_.get(), batch_n_, ids_);
                after_release_locked(drained);
            }
            batch_n_ = 0;
            space_cv_.notify_all();
            if (drained)
                drained_cv_.notify_all();
        }
        if (batch_disconnect_) {
            batch_disconnect_ = false;
            finish_stop();
            return;
        }
        pump_write();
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

    // ---- reading (io thread) ----------------------------------------------

    void start_read() {
        if (read_in_progress_) {
            read_wanted_ = true; // the old connection's read has not completed yet
            return;
        }
        read_in_progress_ = true;
        read_gen_ = generation_;
        transport_.async_read_some(boost::asio::mutable_buffer { rx_.get() + rx_len_, rx_cap_ - rx_len_ },
            bind(read_slot_, [self = this->shared_from_this()](const boost::system::error_code& ec, std::size_t n) {
                self->on_read(ec, n);
            }));
    }

    void on_read(const boost::system::error_code& ec, std::size_t n) {
        read_in_progress_ = false;
        if (read_gen_ != generation_) {
            if (read_wanted_) {
                read_wanted_ = false;
                start_read();
            }
            return;
        }
        if (ec) {
            connection_lost(ec);
            return;
        }
        last_rx_ = clock::now();
        ping_outstanding_ = false; // any traffic proves the link is alive
        rx_len_ += n;
        if (process_rx())
            start_read();
    }

    void resume_read() {
        resume_read_wanted_ = false;
        if (state_ != State::Connected && state_ != State::Stopping)
            return;
        if (process_rx() && !read_in_progress_)
            start_read();
    }

    // Parse and handle every complete packet in the receive buffer. Returns
    // false if reading must pause (connection closed, or waiting for room to
    // queue PUBACKs).
    bool process_rx() {
        const auto gen = generation_;
        std::size_t pos = 0;
        bool keep_reading = true;
        while (pos < rx_len_) {
            const std::span<const std::uint8_t> avail { rx_.get() + pos, rx_len_ - pos };
            if (skip_remaining_ > 0) {
                const std::size_t n = std::min(skip_remaining_, avail.size());
                skip_remaining_ -= n;
                pos += n;
                continue;
            }
            codec::Header h {};
            const auto status = codec::parse_header(avail, h);
            if (status == codec::ParseStatus::NeedMore)
                break;
            if (status == codec::ParseStatus::Malformed) {
                connection_lost(make_error_code(errc::protocol_error));
                return false;
            }
            if (h.total_length() > rx_cap_) {
                if (h.type != codec::PacketType::PUBLISH) {
                    connection_lost(make_error_code(errc::protocol_error));
                    return false;
                }
                // Too big to receive: acknowledge it if QoS 1, then skip it.
                const std::uint8_t qos = static_cast<std::uint8_t>((h.flags >> 1) & 0x3u);
                if (qos > 0) {
                    const std::size_t need = h.header_length + 2;
                    if (avail.size() < need)
                        break;
                    const std::size_t tlen = static_cast<std::size_t>((avail[h.header_length] << 8) | avail[h.header_length + 1]);
                    if (h.header_length + 2 + tlen + 2 > rx_cap_) {
                        // Cannot even see the packet id; skip without acking.
                    } else {
                        if (avail.size() < h.header_length + 2 + tlen + 2)
                            break;
                        if (acks_count_ == acks_cap_) {
                            keep_reading = false;
                            resume_read_wanted_ = true;
                            break;
                        }
                        const std::size_t id_pos = h.header_length + 2 + tlen;
                        acks_[acks_count_++] = static_cast<std::uint16_t>((avail[id_pos] << 8) | avail[id_pos + 1]);
                    }
                }
                skipped_oversize_.fetch_add(1, std::memory_order_relaxed);
                skip_remaining_ = h.total_length();
                continue;
            }
            if (avail.size() < h.total_length())
                break;
            if (h.type == codec::PacketType::PUBLISH && ((h.flags >> 1) & 0x3u) > 0 && acks_count_ == acks_cap_) {
                keep_reading = false;
                resume_read_wanted_ = true;
                break;
            }
            handle_packet(h, avail.subspan(h.header_length, h.remaining_length));
            if (gen != generation_)
                return false; // connection closed while handling
            pos += h.total_length();
        }
        if (pos > 0) {
            std::memmove(rx_.get(), rx_.get() + pos, rx_len_ - pos);
            rx_len_ -= pos;
        }
        if (acks_count_ > 0 || resume_read_wanted_)
            pump_write();
        return keep_reading;
    }

    void handle_packet(const codec::Header& h, std::span<const std::uint8_t> body) {
        using codec::PacketType;
        if (state_ == State::AwaitConnack) {
            if (v5_) {
                const auto c = h.type == PacketType::CONNACK ? codec::v5::decode_connack(body) : std::nullopt;
                if (!c) {
                    connection_lost(make_error_code(errc::protocol_error));
                    return;
                }
                on_connack_v5(*c);
                return;
            }
            const auto c = h.type == PacketType::CONNACK ? codec::decode_connack(body) : std::nullopt;
            if (!c) {
                connection_lost(make_error_code(errc::protocol_error));
                return;
            }
            on_connack(*c);
            return;
        }
        if (v5_) {
            handle_packet_v5(h, body);
            return;
        }
        switch (h.type) {
        case PacketType::PUBLISH: {
            const auto p = codec::decode_publish(h.flags, body);
            if (!p || p->qos > 1) {
                connection_lost(make_error_code(errc::protocol_error));
                return;
            }
            deliver(p->topic, p->payload, p->qos, p->retain, p->dup, p->packet_id);
            break;
        }
        case PacketType::PUBACK: {
            const auto id = codec::decode_packet_id(body);
            if (!id) {
                connection_lost(make_error_code(errc::protocol_error));
                return;
            }
            on_puback(*id, codec::v5::reason::success);
            break;
        }
        case PacketType::SUBACK: {
            const auto s = codec::decode_suback(body);
            if (!s) {
                connection_lost(make_error_code(errc::protocol_error));
                return;
            }
            on_suback(s->packet_id, s->return_code);
            break;
        }
        case PacketType::UNSUBACK: {
            const auto id = codec::decode_packet_id(body);
            if (!id) {
                connection_lost(make_error_code(errc::protocol_error));
                return;
            }
            on_unsuback(*id, codec::v5::reason::success);
            break;
        }
        case PacketType::PINGRESP:
            break;
        default:
            connection_lost(make_error_code(errc::protocol_error));
            break;
        }
    }

    void handle_packet_v5(const codec::Header& h, std::span<const std::uint8_t> body) {
        using codec::PacketType;
        namespace v5 = codec::v5;
        switch (h.type) {
        case PacketType::PUBLISH: {
            const auto p = v5::decode_publish(h.flags, body);
            if (!p || p->qos > 1) {
                connection_lost(make_error_code(errc::protocol_error));
                return;
            }
            std::string_view topic_name = p->topic;
            if (p->topic_alias != 0) {
                if (p->topic_alias > opts_.topic_aliases_in) { // more than we allowed
                    connection_lost(reason_error(v5::reason::topic_alias_invalid, errc::protocol_error));
                    return;
                }
                const std::size_t a = p->topic_alias - 1u;
                char* stored = alias_in_.get() + a * alias_len_;
                if (!topic_name.empty()) { // (re)defines the alias
                    const bool fits = topic_name.size() <= alias_len_;
                    if (fits)
                        std::memcpy(stored, topic_name.data(), topic_name.size());
                    alias_in_len_[a] = fits ? static_cast<std::uint16_t>(topic_name.size()) : 0;
                } else if (alias_in_len_[a] == 0) { // never defined, or too long to keep
                    connection_lost(reason_error(v5::reason::protocol_error, errc::protocol_error));
                    return;
                } else {
                    topic_name = { stored, alias_in_len_[a] };
                }
            }
            // QoS 1 messages not yet acknowledged, beyond what we allowed.
            if (p->qos == 1 && opts_.receive_maximum && acks_count_ + acks_writing_ >= *opts_.receive_maximum) {
                connection_lost(reason_error(codec::v5::reason::receive_maximum_exceeded, errc::protocol_error));
                return;
            }
            deliver(topic_name, p->payload, p->qos, p->retain, p->dup, p->packet_id, p->properties);
            break;
        }
        case PacketType::PUBACK: {
            const auto a = v5::decode_ack(body);
            if (!a) {
                connection_lost(make_error_code(errc::protocol_error));
                return;
            }
            on_puback(a->packet_id, a->reason_code);
            break;
        }
        case PacketType::SUBACK: {
            const auto s = v5::decode_suback(body);
            if (!s || s->reason_codes.size() != 1) { // one filter per SUBSCRIBE
                connection_lost(make_error_code(errc::protocol_error));
                return;
            }
            on_suback(s->packet_id, s->reason_codes[0]);
            break;
        }
        case PacketType::UNSUBACK: {
            const auto s = v5::decode_unsuback(body);
            if (!s || s->reason_codes.size() != 1) {
                connection_lost(make_error_code(errc::protocol_error));
                return;
            }
            on_unsuback(s->packet_id, s->reason_codes[0]);
            break;
        }
        case PacketType::DISCONNECT: {
            const auto d = v5::decode_disconnect(body);
            if (!d) {
                connection_lost(make_error_code(errc::protocol_error));
                return;
            }
            {
                std::lock_guard lock { mutex_ };
                ++broker_disconnects_;
                last_disconnect_reason_ = d->reason_code;
            }
            connection_lost(reason_error(d->reason_code, errc::disconnected_by_broker));
            break;
        }
        case PacketType::PINGRESP:
            break;
        default: // including AUTH: no authentication method was offered
            connection_lost(make_error_code(errc::protocol_error));
            break;
        }
    }

    // A received PUBLISH, either version.
    void deliver(std::string_view topic_name, std::span<const std::uint8_t> payload, std::uint8_t qos, bool retain, bool dup,
        std::uint16_t packet_id, codec::v5::Properties properties = {}) {
        received_.fetch_add(1, std::memory_order_relaxed);
        Message m { topic_name, payload, qos, retain, dup, false, 0, properties };
        {
            std::lock_guard lock { mutex_ };
            m.matched = subs_.match(topic_name, m.tag);
        }
        if (cb_.on_message)
            cb_.on_message(m);
        if (qos == 1)
            acks_[acks_count_++] = packet_id;
    }

    void on_puback(std::uint16_t packet_id, std::uint8_t reason_code) {
        bool drained = false;
        bool refilled = false;
        const bool refused = codec::v5::reason::is_error(reason_code);
        std::array<char, 256> topic_copy; // a refused message's topic, for the callback
        std::size_t topic_len = 0;
        {
            std::lock_guard lock { mutex_ };
            if (refused) {
                ++publish_refused_;
                last_publish_refusal_ = reason_code;
                const auto t = queue_.topic_of(packet_id);
                topic_len = std::min(t.size(), topic_copy.size());
                if (topic_len > 0) // empty for an unknown packet id
                    std::memcpy(topic_copy.data(), t.data(), topic_len);
            }
            queue_.ack(packet_id, ids_);
            refilled = after_release_locked(drained);
        }
        space_cv_.notify_all();
        if (drained)
            drained_cv_.notify_all();
        if (refilled)
            wake(); // messages moved in from the spool need writing
        if (refused && cb_.on_publish_refused)
            cb_.on_publish_refused({ topic_copy.data(), topic_len }, reason_code);
        pump_write(); // a message held back by Receive Maximum may now go
    }

    void on_suback(std::uint16_t packet_id, std::uint8_t reason_code) {
        const bool granted = reason_code < 0x80;
        std::uint64_t tag = 0;
        std::string_view filter;
        SubscriptionTable::Index i;
        {
            std::lock_guard lock { mutex_ };
            i = subs_.suback(packet_id, granted, ids_);
            if (i != SubscriptionTable::npos) {
                tag = subs_.entry(i).tag;
                filter = subs_.filter(i);
            }
        }
        if (i != SubscriptionTable::npos) {
            if (cb_.on_suback)
                cb_.on_suback(tag, filter, granted);
            if (cb_.on_subscribe_result)
                cb_.on_subscribe_result(tag, filter, reason_code);
        }
        pump_write(); // a queued (un)subscribe may follow
    }

    void on_unsuback(std::uint16_t packet_id, std::uint8_t reason_code) {
        std::string_view filter;
        SubscriptionTable::Index i;
        {
            std::lock_guard lock { mutex_ };
            i = subs_.unsuback(packet_id, ids_);
            if (i != SubscriptionTable::npos)
                filter = subs_.filter(i);
        }
        if (i != SubscriptionTable::npos && cb_.on_unsubscribe_result)
            cb_.on_unsubscribe_result(filter, reason_code);
        pump_write();
    }

    // ---- data -------------------------------------------------------------

    boost::asio::io_context& io_;
    ClientOptions opts_;
    ClientCallbacks cb_;
    Transport transport_;
    boost::asio::steady_timer timer_;

    // Shared with publishing threads, guarded by mutex_.
    mutable std::mutex mutex_;
    std::condition_variable space_cv_;
    std::condition_variable drained_cv_;
    OutboundQueue queue_;
    SubscriptionTable subs_;
    PacketIds ids_;
    std::unique_ptr<FileSpool> spool_;
    clock::time_point last_spool_sync_ {};
    bool stopped_ = false;
    std::uint64_t rejected_ = 0;
    // MQTT 5 results and the broker's limits (guarded by mutex_)
    struct ServerLimits {
        std::uint16_t receive_maximum = 65'535;
        std::uint32_t maximum_packet_size = 0;
        std::uint8_t maximum_qos = 2;
        bool retain_available = true;
        std::uint16_t topic_alias_maximum = 0;
        std::uint16_t keep_alive = 0;
    };
    ServerLimits server_;
    std::uint64_t publish_refused_ = 0;
    std::uint8_t last_publish_refusal_ = 0;
    std::uint64_t spool_expired_ = 0;                 // Message Expiry passed while spooled
    std::unique_ptr<std::uint8_t[]> props_scratch_;   // MQTT 5 with a spool: properties being stored
    // MQTT 5 topic aliases (io thread)
    static constexpr std::size_t alias_scratch_per_message = 32; // rewritten PUBLISH header
    std::size_t alias_len_ = 0;
    std::size_t alias_out_count_ = 0; // in use on this connection
    std::uint64_t alias_tick_ = 0;
    std::unique_ptr<std::uint8_t[]> alias_scratch_;
    std::unique_ptr<char[]> alias_out_;
    std::unique_ptr<std::uint16_t[]> alias_out_len_;
    std::unique_ptr<std::uint64_t[]> alias_out_used_;
    std::unique_ptr<char[]> alias_in_;
    std::unique_ptr<std::uint16_t[]> alias_in_len_;
    std::uint64_t broker_disconnects_ = 0;
    std::uint8_t last_disconnect_reason_ = 0;

    // Handler memory, one slot per kind of outstanding operation.
    HandlerSlot read_slot_;
    HandlerSlot write_slot_;
    HandlerSlot timer_slot_;
    HandlerSlot wake_slot_;
    std::atomic<bool> wake_pending_ { false };

    // io thread only
    State state_ = State::Idle;
    std::uint64_t generation_ = 0;
    clock::time_point state_since_ {};
    clock::time_point reconnect_at_ {};
    clock::time_point last_rx_ {};
    clock::time_point last_tx_ {};

    std::size_t rx_cap_;
    std::unique_ptr<std::uint8_t[]> rx_;
    std::size_t rx_len_ = 0;
    std::size_t skip_remaining_ = 0;
    bool read_in_progress_ = false;
    bool read_wanted_ = false;
    bool resume_read_wanted_ = false;
    std::uint64_t read_gen_ = 0;

    std::unique_ptr<std::uint16_t[]> acks_;
    std::size_t acks_cap_;
    std::size_t acks_count_ = 0;
    std::size_t acks_writing_ = 0; // PUBACKs in the write in progress

    std::unique_ptr<std::uint8_t[]> ctrl_;
    std::size_t sub_buf_size_;
    std::unique_ptr<std::uint8_t[]> sub_buf_;
    std::size_t batch_cap_;
    std::unique_ptr<OutboundQueue::Index[]> batch_items_;
    std::unique_ptr<boost::asio::const_buffer[]> bufs_;
    std::size_t batch_n_ = 0;
    bool batch_has_sub_ = false;
    bool batch_disconnect_ = false;
    bool write_in_progress_ = false;
    bool connect_write_wanted_ = false;
    std::uint64_t write_gen_ = 0;

    const bool v5_;
    codec::ConnectFields connect_fields_;
    codec::v5::ConnectFields connect_fields5_;
    std::array<char, 128> assigned_id_ {}; // MQTT 5: identifier assigned by the broker
    std::size_t assigned_id_len_ = 0;
    std::unique_ptr<std::uint8_t[]> connect_buf_;
    std::size_t connect_buf_size_ = 0;
    std::size_t connect_len_ = 0;
    bool clean_session_;
    std::uint16_t keep_alive_; // in effect for this connection
    bool ping_wanted_ = false;
    bool ping_outstanding_ = false;
    bool disconnect_wanted_ = false;
    std::chrono::milliseconds backoff_;

    std::atomic<bool> connected_ { false };
    std::atomic<std::uint64_t> too_large_ { 0 };
    std::atomic<std::uint64_t> received_ { 0 };
    std::atomic<std::uint64_t> skipped_oversize_ { 0 };
    std::atomic<std::uint64_t> connects_ { 0 };
    std::atomic<std::uint64_t> connection_losses_ { 0 };
};

using TcpClient = Client<TcpTransport>;
using TlsClient = Client<TlsTransport>;

} // namespace fusemqtt

#endif
