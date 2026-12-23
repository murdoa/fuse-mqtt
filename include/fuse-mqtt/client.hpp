#ifndef FUSE_MQTT_CLIENT_HPP
#define FUSE_MQTT_CLIENT_HPP

// fuse-mqtt client: MQTT 3.1.1, QoS 0/1, publish and subscribe, with all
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

#include <atomic>
#include <chrono>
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
    // Broker and session
    std::string host = "localhost";
    std::string port = "1883";
    std::string client_id;
    std::uint16_t keep_alive_seconds = 30; // 0 disables keep alive and dead-link detection
    bool clean_session = true;             // first connection only
    std::optional<WillOptions> will;
    std::optional<std::string> username;
    std::optional<std::string> password;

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
    TooLarge,            // encoded message exceeds outbound_slot_size
    InvalidTopic,
    InvalidQoS,
    Stopped,
    WouldDeadlock, // Block policy on the io_context thread with a full queue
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
    std::string_view payload_view() const { return { reinterpret_cast<const char*>(payload.data()), payload.size() }; }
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
    // diagnostics: async operations that had to use the heap
    std::uint64_t handler_heap_fallbacks = 0;
};

struct ClientCallbacks {
    std::function<void(bool session_present)> on_connect;
    std::function<void(const boost::system::error_code&)> on_connection_lost;
    std::function<void(const Message&)> on_message;
    // granted is false if the broker refused the subscription
    std::function<void(std::uint64_t tag, std::string_view filter, bool granted)> on_suback;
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
        , ctrl_ { std::make_unique<std::uint8_t[]>(codec::pingreq_size + codec::puback_size * acks_cap_) }
        , sub_buf_ { std::make_unique<std::uint8_t[]>(std::max(codec::subscribe_size(opts_.max_filter_length), codec::unsubscribe_size(opts_.max_filter_length))) }
        , batch_cap_ { std::max<std::size_t>(opts_.max_write_batch, 1) }
        , batch_items_ { std::make_unique<OutboundQueue::Index[]>(batch_cap_) }
        , bufs_ { std::make_unique<boost::asio::const_buffer[]>(batch_cap_ + 2) }
        , clean_session_ { opts_.clean_session }
        , backoff_ { opts_.reconnect_delay_min } {
        if (opts_.client_id.empty() && !opts_.clean_session)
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
        connect_buf_ = std::make_unique<std::uint8_t[]>(codec::connect_size(connect_fields_));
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
        if (!topic::valid_name(topic_name))
            return PublishResult::InvalidTopic;
        if (qos > 1)
            return PublishResult::InvalidQoS;
        const std::size_t size = codec::publish_size(topic_name.size(), payload.size(), qos);
        if (size == 0 || size > queue_.slot_size()) {
            too_large_.fetch_add(1, std::memory_order_relaxed);
            return PublishResult::TooLarge;
        }

        PublishResult result = PublishResult::Queued;
        {
            std::unique_lock lock { mutex_ };
            if (stopped_)
                return PublishResult::Stopped;
            // With a spool: write-ahead sends everything through it; overflow
            // uses it once memory is full, and keeps using it while it holds
            // anything, so messages stay in order.
            if (spool_ && (spool_->mode() == SpoolOptions::Mode::WriteAhead || spool_->has_unread() || queue_.full())) {
                result = publish_to_spool(lock, topic_name, payload, qos, retain);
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
            const std::size_t written = codec::encode_publish(queue_.slot_data(slot), topic_name, payload, qos, retain, false, packet_id);
            queue_.commit(slot, written, qos, packet_id);
        }
        wake();
        return result;
    }

    PublishResult publish(std::string_view topic_name, std::string_view payload, std::uint8_t qos = 0, bool retain = false) {
        return publish(topic_name, std::span<const std::uint8_t> { reinterpret_cast<const std::uint8_t*>(payload.data()), payload.size() }, qos, retain);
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
        s.handler_heap_fallbacks = read_slot_.fallbacks() + write_slot_.fallbacks() + timer_slot_.fallbacks() + wake_slot_.fallbacks();
        return s;
    }

private:
    enum class State { Idle, Connecting, AwaitConnack, Connected, Backoff, Stopping, Stopped };

    // ---- disk spool (mutex_ held) -------------------------------------------

    bool drained_locked() const { return queue_.empty() && (!spool_ || spool_->empty()); }

    PublishResult publish_to_spool(std::unique_lock<std::mutex>& lock, std::string_view topic_name,
        std::span<const std::uint8_t> payload, std::uint8_t qos, bool retain) {
        PublishResult result = PublishResult::Queued;
        for (;;) {
            switch (spool_->append(topic_name, payload, qos, retain)) {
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
                space_cv_.wait(lock, [&] { return spool_->can_append(topic_name.size(), payload.size()) || stopped_; });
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
            OutboundQueue::Index slot {};
            queue_.reserve(false, ids_, slot);
            std::uint16_t packet_id = 0;
            if (r->qos > 0 && (packet_id = ids_.acquire()) == 0) {
                queue_.release(slot); // cannot happen: ids outnumber slots
                spool_->release(r->seq);
                break;
            }
            const auto n = codec::encode_publish(queue_.slot_data(slot), r->topic, r->payload, r->qos, r->retain, false, packet_id);
            if (n == 0) { // cannot happen: appended messages fit a slot
                if (packet_id)
                    ids_.release(packet_id);
                queue_.release(slot);
                spool_->release(r->seq);
                continue;
            }
            const bool write_ahead = spool_->mode() == SpoolOptions::Mode::WriteAhead;
            queue_.commit(slot, n, r->qos, packet_id, write_ahead ? r->seq : 0);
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
        ping_outstanding_ = false;
        last_rx_ = last_tx_ = clock::now();
        start_read();

        connect_fields_.clean_session = clean_session_;
        connect_len_ = codec::encode_connect({ connect_buf_.get(), codec::connect_size(connect_fields_) }, connect_fields_);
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
        state_ = State::Connected;
        connected_.store(true, std::memory_order_release);
        clean_session_ = false; // resume the session on reconnect
        backoff_ = opts_.reconnect_delay_min;
        connects_.fetch_add(1, std::memory_order_relaxed);
        {
            std::lock_guard lock { mutex_ };
            subs_.connected(c.session_present);
        }
        if (cb_.on_connect)
            cb_.on_connect(c.session_present);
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
            if (opts_.keep_alive_seconds == 0)
                break;
            const auto ka = std::chrono::milliseconds { 1000 * std::int64_t { opts_.keep_alive_seconds } };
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
            acks_count_ = 0;
            if (ctrl_len)
                bufs_[nbufs++] = boost::asio::const_buffer { ctrl_.get(), ctrl_len };

            std::lock_guard lock { mutex_ };
            // One SUBSCRIBE or UNSUBSCRIBE per write.
            const auto si = subs_.next_to_send();
            if (si != SubscriptionTable::npos) {
                const std::uint16_t id = ids_.acquire();
                if (id != 0) {
                    const auto& e = subs_.entry(si);
                    const std::span<std::uint8_t> out { sub_buf_.get(), codec::subscribe_size(subs_.max_filter_length()) };
                    const std::size_t len = e.state == SubscriptionTable::State::WantSubscribe
                        ? codec::encode_subscribe(out, id, subs_.filter(si), e.qos)
                        : codec::encode_unsubscribe(out, id, subs_.filter(si));
                    subs_.mark_sent(si, id);
                    bufs_[nbufs++] = boost::asio::const_buffer { sub_buf_.get(), len };
                    batch_has_sub_ = true;
                }
            }
            batch_n_ = queue_.take_for_write(batch_items_.get(), batch_cap_, opts_.max_write_batch_bytes);
            for (std::size_t k = 0; k < batch_n_; ++k) {
                const auto data = queue_.encoded(batch_items_[k]);
                bufs_[nbufs++] = boost::asio::const_buffer { data.data(), data.size() };
            }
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
            const auto c = h.type == PacketType::CONNACK ? codec::decode_connack(body) : std::nullopt;
            if (!c) {
                connection_lost(make_error_code(errc::protocol_error));
                return;
            }
            on_connack(*c);
            return;
        }
        switch (h.type) {
        case PacketType::PUBLISH: {
            const auto p = codec::decode_publish(h.flags, body);
            if (!p || p->qos > 1) {
                connection_lost(make_error_code(errc::protocol_error));
                return;
            }
            received_.fetch_add(1, std::memory_order_relaxed);
            Message m { p->topic, p->payload, p->qos, p->retain, p->dup, false, 0 };
            {
                std::lock_guard lock { mutex_ };
                m.matched = subs_.match(p->topic, m.tag);
            }
            if (cb_.on_message)
                cb_.on_message(m);
            if (p->qos == 1)
                acks_[acks_count_++] = p->packet_id;
            break;
        }
        case PacketType::PUBACK: {
            const auto id = codec::decode_packet_id(body);
            if (!id) {
                connection_lost(make_error_code(errc::protocol_error));
                return;
            }
            bool drained = false;
            bool refilled = false;
            {
                std::lock_guard lock { mutex_ };
                queue_.ack(*id, ids_);
                refilled = after_release_locked(drained);
            }
            space_cv_.notify_all();
            if (drained)
                drained_cv_.notify_all();
            if (refilled)
                wake(); // messages moved in from the spool need writing
            break;
        }
        case PacketType::SUBACK: {
            const auto s = codec::decode_suback(body);
            if (!s) {
                connection_lost(make_error_code(errc::protocol_error));
                return;
            }
            const bool granted = s->return_code != 0x80;
            std::uint64_t tag = 0;
            std::string_view filter;
            SubscriptionTable::Index i;
            {
                std::lock_guard lock { mutex_ };
                i = subs_.suback(s->packet_id, granted, ids_);
                if (i != SubscriptionTable::npos) {
                    tag = subs_.entry(i).tag;
                    filter = subs_.filter(i);
                }
            }
            if (i != SubscriptionTable::npos && cb_.on_suback)
                cb_.on_suback(tag, filter, granted);
            pump_write(); // a queued (un)subscribe may follow
            break;
        }
        case PacketType::UNSUBACK: {
            const auto id = codec::decode_packet_id(body);
            if (!id) {
                connection_lost(make_error_code(errc::protocol_error));
                return;
            }
            {
                std::lock_guard lock { mutex_ };
                subs_.unsuback(*id, ids_);
            }
            pump_write();
            break;
        }
        case PacketType::PINGRESP:
            break;
        default:
            connection_lost(make_error_code(errc::protocol_error));
            break;
        }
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

    std::unique_ptr<std::uint8_t[]> ctrl_;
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

    codec::ConnectFields connect_fields_;
    std::unique_ptr<std::uint8_t[]> connect_buf_;
    std::size_t connect_len_ = 0;
    bool clean_session_;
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
