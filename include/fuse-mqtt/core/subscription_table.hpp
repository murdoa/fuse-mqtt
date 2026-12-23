#ifndef FUSE_MQTT_CORE_SUBSCRIPTION_TABLE_HPP
#define FUSE_MQTT_CORE_SUBSCRIPTION_TABLE_HPP

// Fixed-capacity table of topic filters and their SUBSCRIBE/UNSUBSCRIBE state.
// All memory is taken from an Arena in the constructor. Not thread-safe: the
// session serializes access.

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <string_view>

#include "arena.hpp"
#include "packet_ids.hpp"
#include "topic.hpp"

namespace fusemqtt::core {

class SubscriptionTable {
public:
    using Index = std::uint32_t;
    static constexpr Index npos = 0xFFFFFFFFu;

    enum class State : std::uint8_t {
        Free,
        WantSubscribe,   // SUBSCRIBE must be sent
        Subscribing,     // SUBSCRIBE sent, waiting for SUBACK
        Active,          // SUBACK granted
        WantUnsubscribe, // UNSUBSCRIBE must be sent
        Unsubscribing,   // UNSUBSCRIBE sent, waiting for UNSUBACK
    };

    struct Entry {
        std::uint32_t len = 0;
        std::uint8_t qos = 0;
        State state = State::Free;
        std::uint16_t packet_id = 0;
        std::uint64_t tag = 0;
        // Request made while a SUBSCRIBE/UNSUBSCRIBE was awaiting its ack;
        // applied when the ack arrives.
        State then = State::Free;
    };

    static constexpr bool valid_sizes(std::size_t max_subscriptions, std::size_t max_filter_length) {
        return max_subscriptions >= 1 && max_subscriptions < npos && max_filter_length >= 1
            && max_filter_length <= topic::max_length;
    }

    // Takes its memory from `arena`. Check valid() before use; an invalid
    // table takes nothing.
    SubscriptionTable(Arena& arena, std::size_t max_subscriptions, std::size_t max_filter_length)
        : count_ { static_cast<Index>(max_subscriptions) }
        , max_len_ { max_filter_length } {
        if (!valid_sizes(max_subscriptions, max_filter_length)
            || max_subscriptions > static_cast<std::size_t>(-1) / max_filter_length) {
            count_ = 0;
            return;
        }
        entries_ = arena.take<Entry>(max_subscriptions);
        filters_ = arena.take<char>(max_subscriptions * max_filter_length);
        if (!entries_ || !filters_)
            count_ = 0;
    }

    SubscriptionTable(const SubscriptionTable&) = delete;
    SubscriptionTable& operator=(const SubscriptionTable&) = delete;

    bool valid() const { return count_ != 0; }

    std::size_t capacity() const { return count_; }
    std::size_t max_filter_length() const { return max_len_; }

    std::string_view filter(Index i) const { return { filters_ + std::size_t { i } * max_len_, entries_[i].len }; }
    const Entry& entry(Index i) const { return entries_[i]; }

    enum class Result { Ok, InvalidFilter, TooLong, Full, NotFound };

    // Request a subscription. Re-subscribing to an existing filter updates
    // its QoS and tag and sends SUBSCRIBE again.
    Result subscribe(std::string_view f, std::uint8_t qos, std::uint64_t tag) {
        if (!topic::valid_filter(f) || qos > 1)
            return Result::InvalidFilter;
        if (f.size() > max_len_)
            return Result::TooLong;
        Index i = find(f);
        if (i == npos) {
            i = find_free();
            if (i == npos)
                return Result::Full;
            std::memcpy(filters_ + std::size_t { i } * max_len_, f.data(), f.size());
            entries_[i] = Entry {};
            entries_[i].len = static_cast<std::uint32_t>(f.size());
        }
        Entry& e = entries_[i];
        e.qos = qos;
        e.tag = tag;
        if (e.state == State::Subscribing || e.state == State::Unsubscribing)
            e.then = State::WantSubscribe;
        else
            e.state = State::WantSubscribe;
        return Result::Ok;
    }

    Result unsubscribe(std::string_view f) {
        const Index i = find(f);
        if (i == npos)
            return Result::NotFound;
        Entry& e = entries_[i];
        if (e.state == State::Subscribing || e.state == State::Unsubscribing)
            e.then = State::WantUnsubscribe;
        else if (e.state == State::WantSubscribe)
            e.state = State::Free; // never reached the broker
        else
            e.state = State::WantUnsubscribe;
        return Result::Ok;
    }

    // Next entry that needs a packet sent, or npos.
    Index next_to_send() const {
        for (Index i = 0; i < count_; ++i) {
            const State s = entries_[i].state;
            if (s == State::WantSubscribe || s == State::WantUnsubscribe)
                return i;
        }
        return npos;
    }

    void mark_sent(Index i, std::uint16_t packet_id) {
        Entry& e = entries_[i];
        e.packet_id = packet_id;
        e.state = e.state == State::WantSubscribe ? State::Subscribing : State::Unsubscribing;
    }

    // SUBACK received. Returns the entry index, or npos if unknown.
    // `granted` is false if the broker refused the subscription.
    Index suback(std::uint16_t packet_id, bool granted, PacketIds& ids) {
        const Index i = find_pending(packet_id, State::Subscribing);
        if (i == npos)
            return npos;
        ids.release(packet_id);
        Entry& e = entries_[i];
        e.packet_id = 0;
        e.state = granted ? State::Active : State::Free;
        apply_then(e);
        return i;
    }

    Index unsuback(std::uint16_t packet_id, PacketIds& ids) {
        const Index i = find_pending(packet_id, State::Unsubscribing);
        if (i == npos)
            return npos;
        ids.release(packet_id);
        Entry& e = entries_[i];
        e.packet_id = 0;
        e.state = State::Free;
        apply_then(e);
        return i;
    }

    // The connection was lost. Outstanding requests are re-sent after reconnect.
    void connection_lost(PacketIds& ids) {
        for (Index i = 0; i < count_; ++i) {
            Entry& e = entries_[i];
            if (e.state == State::Subscribing || e.state == State::Unsubscribing) {
                ids.release(e.packet_id);
                e.packet_id = 0;
                e.state = e.state == State::Subscribing ? State::WantSubscribe : State::WantUnsubscribe;
                if (e.then != State::Free) {
                    e.state = e.then;
                    e.then = State::Free;
                }
            }
        }
    }

    // CONNACK received. If the broker did not keep the session, active
    // subscriptions must be sent again.
    void connected(bool session_present) {
        if (session_present)
            return;
        for (Index i = 0; i < count_; ++i)
            if (entries_[i].state == State::Active)
                entries_[i].state = State::WantSubscribe;
    }

    // Tag of the first active (or pending) subscription matching `topic_name`.
    bool match(std::string_view topic_name, std::uint64_t& tag) const {
        for (Index i = 0; i < count_; ++i) {
            const State s = entries_[i].state;
            if (s == State::Free || s == State::WantUnsubscribe || s == State::Unsubscribing)
                continue;
            if (topic::matches(filter(i), topic_name)) {
                tag = entries_[i].tag;
                return true;
            }
        }
        return false;
    }

    std::size_t count(State s) const {
        std::size_t n = 0;
        for (Index i = 0; i < count_; ++i)
            n += entries_[i].state == s;
        return n;
    }

private:
    static void apply_then(Entry& e) {
        if (e.then == State::WantSubscribe) {
            e.state = State::WantSubscribe;
        } else if (e.then == State::WantUnsubscribe) {
            // Unsubscribing something the broker refused (now Free) is a no-op.
            if (e.state != State::Free)
                e.state = State::WantUnsubscribe;
        }
        e.then = State::Free;
    }

    Index find(std::string_view f) const {
        for (Index i = 0; i < count_; ++i)
            if (entries_[i].state != State::Free && filter(i) == f)
                return i;
        return npos;
    }

    Index find_free() const {
        for (Index i = 0; i < count_; ++i)
            if (entries_[i].state == State::Free)
                return i;
        return npos;
    }

    Index find_pending(std::uint16_t packet_id, State s) const {
        for (Index i = 0; i < count_; ++i)
            if (entries_[i].state == s && entries_[i].packet_id == packet_id)
                return i;
        return npos;
    }

    Index count_;
    std::size_t max_len_;
    Entry* entries_ = nullptr;
    char* filters_ = nullptr;
};

} // namespace fusemqtt::core

#endif
