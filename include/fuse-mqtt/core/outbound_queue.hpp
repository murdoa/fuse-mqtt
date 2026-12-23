#ifndef FUSE_MQTT_CORE_OUTBOUND_QUEUE_HPP
#define FUSE_MQTT_CORE_OUTBOUND_QUEUE_HPP

// Fixed-capacity store for outgoing PUBLISH packets.
//
// All memory is taken from an Arena in the constructor: `slots` slots of
// `slot_size` bytes each, and their bookkeeping. A message is encoded straight into a slot (one copy of the
// caller's topic and payload) and stays there until it is written (QoS 0) or
// acknowledged (QoS 1).
//
// Messages are kept on two intrusive FIFO lists:
//   pending  - waiting to be written, in publish order
//   inflight - being written, or written and awaiting PUBACK (QoS 1)
// Messages are written in FIFO order, so every inflight message is older than
// every pending one.
//
// Not thread-safe: the session serializes access.

#include <cstddef>
#include <cstdint>
#include <span>
#include <string_view>

#include "arena.hpp"
#include "codec.hpp"
#include "packet_ids.hpp"

namespace fusemqtt {

enum class OverflowPolicy {
    DropOldest, // evict the oldest message not currently being written
    RejectNew,  // refuse the new message
    Block,      // make publish() wait until there is room
};

namespace core {

class OutboundQueue {
public:
    using Index = std::uint32_t;
    static constexpr Index npos = 0xFFFFFFFFu;

    enum class State : std::uint8_t { Free, Pending, Writing, AwaitAck };

    struct Counters {
        std::uint64_t enqueued = 0;
        std::uint64_t dropped_overflow = 0;     // evicted by DropOldest
        std::uint64_t dropped_on_disconnect = 0; // QoS 0 lost mid-write when the connection dropped
        std::uint64_t acked = 0;
        std::uint64_t unknown_acks = 0;
        std::uint64_t resent = 0;
        std::uint64_t dropped_by_limits = 0; // the broker's limits forbid sending them (MQTT 5)
        std::uint64_t dropped_expired = 0;   // Message Expiry passed before they were sent (MQTT 5)
    };

    // violation() result for a message whose Message Expiry has passed (not
    // an MQTT reason code: nothing is sent or reported for it).
    static constexpr std::uint8_t expired = 0xFF;

    // What the broker allows to be sent (MQTT 5 CONNACK; no limits in 3.1.1).
    struct SendLimits {
        std::size_t max_qos1_inflight = static_cast<std::size_t>(-1); // Receive Maximum
        std::size_t max_packet_size = static_cast<std::size_t>(-1);   // Maximum Packet Size
        std::uint8_t max_qos = 2;                                      // Maximum QoS
        bool retain = true;                                            // Retain Available
        std::int64_t now_ms = 0; // for Message Expiry: the clock set_expiry() deadlines are on (0: not checked)
    };

    // MQTT 5 reason code a message cannot be sent with under `l`, or 0.
    std::uint8_t violation(Index i, const SendLimits& l) const {
        const Meta& m = meta_[i];
        if (m.expires_at != 0 && l.now_ms != 0 && l.now_ms >= m.expires_at)
            return expired;
        if (m.len > l.max_packet_size)
            return 0x95; // packet too large
        if (m.qos > l.max_qos)
            return 0x9B; // QoS not supported
        if (!l.retain && (storage_[std::size_t { i } * slot_size_] & 0x01u) != 0)
            return 0x9A; // retain not supported
        return 0;
    }

    // The oldest pending message, if it cannot be sent under `l`: its reason
    // code (else 0) and its topic.
    std::uint8_t pending_head_violation(const SendLimits& l, std::string_view& topic_name) const {
        if (pending_.head == npos)
            return 0;
        const auto v = violation(pending_.head, l);
        if (v)
            topic_name = topic(pending_.head);
        return v;
    }

    // Drop the oldest pending message, for the reason pending_head_violation
    // gave.
    void drop_pending_head(PacketIds& ids, std::uint8_t reason) {
        if (pending_.head == npos)
            return;
        drop(pending_, pending_.head, ids);
        ++(reason == expired ? counters_.dropped_expired : counters_.dropped_by_limits);
    }

    // The committed message in slot i carries a Message Expiry Interval: its
    // 4-byte value is at `offset` in the encoded packet, and it expires at
    // `expires_at` (milliseconds, on the clock passed as SendLimits::now_ms).
    // Each time it is written the value is rewritten to the time left.
    void set_expiry(Index i, std::size_t offset, std::int64_t expires_at) {
        if (offset == 0 || offset + 4 > meta_[i].len)
            return;
        meta_[i].expiry_offset = static_cast<std::uint32_t>(offset);
        meta_[i].expires_at = expires_at;
    }

    // QoS 1 messages being written or awaiting PUBACK.
    std::size_t qos1_inflight() const { return qos1_inflight_; }

    // Slots: 1..32767 (each QoS 1 message needs a packet id); slot_size: 8 or more.
    static constexpr bool valid_sizes(std::size_t slots, std::size_t slot_size) {
        return slots >= 1 && slots <= PacketIds::capacity / 2 && slot_size >= 8;
    }

    // Takes its memory from `arena`. Check valid() (sizes in range, memory
    // enough) before use; an invalid queue takes nothing.
    OutboundQueue(Arena& arena, std::size_t slots, std::size_t slot_size)
        : slot_count_ { static_cast<Index>(slots) }
        , slot_size_ { slot_size } {
        if (!valid_sizes(slots, slot_size) || slots > static_cast<std::size_t>(-1) / slot_size) {
            slot_count_ = 0;
            return;
        }
        storage_ = arena.take<std::uint8_t>(slots * slot_size);
        meta_ = arena.take<Meta>(slots);
        if (!storage_ || !meta_) {
            slot_count_ = 0;
            return;
        }
        for (Index i = 0; i < slot_count_; ++i)
            meta_[i].next = i + 1 < slot_count_ ? i + 1 : npos;
        free_head_ = 0;
    }

    OutboundQueue(const OutboundQueue&) = delete;
    OutboundQueue& operator=(const OutboundQueue&) = delete;

    bool valid() const { return slot_count_ != 0; }

    std::size_t slot_size() const { return slot_size_; }
    std::size_t capacity() const { return slot_count_; }
    std::size_t size() const { return used_; }
    bool full() const { return free_head_ == npos; }
    bool empty() const { return used_ == 0; }
    bool has_pending() const { return pending_.head != npos; }
    const Counters& counters() const { return counters_; }

    // Result of trying to reserve a slot.
    enum class Reserve { Ok, Evicted, Full };

    // Reserve a slot, evicting the oldest message if `evict` is set and the
    // queue is full. On success `out` names a slot that must be passed to
    // commit() or release().
    Reserve reserve(bool evict, PacketIds& ids, Index& out) {
        Reserve result = Reserve::Ok;
        if (free_head_ == npos) {
            if (!evict || !evict_oldest(ids))
                return Reserve::Full;
            result = Reserve::Evicted;
        }
        out = free_head_;
        free_head_ = meta_[out].next;
        meta_[out] = Meta {};
        ++used_;
        return result;
    }

    std::span<std::uint8_t> slot_data(Index i) { return { storage_ + std::size_t { i } * slot_size_, slot_size_ }; }

    // Called with a message's tag whenever a slot committed with a non-zero
    // tag is freed, for whatever reason (written, acknowledged, dropped).
    using ReleaseHook = void (*)(void* context, std::uint64_t tag);
    void set_release_hook(ReleaseHook hook, void* context) {
        hook_ = hook;
        hook_context_ = context;
    }

    // Make a reserved slot holding an encoded PUBLISH of `len` bytes pending.
    void commit(Index i, std::size_t len, std::uint8_t qos, std::uint16_t packet_id, std::uint64_t tag = 0) {
        Meta& m = meta_[i];
        m.tag = tag;
        m.len = static_cast<std::uint32_t>(len);
        m.qos = qos;
        m.packet_id = packet_id;
        m.state = State::Pending;
        push_back(pending_, i);
        ++counters_.enqueued;
    }

    // Return a reserved slot that was not committed.
    void release(Index i) { free_slot(i); }

    // Move up to `max` pending messages (at most `max_bytes` in total, but
    // always at least one) to inflight/Writing. Writes their indexes to `out`.
    // Stops, in order, at a QoS 1 message that would exceed
    // limits.max_qos1_inflight and at one that violates the other limits
    // (which the caller drops: see pending_head_violation).
    std::size_t take_for_write(Index* out, std::size_t max, std::size_t max_bytes) {
        return take_for_write(out, max, max_bytes, SendLimits {});
    }
    std::size_t take_for_write(Index* out, std::size_t max, std::size_t max_bytes, const SendLimits& limits) {
        std::size_t n = 0;
        std::size_t bytes = 0;
        while (n < max && pending_.head != npos) {
            const Index i = pending_.head;
            if (n > 0 && bytes + meta_[i].len > max_bytes)
                break;
            if (meta_[i].qos > 0 && qos1_inflight_ >= limits.max_qos1_inflight)
                break;
            if (violation(i, limits) != 0)
                break;
            unlink(pending_, i);
            push_back(inflight_, i);
            meta_[i].state = State::Writing;
            if (meta_[i].expiry_offset != 0 && limits.now_ms != 0) {
                const auto left_ms = meta_[i].expires_at - limits.now_ms; // > 0: checked above
                const auto left = static_cast<std::uint32_t>((left_ms + 999) / 1000);
                std::uint8_t* v = storage_ + std::size_t { i } * slot_size_ + meta_[i].expiry_offset;
                v[0] = static_cast<std::uint8_t>(left >> 24);
                v[1] = static_cast<std::uint8_t>(left >> 16);
                v[2] = static_cast<std::uint8_t>(left >> 8);
                v[3] = static_cast<std::uint8_t>(left);
            }
            bytes += meta_[i].len;
            out[n++] = i;
        }
        return n;
    }

    std::span<const std::uint8_t> encoded(Index i) const {
        return { storage_ + std::size_t { i } * slot_size_, meta_[i].len };
    }

    // A write containing these slots completed successfully.
    void write_done(const Index* items, std::size_t n, PacketIds& ids) {
        for (std::size_t k = 0; k < n; ++k) {
            const Index i = items[k];
            Meta& m = meta_[i];
            if (m.state != State::Writing)
                continue; // evicted while writing is impossible, but be safe
            if (m.qos == 0 || m.acked_early) {
                if (m.qos > 0)
                    ids.release(m.packet_id);
                unlink(inflight_, i);
                free_slot(i);
            } else {
                m.state = State::AwaitAck;
            }
        }
    }

    // PUBACK received. Returns true if it matched an inflight message.
    bool ack(std::uint16_t packet_id, PacketIds& ids) {
        for (Index i = inflight_.head; i != npos; i = meta_[i].next) {
            Meta& m = meta_[i];
            if (m.qos == 0 || m.packet_id != packet_id)
                continue;
            ++counters_.acked;
            if (m.state == State::Writing) {
                m.acked_early = true; // free when the write completes
            } else {
                ids.release(m.packet_id);
                unlink(inflight_, i);
                free_slot(i);
            }
            return true;
        }
        ++counters_.unknown_acks;
        return false;
    }

    // The connection was lost. QoS 1 messages that were written but not
    // acknowledged go back to the front of the pending list, in order, with
    // the DUP flag set. QoS 0 messages caught mid-write are dropped.
    void connection_lost(PacketIds& ids) {
        Index i = inflight_.tail;
        while (i != npos) {
            const Index prev = meta_[i].prev;
            Meta& m = meta_[i];
            unlink(inflight_, i);
            if (m.qos == 0) {
                ++counters_.dropped_on_disconnect;
                free_slot(i);
            } else if (m.acked_early) {
                ids.release(m.packet_id);
                free_slot(i);
            } else {
                storage_[std::size_t { i } * slot_size_] |= codec::publish_dup_flag;
                m.state = State::Pending;
                push_front(pending_, i);
                ++counters_.resent;
            }
            i = prev;
        }
    }

    // Drop every message (used by a clean-session connect if requested).
    void clear(PacketIds& ids) {
        while (inflight_.head != npos)
            drop(inflight_, inflight_.head, ids);
        while (pending_.head != npos)
            drop(pending_, pending_.head, ids);
    }

    State state(Index i) const { return meta_[i].state; }

    // Topic of the inflight QoS 1 message with this packet id (empty if
    // none). Read from the encoded PUBLISH, whose layout is the same in MQTT
    // 3.1.1 and 5 up to the topic.
    std::string_view topic_of(std::uint16_t packet_id) const {
        for (Index i = inflight_.head; i != npos; i = meta_[i].next) {
            const Meta& m = meta_[i];
            if (m.qos != 0 && m.packet_id == packet_id)
                return topic(i);
        }
        return {};
    }

    // Topic of the message in slot i, read from its encoded PUBLISH.
    std::string_view topic(Index i) const {
        const auto e = encoded(i);
        std::size_t pos = 1;
        while (pos < e.size() && (e[pos] & 0x80u) != 0) // remaining length
            ++pos;
        ++pos;
        if (pos + 2 > e.size())
            return {};
        const std::size_t len = static_cast<std::size_t>((e[pos] << 8) | e[pos + 1]);
        if (pos + 2 + len > e.size())
            return {};
        return { reinterpret_cast<const char*>(e.data() + pos + 2), len };
    }

private:
    struct Meta {
        std::uint64_t tag = 0;
        std::int64_t expires_at = 0; // 0: no Message Expiry
        std::uint32_t expiry_offset = 0;
        std::uint32_t len = 0;
        std::uint16_t packet_id = 0;
        std::uint8_t qos = 0;
        State state = State::Free;
        bool acked_early = false;
        Index prev = npos;
        Index next = npos;
    };

    struct List {
        Index head = npos;
        Index tail = npos;
    };

    bool evict_oldest(PacketIds& ids) {
        // Oldest first: inflight messages awaiting ack, then pending ones.
        // Messages currently being written cannot be evicted.
        for (Index i = inflight_.head; i != npos; i = meta_[i].next) {
            if (meta_[i].state == State::AwaitAck) {
                drop(inflight_, i, ids);
                ++counters_.dropped_overflow;
                return true;
            }
        }
        if (pending_.head != npos) {
            drop(pending_, pending_.head, ids);
            ++counters_.dropped_overflow;
            return true;
        }
        return false;
    }

    void drop(List& l, Index i, PacketIds& ids) {
        if (meta_[i].qos > 0)
            ids.release(meta_[i].packet_id);
        unlink(l, i);
        free_slot(i);
    }

    void free_slot(Index i) {
        const std::uint64_t tag = meta_[i].tag;
        meta_[i] = Meta {};
        meta_[i].next = free_head_;
        free_head_ = i;
        --used_;
        if (tag != 0 && hook_)
            hook_(hook_context_, tag);
    }

    void push_back(List& l, Index i) {
        if (&l == &inflight_ && meta_[i].qos > 0)
            ++qos1_inflight_;
        meta_[i].prev = l.tail;
        meta_[i].next = npos;
        if (l.tail != npos)
            meta_[l.tail].next = i;
        else
            l.head = i;
        l.tail = i;
    }

    void push_front(List& l, Index i) {
        meta_[i].prev = npos;
        meta_[i].next = l.head;
        if (l.head != npos)
            meta_[l.head].prev = i;
        else
            l.tail = i;
        l.head = i;
    }

    void unlink(List& l, Index i) {
        Meta& m = meta_[i];
        if (&l == &inflight_ && m.qos > 0)
            --qos1_inflight_;
        if (m.prev != npos)
            meta_[m.prev].next = m.next;
        else
            l.head = m.next;
        if (m.next != npos)
            meta_[m.next].prev = m.prev;
        else
            l.tail = m.prev;
        m.prev = m.next = npos;
    }

    Index slot_count_;
    std::size_t slot_size_;
    std::uint8_t* storage_ = nullptr;
    Meta* meta_ = nullptr;
    Index free_head_ = npos;
    std::size_t used_ = 0;
    List pending_;
    List inflight_;
    std::size_t qos1_inflight_ = 0;
    Counters counters_;
    ReleaseHook hook_ = nullptr;
    void* hook_context_ = nullptr;
};

} // namespace core
} // namespace fusemqtt

#endif
