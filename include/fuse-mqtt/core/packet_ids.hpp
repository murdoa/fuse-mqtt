#ifndef FUSE_MQTT_PACKET_IDS_HPP
#define FUSE_MQTT_PACKET_IDS_HPP

// Allocator for MQTT packet identifiers (1..65535).
//
// Ids are handed out round-robin, skipping ids still in use, so a released id
// is not reused until the counter has gone all the way round. That keeps a
// late PUBACK for an evicted message from matching a newer message.

#include <cstddef>
#include <cstdint>

namespace fusemqtt {

class PacketIds {
public:
    static constexpr std::size_t capacity = 65'535;

    // Returns 0 if every id is in use.
    std::uint16_t acquire() {
        if (in_use_count_ >= capacity)
            return 0;
        while (true) {
            next_ = static_cast<std::uint16_t>(next_ == 65'535 ? 1 : next_ + 1);
            if (!test(next_)) {
                set(next_, true);
                ++in_use_count_;
                return next_;
            }
        }
    }

    void release(std::uint16_t id) {
        if (id != 0 && test(id)) {
            set(id, false);
            --in_use_count_;
        }
    }

    bool in_use(std::uint16_t id) const { return id != 0 && test(id); }
    std::size_t in_use_count() const { return in_use_count_; }

    void reset() {
        for (auto& w : used_)
            w = 0;
        in_use_count_ = 0;
    }

private:
    bool test(std::uint16_t id) const { return (used_[id >> 5] >> (id & 31u)) & 1u; }
    void set(std::uint16_t id, bool on) {
        const std::uint32_t bit = std::uint32_t { 1 } << (id & 31u);
        used_[id >> 5] = on ? (used_[id >> 5] | bit) : (used_[id >> 5] & ~bit);
    }

    std::uint32_t used_[65'536 / 32] {}; // 8 KiB: one bit per id
    std::size_t in_use_count_ = 0;
    std::uint16_t next_ = 0;
};

} // namespace fusemqtt

#endif
