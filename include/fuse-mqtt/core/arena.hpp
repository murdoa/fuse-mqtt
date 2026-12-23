#ifndef FUSE_MQTT_CORE_ARENA_HPP
#define FUSE_MQTT_CORE_ARENA_HPP

// The core never allocates. Its parts take their memory from one block the
// caller provides (a static array on a microcontroller; one heap block,
// allocated once, on Linux), carved up by an Arena.
//
// The same construction code measures and builds: an Arena over no memory
// only counts what would be taken, so a part's `memory_needed()` is exact.
//
//   core::Arena measure;                         // counts
//   core::SubscriptionTable probe { measure, 8, 64 };
//   alignas(core::max_align) static std::byte block[...measure.used()];
//   core::Arena arena { block };                  // builds
//   core::SubscriptionTable table { arena, 8, 64 };

#include <cstddef>
#include <cstdint>
#include <new>
#include <span>
#include <type_traits>

namespace fusemqtt::core {

// A narrowing conversion the caller has checked. A template, so it is not
// a "useless cast" where the types happen to match (size_t is uint32_t on
// 32-bit targets).
template <typename To, typename From>
constexpr To narrow(From v) {
    return static_cast<To>(v);
}

// Alignment a block must have: enough for every type the core places in it.
inline constexpr std::size_t max_align = alignof(std::max_align_t);

class Arena {
public:
    // Measures: takes nothing, counts.
    Arena() = default;

    // Builds in `block`, which must be aligned to max_align.
    explicit Arena(std::span<std::byte> block)
        : base_ { block.data() }
        , capacity_ { block.size() }
        , measuring_ { false } {
        if (reinterpret_cast<std::uintptr_t>(base_) % max_align != 0)
            ok_ = false;
    }

    // `n` default-constructed T, or nullptr when measuring or out of memory
    // (then ok() is false).
    template <typename T>
    T* take(std::size_t n) {
        static_assert(std::is_trivially_destructible_v<T>, "arena memory is never destroyed");
        static_assert(alignof(T) <= max_align);
        if (n != 0 && sizeof(T) > static_cast<std::size_t>(-1) / n) {
            ok_ = false;
            return nullptr;
        }
        const std::size_t at = (used_ + alignof(T) - 1) / alignof(T) * alignof(T);
        const std::size_t bytes = n * sizeof(T);
        if (at < used_ || at + bytes < at) {
            ok_ = false;
            return nullptr;
        }
        if (measuring_) {
            used_ = at + bytes;
            return nullptr;
        }
        if (!ok_ || at > capacity_ || bytes > capacity_ - at) {
            ok_ = false;
            return nullptr;
        }
        T* p = static_cast<T*>(static_cast<void*>(base_ + at)); // aligned for T: `at` was rounded up
        for (std::size_t i = 0; i < n; ++i)
            ::new (static_cast<void*>(p + i)) T();
        used_ = at + bytes;
        return p;
    }

    bool measuring() const { return measuring_; }
    // False if a take() did not fit (or the block was misaligned).
    bool ok() const { return ok_; }
    std::size_t used() const { return used_; }

private:
    std::byte* base_ = nullptr;
    std::size_t capacity_ = 0;
    std::size_t used_ = 0;
    bool measuring_ = true;
    bool ok_ = true;
};

// A block of N bytes, suitably aligned, for static allocation.
template <std::size_t N>
struct Block {
    alignas(max_align) std::byte bytes[N];
    std::span<std::byte> span() { return bytes; }
};

} // namespace fusemqtt::core

#endif
