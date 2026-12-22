#ifndef FUSE_MQTT_HANDLER_MEMORY_HPP
#define FUSE_MQTT_HANDLER_MEMORY_HPP

// Fixed storage for Asio completion handlers.
//
// Each kind of asynchronous operation the client starts (read, write, timer
// wait, wake-up post) has at most one operation outstanding at a time, so one
// preallocated slot per kind is enough. Handlers are bound to a slot with
// boost::asio::bind_allocator, and Asio then allocates the operation state from
// it instead of the heap. If an operation ever needs more space than the slot,
// or the slot is busy, the allocation falls back to operator new and is
// counted, so tests can detect it.

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <new>

namespace fusemqtt {

class HandlerSlot {
public:
    static constexpr std::size_t capacity = 1024;

    HandlerSlot() = default;
    HandlerSlot(const HandlerSlot&) = delete;
    HandlerSlot& operator=(const HandlerSlot&) = delete;

    void* allocate(std::size_t size) {
        if (size <= capacity && !in_use_.exchange(true, std::memory_order_acquire))
            return storage_;
        fallbacks_.fetch_add(1, std::memory_order_relaxed);
        return ::operator new(size);
    }

    void deallocate(void* p) {
        if (p == storage_)
            in_use_.store(false, std::memory_order_release);
        else
            ::operator delete(p);
    }

    // Number of allocations that could not be served from the slot.
    std::uint64_t fallbacks() const { return fallbacks_.load(std::memory_order_relaxed); }

private:
    alignas(std::max_align_t) unsigned char storage_[capacity];
    std::atomic<bool> in_use_ { false };
    std::atomic<std::uint64_t> fallbacks_ { 0 };
};

template <typename T>
class HandlerAllocator {
public:
    using value_type = T;

    explicit HandlerAllocator(HandlerSlot& slot) noexcept
        : slot_ { &slot } { }

    template <typename U>
    HandlerAllocator(const HandlerAllocator<U>& other) noexcept
        : slot_ { other.slot_ } { }

    T* allocate(std::size_t n) { return static_cast<T*>(slot_->allocate(sizeof(T) * n)); }
    void deallocate(T* p, std::size_t) { slot_->deallocate(p); }

    template <typename U>
    friend bool operator==(const HandlerAllocator& a, const HandlerAllocator<U>& b) noexcept { return a.slot_ == b.slot_; }
    template <typename U>
    friend bool operator!=(const HandlerAllocator& a, const HandlerAllocator<U>& b) noexcept { return a.slot_ != b.slot_; }

private:
    template <typename>
    friend class HandlerAllocator;
    HandlerSlot* slot_;
};

} // namespace fusemqtt

#endif
