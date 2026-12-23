#ifndef FUSE_MQTT_OWNED_BLOCK_HPP
#define FUSE_MQTT_OWNED_BLOCK_HPP

// A heap block for a core part, allocated once, and the Arena over it. A
// base class, so the block exists before the core part (the next base) is
// built in it.

#include <cstddef>
#include <memory>
#include <new>

#include "core/arena.hpp"

namespace fusemqtt::detail {

class OwnedBlock {
protected:
    explicit OwnedBlock(std::size_t bytes)
        : size_ { bytes }
        , block_ { static_cast<std::byte*>(::operator new(bytes == 0 ? 1 : bytes, std::align_val_t { core::max_align })) }
        , arena_ { std::span<std::byte> { block_.get(), bytes } } { }

    core::Arena& arena() { return arena_; }
    std::size_t block_size() const { return size_; }

private:
    struct Free {
        void operator()(std::byte* p) const { ::operator delete(p, std::align_val_t { core::max_align }); }
    };
    std::size_t size_;
    std::unique_ptr<std::byte, Free> block_;
    core::Arena arena_;
};

} // namespace fusemqtt::detail

#endif
