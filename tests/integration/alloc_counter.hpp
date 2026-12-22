#ifndef FUSE_MQTT_TESTS_ALLOC_COUNTER_HPP
#define FUSE_MQTT_TESTS_ALLOC_COUNTER_HPP

#include <cstddef>
#include <cstdint>

// Global operator new/delete replacement for the integration test binary.
// Counts every heap allocation made through operator new in any thread.
namespace alloc_counter {

struct Snapshot {
    std::uint64_t allocations; // total operator new calls
    std::uint64_t frees;       // total operator delete calls (non-null)
    std::int64_t live_bytes;   // bytes currently allocated
    std::int64_t peak_bytes;   // highest live_bytes since the last reset_peak()
};

Snapshot snapshot();
void reset_peak();

} // namespace alloc_counter

#endif
