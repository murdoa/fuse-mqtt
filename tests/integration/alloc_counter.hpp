#ifndef FUSE_MQTT_TESTS_ALLOC_COUNTER_HPP
#define FUSE_MQTT_TESTS_ALLOC_COUNTER_HPP

#include <cstddef>
#include <cstdint>

// Counts every heap allocation in the process, from any thread.
//
// On glibc this replaces malloc, calloc, realloc and the aligned variants, so
// allocations made inside C libraries such as OpenSSL are counted as well as
// operator new (which calls malloc). Elsewhere, or when built with
// FUSE_MQTT_ALLOC_COUNTER_NEW_ONLY (needed under sanitizers, which own
// malloc), only operator new is counted; level() says which.
namespace alloc_counter {

struct Snapshot {
    std::uint64_t allocations; // allocation calls (realloc counts as one)
    std::uint64_t new_calls;   // of which through operator new (C++ code)
    std::uint64_t frees;       // free calls (non-null)
    std::int64_t live_bytes;   // bytes currently allocated
    std::int64_t peak_bytes;   // highest live_bytes since the last reset_peak()
};

enum class Level { Malloc, OperatorNew };

Snapshot snapshot();
void reset_peak();
// Print a backtrace to stderr for every n-th allocation (0: off). Debugging aid.
void trace_every(std::uint64_t n);
Level level();
const char* level_name();

} // namespace alloc_counter

#endif
