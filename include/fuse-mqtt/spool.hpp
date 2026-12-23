#ifndef FUSE_MQTT_SPOOL_HPP
#define FUSE_MQTT_SPOOL_HPP

// Optional disk spool for outgoing messages: a fixed-size ring buffer in a
// file. Off unless SpoolOptions::path is set; without it nothing here is used.
//
// Two modes:
//   Overflow   - messages go to the spool only when the in-memory queue is
//                full, and move back into memory as it drains. Extends how
//                long an outage can be ridden out, and what has spilled to
//                disk survives a restart. Messages held in memory do not.
//   WriteAhead - every message is written to the spool first and stays there
//                until it has been sent (QoS 0) or acknowledged (QoS 1).
//                Nothing accepted by publish() is lost to a crash or restart;
//                with Sync::EveryWrite, not to a power cut either.
// After a restart, records are sent again from the oldest one not known to be
// finished, so some may be delivered twice (QoS 1 allows that).
//
// The spool allocates once, when opened. Appending and reading use pwrite and
// pread on fixed buffers, so it keeps the client allocation-free. Disk I/O
// happens on the thread that calls publish() (append) and on the io_context
// thread (reading back, syncing), so a slow disk slows both down.
//
// File layout (host byte order; not portable between architectures):
//   [0, 4096)      two copies of the header, written alternately
//   [4096, end)    the ring of records, each padded to 8 bytes:
//                  32-byte record header, topic, MQTT 5 properties (if
//                  any), payload. A record with properties or a message
//                  expiry is marked by a flag, so files written before
//                  they existed read the same.
// The header records where the oldest live record starts. The newest end is
// found on open by scanning from there while records are intact and their
// sequence numbers follow on, so a write torn by a crash is discarded.
//
// Not thread-safe: the client serializes access with its mutex.

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <memory>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>

#include <cerrno>
#include <fcntl.h>
#include <sys/stat.h>
#include <sys/uio.h>
#include <unistd.h>

namespace fusemqtt {

struct SpoolOptions {
    std::string path; // empty: no spool
    std::uint64_t capacity_bytes = 16u << 20;

    enum class Mode { Overflow, WriteAhead };
    Mode mode = Mode::Overflow;

    // When data reaches the disk:
    //   None       - when the OS decides (survives a crash of the process,
    //                not of the machine)
    //   Periodic   - fdatasync every sync_interval (loses at most that much
    //                on power loss)
    //   EveryWrite - fdatasync after every message (slow; survives power loss)
    enum class Sync { None, Periodic, EveryWrite };
    Sync sync = Sync::Periodic;
    std::chrono::milliseconds sync_interval { 1000 };
};

namespace detail {
    struct Crc32Table {
        std::uint32_t v[256];
        constexpr Crc32Table()
            : v {} {
            for (std::uint32_t i = 0; i < 256; ++i) {
                std::uint32_t c = i;
                for (int k = 0; k < 8; ++k)
                    c = (c & 1u) ? 0xEDB88320u ^ (c >> 1) : c >> 1;
                v[i] = c;
            }
        }
    };
    inline constexpr Crc32Table crc32_table {};

    inline std::uint32_t crc32(std::uint32_t crc, const void* data, std::size_t n) {
        const auto* p = static_cast<const std::uint8_t*>(data);
        crc = ~crc;
        for (std::size_t i = 0; i < n; ++i)
            crc = crc32_table.v[(crc ^ p[i]) & 0xFFu] ^ (crc >> 8);
        return ~crc;
    }
}

class FileSpool {
public:
    struct Record {
        std::string_view topic;
        std::span<const std::uint8_t> payload;
        std::uint8_t qos;
        bool retain;
        std::uint64_t seq;
        std::span<const std::uint8_t> properties; // encoded MQTT 5 properties, without Message Expiry
        std::uint32_t expires_at = 0;             // Message Expiry as a time (seconds since the epoch); 0: none
    };

    enum class Append { Ok, Full, TooLarge, IoError };

    struct Counters {
        std::uint64_t appended = 0;
        std::uint64_t loaded = 0;    // read back to be sent
        std::uint64_t dropped = 0;   // removed unsent by drop_oldest()
        std::uint64_t corrupt = 0;   // records lost to a failed check while reading
        std::uint64_t io_errors = 0; // failed writes (message not stored)
        std::uint64_t recovered = 0; // records found when the file was opened
    };

    static constexpr std::uint64_t data_begin = 4096;
    static constexpr std::size_t record_header_size = 32;

    // `max_message` bounds topic + payload; `window` is the most records that
    // can be read back and not yet released (the client's outbound_slots).
    FileSpool(const SpoolOptions& opts, std::size_t max_message, std::size_t window)
        : opts_ { opts }
        , capacity_ { opts.capacity_bytes }
        , data_end_ { data_begin + opts.capacity_bytes }
        , max_record_ { round8(record_header_size + max_message) }
        , scratch_ { std::make_unique<std::uint8_t[]>(max_record_) }
        , window_cap_ { window }
        , window_ { std::make_unique<Loaded[]>(window) } {
        if (capacity_ < 4 * max_record_)
            throw std::invalid_argument("FileSpool: capacity_bytes must hold at least 4 of the largest messages");
        if (window_cap_ == 0)
            throw std::invalid_argument("FileSpool: window must be at least 1");
        fd_ = ::open(opts.path.c_str(), O_RDWR | O_CREAT | O_CLOEXEC, 0600);
        if (fd_ < 0)
            throw std::system_error(errno, std::generic_category(), "FileSpool: open " + opts.path);
        try {
            struct stat st {};
            if (::fstat(fd_, &st) != 0)
                throw std::system_error(errno, std::generic_category(), "FileSpool: fstat");
            if (st.st_size == 0)
                initialise();
            else
                recover(static_cast<std::uint64_t>(st.st_size));
        } catch (...) {
            ::close(fd_);
            throw;
        }
    }

    ~FileSpool() {
        if (fd_ >= 0) {
            sync();
            ::close(fd_);
        }
    }

    FileSpool(const FileSpool&) = delete;
    FileSpool& operator=(const FileSpool&) = delete;

    SpoolOptions::Mode mode() const { return opts_.mode; }
    const SpoolOptions& options() const { return opts_; }
    std::uint64_t capacity() const { return capacity_; }
    std::uint64_t used_bytes() const { return used_; }
    bool empty() const { return tail_seq_ == head_seq_; }          // nothing stored
    bool has_unread() const { return read_seq_ != head_seq_; }     // records not yet read back
    std::uint64_t stored() const { return head_seq_ - tail_seq_; } // records on disk
    std::uint64_t unread() const { return head_seq_ - read_seq_; }
    bool dirty() const { return dirty_; }
    const Counters& counters() const { return counters_; }

    static std::uint64_t record_size(std::size_t topic_len, std::size_t payload_len) {
        return round8(record_header_size + topic_len + payload_len);
    }

    // Would a record of this size fit now?
    bool can_append(std::size_t topic_len, std::size_t payload_len) const {
        const auto size = record_size(topic_len, payload_len);
        return size <= max_record_ && used_ + wrap_waste(size) + size < capacity_;
    }

    Append append(std::string_view topic, std::span<const std::uint8_t> payload, std::uint8_t qos, bool retain,
        std::span<const std::uint8_t> properties = {}, std::uint32_t expires_at = 0) {
        const auto size = record_size(topic.size(), properties.size() + payload.size());
        if (size > max_record_ || topic.size() > 0xFFFF || properties.size() > 0xFFFF)
            return Append::TooLarge;
        const auto waste = wrap_waste(size);
        if (used_ + waste + size >= capacity_)
            return Append::Full;
        const std::uint64_t off = waste ? data_begin : head_off_;

        // The header on disk may still name an older tail inside the space
        // about to be reused; persist the current tail first, or a crash
        // would leave the file pointing at overwritten data.
        if (persisted_tail_seq_ != tail_seq_ && distance(head_off_, persisted_tail_off_) < waste + size)
            sync();

        if (waste >= record_header_size) {
            RecordHeader wrap {};
            wrap.magic = record_magic;
            wrap.kind = kind_wrap;
            if (!pwrite_all(&wrap, sizeof wrap, head_off_)) {
                ++counters_.io_errors;
                return Append::IoError;
            }
        }

        RecordHeader h {};
        h.magic = record_magic;
        h.kind = kind_record;
        const bool extended = !properties.empty() || expires_at != 0;
        h.flags = static_cast<std::uint8_t>((qos & 0x3u) | (retain ? 0x4u : 0u) | (extended ? flag_extended : 0u));
        h.size = static_cast<std::uint32_t>(size);
        h.seq = head_seq_;
        h.topic_len = static_cast<std::uint16_t>(topic.size());
        h.props_len = static_cast<std::uint16_t>(properties.size());
        h.payload_len = static_cast<std::uint32_t>(payload.size());
        h.expires_at = expires_at;
        h.crc = record_crc(h, topic.data(), properties.data(), payload.data());

        static constexpr std::uint8_t zeros[8] {};
        const std::size_t pad = size - record_header_size - topic.size() - properties.size() - payload.size();
        iovec iov[5] {
            { &h, sizeof h },
            { const_cast<char*>(topic.data()), topic.size() },
            { const_cast<std::uint8_t*>(properties.data()), properties.size() },
            { const_cast<std::uint8_t*>(payload.data()), payload.size() },
            { const_cast<std::uint8_t*>(zeros), pad },
        };
        if (!pwritev_all(iov, 5, off)) {
            ++counters_.io_errors;
            return Append::IoError;
        }
        head_off_ = normalise(off + size);
        ++head_seq_;
        used_ += waste + size;
        ++counters_.appended;
        dirty_ = true;
        if (opts_.sync == SpoolOptions::Sync::EveryWrite)
            sync();
        return Append::Ok;
    }

    // Read the next unread record. The views point into an internal buffer
    // and are valid until the next call. In Overflow mode the record is
    // removed from the spool; in WriteAhead mode it stays until release().
    std::optional<Record> read_next() {
        if (read_seq_ == head_seq_)
            return std::nullopt;
        if (opts_.mode == SpoolOptions::Mode::WriteAhead && loaded_count_ == window_cap_)
            return std::nullopt; // caller must release some first
        std::uint64_t off = read_off_;
        RecordHeader h {};
        if (!read_header(off, h) || h.kind != kind_record || h.seq != read_seq_ || !valid_sizes(h)
            || !pread_all(scratch_.get(), h.topic_len + std::size_t { h.props_len } + h.payload_len, off + record_header_size)
            || record_crc(h, scratch_.get(), scratch_.get() + h.topic_len, scratch_.get() + h.topic_len + h.props_len) != h.crc) {
            // Unreadable: everything from here on is lost.
            counters_.corrupt += head_seq_ - read_seq_;
            head_seq_ = read_seq_;
            head_off_ = read_off_;
            used_ = distance(tail_off_, head_off_);
            return std::nullopt;
        }
        const std::uint64_t end = normalise(off + h.size);
        read_off_ = end;
        ++read_seq_;
        ++counters_.loaded;
        if (opts_.mode == SpoolOptions::Mode::Overflow) {
            advance_tail(end, read_seq_);
        } else {
            Loaded& l = window_[(loaded_front_ + loaded_count_) % window_cap_];
            l = Loaded { h.seq, end, false };
            ++loaded_count_;
        }
        return Record {
            std::string_view { reinterpret_cast<const char*>(scratch_.get()), h.topic_len },
            std::span<const std::uint8_t> { scratch_.get() + h.topic_len + h.props_len, h.payload_len },
            static_cast<std::uint8_t>(h.flags & 0x3u),
            (h.flags & 0x4u) != 0,
            h.seq,
            std::span<const std::uint8_t> { scratch_.get() + h.topic_len, h.props_len },
            h.expires_at,
        };
    }

    // WriteAhead: the record read back as `seq` is finished (sent, acknowledged
    // or dropped). Space is reclaimed once every older record is finished too.
    void release(std::uint64_t seq) {
        if (opts_.mode != SpoolOptions::Mode::WriteAhead || loaded_count_ == 0)
            return;
        const std::uint64_t front = window_[loaded_front_].seq;
        if (seq < front || seq - front >= loaded_count_)
            return;
        window_[(loaded_front_ + (seq - front)) % window_cap_].done = true;
        while (loaded_count_ > 0 && window_[loaded_front_].done) {
            const Loaded& l = window_[loaded_front_];
            advance_tail(l.end, l.seq + 1);
            loaded_front_ = (loaded_front_ + 1) % window_cap_;
            --loaded_count_;
        }
    }

    // Remove the oldest record without sending it, to make room. Only possible
    // when it has not been read back yet (in WriteAhead mode, when nothing is
    // awaiting release).
    bool drop_oldest() {
        if (!has_unread() || read_seq_ != tail_seq_)
            return false;
        const auto r = read_next();
        if (!r)
            return false;
        release(r->seq);
        --counters_.loaded;
        ++counters_.dropped;
        return true;
    }

    // Persist the tail position and flush data to disk.
    void sync() {
        Header h {};
        h.magic = header_magic;
        h.version = 1;
        h.capacity = capacity_;
        h.tail_off = tail_off_;
        h.tail_seq = tail_seq_;
        h.epoch = ++epoch_;
        h.crc = detail::crc32(0, &h, offsetof(Header, crc));
        if (pwrite_all(&h, sizeof h, (epoch_ & 1u) ? 0 : header_copy_size) && ::fdatasync(fd_) == 0) {
            persisted_tail_off_ = tail_off_;
            persisted_tail_seq_ = tail_seq_;
            dirty_ = false;
        } else {
            ++counters_.io_errors;
        }
    }

    // Close the file without persisting anything: what a crash would leave.
    // For tests.
    void abandon() {
        ::close(fd_);
        fd_ = -1;
    }

private:
    static constexpr std::uint32_t header_magic = 0x53514D46; // "FMQS"
    static constexpr std::uint16_t record_magic = 0x5A3D;
    static constexpr std::uint8_t kind_record = 1;
    static constexpr std::uint8_t kind_wrap = 2;
    static constexpr std::uint64_t header_copy_size = 64;

    struct Header {
        std::uint32_t magic;
        std::uint32_t version;
        std::uint64_t capacity;
        std::uint64_t tail_off;
        std::uint64_t tail_seq;
        std::uint64_t epoch;
        std::uint32_t crc;
        std::uint32_t reserved;
    };
    static_assert(sizeof(Header) <= header_copy_size);

    struct RecordHeader {
        std::uint16_t magic;
        std::uint8_t kind;
        std::uint8_t flags;
        std::uint32_t size;
        std::uint64_t seq;
        std::uint32_t crc;
        std::uint16_t topic_len;
        std::uint16_t props_len;  // 0 unless flag_extended (was reserved)
        std::uint32_t payload_len;
        std::uint32_t expires_at; // 0 unless flag_extended (was reserved)
    };
    static constexpr std::uint8_t flag_extended = 0x8;
    static_assert(sizeof(RecordHeader) == record_header_size);

    struct Loaded {
        std::uint64_t seq = 0;
        std::uint64_t end = 0;
        bool done = false;
    };

    static std::uint64_t round8(std::uint64_t n) { return (n + 7) & ~std::uint64_t { 7 }; }

    static std::uint32_t record_crc(const RecordHeader& h, const void* topic, const void* props, const void* payload) {
        std::uint32_t c = detail::crc32(0, &h.seq, sizeof h.seq);
        c = detail::crc32(c, &h.flags, sizeof h.flags);
        c = detail::crc32(c, &h.topic_len, sizeof h.topic_len);
        c = detail::crc32(c, &h.payload_len, sizeof h.payload_len);
        c = detail::crc32(c, topic, h.topic_len);
        if ((h.flags & flag_extended) != 0) { // older records have neither, and the same CRC as before
            c = detail::crc32(c, &h.props_len, sizeof h.props_len);
            c = detail::crc32(c, &h.expires_at, sizeof h.expires_at);
            c = detail::crc32(c, props, h.props_len);
        }
        return detail::crc32(c, payload, h.payload_len);
    }

    bool valid_sizes(const RecordHeader& h) const {
        return h.magic == record_magic && h.size >= record_header_size && h.size <= max_record_ && h.size % 8 == 0
            && record_header_size + std::uint64_t { h.topic_len } + h.props_len + h.payload_len <= h.size
            && ((h.flags & flag_extended) != 0 || (h.props_len == 0 && h.expires_at == 0));
    }

    // Bytes skipped at the end of the ring if a record of `size` must wrap.
    std::uint64_t wrap_waste(std::uint64_t size) const { return data_end_ - head_off_ < size ? data_end_ - head_off_ : 0; }

    std::uint64_t normalise(std::uint64_t off) const { return off >= data_end_ ? data_begin : off; }

    // Ring distance from a forward to b.
    std::uint64_t distance(std::uint64_t a, std::uint64_t b) const { return b >= a ? b - a : (data_end_ - a) + (b - data_begin); }

    void advance_tail(std::uint64_t end, std::uint64_t next_seq) {
        used_ -= distance(tail_off_, end);
        tail_off_ = end;
        tail_seq_ = next_seq;
        if (tail_seq_ == head_seq_)
            used_ = 0;
        dirty_ = true;
    }

    // Read the record header at `off`, following a wrap marker or an end of
    // ring too short for a header. Updates `off` to where the record starts.
    bool read_header(std::uint64_t& off, RecordHeader& h) const {
        if (data_end_ - off < record_header_size)
            off = data_begin;
        if (!pread_all(&h, sizeof h, off))
            return false;
        if (h.magic == record_magic && h.kind == kind_wrap) {
            off = data_begin;
            if (!pread_all(&h, sizeof h, off))
                return false;
        }
        return true;
    }

    void initialise() {
        const auto total = static_cast<off_t>(data_end_);
        const int rc = ::posix_fallocate(fd_, 0, total); // reserve the blocks now, not on first full ring
        if (rc != 0 && ::ftruncate(fd_, total) != 0)
            throw std::system_error(errno, std::generic_category(), "FileSpool: size file");
        tail_off_ = head_off_ = read_off_ = data_begin;
        tail_seq_ = head_seq_ = read_seq_ = 1;
        sync();
        sync(); // both header copies valid
    }

    void recover(std::uint64_t file_size) {
        Header best {};
        bool found = false;
        for (std::uint64_t at : { std::uint64_t { 0 }, header_copy_size }) {
            Header h {};
            if (pread_all(&h, sizeof h, at) && h.magic == header_magic && h.version == 1
                && h.crc == detail::crc32(0, &h, offsetof(Header, crc)) && (!found || h.epoch > best.epoch)) {
                best = h;
                found = true;
            }
        }
        if (!found)
            throw std::runtime_error("FileSpool: " + opts_.path + " is not a spool file or is damaged");
        if (best.capacity != capacity_ || file_size < data_end_)
            throw std::runtime_error("FileSpool: " + opts_.path + " was created with a different capacity_bytes");
        if (best.tail_off < data_begin || best.tail_off >= data_end_)
            throw std::runtime_error("FileSpool: " + opts_.path + " is damaged");
        epoch_ = best.epoch;
        tail_off_ = read_off_ = head_off_ = best.tail_off;
        tail_seq_ = read_seq_ = head_seq_ = best.tail_seq;
        persisted_tail_off_ = tail_off_;
        persisted_tail_seq_ = tail_seq_;

        // Walk forward while records are intact and in sequence.
        std::uint64_t off = head_off_;
        std::uint64_t used = 0;
        for (;;) {
            std::uint64_t at = off;
            RecordHeader h {};
            if (!read_header(at, h) || h.kind != kind_record || h.seq != head_seq_ || !valid_sizes(h))
                break;
            const std::uint64_t waste = at == off ? 0 : data_end_ - off;
            if (used + waste + h.size >= capacity_)
                break;
            if (!pread_all(scratch_.get(), h.topic_len + std::size_t { h.props_len } + h.payload_len, at + record_header_size)
                || record_crc(h, scratch_.get(), scratch_.get() + h.topic_len, scratch_.get() + h.topic_len + h.props_len) != h.crc)
                break;
            used += waste + h.size;
            off = normalise(at + h.size);
            ++head_seq_;
        }
        head_off_ = off;
        used_ = used;
        counters_.recovered = head_seq_ - tail_seq_;
    }

    bool pwrite_all(const void* data, std::size_t n, std::uint64_t off) {
        iovec iov { const_cast<void*>(data), n };
        return pwritev_all(&iov, 1, off);
    }

    bool pwritev_all(iovec* iov, int count, std::uint64_t off) {
        std::size_t remaining = 0;
        for (int i = 0; i < count; ++i)
            remaining += iov[i].iov_len;
        while (remaining > 0) {
            const ssize_t w = ::pwritev(fd_, iov, count, static_cast<off_t>(off));
            if (w < 0) {
                if (errno == EINTR)
                    continue;
                return false;
            }
            auto done = static_cast<std::size_t>(w);
            remaining -= done;
            off += done;
            while (count > 0 && done >= iov->iov_len) {
                done -= iov->iov_len;
                ++iov;
                --count;
            }
            if (count > 0) {
                iov->iov_base = static_cast<char*>(iov->iov_base) + done;
                iov->iov_len -= done;
            }
        }
        return true;
    }

    bool pread_all(void* data, std::size_t n, std::uint64_t off) const {
        auto* p = static_cast<std::uint8_t*>(data);
        while (n > 0) {
            const ssize_t r = ::pread(fd_, p, n, static_cast<off_t>(off));
            if (r < 0 && errno == EINTR)
                continue;
            if (r <= 0)
                return false;
            p += r;
            n -= static_cast<std::size_t>(r);
            off += static_cast<std::uint64_t>(r);
        }
        return true;
    }

    SpoolOptions opts_;
    std::uint64_t capacity_;
    std::uint64_t data_end_;
    std::uint64_t max_record_;
    std::unique_ptr<std::uint8_t[]> scratch_;
    std::size_t window_cap_;
    std::unique_ptr<Loaded[]> window_;
    std::size_t loaded_front_ = 0;
    std::size_t loaded_count_ = 0;
    int fd_ = -1;

    std::uint64_t tail_off_ = data_begin; // oldest record still stored
    std::uint64_t tail_seq_ = 1;
    std::uint64_t read_off_ = data_begin; // next record to read back
    std::uint64_t read_seq_ = 1;
    std::uint64_t head_off_ = data_begin; // where the next record goes
    std::uint64_t head_seq_ = 1;
    std::uint64_t used_ = 0;
    std::uint64_t persisted_tail_off_ = data_begin;
    std::uint64_t persisted_tail_seq_ = 1;
    std::uint64_t epoch_ = 0;
    bool dirty_ = false;
    Counters counters_;
};

} // namespace fusemqtt

#endif
