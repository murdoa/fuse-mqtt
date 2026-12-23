#include <catch2/catch_test_macros.hpp>

#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <optional>
#include <string>
#include <vector>

#include <fcntl.h>
#include <unistd.h>

#include <fuse-mqtt/spool.hpp>

using namespace fusemqtt;

namespace {

struct TempDir {
    std::filesystem::path path;
    TempDir() {
        const char* tmp = std::getenv("TMPDIR");
        std::string t = std::string(tmp ? tmp : "/tmp") + "/fuse-mqtt-spool-XXXXXX";
        std::vector<char> buf(t.begin(), t.end());
        buf.push_back('\0');
        REQUIRE(::mkdtemp(buf.data()) != nullptr);
        path = buf.data();
    }
    ~TempDir() {
        std::error_code ec;
        std::filesystem::remove_all(path, ec);
    }
};

SpoolOptions options(const TempDir& d, SpoolOptions::Mode mode, std::uint64_t capacity = 16 * 1024) {
    SpoolOptions o;
    o.path = (d.path / "spool").string();
    o.capacity_bytes = capacity;
    o.mode = mode;
    o.sync = SpoolOptions::Sync::None;
    return o;
}

// Payload encodes n so records can be told apart; length varies with n.
std::vector<std::uint8_t> payload_for(std::uint64_t n) {
    std::vector<std::uint8_t> p(8 + n % 37);
    std::memcpy(p.data(), &n, 8);
    return p;
}

std::uint64_t number_of(const FileSpool::Record& r) {
    std::uint64_t n = 0;
    REQUIRE(r.payload.size() >= 8);
    std::memcpy(&n, r.payload.data(), 8);
    REQUIRE(r.payload.size() == 8 + n % 37);
    return n;
}

FileSpool::Append put(FileSpool& s, std::uint64_t n) {
    const auto p = payload_for(n);
    return s.append("t/" + std::to_string(n % 5), p, static_cast<std::uint8_t>(n % 2), n % 3 == 0);
}

} // namespace

TEST_CASE("spool: records come back in order, across many wraps", "[spool]") {
    TempDir d;
    FileSpool s { options(d, SpoolOptions::Mode::Overflow), 256, 8 };
    std::uint64_t next_in = 0, next_out = 0;
    for (int round = 0; round < 200; ++round) {
        // fill until full, then drain a random-ish amount
        while (put(s, next_in) == FileSpool::Append::Ok)
            ++next_in;
        REQUIRE(s.used_bytes() < s.capacity());
        const int take = 1 + round % 50;
        for (int k = 0; k < take; ++k) {
            const auto r = s.read_next();
            if (!r)
                break;
            REQUIRE(number_of(*r) == next_out);
            REQUIRE(r->topic == "t/" + std::to_string(next_out % 5));
            REQUIRE(r->qos == next_out % 2);
            REQUIRE(r->retain == (next_out % 3 == 0));
            ++next_out;
        }
    }
    while (auto r = s.read_next())
        REQUIRE(number_of(*r) == next_out++);
    REQUIRE(next_out == next_in);
    REQUIRE(s.empty());
    REQUIRE(s.used_bytes() == 0);
    REQUIRE(next_in > 5000); // wrapped many times
    REQUIRE(s.counters().corrupt == 0);
}

TEST_CASE("spool: contents survive closing and reopening", "[spool]") {
    TempDir d;
    const auto o = options(d, SpoolOptions::Mode::Overflow);
    {
        FileSpool s { o, 256, 8 };
        for (std::uint64_t n = 0; n < 100; ++n)
            REQUIRE(put(s, n) == FileSpool::Append::Ok);
        for (std::uint64_t n = 0; n < 30; ++n)
            REQUIRE(number_of(*s.read_next()) == n);
    }
    FileSpool s { o, 256, 8 };
    REQUIRE(s.counters().recovered == 70);
    for (std::uint64_t n = 30; n < 100; ++n)
        REQUIRE(number_of(*s.read_next()) == n);
    REQUIRE_FALSE(s.read_next());
}

TEST_CASE("spool: a crash loses nothing that was written, and a torn write is discarded", "[spool]") {
    TempDir d;
    const auto o = options(d, SpoolOptions::Mode::Overflow, 8 * 1024);
    std::uint64_t written = 0, read = 0;
    {
        FileSpool s { o, 256, 8 };
        // Several laps without any explicit sync: the spool must persist its
        // tail itself before reusing space the stale header still points at.
        for (int lap = 0; lap < 20; ++lap) {
            while (put(s, written) == FileSpool::Append::Ok)
                ++written;
            for (int k = 0; k < 25; ++k)
                REQUIRE(number_of(*s.read_next()) == read++);
        }
        s.abandon(); // no final sync: as if the process died
    }
    {
        // Every record after what the persisted header says was consumed is
        // still there, in order, ending with the last one written.
        FileSpool s { o, 256, 8 };
        std::optional<std::uint64_t> first;
        std::uint64_t last = 0;
        while (auto r = s.read_next()) {
            const auto n = number_of(*r);
            if (!first)
                first = n;
            else
                REQUIRE(n == last + 1);
            last = n;
        }
        REQUIRE(first);
        REQUIRE(*first <= read); // replays at most what was consumed since the last sync
        REQUIRE(last == written - 1);
    }
}

TEST_CASE("spool: a torn final record is dropped on recovery", "[spool]") {
    TempDir d;
    const auto o = options(d, SpoolOptions::Mode::Overflow);
    {
        FileSpool s { o, 256, 8 };
        for (std::uint64_t n = 0; n < 10; ++n)
            REQUIRE(put(s, n) == FileSpool::Append::Ok);
        s.sync();
        s.abandon();
    }
    // Corrupt the payload of the last record.
    {
        FileSpool s { o, 256, 8 };
        REQUIRE(s.stored() == 10);
        s.abandon();
    }
    {
        const int fd = ::open(o.path.c_str(), O_RDWR);
        REQUIRE(fd >= 0);
        // Records start at 4096; find the end of the 9th by walking sizes.
        std::uint64_t off = FileSpool::data_begin;
        for (int k = 0; k < 9; ++k)
            off += FileSpool::record_size(3, 8 + static_cast<std::uint64_t>(k) % 37);
        const std::uint8_t junk[4] { 0xde, 0xad, 0xbe, 0xef };
        REQUIRE(::pwrite(fd, junk, sizeof junk, static_cast<off_t>(off + FileSpool::record_header_size + 3)) == 4);
        ::close(fd);
    }
    FileSpool s { o, 256, 8 };
    REQUIRE(s.stored() == 9);
    for (std::uint64_t n = 0; n < 9; ++n)
        REQUIRE(number_of(*s.read_next()) == n);
    REQUIRE_FALSE(s.read_next());
}

TEST_CASE("spool: write-ahead keeps records until released, in order", "[spool]") {
    TempDir d;
    const auto o = options(d, SpoolOptions::Mode::WriteAhead);
    {
        FileSpool s { o, 256, 4 };
        for (std::uint64_t n = 0; n < 10; ++n)
            REQUIRE(put(s, n) == FileSpool::Append::Ok);
        std::uint64_t seqs[4];
        for (auto& q : seqs)
            q = s.read_next()->seq;
        REQUIRE_FALSE(s.read_next()); // window of 4 is full
        REQUIRE(s.stored() == 10);
        s.release(seqs[1]); // out of order: nothing reclaimed yet
        s.release(seqs[2]);
        REQUIRE(s.stored() == 10);
        s.release(seqs[0]); // now the first three go
        REQUIRE(s.stored() == 7);
        REQUIRE(s.read_next()); // room in the window again
        s.sync();
        // destroyed with seqs[3] and the 5th record read but not released
    }
    FileSpool s { o, 256, 4 };
    REQUIRE(s.stored() == 7); // read but unreleased records come back
    for (std::uint64_t n = 3; n < 10; ++n) {
        const auto r = s.read_next();
        REQUIRE(r);
        REQUIRE(number_of(*r) == n);
        s.release(r->seq);
    }
    REQUIRE(s.empty());
}

TEST_CASE("spool: drop_oldest makes room", "[spool]") {
    TempDir d;
    FileSpool s { options(d, SpoolOptions::Mode::Overflow), 256, 8 };
    std::uint64_t n = 0;
    while (put(s, n) == FileSpool::Append::Ok)
        ++n;
    REQUIRE(put(s, n) == FileSpool::Append::Full);
    while (!s.can_append(3, 8 + n % 37))
        REQUIRE(s.drop_oldest());
    REQUIRE(put(s, n) == FileSpool::Append::Ok);
    const auto first = number_of(*s.read_next());
    REQUIRE(first == s.counters().dropped);
}

TEST_CASE("spool: rejects a file it did not create, or a different capacity", "[spool]") {
    TempDir d;
    auto o = options(d, SpoolOptions::Mode::Overflow);
    { FileSpool s { o, 256, 8 }; }
    o.capacity_bytes *= 2;
    REQUIRE_THROWS(FileSpool { o, 256, 8 });
    const auto junk = (d.path / "junk").string();
    std::FILE* f = std::fopen(junk.c_str(), "w");
    std::fputs("not a spool", f);
    std::fclose(f);
    o.path = junk;
    REQUIRE_THROWS(FileSpool { o, 256, 8 });
}

TEST_CASE("spool: records with MQTT 5 properties and an expiry time, mixed with plain ones, survive reopening", "[spool]") {
    TempDir d;
    const auto o = options(d, SpoolOptions::Mode::Overflow);
    const std::vector<std::uint8_t> props { 0x03, 0, 4, 't', 'e', 'x', 't' }; // Content Type "text"
    {
        FileSpool s { o, 256, 8 };
        for (std::uint64_t n = 0; n < 60; ++n) {
            const auto p = payload_for(n);
            if (n % 3 == 0)
                REQUIRE(s.append("plain", p, 1, false) == FileSpool::Append::Ok);
            else if (n % 3 == 1)
                REQUIRE(s.append("props", p, 1, false, props) == FileSpool::Append::Ok);
            else
                REQUIRE(s.append("expiring", p, 0, true, {}, static_cast<std::uint32_t>(1'000'000 + n)) == FileSpool::Append::Ok);
        }
    }
    FileSpool s { o, 256, 8 };
    REQUIRE(s.counters().recovered == 60);
    for (std::uint64_t n = 0; n < 60; ++n) {
        const auto r = s.read_next();
        REQUIRE(r);
        REQUIRE(number_of(*r) == n);
        if (n % 3 == 0) {
            REQUIRE(r->topic == "plain");
            REQUIRE(r->properties.empty());
            REQUIRE(r->expires_at == 0);
        } else if (n % 3 == 1) {
            REQUIRE(r->topic == "props");
            REQUIRE(std::vector<std::uint8_t>(r->properties.begin(), r->properties.end()) == props);
            REQUIRE(r->expires_at == 0);
        } else {
            REQUIRE(r->topic == "expiring");
            REQUIRE(r->properties.empty());
            REQUIRE(r->expires_at == 1'000'000 + n);
            REQUIRE(r->retain);
        }
    }
    REQUIRE(s.counters().corrupt == 0);
}

TEST_CASE("spool: a damaged properties block is caught by the checksum", "[spool]") {
    TempDir d;
    const auto o = options(d, SpoolOptions::Mode::Overflow);
    const std::vector<std::uint8_t> props { 0x03, 0, 4, 't', 'e', 'x', 't' };
    {
        FileSpool s { o, 256, 8 };
        REQUIRE(s.append("a", payload_for(0), 1, false, props) == FileSpool::Append::Ok);
    }
    { // flip a byte of the properties: header (32) + topic (1) + 3
        std::fstream f { o.path, std::ios::in | std::ios::out | std::ios::binary };
        f.seekp(static_cast<std::streamoff>(FileSpool::data_begin + FileSpool::record_header_size + 1 + 3));
        f.put('X');
    }
    FileSpool s { o, 256, 8 };
    REQUIRE(s.counters().recovered == 0);
    REQUIRE_FALSE(s.read_next());
}
