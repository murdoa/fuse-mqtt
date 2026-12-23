// libFuzzer target: the disk spool, driven by fuzzer-chosen operations and
// with fuzzer-chosen damage to the file between runs.
//
// Whatever the file contains, opening and reading must not crash or read out
// of bounds, and what comes back must be intact records in sequence.
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <string>
#include <unistd.h>

#include <fcntl.h>

#include <fuse-mqtt/spool.hpp>

using namespace fusemqtt;

namespace {

void check(bool ok) {
    if (!ok)
        std::abort();
}

struct Reader {
    const std::uint8_t* p;
    std::size_t n;
    bool empty() const { return n == 0; }
    std::uint8_t u8() {
        if (!n)
            return 0;
        --n;
        return *p++;
    }
    std::uint16_t u16() { return static_cast<std::uint16_t>(u8() | (u8() << 8)); }
};

const std::string& spool_path() {
    static const std::string path = [] {
        // tmpfs if there is one: syncing is free there, and runs are fast.
        const char* tmp = ::access("/dev/shm", W_OK) == 0 ? "/dev/shm" : std::getenv("TMPDIR");
        return std::string(tmp ? tmp : "/tmp") + "/fuse-mqtt-fuzz-spool-" + std::to_string(::getpid());
    }();
    return path;
}

void drain(FileSpool& s) {
    std::uint64_t last = 0;
    bool any = false;
    while (auto r = s.read_next()) {
        check(!any || r->seq == last + 1);
        check(r->qos <= 3 && r->topic.size() <= 64 && r->payload.size() <= 512);
        last = r->seq;
        any = true;
        s.release(r->seq);
    }
}

} // namespace

extern "C" int LLVMFuzzerTestOneInput(const std::uint8_t* data, std::size_t size) {
    Reader in { data, size };
    SpoolOptions o;
    o.path = spool_path();
    o.capacity_bytes = 8 * 1024;
    o.mode = (in.u8() & 1) ? SpoolOptions::Mode::WriteAhead : SpoolOptions::Mode::Overflow;
    o.sync = SpoolOptions::Sync::None;
    std::filesystem::remove(o.path);

    static std::uint8_t payload[512];
    static const char topic[64] = "a/b/c/d/e/f/g/h/i/j/k/l/m/n/o/p/q/r/s/t/u/v/w/x/y/z/0/1/2/3/4/";
    try {
        for (int run = 0; run < 3 && !in.empty(); ++run) {
            {
                FileSpool s { o, 600, 16 };
                // Operations until a 0xFF byte or the input runs out.
                for (std::uint8_t op = in.u8(); op != 0xFF && !in.empty(); op = in.u8()) {
                    switch (op % 4) {
                    case 0:
                    case 1: { // append
                        const std::size_t tlen = 1 + in.u8() % 63;
                        const std::size_t plen = in.u16() % 512;
                        std::memset(payload, op, plen);
                        (void)s.append({ topic, tlen }, { payload, plen }, op & 1, op & 2);
                        break;
                    }
                    case 2: // read one back (and release it)
                        if (auto r = s.read_next())
                            s.release(r->seq);
                        break;
                    case 3:
                        (void)s.drop_oldest();
                        break;
                    }
                }
                if (in.u8() & 1)
                    s.abandon(); // crash: no final sync
            }
            // Damage the file at fuzzer-chosen places.
            const int fd = ::open(o.path.c_str(), O_RDWR);
            check(fd >= 0);
            for (int k = in.u8() % 8; k > 0; --k) {
                const auto off = static_cast<off_t>(in.u16() % (o.capacity_bytes + FileSpool::data_begin));
                const std::uint8_t b = in.u8();
                (void)!::pwrite(fd, &b, 1, off);
            }
            ::close(fd);
        }
        FileSpool s { o, 600, 16 };
        drain(s);
        check(s.empty() || o.mode == SpoolOptions::Mode::WriteAhead);
    } catch (const std::runtime_error&) {
        // A damaged header is reported, not misread.
    }
    std::filesystem::remove(o.path);
    return 0;
}
