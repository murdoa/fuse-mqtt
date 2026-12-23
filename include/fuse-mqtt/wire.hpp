#ifndef FUSE_MQTT_WIRE_HPP
#define FUSE_MQTT_WIRE_HPP

// Boost.Fusion serialization of MQTT packet bodies.
//
// A packet body is described once, as a struct of views adapted with
// BOOST_FUSION_ADAPT_STRUCT: its members in wire order, each a wire type.
// put() walks it to count or write the bytes; get() walks it to read them.
// Nothing is copied or allocated: strings and payloads are views into the
// caller's data or into the received packet.
//
// Wire types:
//   std::uint8_t, std::uint16_t, std::uint32_t  big-endian integers
//   Varint                                      variable byte integer
//   std::string_view                            2-byte length, then the bytes
//   Binary                                      2-byte length, then the bytes
//   Rest                                        the bytes to the end (payload)
//   std::optional<T>                            written if set; read if bytes remain
//   Gated<T>                                    present when `on` (set from flags)
//   a Fusion sequence                           its members, in order
//   a type with put_wire(Sink&) / get_wire(Reader&)   its own format

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <optional>
#include <span>
#include <string_view>
#include <type_traits>
#include <utility>

#include <boost/fusion/include/adapt_assoc_struct.hpp>
#include <boost/fusion/include/adapt_struct.hpp>
#include <boost/fusion/include/advance.hpp>
#include <boost/fusion/include/at_c.hpp>
#include <boost/fusion/include/begin.hpp>
#include <boost/fusion/include/for_each.hpp>
#include <boost/fusion/include/is_sequence.hpp>
#include <boost/fusion/include/key_of.hpp>
#include <boost/fusion/include/size.hpp>
#include <boost/fusion/include/vector.hpp>

// The walk over a body must inline to straight-line code: without this, GCC
// leaves some of the Fusion calls out of line, and the write pointer then goes
// through memory on every byte (3.1.1 PUBLISH encoding was 3x slower).
#if defined(__GNUC__)
#define FUSE_MQTT_FLATTEN [[gnu::flatten]]
#else
#define FUSE_MQTT_FLATTEN
#endif

namespace fusemqtt::codec {

inline constexpr std::uint32_t max_remaining_length = 268'435'455;
inline constexpr std::size_t max_string_length = 65'535;

// ---- variable byte integer -------------------------------------------------

constexpr std::size_t varint_size(std::uint32_t v) {
    return v < 128u ? 1 : v < 16'384u ? 2 : v < 2'097'152u ? 3 : 4;
}

inline std::size_t write_varint(std::uint8_t* p, std::uint32_t v) {
    std::size_t i = 0;
    do {
        std::uint8_t byte = static_cast<std::uint8_t>(v % 128u);
        v /= 128u;
        if (v > 0)
            byte = static_cast<std::uint8_t>(byte | 0x80u);
        p[i++] = byte;
    } while (v > 0 && i < 4);
    return i;
}

namespace wire {

    // ---- wire types ---------------------------------------------------------

    struct Varint {
        std::uint32_t value = 0;
    };
    struct Binary {
        std::span<const std::uint8_t> data;
    };
    struct Rest {
        std::span<const std::uint8_t> data;
    };
    template <typename T>
    struct Gated {
        bool on = false;
        T value {};
    };

    template <typename T>
    struct is_optional : std::false_type { };
    template <typename T>
    struct is_optional<std::optional<T>> : std::true_type { };
    template <typename T>
    struct is_gated : std::false_type { };
    template <typename T>
    struct is_gated<Gated<T>> : std::true_type { };

    template <typename T>
    inline constexpr bool is_fusion_sequence = boost::fusion::traits::is_sequence<T>::value;

    // ---- sinks: count or write ----------------------------------------------

    // Counts what a Writer would write, so sizes and encoding share one walk.
    struct Counter {
        std::size_t n = 0;
        void u8(std::uint8_t) { n += 1; }
        void u16(std::uint16_t) { n += 2; }
        void u32(std::uint32_t) { n += 4; }
        void varint(std::uint32_t v) { n += varint_size(v); }
        void bytes(const void*, std::size_t k) { n += k; }
        void str(std::string_view s) { n += 2 + s.size(); }
        void bin(std::span<const std::uint8_t> b) { n += 2 + b.size(); }
    };

    // Writes into memory already checked to be large enough.
    struct Writer {
        std::uint8_t* p;

        void u8(std::uint8_t v) { *p++ = v; }
        void u16(std::uint16_t v) {
            *p++ = static_cast<std::uint8_t>(v >> 8);
            *p++ = static_cast<std::uint8_t>(v & 0xFFu);
        }
        void u32(std::uint32_t v) {
            u16(static_cast<std::uint16_t>(v >> 16));
            u16(static_cast<std::uint16_t>(v & 0xFFFFu));
        }
        void varint(std::uint32_t v) { p += write_varint(p, v); }
        void bytes(const void* data, std::size_t n) {
            if (n)
                std::memcpy(p, data, n);
            p += n;
        }
        void str(std::string_view s) {
            u16(static_cast<std::uint16_t>(s.size()));
            bytes(s.data(), s.size());
        }
        void bin(std::span<const std::uint8_t> b) {
            u16(static_cast<std::uint16_t>(b.size()));
            bytes(b.data(), b.size());
        }
    };

    // ---- encoding -----------------------------------------------------------

    template <typename Sink, typename T>
    void put(Sink& s, const T& v) {
        if constexpr (std::is_same_v<T, std::uint8_t>)
            s.u8(v);
        else if constexpr (std::is_same_v<T, std::uint16_t>)
            s.u16(v);
        else if constexpr (std::is_same_v<T, std::uint32_t>)
            s.u32(v);
        else if constexpr (std::is_same_v<T, Varint>)
            s.varint(v.value);
        else if constexpr (std::is_same_v<T, std::string_view>)
            s.str(v);
        else if constexpr (std::is_same_v<T, Binary>)
            s.bin(v.data);
        else if constexpr (std::is_same_v<T, Rest>)
            s.bytes(v.data.data(), v.data.size());
        else if constexpr (is_optional<T>::value) {
            if (v)
                put(s, *v);
        } else if constexpr (is_gated<T>::value) {
            if (v.on)
                put(s, v.value);
        } else if constexpr (is_fusion_sequence<T>)
            boost::fusion::for_each(v, [&s](const auto& field) { put(s, field); });
        else
            v.put_wire(s);
    }

    // Bytes in the body `b`.
    template <typename Body>
    FUSE_MQTT_FLATTEN std::size_t body_size(const Body& b) {
        Counter c;
        put(c, b);
        return c.n;
    }

    // Size of the whole packet (fixed header and body), or 0 if MQTT cannot
    // represent it.
    template <typename Body>
    FUSE_MQTT_FLATTEN std::size_t packet_size(const Body& b) {
        const std::size_t n = body_size(b);
        if (n > max_remaining_length)
            return 0;
        return 1 + varint_size(static_cast<std::uint32_t>(n)) + n;
    }

    // Fixed header (first byte and remaining length) and body: returns the
    // bytes written, or 0 if too large for MQTT or for `out`.
    template <typename Body>
    FUSE_MQTT_FLATTEN std::size_t encode_packet(std::span<std::uint8_t> out, std::uint8_t first_byte, const Body& b) {
        const std::size_t n = body_size(b);
        if (n > max_remaining_length)
            return 0;
        const std::size_t total = 1 + varint_size(static_cast<std::uint32_t>(n)) + n;
        if (total > out.size())
            return 0;
        Writer w { out.data() };
        w.u8(first_byte);
        w.varint(static_cast<std::uint32_t>(n));
        put(w, b);
        return total;
    }

    // ---- decoding -----------------------------------------------------------

    // Reads from a packet body. After any failure `ok` is false and further
    // reads do nothing.
    struct Reader {
        std::span<const std::uint8_t> in;
        std::size_t pos = 0;
        bool ok = true;

        std::size_t left() const { return in.size() - pos; }
        bool done() const { return ok && pos == in.size(); }
        bool need(std::size_t n) {
            if (ok && left() < n)
                ok = false;
            return ok;
        }
        std::uint8_t u8() { return need(1) ? in[pos++] : 0; }
        std::uint16_t u16() {
            if (!need(2))
                return 0;
            const auto v = static_cast<std::uint16_t>((in[pos] << 8) | in[pos + 1]);
            pos += 2;
            return v;
        }
        std::uint32_t u32() {
            const std::uint32_t hi = u16();
            return (hi << 16) | u16();
        }
        std::uint32_t varint() {
            std::uint32_t value = 0, multiplier = 1;
            for (int i = 0; i < 4 && need(1); ++i) {
                const std::uint8_t b = in[pos++];
                value += (b & 0x7Fu) * multiplier;
                if ((b & 0x80u) == 0)
                    return value;
                multiplier *= 128u;
            }
            ok = false;
            return 0;
        }
        std::span<const std::uint8_t> bytes(std::size_t n) {
            if (!need(n))
                return {};
            const auto b = in.subspan(pos, n);
            pos += n;
            return b;
        }
    };

    template <typename T>
    void get(Reader& r, T& v) {
        if (!r.ok)
            return;
        if constexpr (std::is_same_v<T, std::uint8_t>)
            v = r.u8();
        else if constexpr (std::is_same_v<T, std::uint16_t>)
            v = r.u16();
        else if constexpr (std::is_same_v<T, std::uint32_t>)
            v = r.u32();
        else if constexpr (std::is_same_v<T, Varint>)
            v.value = r.varint();
        else if constexpr (std::is_same_v<T, std::string_view>) {
            const auto b = r.bytes(r.u16());
            v = std::string_view { reinterpret_cast<const char*>(b.data()), b.size() };
        } else if constexpr (std::is_same_v<T, Binary>)
            v.data = r.bytes(r.u16());
        else if constexpr (std::is_same_v<T, Rest>)
            v.data = r.bytes(r.left());
        else if constexpr (is_optional<T>::value) {
            if (r.left() > 0) {
                typename T::value_type x {};
                get(r, x);
                v = x;
            }
        } else if constexpr (is_gated<T>::value) {
            if (v.on)
                get(r, v.value);
        } else if constexpr (is_fusion_sequence<T>)
            boost::fusion::for_each(v, [&r](auto& field) { get(r, field); });
        else
            v.get_wire(r);
    }

    // Reads the whole of `body` into `b`: false if it is malformed, truncated,
    // or has bytes left over.
    template <typename Body>
    FUSE_MQTT_FLATTEN bool decode(std::span<const std::uint8_t> body, Body& b) {
        Reader r { body };
        get(r, b);
        return r.done();
    }

    // ---- associative structs ------------------------------------------------

    // Calls f(key, member) for each member of a struct adapted with
    // BOOST_FUSION_ADAPT_ASSOC_STRUCT, in order. The key is a default-constructed
    // object of the member's key type.
    template <typename S>
    using begin_t = typename boost::fusion::result_of::begin<S>::type;
    template <typename S, std::size_t I>
    using key_t = typename boost::fusion::result_of::key_of<
        typename boost::fusion::result_of::advance_c<begin_t<S>, static_cast<int>(I)>::type>::type;

    template <typename S, typename F, std::size_t... I>
    void for_each_keyed_impl(S& s, F& f, std::index_sequence<I...>) {
        (f(key_t<S, I> {}, boost::fusion::at_c<I>(s)), ...);
    }

    template <typename S, typename F>
    void for_each_keyed(S& s, F&& f) {
        constexpr std::size_t n = boost::fusion::result_of::size<std::remove_const_t<S>>::value;
        for_each_keyed_impl(s, f, std::make_index_sequence<n> {});
    }

} // namespace wire
} // namespace fusemqtt::codec

#endif
