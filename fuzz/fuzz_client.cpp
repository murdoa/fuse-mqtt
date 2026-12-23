// libFuzzer target: the whole client, fed arbitrary bytes as if from a broker.
//
// A fake transport delivers the input in fuzzer-chosen chunks, so the real
// receive path (framing, partial packets, oversize skipping, CONNACK,
// SUBACK/UNSUBACK, PUBACK, incoming PUBLISH and the PUBACK ring) runs exactly
// as it does on a socket. Everything the client writes back must be
// well-formed MQTT. Bit 7 of the first byte selects MQTT 5 (the byte is also
// the first chunk length, as before).
#include <algorithm>
#include <cstdint>
#include <cstring>
#include <cstdlib>
#include <span>
#include <vector>

#include <boost/asio/io_context.hpp>
#include <boost/asio/post.hpp>

#include <fuse-mqtt/client.hpp>

using namespace fusemqtt;

namespace {

void check(bool ok) {
    if (!ok)
        std::abort();
}

struct Input {
    std::span<const std::uint8_t> data;
    std::size_t pos = 0;
    bool exhausted = false;
    std::vector<std::uint8_t> written; // client -> broker bytes, parsed as they arrive
    std::size_t parsed = 0;
    bool v5 = false;
};

class FuzzTransport {
public:
    using executor_type = boost::asio::any_io_executor;

    FuzzTransport(boost::asio::io_context& io, Input* in)
        : io_ { io }
        , in_ { in } { }

    executor_type get_executor() { return io_.get_executor(); }

    template <typename Handler>
    void async_connect(std::string_view, std::string_view, Handler&& h) {
        ++epoch_;
        open_ = true;
        boost::asio::post(io_, [h = std::forward<Handler>(h)]() mutable { h(boost::system::error_code {}); });
    }

    void close() {
        ++epoch_;
        open_ = false;
    }

    template <typename MutableBufferSequence, typename Handler>
    void async_read_some(const MutableBufferSequence& buffers, Handler&& h) {
        const boost::asio::mutable_buffer b { *boost::asio::buffer_sequence_begin(buffers) };
        boost::asio::post(io_, [this, b, epoch = epoch_, h = std::forward<Handler>(h)]() mutable {
            if (epoch != epoch_ || !open_)
                return h(boost::asio::error::operation_aborted, std::size_t { 0 });
            auto& d = in_->data;
            if (in_->pos >= d.size()) {
                in_->exhausted = true;
                return h(boost::asio::error::eof, std::size_t { 0 });
            }
            // Chunk length comes from the input: 1..64 bytes.
            const std::size_t want = (d[in_->pos++] & 0x3Fu) + 1u;
            const std::size_t n = std::min({ want, b.size(), d.size() - in_->pos });
            std::memcpy(b.data(), d.data() + in_->pos, n);
            in_->pos += n;
            h(boost::system::error_code {}, n);
        });
    }

    template <typename ConstBufferSequence, typename Handler>
    void async_write_some(const ConstBufferSequence& buffers, Handler&& h) {
        std::size_t n = 0;
        for (auto it = boost::asio::buffer_sequence_begin(buffers); it != boost::asio::buffer_sequence_end(buffers); ++it) {
            const boost::asio::const_buffer b { *it };
            const auto* p = static_cast<const std::uint8_t*>(b.data());
            in_->written.insert(in_->written.end(), p, p + b.size());
            n += b.size();
        }
        check_written();
        boost::asio::post(io_, [n, h = std::forward<Handler>(h)]() mutable { h(boost::system::error_code {}, n); });
    }

private:
    // Every complete packet the client wrote must parse and be a type a
    // client may send.
    void check_written() {
        for (;;) {
            const std::span<const std::uint8_t> rest { in_->written.data() + in_->parsed, in_->written.size() - in_->parsed };
            codec::Header h {};
            const auto st = codec::parse_header(rest, h);
            check(st != codec::ParseStatus::Malformed);
            if (st == codec::ParseStatus::NeedMore || h.total_length() > rest.size())
                return;
            const auto t = static_cast<unsigned>(h.type);
            check(t == 1 /*CONNECT*/ || t == 3 /*PUBLISH*/ || t == 4 /*PUBACK*/ || t == 8 /*SUBSCRIBE*/
                || t == 10 /*UNSUBSCRIBE*/ || t == 12 /*PINGREQ*/ || t == 14 /*DISCONNECT*/);
            const auto body = rest.subspan(h.header_length, h.remaining_length);
            if (t == 3)
                check(in_->v5 ? codec::v5::decode_publish(h.flags, body).has_value() : codec::decode_publish(h.flags, body).has_value());
            if (t == 1)
                check(body.size() > 6 && body[6] == (in_->v5 ? 5 : 4)); // protocol level
            in_->parsed += h.total_length();
        }
    }

    boost::asio::io_context& io_;
    Input* in_;
    std::uint64_t epoch_ = 0;
    bool open_ = false;
};

using FuzzClient = Client<FuzzTransport>;

} // namespace

extern "C" int LLVMFuzzerTestOneInput(const std::uint8_t* data, std::size_t size) {
    Input in { { data, size } };
    in.v5 = size > 0 && (data[0] & 0x80u) != 0;
    boost::asio::io_context io;

    ClientOptions o;
    o.protocol = in.v5 ? Protocol::V5 : Protocol::V311;
    o.client_id = "fuzz";
    o.outbound_slots = 8;
    o.outbound_slot_size = 128;
    o.receive_buffer_size = 96; // small, so oversize skipping is exercised
    o.max_subscriptions = 4;
    o.max_filter_length = 32;
    o.max_pending_acks = 3; // small, so read pausing is exercised
    o.reconnect_delay_min = std::chrono::milliseconds { 0 };
    o.reconnect_delay_max = std::chrono::milliseconds { 0 };
    if (in.v5) { // topic aliases both ways, small so replacement and misuse are reached
        o.topic_aliases_out = 2;
        o.topic_aliases_in = 2;
        o.topic_alias_length = 8;
        o.receive_maximum = 4;
    }

    std::uint64_t sink = 0;
    ClientCallbacks cb;
    cb.on_message = [&](const Message& m) {
        // Touch every byte so the sanitizers see any out-of-bounds view.
        for (char c : m.topic)
            sink += static_cast<unsigned char>(c);
        for (auto b : m.payload)
            sink += b;
        for (const auto& p : m.properties)
            sink += p.integer + p.text.size() + p.value.size() + p.data.size();
        sink += m.content_type().value_or("").size() + m.message_expiry().value_or(0);
        check(topic::valid_name(m.topic) || m.topic.empty());
    };
    cb.on_suback = [&](std::uint64_t tag, std::string_view f, bool) { sink += tag + f.size(); };
    cb.on_subscribe_result = [&](std::uint64_t, std::string_view f, std::uint8_t rc) {
        for (char ch : f)
            sink += static_cast<unsigned char>(ch);
        sink += rc;
    };
    cb.on_unsubscribe_result = [&](std::string_view f, std::uint8_t rc) { sink += f.size() + rc; };
    cb.on_publish_refused = [&](std::string_view t, std::uint8_t rc) {
        for (char ch : t)
            sink += static_cast<unsigned char>(ch);
        sink += rc;
    };

    auto c = FuzzClient::create(io, o, cb, &in);
    c->subscribe("a/+/c", 1, 1);
    c->subscribe("#", 0, 2);
    c->publish("a/b/c", "one", 1);
    c->publish("x", "two", 0);
    c->publish("a/b/c", "three", 1);
    if (in.v5) {
        const codec::v5::UserProperty ups[] { { "k", "v" } };
        PublishOptions po;
        po.message_expiry = 60;
        po.content_type = "ct";
        po.user_properties = ups;
        c->publish("a/b/c", "four", 1, false, po);
        c->publish("x", "five", 0, false, po);
    }
    c->start();

    // Run until the input is used up, then stop. Bounded so a client that
    // stops reading (waiting on a timer) cannot stall the fuzzer.
    for (int i = 0; i < 100'000 && !in.exhausted; ++i)
        if (io.poll_one() == 0)
            break;
    c->stop();
    io.restart();
    io.poll();
    (void)sink;
    return 0;
}
