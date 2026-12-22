#include <catch2/catch_test_macros.hpp>
/*#include <fuse-mqtt/mqtt-client.hpp>
#include <fuse-mqtt/packets/fusion-packets.hpp>

#include <functional>
#include <fuse-mqtt/socket-base.hpp>

#include <fmt/format.h>

using namespace fusemqtt;

template <typename ConnectFunc>
class FakeSocket : public SocketWrapperBase {
public:
    ConnectFunc connect_func;

    std::mutex mutex;

    unsigned int calls_create = 0;
    unsigned int calls_connect = 0;
    unsigned int calls_close = 0;

    std::size_t total_bytes_written = 0u;
    std::size_t total_bytes_read = 0u;

    std::vector<uint8_t> write_buffer;
    std::span<uint8_t> span_written;

    std::vector<uint8_t> read_buffer;
    std::span<uint8_t> span_read;

    std::atomic<bool> data_written { false };
    std::atomic<bool> allow_read { false };

    boost::asio::deadline_timer timer_read;
    boost::asio::deadline_timer timer_write;

    FakeSocket(boost::asio::io_context& io_context_, ConnectFunc connect_func_)
        : SocketWrapperBase { io_context_ }
        , connect_func { connect_func_ }
        , write_buffer(static_cast<std::size_t>(8192))
        , read_buffer(static_cast<std::size_t>(8192))
        , timer_read { io_context_ }
        , timer_write { io_context_ } {
    }

    FakeSocket(const FakeSocket& other)
        : SocketWrapperBase { other.get_io_service() }
        , connect_func { other.connect_func }
        , write_buffer(static_cast<std::size_t>(8192))
        , read_buffer(static_cast<std::size_t>(8192))
        , timer_read { other.get_io_service() }
        , timer_write { other.get_io_service() } {
    }

    bool create() {
        calls_create += 1;
        return true;
    }

    template <typename Callable>
    void connect(const std::string host, const std::string port, Callable callback) {
        calls_connect += 1;
        connect_func(host, port, callback);
    }

    void close() {
        calls_close += 1;
    }

    template <MQTTPacket T>
    void AddToReadBuffer(const T&& packet) {
        std::lock_guard<std::mutex> lock(mutex);
        std::span<uint8_t> span { read_buffer.data(), read_buffer.size() };
        std::size_t bytes_written = fusemqtt::serialize::write_packet(packet, span);
        span_read = std::span<uint8_t> { read_buffer.data(), bytes_written };
    }

    template <typename MutableBufferSequence>
    std::size_t copy_to_client(const MutableBufferSequence& buffers) {
        std::lock_guard<std::mutex> lock(mutex);
        const auto nBytes = std::min(span_read.size(), buffers.size());
        total_bytes_read += nBytes;
        // COPY TO CLIENT BUFFER
        std::memcpy(buffers.data(), span_read.data(), nBytes);
        span_read = span_read.last(span_read.size() - nBytes);
        return nBytes;
    }

    template <typename MutableBufferSequence, typename ReadHandler>
    void async_read_some(const MutableBufferSequence& buffers, ReadHandler&& handler) {
        if (allow_read.load()) {
            spdlog::debug("READ FUNC BODY");
            allow_read.store(false);
            boost::system::error_code err;
            const auto nBytes = copy_to_client(buffers);
            handler(err, nBytes);
        } else {

            spdlog::debug("TIMER READ POST");
            this->get_io_service().post([=, this, &handler]() {
                spdlog::debug("TIMER READ SETUP");
                timer_read.expires_from_now(boost::posix_time::millisec(50));
                timer_read.async_wait([=, this, &handler](const boost::system::error_code& err_) {
                    spdlog::debug("TIMER READ EXP 1");
                    if (!err_)
                        this->async_read_some(buffers, handler);
                });
            });
        }
    }

    template <typename ConstBufferSequence>
    void copy_to_socket(const ConstBufferSequence& buffers) {
        total_bytes_written += buffers.size();
        std::memcpy(write_buffer.data(), buffers.data(), buffers.size());
        span_written = std::span<uint8_t> { write_buffer.data(), buffers.size() };
    }

    template <typename ConstBufferSequence, typename WriteHandler>
    void async_write_some(const ConstBufferSequence& buffers, WriteHandler&& handler) {
        if (!data_written.load()) {
            spdlog::debug("WRITE FUNC BODY");

            copy_to_socket(buffers);
            boost::system::error_code err;
            data_written.store(true);
            handler(err, buffers.size());
        } else {
            spdlog::debug("TIMER WRITE SETUP");
            timer_write.expires_from_now(boost::posix_time::millisec(50));
            timer_write.async_wait([&, this](const boost::system::error_code& err_) {
                spdlog::debug("TIMER WRITE EXP");
                if (!err_)
                    this->async_write_some(buffers, handler);
            });
        }
    }

    void allow_one_read() {
        allow_read.store(true);
        while (allow_read.load()) {
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
    }

    void allow_n_read(unsigned int n) {
        for (unsigned int i = 0; i < n; i += 1) {
            allow_read.store(true);
            while (allow_read.load()) {
                std::this_thread::sleep_for(std::chrono::milliseconds(10));
            }
        }
    }

    void wait_for_write() {
        while (!data_written.load()) {
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
    }
};

void compare_range(std::span<const unsigned char> ref, std::span<const unsigned char> out) {
    REQUIRE(ref.size() == out.size());
    for (unsigned int i = 0; i < ref.size(); i += 1) {
        REQUIRE(ref[i] == out[i]);
    }
}

// REAL BAD TEST USES THREADS INSTEAD OF MANUAL IO_CONTEXT POLL
TEST_CASE("Test Connect", "MQTT Client") {
    const std::string host = "localhost";
    const std::string port = "1883";
    const std::string clientID = "ClientID";
    const bool cleanSession = true;
    const uint16_t keepAlive = 20;
    const std::string username = "username";
    const std::string password = "password";

    spdlog::set_level(spdlog::level::debug);

    std::atomic<bool> open_callback_fired { false };

    auto open_callback = [&](const std::string host_, const std::string port_, auto callback) {
        open_callback_fired.store(true);
        REQUIRE(host == host_);
        REQUIRE(port == port_);
        callback({}, SocketConnectStage::Finished);
    };

    // IO_CONTEXT, WORK GUARD, THREAD
    boost::asio::io_context io_context;
    boost::asio::executor_work_guard<boost::asio::io_context::executor_type> work_guard(io_context.get_executor());
    auto thread = std::thread { [&]() { io_context.run(); } };

    // CREATE CLIENT
    auto client = fusemqtt::CreateClient(io_context, FakeSocket { io_context, open_callback }, host, port, clientID, cleanSession, keepAlive, {}, username, password);
    auto& socket = client->get_socket();

    client->start_connect();

    // VERIFY CONNECT PACKET
    socket.wait_for_write();
    const uint8_t connect_output[] = { 0x10, 0x28, 0x00, 0x04, 0x4D, 0x51, 0x54, 0x54, 0x04, 0xC2, 0x00, 0x14, 0x00, 0x08, 0x43, 0x6C, 0x69, 0x65, 0x6E, 0x74, 0x49, 0x44, 0x00, 0x08, 0x75, 0x73, 0x65, 0x72, 0x6E, 0x61, 0x6D, 0x65, 0x00, 0x08, 0x70, 0x61, 0x73, 0x73, 0x77, 0x6F, 0x72, 0x64 };
    compare_range(socket.span_written, connect_output);
    socket.data_written.store(false);

    socket.AddToReadBuffer(fusemqtt::CONNACK { 0, fusemqtt::CONNACK_ReturnCode::Accepted });

    // CONNACK HDR, CONNACK PAYLOAD, LAST FAIL
    socket.allow_n_read(2);

    REQUIRE(open_callback_fired.load());

    SECTION("JUST CONNECT") {
        socket.allow_one_read();
        socket.mutex.lock();
        REQUIRE(socket.total_bytes_written == 42);
        REQUIRE(socket.total_bytes_read == 4);
        socket.mutex.unlock();
        work_guard.reset();
        thread.join();
    }

    SECTION("Send QoS0") {

        client->send_message("topic", "message", QoS_t::QoS0);

        socket.allow_one_read();
        socket.wait_for_write();

        work_guard.reset();
        thread.join();
    }
}
*/