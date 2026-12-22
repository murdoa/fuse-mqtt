#include <fuse-mqtt/client/msg_queue.hpp>
#include <catch2/catch_test_macros.hpp>

using namespace fusemqtt;

TEST_CASE("Test push_back", "Msg Queue") {
    constexpr std::size_t sz = 256;
    uint8_t payload[sz];
    std::span<const unsigned char> span { payload, sz};

    MsgQueue<PUBLISH_QOS_2> msg_queue;

    msg_queue.push_back(PUBLISH_QOS_2{"topic", Payload::CreateNonOwning(span), 0});

    REQUIRE(msg_queue.size() == 1);
    REQUIRE(msg_queue.list.front().packet.topicName == "topic");
    REQUIRE(msg_queue.list.front().packet.packetIdentifier == 0);
    REQUIRE(msg_queue.list.front().packet.QoS == 2);
    REQUIRE(msg_queue.list.front().packet.payload.span.data() == span.data());
}

TEST_CASE("Test get_unsent", "Msg Queue") {
    constexpr std::size_t sz = 256;
    constexpr std::size_t N = 2;
    uint8_t payload[N*sz];
    std::span<const unsigned char> span1 { payload, sz};
    std::span<const unsigned char> span2 { payload + sz, sz};

    MsgQueue<PUBLISH_QOS_2> msg_queue;
    
    msg_queue.push_back(PUBLISH_QOS_2{"topic", Payload::CreateNonOwning(span1), 0});
    msg_queue.push_back(PUBLISH_QOS_2{"topic", Payload::CreateNonOwning(span2), 1});

    REQUIRE(msg_queue.size() == 2);
    REQUIRE(msg_queue.get_unsent()->packet.packetIdentifier == 0);
    msg_queue.get_unsent()->sent_cnt += 1;

    REQUIRE(msg_queue.get_unsent()->packet.packetIdentifier == 1);
}

TEST_CASE("Test wink out", "Msg Queue") {
    constexpr std::size_t N = 5;
    constexpr std::size_t sz = 256;
    uint8_t payload[N*sz];

    std::array<std::span<const unsigned char>, N> buffers;

    for (unsigned int i = 0; i < N; i += 1) {
        buffers[i] = std::span<const unsigned char>{ payload + (i*sz), sz};
    }

    MsgQueue<PUBLISH_QOS_2> msg_queue;

    // Fill Queue
    for (unsigned int i = 0; i < N; i += 1) {
        msg_queue.push_back(PUBLISH_QOS_2{"topic", Payload::CreateNonOwning(buffers[i%N]), static_cast<uint16_t>(i)});
        REQUIRE(msg_queue.size() == i+1);
    }

    // Add to filled queue
    for (unsigned int i = N; i < 2*N; i += 1) {
        msg_queue.push_back(PUBLISH_QOS_2{"topic", Payload::CreateNonOwning(buffers[i%N]), static_cast<uint16_t>(i)});
        REQUIRE(msg_queue.size() == N);
    }
}

TEST_CASE("Get by packet id", "Msg Queue") {
    constexpr std::size_t N = 5;
    constexpr std::size_t sz = 256;
    uint8_t payload[N*sz];

    std::array<std::span<const unsigned char>, N> buffers;

    for (unsigned int i = 0; i < N; i += 1) {
        buffers[i] = std::span<const unsigned char>{ payload + (i*sz), sz};
    }

    MsgQueue<PUBLISH_QOS_2> msg_queue;
    // Fill Queue
    for (unsigned int i = 0; i < N; i += 1) {
        msg_queue.push_back(PUBLISH_QOS_2{"topic", Payload::CreateNonOwning(buffers[i%N]), static_cast<uint16_t>(i)});
        REQUIRE(msg_queue.size() == i+1);
    }

    for (unsigned int i = 0; i < N; i += 1) {
        REQUIRE(msg_queue.get_by_packet_id(static_cast<uint16_t>(i))->packet.payload.span.data() == buffers[i].data());
    }
}