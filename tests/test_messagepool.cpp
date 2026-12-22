#include <fuse-mqtt/client/messagepool.hpp>

#include <catch2/catch_test_macros.hpp>

#include <fmt/format.h>

TEST_CASE("Add msg", "MessagePool") {

    fusemqtt::MessagePool pool{1024, 5};

    REQUIRE(pool.msg_size == 1024);
    REQUIRE(pool.N == 5);
    REQUIRE(pool.unallocated_slots == 5);

    SECTION("Verify list empty") {
        unsigned int cnt = 0;
        for(auto& msg: pool) {
            cnt++;
        }
        REQUIRE (cnt == 0);
    }

    auto buffer1 = pool.get_new_buffer(1);
    auto buffer2 = pool.get_new_buffer(2);
    auto buffer3 = pool.get_new_buffer(3);

    REQUIRE(pool.unallocated_slots == 2);

    SECTION("Verify list contains added msgs: half full") {
        unsigned int cnt = 0;
        for(auto& msg: pool) {
            cnt++;
        }
        REQUIRE (cnt == 3);
    }

    auto buffer4 = pool.get_new_buffer(4);
    auto buffer5 = pool.get_new_buffer(5);
    REQUIRE(pool.unallocated_slots == 0);

    SECTION("Verify buffers valid") {
        unsigned int cnt = 0;
        for(auto& msg: pool) {
            REQUIRE(msg.buffer.get() == pool.pool.get() + (cnt++ * pool.msg_size));
        }
    }

    SECTION("Verify list contains added msgs: full") {
        unsigned int cnt = 0;
        for(auto& msg: pool) {
            cnt++;
        }
        REQUIRE (cnt == 5);
    }

    SECTION("Verify remove tail") {
        pool.remove(5);
        REQUIRE(pool.unallocated_slots == 1);
        unsigned int cnt = 0;
        for(auto& msg: pool) {
            cnt++;
        }
        REQUIRE (cnt == 4);
    }

    SECTION("Verify remove head") {
        pool.remove(1);
        REQUIRE(pool.unallocated_slots == 1);
        unsigned int cnt = 0;
        for(auto& msg: pool) {
            cnt++;
        }
        REQUIRE (cnt == 4);
    }

    SECTION("Verify remove middle") {
        pool.remove(3);
        REQUIRE(pool.unallocated_slots == 1);
        unsigned int cnt = 0;
        for(auto& msg: pool) {
            cnt++;
        }
        REQUIRE (cnt == 4);
    }

    SECTION("Verify remove and add head") {
        pool.remove(1);
        pool.get_new_buffer(6);

        REQUIRE(pool.unallocated_slots == 0);
        unsigned int cnt = 0;
        for(auto& msg: pool) {
            cnt++;
        }
        REQUIRE (cnt == 5);
    }

    SECTION("Verify remove and add tail") {
        pool.remove(5);
        pool.get_new_buffer(6);

        REQUIRE(pool.unallocated_slots == 0);
        unsigned int cnt = 0;
        for(auto& msg: pool) {
            cnt++;
        }
        REQUIRE (cnt == 5);
    }
    
    SECTION("Verify add overwrite") {
        pool.get_new_buffer(6);

        REQUIRE(pool.unallocated_slots == 0);
        unsigned int cnt = 0;
        bool found_new = false;
        for(auto& msg: pool) {
            cnt++;
            REQUIRE(msg.packet_id != 1);
            if (msg.packet_id == 6)
                found_new = true;
        }
        REQUIRE (found_new);
        REQUIRE (cnt == 5);
    }

    SECTION("Verify add lookup_by_id valid") {
        auto msg = pool.lookup_by_id(1);
        REQUIRE(msg->packet_id == 1);
        auto msg3 = pool.lookup_by_id(3);
        REQUIRE(msg3->packet_id == 3);
        auto msg5 = pool.lookup_by_id(5);
        REQUIRE(msg5->packet_id == 5);
    }

    SECTION("Verify add lookup_by_id invalid") {
        auto msg = pool.lookup_by_id(6);
        REQUIRE(msg == nullptr);
    }


}