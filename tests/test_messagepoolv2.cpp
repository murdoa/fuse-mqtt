#include <fuse-mqtt/client/messagepoolv2.hpp>

#include <catch2/catch_test_macros.hpp>

#include <fmt/format.h>

TEST_CASE("MsgPoolv2 Add msg", "MessagePoolv2") {

    fusemqtt::MessagePoolv2 pool(1024, 5);

    // Check pool created and empty
    REQUIRE(pool.empty());
    REQUIRE(pool.capacity() == 5);
    REQUIRE(pool.size() == 0);

    // Gen accending ids
    auto gen_acc_id = [i=1](auto& msg) mutable {
        msg.packet_id = static_cast<uint16_t>(i++);
    };

    pool.add_msg(gen_acc_id);
    pool.add_msg(gen_acc_id);
    pool.add_msg(gen_acc_id);
    pool.add_msg(gen_acc_id);
    pool.add_msg(gen_acc_id);
    pool.add_msg(gen_acc_id);

    REQUIRE(!pool.empty());
    REQUIRE(pool.capacity() == 5);
    REQUIRE(pool.size() == 5);

    auto it_cnt = 0;
    pool.for_each([i=2,&it_cnt](auto& msg) mutable {
        REQUIRE(msg.packet_id == i++);
        it_cnt++;
    });
    REQUIRE(it_cnt == 5);

    SECTION("find") {
        // Don't find 1
        int visited = 0;
        bool found_1 = pool.find(1, [&visited](auto&) {
            visited++;
        });

        REQUIRE(!found_1);
        REQUIRE(visited == 0);

        // Do find 5
        visited = 0;
        bool found_5 = pool.find(5, [&visited](auto&) {
            visited++;
        });

        REQUIRE(found_5);
        REQUIRE(visited == 1);
    }

    SECTION("remove") {
        // 1 not in list
        auto prior_size = pool.size();
        auto removed = pool.remove(1);
        REQUIRE(prior_size == pool.size());
        REQUIRE(removed == 0);

        // 5 in list
        prior_size = pool.size();
        removed = pool.remove(5);
        REQUIRE(prior_size - 1 == pool.size());
        REQUIRE(removed == 1);
    }


    
}