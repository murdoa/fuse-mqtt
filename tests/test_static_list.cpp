#include <fuse-mqtt/client/static_list.hpp>

#include <catch2/catch_test_macros.hpp>

#include <fmt/format.h>

TEST_CASE("StaticList init", "StaticList") {

    StaticList<int> list(5);

    SECTION("Size, Capacity and Empty") {
        REQUIRE(list.size() == 0);
        REQUIRE(list.capacity() == 5);
        REQUIRE(list.empty());

        list.push_back(1);

        REQUIRE(!list.empty());
    }

    auto find_in_list = [](auto& lst, auto val) {
        return std::find(std::begin(lst), std::end(lst), val) != std::end(lst);
    };


    SECTION("Push front") {
        for (int i = 1 ; i <= 5; i += 1) {
            list.push_front(i);
        }

        REQUIRE(list.size() == 5);
        int output[] = { 5, 4, 3, 2, 1 };

        auto n = 0u;
        for (auto& val: list) {
            REQUIRE(val == output[n]);
            n++;
        }
        REQUIRE(n == list.size());
    }

    SECTION("Push front (overwrite)") {
        for (int i = 1 ; i <= 6; i += 1) {
            list.push_front(i);
        }

        REQUIRE(list.size() == 5);
        int output[] = { 6, 4, 3, 2, 1 };

        auto n = 0u;
        for (auto& val: list) {
            REQUIRE(val == output[n]);
            n++;
        }
        REQUIRE(n == list.size());
    }

    SECTION("Push front callable with overwrite") {
        auto generator = [i=1] (auto& j) mutable { j = i++; };
        list.push_front(generator);
        list.push_front(generator);
        list.push_front(generator);
        list.push_front(generator);
        list.push_front(generator);

        REQUIRE(list.size() == 5);
        int output[] = { 5, 4, 3, 2, 1 };

        auto n = 0u;
        for (auto& val: list) {
            REQUIRE(val == output[n]);
            n++;
        }
        REQUIRE(n == list.size());

        list.push_front(generator);


        int output1[] = { 6, 4, 3, 2, 1 };
        n = 0u;
        for (auto& val: list) {
            REQUIRE(val == output1[n]);
            n++;
        }
        REQUIRE(n == list.size());
    }
    
    SECTION("Push front rotate callable with overwrite") {
        auto generator = [i=1] (auto& j) mutable { j = i++; };
        list.push_front_rotate(generator);
        list.push_front_rotate(generator);
        list.push_front_rotate(generator);
        list.push_front_rotate(generator);
        list.push_front_rotate(generator);

        REQUIRE(list.size() == 5);
        int output[] = { 5, 4, 3, 2, 1 };

        auto n = 0u;
        for (auto& val: list) {
            REQUIRE(val == output[n]);
            n++;
        }
        REQUIRE(n == list.size());

        list.push_front_rotate(generator);

        int output1[] = { 6, 5, 4, 3, 2 };
        n = 0u;
        for (auto& val: list) {
            REQUIRE(val == output1[n]);
            n++;
        }
        REQUIRE(n == list.size());
    }

    SECTION("Push back") {
        for (int i = 1 ; i <= 5; i += 1) {
            list.push_back(i);
        }

        REQUIRE(list.size() == 5);

        int output[] = { 1, 2, 3, 4, 5 };

        auto n = 0u;
        for (auto& val: list) {
            REQUIRE(val == output[n]);
            n++;
        }
        REQUIRE(n == list.size());
    }

    SECTION("Push back (overwrite)") {
        for (int i = 1 ; i <= 6; i += 1) {
            list.push_back(i);
        }

        REQUIRE(list.size() == 5);

        int output[] = { 1, 2, 3, 4, 6 };
        auto n = 0u;
        for (auto& val: list) {
            REQUIRE(val == output[n]);
            n++;
        }
        REQUIRE(n == list.size());
    }

    SECTION("Push back callable with overwrite") {
        auto generator = [i=1] (auto& j) mutable { j = i++; };
        list.push_back(generator);
        list.push_back(generator);
        list.push_back(generator);
        list.push_back(generator);
        list.push_back(generator);

        REQUIRE(list.size() == 5);
        int output[] = { 1, 2, 3, 4, 5 };

        auto n = 0u;
        for (auto& val: list) {
            REQUIRE(val == output[n]);
            n++;
        }
        REQUIRE(n == list.size());

        list.push_back(generator);


        int output1[] = { 1, 2, 3, 4, 6 };
        n = 0u;
        for (auto& val: list) {
            REQUIRE(val == output1[n]);
            n++;
        }
        REQUIRE(n == list.size());
    }

    SECTION("Push back rotate callable with overwrite") {
        auto generator = [i=1] (auto& j) mutable { j = i++; };
        list.push_back_rotate(generator);
        list.push_back_rotate(generator);
        list.push_back_rotate(generator);
        list.push_back_rotate(generator);
        list.push_back_rotate(generator);

        REQUIRE(list.size() == 5);
        int output[] = { 1, 2, 3, 4, 5 };

        auto n = 0u;
        for (auto& val: list) {
            REQUIRE(val == output[n]);
            n++;
        }
        REQUIRE(n == list.size());

        list.push_back_rotate(generator);

        int output1[] = { 2, 3, 4, 5, 6 };
        n = 0u;
        for (auto& val: list) {
            REQUIRE(val == output1[n]);
            n++;
        }
        REQUIRE(n == list.size());
    }

    // Next tests require list to contain items
    for (int i = 1 ; i <= 5; i += 1) {
        list.push_back(i);
    }

    SECTION("Remove") {
        REQUIRE(list.size() == 5);

        SECTION("Remove Front") {
            REQUIRE(find_in_list(list, 1));

            list.remove(list.begin());
            REQUIRE(list.size() == 4);

            REQUIRE(!find_in_list(list, 1));
        }

        SECTION("Remove Middle") {
            REQUIRE(find_in_list(list, 3));

            list.remove(++(++list.begin()));
            REQUIRE(list.size() == 4);

            REQUIRE(!find_in_list(list, 3));
        }

        SECTION("Remove Back") {
            REQUIRE(find_in_list(list, 5));

            list.remove(--list.end());
            REQUIRE(list.size() == 4);

            REQUIRE(!find_in_list(list, 5));
        }

        SECTION("Remove if") {
            REQUIRE(find_in_list(list, 1));
            REQUIRE(find_in_list(list, 2));
            REQUIRE(find_in_list(list, 3));
            REQUIRE(find_in_list(list, 4));
            REQUIRE(find_in_list(list, 5));

            auto removed = list.remove_if([](auto& val) {  return val >= 3; });
            REQUIRE(list.size() == 2);
            REQUIRE(removed == 3);

            REQUIRE(find_in_list(list, 1));
            REQUIRE(find_in_list(list, 2));
            REQUIRE(!find_in_list(list, 3));
            REQUIRE(!find_in_list(list, 4));
            REQUIRE(!find_in_list(list, 5));

            removed = list.remove_if([](auto& val) {  return val > 0; });
            REQUIRE(list.size() == 0);
            REQUIRE(removed == 2);
        }
    }
}