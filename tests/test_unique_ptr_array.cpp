#include <fuse-mqtt/client/unique_ptr_array.hpp>

#include <catch2/catch_test_macros.hpp>

TEST_CASE("UniquePtrTests", "UniquePtrArray") {

    const std::size_t N = 5;
    UniquePtrArray<unsigned int> array(N);

    SECTION("Test initilzation") {
        REQUIRE(array.size() == N);
        REQUIRE(array.data() != nullptr);
    }

    SECTION("Test fill and iterators") {
        array.fill(3);

        for (auto val: array) {
            REQUIRE(val == 3);
        }

        REQUIRE( std::end(array) - std::begin(array) == N);
    }

    SECTION("Test access") {
        for (unsigned int i = 0; i < N; i += 1) {
            array[i] = i;
        }

        for (unsigned int i = 0; i < N; i += 1) {
            REQUIRE(array[i] == i);
            REQUIRE(array.at(i) == i);
        }
    }

    SECTION("Test reverse iterator") {
        array.fill(15);

        REQUIRE( std::rbegin(array) - std::rend(array) == -static_cast<int>(N));
        std::generate(std::rbegin(array), std::rend(array), [i=0]() mutable { return i++; });
        
        for (unsigned int i = 0; i < N; i += 1) {
            REQUIRE(array[i] == N-i-1);
        }
    }

    SECTION("Test front back") {
        array[0] = 9;
        array[4] = 11;

        REQUIRE(array.front() == 9);
        REQUIRE(array.back() == 11);
    }

    SECTION("Test empty") {
        UniquePtrArray<unsigned int> arr_empty(0);
        REQUIRE(arr_empty.empty());
        REQUIRE(!array.empty());
    }

}