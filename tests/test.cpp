#include <catch2/catch_test_macros.hpp>
#include <spdlog/spdlog.h>

TEST_CASE("Test", "Test") {

	spdlog::info("Build with eigen: {}", false);
}

