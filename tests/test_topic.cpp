#include <catch2/catch_test_macros.hpp>

#include <fuse-mqtt/core/topic.hpp>

using namespace fusemqtt;

TEST_CASE("topic names", "[topic]") {
    REQUIRE(topic::valid_name("a"));
    REQUIRE(topic::valid_name("/"));
    REQUIRE(topic::valid_name("a/b/c"));
    REQUIRE(topic::valid_name("$SYS/x"));
    REQUIRE_FALSE(topic::valid_name(""));
    REQUIRE_FALSE(topic::valid_name("a/+"));
    REQUIRE_FALSE(topic::valid_name("a/#"));
    REQUIRE_FALSE(topic::valid_name(std::string_view("a\0b", 3)));
}

TEST_CASE("topic filters", "[topic]") {
    for (auto f : { "#", "+", "a/#", "a/+/b", "+/+", "/+", "a/b/c", "+/#", "/" })
        REQUIRE(topic::valid_filter(f));
    for (auto f : { "", "a#", "a/#/b", "a+", "a/b+", "#/a", "a/+b", "##" })
        REQUIRE_FALSE(topic::valid_filter(f));
}

TEST_CASE("topic matching (MQTT 3.1.1 section 4.7)", "[topic]") {
    struct Case { const char* filter; const char* topic; bool match; };
    const Case cases[] = {
        { "sport/tennis/player1/#", "sport/tennis/player1", true },
        { "sport/tennis/player1/#", "sport/tennis/player1/ranking", true },
        { "sport/tennis/player1/#", "sport/tennis/player1/score/wimbledon", true },
        { "sport/#", "sport", true },
        { "#", "anything/at/all", true },
        { "sport/tennis/+", "sport/tennis/player1", true },
        { "sport/tennis/+", "sport/tennis/player1/ranking", false },
        { "sport/+", "sport", false },
        { "sport/+", "sport/", true },
        { "+/+", "/finance", true },
        { "/+", "/finance", true },
        { "+", "/finance", false },
        { "a/b", "a/b", true },
        { "a/b", "a/c", false },
        { "a/b", "a/b/c", false },
        { "a/b/c", "a/b", false },
        { "#", "$SYS/broker", false },
        { "+/monitor/Clients", "$SYS/monitor/Clients", false },
        { "$SYS/#", "$SYS/monitor/Clients", true },
        { "$SYS/monitor/+", "$SYS/monitor/Clients", true },
    };
    for (const auto& c : cases) {
        INFO(c.filter << " vs " << c.topic);
        REQUIRE(topic::matches(c.filter, c.topic) == c.match);
    }
}
