#include <catch2/catch_test_macros.hpp>

#include "owned.hpp"

using namespace fusemqtt;
using test::SubscriptionTable;
using S = SubscriptionTable::State;

namespace {
std::uint16_t send_next(SubscriptionTable& t, PacketIds& ids, SubscriptionTable::Index& i) {
    i = t.next_to_send();
    REQUIRE(i != SubscriptionTable::npos);
    const auto id = ids.acquire();
    t.mark_sent(i, id);
    return id;
}
}

TEST_CASE("subscribe, suback and match", "[subs]") {
    SubscriptionTable t { 4, 32 };
    PacketIds ids;
    REQUIRE(t.subscribe("a/+", 1, 42) == SubscriptionTable::Result::Ok);
    SubscriptionTable::Index i {};
    const auto id = send_next(t, ids, i);
    REQUIRE(t.entry(i).state == S::Subscribing);
    REQUIRE(t.suback(id, true, ids) == i);
    REQUIRE(t.entry(i).state == S::Active);
    REQUIRE_FALSE(ids.in_use(id));
    std::uint64_t tag = 0;
    REQUIRE(t.match("a/b", tag));
    REQUIRE(tag == 42);
    REQUIRE_FALSE(t.match("b/a", tag));
}

TEST_CASE("validation and capacity", "[subs]") {
    SubscriptionTable t { 1, 4 };
    REQUIRE(t.subscribe("a/#/b", 0, 0) == SubscriptionTable::Result::InvalidFilter);
    REQUIRE(t.subscribe("a", 2, 0) == SubscriptionTable::Result::InvalidFilter);
    REQUIRE(t.subscribe("abcde", 0, 0) == SubscriptionTable::Result::TooLong);
    REQUIRE(t.subscribe("a", 0, 0) == SubscriptionTable::Result::Ok);
    REQUIRE(t.subscribe("b", 0, 0) == SubscriptionTable::Result::Full);
    REQUIRE(t.subscribe("a", 1, 7) == SubscriptionTable::Result::Ok); // update in place
    REQUIRE(t.unsubscribe("zz") == SubscriptionTable::Result::NotFound);
}

TEST_CASE("refused subscriptions are freed", "[subs]") {
    SubscriptionTable t { 2, 16 };
    PacketIds ids;
    t.subscribe("x", 1, 0);
    SubscriptionTable::Index i {};
    const auto id = send_next(t, ids, i);
    t.suback(id, false, ids);
    REQUIRE(t.entry(i).state == S::Free);
}

TEST_CASE("unsubscribe", "[subs]") {
    SubscriptionTable t { 2, 16 };
    PacketIds ids;
    SubscriptionTable::Index i {};
    SECTION("before it was sent: just removed") {
        t.subscribe("x", 0, 0);
        t.unsubscribe("x");
        REQUIRE(t.next_to_send() == SubscriptionTable::npos);
    }
    SECTION("active: sends UNSUBSCRIBE") {
        t.subscribe("x", 0, 0);
        t.suback(send_next(t, ids, i), true, ids);
        t.unsubscribe("x");
        const auto id = send_next(t, ids, i);
        REQUIRE(t.entry(i).state == S::Unsubscribing);
        std::uint64_t tag;
        REQUIRE_FALSE(t.match("x", tag));
        REQUIRE(t.unsuback(id, ids) == i);
        REQUIRE(t.entry(i).state == S::Free);
    }
    SECTION("while the SUBSCRIBE is outstanding: unsubscribes after the SUBACK") {
        t.subscribe("x", 0, 0);
        const auto id = send_next(t, ids, i);
        t.unsubscribe("x");
        REQUIRE(t.entry(i).state == S::Subscribing);
        t.suback(id, true, ids);
        REQUIRE(t.entry(i).state == S::WantUnsubscribe);
    }
    SECTION("resubscribe while UNSUBSCRIBE is outstanding") {
        t.subscribe("x", 0, 0);
        t.suback(send_next(t, ids, i), true, ids);
        t.unsubscribe("x");
        const auto id = send_next(t, ids, i);
        t.subscribe("x", 1, 9);
        REQUIRE(t.entry(i).state == S::Unsubscribing);
        t.unsuback(id, ids);
        REQUIRE(t.entry(i).state == S::WantSubscribe);
        REQUIRE(t.entry(i).qos == 1);
    }
}

TEST_CASE("reconnect restores subscriptions when the session was lost", "[subs]") {
    SubscriptionTable t { 4, 16 };
    PacketIds ids;
    SubscriptionTable::Index i {};
    t.subscribe("a", 0, 0);
    t.suback(send_next(t, ids, i), true, ids);
    t.subscribe("b", 0, 0);
    send_next(t, ids, i); // outstanding
    REQUIRE(ids.in_use_count() == 1);

    t.connection_lost(ids);
    REQUIRE(ids.in_use_count() == 0);
    REQUIRE(t.count(S::WantSubscribe) == 1);

    SECTION("session kept") {
        t.connected(true);
        REQUIRE(t.count(S::Active) == 1);
        REQUIRE(t.count(S::WantSubscribe) == 1);
    }
    SECTION("session lost") {
        t.connected(false);
        REQUIRE(t.count(S::Active) == 0);
        REQUIRE(t.count(S::WantSubscribe) == 2);
    }
}
