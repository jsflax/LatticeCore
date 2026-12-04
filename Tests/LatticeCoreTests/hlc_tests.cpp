#include <gtest/gtest.h>
#include "lattice/hlc.hpp"

#include <algorithm>
#include <atomic>
#include <set>
#include <string>
#include <vector>

namespace {

using namespace lattice;

TEST(HLCTests, PackUnpackRoundTripAndSignedCompatibility) {
    const uint64_t ms = 1735689600123ULL;  // 2025-01-01T00:00:00.123Z
    const uint16_t logical = 42;
    const hlc_t raw = pack_hlc(ms, logical);

    EXPECT_EQ(hlc_physical_ms(raw), ms);
    EXPECT_EQ(hlc_logical(raw), logical);
    // Bit 63 must be 0 so signed int64_t (SQLite INTEGER / PG BIGINT) has identical ordering.
    EXPECT_EQ(raw >> 63, 0ULL);
    EXPECT_GT(static_cast<int64_t>(raw), 0);

    // Ordering matches (physical_ms, logical) lexicographically
    EXPECT_LT(pack_hlc(ms, 41), pack_hlc(ms, 42));
    EXPECT_LT(pack_hlc(ms, 0xFFFF), pack_hlc(ms + 1, 0));

    // Clamps physical_ms > 47-bit max so bit 63 never flips
    const hlc_t huge = pack_hlc(UINT64_MAX, 0xFFFF);
    EXPECT_EQ(huge >> 63, 0ULL);
    EXPECT_EQ(hlc_physical_ms(huge), kHlcMaxPhysicalMs);
    EXPECT_EQ(hlc_logical(huge), 0xFFFF);
}

TEST(HLCTests, TickLocalIsStrictlyMonotonicAcrossBackwardWallJump) {
    int64_t fake_now_ms = 1'700'000'000'000LL;
    hlc_clock clock("peer-alpha", [&]() { return fake_now_ms; });

    auto t1 = clock.tick_local();
    EXPECT_EQ(t1.physical_ms(), 1'700'000'000'000ULL);
    EXPECT_EQ(t1.logical(), 0);
    EXPECT_EQ(t1.actor_hash, hlc_actor_hash("peer-alpha"));

    // Same millisecond increments logical counter
    auto t2 = clock.tick_local();
    EXPECT_EQ(t2.physical_ms(), 1'700'000'000'000ULL);
    EXPECT_EQ(t2.logical(), 1);
    EXPECT_GT(t2, t1);

    // Wall clock jumps BACKWARD by 60 seconds -> stays monotonic!
    fake_now_ms -= 60'000;
    auto t3 = clock.tick_local();
    EXPECT_EQ(t3.physical_ms(), 1'700'000'000'000ULL);
    EXPECT_EQ(t3.logical(), 2);
    EXPECT_GT(t3, t2);

    // Wall clock jumps forward past last_pt -> resets logical to 0
    fake_now_ms = 1'700'000'000'500LL;
    auto t4 = clock.tick_local();
    EXPECT_EQ(t4.physical_ms(), 1'700'000'000'500ULL);
    EXPECT_EQ(t4.logical(), 0);
    EXPECT_GT(t4, t3);
}

TEST(HLCTests, TickLocalLogicalOverflowCarriesIntoPhysicalMs) {
    int64_t fake_now_ms = 1'700'000'000'000LL;
    hlc_clock clock(7u, [&]() { return fake_now_ms; });
    clock.restore_floor(pack_hlc(1'700'000'000'000ULL, 0xFFFE));

    auto t1 = clock.tick_local();
    EXPECT_EQ(t1.physical_ms(), 1'700'000'000'000ULL);
    EXPECT_EQ(t1.logical(), 0xFFFF);

    auto t2 = clock.tick_local();
    EXPECT_EQ(t2.physical_ms(), 1'700'000'000'001ULL);
    EXPECT_EQ(t2.logical(), 0);
    EXPECT_GT(t2, t1);
}

TEST(HLCTests, ObserveRemoteAdvancesAndClampsFutureDriftAt300Seconds) {
    int64_t fake_now_ms = 1'700'000'000'000LL;
    hlc_clock clock(100u, [&]() { return fake_now_ms; });

    auto local1 = clock.tick_local();
    EXPECT_EQ(local1.physical_ms(), 1'700'000'000'000ULL);

    // Remote within +120s drift (allowed, not clamped)
    bool clamped = true;
    const hlc_t remote_ok = pack_hlc(1'700'000'120'000ULL, 5);
    auto obs1 = clock.observe_remote(remote_ok, &clamped);
    EXPECT_FALSE(clamped);
    EXPECT_EQ(obs1.physical_ms(), 1'700'000'120'000ULL);
    EXPECT_EQ(obs1.logical(), 6);
    EXPECT_GT(obs1.raw, remote_ok);

    // Remote at +600s (+10 min) exceeds +300,000 ms drift cap -> CLAMPED to wall + 300,000 ms!
    const hlc_t remote_far_future = pack_hlc(1'700'000'600'000ULL, 99);
    auto obs2 = clock.observe_remote(remote_far_future, &clamped);
    EXPECT_TRUE(clamped);
    EXPECT_EQ(obs2.physical_ms(), static_cast<uint64_t>(fake_now_ms + kHlcMaxFutureDriftMs));
    EXPECT_EQ(obs2.logical(), 1);
    EXPECT_GT(obs2, obs1);

    // Another clamped remote at +1 year stays monotonically advancing at wall + 300,000 ms
    const hlc_t remote_malicious = pack_hlc(1'731'536'000'000ULL, 0);
    auto obs3 = clock.observe_remote(remote_malicious, &clamped);
    EXPECT_TRUE(clamped);
    EXPECT_EQ(obs3.physical_ms(), static_cast<uint64_t>(fake_now_ms + kHlcMaxFutureDriftMs));
    EXPECT_EQ(obs3.logical(), 2);
    EXPECT_GT(obs3, obs2);

    // Corrupted/malicious remote with bit 63 set MUST clamp (never wrap to 0!)
    const hlc_t remote_bit63 = 0x8000000000000001ULL;
    clamped = false;
    auto obs4 = clock.observe_remote(remote_bit63, &clamped);
    EXPECT_TRUE(clamped);
    EXPECT_EQ(obs4.physical_ms(), static_cast<uint64_t>(fake_now_ms + kHlcMaxFutureDriftMs));
    EXPECT_EQ(obs4.logical(), 3);
    EXPECT_GT(obs4, obs3);
    EXPECT_EQ(obs4.raw >> 63, 0ULL);

    // restore_floor also guards bit 63 without wrapping
    hlc_clock restored(200u, [&]() { return fake_now_ms; });
    restored.restore_floor(0x8000000000000001ULL);
    EXPECT_EQ(restored.now_raw() >> 63, 0ULL);
    EXPECT_EQ(hlc_physical_ms(restored.now_raw()), kHlcMaxPhysicalMs);
    EXPECT_EQ(hlc_logical(restored.now_raw()), 1);
}

TEST(HLCTests, StampTotalOrderingBreaksTiesByActorHash) {
    const hlc_t same_raw = pack_hlc(1'700'000'000'000ULL, 3);
    const hlc_stamp a{same_raw, 0x10000001u};
    const hlc_stamp b{same_raw, 0x20000002u};
    EXPECT_LT(a, b);
    EXPECT_GT(b, a);
    EXPECT_NE(a, b);
}

TEST(FractionalIndexTests, MidpointBasicBoundsAndAlphabetOrder) {
    // Verify alphabet is strictly ascending ASCII (COLLATE "C")
    for (size_t i = 1; i < fractional_index::kAlphabet.size(); ++i) {
        EXPECT_LT(static_cast<unsigned char>(fractional_index::kAlphabet[i - 1]),
                  static_cast<unsigned char>(fractional_index::kAlphabet[i]));
    }

    const std::string first = fractional_index::midpoint("", "");
    EXPECT_TRUE(fractional_index::is_valid_key(first));
    EXPECT_EQ(first, "V");

    const std::string before = fractional_index::midpoint("", first);
    const std::string after = fractional_index::midpoint(first, "");
    EXPECT_LT(before, first);
    EXPECT_LT(first, after);
    EXPECT_TRUE(fractional_index::is_valid_key(before));
    EXPECT_TRUE(fractional_index::is_valid_key(after));
}

TEST(FractionalIndexTests, RepeatedHeadTailAndMiddleInsertionsRemainStrictlyOrdered) {
    // 200 repeated prepends before the first element
    std::vector<std::string> prepends;
    std::string cur = fractional_index::midpoint("", "");
    prepends.push_back(cur);
    for (int i = 0; i < 200; ++i) {
        std::string next = fractional_index::midpoint("", cur);
        ASSERT_LT(next, cur) << "iteration " << i;
        ASSERT_TRUE(fractional_index::is_valid_key(next));
        prepends.push_back(next);
        cur = next;
    }

    // 200 repeated appends after the last element
    std::string tail = fractional_index::midpoint("", "");
    for (int i = 0; i < 200; ++i) {
        std::string next = fractional_index::midpoint(tail, "");
        ASSERT_GT(next, tail) << "iteration " << i;
        ASSERT_TRUE(fractional_index::is_valid_key(next));
        tail = next;
    }

    // 200 repeated bisections into the exact same narrow gap (tests adjacent digits like 'V' vs 'V1' and 'aV' vs 'b')
    std::string left = "a";
    std::string right = "b";
    for (int i = 0; i < 200; ++i) {
        std::string mid = fractional_index::midpoint(left, right);
        ASSERT_LT(left, mid) << "left=" << left << " mid=" << mid << " right=" << right;
        ASSERT_LT(mid, right) << "left=" << left << " mid=" << mid << " right=" << right;
        ASSERT_TRUE(fractional_index::is_valid_key(mid));
        if (i % 2 == 0) {
            right = mid;
        } else {
            left = mid;
        }
    }
}

TEST(FractionalIndexTests, EdgeCasesAndInvalidInputs) {
    // Adjacent prefix gap "V" < mid < "V1"
    const std::string m1 = fractional_index::midpoint("V", "V1");
    EXPECT_LT("V", m1);
    EXPECT_LT(m1, "V1");
    EXPECT_TRUE(fractional_index::is_valid_key(m1));

    // Leading zeros "a" < mid < "a0V"
    const std::string m2 = fractional_index::midpoint("a", "a0V");
    EXPECT_LT("a", m2);
    EXPECT_LT(m2, "a0V");
    EXPECT_TRUE(fractional_index::is_valid_key(m2));

    // Adjacent max digit "az" < mid < "b"
    const std::string m3 = fractional_index::midpoint("az", "b");
    EXPECT_LT("az", m3);
    EXPECT_LT(m3, "b");
    EXPECT_TRUE(fractional_index::is_valid_key(m3));

    // Invalid ordering / trailing '0' / out-of-alphabet throws
    EXPECT_THROW(fractional_index::midpoint("b", "a"), std::invalid_argument);
    EXPECT_THROW(fractional_index::midpoint("a", "a"), std::invalid_argument);
    EXPECT_THROW(fractional_index::midpoint("a", "a0"), std::invalid_argument);
    EXPECT_THROW(fractional_index::midpoint("a!", "b"), std::invalid_argument);
}

TEST(FractionalIndexTests, ActorDisambiguatedAndBulkBalancedGeneration) {
    const std::string left = "V";
    const std::string right = "V1";
    const std::string k1 = fractional_index::midpoint_for_actor(left, right, hlc_actor_hash("peer-1"));
    const std::string k2 = fractional_index::midpoint_for_actor(left, right, hlc_actor_hash("peer-2"));
    EXPECT_NE(k1, k2);
    EXPECT_LT(left, k1);
    EXPECT_LT(k1, right);
    EXPECT_LT(left, k2);
    EXPECT_LT(k2, right);
    EXPECT_TRUE(fractional_index::is_valid_key(k1));
    EXPECT_TRUE(fractional_index::is_valid_key(k2));

    // Bulk backfill of 1000 elements produces O(log N) short keys strictly sorted
    const auto keys = fractional_index::generate_n_between("", "", 1000);
    ASSERT_EQ(keys.size(), 1000u);
    size_t max_len = 0;
    for (size_t i = 0; i < keys.size(); ++i) {
        EXPECT_TRUE(fractional_index::is_valid_key(keys[i]));
        max_len = std::max(max_len, keys[i].size());
        if (i > 0) {
            EXPECT_LT(keys[i - 1], keys[i]);
        }
    }
    EXPECT_LE(max_len, 4u);  // 62^3 = 238,328 >> 1,000
}

}  // namespace
