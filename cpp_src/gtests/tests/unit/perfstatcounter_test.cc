#include <gtest/gtest.h>

#include <chrono>
#include <thread>

#include "core/namespace/asyncstorage.h"
#include "core/perfstatcounter.h"

namespace reindexer_tests {

using reindexer::FlushPerfCounter;
using reindexer::PerfStatCounterCountAvgST;
using reindexer::PerfStatCounterST;
using namespace std::chrono_literals;

namespace {

struct [[nodiscard]] Stat {
	size_t totalHitCount;
	size_t totalAvgTimeUs;
	size_t totalAvgLockTimeUs;
	size_t lastSecHitCount;
	size_t lastSecAvgTimeUs;
	size_t lastSecAvgLockTimeUs;
	double stddev;
	size_t minTimeUs;
	size_t maxTimeUs;
};

constexpr auto kHitTime = 42us;
constexpr auto kIdleGap = 2100ms;
constexpr auto kPublishGap = 1100ms;

}  // namespace

TEST(PerfStatCounter, HitAfterIdleKeepsSampleForNextBucket) {
	PerfStatCounterST counter;
	counter.Hit(kHitTime);
	std::this_thread::sleep_for(kIdleGap);

	counter.Hit(kHitTime);
	auto stat = counter.Get<Stat>();
	EXPECT_EQ(stat.totalHitCount, 2);
	EXPECT_EQ(stat.lastSecHitCount, 0);

	std::this_thread::sleep_for(kPublishGap);
	stat = counter.Get<Stat>();
	EXPECT_EQ(stat.lastSecHitCount, 1);
}

TEST(PerfStatCounter, HitAfterIdleKeepsPairedLockHit) {
	PerfStatCounterST counter;
	counter.LockHit(100us);
	counter.Hit(kHitTime);
	std::this_thread::sleep_for(kIdleGap);

	constexpr auto kLock = 7us;
	counter.LockHit(kLock);
	counter.Hit(kHitTime);
	auto stat = counter.Get<Stat>();
	EXPECT_EQ(stat.lastSecHitCount, 0);

	std::this_thread::sleep_for(kPublishGap);
	stat = counter.Get<Stat>();
	EXPECT_EQ(stat.lastSecHitCount, 1);
	EXPECT_EQ(stat.lastSecAvgLockTimeUs, size_t(kLock.count()));
}

TEST(PerfStatCounter, GetAfterIdleDoesNotInventHits) {
	PerfStatCounterST counter;
	counter.Hit(kHitTime);
	std::this_thread::sleep_for(kIdleGap);

	auto stat = counter.Get<Stat>();
	EXPECT_EQ(stat.totalHitCount, 1);
	EXPECT_EQ(stat.lastSecHitCount, 0);

	std::this_thread::sleep_for(kPublishGap);
	stat = counter.Get<Stat>();
	EXPECT_EQ(stat.lastSecHitCount, 0);
}

TEST(PerfStatCounterCountAvg, HitAfterIdleKeepsSampleForNextBucket) {
	PerfStatCounterCountAvgST counter;
	counter.Hit(10);
	std::this_thread::sleep_for(kIdleGap);

	counter.Hit(20);
	EXPECT_FLOAT_EQ(counter.Get(), 0.0f);

	std::this_thread::sleep_for(kPublishGap);
	EXPECT_FLOAT_EQ(counter.Get(), 20.0f);
}

TEST(FlushPerfCounter, TracksCompletedIntervalsAndIdleTime) {
	FlushPerfCounter counter;
	const auto start = FlushPerfCounter::Clock::now();
	counter.Hit(300us, 4, start);
	counter.Hit(100us, 7, start + 10ms);
	const auto first = counter.Get(start + 1s);
	EXPECT_EQ(first.totalCount, 2);
	EXPECT_EQ(first.lastSecCount, 2);
	EXPECT_EQ(first.totalAvgLatencyUs, 200);
	EXPECT_EQ(first.lastSecAvgLatencyUs, 200);
	EXPECT_EQ(first.minLatencyUs, 100);
	EXPECT_EQ(first.maxLatencyUs, 300);
	EXPECT_EQ(first.lastFlushLatencyUs, 100);
	EXPECT_EQ(first.totalFlushedUpdatesCount, 11);
	EXPECT_EQ(first.lastSecFlushedUpdatesCount, 11);
	EXPECT_EQ(first.lastFlushedUpdatesCount, 7);

	counter.Hit(500us, 3, start + 1100ms);
	const auto second = counter.Get(start + 2s);
	EXPECT_EQ(second.lastSecCount, 1);
	EXPECT_EQ(second.lastSecAvgLatencyUs, 500);
	EXPECT_EQ(second.lastSecFlushedUpdatesCount, 3);
	const auto idle = counter.Get(start + 5s);
	EXPECT_EQ(idle.lastSecCount, 0);
	EXPECT_EQ(idle.lastSecAvgLatencyUs, 0);
	EXPECT_EQ(idle.lastSecFlushedUpdatesCount, 0);
	EXPECT_EQ(idle.totalCount, 3);
	EXPECT_EQ(idle.totalAvgLatencyUs, 300);
	EXPECT_EQ(idle.totalFlushedUpdatesCount, 14);
	EXPECT_EQ(idle.lastFlushLatencyUs, 500);
	counter.Reset();
	const auto reset = counter.Get();
	EXPECT_EQ(reset.totalCount, 0);
	EXPECT_EQ(reset.minLatencyUs, 0);
	EXPECT_EQ(reset.lastFlushedUpdatesCount, 0);
}

}  // namespace reindexer_tests
