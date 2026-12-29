#include <gtest/gtest.h>
#include <thread>
#include <tuple>
#include <vector>

#include "core/dbconfig.h"
#include "core/embedding/embedders_lru_cache.h"
#include "core/query/query.h"
#include "core/querycache.h"
#include "debug/allocdebug.h"
#include "gtests/tests/gtest_cout.h"
#include "tools/alloc_ext/tc_malloc_extension.h"
#include "tools/fsops.h"
#include "tools/scope_guard.h"

namespace reindexer_tests {

using reindexer::Query;
using reindexer::QueryCountCache;
using reindexer::QueryCacheKey;
using reindexer::QueryCountCacheVal;
using reindexer::EqQueryCacheKey;
using reindexer::kCountCachedKeyMode;

struct [[nodiscard]] CacheJoinItemsProcessorMock {
	std::string_view RightNsName() const noexcept { return rightNsName; }
	int64_t LastUpdateTime() const noexcept { return lastUpdateTime; }
	std::span<const CacheJoinItemsProcessorMock> ChildItemsProcessors() const noexcept {
		return std::span<const CacheJoinItemsProcessorMock>{childItemsProcessors.data(), childItemsProcessors.size()};
	}

	std::string rightNsName;
	int64_t lastUpdateTime;
	std::vector<CacheJoinItemsProcessorMock> childItemsProcessors = {};
};
using CacheItemsProcessorsMock = std::vector<CacheJoinItemsProcessorMock>;
using CacheItemsProcessorsMockView = std::span<CacheJoinItemsProcessorMock>;

TEST(EmbeddersLRUCache, CopiedKeyMemoryAfterReload) {
	using namespace reindexer;

	const auto kStoragePath = fs::JoinPath(fs::GetTempDir(), "EmbeddersLRUCache.CopiedKeyMemoryAfterReload/");
	std::ignore = fs::RmDirAll(kStoragePath);
	ASSERT_EQ(0, fs::MkDirAll(kStoragePath));
	const auto cleanup = MakeScopeGuard([&kStoragePath] { std::ignore = fs::RmDirAll(kStoragePath); });
	const std::vector<std::string> queries{std::string(5, 'x'), std::string(14, 'x'), std::string(64, 'x')};
	const std::vector<float> vectorData{1.0F, 2.0F, 3.0F};
	embedding::ValueT values;
	values.emplace_back(std::span<const float>{vectorData});
	size_t cacheSizeBeforeReload = 0;
	{
		EmbeddersLRUCache cache{CacheTag{"copied_keys"}, 8, 1};
		const auto err = cache.EnableStorage(kStoragePath, datastorage::StorageType::LevelDB);
		ASSERT_TRUE(err.ok()) << err.what();
		for (const auto& query : queries) {
			cache.Put(embedding::Adapter{query, EmbedderConfig::Protocol::Rx, {}}, values);
		}
		const auto stat = cache.GetMemStat();
		ASSERT_EQ(queries.size(), stat.cache.itemsCount);
		cacheSizeBeforeReload = stat.cache.totalSize;
	}
	{
		EmbeddersLRUCache cache{CacheTag{"copied_keys"}, 8, 1};
		const auto err = cache.EnableStorage(kStoragePath, datastorage::StorageType::LevelDB);
		ASSERT_TRUE(err.ok()) << err.what();
		const auto stat = cache.GetMemStat();
		ASSERT_EQ(queries.size(), stat.cache.itemsCount);
		EXPECT_EQ(cacheSizeBeforeReload, stat.cache.totalSize);
		for (const auto& query : queries) {
			if (const auto result = cache.Get(embedding::Adapter{query, EmbedderConfig::Protocol::Rx, {}}, false); result.has_value()) {
				ASSERT_EQ(values.size(), result->size());
				const auto restored = result->front().Span();
				EXPECT_EQ(vectorData, std::vector<float>(restored.begin(), restored.end()));
			} else {
				FAIL() << "Cache miss for query: " << query;
			}
		}
	}
}

TEST(EmbeddersLRUCache, EvictionMemoryAccounting) {
	using namespace reindexer;

	const auto kStoragePath = fs::JoinPath(fs::GetTempDir(), "EmbeddersLRUCache.EvictionMemoryAccounting/");
	std::ignore = fs::RmDirAll(kStoragePath);
	ASSERT_EQ(0, fs::MkDirAll(kStoragePath));
	const auto cleanup = MakeScopeGuard([&kStoragePath] { std::ignore = fs::RmDirAll(kStoragePath); });
	std::vector<std::string> queries;
	queries.reserve(16 + 6);
	for (int i = 0; i < 16; ++i) {
		queries.emplace_back(fmt::format("key_{:04}", i));
	}
	for (size_t length : {5, 14, 128, 64, 1, 512}) {
		queries.emplace_back(length, 'x');
	}
	const std::vector<float> vectorData{1.0F, 2.0F, 3.0F};
	embedding::ValueT values;
	values.emplace_back(std::span<const float>{vectorData});
	constexpr size_t kCapacity = 2;
	EmbeddersLRUCache cache{CacheTag{"eviction"}, kCapacity, 1};
	EmbeddersLRUCache reference{CacheTag{"reference"}, queries.size(), 1};
	for (auto* current : {&cache, &reference}) {
		const auto err = current->EnableStorage(kStoragePath, datastorage::StorageType::LevelDB);
		ASSERT_TRUE(err.ok()) << err.what();
	}
	const auto baseSize = cache.GetMemStat().cache.totalSize;
	auto previousReferenceSize = reference.GetMemStat().cache.totalSize;
	size_t expectedEntriesSize = 0;
	std::vector<size_t> entrySizes;
	entrySizes.reserve(queries.size());
	for (size_t i = 0; i < queries.size(); ++i) {
		SCOPED_TRACE(testing::Message() << "query=" << i << ", length=" << queries[i].size());
		const embedding::Adapter adapter{queries[i], EmbedderConfig::Protocol::Rx, {}};
		reference.Put(adapter, values);
		const auto referenceSize = reference.GetMemStat().cache.totalSize;
		entrySizes.emplace_back(referenceSize - previousReferenceSize);
		previousReferenceSize = referenceSize;
		expectedEntriesSize += entrySizes.back();
		if (i >= kCapacity) {
			expectedEntriesSize -= entrySizes[i - kCapacity];
		}
		cache.Put(adapter, values);
		const auto stat = cache.GetMemStat();
		ASSERT_EQ(std::min(i + 1, kCapacity), stat.cache.itemsCount);
		EXPECT_EQ(baseSize + expectedEntriesSize, stat.cache.totalSize);
		ASSERT_TRUE(cache.Get(adapter, false).has_value());
		if (i >= kCapacity) {
			EXPECT_FALSE(cache.Get(embedding::Adapter{queries[i - kCapacity], EmbedderConfig::Protocol::Rx, {}}, false).has_value());
		}
	}
}

TEST(LruCache, SimpleTest) {
	constexpr int kNsCount = 10;
	constexpr int kSingleJoinNsCount = 5;
	constexpr int kDoubleJoinNsCount = 5;
	constexpr int kIterCount = 3000;

	struct [[nodiscard]] QueryCacheData {
		const CacheItemsProcessorsMockView ItemsProcessors() noexcept {
			return CacheItemsProcessorsMockView{joinItemsProcessors.data(), joinItemsProcessors.size()};
		}

		Query q;
		CacheItemsProcessorsMock joinItemsProcessors = {};
		bool cached = false;
		int64_t expectedTotal = -1;
	};
	std::vector<QueryCacheData> qs;

	PRINTF("preparing queries for caching ...\n");
	int i = 0;
	for (int j = 0; j < kNsCount; ++j, ++i) {
		qs.emplace_back(QueryCacheData{.q = Query(fmt::format("namespace_{}", i))});
	}
	for (int j = 0; j < kSingleJoinNsCount; ++j, ++i) {
		const std::string kJoinedNsName = fmt::format("joined_namespace_{}", j);
		qs.emplace_back(QueryCacheData{
			.q = Query(fmt::format("namespace_{}", i))
					 .InnerJoin(Query(kJoinedNsName), fmt::format("joined_field_{}", j), CondEq, fmt::format("main_field_{}", j % 2)),
			.joinItemsProcessors = {CacheJoinItemsProcessorMock{kJoinedNsName, 123}}});
	}
	for (int j = 0; j < kDoubleJoinNsCount; ++j, ++i) {
		const std::string kJoinedNsName1 = fmt::format("second_joined_namespace_{}", j);
		const std::string kJoinedNsName2 = fmt::format("third_joined_namespace_{}", j);
		constexpr int64_t kUpdateTime1 = 123;
		constexpr int64_t kUpdateTime2 = 321;
		if (j % 3 == 0) {
			qs.emplace_back(QueryCacheData{
				.q = Query(fmt::format("namespace_{}", i))
						 .InnerJoin(Query(kJoinedNsName1), fmt::format("joined_field_{}", j), CondEq, fmt::format("main_field_{}", j % 2))
						 .Or()
						 .InnerJoin(Query(kJoinedNsName2), fmt::format("joined_field_{}", j), CondEq, fmt::format("main_field_{}", j % 2)),
				.joinItemsProcessors = {CacheJoinItemsProcessorMock{kJoinedNsName1, kUpdateTime1},
										CacheJoinItemsProcessorMock{kJoinedNsName2, kUpdateTime2}}});
		} else {
			qs.emplace_back(QueryCacheData{
				.q = Query(fmt::format("namespace_{}", i))
						 .InnerJoin(Query(kJoinedNsName1), fmt::format("joined_field_{}", j), CondEq, fmt::format("main_field_{}", j % 2))
						 .InnerJoin(Query(kJoinedNsName2), fmt::format("joined_field_{}", j), CondEq, fmt::format("main_field_{}", j % 2)),
				.joinItemsProcessors = {CacheJoinItemsProcessorMock{kJoinedNsName1, kUpdateTime1},
										CacheJoinItemsProcessorMock{kJoinedNsName2, kUpdateTime2}}});
		}
	}

	QueryCountCache cache(reindexer::kDefaultCacheSizeLimit, reindexer::kDefaultHitCountToCache);

	PRINTF("checking query cache...\n");
	for (i = 0; i < kIterCount; i++) {
		auto idx = rand() % qs.size();
		auto& qce = qs.at(idx);
		QueryCacheKey ckey{Impl(qce.q), kCountCachedKeyMode, qce.ItemsProcessors()};
		auto cached = cache.Get(ckey);
		bool exist = qce.cached;

		if (cached.valid) {
			ASSERT_TRUE(exist) << "query missing in query cache";
			ASSERT_EQ(cached.val.totalCount, qce.expectedTotal) << "cached data are not valid";
		} else {
			size_t total = static_cast<size_t>(rand() % 10000);
			std::ignore = cache.Put(ckey, QueryCountCacheVal{total});
			qce.cached = true;
			qce.expectedTotal = total;
		}
	}
	PRINTF("checking query update time change...\n");
	auto& qce = qs.back();
	if (!qce.cached) {
		QueryCacheKey ckey{Impl(qce.q), kCountCachedKeyMode, qce.ItemsProcessors()};
		auto cached = cache.Get(ckey);
		ASSERT_FALSE(cached.valid) << "query missing in query cache";
		std::ignore = cache.Put(ckey, QueryCountCacheVal{static_cast<size_t>(rand() % 10000)});
	}
	qce.joinItemsProcessors.back().lastUpdateTime += 100;
	QueryCacheKey ckey{Impl(qce.q), kCountCachedKeyMode, qce.ItemsProcessors()};
	auto cached = cache.Get(ckey);
	ASSERT_FALSE(cached.valid) << "update time change did not affected the key";

	PRINTF("checking nested query update time change...\n");
	QueryCacheData nestedQce{
		.q = Query("namespace_nested")
				 .InnerJoin(
					 Query("joined_namespace").InnerJoin(Query("nested_joined_namespace"), "nested_joined_field", CondEq, "joined_field"),
					 "joined_field", CondEq, "main_field"),
		.joinItemsProcessors = {CacheJoinItemsProcessorMock{
			.rightNsName = "joined_namespace",
			.lastUpdateTime = 123,
			.childItemsProcessors = {CacheJoinItemsProcessorMock{.rightNsName = "nested_joined_namespace", .lastUpdateTime = 321}}}}};
	QueryCacheKey nestedCkey{Impl(nestedQce.q), kCountCachedKeyMode, nestedQce.ItemsProcessors()};
	std::ignore = cache.Put(nestedCkey, QueryCountCacheVal{static_cast<size_t>(rand() % 10000)});
	nestedQce.joinItemsProcessors.front().childItemsProcessors.front().lastUpdateTime += 100;
	nestedCkey = QueryCacheKey{Impl(nestedQce.q), kCountCachedKeyMode, nestedQce.ItemsProcessors()};
	ASSERT_FALSE(cache.Get(nestedCkey).valid) << "nested update time change did not affected the key";
}

TEST(LruCache, StressTest) {
	const int nsCount = 10;
	const int iterCount = 10000;
	const int cacheSize = 1024 * 1024;

	std::vector<Query> qs;

	bool gperfEnabled = false;
#if REINDEX_WITH_GPERFTOOLS
	gperfEnabled = reindexer::alloc_ext::TCMallocIsAvailable();
#endif

	allocdebug_init_mt();
	size_t memoryCheckpoint = get_alloc_size();

	QueryCountCache cache(cacheSize, reindexer::kDefaultHitCountToCache);

	PRINTF("preparing queries for caching ...\n");
	for (auto i = 0; i < nsCount; i++) {
		auto idx = std::to_string(i);
		qs.emplace_back("namespace" + idx);
	}

	size_t threadsCount = 8;
	std::vector<std::thread> threads;
	threads.reserve(threadsCount);

	PRINTF("checking query cache ...\n");
	for (size_t i = 0; i < threadsCount; ++i) {
		threads.emplace_back([&]() {
			for (auto i = 0; i < iterCount; i++) {
				auto idx = rand() % qs.size();
				const auto& qce = qs.at(idx);
				QueryCacheKey ckey{Impl(qce), kCountCachedKeyMode, CacheItemsProcessorsMockView{}};
				auto cached = cache.Get(ckey);

				if (cached.valid) {
					ASSERT_TRUE(EqQueryCacheKey()(QueryCacheKey{Impl(qs[idx]), kCountCachedKeyMode, CacheItemsProcessorsMockView{}}, ckey))
						<< "queries are not EQUAL!\n";
				} else {
					size_t total = static_cast<size_t>(rand() % 1000);
					std::ignore = cache.Put(ckey, QueryCountCacheVal{total});
				}
			}
		});
	}

	for (size_t i = 0; i < threads.size(); ++i) {
		threads[i].join();
	}

	if (gperfEnabled) {
		size_t memoryConsumed = get_alloc_size() - memoryCheckpoint;
		EXPECT_TRUE(memoryConsumed <= cacheSize);
	}
}

}  // namespace reindexer_tests
