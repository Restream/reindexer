#include <gtest/gtest.h>
#include <cstdint>
#include <memory>
#include <string>
#include <tuple>
#include <utility>

#include "core/dbconfig.h"
#include "core/definitions/indexdef.h"
#include "core/idset/idsetcache.h"
#include "core/index/indexordered.h"
#include "core/nsselecter/joins/cache.h"
#include "core/nsselecter/joins/preselect.h"
#include "core/rdxcontext.h"

namespace reindexer_tests {

namespace {

reindexer::joins::CacheKey joinKey(uint8_t id) {
	reindexer::joins::CacheKey key;
	key.buf_.push_back(id);
	return key;
}

reindexer::IdSetPlain::Ptr makeIds(unsigned reserve) {
	using namespace reindexer;
	auto ids = make_intrusive<intrusive_atomic_rc_wrapper<IdSetPlain>>();
	ids->reserve(reserve);
	return ids;
}

reindexer::joins::CacheVal joinValue(unsigned reserve) {
	reindexer::joins::CacheVal value;
	value.inited = true;
	value.ids = makeIds(reserve);
	return value;
}

}  // namespace

TEST(LruCache, OversizedBorrowedKeyPreservesCachedValue) {
	using namespace reindexer;
	constexpr size_t kLimit = 2048;
	IdSetCache cache(kLimit, 1);
	const VariantArray small{Variant{"small"}};
	const IdSetCacheKey stored{small, CondEq, 0};
	size_t maxValueSize = 0;
	ASSERT_TRUE(cache.Get(stored, &maxValueSize).valid);
	EXPECT_EQ(maxValueSize, kLimit - cache.GetMemStat().totalSize);
	ASSERT_TRUE(cache.Put(stored, IdSetCacheVal{makeIds(0)}));

	const std::string text(2 * kLimit, 'z');
	const VariantArray keys{Variant{text.c_str()}};
	ASSERT_FALSE(keys.front().OwnsHeap());
	EXPECT_FALSE(cache.Get(IdSetCacheKey{keys, CondEq, 0}).valid);
	EXPECT_TRUE(cache.Get(stored).val.IsInitialized());
}

TEST(LruCache, OversizedIdSetSkipsRepeatedMerges) {
	using namespace reindexer;
	struct [[nodiscard]] NeverCanceled final : reindexer::index::ICancelable {
		bool IsCanceled() const noexcept override { return false; }
	};
	NamespaceCacheConfigData cfg{.idxIdsetCacheSize = 4096, .idxIdsetHitsToCache = 1};
	auto idx = IndexOrdered_New({"tags", {"tags"}, "tree", "int", IndexOpts{}.Array()}, PayloadType{}, FieldsSet{}, cfg);

	// Both ranges contain 1024 IDs before merging. Only [0, 1] fits after deduplication.
	bool clearCache = false;
	VariantArray values;
	for (int i = 0; i < 512; ++i) {
		idx->Upsert(values, {Variant{0}, Variant{1}, Variant{2}}, IdType::FromNumber(i), clearCache);
		std::ignore = idx->Upsert(Variant{3}, IdType::FromNumber(i + 512), clearCache);
	}
	ASSERT_EQ(idx->Commit(NeverCanceled{}), WasCanceled_False);
	const auto select = [&](int from) {
		return idx->SelectKey({Variant{from}, Variant{from + 1}}, CondRange, 0, Index::SelectContext{}, RdxContext{}).Front();
	};

	constexpr unsigned kLookups = 8;
	unsigned merges = 0;
	for (unsigned i = 0; i < kLookups; ++i) {
		const auto result = select(2);
		EXPECT_FALSE(result.IsCached());
		// Merging replaces the two input sets with a single set.
		merges += result.size() == 1;
	}
	EXPECT_LE(merges, 1u);
	EXPECT_EQ(idx->GetIndexPerfStat().cache.misses, kLookups);
	EXPECT_EQ(idx->GetMemStat(RdxContext{}).idsetCache.hitCountLimit, cfg.idxIdsetHitsToCache);
	EXPECT_EQ(select(2).EstimateMaxIterations(), 1024u);

	EXPECT_EQ(select(0).EstimateMaxIterations(), 512u);
	EXPECT_TRUE(select(0).IsCached());

	cfg.idxIdsetCacheSize *= 2;
	idx->ReconfigureCache(cfg);
	std::ignore = select(2);
	EXPECT_TRUE(select(2).IsCached());
}

TEST(LruCache, OversizedIdSetCanBeReplacedAndEvicted) {
	using namespace reindexer;
	const VariantArray first{Variant{1}}, second{Variant{2}}, third{Variant{3}};
	const IdSetCacheKey key{first, CondEq, 0}, other{second, CondEq, 0}, next{third, CondEq, 0};
	IdSetCache cache(2048, 1);
	ASSERT_TRUE(cache.Get(key).valid);
	const auto base = cache.GetMemStat().totalSize;

	// Leave room for two values. A rejected key must be evicted first.
	constexpr auto kStoredId = IdType::FromNumber(42);
	auto ids = makeIds(0);
	ids->AddUnordered(kStoredId);
	cache.Reinitialize(2 * (base + IdSetHeapSize(ids)), 1);
	const auto reject = [&](const IdSetCacheKey& k) {
		EXPECT_TRUE(cache.Get(k).valid);
		EXPECT_FALSE(cache.Put(k, makeIds(2048)));
		EXPECT_FALSE(cache.Get(k).valid);
	};
	reject(key);
	EXPECT_EQ(cache.GetMemStat().totalSize, base);

	// A delayed Put can publish a fitting value. A rejected replacement must preserve it.
	ASSERT_TRUE(cache.Put(key, std::move(ids)));
	ASSERT_FALSE(cache.Put(key, makeIds(2048)));
	reject(other);
	ASSERT_TRUE(cache.Get(next).valid);
	ASSERT_TRUE(cache.Put(next, makeIds(0)));
	EXPECT_EQ(cache.GetMemStat().hitCountLimit, 1u);
	const auto stored = cache.Get(key).val.ids;
	ASSERT_TRUE(stored);
	EXPECT_TRUE(stored->Find(kStoredId));
	EXPECT_TRUE(cache.Get(next).val.IsInitialized());

	// Rejected keys retain their own LRU order.
	for (const auto* recent : {&key, &other}) {
		cache.Clear();
		reject(key);
		reject(other);
		EXPECT_FALSE(cache.Get(*recent).valid);
		ASSERT_TRUE(cache.Get(next).valid);
		EXPECT_FALSE(cache.Get(*recent).valid);
		EXPECT_TRUE(cache.Get(recent == &key ? other : key).valid);
	}
}

TEST(LruCache, BudgetAndReplacement) {
	using namespace reindexer;
	const auto first = joinKey(1), second = joinKey(2);
	joins::Cache sample(kDefaultCacheSizeLimit, 1);
	ASSERT_TRUE(sample.Get(first).valid);
	const auto base = sample.GetMemStat().totalSize;
	ASSERT_GT(base, 0u);
	for (size_t limit : {size_t{0}, base - 1}) {
		joins::Cache tiny(limit, 1);
		EXPECT_FALSE(tiny.Get(first).valid);
		EXPECT_FALSE(tiny.Put(first, joinValue(1)));
		EXPECT_EQ(tiny.GetMemStat().itemsCount, 0u);
		EXPECT_EQ(tiny.GetMemStat().totalSize, 0u);
	}

	auto large = joinValue(2048);
	const auto smallSize = sizeof(*large.ids);
	const auto limit = 2 * base + smallSize + large.ids->HeapSize();
	joins::Cache cache(limit, 1);
	ASSERT_TRUE(cache.Get(first).valid);
	ASSERT_TRUE(cache.Get(second).valid);
	ASSERT_TRUE(cache.Put(second, std::move(large)));
	EXPECT_EQ(cache.GetMemStat().totalSize, limit);
	ASSERT_TRUE(cache.Put(second, joinValue(0)));
	EXPECT_EQ(cache.GetMemStat().totalSize, 2 * base + smallSize);
	auto replacement = joinValue(2048);
	constexpr auto kStoredId = IdType::FromNumber(42);
	replacement.ids->AddUnordered(kStoredId);
	ASSERT_TRUE(cache.Put(second, std::move(replacement)));
	EXPECT_EQ(cache.GetMemStat().totalSize, limit);

	const auto checkStoredValue = [&] {
		const auto cached = cache.Get(second);
		ASSERT_TRUE(cached.valid);
		ASSERT_TRUE(cached.val.IsInitialized());
		ASSERT_TRUE(cached.val.ids);
		ASSERT_EQ(cached.val.ids->Size(), 1u);
		EXPECT_EQ((*cached.val.ids)[0], kStoredId);
	};

	// An oversized key or value must not evict an unrelated entry.
	auto oversized = joinKey(3);
	oversized.buf_.resize(limit + 1, uint8_t{0});
	EXPECT_FALSE(cache.Get(oversized).valid);
	EXPECT_EQ(cache.GetMemStat().totalSize, limit);
	EXPECT_FALSE(cache.Put(second, joinValue(limit)));
	ASSERT_NO_FATAL_FAILURE(checkStoredValue());
	EXPECT_EQ(cache.GetMemStat().itemsCount, 2u);
	EXPECT_EQ(cache.GetMemStat().totalSize, limit);
	EXPECT_FALSE(cache.Put(first, joinValue(limit)));
	EXPECT_EQ(cache.GetMemStat().itemsCount, 1u);
	EXPECT_EQ(cache.GetMemStat().totalSize, limit - base);
	ASSERT_NO_FATAL_FAILURE(checkStoredValue());
	cache.Clear();
	EXPECT_EQ(cache.GetMemStat().totalSize, 0u);
	EXPECT_EQ(cache.GetMemStat().itemsCount, 0u);
}

TEST(LruCache, EvictionUsesPublishedSize) {
	using namespace reindexer;
	const auto first = joinKey(1), second = joinKey(2), third = joinKey(3);
	joins::Cache sample(kDefaultCacheSizeLimit, 1);
	ASSERT_TRUE(sample.Get(first).valid);
	const auto base = sample.GetMemStat().totalSize;
	auto value = joinValue(1024);
	auto shared = value.ids;
	const auto limit = 2 * base + sizeof(*shared) + shared->HeapSize();
	joins::Cache cache(limit, 1);
	ASSERT_TRUE(cache.Get(first).valid);
	ASSERT_TRUE(cache.Put(first, std::move(value)));
	ASSERT_TRUE(cache.Get(second).valid);
	shared->reserve(8192);
	ASSERT_TRUE(cache.Get(third).valid);
	EXPECT_FALSE(cache.Put(first, joinValue(0)));
	EXPECT_EQ(cache.GetMemStat().totalSize, 2 * base);
	EXPECT_EQ(cache.GetMemStat().itemsCount, 2u);

	// A delayed Put may target the oldest entry, which must be evicted first.
	joins::Cache delayed(2 * base, 1);
	ASSERT_TRUE(delayed.Get(first).valid);
	ASSERT_TRUE(delayed.Get(second).valid);
	EXPECT_FALSE(delayed.Put(first, joinValue(0)));
	EXPECT_EQ(delayed.GetMemStat().totalSize, base);
	ASSERT_TRUE(delayed.Put(second, joinValue(0)));
	EXPECT_TRUE(delayed.Get(second).val.IsInitialized());
}

TEST(LruCache, JoinPreselectBuffers) {
	using namespace reindexer;
	auto pre = std::make_shared<joins::PreSelect>();
	joins::CacheVal value;
	value.preSelect = pre;
	auto& values = pre->payload.emplace<joins::PreSelect::Values>(PayloadType{}, TagsMatcher{}, NamespaceName{});
	values.Reserve(512);
	EXPECT_GE(value.ApproximateHeapSize(), sizeof(*pre) + 512 * sizeof(ItemRef));

	auto& tree = pre->payload.emplace<SelectIteratorContainer>();
	tree.Reserve(4);
	const auto treeSize = value.ApproximateHeapSize();
	IdSetPlain borrowed;
	borrowed.reserve(8192);
	SelectKeyResult results;
	results.emplace_back(borrowed);
	results.emplace_back(makeIds(2048));
	std::ignore = tree.Append<SelectIterator>(OpAnd, std::move(results), IsDistinct_False, "ids", 0);
	const auto iterSize = value.ApproximateHeapSize() - treeSize;
	EXPECT_GE(iterSize, 2048 * sizeof(IdType));
	EXPECT_LT(iterSize, borrowed.HeapSize());
}

TEST(LruCache, JoinPreselectComparatorBuffers) {
	using namespace reindexer;
	SelectIteratorContainer tree;
	tree.Reserve(1);
	VariantArray keys;
	for (int i = 0; i < 512; ++i) {
		keys.emplace_back(std::string(512, 'a') + std::to_string(i));
	}
	const auto keysSize = keys.HeldHeapSize();
	const auto minSize = tree.ApproximateHeapSize() + keysSize;
	std::ignore = tree.Append<ComparatorNotIndexed>(OpAnd, "tags", CondSet, keys, PayloadType{}, TagsPath{}, IsDistinct_False);
	EXPECT_GE(tree.ApproximateHeapSize(), minSize);
	tree.PopBack();

	EqualPositionComparator equalPos{PayloadType{}, nullptr};
	equalPos.BindField("tags", 1, keys, CondSet, CollateOpts{});
	equalPos.BindField("scores", 2, VariantArray{Variant{1}}, CondEq, CollateOpts{});
	std::ignore = tree.Append(OpAnd, std::move(equalPos));
	EXPECT_GE(tree.ApproximateHeapSize(), minSize);
}

}  // namespace reindexer_tests
