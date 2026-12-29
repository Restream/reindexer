#include <gmock/gmock.h>
#include <algorithm>
#include <initializer_list>
#include <limits>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "core/dbconfig.h"
#include "core/nsselecter/joins/item_context.h"
#include "core/nsselecter/joins/iterators.h"
#include "core/nsselecter/joins/preselect.h"
#include "core/nsselecter/joins/results.h"
#include "core/system_ns_names.h"
#include "gason/gason.h"
#include "reindexer_api.h"
#include "sharding_api.h"
#include "tools/stringstools.h"

namespace reindexer_tests {

using namespace reindexer;

TEST(NestedJoin, MutableQueryOptionsReachEveryJoinDepth) {
	Query level1 = Query("nested_options_level_1").InnerJoin(Query("nested_options_level_2"), "child_id", CondEq, "id");
	Query root = Query("nested_options_root").InnerJoin(std::move(level1), "child_id", CondEq, "id");

	root.Explain().Debug(3).Strict(StrictModeNames);
	ASSERT_EQ(Impl(root).JoinQueries().size(), 1);
	ASSERT_EQ(Impl(Impl(root).JoinQueries()[0]).JoinQueries().size(), 1);
	const Query& deepest = Impl(Impl(root).JoinQueries()[0]).JoinQueries()[0];
	EXPECT_TRUE(Impl(deepest).NeedExplain());
	EXPECT_EQ(Impl(deepest).DebugLevel(), 3);
	EXPECT_EQ(Impl(deepest).GetStrictMode(), StrictModeNames);
}

TEST(NestedJoin, JoinedItemsCountIsNotTruncatedAtUint16Boundary) {
	constexpr uint32_t kItemsCount = uint32_t{std::numeric_limits<uint16_t>::max()} + 2;
	const IdType rowId = IdType::FromNumber(1);
	LocalQueryResults joinedQr;
	for (uint32_t i = 0; i < kItemsCount; ++i) {
		joinedQr.AddItemRef(IdType::FromNumber(i), PayloadValue{});
	}

	joins::NamespaceResults results;
	results.SetJoinedFieldsCount(1);
	results.Insert(rowId, 1, 0, std::move(joinedQr));
	const joins::ItemIterator itemIt{&results, rowId};
	EXPECT_EQ(itemIt.At(0).ItemsCount(), static_cast<int>(kItemsCount));
}

// QueryFormatV1 has no recursive framing for joins. A client must either reject
// a nested query during serialization or produce bytes which preserve the tree.
TEST(NestedJoin, QueryFormatV1DoesNotSilentlyFlattenNestedJoin) {
	Query level1 = Query("nested_v1_level_1").InnerJoin(Query("nested_v1_level_2"), "child_id", CondEq, "id");
	Query root = Query("nested_v1_root").InnerJoin(std::move(level1), "child_id", CondEq, "id");

	WrSerializer wrser;
	try {
		Impl(root).Serialize(wrser, Normal, QueryFormatV1);
	} catch (const Error&) {
		return;	 // Explicit rejection is a valid compatibility policy.
	}

	try {
		Serializer ser(wrser.Buf(), wrser.Len());
		const Query decoded = QueryImpl::Deserialize(ser, QueryFormatV1);
		EXPECT_EQ(decoded, root);
	} catch (const Error& err) {
		FAIL() << "V1 serialization succeeded, but its output cannot represent the nested query: " << err.what();
	}
}

class [[nodiscard]] NestedJoinApi : public ReindexerApi {
protected:
	class [[nodiscard]] ParsedExplain {
	public:
		explicit ParsedExplain(QueryResults& qr) : text_{qr.GetExplainResults()}, root_{parser_.Parse(std::string_view{text_})} {}
		ParsedExplain(const ParsedExplain&) = delete;
		ParsedExplain& operator=(const ParsedExplain&) = delete;

		const std::string& Text() const noexcept { return text_; }

		const gason::JsonNode* Selector(std::initializer_list<std::string_view> path) const {
			const gason::JsonNode* selectors = &root_["selectors"];
			const gason::JsonNode* selector = nullptr;
			for (const std::string_view field : path) {
				if (selector) {
					selectors = &(*selector)["explain_select"]["selectors"];
				}
				selector = findSelector(*selectors, field);
				if (!selector) {
					return nullptr;
				}
			}
			return selector;
		}

		const gason::JsonNode* OnConditionInsertion(std::string_view ns) const {
			for (const auto& insertion : root_["on_conditions_insertions"]) {
				if (insertion["namespace"].As<std::string_view>() == ns) {
					return &insertion;
				}
			}
			return nullptr;
		}

		const gason::JsonNode* OnConditionSelector(std::string_view ns, std::string_view field) const {
			const auto* insertion = OnConditionInsertion(ns);
			if (!insertion) {
				return nullptr;
			}
			const auto* condition = (*insertion)["conditions"].toNode();
			return condition ? findSelector((*condition)["explain_select"]["selectors"], field) : nullptr;
		}

	private:
		static const gason::JsonNode* findSelector(const gason::JsonNode& selectors, std::string_view field) {
			if (!selectors.isArray()) {
				return nullptr;
			}
			for (const auto& selector : selectors) {
				if (selector["field"].As<std::string_view>() == field) {
					return &selector;
				}
				if (const auto* found = findSelector(selector["selectors"], field)) {
					return found;
				}
			}
			return nullptr;
		}

		std::string text_;
		gason::JsonParser parser_;
		gason::JsonNode root_;
	};

	void expectJoinCacheHit(std::string_view ns) {
		auto stats = rt.Select(Query(kPerfStatsNamespace).Where("name", CondEq, ns));
		const auto statsJson = rt.GetSerializedQrItems(stats);
		ASSERT_EQ(statsJson.size(), 1);
		gason::JsonParser parser;
		const auto statsRoot = parser.Parse(std::string_view{statsJson.front()});
		EXPECT_GT(statsRoot["join_cache"]["cache_hit_rate"].As<double>(), 0.0) << statsJson.front();
	}

	IdType RowIdOf(std::string_view ns, int id) {
		auto qr = rt.Select(Query(ns).Where("id", CondEq, id));
		if (qr.Count() != 1) {
			ADD_FAILURE() << "Expected exactly one item with id " << id << " in " << ns << ", got " << qr.Count();
			return IdType::NotSet();
		}
		const auto it = qr.ToLocalQr().begin();
		return it.GetItemRef().Id();
	}

	std::vector<int> RootIds(QueryResults& qr) {
		std::vector<int> ids;
		for (auto& it : qr) {
			ids.emplace_back(it.GetItem(false)["id"].As<int>());
		}
		return ids;
	}

	std::vector<int> JoinedIds(QueryResults& qr) {
		std::vector<int> ids;
		if (qr.Count() != 1) {
			ADD_FAILURE() << "Expected exactly one root item, got " << qr.Count();
			return ids;
		}

		auto rootIt = qr.begin();
		auto rootCtx = rootIt.GetJoinedContext();
		if (rootCtx.iterator.GetFieldsCount() != 1) {
			ADD_FAILURE() << "Expected exactly one joined field, got " << rootCtx.iterator.GetFieldsCount();
			return ids;
		}

		auto joinedQr = rootCtx.iterator.At(0).ToQueryResults(rootCtx);
		for (auto it : joinedQr) {
			auto item = it.GetItem(false);
			ids.emplace_back(item["id"].As<int>());
		}
		return ids;
	}

	static constexpr std::string_view kRootNs = "nested_regression_root";
	static constexpr std::string_view kMiddleNs = "nested_regression_middle";
	static constexpr std::string_view kLeafNs = "nested_regression_leaf";

	void PrepareThreeLevelData() {
		rt.OpenNamespace(kRootNs);
		DefineNamespaceDataset(kRootNs, {IndexDeclaration{"id", "hash", "int", IndexOpts().PK(), 0},
										 IndexDeclaration{"join_key", "hash", "int", IndexOpts(), 0}});

		rt.OpenNamespace(kMiddleNs);
		DefineNamespaceDataset(kMiddleNs, {IndexDeclaration{"id", "hash", "int", IndexOpts().PK(), 0},
										   IndexDeclaration{"outer_key", "hash", "int", IndexOpts(), 0},
										   IndexDeclaration{"leaf_key", "hash", "int", IndexOpts(), 0}});

		rt.OpenNamespace(kLeafNs);
		DefineNamespaceDataset(
			kLeafNs, {IndexDeclaration{"id", "hash", "int", IndexOpts().PK(), 0}, IndexDeclaration{"kind", "hash", "int", IndexOpts(), 0}});

		rt.UpsertJSON(kRootNs, R"json({"id":1,"join_key":7})json");
		rt.UpsertJSON(kMiddleNs, R"json({"id":10,"outer_key":7,"leaf_key":100})json");
		rt.UpsertJSON(kMiddleNs, R"json({"id":11,"outer_key":7,"leaf_key":200})json");
		rt.UpsertJSON(kLeafNs, R"json({"id":100,"kind":1})json");
		rt.UpsertJSON(kLeafNs, R"json({"id":200,"kind":2})json");
	}

	std::set<int> JoinedMiddleIds(QueryResults& qr) {
		const auto ids = JoinedIds(qr);
		return {ids.begin(), ids.end()};
	}

	static std::set<int> JoinedLeafIds(QueryResults& qr) {
		std::set<int> ids;
		if (qr.Count() != 1) {
			ADD_FAILURE() << "Expected exactly one root item, got " << qr.Count();
			return ids;
		}

		auto rootIt = qr.begin();
		auto rootCtx = rootIt.GetJoinedContext();
		if (rootCtx.iterator.GetFieldsCount() != 1) {
			ADD_FAILURE() << "Expected exactly one joined field on root, got " << rootCtx.iterator.GetFieldsCount();
			return ids;
		}

		auto middleQr = rootCtx.iterator.At(0).ToQueryResults(rootCtx);
		for (const auto& middleIt : middleQr) {
			auto leafCtx = middleIt.GetJoinedContext();
			if (leafCtx.iterator.GetFieldsCount() != 1) {
				ADD_FAILURE() << "Expected exactly one nested joined field on middle, got " << leafCtx.iterator.GetFieldsCount();
				continue;
			}
			auto leafQr = leafCtx.iterator.At(0).ToQueryResults(leafCtx);
			for (auto leafIt : leafQr) {
				auto item = leafIt.GetItem(false);
				ids.emplace(item["id"].As<int>());
			}
		}
		return ids;
	}

	static constexpr std::string_view kOrdersNs = "nested_preselect_orders";
	static constexpr std::string_view kItemsNs = "nested_preselect_items";
	static constexpr std::string_view kManufacturersNs = "nested_preselect_manufacturers";
	static constexpr std::string_view kCategoriesNs = "nested_preselect_categories";

	enum class [[nodiscard]] OnConditionPreselect { Off, On };

	static std::string ItemsJoinField() { return fmt::format("inner_join {}", kItemsNs); }

	void DefineOrdersNamespaces() {
		rt.OpenNamespace(kOrdersNs);
		DefineNamespaceDataset(kOrdersNs, {IndexDeclaration{"id", "hash", "int", IndexOpts().PK(), 0},
										   IndexDeclaration{"item_id", "hash", "int", IndexOpts(), 0}});
		rt.OpenNamespace(kItemsNs);
		DefineNamespaceDataset(kItemsNs, {IndexDeclaration{"id", "hash", "int", IndexOpts().PK(), 0},
										  IndexDeclaration{"manufacturer_id", "hash", "int", IndexOpts(), 0},
										  IndexDeclaration{"category_id", "hash", "int", IndexOpts(), 0}});
		rt.OpenNamespace(kManufacturersNs);
		DefineNamespaceDataset(kManufacturersNs, {IndexDeclaration{"id", "hash", "int", IndexOpts().PK(), 0},
												  IndexDeclaration{"name", "hash", "string", IndexOpts(), 0}});
		rt.OpenNamespace(kCategoriesNs);
		DefineNamespaceDataset(kCategoriesNs, {IndexDeclaration{"id", "hash", "int", IndexOpts().PK(), 0},
											   IndexDeclaration{"name", "hash", "string", IndexOpts(), 0}});
		rt.UpsertJSON(kManufacturersNs, R"json({"id":100,"name":"acme"})json");
		rt.UpsertJSON(kCategoriesNs, R"json({"id":200,"name":"tools"})json");
	}

	void PrepareOrdersData() {
		DefineOrdersNamespaces();
		rt.UpsertJSON(kOrdersNs, R"json({"id":1,"item_id":10})json");
		rt.UpsertJSON(kOrdersNs, R"json({"id":2,"item_id":99})json");
		rt.UpsertJSON(kItemsNs, R"json({"id":10,"manufacturer_id":100,"category_id":200})json");
		rt.UpsertJSON(kItemsNs, R"json({"id":11,"manufacturer_id":100,"category_id":0})json");
	}

	void SetItemsOnConditionPreselect(OnConditionPreselect mode) {
		const bool enabled = mode == OnConditionPreselect::On;
		rt.UpsertJSON(kConfigNamespace, fmt::format(R"json({{"type":"namespaces","namespaces":[{{"namespace":"{}","join_cache_mode":"off",
						"min_preselect_size":{},"max_preselect_size":{},"max_preselect_part":{}}}]}})json",
													kItemsNs, enabled ? 1000 : 0, enabled ? 1000 : 0, enabled ? 0.1 : 0.0));
	}

	static const joins::NamespaceResults* ItemsJoinedResults(QueryResults& qr) {
		const auto& joined = qr.ToLocalQr().Joined();
		const auto itemsNsId = qr.GetJoinedNsId(0, 0);
		return itemsNsId < joined.size() ? &joined[itemsNsId] : nullptr;
	}

	static void ExpectSameItemsJoinedTotal(QueryResults& reference, QueryResults& optimized) {
		const auto* referenceItems = ItemsJoinedResults(reference);
		const auto* optimizedItems = ItemsJoinedResults(optimized);
		ASSERT_NE(referenceItems, nullptr);
		ASSERT_NE(optimizedItems, nullptr);
		EXPECT_EQ(optimizedItems->TotalItems(), referenceItems->TotalItems());
	}

	static void CheckOnConditionPreselect(const ParsedExplain& explain) {
		const auto* items = explain.Selector({ItemsJoinField()});
		ASSERT_NE(items, nullptr) << explain.Text();
		EXPECT_EQ((*items)["method"].As<std::string_view>(), "no_preselect") << explain.Text();
		const auto* insertion = explain.OnConditionInsertion(kItemsNs);
		ASSERT_NE(insertion, nullptr) << explain.Text();
		EXPECT_EQ((*insertion)["type"].As<std::string_view>(), "select") << explain.Text();
		EXPECT_TRUE((*insertion)["success"].As<bool>()) << explain.Text();
	}
};

// A middle row may satisfy "local condition OR nested INNER JOIN" even when the
// nested join itself has no match. Materializing joined data must not turn this
// expression into an unconditional AND over every child processor and every row.
TEST_F(NestedJoinApi, NestedLogicalOrDoesNotDropWholeParentBatch) {
	PrepareThreeLevelData();

	Query middle =
		Query(kMiddleNs).Where("id", CondEq, 11).Or().InnerJoin(Query(kLeafNs).Where("kind", CondEq, 1), "leaf_key", CondEq, "id");
	Query query = Query(kRootNs).InnerJoin(std::move(middle), "join_key", CondEq, "outer_key");

	auto qr = rt.Select(query);
	EXPECT_EQ(JoinedMiddleIds(qr), (std::set<int>{10, 11}));
}

TEST_F(NestedJoinApi, EmptyMergeResultKeepsJoinNamespaceContexts) {
	PrepareThreeLevelData();

	Query query = Query(kRootNs).InnerJoin(Query(kMiddleNs), "join_key", CondEq, "outer_key").Merge(Query(kLeafNs)).Limit(0);
	auto qr = rt.Select(query);
	EXPECT_EQ(qr.Count(), 0);
	EXPECT_EQ(qr.GetNamespacesCount(), 3);
}

TEST_F(NestedJoinApi, NestedJoinSubqueryOffsetDoesNotAffectPerItemSelect) {
	PrepareThreeLevelData();

	const std::set<int> kExpectedMiddle{10, 11};

	{
		Query middle = Query(kMiddleNs).Offset(2);
		auto flat = rt.Select(Query(kRootNs).InnerJoin(std::move(middle), "join_key", CondEq, "outer_key"));
		ASSERT_EQ(flat.Count(), 1);
		ASSERT_EQ(JoinedMiddleIds(flat), kExpectedMiddle) << "flat join must ignore subquery Offset in per-item Select";
	}

	Query middle = Query(kMiddleNs).Offset(2).InnerJoin(Query(kLeafNs), "leaf_key", CondEq, "id");
	auto nested = rt.Select(Query(kRootNs).InnerJoin(std::move(middle), "join_key", CondEq, "outer_key"));
	ASSERT_EQ(nested.Count(), 1);
	EXPECT_EQ(JoinedMiddleIds(nested), kExpectedMiddle) << "nested join must ignore subquery Offset in per-item Select "
														   "(Offset currently leaks from JoinedQuery copy into itemQuery; "
														   "PreSelect has Offset cleared, so the root row survives with empty joins)";
}

// Both queries have the same middle WHERE/ON part, but their nested predicates
// select different middle rows. A cache key which omits the nested query tree
// incorrectly reuses the first result for the second query.
TEST_F(NestedJoinApi, JoinCacheKeyIncludesNestedQueryTree) {
	PrepareThreeLevelData();
	TurnOnJoinCache(kMiddleNs);
	AwaitIndexOptimization(kMiddleNs);

	auto selectForLeafKind = [this](int kind) {
		Query middle = Query(kMiddleNs).InnerJoin(Query(kLeafNs).Where("kind", CondEq, kind), "leaf_key", CondEq, "id");
		return rt.Select(Query(kRootNs).InnerJoin(std::move(middle), "join_key", CondEq, "outer_key"));
	};

	auto kind1 = selectForLeafKind(1);
	ASSERT_EQ(JoinedMiddleIds(kind1), (std::set<int>{10}));
	// Ensure the first key has gone through both cache population and lookup.
	auto kind1Cached = selectForLeafKind(1);
	ASSERT_EQ(JoinedMiddleIds(kind1Cached), (std::set<int>{10}));

	auto kind2 = selectForLeafKind(2);
	EXPECT_EQ(JoinedMiddleIds(kind2), (std::set<int>{11}));
}

TEST_F(NestedJoinApi, JoinCacheReflectsNestedNamespaceUpdate) {
	PrepareThreeLevelData();
	TurnOnJoinCache(kMiddleNs);
	AwaitIndexOptimization(kMiddleNs);

	auto middle = Query(kMiddleNs).InnerJoin(Query(kLeafNs).Where("kind", CondEq, 1), "leaf_key", CondEq, "id");
	auto query = Query(kRootNs).InnerJoin(std::move(middle), "join_key", CondEq, "outer_key");

	for (int i = 0; i < 2; ++i) {
		auto warm = rt.Select(query);
		ASSERT_EQ(JoinedMiddleIds(warm), (std::set<int>{10}));
	}
	ASSERT_EQ(getMemStat(*rt.reindexer, kMiddleNs)["join_cache.items_count"].As<int64_t>(), 1);

	rt.UpsertJSON(kLeafNs, R"({"id":200,"kind":1})");

	const std::set<int> expected{10, 11};
	for (int i = 0; i < 3; ++i) {
		auto result = rt.Select(query);
		EXPECT_EQ(JoinedMiddleIds(result), expected);
	}
	EXPECT_EQ(getMemStat(*rt.reindexer, kMiddleNs)["join_cache.items_count"].As<int64_t>(), 2);

	auto explained = rt.Select(query.Explain());
	EXPECT_EQ(JoinedMiddleIds(explained), expected);
}

TEST_F(NestedJoinApi, JoinCacheBoundsPreselectVersionsAfterLeafUpdates) {
	PrepareThreeLevelData();
	// These rows qualify for the middle preselect but never join to the single root row.
	constexpr int kRows = 3072;
	for (int i = 0; i < kRows; ++i) {
		rt.UpsertJSON(kMiddleNs, fmt::format(R"({{"id":{},"outer_key":8,"leaf_key":100}})", i + 100));
	}
	TurnOnJoinCache(kMiddleNs);
	ASSERT_NO_FATAL_FAILURE(AwaitIndexOptimization(kMiddleNs));
	auto middle = Query(kMiddleNs).InnerJoin(Query(kLeafNs).Where("kind", CondEq, 1), "leaf_key", CondEq, "id");
	const auto query = Query(kRootNs).InnerJoin(std::move(middle), "join_key", CondEq, "outer_key");
	const auto check = [&](const std::set<int>& expected) {
		for (uint32_t i = 0; i <= kDefaultHitCountToCache; ++i) {
			auto result = rt.Select(query);
			ASSERT_EQ(JoinedMiddleIds(result), expected);
		}
	};
	ASSERT_NO_FATAL_FAILURE(check({10}));
	const auto first = getMemStat(*rt.reindexer, kMiddleNs);
	ASSERT_EQ(first["join_cache.items_count"].As<int64_t>(), 1);
	const auto entrySize = first["join_cache.total_size"].As<int64_t>();
	constexpr int64_t kMinSize = sizeof(joins::PreSelect) + kRows * sizeof(IdType);
	ASSERT_GE(entrySize, kMinSize);

	// Allow two versions with some slack for differences in ID buffer capacity.
	const auto budget = 2 * entrySize + entrySize / 2;
	rt.UpsertJSON(kConfigNamespace, fmt::format(R"({{"type":"namespaces","namespaces":[{{"namespace":"{}","join_cache_mode":"on",
			"cache":{{"joins_preselect_hit_to_cache":1,"joins_preselect_cache_size":{}}}}}]}})",
												kMiddleNs, budget));
	ASSERT_NO_FATAL_FAILURE(AwaitIndexOptimization(kMiddleNs));
	for (int version = 0; version < 4; ++version) {
		const int kind = version % 2 + 1;
		rt.UpsertJSON(kLeafNs, fmt::format(R"({{"id":200,"kind":{}}})", kind));
		ASSERT_NO_FATAL_FAILURE(check(kind == 1 ? std::set<int>{10, 11} : std::set<int>{10}));
		const auto stat = getMemStat(*rt.reindexer, kMiddleNs);
		const auto count = stat["join_cache.items_count"].As<int64_t>();
		ASSERT_GE(count, 1);
		ASSERT_LE(count, 2);
		EXPECT_GE(stat["join_cache.total_size"].As<int64_t>(), count * kMinSize);
		EXPECT_LE(stat["join_cache.total_size"].As<int64_t>(), budget);
	}
}

TEST_F(NestedJoinApi, JoinCacheReflectsDeepNamespaceChanges) {
	PrepareThreeLevelData();
	constexpr std::string_view deepestNs = "nested_regression_deepest";
	rt.OpenNamespace(deepestNs);
	DefineNamespaceDataset(
		deepestNs, {IndexDeclaration{"id", "hash", "int", IndexOpts().PK(), 0}, IndexDeclaration{"kind", "hash", "int", IndexOpts(), 0}});
	rt.UpsertJSON(deepestNs, R"({"id":100,"kind":1})");
	rt.UpsertJSON(deepestNs, R"({"id":200,"kind":2})");
	TurnOnJoinCache(kMiddleNs, "aggressive");
	AwaitIndexOptimization(kMiddleNs);

	auto leaf = Query(kLeafNs).InnerJoin(Query(deepestNs).Where("kind", CondEq, 1), "id", CondEq, "id");
	auto middle = Query(kMiddleNs).InnerJoin(std::move(leaf), "leaf_key", CondEq, "id");
	const auto query = Query(kRootNs).InnerJoin(std::move(middle), "join_key", CondEq, "outer_key");
	const auto check = [&](const std::set<int>& expected) {
		for (int i = 0; i < 3; ++i) {
			auto result = rt.Select(query);
			ASSERT_EQ(JoinedMiddleIds(result), expected);
		}
		auto explained = rt.Select(Query(query).Explain());
		EXPECT_EQ(JoinedMiddleIds(explained), expected);
	};
	ASSERT_NO_FATAL_FAILURE(check({10}));
	ASSERT_EQ(getMemStat(*rt.reindexer, kMiddleNs)["join_cache.items_count"].As<int64_t>(), 1);

	// Neither middle nor leaf changes: the cache must include deeper dependencies.
	rt.UpsertJSON(deepestNs, R"({"id":200,"kind":1})");
	ASSERT_NO_FATAL_FAILURE(check({10, 11}));
	EXPECT_EQ(getMemStat(*rt.reindexer, kMiddleNs)["join_cache.items_count"].As<int64_t>(), 2);

	ASSERT_EQ(rt.Delete(Query(deepestNs).Where("id", CondEq, 100)), 1);
	ASSERT_NO_FATAL_FAILURE(check({11}));
	rt.UpsertJSON(deepestNs, R"({"id":100,"kind":1})");
	ASSERT_NO_FATAL_FAILURE(check({10, 11}));
}

TEST_F(NestedJoinApi, JoinPreselectCachePreservesNestedJoinedPayload) {
	PrepareThreeLevelData();
	TurnOnJoinCache(kMiddleNs);
	rt.EnablePerfStats(*rt.reindexer);
	AwaitIndexOptimization(kMiddleNs);

	auto middle = Query(kMiddleNs).InnerJoin(Query(kLeafNs), "leaf_key", CondEq, "id");
	const auto query = Query(kRootNs).InnerJoin(std::move(middle), "join_key", CondEq, "outer_key");
	const std::set<int> kExpectedMiddle{10, 11};
	const std::set<int> kExpectedLeaf{100, 200};

	// Warm up the preselect cache, then check that a cache hit still materializes both JOIN levels.
	for (int i = 0; i < 3; ++i) {
		SCOPED_TRACE(i);
		auto qr = rt.Select(query);
		ASSERT_EQ(JoinedMiddleIds(qr), kExpectedMiddle);
		ASSERT_EQ(JoinedLeafIds(qr), kExpectedLeaf);
	}
	expectJoinCacheHit(kMiddleNs);
}

TEST_F(NestedJoinApi, OnConditionPreselectKeepsNestedJoinedItemsInTheirNamespace) {
	PrepareOrdersData();

	const auto query = Query(kOrdersNs)
						   .InnerJoin(Query(kItemsNs)
										  .InnerJoin(Query(kManufacturersNs), "manufacturer_id", CondEq, "id")
										  .InnerJoin(Query(kCategoriesNs), "category_id", CondEq, "id")
										  .Sort("id", SortOrder::Asc),
									  "item_id", CondEq, "id")
						   .Explain();
	const std::vector<std::string> expected{fmt::format(
		R"json({{"id":1,"item_id":10,"joined_{}":[{{"id":10,"manufacturer_id":100,"category_id":200,"joined_{}":[{{"id":100,"name":"acme"}}],"joined_{}":[{{"id":200,"name":"tools"}}]}}]}})json",
		kItemsNs, kManufacturersNs, kCategoriesNs)};

	SetItemsOnConditionPreselect(OnConditionPreselect::Off);
	auto reference = rt.Select(query);
	EXPECT_EQ(rt.GetSerializedQrItems(reference), expected);

	SetItemsOnConditionPreselect(OnConditionPreselect::On);
	auto optimized = rt.Select(query);
	CheckOnConditionPreselect(ParsedExplain{optimized});
	EXPECT_EQ(rt.GetSerializedQrItems(optimized), expected);
	ExpectSameItemsJoinedTotal(reference, optimized);
}

TEST_F(NestedJoinApi, OnConditionPreselectDoesNotLeakNestedJoinedItemsToNotJoinedRows) {
	PrepareOrdersData();
	const IdType notJoinedItemRowId = RowIdOf(kItemsNs, 11);
	ASSERT_EQ(RowIdOf(kOrdersNs, 2), notJoinedItemRowId);

	const auto query =
		Query(kOrdersNs)
			.Where("id", CondEq, 2)
			.Or()
			.InnerJoin(Query(kItemsNs).InnerJoin(Query(kManufacturersNs), "manufacturer_id", CondEq, "id").Sort("id", SortOrder::Asc),
					   "item_id", CondEq, "id")
			.Sort("id", SortOrder::Asc)
			.Explain();
	const std::vector<std::string> expected{
		fmt::format(
			R"json({{"id":1,"item_id":10,"joined_{}":[{{"id":10,"manufacturer_id":100,"category_id":200,"joined_{}":[{{"id":100,"name":"acme"}}]}}]}})json",
			kItemsNs, kManufacturersNs),
		R"json({"id":2,"item_id":99})json"};

	SetItemsOnConditionPreselect(OnConditionPreselect::Off);
	auto reference = rt.Select(query);
	EXPECT_EQ(rt.GetSerializedQrItems(reference), expected);

	SetItemsOnConditionPreselect(OnConditionPreselect::On);
	auto optimized = rt.Select(query);
	CheckOnConditionPreselect(ParsedExplain{optimized});
	EXPECT_EQ(rt.GetSerializedQrItems(optimized), expected);
	const auto* optimizedItems = ItemsJoinedResults(optimized);
	ASSERT_NE(optimizedItems, nullptr);
	EXPECT_EQ(joins::ItemIterator(optimizedItems, notJoinedItemRowId).GetItemsCount(), 0);
	ExpectSameItemsJoinedTotal(reference, optimized);
}

TEST_F(NestedJoinApi, OnConditionPreselectDoesNotRunNestedLeftJoins) {
	DefineOrdersNamespaces();
	rt.UpsertJSON(kOrdersNs, R"json({"id":1,"item_id":10})json");
	rt.UpsertJSON(kOrdersNs, R"json({"id":2,"item_id":10})json");
	rt.UpsertJSON(kItemsNs, R"json({"id":10,"manufacturer_id":100})json");
	rt.UpsertJSON(kItemsNs, R"json({"id":11,"manufacturer_id":100})json");

	const auto query =
		Query(kOrdersNs)
			.InnerJoin(Query(kItemsNs).LeftJoin(Query(kManufacturersNs), "manufacturer_id", CondEq, "id").Sort("id", SortOrder::Asc),
					   "item_id", CondEq, "id")
			.Explain();
	const auto leftJoinField = fmt::format("left_join {}", kManufacturersNs);

	SetItemsOnConditionPreselect(OnConditionPreselect::Off);
	auto reference = rt.Select(query);
	const ParsedExplain referenceExplain{reference};
	const auto* referenceLeftJoin = referenceExplain.Selector({ItemsJoinField(), leftJoinField});
	ASSERT_NE(referenceLeftJoin, nullptr) << referenceExplain.Text();
	EXPECT_EQ((*referenceLeftJoin)["selects_count"].As<int>(), 1) << referenceExplain.Text();

	SetItemsOnConditionPreselect(OnConditionPreselect::On);
	auto optimized = rt.Select(query);
	const ParsedExplain optimizedExplain{optimized};
	CheckOnConditionPreselect(optimizedExplain);
	EXPECT_EQ(rt.GetSerializedQrItems(optimized), rt.GetSerializedQrItems(reference)) << optimizedExplain.Text();
	const auto* optimizedLeftJoin = optimizedExplain.Selector({ItemsJoinField(), leftJoinField});
	ASSERT_NE(optimizedLeftJoin, nullptr) << optimizedExplain.Text();
	EXPECT_EQ((*optimizedLeftJoin)["selects_count"].As<int>(), 1) << optimizedExplain.Text();
	const auto* onConditionLeftJoin = optimizedExplain.OnConditionSelector(kItemsNs, leftJoinField);
	ASSERT_NE(onConditionLeftJoin, nullptr) << optimizedExplain.Text();
	EXPECT_EQ((*onConditionLeftJoin)["selects_count"].As<int>(-1), 0) << optimizedExplain.Text();
	ExpectSameItemsJoinedTotal(reference, optimized);
}

TEST_F(NestedJoinApi, OnConditionPreselectExplainComesFromJoinedRowsSelect) {
	static constexpr std::string_view kCountriesNs = "nested_preselect_countries";
	constexpr int kManufacturers = joins::PreSelect::MaxIterationsForValuesOptimization + 1;
	DefineOrdersNamespaces();
	rt.AddIndex(kItemsNs, {"grp", {"grp"}, "hash", "int", IndexOpts()});
	rt.AddIndex(kManufacturersNs, {"grp", {"grp"}, "hash", "int", IndexOpts()});
	rt.AddIndex(kManufacturersNs, {"country_id", {"country_id"}, "hash", "int", IndexOpts()});
	rt.OpenNamespace(kCountriesNs);
	DefineNamespaceDataset(kCountriesNs, {IndexDeclaration{"id", "hash", "int", IndexOpts().PK(), 0},
										  IndexDeclaration{"name", "hash", "string", IndexOpts(), 0}});
	rt.UpsertJSON(kOrdersNs, R"json({"id":1,"item_id":10})json");
	rt.UpsertJSON(kOrdersNs, R"json({"id":2,"item_id":10})json");
	rt.UpsertJSON(kItemsNs, R"json({"id":10,"grp":1})json");
	rt.UpsertJSON(kItemsNs, R"json({"id":11,"grp":1})json");
	rt.UpsertJSON(kCountriesNs, R"json({"id":1,"name":"us"})json");
	for (int id = 1; id <= kManufacturers; ++id) {
		rt.UpsertJSON(kManufacturersNs, fmt::format(R"json({{"id":{},"grp":1,"country_id":1}})json", id));
	}

	const auto query =
		Query(kOrdersNs)
			.InnerJoin(
				Query(kItemsNs)
					.InnerJoin(Query(kManufacturersNs).LeftJoin(Query(kCountriesNs), "country_id", CondEq, "id").Sort("id", SortOrder::Asc),
							   "grp", CondEq, "grp")
					.Sort("id", SortOrder::Asc),
				"item_id", CondEq, "id")
			.Explain();
	const auto manufacturersField = fmt::format("inner_join {}", kManufacturersNs);
	const auto countriesField = fmt::format("left_join {}", kCountriesNs);

	SetItemsOnConditionPreselect(OnConditionPreselect::Off);
	auto reference = rt.Select(query);
	const ParsedExplain referenceExplain{reference};
	const auto* referenceCountries = referenceExplain.Selector({ItemsJoinField(), manufacturersField, countriesField});
	ASSERT_NE(referenceCountries, nullptr) << referenceExplain.Text();
	EXPECT_EQ((*referenceCountries)["selects_count"].As<int>(), kManufacturers) << referenceExplain.Text();

	SetItemsOnConditionPreselect(OnConditionPreselect::On);
	auto optimized = rt.Select(query);
	const ParsedExplain optimizedExplain{optimized};
	CheckOnConditionPreselect(optimizedExplain);
	EXPECT_EQ(rt.GetSerializedQrItems(optimized), rt.GetSerializedQrItems(reference)) << optimizedExplain.Text();
	const auto* optimizedCountries = optimizedExplain.Selector({ItemsJoinField(), manufacturersField, countriesField});
	ASSERT_NE(optimizedCountries, nullptr) << optimizedExplain.Text();
	EXPECT_EQ((*optimizedCountries)["selects_count"].As<int>(), kManufacturers) << optimizedExplain.Text();
}

TEST_F(NestedJoinApi, ExplainSelectComesFromJoinedRowsSelectAfterOffset) {
	DefineOrdersNamespaces();
	rt.UpsertJSON(kOrdersNs, R"json({"id":1,"item_id":10})json");
	rt.UpsertJSON(kOrdersNs, R"json({"id":2,"item_id":11})json");
	rt.UpsertJSON(kItemsNs, R"json({"id":10,"manufacturer_id":100})json");
	rt.UpsertJSON(kItemsNs, R"json({"id":11,"manufacturer_id":100})json");
	SetItemsOnConditionPreselect(OnConditionPreselect::Off);

	auto qr = rt.Select(
		Query(kOrdersNs)
			.InnerJoin(Query(kItemsNs).LeftJoin(Query(kManufacturersNs), "manufacturer_id", CondEq, "id").Sort("id", SortOrder::Asc),
					   "item_id", CondEq, "id")
			.Offset(1)
			.Explain());
	ASSERT_EQ(qr.Count(), 1);
	const ParsedExplain explain{qr};
	const auto* manufacturers = explain.Selector({ItemsJoinField(), fmt::format("left_join {}", kManufacturersNs)});
	ASSERT_NE(manufacturers, nullptr) << explain.Text();
	EXPECT_EQ((*manufacturers)["selects_count"].As<int>(), 1) << explain.Text();
}

TEST_F(NestedJoinApi, ExplainSelectComesFromJoinedRowsSelectAfterEmptySelect) {
	DefineOrdersNamespaces();
	rt.UpsertJSON(kOrdersNs, R"json({"id":1,"item_id":99})json");
	rt.UpsertJSON(kOrdersNs, R"json({"id":2,"item_id":10})json");
	rt.UpsertJSON(kItemsNs, R"json({"id":10,"manufacturer_id":100})json");
	SetItemsOnConditionPreselect(OnConditionPreselect::Off);

	auto qr = rt.Select(
		Query(kOrdersNs)
			.InnerJoin(Query(kItemsNs).LeftJoin(Query(kManufacturersNs), "manufacturer_id", CondEq, "id").Sort("id", SortOrder::Asc),
					   "item_id", CondEq, "id")
			.Explain());
	EXPECT_EQ(
		rt.GetSerializedQrItems(qr),
		std::vector<std::string>{fmt::format(
			R"json({{"id":2,"item_id":10,"joined_{}":[{{"id":10,"manufacturer_id":100,"joined_{}":[{{"id":100,"name":"acme"}}]}}]}})json",
			kItemsNs, kManufacturersNs)});
	const ParsedExplain explain{qr};
	const auto* manufacturers = explain.Selector({ItemsJoinField(), fmt::format("left_join {}", kManufacturersNs)});
	ASSERT_NE(manufacturers, nullptr) << explain.Text();
	EXPECT_EQ((*manufacturers)["selects_count"].As<int>(), 1) << explain.Text();
}

TEST_F(NestedJoinApi, ExplainSelectIsKeptForJoinWithoutJoinedItems) {
	PrepareOrdersData();

	auto qr = rt.Select(
		Query(kOrdersNs)
			.InnerJoin(Query(kItemsNs).InnerJoin(Query(kManufacturersNs), "manufacturer_id", CondEq, "id"), "item_id", CondEq, "id")
			.Limit(0)
			.ReqTotal()
			.Explain());
	EXPECT_EQ(qr.Count(), 0);
	EXPECT_EQ(qr.TotalCount(), 1);
	const ParsedExplain explain{qr};
	const auto* items = explain.Selector({ItemsJoinField()});
	ASSERT_NE(items, nullptr) << explain.Text();
	EXPECT_FALSE((*items)["explain_select"].isEmpty()) << explain.Text();
}

TEST_F(NestedJoinApi, MultiColumnSortWithOffsetKeepsNestedJoinedItems) {
	DefineOrdersNamespaces();
	rt.AddIndex(kOrdersNs, {"grp", {"grp"}, "tree", "int", IndexOpts()});
	rt.UpsertJSON(kOrdersNs, R"json({"id":1,"grp":1,"item_id":10})json");
	rt.UpsertJSON(kOrdersNs, R"json({"id":2,"grp":2,"item_id":11})json");
	rt.UpsertJSON(kOrdersNs, R"json({"id":3,"grp":2,"item_id":12})json");
	rt.UpsertJSON(kItemsNs, R"json({"id":12,"manufacturer_id":100})json");
	rt.UpsertJSON(kItemsNs, R"json({"id":10,"manufacturer_id":100})json");
	rt.UpsertJSON(kItemsNs, R"json({"id":11,"manufacturer_id":100})json");
	AwaitIndexOptimization(kOrdersNs);
	ASSERT_NE(RowIdOf(kOrdersNs, 2), RowIdOf(kItemsNs, 11));

	const auto orderJson = [](int id, int grp, int itemId) {
		return fmt::format(
			R"json({{"id":{0},"grp":{1},"item_id":{2},"joined_{3}":[{{"id":{2},"manufacturer_id":100,"joined_{4}":[{{"id":100,"name":"acme"}}]}}]}})json",
			id, grp, itemId, kItemsNs, kManufacturersNs);
	};
	struct {
		unsigned offset;
		std::string expected;
		int notJoinedItemId;
	} const cases[] = {
		{.offset = 2, .expected = orderJson(2, 2, 11), .notJoinedItemId = 10},
		{.offset = 0, .expected = orderJson(1, 1, 10), .notJoinedItemId = 11},
	};
	for (const auto& c : cases) {
		SCOPED_TRACE(fmt::format("offset {}", c.offset));
		auto qr = rt.Select(
			Query(kOrdersNs)
				.InnerJoin(Query(kItemsNs).InnerJoin(Query(kManufacturersNs), "manufacturer_id", CondEq, "id"), "item_id", CondEq, "id")
				.Sort("grp", SortOrder::Asc)
				.Sort("id", SortOrder::Desc)
				.Offset(c.offset)
				.Limit(1));
		EXPECT_EQ(rt.GetSerializedQrItems(qr), std::vector<std::string>{c.expected});
		const auto* items = ItemsJoinedResults(qr);
		ASSERT_NE(items, nullptr);
		EXPECT_EQ(joins::ItemIterator(items, RowIdOf(kItemsNs, c.notJoinedItemId)).GetItemsCount(), 0);
	}
}

TEST_F(NestedJoinApi, MultiColumnSortWithOffsetChangesKeyOnUnmatchedRow) {
	DefineOrdersNamespaces();
	rt.AddIndex(kOrdersNs, {"grp", {"grp"}, "tree", "int", IndexOpts()});
	rt.AddIndex(kItemsNs, {"max_grp", {"max_grp"}, "hash", "int", IndexOpts()});
	rt.UpsertJSON(kItemsNs, R"json({"id":10,"manufacturer_id":100,"max_grp":5})json");
	rt.UpsertJSON(kItemsNs, R"json({"id":11,"manufacturer_id":100,"max_grp":5})json");
	rt.UpsertJSON(kItemsNs, R"json({"id":12,"manufacturer_id":100,"max_grp":5})json");
	rt.UpsertJSON(kItemsNs, R"json({"id":13,"manufacturer_id":100,"max_grp":1})json");

	const auto itemsQuery = [] { return Query(kItemsNs).InnerJoin(Query(kManufacturersNs), "manufacturer_id", CondEq, "id"); };
	const auto orderJson = [](int id, int grp, int itemId) {
		return fmt::format(
			R"json({{"id":{0},"grp":{1},"item_id":{2},"flag":1,"joined_{3}":[{{"id":{2},"manufacturer_id":100,"max_grp":5,"joined_{4}":[{{"id":100,"name":"acme"}}]}}]}})json",
			id, grp, itemId, kItemsNs, kManufacturersNs);
	};
	struct {
		std::string_view name;
		std::string_view unmatchedOrder;
		Query query;
	} const variants[] = {
		{.name = "row without joined item",
		 .unmatchedOrder = R"json({"id":2,"grp":2,"item_id":99,"flag":1})json",
		 .query = Query(kOrdersNs).InnerJoin(itemsQuery(), "item_id", CondEq, "id")},
		{.name = "row fails join condition",
		 .unmatchedOrder = R"json({"id":2,"grp":2,"item_id":13,"flag":1})json",
		 .query = Query(kOrdersNs)
					  .Join(InnerJoin, itemsQuery())
					  .OpenBracket()
					  .On("item_id", CondEq, "id")
					  .On("grp", CondLe, "max_grp")
					  .CloseBracket()},
		{.name = "row fails where",
		 .unmatchedOrder = R"json({"id":2,"grp":2,"item_id":11,"flag":0})json",
		 .query = Query(kOrdersNs).InnerJoin(itemsQuery(), "item_id", CondEq, "id").Where("flag", CondEq, 1)},
	};
	struct {
		unsigned offset;
		std::string expected;
	} const cases[] = {{.offset = 1, .expected = orderJson(3, 2, 11)}, {.offset = 2, .expected = orderJson(4, 3, 12)}};
	for (const auto& v : variants) {
		rt.UpsertJSON(kOrdersNs, R"json({"id":1,"grp":1,"item_id":10,"flag":1})json");
		rt.UpsertJSON(kOrdersNs, v.unmatchedOrder);
		rt.UpsertJSON(kOrdersNs, R"json({"id":3,"grp":2,"item_id":11,"flag":1})json");
		rt.UpsertJSON(kOrdersNs, R"json({"id":4,"grp":3,"item_id":12,"flag":1})json");
		AwaitIndexOptimization(kOrdersNs);
		for (auto preselect : {OnConditionPreselect::On, OnConditionPreselect::Off}) {
			SetItemsOnConditionPreselect(preselect);
			for (const auto& c : cases) {
				SCOPED_TRACE(fmt::format("{}, preselect {}, offset {}", v.name, preselect == OnConditionPreselect::On, c.offset));
				auto qr =
					rt.Select(Query(v.query).Sort("grp", SortOrder::Asc).Sort("id", SortOrder::Asc).Offset(c.offset).Limit(1).ReqTotal());
				EXPECT_EQ(rt.GetSerializedQrItems(qr), std::vector<std::string>{c.expected});
				EXPECT_EQ(qr.TotalCount(), 3);
			}
		}
	}
}

TEST_F(NestedJoinApi, MultiColumnSortComparesFirstKeyWithCollate) {
	DefineOrdersNamespaces();
	rt.AddIndex(kOrdersNs, {"code", {"code"}, "tree", "string", IndexOpts().SetCollateMode(CollateASCII)});
	rt.UpsertJSON(kOrdersNs, R"json({"id":1,"code":"a","item_id":10})json");
	rt.UpsertJSON(kOrdersNs, R"json({"id":2,"code":"A","item_id":10})json");
	rt.UpsertJSON(kOrdersNs, R"json({"id":3,"code":"a","item_id":10})json");
	rt.UpsertJSON(kOrdersNs, R"json({"id":4,"code":"b","item_id":10})json");
	rt.UpsertJSON(kItemsNs, R"json({"id":10,"manufacturer_id":100})json");
	AwaitIndexOptimization(kOrdersNs);

	struct {
		std::string_view name;
		Query query;
		std::string joinedItems;
	} const variants[] = {
		{.name = "without join", .query = Query(kOrdersNs), .joinedItems = ""},
		{.name = "inner join",
		 .query = Query(kOrdersNs).InnerJoin(Query(kItemsNs).InnerJoin(Query(kManufacturersNs), "manufacturer_id", CondEq, "id"), "item_id",
											 CondEq, "id"),
		 .joinedItems = fmt::format(R"json(,"joined_{}":[{{"id":10,"manufacturer_id":100,"joined_{}":[{{"id":100,"name":"acme"}}]}}])json",
									kItemsNs, kManufacturersNs)},
	};
	struct {
		unsigned offset;
		int id;
		std::string_view code;
	} const cases[] = {{.offset = 1, .id = 2, .code = "A"}, {.offset = 2, .id = 1, .code = "a"}};
	for (const auto& v : variants) {
		for (const auto& c : cases) {
			SCOPED_TRACE(fmt::format("{}, offset {}", v.name, c.offset));
			auto qr = rt.Select(Query(v.query).Sort("code", SortOrder::Asc).Sort("id", SortOrder::Desc).Offset(c.offset).Limit(1));
			EXPECT_EQ(rt.GetSerializedQrItems(qr), std::vector<std::string>{fmt::format(R"json({{"id":{},"code":"{}","item_id":10{}}})json",
																						c.id, c.code, v.joinedItems)});
		}
	}
}

TEST_F(NestedJoinApi, MultiColumnSortWithOffsetSkipsNotMatchedRowsAtFirstKeyBoundary) {
	DefineOrdersNamespaces();
	rt.AddIndex(kOrdersNs, {"grp", {"grp"}, "tree", "int", IndexOpts()});
	struct {
		int id;
		int grp;
		int itemId;
		int flag;
	} const orders[] = {
		{.id = 1, .grp = 1, .itemId = 10, .flag = 1},  {.id = 2, .grp = 2, .itemId = 99, .flag = 1},
		{.id = 3, .grp = 2, .itemId = 11, .flag = 1},  {.id = 4, .grp = 3, .itemId = 12, .flag = 1},
		{.id = 5, .grp = 3, .itemId = 10, .flag = 0},  {.id = 6, .grp = 4, .itemId = 10, .flag = 1},
		{.id = 7, .grp = 4, .itemId = 11, .flag = 0},  {.id = 8, .grp = 5, .itemId = 98, .flag = 1},
		{.id = 9, .grp = 5, .itemId = 12, .flag = 1},  {.id = 10, .grp = 6, .itemId = 11, .flag = 0},
		{.id = 11, .grp = 7, .itemId = 10, .flag = 1}, {.id = 12, .grp = 7, .itemId = 97, .flag = 0},
	};
	for (const auto& o : orders) {
		rt.UpsertJSON(kOrdersNs, fmt::format(R"json({{"id":{},"grp":{},"item_id":{},"flag":{}}})json", o.id, o.grp, o.itemId, o.flag));
	}
	rt.UpsertJSON(kItemsNs, R"json({"id":10,"manufacturer_id":100})json");
	rt.UpsertJSON(kItemsNs, R"json({"id":11,"manufacturer_id":100})json");
	rt.UpsertJSON(kItemsNs, R"json({"id":12,"manufacturer_id":100})json");
	AwaitIndexOptimization(kOrdersNs);

	const auto itemsJoin = Query(kItemsNs).InnerJoin(Query(kManufacturersNs), "manufacturer_id", CondEq, "id");
	struct {
		std::string_view name;
		Query query;
	} const variants[] = {
		{.name = "inner join", .query = Query(kOrdersNs).InnerJoin(Query(itemsJoin), "item_id", CondEq, "id")},
		{.name = "inner join and not indexed where",
		 .query = Query(kOrdersNs).Where("flag", CondEq, 1).InnerJoin(Query(itemsJoin), "item_id", CondEq, "id")},
		{.name = "left join and not indexed where",
		 .query = Query(kOrdersNs).Where("flag", CondEq, 1).LeftJoin(Query(itemsJoin), "item_id", CondEq, "id")},
		{.name = "not indexed where", .query = Query(kOrdersNs).Where("flag", CondEq, 1)},
	};
	for (const auto mode : {OnConditionPreselect::Off, OnConditionPreselect::On}) {
		SetItemsOnConditionPreselect(mode);
		for (const auto& v : variants) {
			for (const auto firstOrder : {SortOrder::Asc, SortOrder::Desc}) {
				for (const auto secondOrder : {SortOrder::Asc, SortOrder::Desc}) {
					const auto sorted = Query(v.query).Sort("grp", firstOrder).Sort("id", secondOrder);
					auto referenceQr = rt.Select(sorted);
					const auto reference = rt.GetSerializedQrItems(referenceQr);
					ASSERT_GT(reference.size(), 3u);
					for (unsigned offset = 0; offset <= reference.size(); ++offset) {
						for (unsigned limit = 1; offset + limit <= reference.size() + 1; ++limit) {
							SCOPED_TRACE(fmt::format("{}, {} on-condition preselect, grp {}, id {}, offset {}, limit {}", v.name,
													 mode == OnConditionPreselect::On ? "with" : "without",
													 firstOrder == SortOrder::Asc ? "asc" : "desc",
													 secondOrder == SortOrder::Asc ? "asc" : "desc", offset, limit));
							auto qr = rt.Select(Query(sorted).Offset(offset).Limit(limit));
							const auto begin = reference.begin() + offset;
							const auto end = reference.begin() + std::min<size_t>(offset + limit, reference.size());
							EXPECT_EQ(rt.GetSerializedQrItems(qr), std::vector<std::string>(begin, end));
						}
					}
				}
			}
		}
	}
}

TEST_F(NestedJoinApi, RowsAfterLimitDoNotGetNestedJoinedItems) {
	DefineOrdersNamespaces();
	rt.UpsertJSON(kOrdersNs, R"json({"id":1,"item_id":10})json");
	rt.UpsertJSON(kOrdersNs, R"json({"id":2,"item_id":11})json");
	rt.UpsertJSON(kItemsNs, R"json({"id":10,"manufacturer_id":100})json");
	rt.UpsertJSON(kItemsNs, R"json({"id":11,"manufacturer_id":100})json");
	SetItemsOnConditionPreselect(OnConditionPreselect::Off);

	auto qr = rt.Select(
		Query(kOrdersNs)
			.InnerJoin(Query(kItemsNs).InnerJoin(Query(kManufacturersNs), "manufacturer_id", CondEq, "id").Sort("id", SortOrder::Asc),
					   "item_id", CondEq, "id")
			.Limit(1)
			.ReqTotal());
	EXPECT_EQ(qr.TotalCount(), 2);
	EXPECT_EQ(
		rt.GetSerializedQrItems(qr),
		std::vector<std::string>{fmt::format(
			R"json({{"id":1,"item_id":10,"joined_{}":[{{"id":10,"manufacturer_id":100,"joined_{}":[{{"id":100,"name":"acme"}}]}}]}})json",
			kItemsNs, kManufacturersNs)});
	const auto* items = ItemsJoinedResults(qr);
	ASSERT_NE(items, nullptr);
	EXPECT_EQ(joins::ItemIterator(items, RowIdOf(kItemsNs, 11)).GetItemsCount(), 0);
	EXPECT_EQ(items->TotalItems(), 1);
}

TEST_F(NestedJoinApi, RowsAfterLimitDoNotGetDeepJoinedItems) {
	static constexpr std::string_view kCountriesNs = "nested_preselect_countries";
	DefineOrdersNamespaces();
	rt.AddIndex(kManufacturersNs, {"country_id", {"country_id"}, "hash", "int", IndexOpts()});
	rt.OpenNamespace(kCountriesNs);
	DefineNamespaceDataset(kCountriesNs, {IndexDeclaration{"id", "hash", "int", IndexOpts().PK(), 0},
										  IndexDeclaration{"name", "hash", "string", IndexOpts(), 0}});
	rt.UpsertJSON(kOrdersNs, R"json({"id":1,"item_id":10})json");
	rt.UpsertJSON(kOrdersNs, R"json({"id":2,"item_id":11})json");
	rt.UpsertJSON(kItemsNs, R"json({"id":10,"manufacturer_id":100})json");
	rt.UpsertJSON(kItemsNs, R"json({"id":11,"manufacturer_id":101})json");
	rt.UpsertJSON(kManufacturersNs, R"json({"id":100,"name":"acme","country_id":1})json");
	rt.UpsertJSON(kManufacturersNs, R"json({"id":101,"name":"globex","country_id":1})json");
	rt.UpsertJSON(kCountriesNs, R"json({"id":1,"name":"us"})json");

	const std::vector<std::string> expected{fmt::format(
		R"json({{"id":1,"item_id":10,"joined_{}":[{{"id":10,"manufacturer_id":100,"joined_{}":[{{"id":100,"name":"acme","country_id":1,"joined_{}":[{{"id":1,"name":"us"}}]}}]}}]}})json",
		kItemsNs, kManufacturersNs, kCountriesNs)};
	struct {
		JoinType countriesJoin;
		std::string manufacturersSort;
	} const cases[] = {
		{.countriesJoin = JoinType::LeftJoin, .manufacturersSort = "id"},
		{.countriesJoin = JoinType::InnerJoin, .manufacturersSort = fmt::format("{}.id", kCountriesNs)},
	};
	for (const auto& c : cases) {
		const auto query = Query(kOrdersNs)
							   .InnerJoin(Query(kItemsNs)
											  .InnerJoin(Query(kManufacturersNs)
															 .Join(c.countriesJoin, Query(kCountriesNs), OpAnd, "country_id", CondEq, "id")
															 .Sort(c.manufacturersSort, SortOrder::Asc),
														 "manufacturer_id", CondEq, "id")
											  .Sort("id", SortOrder::Asc),
										  "item_id", CondEq, "id")
							   .Limit(1)
							   .ReqTotal()
							   .Explain();
		for (const auto mode : {OnConditionPreselect::Off, OnConditionPreselect::On}) {
			SCOPED_TRACE(fmt::format("{}, manufacturers sorted by {}, {} on-condition preselect",
									 c.countriesJoin == JoinType::LeftJoin ? "left join" : "inner join", c.manufacturersSort,
									 mode == OnConditionPreselect::On ? "with" : "without"));
			SetItemsOnConditionPreselect(mode);
			auto qr = rt.Select(query);
			if (mode == OnConditionPreselect::On) {
				CheckOnConditionPreselect(ParsedExplain{qr});
			}
			EXPECT_EQ(qr.TotalCount(), 2);
			EXPECT_EQ(rt.GetSerializedQrItems(qr), expected);
			const auto& joined = qr.ToLocalQr().Joined();
			const auto manufacturersNsId = qr.GetJoinedNsId(qr.GetJoinedNsId(0, 0), 0);
			ASSERT_LT(manufacturersNsId, joined.size());
			const auto& manufacturers = joined[manufacturersNsId];
			EXPECT_EQ(joins::ItemIterator(&manufacturers, RowIdOf(kManufacturersNs, 101)).GetItemsCount(), 0);
			EXPECT_EQ(manufacturers.TotalItems(), 1);
		}
	}
}

TEST_F(NestedJoinApi, JoinSortedByNestedJoinedField) {
	PrepareThreeLevelData();
	rt.UpsertJSON(kRootNs, R"json({"id":2,"join_key":8})json");
	rt.UpsertJSON(kMiddleNs, R"json({"id":12,"outer_key":8,"leaf_key":100})json");
	rt.UpsertJSON(kMiddleNs, R"json({"id":13,"outer_key":8,"leaf_key":200})json");
	rt.UpsertJSON(kRootNs, R"json({"id":3,"join_key":7})json");
	const auto rootJson = [](int id, int joinKey, int kind2MiddleId, int kind1MiddleId) {
		return fmt::format(
			R"json({{"id":{0},"join_key":{1},"joined_{4}":[{{"id":{2},"outer_key":{1},"leaf_key":200,"joined_{5}":[{{"id":200,"kind":2}}]}},{{"id":{3},"outer_key":{1},"leaf_key":100,"joined_{5}":[{{"id":100,"kind":1}}]}}]}})json",
			id, joinKey, kind2MiddleId, kind1MiddleId, kMiddleNs, kLeafNs);
	};
	const auto root1 = rootJson(1, 7, 11, 10);
	const auto root2 = rootJson(2, 8, 13, 12);
	const auto root3 = rootJson(3, 7, 11, 10);
	struct {
		unsigned offset;
		unsigned limit;
		std::vector<std::string> expected;
	} const cases[] = {
		{.offset = 0, .limit = QueryEntry::kDefaultLimit, .expected = {root1, root2, root3}},
		{.offset = 0, .limit = 0, .expected = {}},
		{.offset = 1, .limit = 1, .expected = {root2}},
		{.offset = 0, .limit = 1, .expected = {root1}},
	};
	const auto checkSorts = [&](std::optional<std::string_view> leadingSort) {
		for (const auto& sort : {fmt::format("{}.kind", kLeafNs), fmt::format("{}.kind * 2", kLeafNs)}) {
			for (const auto& c : cases) {
				SCOPED_TRACE(
					fmt::format("leading sort {}, sort {}, offset {}, limit {}", leadingSort.value_or("-"), sort, c.offset, c.limit));
				Query middle = Query(kMiddleNs).InnerJoin(Query(kLeafNs), "leaf_key", CondEq, "id");
				if (leadingSort) {
					middle.Sort(std::string{*leadingSort}, SortOrder::Desc);
				}
				middle.Sort(sort, SortOrder::Desc);
				QueryResults qr;
				const auto err = rt.SelectErr(
					Query(kRootNs).InnerJoin(std::move(middle), "join_key", CondEq, "outer_key").Offset(c.offset).Limit(c.limit).ReqTotal(),
					qr);
				EXPECT_TRUE(err.ok()) << err.what();
				if (!err.ok()) {
					continue;
				}
				EXPECT_EQ(rt.GetSerializedQrItems(qr), c.expected);
				EXPECT_EQ(qr.TotalCount(), 3);
				const auto& joined = qr.ToLocalQr().Joined();
				const auto middleNsId = qr.GetJoinedNsId(0, 0);
				EXPECT_EQ(middleNsId < joined.size() ? joined[middleNsId].TotalItems() : 0, 2 * c.expected.size());
			}
		}
	};
	checkSorts(std::nullopt);
	rt.UpdateIndex(kMiddleNs, {"leaf_key", {"leaf_key"}, "tree", "int", IndexOpts()});
	AwaitIndexOptimization(kMiddleNs);
	checkSorts("leaf_key");
}

TEST_F(NestedJoinApi, SortByTreeIndexAndJoinedFieldExpression) {
	PrepareThreeLevelData();
	rt.UpsertJSON(kMiddleNs, R"json({"id":12,"outer_key":1,"leaf_key":100})json");
	ASSERT_NE(RowIdOf(kMiddleNs, 12), RowIdOf(kMiddleNs, 10));
	rt.UpdateIndex(kMiddleNs, {"outer_key", {"outer_key"}, "tree", "int", IndexOpts()});
	AwaitIndexOptimization(kMiddleNs);

	for (const auto& sort : {fmt::format("{}.kind", kLeafNs), fmt::format("{}.kind * 2", kLeafNs)}) {
		SCOPED_TRACE(sort);
		QueryResults qr;
		const auto err = rt.SelectErr(Query(kMiddleNs)
										  .InnerJoin(Query(kLeafNs), "leaf_key", CondEq, "id")
										  .Sort("outer_key", SortOrder::Desc)
										  .Sort(sort, SortOrder::Desc),
									  qr);
		ASSERT_TRUE(err.ok()) << err.what();
		EXPECT_EQ(rt.GetSerializedQrItems(qr),
				  (std::vector<std::string>{
					  fmt::format(R"json({{"id":11,"outer_key":7,"leaf_key":200,"joined_{}":[{{"id":200,"kind":2}}]}})json", kLeafNs),
					  fmt::format(R"json({{"id":10,"outer_key":7,"leaf_key":100,"joined_{}":[{{"id":100,"kind":1}}]}})json", kLeafNs),
					  fmt::format(R"json({{"id":12,"outer_key":1,"leaf_key":100,"joined_{}":[{{"id":100,"kind":1}}]}})json", kLeafNs)}));
	}
}

TEST_F(NestedJoinApi, SortByFieldsOfDifferentJoinedNamespaces) {
	DefineOrdersNamespaces();
	rt.UpsertJSON(kManufacturersNs, R"json({"id":101,"name":"acme"})json");
	rt.UpsertJSON(kCategoriesNs, R"json({"id":201,"name":"other"})json");
	rt.UpsertJSON(kItemsNs, R"json({"id":10,"manufacturer_id":100,"category_id":201,"grp":5})json");
	rt.UpsertJSON(kItemsNs, R"json({"id":11,"manufacturer_id":101,"category_id":200,"grp":5})json");
	rt.UpsertJSON(kOrdersNs, R"json({"id":1,"item_id":5})json");

	const auto itemsQuery = [](const std::string& categoriesSort) {
		return Query(kItemsNs)
			.InnerJoin(Query(kManufacturersNs), "manufacturer_id", CondEq, "id")
			.InnerJoin(Query(kCategoriesNs), "category_id", CondEq, "id")
			.Sort(fmt::format("{}.name", kManufacturersNs), SortOrder::Asc)
			.Sort(categoriesSort, SortOrder::Desc)
			.Limit(1);
	};
	const auto ordersQuery = [&](const std::string& categoriesSort) {
		return Query(kOrdersNs).InnerJoin(itemsQuery(categoriesSort), "item_id", CondEq, "grp");
	};

	const auto byExpression = fmt::format("{}.id * 1", kCategoriesNs);
	auto items = rt.Select(itemsQuery(byExpression));
	ASSERT_EQ(items.Count(), 1);
	EXPECT_EQ(items.begin().GetItem(false)["id"].As<int>(), 10);
	auto orders = rt.Select(ordersQuery(byExpression));
	EXPECT_EQ(JoinedIds(orders), std::vector<int>{10});

	const auto byField = fmt::format("{}.id", kCategoriesNs);
	struct {
		std::string_view name;
		Query query;
	} const variants[] = {
		{.name = "top level query", .query = itemsQuery(byField)},
		{.name = "joined query", .query = ordersQuery(byField)},
	};
	for (const auto& v : variants) {
		SCOPED_TRACE(v.name);
		QueryResults qr;
		const auto err = rt.reindexer->Select(v.query, qr);
		EXPECT_EQ(err.code(), errQueryExec) << err.what();
		EXPECT_THAT(err.whatStr(), ::testing::HasSubstr("Sorting by fields of different joined namespaces is not supported")) << err.what();
	}
}

TEST_F(NestedJoinApi, JoinKeepsForcedSortOrderWithLimit) {
	DefineOrdersNamespaces();
	rt.AddIndex(kItemsNs, {"tree_rank", {"tree_rank"}, "tree", "int", IndexOpts()});
	rt.AddIndex(kItemsNs, {"hash_rank", {"hash_rank"}, "hash", "int", IndexOpts()});
	rt.UpsertJSON(kOrdersNs, R"json({"id":1,"item_id":200})json");
	for (int id = 10; id <= 12; ++id) {
		rt.UpsertJSON(kItemsNs,
					  fmt::format(R"json({{"id":{0},"manufacturer_id":100,"category_id":200,"tree_rank":{0},"hash_rank":{0}}})json", id));
	}
	for (int id = 1000; id < 1000 + joins::PreSelect::MaxIterationsForValuesOptimization; ++id) {
		rt.UpsertJSON(kItemsNs,
					  fmt::format(R"json({{"id":{0},"manufacturer_id":100,"category_id":300,"tree_rank":{0},"hash_rank":{0}}})json", id));
	}
	AwaitIndexOptimization(kItemsNs);

	enum class [[nodiscard]] ForcedSortOptimization { Off, OnWithLimit };
	struct {
		std::string field;
		int maxIterationsIdSetPreSelect;
		std::string_view method;
		ForcedSortOptimization forcedSortOptimization;
	} const cases[] = {
		{.field = "tree_rank",
		 .maxIterationsIdSetPreSelect = 20'000,
		 .method = "preselected_rows",
		 .forcedSortOptimization = ForcedSortOptimization::Off},
		{.field = "tree_rank",
		 .maxIterationsIdSetPreSelect = joins::PreSelect::MaxIterationsForValuesOptimization + 1,
		 .method = "no_preselect",
		 .forcedSortOptimization = ForcedSortOptimization::Off},
		{.field = "hash_rank",
		 .maxIterationsIdSetPreSelect = 20'000,
		 .method = "no_preselect",
		 .forcedSortOptimization = ForcedSortOptimization::OnWithLimit},
	};
	struct {
		std::string_view name;
		Query query;
	} const variants[] = {
		{.name = "without nested join", .query = Query(kItemsNs)},
		{.name = "with nested left join", .query = Query(kItemsNs).LeftJoin(Query(kManufacturersNs), "manufacturer_id", CondEq, "id")},
	};
	struct {
		SortOrder order;
		std::vector<int> expected;
	} const orders[] = {
		{.order = SortOrder::Asc, .expected = {12, 11, 10}},
		{.order = SortOrder::Desc, .expected = {10, 11, 12}},
	};
	for (const auto& c : cases) {
		rt.UpsertJSON(kConfigNamespace, fmt::format(R"json({{"type":"namespaces","namespaces":[{{"namespace":"{}","join_cache_mode":"off",
						"min_preselect_size":0,"max_preselect_size":0,"max_preselect_part":0.0,"max_iterations_idset_preresult":{}}}]}})json",
													kItemsNs, c.maxIterationsIdSetPreSelect));
		for (const auto& v : variants) {
			for (const auto& o : orders) {
				for (unsigned limit : {1u, 2u, QueryEntry::kDefaultLimit}) {
					SCOPED_TRACE(fmt::format("{}, {}, {}, {}, limit {}", c.field, c.method, v.name,
											 o.order == SortOrder::Asc ? "asc" : "desc", limit));
					auto qr = rt.Select(
						Query(kOrdersNs)
							.InnerJoin(Query(v.query).Sort(c.field, o.order, {12, 11}).Limit(limit), "item_id", CondEq, "category_id")
							.Explain());
					const ParsedExplain explain{qr};
					const auto* items = explain.Selector({ItemsJoinField()});
					ASSERT_NE(items, nullptr) << explain.Text();
					EXPECT_EQ((*items)["method"].As<std::string_view>(), c.method) << explain.Text();
					const bool optimized =
						c.forcedSortOptimization == ForcedSortOptimization::OnWithLimit && limit != QueryEntry::kDefaultLimit;
					const auto* forcedSortSelector = explain.Selector({ItemsJoinField(), c.field});
					if (!forcedSortSelector) {
						forcedSortSelector = explain.Selector({ItemsJoinField(), "not " + c.field});
					}
					EXPECT_EQ(forcedSortSelector != nullptr, optimized) << explain.Text();
					const auto count = std::min<size_t>(limit, o.expected.size());
					EXPECT_EQ(JoinedIds(qr), std::vector<int>(o.expected.begin(), o.expected.begin() + count));
				}
			}
		}
	}
}

TEST_F(NestedJoinApi, NoPreselectJoinKeepsForcedSortOrder) {
	DefineOrdersNamespaces();
	rt.UpsertJSON(kOrdersNs, R"json({"id":1,"item_id":200})json");
	for (int id = 10; id <= 12; ++id) {
		rt.UpsertJSON(kItemsNs, fmt::format(R"json({{"id":{},"manufacturer_id":100,"category_id":200}})json", id));
	}
	for (int id = 1000; id < 1000 + joins::PreSelect::MaxIterationsForValuesOptimization; ++id) {
		rt.UpsertJSON(kItemsNs, fmt::format(R"json({{"id":{},"manufacturer_id":100,"category_id":300}})json", id));
	}
	SetItemsOnConditionPreselect(OnConditionPreselect::Off);

	struct {
		std::string_view name;
		Query query;
	} const variants[] = {
		{.name = "without nested join", .query = Query(kItemsNs)},
		{.name = "with nested left join", .query = Query(kItemsNs).LeftJoin(Query(kManufacturersNs), "manufacturer_id", CondEq, "id")},
	};
	for (const auto& v : variants) {
		SCOPED_TRACE(v.name);
		const auto joinedIds = [&](Query itemsQuery) {
			auto qr = rt.Select(Query(kOrdersNs).InnerJoin(std::move(itemsQuery), "item_id", CondEq, "category_id").Explain());
			const ParsedExplain explain{qr};
			const auto* items = explain.Selector({ItemsJoinField()});
			EXPECT_NE(items, nullptr) << explain.Text();
			if (items) {
				EXPECT_EQ((*items)["method"].As<std::string_view>(), "no_preselect") << explain.Text();
			}
			return JoinedIds(qr);
		};
		EXPECT_EQ(joinedIds(Query(v.query).Sort("id", SortOrder::Asc, {11}).Limit(1)), std::vector<int>{11});
		EXPECT_EQ(joinedIds(Query(v.query).Sort("id", SortOrder::Asc, {12, 10})), (std::vector<int>{12, 10, 11}));
	}
}

TEST_F(NestedJoinApi, NoPreselectJoinRunsNestedJoinOncePerItem) {
	DefineOrdersNamespaces();
	rt.UpsertJSON(kOrdersNs, R"json({"id":1,"item_id":10})json");
	rt.UpsertJSON(kItemsNs, R"json({"id":10,"manufacturer_id":100})json");
	SetItemsOnConditionPreselect(OnConditionPreselect::Off);

	auto qr = rt.Select(
		Query(kOrdersNs)
			.InnerJoin(Query(kItemsNs).InnerJoin(Query(kManufacturersNs), "manufacturer_id", CondEq, "id").Sort("id", SortOrder::Asc),
					   "item_id", CondEq, "id")
			.Explain());
	const ParsedExplain explain{qr};
	const auto* items = explain.Selector({ItemsJoinField()});
	ASSERT_NE(items, nullptr) << explain.Text();
	ASSERT_EQ((*items)["method"].As<std::string_view>(), "no_preselect") << explain.Text();
	const auto* manufacturers = explain.Selector({ItemsJoinField(), fmt::format("inner_join {}", kManufacturersNs)});
	ASSERT_NE(manufacturers, nullptr) << explain.Text();
	EXPECT_EQ((*manufacturers)["selects_count"].As<int>(), 1) << explain.Text();
	const auto* itemsResults = ItemsJoinedResults(qr);
	ASSERT_NE(itemsResults, nullptr);
	EXPECT_EQ(itemsResults->TotalItems(), 1);
}

TEST_F(NestedJoinApi, NoPreselectJoinTakesWhereAndNestedJoinsFromPreSelect) {
	DefineOrdersNamespaces();
	rt.UpsertJSON(kManufacturersNs, R"json({"id":101,"name":"beta"})json");
	rt.UpsertJSON(kItemsNs, R"json({"id":10,"manufacturer_id":100,"category_id":200})json");
	rt.UpsertJSON(kItemsNs, R"json({"id":11,"manufacturer_id":101,"category_id":200})json");
	rt.UpsertJSON(kItemsNs, R"json({"id":12,"manufacturer_id":100,"category_id":300})json");
	rt.UpsertJSON(kItemsNs, R"json({"id":13,"manufacturer_id":999,"category_id":200})json");
	for (int id = 1; id <= 4; ++id) {
		rt.UpsertJSON(kOrdersNs, fmt::format(R"json({{"id":{},"item_id":{}}})json", id, 9 + id));
	}
	const auto orderJson = [](int id, int manufacturerId, std::string_view name) {
		return fmt::format(
			R"json({{"id":{0},"item_id":{1},"joined_{2}":[{{"id":{1},"manufacturer_id":{3},"category_id":200,"joined_{4}":[{{"id":{3},"name":"{5}"}}]}}]}})json",
			id, 9 + id, kItemsNs, manufacturerId, kManufacturersNs, name);
	};
	const std::vector<std::string> expected{orderJson(1, 100, "acme"), orderJson(2, 101, "beta")};
	const auto query = [] {
		return Query(kOrdersNs)
			.InnerJoin(Query(kItemsNs)
						   .Where("category_id", CondEq, 200)
						   .InnerJoin(Query(kManufacturersNs), "manufacturer_id", CondEq, "id")
						   .Sort("id", SortOrder::Asc),
					   "item_id", CondEq, "id")
			.Sort("id", SortOrder::Asc);
	};
	const auto checkResults = [&](QueryResults& qr) {
		EXPECT_EQ(rt.GetSerializedQrItems(qr), expected);
		const auto* itemsResults = ItemsJoinedResults(qr);
		ASSERT_NE(itemsResults, nullptr);
		EXPECT_EQ(itemsResults->TotalItems(), 2);
	};
	for (std::string_view cacheMode : {"off", "on"}) {
		rt.UpsertJSON(kConfigNamespace, fmt::format(R"json({{"type":"namespaces","namespaces":[{{"namespace":"{}","join_cache_mode":"{}",
						"min_preselect_size":0,"max_preselect_size":0,"max_preselect_part":0.0}}]}})json",
													kItemsNs, cacheMode));
		for (int i = 0; i < 3; ++i) {
			SCOPED_TRACE(fmt::format("join cache {}, select {}", cacheMode, i));
			auto qr = rt.Select(query().Explain());
			checkResults(qr);
			const ParsedExplain explain{qr};
			const auto* items = explain.Selector({ItemsJoinField()});
			ASSERT_NE(items, nullptr) << explain.Text();
			EXPECT_EQ((*items)["method"].As<std::string_view>(), "no_preselect") << explain.Text();
			EXPECT_TRUE((*items)["explain_select"]["on_conditions_insertions"].isEmpty()) << explain.Text();
		}
	}

	rt.EnablePerfStats(*rt.reindexer);
	AwaitIndexOptimization(kItemsNs);
	for (int i = 0; i < 4; ++i) {
		SCOPED_TRACE(fmt::format("cached preselect, select {}", i));
		auto qr = rt.Select(query());
		checkResults(qr);
	}
	expectJoinCacheHit(kItemsNs);
}

TEST_F(NestedJoinApi, NoPreselectJoinMatchesPreselectedRowsWithNestedJoins) {
	DefineOrdersNamespaces();
	rt.AddIndex(kItemsNs, {"rank", {"rank"}, "tree", "int", IndexOpts()});
	rt.UpsertJSON(kManufacturersNs, R"json({"id":101,"name":"beta"})json");
	struct {
		int id;
		int manufacturerId;
		int categoryId;
	} const items[] = {
		{.id = 10, .manufacturerId = 100, .categoryId = 200}, {.id = 11, .manufacturerId = 101, .categoryId = 200},
		{.id = 12, .manufacturerId = 999, .categoryId = 200}, {.id = 13, .manufacturerId = 100, .categoryId = 300},
		{.id = 14, .manufacturerId = 999, .categoryId = 300}, {.id = 15, .manufacturerId = 101, .categoryId = 400},
	};
	for (const auto& item : items) {
		rt.UpsertJSON(kItemsNs, fmt::format(R"json({{"id":{},"manufacturer_id":{},"category_id":{},"rank":{}}})json", item.id,
											item.manufacturerId, item.categoryId, 100 - item.id));
	}
	for (int id = 1; id <= 3; ++id) {
		rt.UpsertJSON(kOrdersNs, fmt::format(R"json({{"id":{},"item_id":{}}})json", id, 100 + 100 * id));
	}
	AwaitIndexOptimization(kItemsNs);
	SetItemsOnConditionPreselect(OnConditionPreselect::Off);

	const auto manufacturers = [] { return Query(kManufacturersNs); };
	struct {
		std::string_view name;
		Query query;
	} const variants[] = {
		{.name = "inner join", .query = Query(kItemsNs).InnerJoin(manufacturers(), "manufacturer_id", CondEq, "id")},
		{.name = "left join", .query = Query(kItemsNs).LeftJoin(manufacturers(), "manufacturer_id", CondEq, "id")},
		{.name = "where or inner join",
		 .query = Query(kItemsNs).Where("category_id", CondEq, 300).Or().InnerJoin(manufacturers(), "manufacturer_id", CondEq, "id")},
		{.name = "not where and inner join",
		 .query = Query(kItemsNs).Not().Where("id", CondEq, 10).InnerJoin(manufacturers(), "manufacturer_id", CondEq, "id")},
	};
	for (const auto& v : variants) {
		SCOPED_TRACE(v.name);
		const auto select = [&](Query itemsQuery, std::string_view expectedMethod) {
			itemsQuery.Sort("rank", SortOrder::Asc);
			auto qr = rt.Select(
				Query(kOrdersNs).InnerJoin(std::move(itemsQuery), "item_id", CondEq, "category_id").Sort("id", SortOrder::Asc).Explain());
			const ParsedExplain explain{qr};
			const auto* itemsSelector = explain.Selector({ItemsJoinField()});
			EXPECT_NE(itemsSelector, nullptr) << explain.Text();
			if (itemsSelector) {
				EXPECT_EQ((*itemsSelector)["method"].As<std::string_view>(), expectedMethod) << explain.Text();
			}
			return qr;
		};
		auto reference = select(Query(v.query), "preselected_rows");
		auto optimized = select(Query(v.query).Sort("category_id", SortOrder::Asc), "no_preselect");
		ASSERT_GT(reference.Count(), 0);
		EXPECT_EQ(rt.GetSerializedQrItems(optimized), rt.GetSerializedQrItems(reference));
		ExpectSameItemsJoinedTotal(reference, optimized);
	}

	const auto itemJson = [](int id, int manufacturerId, int categoryId, std::string_view name) {
		return fmt::format(R"json({{"id":{},"manufacturer_id":{},"category_id":{},"rank":{},"joined_{}":[{{"id":{},"name":"{}"}}]}})json",
						   id, manufacturerId, categoryId, 100 - id, kManufacturersNs, manufacturerId, name);
	};
	const auto orderJson = [](int id, std::string_view joinedItems) {
		return fmt::format(R"json({{"id":{},"item_id":{},"joined_{}":[{}]}})json", id, 100 + 100 * id, kItemsNs, joinedItems);
	};
	auto qr = rt.Select(Query(kOrdersNs)
							.InnerJoin(Query(kItemsNs)
										   .InnerJoin(manufacturers(), "manufacturer_id", CondEq, "id")
										   .Sort(fmt::format("{}.name", kManufacturersNs), SortOrder::Asc)
										   .Sort("rank", SortOrder::Asc),
									   "item_id", CondEq, "category_id")
							.Sort("id", SortOrder::Asc)
							.Explain());
	EXPECT_EQ(rt.GetSerializedQrItems(qr),
			  (std::vector<std::string>{orderJson(1, itemJson(10, 100, 200, "acme") + "," + itemJson(11, 101, 200, "beta")),
										orderJson(2, itemJson(13, 100, 300, "acme")), orderJson(3, itemJson(15, 101, 400, "beta"))}));
	const ParsedExplain explain{qr};
	const auto* itemsSelector = explain.Selector({ItemsJoinField()});
	ASSERT_NE(itemsSelector, nullptr) << explain.Text();
	EXPECT_EQ((*itemsSelector)["method"].As<std::string_view>(), "no_preselect") << explain.Text();
}

TEST_F(NestedJoinApi, ForcedSortByJoinedFieldWithLimit) {
	PrepareThreeLevelData();
	rt.UpsertJSON(kMiddleNs, R"json({"id":12,"outer_key":7,"leaf_key":100})json");
	rt.UpsertJSON(kLeafNs, R"json({"id":100,"kind":1,"not_indexed_kind":1})json");
	rt.UpsertJSON(kLeafNs, R"json({"id":200,"kind":2,"not_indexed_kind":2})json");

	struct {
		SortOrder order;
		std::vector<int> expected;
	} const orders[] = {
		{.order = SortOrder::Asc, .expected = {11, 10, 12}},
		{.order = SortOrder::Desc, .expected = {10, 12, 11}},
	};
	struct {
		std::string expression;
		bool indexed;
	} const sorts[] = {
		{.expression = fmt::format("{}.kind", kLeafNs), .indexed = true},
		{.expression = fmt::format("{}.not_indexed_kind", kLeafNs), .indexed = false},
		{.expression = fmt::format("\"{}.kind\"", kLeafNs), .indexed = true},
	};
	const auto checkSlices = [&] {
		for (auto strictMode : {StrictModeNone, StrictModeNames, StrictModeIndexes}) {
			SCOPED_TRACE(fmt::format("strict mode {}", reindexer::strictModeToString(strictMode)));
			for (const auto& sort : sorts) {
				if (strictMode == StrictModeIndexes && !sort.indexed) {
					continue;
				}
				for (const auto& o : orders) {
					const auto middleQuery = Query(kMiddleNs)
												 .InnerJoin(Query(kLeafNs), "leaf_key", CondEq, "id")
												 .Sort(sort.expression, o.order, {2})
												 .Sort("id", SortOrder::Asc)
												 .Strict(strictMode);
					const auto expectedSlice = [&](size_t offset, size_t limit) {
						const auto from = std::min(offset, o.expected.size());
						const auto to = from + std::min(limit, o.expected.size() - from);
						return std::vector<int>(o.expected.begin() + from, o.expected.begin() + to);
					};
					for (unsigned limit : {0u, 1u, 2u, QueryEntry::kDefaultLimit}) {
						for (unsigned offset : {0u, 1u, 3u}) {
							SCOPED_TRACE(fmt::format("top level query, {}, {}, offset {}, limit {}", sort.expression,
													 o.order == SortOrder::Asc ? "asc" : "desc", offset, limit));
							auto qr = rt.Select(Query(middleQuery).Offset(offset).Limit(limit).ReqTotal());
							EXPECT_EQ(RootIds(qr), expectedSlice(offset, limit));
							EXPECT_EQ(qr.TotalCount(), o.expected.size());
						}
					}
					for (unsigned limit : {1u, 2u, QueryEntry::kDefaultLimit}) {
						SCOPED_TRACE(fmt::format("joined query, {}, {}, limit {}", sort.expression,
												 o.order == SortOrder::Asc ? "asc" : "desc", limit));
						auto qr = rt.Select(
							Query(kRootNs).InnerJoin(Query(middleQuery).Limit(limit), "join_key", CondEq, "outer_key").Strict(strictMode));
						EXPECT_EQ(JoinedIds(qr), expectedSlice(0, limit));
					}
				}
			}
		}
	};
	checkSlices();

	// Paths of the main namespace, which look like the joined fields, must not be used for sorting
	for (int id : {10, 12}) {
		rt.UpsertJSON(kMiddleNs, fmt::format(R"json({{"id":{},"outer_key":7,"leaf_key":100,"{}":{{"kind":2,"not_indexed_kind":2}}}})json",
											 id, kLeafNs));
	}
	SCOPED_TRACE("main namespace has the same paths");
	checkSlices();
}

TEST_F(NestedJoinApi, ForcedSortByLeftJoinedFieldIsRejectedWithAnyLimit) {
	PrepareThreeLevelData();
	for (auto strictMode : {StrictModeNone, StrictModeNames, StrictModeIndexes}) {
		for (unsigned limit : {1u, QueryEntry::kDefaultLimit}) {
			SCOPED_TRACE(fmt::format("strict mode {}, limit {}", reindexer::strictModeToString(strictMode), limit));
			QueryResults qr;
			const auto err = rt.reindexer->Select(Query(kMiddleNs)
													  .LeftJoin(Query(kLeafNs), "leaf_key", CondEq, "id")
													  .Sort(fmt::format("{}.kind", kLeafNs), SortOrder::Asc, {2})
													  .Strict(strictMode)
													  .Limit(limit),
												  qr);
			EXPECT_EQ(err.code(), errQueryExec) << err.what();
			EXPECT_THAT(err.whatStr(), ::testing::HasSubstr(fmt::format("Not found value joined from ns {}", kLeafNs)));
		}
	}
}

TEST_F(NestedJoinApi, ForcedSortByJoinedFieldWithLimitAndJoinCache) {
	PrepareThreeLevelData();
	TurnOnJoinCache(kLeafNs);

	const auto query = Query(kMiddleNs)
						   .InnerJoin(Query(kLeafNs), "leaf_key", CondEq, "id")
						   .Sort(fmt::format("{}.kind", kLeafNs), SortOrder::Asc, {2})
						   .Limit(1);
	const auto checkCachedSelects = [&](int expectedId) {
		AwaitIndexOptimization(kLeafNs);
		ASSERT_EQ(getMemStat(*rt.reindexer, kLeafNs)["join_cache.items_count"].As<int64_t>(), 0);
		for (auto strictMode : {StrictModeNone, StrictModeNames, StrictModeIndexes}) {
			for (int i = 0; i < 4; ++i) {
				SCOPED_TRACE(fmt::format("strict mode {}, expected id {}, select #{}", reindexer::strictModeToString(strictMode),
										 expectedId, i + 1));
				auto qr = rt.Select(Query(query).Strict(strictMode));
				EXPECT_EQ(RootIds(qr), std::vector<int>{expectedId});
			}
		}
		const auto stats = getMemStat(*rt.reindexer, kLeafNs);
		EXPECT_GT(stats["join_cache.items_count"].As<int64_t>(), 0);
		EXPECT_EQ(stats["join_cache.empty_count"].As<int64_t>(), 0);
	};
	ASSERT_NO_FATAL_FAILURE(checkCachedSelects(11));

	rt.UpsertJSON(kLeafNs, R"json({"id":100,"kind":2})json");
	rt.UpsertJSON(kLeafNs, R"json({"id":200,"kind":1})json");
	ASSERT_NO_FATAL_FAILURE(checkCachedSelects(10));
}

TEST_F(NestedJoinApi, ForcedSortByFieldOfSecondJoinedNamespaceWithLimit) {
	DefineOrdersNamespaces();
	rt.AddIndex(kItemsNs, {"grp", {"grp"}, "hash", "int", IndexOpts()});
	// The first joined namespace has the same field, but its values give another order
	rt.UpsertJSON(kManufacturersNs, R"json({"id":101,"name":"tools"})json");
	rt.UpsertJSON(kCategoriesNs, R"json({"id":201,"name":"other"})json");
	rt.UpsertJSON(kItemsNs, R"json({"id":10,"manufacturer_id":101,"category_id":201,"grp":5})json");
	rt.UpsertJSON(kItemsNs, R"json({"id":11,"manufacturer_id":100,"category_id":200,"grp":5})json");
	rt.UpsertJSON(kItemsNs, R"json({"id":12,"manufacturer_id":101,"category_id":201,"grp":5})json");
	rt.UpsertJSON(kOrdersNs, R"json({"id":1,"item_id":5})json");

	const std::vector<int> allIds{11, 10, 12};
	for (auto strictMode : {StrictModeNone, StrictModeNames, StrictModeIndexes}) {
		for (unsigned limit : {1u, 2u, QueryEntry::kDefaultLimit}) {
			SCOPED_TRACE(fmt::format("strict mode {}, limit {}", reindexer::strictModeToString(strictMode), limit));
			const auto itemsQuery = Query(kItemsNs)
										.InnerJoin(Query(kManufacturersNs), "manufacturer_id", CondEq, "id")
										.InnerJoin(Query(kCategoriesNs), "category_id", CondEq, "id")
										.Sort(fmt::format("{}.name", kCategoriesNs), SortOrder::Asc, {"tools"})
										.Sort("id", SortOrder::Asc)
										.Strict(strictMode)
										.Limit(limit);
			const std::vector<int> expected(allIds.begin(), allIds.begin() + std::min<size_t>(limit, allIds.size()));
			auto items = rt.Select(itemsQuery);
			EXPECT_EQ(RootIds(items), expected);
			auto orders = rt.Select(Query(kOrdersNs).InnerJoin(Query(itemsQuery), "item_id", CondEq, "grp").Strict(strictMode));
			EXPECT_EQ(JoinedIds(orders), expected);
		}
	}
}

TEST_F(NestedJoinApi, NoPreselectJoinOnNotIndexedFields) {
	PrepareThreeLevelData();
	rt.UpsertJSON(kRootNs, R"json({"id":1,"join_key":7,"link":7})json");
	rt.UpsertJSON(kMiddleNs, R"json({"id":10,"outer_key":7,"leaf_key":100,"link":7})json");
	rt.UpsertJSON(kMiddleNs, R"json({"id":11,"outer_key":7,"leaf_key":200,"link":8})json");

	struct {
		std::string_view name;
		std::string leftField;
		std::string rightField;
		std::vector<int> expected;
	} const variants[] = {
		{.name = "not indexed left field", .leftField = "link", .rightField = "outer_key", .expected = {10, 11}},
		{.name = "not indexed right field", .leftField = "join_key", .rightField = "link", .expected = {10}},
	};
	for (const auto& v : variants) {
		SCOPED_TRACE(v.name);
		auto qr = rt.Select(Query(kRootNs)
								.InnerJoin(Query(kMiddleNs).InnerJoin(Query(kLeafNs), "leaf_key", CondEq, "id").Sort("id", SortOrder::Asc),
										   v.leftField, CondEq, v.rightField)
								.Explain());
		const ParsedExplain explain{qr};
		const auto* middle = explain.Selector({fmt::format("inner_join {}", kMiddleNs)});
		ASSERT_NE(middle, nullptr) << explain.Text();
		EXPECT_EQ((*middle)["method"].As<std::string_view>(), "no_preselect") << explain.Text();
		EXPECT_EQ(JoinedIds(qr), v.expected);
	}
}

TEST_F(NestedJoinApi, NoPreselectJoinKeepsSelectedFieldsWithNestedJoins) {
	DefineOrdersNamespaces();
	rt.AddIndex(kItemsNs,
				{"vec",
				 {"vec"},
				 "vec_bf",
				 "float_vector",
				 IndexOpts{}.SetFloatVector(IndexVectorBruteforce,
											FloatVectorIndexOpts{}.SetDimension(2).SetStartSize(10).SetMetric(VectorMetric::L2))});
	rt.UpsertJSON(kManufacturersNs, R"json({"id":101,"name":"beta"})json");
	rt.UpsertJSON(kItemsNs, R"json({"id":10,"manufacturer_id":100,"category_id":200,"price":5,"vec":[1.0,2.0]})json");
	rt.UpsertJSON(kItemsNs, R"json({"id":11,"manufacturer_id":101,"category_id":300,"price":6,"vec":[3.0,4.0]})json");
	rt.UpsertJSON(kItemsNs, R"json({"id":12,"manufacturer_id":999,"category_id":200,"price":7,"vec":[5.0,6.0]})json");
	for (int id = 1; id <= 3; ++id) {
		rt.UpsertJSON(kOrdersNs, fmt::format(R"json({{"id":{},"item_id":{},"note":"n{}"}})json", id, 9 + id, id));
	}
	AwaitIndexOptimization(kItemsNs);
	SetItemsOnConditionPreselect(OnConditionPreselect::Off);

	const auto select = [&](Query itemsQuery, std::string_view expectedMethod) {
		itemsQuery.Select("id", "vec")
			.InnerJoin(Query(kManufacturersNs).Select("name"), "manufacturer_id", CondEq, "id")
			.LeftJoin(Query(kCategoriesNs).Select("name"), "category_id", CondEq, "id");
		auto qr = rt.Select(
			Query(kOrdersNs).Select("id").InnerJoin(std::move(itemsQuery), "item_id", CondEq, "id").Sort("id", SortOrder::Asc).Explain());
		const ParsedExplain explain{qr};
		const auto* itemsSelector = explain.Selector({ItemsJoinField()});
		EXPECT_NE(itemsSelector, nullptr) << explain.Text();
		if (itemsSelector) {
			EXPECT_EQ((*itemsSelector)["method"].As<std::string_view>(), expectedMethod) << explain.Text();
		}
		return qr;
	};
	auto reference = select(Query(kItemsNs), "preselected_rows");
	auto optimized = select(Query(kItemsNs).Sort("id", SortOrder::Asc), "no_preselect");
	const std::vector<std::string> expected{
		fmt::format(
			R"json({{"id":1,"joined_{0}":[{{"id":10,"vec":[1.0,2.0],"joined_{1}":[{{"name":"acme"}}],"joined_{2}":[{{"name":"tools"}}]}}]}})json",
			kItemsNs, kManufacturersNs, kCategoriesNs),
		fmt::format(R"json({{"id":2,"joined_{0}":[{{"id":11,"vec":[3.0,4.0],"joined_{1}":[{{"name":"beta"}}]}}]}})json", kItemsNs,
					kManufacturersNs)};
	EXPECT_EQ(rt.GetSerializedQrItems(reference), expected);
	EXPECT_EQ(rt.GetSerializedQrItems(optimized), expected);
}

TEST_F(ShardingApi, NestedJoinRequiresShardKeyAtEveryLevel) {
	InitShardingConfig cfg;
	cfg.nodesInCluster = 1;
	Init(std::move(cfg));
	const auto rx = getNode(0)->api.reindexer;

	Query deepest{default_namespace};  // Sharded namespace without its shard key.
	Query middle = Query(default_namespace).Where(kFieldLocation, CondEq, "key1").InnerJoin(std::move(deepest), kFieldId, CondEq, kFieldId);
	Query root = Query(default_namespace).Where(kFieldLocation, CondEq, "key1").InnerJoin(std::move(middle), kFieldId, CondEq, kFieldId);

	client::QueryResults qr;
	const Error err = rx->Select(root, qr);
	ASSERT_FALSE(err.ok()) << "Nested sharded namespace without a shard key was accepted";
	EXPECT_STREQ(err.what(), "Join query must contain shard key");
}

}  // namespace reindexer_tests
