#include "api_tv_simple.h"

#include <algorithm>
#include <thread>
#include <type_traits>
#include "allocs_tracker.h"
#include "base_fixture.h"
#include "core/cjson/jsonbuilder.h"
#include "core/enums.h"
#include "core/item.h"
#include "core/nsselecter/joins/preselect.h"
#include "core/queryresults/queryresults.h"
#include "core/system_ns_names.h"
#include "gtests/tools.h"
#include "helpers.h"

using reindexer::Query;
using reindexer::IndexOpts;

constexpr char kJoinNamespace[] = "JoinItems";

namespace reindexer_benchmarks {

#if defined(REINDEX_WITH_ASAN) || defined(REINDEX_WITH_TSAN) || defined(RX_WITH_STDLIB_DEBUG)
constexpr benchmark::IterationCount k0CondJoinIters = 8;
constexpr benchmark::IterationCount kQuery4CondIters = 80;
#else	// defined(REINDEX_WITH_ASAN) || defined(REINDEX_WITH_TSAN) || defined(RX_WITH_STDLIB_DEBUG)
constexpr benchmark::IterationCount k0CondJoinIters = 500;
constexpr benchmark::IterationCount kQuery4CondIters = 1000;
#endif	// defined(REINDEX_WITH_ASAN) || defined(REINDEX_WITH_TSAN) || defined(RX_WITH_STDLIB_DEBUG)

void ApiTvSimple::RegisterAllCases() {
	// NOLINTBEGIN(*cplusplus.NewDeleteLeaks)
	BaseFixture::RegisterAllCases();
	Register("WarmUpIndexes", &ApiTvSimple::WarmUpIndexes, this)->Iterations(1);  // Just 1 time!!!

	Base::RegisterAllCases();

	Register("StringsSelect", &ApiTvSimple::StringsSelect, BasePtr());
	Register("GetByID", &ApiTvSimple::GetByID, this);
	Register("GetByIDInBrackets", &ApiTvSimple::GetByIDInBrackets, this);
	Register("GetEqInt", &ApiTvSimple::GetEqInt, BasePtr());
	Register("GetEqArrayInt", &ApiTvSimple::GetEqArrayInt, BasePtr());
	Register("GetEqString", &ApiTvSimple::GetEqString, BasePtr());
	Register("GetLikeString", &ApiTvSimple::GetLikeString, this);
	Register("GetByRangeIDAndSortByHash", &ApiTvSimple::GetByRangeIDAndSortByHash, BasePtr());
	Register("GetByRangeIDAndSortByTree", &ApiTvSimple::GetByRangeIDAndSortByTree, BasePtr());
	Register("GetUuid", &ApiTvSimple::GetUuid, this);
	Register("GetUuidStr", &ApiTvSimple::GetUuidStr, BasePtr());

	Register("Query2Cond", &ApiTvSimple::Query2Cond<NoTotal>, BasePtr());
	Register("Query2CondTotal", &ApiTvSimple::Query2Cond<ReqTotal>, BasePtr());
	Register("Query2CondCachedTotal", &ApiTvSimple::Query2Cond<CachedTotal>, BasePtr());
	Register("Query2CondLeftJoin2Cond", &ApiTvSimple::Query2CondLeftJoin2Cond<NoTotal>, this);
	Register("Query2CondLeftJoin2CondTotal", &ApiTvSimple::Query2CondLeftJoin2Cond<ReqTotal>, this);
	Register("Query2CondLeftJoin2CondCachedTotal", &ApiTvSimple::Query2CondLeftJoin2Cond<CachedTotal>, this);
	Register("Query2CondLeftJoin3Cond", &ApiTvSimple::Query2CondLeftJoin3Cond<NoTotal>, this);
	Register("Query2CondLeftJoin3CondTotal", &ApiTvSimple::Query2CondLeftJoin3Cond<ReqTotal>, this);
	Register("Query2CondLeftJoin3CondCachedTotal", &ApiTvSimple::Query2CondLeftJoin3Cond<CachedTotal>, this);
	Register("Query2CondLeftNestedJoin", &ApiTvSimple::Query2CondLeftNestedJoin<NoTotal>, this);
	Register("Query2CondLeftNestedJoinTotal", &ApiTvSimple::Query2CondLeftNestedJoin<ReqTotal>, this);
	Register("Query2CondLeftNestedJoinCachedTotal", &ApiTvSimple::Query2CondLeftNestedJoin<CachedTotal>, this);

	Register("Query0CondInnerJoinUnlimit", &ApiTvSimple::Query0CondInnerJoinUnlimit, this)->Iterations(k0CondJoinIters);
	Register("Query0CondInnerJoinUnlimitLowSelectivity", &ApiTvSimple::Query0CondInnerJoinUnlimitLowSelectivity, this)
		->Iterations(k0CondJoinIters);
	Register("Query0CondInnerJoinPreResultStoreValues", &ApiTvSimple::Query0CondInnerPreSelectStoreValues, this)
		->Iterations(k0CondJoinIters);
	Register("InnerJoinInjectConditionFromMain", &ApiTvSimple::InnerJoinInjectConditionFromMain, this);
	Register("InnerJoinRejectInjection", &ApiTvSimple::InnerJoinRejectInjection, this);

	Register("Query2CondInnerJoin2Cond", &ApiTvSimple::Query2CondInnerJoin2Cond<NoTotal>, this);
	Register("Query2CondInnerJoin2CondTotal", &ApiTvSimple::Query2CondInnerJoin2Cond<ReqTotal>, this);
	Register("Query2CondInnerJoin2CondCachedTotal", &ApiTvSimple::Query2CondInnerJoin2Cond<CachedTotal>, this);
	Register("Query2CondInnerJoin3Cond", &ApiTvSimple::Query2CondInnerJoin3Cond<NoTotal>, this);
	Register("Query2CondInnerJoin3CondTotal", &ApiTvSimple::Query2CondInnerJoin3Cond<ReqTotal>, this);
	Register("Query2CondInnerJoin3CondCachedTotal", &ApiTvSimple::Query2CondInnerJoin3Cond<CachedTotal>, this);
	Register("Query2CondInnerNestedJoin", &ApiTvSimple::Query2CondInnerNestedJoin<NoTotal>, this);
	Register("Query2CondInnerNestedJoinTotal", &ApiTvSimple::Query2CondInnerNestedJoin<ReqTotal>, this);
	Register("Query2CondInnerNestedJoinCachedTotal", &ApiTvSimple::Query2CondInnerNestedJoin<CachedTotal>, this);

	Register("Query3Cond", &ApiTvSimple::Query3Cond<NoTotal, AscSort>, BasePtr());
	Register("Query3CondTotal", &ApiTvSimple::Query3Cond<ReqTotal, AscSort>, BasePtr());
	Register("Query3CondCachedTotal", &ApiTvSimple::Query3Cond<CachedTotal, AscSort>, BasePtr());
	Register("Query3CondKillIdsCache", &ApiTvSimple::Query3CondKillIdsCache, BasePtr());
	Register("Query3CondRestoreIdsCache", &ApiTvSimple::Query3CondRestoreIdsCache, BasePtr());

	Register("Query4Cond", &ApiTvSimple::Query4Cond<NoTotal, AscSort>, BasePtr());
	Register("Query4CondTotal", &ApiTvSimple::Query4Cond<ReqTotal, AscSort>, BasePtr());
	Register("Query4CondCachedTotal", &ApiTvSimple::Query4Cond<CachedTotal, AscSort>, BasePtr());
	Register("Query4CondRange", &ApiTvSimple::Query4CondRange<NoTotal, AscSort>, BasePtr())->Iterations(kQuery4CondIters);
	Register("Query4CondRangeTotal", &ApiTvSimple::Query4CondRange<ReqTotal, AscSort>, BasePtr())->Iterations(kQuery4CondIters);
	Register("Query4CondRangeCachedTotal", &ApiTvSimple::Query4CondRange<CachedTotal, AscSort>, BasePtr())->Iterations(kQuery4CondIters);

	Register("QueryForcedSortHash", &ApiTvSimple::QueryForcedSortHash, this);
	Register("QueryForcedSortSelectiveId/Or/Cold", &ApiTvSimple::QueryForcedSortSelectiveId<OrBracket, ColdIdset>, this);
	Register("QueryForcedSortSelectiveId/Or/Cached", &ApiTvSimple::QueryForcedSortSelectiveId<OrBracket, CachedIdset>, this);
	Register("QueryForcedSortSelectiveId/Not/Cold", &ApiTvSimple::QueryForcedSortSelectiveId<NotBracket, ColdIdset>, this);
	Register("QueryForcedSortSelectiveId/Not/Cached", &ApiTvSimple::QueryForcedSortSelectiveId<NotBracket, CachedIdset>, this);
	Register("QueryForcedSortSelectiveId/OrLeaf/Cold", &ApiTvSimple::QueryForcedSortSelectiveId<OrLeaf, ColdIdset>, this);
	Register("QueryForcedSortSelectiveId/OrLeaf/Cached", &ApiTvSimple::QueryForcedSortSelectiveId<OrLeaf, CachedIdset>, this);
	Register("QueryForcedSortTree", &ApiTvSimple::QueryForcedSortTree, this);
	Register("QueryForcedSortDistinctHash", &ApiTvSimple::QueryForcedSortDistinctHash, this);
	Register("QueryForcedSortDistinctLowSelectivityHash", &ApiTvSimple::QueryForcedSortDistinctLowSelectivityHash, this);
	Register("QueryForcedSortDistinctTree", &ApiTvSimple::QueryForcedSortDistinctTree, this);

#if !defined(REINDEX_WITH_ASAN) && !defined(REINDEX_WITH_TSAN) && !defined(RX_WITH_STDLIB_DEBUG)
	Register("Query2CondIdSet10", &ApiTvSimple::Query2CondIdSet10, this);
#endif	// !defined(REINDEX_WITH_ASAN) && !defined(REINDEX_WITH_TSAN)
	Register("Query2CondIdSet100", &ApiTvSimple::Query2CondIdSet100, this);
	Register("Query2CondIdSet500", &ApiTvSimple::Query2CondIdSet500, this);
#if !defined(REINDEX_WITH_ASAN) && !defined(REINDEX_WITH_TSAN) && !defined(RX_WITH_STDLIB_DEBUG)
	Register("Query2CondIdSet2000", &ApiTvSimple::Query2CondIdSet2000, this);
	Register("Query2CondIdSet20000", &ApiTvSimple::Query2CondIdSet20000, this);
#endif	// !defined(REINDEX_WITH_ASAN) && !defined(REINDEX_WITH_TSAN) && !defined(RX_WITH_STDLIB_DEBUG)
	Register("SubQueryEq", &ApiTvSimple::SubQueryEq, this);
	Register("SubQuerySet", &ApiTvSimple::SubQuerySet, this);
	Register("SubQueryAggregate", &ApiTvSimple::SubQueryAggregate, this);

	// ===========================================================================================================================
	// !!! Those benchmarks are recreating indexes cache !!!
	Register("Query4CondRangeDropCache", &ApiTvSimple::Query4CondRangeDropCache<NoTotal>, this)->Iterations(kQuery4CondIters);
	Register("Query4CondRangeDropCacheTotal", &ApiTvSimple::Query4CondRangeDropCache<ReqTotal>, this)->Iterations(kQuery4CondIters);
	Register("Query4CondRangeDropCacheCachedTotal", &ApiTvSimple::Query4CondRangeDropCache<CachedTotal>, this)
		->Iterations(kQuery4CondIters);

	// ===========================================================================================================================
	// BEGIN: Benchmarks without background index optimization. Target checks:
	// 1. Optimal sorting index detection, when there are no explicit sorting specified
	// 2. Optimal plan selection, when explicit sorting is specified and scheduler have to choose between general sort and sorting
	// btree-index
	Register("DisableBackgroundIndexOptimization", &ApiTvSimple::DisableBackgroundIndexOptimization, this)->Iterations(1);

	Register("NoOpt/Query1Cond/NoSort", &ApiTvSimple::Query1Cond<NoTotal>, BasePtr());
	Register("NoOpt/Query1CondTotal/NoSort", &ApiTvSimple::Query1Cond<ReqTotal>, BasePtr());

	Register("NoOpt/Query2Cond/NoSort", &ApiTvSimple::Query2Cond<NoTotal>, BasePtr());
	Register("NoOpt/Query2CondTotal/NoSort", &ApiTvSimple::Query2Cond<ReqTotal>, BasePtr());

	Register("NoOpt/Query3Cond/NoSort", &ApiTvSimple::Query3Cond<NoTotal, NoSort>, BasePtr());
	Register("NoOpt/Query3CondTotal/NoSort", &ApiTvSimple::Query3Cond<ReqTotal, NoSort>, BasePtr());
	Register("NoOpt/Query3Cond/WithSort", &ApiTvSimple::Query3Cond<NoTotal, AscSort>, BasePtr());
	Register("NoOpt/Query3CondTotal/WithSort", &ApiTvSimple::Query3Cond<ReqTotal, AscSort>, BasePtr());

	Register("NoOpt/Query3CondOr/NoSort", &ApiTvSimple::Query3CondOr<NoTotal, NoSort>, this);
	Register("NoOpt/Query3CondOrTotal/NoSort", &ApiTvSimple::Query3CondOr<ReqTotal, NoSort>, this);
	Register("NoOpt/Query3CondOr/WithSort", &ApiTvSimple::Query3CondOr<NoTotal, AscSort>, this);
	Register("NoOpt/Query3CondOrTotal/WithSort", &ApiTvSimple::Query3CondOr<ReqTotal, AscSort>, this);

	Register("NoOpt/Query4Cond/NoSort", &ApiTvSimple::Query4Cond<NoTotal, NoSort>, BasePtr());
	Register("NoOpt/Query4CondTotal", &ApiTvSimple::Query4Cond<ReqTotal, NoSort>, BasePtr());
	Register("NoOpt/Query4CondCachedTotal/NoSort", &ApiTvSimple::Query4Cond<CachedTotal, NoSort>, BasePtr());
	Register("NoOpt/Query4Cond/WithSort", &ApiTvSimple::Query4Cond<NoTotal, AscSort>, BasePtr());
	Register("NoOpt/Query4CondTotal/WithSort", &ApiTvSimple::Query4Cond<ReqTotal, AscSort>, BasePtr());
	Register("NoOpt/Query4CondCachedTotal/WithSort", &ApiTvSimple::Query4Cond<CachedTotal, AscSort>, BasePtr());

	Register("NoOpt/Query4CondRange/NoSort", &ApiTvSimple::Query4CondRange<NoTotal, NoSort>, BasePtr());
	Register("NoOpt/Query4CondRangeTotal/NoSort", &ApiTvSimple::Query4CondRange<ReqTotal, NoSort>, BasePtr());
	Register("NoOpt/Query4CondRange/WithSort", &ApiTvSimple::Query4CondRange<NoTotal, AscSort>, BasePtr());
	Register("NoOpt/Query4CondRangeTotal/WithSort", &ApiTvSimple::Query4CondRange<ReqTotal, AscSort>, BasePtr());

	Register("NoOpt/QueryWideRangePlanning/WithSort", &ApiTvSimple::QueryWideRangePlanning, this);
	Register("NoOpt/QueryWideRange/WithSort", &ApiTvSimple::QueryWideRange, this);
	Register("NoOpt/QueryWideRangeTotal/WithSort", &ApiTvSimple::QueryWideRangeTotal, this);

	Register("NoOpt/Query3CondRangeDistinctLowSelNoUnordered/NoSort",
			 &ApiTvSimple::Query3CondRangeDistinctLowSelNoUnordered<NoTotal, NoSort>, this);
	Register("NoOpt/Query3CondRangeDistinctLowSelNoUnorderedTotal/NoSort",
			 &ApiTvSimple::Query3CondRangeDistinctLowSelNoUnordered<ReqTotal, NoSort>, this);
	Register("NoOpt/Query3CondRangeDistinctLowSelNoUnordered/WithSort",
			 &ApiTvSimple::Query3CondRangeDistinctLowSelNoUnordered<NoTotal, AscSort>, this);
	Register("NoOpt/Query3CondRangeDistinctLowSelNoUnorderedTotal/WithSort",
			 &ApiTvSimple::Query3CondRangeDistinctLowSelNoUnordered<ReqTotal, AscSort>, this);

	Register("NoOpt/Query4CondRangeDistinctHighSel/NoSort", &ApiTvSimple::Query4CondRangeDistinctHighSel<NoTotal, NoSort>, this);
	Register("NoOpt/Query4CondRangeDistinctHighSelTotal/NoSort", &ApiTvSimple::Query4CondRangeDistinctHighSel<ReqTotal, NoSort>, this);
	Register("NoOpt/Query4CondRangeDistinctLowSel/NoSort", &ApiTvSimple::Query4CondRangeDistinctLowSel<NoTotal, NoSort>, this);
	Register("Query4CondRangeDistinctLowSelTotal/NoSort", &ApiTvSimple::Query4CondRangeDistinctLowSel<ReqTotal, NoSort>, this);
	Register("NoOpt/Query4CondRangeDistinctHighSel/WithSort", &ApiTvSimple::Query4CondRangeDistinctHighSel<NoTotal, AscSort>, this);
	Register("NoOpt/Query4CondRangeDistinctHighSelTotal/WithSort", &ApiTvSimple::Query4CondRangeDistinctHighSel<ReqTotal, AscSort>, this);
	Register("NoOpt/Query4CondRangeDistinctLowSel/WithSort", &ApiTvSimple::Query4CondRangeDistinctLowSel<NoTotal, AscSort>, this);
	Register("NoOpt/Query4CondRangeDistinctLowSelTotal/WithSort", &ApiTvSimple::Query4CondRangeDistinctLowSel<ReqTotal, AscSort>, this);

	Register("NoOpt/Query2Distinct/NoSort", &ApiTvSimple::Query2Distinct<NoSort>, this);
	Register("NoOpt/Query2Distinct/WithSort", &ApiTvSimple::Query2Distinct<AscSort>, this);
	Register("NoOpt/Query3Cond2Distinct/NoSort", &ApiTvSimple::Query3Cond2Distinct<NoSort>, this);
	Register("NoOpt/Query3Cond2Distinct/WithSort", &ApiTvSimple::Query3Cond2Distinct<AscSort>, this);
	Register("NoOpt/Query2DistinctWeakEqRange/NoSort", &ApiTvSimple::Query2DistinctWeakEqRange<NoSort>, this);
	Register("NoOpt/Query2DistinctWeakEqRange/WithSort", &ApiTvSimple::Query2DistinctWeakEqRange<AscSort>, this);

	Register("NoOpt/QueryWithBrackets/WithSort", &ApiTvSimple::QueryUncommitedWithBrackets<NoTotal>, this);
	Register("NoOpt/QueryWithBracketsTotal/WithSort", &ApiTvSimple::QueryUncommitedWithBrackets<ReqTotal>, this);

	Register("NoOpt/QueryWithUnorderedCond/WithSort", &ApiTvSimple::QueryUncommitedWithUnorderedCond<NoTotal>, this);
	Register("NoOpt/QueryWithUnorderedCondTotal/WithSort", &ApiTvSimple::QueryUncommitedWithUnorderedCond<ReqTotal>, this);

	Register("NoOpt/Query2CondInnerJoin3Cond/WithSort", &ApiTvSimple::Query2CondInnerJoin3Cond<NoTotal>, this);
	Register("NoOpt/Query2CondInnerJoin3CondTotal/WithSort", &ApiTvSimple::Query2CondInnerJoin3Cond<ReqTotal>, this);
	Register("NoOpt/Query2CondInnerJoin3CondCachedTotal/WithSort", &ApiTvSimple::Query2CondInnerJoin3Cond<CachedTotal>, this);
	Register("NoOpt/Query2CondInnerNestedJoin/WithSort", &ApiTvSimple::Query2CondInnerNestedJoin<NoTotal>, this);
	Register("NoOpt/Query2CondInnerNestedJoinTotal/WithSort", &ApiTvSimple::Query2CondInnerNestedJoin<ReqTotal>, this);
	Register("NoOpt/Query2CondInnerNestedJoinCachedTotal/WithSort", &ApiTvSimple::Query2CondInnerNestedJoin<CachedTotal>, this);

	Register("RestoreBackgroundIndexOptimization", &ApiTvSimple::RestoreBackgroundIndexOptimization, this)->Iterations(1);
	// END: Benchmarks without background index optimization

	//  NOLINTEND(*cplusplus.NewDeleteLeaks)
}

reindexer::Error ApiTvSimple::Initialize() {
	auto err = Base::Initialize();
	if (!err.ok()) {
		return err;
	}

	countryLikePatterns_.reserve(countries_.size());
	for (const auto& country : countries_) {
		countryLikePatterns_.emplace_back(reindexer_tests_tools::makeLikePattern(country));
	}

	for (auto sz : idsetsSz_) {
		constexpr unsigned kTotalIdSets = 1000;
		auto& idsets = idsets_[sz];
		idsets.reserve(kTotalIdSets);
		for (unsigned i = 0; i < kTotalIdSets; ++i) {
			idsets.emplace_back(randomNumArray<int>(sz, 0, kTotalItemsMainJoinNs));
		}
	}

	NamespaceDef strNsDef{stringSelectNs_};
	strNsDef.AddIndex("id", "hash", "int", IndexOpts().PK())
		.AddIndex("str_hash_coll_none", "hash", "string", IndexOpts())
		.AddIndex("str_hash_coll_ascii", "hash", "string", IndexOpts(0, CollateASCII))
		.AddIndex("str_hash_coll_utf8", "hash", "string", IndexOpts(0, CollateUTF8))
		.AddIndex("str_hash_coll_num", "hash", "string", IndexOpts(0, CollateNumeric))
		.AddIndex("str_tree_coll_none", "tree", "string", IndexOpts())
		.AddIndex("str_tree_coll_ascii", "tree", "string", IndexOpts(0, CollateASCII))
		.AddIndex("str_tree_coll_utf8", "tree", "string", IndexOpts(0, CollateUTF8))
		.AddIndex("str_tree_coll_num", "tree", "string", IndexOpts(0, CollateNumeric))
		.AddIndex("str_ft_coll_none", "text", "string", IndexOpts())
		.AddIndex("str_ft_coll_ascii", "text", "string", IndexOpts(0, CollateASCII))
		.AddIndex("str_ft_coll_utf8", "text", "string", IndexOpts(0, CollateUTF8))
		.AddIndex("str_ft_coll_num", "text", "string", IndexOpts(0, CollateNumeric));

	err = db_->AddNamespace(strNsDef);
	if (!err.ok()) {
		return err;
	}

	for (size_t i = 0; i < kTotalItemsStringSelectNs; ++i) {
		auto item = MakeStrItem();
		if (!item.Status().ok()) {
			return item.Status();
		}
		err = db_->Insert(stringSelectNs_, item);
		if (!err.ok()) {
			return err;
		}
	}

	NamespaceDef mainNsDef{mainNs_};
	mainNsDef.AddIndex("id", "hash", "int", IndexOpts().PK()).AddIndex("field", "hash", "int", IndexOpts());
	err = db_->AddNamespace(mainNsDef);
	if (!err.ok()) {
		return err;
	}
	NamespaceDef rightNsDef{rightNs_};
	rightNsDef.AddIndex("id", "hash", "int", IndexOpts().PK())
		.AddIndex("field", "hash", "int", IndexOpts())
		.AddIndex("unique_order", "tree", "int", IndexOpts());
	err = db_->AddNamespace(rightNsDef);
	if (!err.ok()) {
		return err;
	}

	for (size_t i = 0; i < kTotalItemsMainJoinNs; ++i) {
		reindexer::Item mItem = db_->NewItem(mainNsDef.name);
		if (!mItem.Status().ok()) {
			return mItem.Status();
		}
		std::ignore = mItem.Unsafe();
		wrSer_.Reset();
		reindexer::JsonBuilder bld(wrSer_);
		bld.Put("id", i);
		bld.Put("field", i);
		bld.End();
		err = mItem.FromJSON(wrSer_.Slice());
		if (!err.ok()) {
			return err;
		}
		err = db_->Insert(mainNsDef.name, mItem);
		if (!err.ok()) {
			return err;
		}

		reindexer::Item rItem = db_->NewItem(rightNsDef.name);
		if (!rItem.Status().ok()) {
			return rItem.Status();
		}
		std::ignore = rItem.Unsafe();
		wrSer_.Reset();
		reindexer::JsonBuilder bld2(wrSer_);
		bld2.Put("id", i);
		bld2.Put("field", i);
		bld2.Put("unique_order", i);
		bld2.End();
		err = rItem.FromJSON(wrSer_.Slice());
		if (!err.ok()) {
			return err;
		}
		err = db_->Insert(rightNsDef.name, rItem);
		if (!err.ok()) {
			return err;
		}
	}
	return {};
}

reindexer::Item ApiTvSimple::MakeStrItem() {
	static int id = 0;
	reindexer::Item item = db_->NewItem(stringSelectNs_);
	if (item.Status().ok()) {
		std::ignore = item.Unsafe();
		wrSer_.Reset();
		reindexer::JsonBuilder bld(wrSer_);
		bld.Put("id", id++);
		const std::string idStr = std::to_string(id);
		bld.Put("str_hash_coll_none", "h" + idStr);
		bld.Put("str_hash_coll_ascii", "ha" + idStr);
		bld.Put("str_hash_coll_utf8", "hu" + idStr);
		bld.Put("str_hash_coll_num", idStr + "hn");
		bld.Put("str_tree_coll_none", "t" + idStr);
		bld.Put("str_tree_coll_ascii", "ta" + idStr);
		bld.Put("str_tree_coll_utf8", "tu" + idStr);
		bld.Put("str_tree_coll_num", idStr + "tn");
		bld.Put("str_ft_coll_none", "ft" + idStr);
		bld.Put("str_ft_coll_ascii", "fta" + idStr);
		bld.Put("str_ft_coll_utf8", "ftu" + idStr);
		bld.Put("str_ft_coll_num", idStr + "ftn");
		bld.Put("field_int", id);
		bld.Put("field_str", "value_" + idStr);
		bld.End();
		const auto err = item.FromJSON(wrSer_.Slice());
		if (!err.ok()) {
			assert(!item.Status().ok());
		}
	}
	return item;
}

reindexer::Item ApiTvSimple::MakeItem(benchmark::State&) {
	reindexer::Item item = db_->NewItem(nsdef_.name);
	// All strings passed to item must be holded by app
	std::ignore = item.Unsafe();

	auto startTime = random<int>(0, 50000);
	const auto id = id_seq_->Next();

	item["id"] = id;
	item["unique_order"] = id;
	item["genre"] = random<int64_t>(0, 49);
	item["year"] = random<int>(kMinYear, kMaxYear);
	item["packages"] = packages_.at(random<size_t>(0, packages_.size() - 1));
	item["countries"] = countries_.at(random<size_t>(0, countries_.size() - 1));
	item["age"] = random<int>(0, 4);
	item["price_id"] = priceIDs_.at(random<size_t>(0, priceIDs_.size() - 1));
	item["location"] = locations_.at(random<size_t>(0, locations_.size() - 1));
	item["start_time"] = start_times_.at(random<size_t>(0, start_times_.size() - 1));
	item["end_time"] = startTime + random<int>(1, 5) * 1000;
	item["uuid"] = reindexer::Uuid{uuids_[rand() % uuids_.size()]};
	item["uuid_str"] = uuids_[rand() % uuids_.size()];

	return item;
}

// FIXTURES

void ApiTvSimple::WarmUpIndexes(State& state) {
	AllocsTracker allocsTracker(state);
	for (auto _ : state) {	// NOLINT(*deadcode.DeadStores)
		reindexer::Error err;

		// Ensure indexes complete build
		WaitForOptimization();
		for (size_t i = 0; i < packages_.size() * 2; ++i) {
			reindexer::QueryResults qres;
			const auto q = Query(nsdef_.name)
							   .Where("packages", CondSet, packages_.at(i % packages_.size()))
							   .Limit(20)
							   .Sort("start_time", SortOrder::Asc);
			err = db_->Select(q, qres);
			if (!err.ok()) {
				state.SkipWithError(err.what());
			}
			checkNotEmpty(qres, state);
		}

		for (size_t i = 0; i < packages_.size() * 2; ++i) {
			reindexer::QueryResults qres;
			const auto q =
				Query(nsdef_.name).Where("packages", CondSet, packages_.at(i % packages_.size())).Limit(20).Sort("year", SortOrder::Asc);
			err = db_->Select(q, qres);
			if (!err.ok()) {
				state.SkipWithError(err.what());
			}
			checkNotEmpty(qres, state);
		}

		for (size_t i = 0; i < priceIDs_.size() * 3; ++i) {
			reindexer::QueryResults qres;
			const auto q = Query(kJoinNamespace).Where("id", CondSet, priceIDs_.at(i % priceIDs_.size())).Limit(20);
			err = db_->Select(q, qres);
			if (!err.ok()) {
				state.SkipWithError(err.what());
			}
			checkNotEmpty(qres, state);
		}
	}
}

void ApiTvSimple::GetByID(benchmark::State& state) {
	const auto q = [&] { return Query(nsdef_.name).Where("id", CondEq, random<int>(id_seq_->Start(), id_seq_->End())); };
	benchQuery(q, state);
}

void ApiTvSimple::GetByIDInBrackets(benchmark::State& state) {
	const auto q = [&] {
		return Query(nsdef_.name).OpenBracket().Where("id", CondEq, random<int>(id_seq_->Start(), id_seq_->End())).CloseBracket();
	};
	benchQuery(q, state);
}

void ApiTvSimple::GetUuid(benchmark::State& state) {
	const reindexer::Uuid uuid{uuids_[rand() % uuids_.size()]};
	const auto q = Query(nsdef_.name).Where("uuid", CondEq, uuid);
	benchQuery(q, state);
}

void ApiTvSimple::GetLikeString(benchmark::State& state) {
	const auto q = [&] {
		return Query(nsdef_.name).Where("countries", CondLike, countryLikePatterns_[random<size_t>(0, countryLikePatterns_.size() - 1)]);
	};
	benchQuery(q, state);
}

template <typename Total>
void ApiTvSimple::Query2CondLeftJoin2Cond(benchmark::State& state) {
	auto q4join = Query(kJoinNamespace)
					  .Where("device", CondEq, {"ottstb", "smarttv", "stb"})
					  .Where("location", CondSet, {"mos", "dv", "sib", "ural"});

	auto q = Query(nsdef_.name)
				 .Where("genre", CondEq, 5)
				 .Where("year", CondRange, {2010, 2016})
				 .LeftJoin(std::move(q4join), "price_id", CondSet, "id")
				 .Sort("year", SortOrder::Asc)
				 .Limit(20);
	Total::Apply(q);
	benchQuery(q, state);
}

template <typename Total>
void ApiTvSimple::Query2CondLeftJoin3Cond(benchmark::State& state) {
	auto q4join = Query(kJoinNamespace).Where("device", CondEq, "ottstb").Where("location", CondSet, "mos").Where("id", CondLt, 500);
	auto q = Query(nsdef_.name)
				 .Where("genre", CondEq, 5)
				 .Where("year", CondRange, {2010, 2016})
				 .LeftJoin(std::move(q4join), "price_id", CondSet, "id")
				 .Sort("year", SortOrder::Asc)
				 .Limit(20);
	Total::Apply(q);
	benchQuery(q, state);
}

template <typename Total>
void ApiTvSimple::Query2CondLeftNestedJoin(benchmark::State& state) {
	auto q4nestedJoin =
		Query(kJoinNamespace).Where("location", CondSet, {"mos", "dv", "sib", "ural"}).Where("id", CondLt, kPriceIdStart + kPriceIdRegion);
	auto q4join = Query(kJoinNamespace)
					  .Where("device", CondEq, {"ottstb", "smarttv", "stb"})
					  .Where("location", CondSet, {"mos", "dv", "sib", "ural"})
					  .LeftJoin(std::move(q4nestedJoin), "parent_id", CondEq, "id");

	auto q = Query(nsdef_.name)
				 .Where("genre", CondEq, 5)
				 .Where("year", CondRange, {2010, 2016})
				 .LeftJoin(std::move(q4join), "price_id", CondSet, "id")
				 .Sort("year", SortOrder::Asc)
				 .Limit(20);
	Total::Apply(q);
	benchQuery(q, state);
}

void ApiTvSimple::Query0CondInnerJoinUnlimit(benchmark::State& state) {
	const auto q = [&] {
		auto q4join = Query(rightNs_).Where("id", CondSet, randomNumArray<int>(10'000, 0, kTotalItemsMainJoinNs));
		return Query(nsdef_.name).InnerJoin(std::move(q4join), "id", CondSet, "id").ReqTotal();
	};
	benchQuery(q, state);
}

void ApiTvSimple::Query0CondInnerJoinUnlimitLowSelectivity(benchmark::State& state) {
	auto q4join = Query(rightNs_).Where("id", CondLe, 250);
	const auto q = Query(mainNs_).InnerJoin(std::move(q4join), "id", CondEq, "id").ReqTotal();
	benchQuery(q, state);
}

void ApiTvSimple::SubQueryEq(benchmark::State& state) {
	const auto q = [&] {
		auto subQuery = Query(rightNs_).Select("field").Where("id", CondEq, VariantArray::Create(int(rand() % kTotalItemsMainJoinNs)));
		return Query(mainNs_).Where("id", CondEq, std::move(subQuery));
	};
	benchQuery(q, state);
}

void ApiTvSimple::SubQuerySet(benchmark::State& state) {
	const auto q = [&] {
		const int rangeMin = rand() % (kTotalItemsMainJoinNs - 500);
		auto subQuery = Query(rightNs_).Select("id").Where("unique_order", CondRange, VariantArray::Create(rangeMin, rangeMin + 500));
		return Query(mainNs_).Where("id", CondSet, std::move(subQuery));
	};
	benchQuery(q, state);
}

void ApiTvSimple::SubQueryAggregate(benchmark::State& state) {
	const auto q = [&] {
		auto subQuery = Query(rightNs_)
							.Aggregate(AggAvg, {"id"})
							.Where("id", CondLt, VariantArray::Create(int(rand() % kTotalItemsMainJoinNs)))
							.Limit(500);
		return Query(mainNs_).Where("id", CondEq, std::move(subQuery));
	};
	benchQuery(q, state);
}

template <typename Condition, typename Cache>
void ApiTvSimple::QueryForcedSortSelectiveId(State& state) {
	constexpr bool negated = std::is_same_v<Condition, NotBracket>;
	constexpr bool orLeaf = std::is_same_v<Condition, OrLeaf>;
	constexpr bool cached = std::is_same_v<Cache, CachedIdset>;
	// Keep IDs unique across Google Benchmark's calibration runs as well.
	static thread_local int iteration = 0;
	const auto makeIds = [&] {
		VariantArray ids;
		for (int i = 0; i < 10; ++i) {
			ids.emplace_back(id_seq_->Start() + i);
		}
		// Changing a missing ID keeps the result fixed but prevents reuse of the merged idset.
		// Each query shape uses disjoint missing IDs so one benchmark cannot warm another's cold idset.
		ids.emplace_back(id_seq_->End() + 1 + (cached ? 0 : 4 * ++iteration + int(negated) + 2 * int(orLeaf)));
		return ids;
	};
	const auto query = [&] {
		const auto ids{makeIds()};
		auto q{Query(nsdef_.name)};
		if constexpr (orLeaf) {
			// The empty OR condition must not reduce the budget for the following ID lookup.
			// The preceding bracket keeps this OR condition separate from the index iterator inside it.
			q.OpenBracket().Where("year", CondGe, kMinYear).Where("genre", CondGe, 0).CloseBracket().Or().Where("year", CondEq, 1900);
		} else {
			if constexpr (negated) {
				q.Not();
			} else {
				q.OpenBracket();
			}
			q.OpenBracket().Where("year", CondEq, 1900).Where("genre", CondEq, 0).CloseBracket();
			if constexpr (!negated) {
				q.Or().Where("year", CondGe, kMinYear).CloseBracket();
			}
		}
		return q.Where("id", CondSet, ids).Where("year", CondGe, kMinYear).Sort("id", SortOrder::Desc, ids).Limit(1);
	};
	if constexpr (cached) {
		// Prime the idset with an ID-only query, even if the measured query falls back to a comparator.
		for (int i = 0; i < 10; ++i) {
			reindexer::QueryResults result;
			const auto err = db_->Select(Query(nsdef_.name).Where("id", CondSet, makeIds()), result);
			if (!err.ok()) {
				state.SkipWithError(err.what());
				return;
			}
		}
	}
	benchQuery(query, state);
}

void ApiTvSimple::QueryForcedSortHash(State& state) {
	const auto forcedSort = generateForcedSort(id_seq_->Start(), id_seq_->Current(), 10);
	auto q = Query(nsdef_.name).Where("age", CondLt, 2).Sort("id", SortOrder::Asc, forcedSort).Limit(20);
	benchQuery(q, state);
}

void ApiTvSimple::QueryForcedSortTree(State& state) {
	// 'year' has low selectivity, so we are not getting any benefits from tree-index here.
	// Hovewer, 'year'-index shows much better performance in the distinct-version of this benchmark (QueryForcedSortDistinctTree)
	const auto forcedSort = generateForcedSort(kMinYear, kMaxYear, 5);
	auto q = Query(nsdef_.name).Where("age", CondLt, 2).Sort("year", SortOrder::Asc, forcedSort).Limit(20);
	benchQuery(q, state);
}

void ApiTvSimple::QueryForcedSortDistinctHash(State& state) {
	const auto forcedSort = generateForcedSort(id_seq_->Start(), id_seq_->Current(), 10);
	auto q = Query(nsdef_.name).Distinct("uuid_str").Where("age", CondLt, 2).Sort("id", SortOrder::Asc, forcedSort).Limit(20);
	benchQuery(q, state);
}

void ApiTvSimple::QueryForcedSortDistinctLowSelectivityHash(State& state) {
	const auto forcedSort = generateForcedSort(id_seq_->Start(), id_seq_->Current(), 10);
	const auto q = Query(nsdef_.name).Distinct("start_time").Where("age", CondLt, 2).Sort("id", SortOrder::Asc, forcedSort).Limit(20);
	benchQuery(q, state);
}

void ApiTvSimple::QueryForcedSortDistinctTree(State& state) {
	const auto forcedSort = generateForcedSort(kMinYear, kMaxYear, 5);
	const auto q = Query(nsdef_.name).Distinct("uuid_str").Where("age", CondLt, 2).Sort("year", SortOrder::Asc, forcedSort).Limit(20);
	benchQuery(q, state);
}

template <typename Total>
void ApiTvSimple::Query2CondInnerJoin2Cond(benchmark::State& state) {
	auto q4join = Query(kJoinNamespace)
					  .Where("device", CondSet, {"ottstb", "smarttv", "stb"})
					  .Where("location", CondSet, {"mos", "dv", "sib", "ural"});

	auto q = Query(nsdef_.name)
				 .Where("genre", CondEq, 5)
				 .Where("year", CondRange, {2010, 2016})
				 .InnerJoin(std::move(q4join), "price_id", CondSet, "id")
				 .Sort("year", SortOrder::Asc)
				 .Limit(20);
	Total::Apply(q);

	benchQuery(q, state);
}

template <typename Total>
void ApiTvSimple::Query2CondInnerJoin3Cond(benchmark::State& state) {
	auto q4join = Query(kJoinNamespace)
					  .Where("device", CondSet, {"ottstb", "smarttv", "stb"})
					  .Where("location", CondSet, {"mos", "dv", "sib", "ural"})
					  .Where("id", CondLt, kPriceIdStart + kPriceIdRegion);

	auto q = Query(nsdef_.name)
				 .Where("genre", CondEq, 5)
				 .Where("year", CondRange, {2010, 2016})
				 .InnerJoin(std::move(q4join), "price_id", CondSet, "id")
				 .Sort("year", SortOrder::Asc)

				 .Limit(20);
	Total::Apply(q);
	benchQuery(q, state);
}

template <typename Total>
void ApiTvSimple::Query2CondInnerNestedJoin(benchmark::State& state) {
	auto q4nestedJoin =
		Query(kJoinNamespace).Where("location", CondSet, {"mos", "dv", "sib", "ural"}).Where("id", CondLt, kPriceIdStart + kPriceIdRegion);
	auto q4join = Query(kJoinNamespace)
					  .Where("device", CondSet, {"ottstb", "smarttv", "stb"})
					  .Where("location", CondSet, {"mos", "dv", "sib", "ural"})
					  .InnerJoin(std::move(q4nestedJoin), "parent_id", CondEq, "id");

	auto q = Query(nsdef_.name)
				 .Where("genre", CondEq, 5)
				 .Where("year", CondRange, {2010, 2016})
				 .InnerJoin(std::move(q4join), "price_id", CondSet, "id")
				 .Sort("year", SortOrder::Asc)
				 .Limit(20);
	Total::Apply(q);
	benchQuery(q, state);
}

void ApiTvSimple::InnerJoinInjectConditionFromMain(benchmark::State& state) {
	constexpr size_t step = 7;
	size_t i = 4;
	const auto q = [&] {
		i += step;
		return Query(nsdef_.name)
			.Where("price_id", CondSet, priceIDs_.at(i % priceIDs_.size()))
			.InnerJoin(Query(kJoinNamespace), "price_id", CondSet, "id")
			.Limit(100);
	};
	benchQuery(q, state);
}

void ApiTvSimple::InnerJoinRejectInjection(benchmark::State& state) {
	const auto q = Query(nsdef_.name).Where("id", CondEq, {-100}).InnerJoin(Query{kJoinNamespace}, "price_id", CondSet, "id");
	benchQuery(q, state, allowEmptyResult);
}

void ApiTvSimple::Query0CondInnerPreSelectStoreValues(benchmark::State& state) {
	using reindexer::joins::PreSelect;
	static const std::string rightNs = "rightNs";
	static const std::vector<std::string> leftNs = {"leftNs1", "leftNs2", "leftNs3", "leftNs4"};
	static constexpr const char* id = "id";
	static constexpr const char* data = "data";
	static constexpr int maxDataValue = 10;
	static constexpr int maxRightNsRowCount = maxDataValue * (PreSelect::MaxIterationsForValuesOptimization - 1);
	static constexpr int maxLeftNsRowCount = 10000;

	const auto createNs = [this, &state](const std::string& ns) {
		reindexer::Error err = db_->OpenNamespace(ns);
		if (!err.ok()) {
			state.SkipWithError(err.what());
		}
		err = db_->AddIndex(ns, {id, "hash", "int", IndexOpts().PK()});
		if (!err.ok()) {
			state.SkipWithError(err.what());
		}
		err = db_->AddIndex(ns, {data, "hash", "int", IndexOpts()});
		if (!err.ok()) {
			state.SkipWithError(err.what());
		}
	};
	const auto fill = [this, &state](const std::string& ns, int startId, int endId) {
		reindexer::Error err;
		for (int i = startId; i < endId; ++i) {
			reindexer::Item item = db_->NewItem(ns);
			item[id] = i;
			item[data] = i % maxDataValue;
			err = db_->Upsert(ns, item);
			if (!err.ok()) {
				state.SkipWithError(err.what());
			}
		}
	};

	createNs(rightNs);
	fill(rightNs, 0, maxRightNsRowCount);
	for (size_t i = 0; i < leftNs.size(); ++i) {
		createNs(leftNs[i]);
		fill(leftNs[i], 0, maxLeftNsRowCount);
	}
	AllocsTracker allocsTracker(state);
	for (auto _ : state) {	// NOLINT(*deadcode.DeadStores)
		std::vector<std::thread> threads;
		threads.reserve(leftNs.size());
		for (size_t i = 0; i < leftNs.size(); ++i) {
			threads.emplace_back([this, i, &state]() {
				const auto q = Query(leftNs[i]).InnerJoin(Query(rightNs).Where(data, CondEq, rand() % maxDataValue), data, CondEq, data);

				reindexer::QueryResults qres;
				reindexer::Error err = db_->Select(q, qres);
				if (!err.ok()) {
					state.SkipWithError(err.what());
				}
				checkNotEmpty(qres, state);
			});
		}
		for (auto& th : threads) {
			th.join();
		}
	}
}

template <typename Total>
void ApiTvSimple::Query4CondRangeDropCache(benchmark::State& state) {
	IndexCacheSetter cacheDropper(*db_);
	Query4CondRange<Total, BaseFixture::AscSort>(state);
}

void ApiTvSimple::DisableBackgroundIndexOptimization(benchmark::State& state) {
	for (auto _ : state) {	// NOLINT(*deadcode.DeadStores)
		{
			// Save current config
			reindexer::QueryResults result;
			auto err = db_->Select(Query(reindexer::kConfigNamespace).Where("type", CondEq, "namespaces"), result);
			if (!err.ok()) {
				state.SkipWithError(err.what());
			}
			assertrx(result.Count() == 1);
			auto configItem = result.begin().GetItem(false);
			configBackupJson_ = configItem.GetJSON();
		}

		{
			// Disable background index optimization
			reindexer::WrSerializer ser;
			reindexer::JsonBuilder jb(ser);

			jb.Put("type", "namespaces");
			auto nsArray = jb.Array("namespaces");
			auto ns = nsArray.Object();

			ns.Put("namespace", nsdef_.name);
			ns.Put("optimization_timeout_ms", 0);
			ns.End();

			nsArray.End();
			jb.End();

			auto item = db_->NewItem(nsdef_.name);
			if (!item.Status().ok()) {
				state.SkipWithError(item.Status().what());
			}
			auto err = item.FromJSON(ser.Slice());
			if (!err.ok()) {
				state.SkipWithError(err.what());
			}
			err = db_->Upsert(reindexer::kConfigNamespace, item);
			if (!err.ok()) {
				state.SkipWithError(err.what());
			}
		}
		{
			// Dirty ~1% of documents so WarmUp's dense (committed) idsets do not dominate
			// the subsequent NoOpt measurements
			const int dirtyCount = std::max(1, id_seq_->Count() / 100);
			id_seq_->Reset();
			for (int i = 0; i < dirtyCount; ++i) {
				auto item = MakeItem(state);
				if (!item.Status().ok()) {
					state.SkipWithError(item.Status().what());
					break;
				}

				auto err = db_->Update(nsdef_.name, item);
				if (!err.ok()) {
					state.SkipWithError(err.what());
					break;
				}
			}
		}
	}
}

void ApiTvSimple::RestoreBackgroundIndexOptimization(benchmark::State& state) {
	for (auto _ : state) {	// NOLINT(*deadcode.DeadStores)
		auto item = db_->NewItem(nsdef_.name);
		if (!item.Status().ok()) {
			state.SkipWithError(item.Status().what());
		}
		auto err = item.FromJSON(configBackupJson_);
		if (!err.ok()) {
			state.SkipWithError(err.what());
		}
		err = db_->Upsert(reindexer::kConfigNamespace, item);
		if (!err.ok()) {
			state.SkipWithError(err.what());
		}
	}
}

void ApiTvSimple::query2CondIdSet(benchmark::State& state, const std::vector<std::vector<int>>& idsets) {
	unsigned counter = 0;
	const auto q = [&] {
		return Query(rightNs_)
			.Where("id", CondSet, idsets[counter++ % idsets.size()])
			.Where("field", CondGt, int(kTotalItemsMainJoinNs / 2))
			.Limit(20);
	};
	LowSelectivityItemsCounter itemsCounter{state};
	benchQuery(q, state, itemsCounter);
}

std::vector<Variant> ApiTvSimple::generateForcedSort(int minVal, int maxVal, unsigned int cnt) {
	std::vector<Variant> res;
	res.reserve(cnt);
	reindexer::fast_hash_set<int> uvals;
	assertrx(maxVal >= minVal);
	unsigned diff = maxVal - minVal;
	assertrx(diff > cnt);
	while (uvals.size() < cnt) {
		uvals.emplace(minVal + rand() % diff);
	}
	for (auto val : uvals) {
		res.emplace_back(val);
	}
	return res;
}

void ApiTvSimple::Query2CondIdSet10(benchmark::State& state) { query2CondIdSet(state, idsets_.at(10)); }
void ApiTvSimple::Query2CondIdSet100(benchmark::State& state) { query2CondIdSet(state, idsets_.at(100)); }
void ApiTvSimple::Query2CondIdSet500(benchmark::State& state) { query2CondIdSet(state, idsets_.at(500)); }
void ApiTvSimple::Query2CondIdSet2000(benchmark::State& state) { query2CondIdSet(state, idsets_.at(2000)); }
void ApiTvSimple::Query2CondIdSet20000(benchmark::State& state) { query2CondIdSet(state, idsets_.at(20000)); }

template <typename Total, typename Sort>
void ApiTvSimple::Query3CondOr(benchmark::State& state) {
	const auto q = [&] {
		auto q =
			Query(nsdef_.name).Where("genre", CondEq, 5).Where("year", CondRange, {2012, 2016}).Or().Where("year", CondEq, 2010).Limit(20);
		Total::Apply(q);
		Sort::Apply(q, "year");
		return q;
	};
	benchQuery(q, state);
}

template <typename Total>
void ApiTvSimple::QueryUncommitedWithBrackets(benchmark::State& state) {
	const auto q = [&] {
		const int startTime = random<int>(0, 30000);
		const int endTime = startTime + 10000;

		auto q = Query(nsdef_.name)
					 .Where("year", CondRange, {2012, 2016})
					 .Where("genre", CondEq, 5)
					 .Or()
					 .OpenBracket()
					 .Where("year", CondLe, 2010)
					 .Where("start_time", CondGt, startTime)
					 .Where("end_time", CondLt, endTime)
					 .CloseBracket()
					 .Sort("year", SortOrder::Asc)
					 .Limit(20);
		Total::Apply(q);
		return q;
	};
	benchQuery(q, state);
}

template <typename Total>
void ApiTvSimple::QueryUncommitedWithUnorderedCond(benchmark::State& state) {
	const auto q = [&] {
		const int startTime = random<int>(0, 30000);
		const int endTime = startTime + 10000;

		auto q = Query(nsdef_.name)
					 .Where("year", CondSet, {2010, 2012, 2014})
					 .Where("start_time", CondGt, startTime)
					 .Or()
					 .Where("end_time", CondLt, endTime)
					 .Where("year", CondRange, {2012, 2016})
					 .Where("genre", CondEq, 5)
					 .Sort("year", SortOrder::Asc)
					 .Limit(20);
		Total::Apply(q);
		return q;
	};
	benchQuery(q, state);
}

void ApiTvSimple::QueryWideRangePlanning(State& state) {
	const int rangeEnd = int((4 * maxItems_) / 5);
	const auto q = Query(nsdef_.name)
					   .Where("unique_order", CondRange, {1, rangeEnd})
					   .Where("genre", CondRange, {0, 39})
					   .Sort("unique_order", SortOrder::Asc)
					   .Limit(20);
	benchQuery(q, state);
}

void ApiTvSimple::QueryWideRange(State& state) {
	const int rangeEnd = int((4 * maxItems_) / 5);
	const auto q = Query(nsdef_.name).Where("unique_order", CondRange, {1, rangeEnd}).Sort("unique_order", SortOrder::Asc).Limit(20);
	benchQuery(q, state);
}

void ApiTvSimple::QueryWideRangeTotal(State& state) {
	const int rangeEnd = int((4 * maxItems_) / 5);
	const auto q =
		Query(nsdef_.name).Where("unique_order", CondRange, {1, rangeEnd}).Sort("unique_order", SortOrder::Asc).Limit(20).ReqTotal();
	auto checker = [rangeEnd, &state](const reindexer::QueryResults& qres) {
		checkNotEmpty(qres, state);
		if (qres.TotalCount() != size_t(rangeEnd)) [[unlikely]] {
			const auto message = fmt::format("Wide range total count {} does not match expected {}", qres.TotalCount(), rangeEnd);
			state.SkipWithError(message.c_str());
		}
	};
	benchQuery(q, state, checker);
}

template <typename Total, typename Sort>
void ApiTvSimple::Query3CondRangeDistinctLowSelNoUnordered(State& state) {
	const auto q = [&] {
		const int startTime = random<int>(0, 30000);
		const int endTime = startTime + 10000;

		auto q = Query(nsdef_.name)
					 .Where("year", CondRange, {2010, 2016})
					 .Where("start_time", CondGt, startTime)
					 .Where("end_time", CondLt, endTime)
					 .Distinct("end_time")
					 .Limit(20);
		Total::Apply(q);
		Sort::Apply(q, "end_time");
		return q;
	};
	benchQuery(q, state);
}

template <typename Total, typename Sort>
void ApiTvSimple::Query4CondRangeDistinctHighSel(State& state) {
	const auto q = [&] {
		const int startTime = random<int>(0, 30000);
		const int endTime = startTime + 10000;

		auto q = Query(nsdef_.name)
					 .Where("genre", CondEq, 5)
					 .Where("year", CondRange, {2010, 2016})
					 .Where("start_time", CondGt, startTime)
					 .Where("end_time", CondLt, endTime)
					 .Distinct("year")
					 .Limit(20);
		Total::Apply(q);
		Sort::Apply(q, "year");
		return q;
	};
	benchQuery(q, state);
}

template <typename Total, typename Sort>
void ApiTvSimple::Query4CondRangeDistinctLowSel(State& state) {
	const auto q = [&] {
		const int startTime = random<int>(0, 30000);
		const int endTime = startTime + 10000;

		auto q = Query(nsdef_.name)
					 .Where("genre", CondEq, 5)
					 .Where("year", CondRange, {2010, 2016})
					 .Where("start_time", CondGt, startTime)
					 .Where("end_time", CondLt, endTime)
					 .Distinct("end_time")
					 .Limit(20);
		Total::Apply(q);
		Sort::Apply(q, "year");
		return q;
	};
	benchQuery(q, state);
}

template <typename Sort>
void ApiTvSimple::Query2Distinct(State& state) {
	constexpr bool with3Cond = false;
	query2Distinct<Sort, with3Cond>(state);
}

template <typename Sort>
void ApiTvSimple::Query3Cond2Distinct(State& state) {
	constexpr bool with3Cond = true;
	query2Distinct<Sort, with3Cond>(state);
}

namespace {

class [[nodiscard]] AggregationsOnlyChecker {
public:
	explicit AggregationsOnlyChecker(size_t expectedAggregations) noexcept : expectedAggregations_(expectedAggregations) {}

	void operator()([[maybe_unused]] reindexer::QueryResults& qres) const {
		assertrx(qres.Count() == 0);
		assertrx(qres.GetAggregationResults().size() == expectedAggregations_);
	}

private:
	size_t expectedAggregations_;
};

}  // namespace

template <typename Sort, bool with3Cond>
void ApiTvSimple::query2Distinct(State& state) {
	const auto q = [&] {
		auto q = Query(nsdef_.name).Distinct("year").Distinct("end_time");
		if constexpr (with3Cond) {
			const size_t randomPackage = random<size_t>(0, packages_.size() - 1);
			q.Where("genre", CondEq, 5).Where("year", CondRange, {2010, 2016}).Where("packages", CondSet, packages_.at(randomPackage));
		}
		Sort::Apply(q, "year");
		return q;
	};
	AggregationsOnlyChecker checker{2};
	benchQuery(q, state, checker);
}

template <typename Sort>
void ApiTvSimple::Query2DistinctWeakEqRange(State& state) {
	// Target path for multi-distinct heuristics:
	// weak unordered Eq (triggers hasNonCompatibleDistinct&&hasUnorderedConds abort without multi-distinct ignore)
	// + ordered Range on year (Compatible for AdviceSortingIndex / unbuilt).
	const auto q = [&] {
		const int startTime = random<int>(0, 30000);
		const int endTime = startTime + 10000;
		auto q = Query(nsdef_.name)
					 .Distinct("year")
					 .Distinct("end_time")
					 .Where("age", CondEq, 2)
					 .Where("year", CondRange, {2010, 2016})
					 .Where("start_time", CondGt, startTime)
					 .Where("end_time", CondLt, endTime);
		Sort::Apply(q, "year");
		return q;
	};
	AggregationsOnlyChecker checker{2};
	benchQuery(q, state, checker);
}

}  // namespace reindexer_benchmarks
