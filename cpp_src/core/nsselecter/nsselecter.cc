#include "nsselecter.h"
#include <sstream>
#include <tuple>
#include <utility>
#include "helpers.h"
#include "resulthandler.h"

#include "core/formatters/id_type_fmt.h"
#include "core/id_type.h"
#include "core/index/float_vector/float_vector_index.h"
#include "core/namespace/namespaceimpl.h"
#include "core/nsselecter/joins/iterators.h"
#include "core/nsselecter/joins/results.h"
// NOLINTNEXTLINE(misc-include-cleaner)
#include "core/nsselecter/joins/select_strategy.h"
#include "core/queryresults/fields_filter.h"
#include "core/sorting/reranker.h"
#include "core/sorting/sortexpression.h"
#include "debug/crashqueryreporter.h"
#include "estl/type_traits.h"
#include "forcedsorthelpers.h"
#include "itemcomparator.h"
#include "knn_streaming_index_iterator.h"
#include "qresexplainholder.h"
#include "querypreprocessor.h"
#include "sorting_heuristics.h"
#include "tools/assertrx.h"
#include "tools/logger.h"

using namespace std::string_view_literals;

namespace reindexer {
namespace {
constexpr int kCancelCheckFrequency = 1024;

std::string_view rankedTypeToErr(QueryRankType type) {
	switch (type) {
		case QueryRankType::No:
			return "not ranked query"sv;
		case QueryRankType::FullText:
			return "fulltext query"sv;
		case QueryRankType::KnnIP:
			return "knn with inner product metric query"sv;
		case QueryRankType::KnnL2:
			return "knn with L2 metric query"sv;
		case QueryRankType::KnnCos:
			return "knn with cosine metric query"sv;
		case QueryRankType::Hybrid:
			return "hybrid query"sv;
		case QueryRankType::NotSet:
			break;
	}
	throw_as_assert;
}

template <typename JoinPreSelectCtx>
RankSortType determineRankSortType(QueryRankType queryRankType, IsRanked isRanked, const std::optional<Reranker>& reranker,
								   const SelectAndPreSelectCtx<JoinPreSelectCtx>& ctx) {
	if (queryRankType == QueryRankType::Hybrid) {
		assertrx_throw(reranker);
		// NOLINTNEXTLINE (bugprone-unchecked-optional-access)
		return reranker->IsRRF() ? RankSortType::IDAndPositions : RankSortType::IDOnly;
	} else if (isRanked && (ctx.isMergeQuery == IsMergeQuery_True || !ctx.query.MergeQueries().empty())) {
		return RankSortType::RankAndID;
	} else {
		return RankSortType::RankOnly;
	}
}

StrictMode queryStrictMode(const SelectCtx& ctx, StrictMode nsMode) noexcept {
	if (ctx.inTransaction) {
		return StrictModeNone;
	}
	const auto mode = ctx.query.GetStrictMode();
	return mode == StrictModeNotSet ? nsMode : mode;
}

bool isLeftJoin(const joins::ItemsProcessor& selector, const SelectCtx& sctx) {
	return (selector.Type() == JoinType::LeftJoin) && (selector.LeftNsId() == sctx.nsid);
}

bool haveRank(LocalQueryResults& result, IsMergeQuery isMergeSubQuery, bool hasSorting, QueryRankType queryRankType, bool withRank) {
	const bool curRanked = queryRankType != QueryRankType::No;
	// A field-sorted merge stays ranked only when every subquery is ranked: the sort expression may use rank().
	// One not ranked result makes the whole merge not ranked.
	// An empty container stays in the unranked variant, so the previous branch is result.haveRank.
	// The main MERGE query is IsMergeQuery too, but it has no previous branch: haveRank is still the default false.
	if (isMergeSubQuery == IsMergeQuery_True && hasSorting && result.haveRank != curRanked) {
		if (result.needOutputRank || (withRank && curRanked)) [[unlikely]] {
			throw Error(errLogic, "WithRank() is not available for a merge query that contains both ranked and not ranked results");
		}
		if (!result.Items().Empty() && bool(result.Items().IsRanked()) != curRanked) {
			if (result.Items().IsRanked()) {
				result.Items().DropRanks();
			}
			return false;
		}
	}
	return curRanked;
}

template <typename SelectCtxT>
QueryPreprocessor::AllowForcedSortOptimization allowForcedSortOptimization(const SelectCtxT& ctx) noexcept {
	if constexpr (IsJoinSelectCtx<SelectCtxT>) {
		// The forced stage selects without the sort index, while a JOIN select must keep the ordered index of its preselect
		if (ctx.preSelect.Result().sortOrder.index) {
			return QueryPreprocessor::AllowForcedSortOptimization::No;
		}
	}
	return QueryPreprocessor::AllowForcedSortOptimization::Yes;
}

}  // namespace

template <typename JoinPreSelectCtx>
void NsSelecter::operator()(LocalQueryResults& result, SelectAndPreSelectCtx<JoinPreSelectCtx>& ctx, const RdxContext& rdxCtx) {
	// const std::string sql = ctx.query.GetSQL();
	// std::cout << sql << std::endl;
	using SelectCtxT = SelectAndPreSelectCtx<JoinPreSelectCtx>;

	// A local OFFSET could cause FirstSortKeyTracker to discard rows and joined items from previous MERGE branches.
	if (ctx.isMergeQuery && ctx.HasOffset()) [[unlikely]] {
		throw Error(errLogic, "MERGE must apply OFFSET to the combined result");
	}

	const size_t resultInitSize = result.Count();
	ctx.sortingContext.enableSortOrders = ns_->SortOrdersBuilt();
	const LogLevel logLevel = std::max(ns_->config_.logLevel, LogLevel(ctx.query.DebugLevel()));

	SingleQueryExplainCalc explain(ns_->name_, ctx.query.NeedExplain() || logLevel >= LogInfo);
	explain.SetSubQueriesExplains(std::move(ctx.subQueriesExplains));
	ActiveQueryScope queryScope(ctx, ns_->indexOptimizer_.StateRef(), explain, ns_->locker_.InvalidationType(), ns_->strHolder_.get());

	explain.SetPreselectTime(ctx.joinPreSelectTimeTotal);
	explain.StartTiming();

	joins::SelectStrategy<SelectCtxT> joinSelectStrategy{ctx};
	ResultHandler<decltype(result), SelectCtxT> resultHandler{result};

	const auto aggregationQueryRef = ctx.isMergeQuerySubQuery() ? *ctx.parentQuery : ctx.query;
	auto containSomeAggCount = [&aggregationQueryRef](AggType type) noexcept {
		auto it = std::find_if(aggregationQueryRef.Aggregations().begin(), aggregationQueryRef.Aggregations().end(),
							   [type](const AggregateEntry& agg) { return agg.Type() == type; });
		return it != aggregationQueryRef.Aggregations().end();
	};

	bool needPutCachedTotal = false;
	const auto initTotalCount = result.totalCount;
	const bool containAggCount = containSomeAggCount(AggCount);
	const bool containAggCountCached = !containAggCount && containSomeAggCount(AggCountCached);
	bool needCalcTotal = aggregationQueryRef.CalcTotal() == ModeAccurateTotal || containAggCount;

	QueryCacheKey ckey;
	if (aggregationQueryRef.CalcTotal() == ModeCachedTotal || containAggCountCached) {
		if (ctx.query.HasVolatileExpressions()) {
			needCalcTotal = true;
		} else {
			ckey = QueryCacheKey{ctx.query, kCountCachedKeyMode, ctx.joinItemsProcessors};

			auto cached = ns_->queryCountCache_.Get(ckey);
			if (cached.valid && cached.val.IsInitialized()) {
				result.totalCount += cached.val.totalCount;
				if (logLevel >= LogTrace) [[unlikely]] {
					logFmt(LogInfo, "[{}] using total count value from cache: {}", ns_->name_, result.totalCount);
				}
			} else {
				needPutCachedTotal = cached.valid;
				needCalcTotal = true;
				if (logLevel >= LogTrace) [[unlikely]] {
					logFmt(LogInfo, "[{}] total count value for cache will be calculated by query", ns_->name_);
				}
			}
		}
	}

	auto aggregators = getAggregators(aggregationQueryRef.Aggregations(), aggregationQueryRef.GetStrictMode());
	QueryPreprocessor qPreproc(QueryEntries{ctx.query.Entries()},
							   {.metadata = ns_->metadataView(),
								.indexes = ns_->indexes(),
								.itemsCount = ns_->itemsCount(),
								.nsName = ns_->name_,
								.strictMode = queryStrictMode(ctx, ns_->config_.strictMode),
								.allowForcedSortOptimization = allowForcedSortOptimization(ctx)},
							   ctx);
	qPreproc.InitIndexedQueries();

	OnConditionInsertions explainInsertedOnConditions;
	if (!ctx.joinItemsProcessors.empty()) {
		qPreproc.InsertConditionsFromJoins(ctx.joinItemsProcessors, explainInsertedOnConditions, logLevel, ctx.inTransaction,
										   ctx.sortingContext.enableSortOrders, rdxCtx);
		explain.PutOnConditionInsertions(&explainInsertedOnConditions);
	}
	qPreproc.AddDistinctEntries(aggregators);

	bool aggregationsOnly = aggregators.size() > 1 || (aggregators.size() == 1 && aggregators[0].Type() != AggDistinct);
	auto rankedQueryEntry = qPreproc.GetQueryRankType();
	if constexpr (IsJoinPreSelectCtx<SelectCtxT>) {
		if (rankedQueryEntry.queryRankType != QueryRankType::No) [[unlikely]] {
			throw Error(errQueryExec, "Ranked search (fulltext, KNN, hybrid) cannot be in joined subquery");
		}
		// Only cached preselect iterators can outlive the query that supplied the condition strings.
		if (ns_->config().cacheMode != CacheModeOff) {
			qPreproc.HoldStrings();
		}
	}
	if (rankedQueryEntry.queryRankType != QueryRankType::No && rdxCtx.IsShardingParallelExecution()) [[unlikely]] {
		throw Error{errLogic, "Full text or float vector query by several sharding hosts"};
	}
	if (ctx.queryRankType == QueryRankType::NotSet) {
		ctx.queryRankType = rankedQueryEntry.queryRankType;
	} else if (rankedQueryEntry.queryRankType != ctx.queryRankType &&
			   (ctx.query.GetSortingEntries().empty() || rankedQueryEntry.queryRankType == QueryRankType::Hybrid ||
				ctx.queryRankType == QueryRankType::Hybrid)) [[unlikely]] {
		assertrx_dbg(ctx.isMergeQuery);
		throw Error{errNotValid,
					"In merge query without sorting all subqueries should contain fulltext or knn with the same metric conditions "
					"at the same time: '{}' VS '{}'",
					rankedTypeToErr(ctx.queryRankType), rankedTypeToErr(rankedQueryEntry.queryRankType)};
	}

	if (rankedQueryEntry.queryRankType != QueryRankType::No && qPreproc.HasForcedSortOptimizationQueryEntry()) {
		// Forced sort optimization is not compatible with ranked queries
		qPreproc.RemoveForcedSortOptimizationQueryEntry();
	}
	// Prepare data for select functions
	if (ctx.functions) {
		const bool hasFT =
			rankedQueryEntry.queryRankType == QueryRankType::FullText || rankedQueryEntry.queryRankType == QueryRankType::Hybrid;
		ftFunc_ = ctx.functions->AddNamespace(ctx.query, NsFtFuncInterface{ns_->indexRegistry_}, ctx.nsid, hasFT);
	}

	if (!ctx.skipIndexesLookup) {
		qPreproc.Reduce();
	}
	if (rankedQueryEntry.queryRankType == QueryRankType::FullText) {
		qPreproc.ExcludeFtQuery(rdxCtx);
	}
	result.haveRank = haveRank(result, ctx.isMergeQuerySubQuery(), !ctx.query.GetSortingEntries().empty(), rankedQueryEntry.queryRankType,
							   ctx.query.IsWithRank());

	explain.AddPrepareTime();

	const auto fieldsFilter{FieldsFilter::Create(ctx.query.SelectFilters(), ns_->metadataView())};
	if (ctx.contextCollectingMode) {
		result.addNSContext(ns_->payloadType(), ns_->tagsMatcher(), fieldsFilter, ns_->schema_, ns_->incarnationTag_);
	}

	if (ctx.query.IsWithRank()) {
		if (rankedQueryEntry.queryRankType != QueryRankType::No) [[likely]] {
			if (!result.haveRank) [[unlikely]] {
				throw Error(errLogic, "WithRank() is not available for a merge query that contains both ranked and not ranked results");
			}
			result.needOutputRank = true;
		} else [[unlikely]] {
			throw Error(errLogic, "Rank() is available only for fulltext or knn query");
		}
	}

	SelectIteratorContainer qres(ns_->payloadType(), &ctx);
	if (detectStreamingKnn(qPreproc, rankedQueryEntry.queryRankType, ctx)) {
		qres.SetStreamingKnnMode();
	}
	QresExplainHolder qresHolder(qres, (explain.IsEnabled() || logLevel >= LogTrace) ? QresExplainHolder::ExplainEnabled::Yes
																					 : QresExplainHolder::ExplainEnabled::No);
	LoopCtx lctx(qres, ctx, qPreproc, aggregators, explain);
	if (!ctx.query.ForcedSortOrder().empty() && !qPreproc.MoreThanOneEvaluation()) {
		ctx.isForceAll = true;
	}
	const bool isForceAll = ctx.isForceAll;
	const bool aggregationsOnlyOrig = aggregationsOnly;
	// Captured before a preselect pass replaces the ranked condition with QueryRankType::No.
	const auto rankBeforePasses = rankedQueryEntry;
	do {
		rankedQueryEntry = qPreproc.GetQueryRankType();
		const IsRanked isRanked{rankedQueryEntry.queryRankType != QueryRankType::No};

		qres.Clear(qPreproc.IsSecondForcedSortStage());
		lctx.start = QueryEntry::kDefaultOffset;
		lctx.count = QueryEntry::kDefaultLimit;
		ctx.isForceAll = isForceAll;

		joinSelectStrategy.InitializeSortOrders();

		// Prepare sorting context
		ctx.sortingContext.forcedMode = qPreproc.ContainsForcedSortOrder();
		SortingEntries sortBy = qPreproc.GetSortingEntries(ctx, rankedQueryEntry.queryRankType);
		prepareSortingContext(sortBy, ctx, rankedQueryEntry.queryRankType, rankedQueryEntry.rankedIndexNo,
							  qPreproc.AvailableSelectBySortIndex(), true);
		// Preselect removes the fulltext condition, so GetSortingEntries() is empty and an empty preselect never starts the
		// second pass. The parsed sort is still required to order rows returned by the other MERGE queries.
		if (qPreproc.IsFtExcluded() && ctx.parsedSortExpressions.empty() && !ctx.query.GetSortingEntries().empty()) {
			SortingEntries querySort = ctx.query.GetSortingEntries();
			prepareSortingContext(querySort, ctx, rankBeforePasses.queryRankType, rankBeforePasses.rankedIndexNo, false, false);
		}

		if (ctx.sortingContext.isOptimizationEnabled()) {
			// Un-built btree index optimization is available for query with
			// Check, is it really possible to use it

			if (isRanked ||	 // Disabled if there are search results
				(!std::is_same_v<JoinPreSelectCtx,
								 void> /*&& !ctx.preSelect.Result().btreeIndexOptimizationEnabled*/) ||	 // Disabled in join pre-result
																										 // (TMP: now disable for all right
																										 // queries), TODO: enable right
																										 // queries). If enabled, join
																										 // preselect must keep a non-exact
																										 // planning estimate conservative.
				(qPreproc.Size() && qPreproc.GetQueryEntries().GetOperation(0) == OpNot) ||				 // Not in first condition
				!isSortOptimizationEffective(qPreproc.GetQueryEntries(), ctx, needCalcTotal,
											 rdxCtx)  // Optimization is not effective (e.g. query contains more effective filters)
			) {
				ctx.sortingContext.resetOptimization();
				ctx.isForceAll = true;
			}
		} else {
			joinSelectStrategy.DisableBtreeIndexOptimization();
		}
		if (qPreproc.Count() == 0) {
			ctx.isForceAll = false;
		}

		joinSelectStrategy.FetchPreSelectResults(qres);

		const auto reranker = rankedQueryEntry.queryRankType == QueryRankType::Hybrid
								  ? std::optional(ctx.sortingContext.ToReranker(ns_->metadataView()))
								  : std::nullopt;

		qres.PrepareIteratorsForSelectLoop(qPreproc, ctx.sortingContext.sortId(), rankedQueryEntry.queryRankType,
										   determineRankSortType(rankedQueryEntry.queryRankType, isRanked, reranker, ctx), *ns_, ftFunc_,
										   ranks_, rdxCtx);
		if (rankedQueryEntry.queryRankType == QueryRankType::Hybrid) {
			qres.MergeRanked(ranks_, *reranker, *ns_);
			ctx.sortingContext = {};
		}

		explain.AddSelectTime();

		int maxIterations = qres.GetPlanningBudget();
		if constexpr (IsJoinPreSelectCtx<SelectCtxT>) {
			if (!joinSelectStrategy.BuildPreSelect(qres, sortBy, logLevel,
												   {.maxScanIterations = GetMaxScanIterations(*ns_, ctx.sortingContext),
													.maxIterationsIdSetPreSelect = ns_->config().maxIterationsIdSetPreSelect,
													.payloadType = ns_->payloadType(),
													.tagsMatcher = ns_->tagsMatcher(),
													.nsName = ns_->name_})) {
				ctx.preSelect.Result().compositeStrings = std::move(qPreproc).TakeCompositeStrings(qres);
				return;
			}
		}
		if (!joinSelectStrategy.ExecutePreSelect(maxIterations)) {
			return;
		}
		joinSelectStrategy.BuildSelectIteratorsOfIndexedFields(maxIterations, isRanked, qres, rdxCtx, ftFunc_);

		assertrx_throw(qres.Empty() || (qres.GetOperation(0) != OpOr));

		const bool reverse = !isRanked && ctx.sortingContext.sortIndex() &&
							 std::visit([](const auto& e) noexcept { return e.data.desc; }, ctx.sortingContext.entries[0].AsVariant());

		bool hasComparators = false;
		qres.VisitForEach([](const KnnRawSelectResult&) { throw_as_assert; },
						  Skip<JoinSelectIterator, SelectIteratorsBracket, AlwaysTrue, SelectIterator>{},
						  [&hasComparators](const concepts::OneOf<ComparatorsPackT> auto&) noexcept { hasComparators = true; });

		if (!qres.HasIdsets()) {
			SelectKeyResult scan;
			std::string_view scanName = "-scan"sv;
			maxIterations = GetMaxScanIterations(*ns_, ctx.sortingContext);
			if (ctx.sortingContext.isOptimizationEnabled()) {
				auto it = ns_->indexes()[ctx.sortingContext.uncommitedIndex]->CreateIterator();
				it->SetMaxIterations(maxIterations);
				scan.emplace_back(std::move(it));
			} else {
				// special case - no idset in query
				const auto itemsInUse = ns_->itemsCount();
				const bool haveLotOfFree = (ns_->free_.size() > 200'000) && (ns_->free_.size() > (4 * itemsInUse));
				const bool useSortOrders = ctx.sortingContext.isIndexOrdered() && ctx.sortingContext.enableSortOrders;
				if (haveLotOfFree && !useSortOrders) {
					// Attempt to improve selection time by using dense IdSet, when there are a lot of empty items in namespace
					scanName = "-scan-dns"sv;
					base_idset denseSet;
					denseSet.reserve(itemsInUse);
					for (size_t i = 0, sz = ns_->items_.size(); i < sz; ++i) {
						const auto rowId = IdType::FromNumber(i);
						if (!ns_->items_[rowId].IsFree()) {
							denseSet.emplace_back(rowId);
						}
					}
					scan.emplace_back(make_intrusive<intrusive_atomic_rc_wrapper<IdSetPlain>>(std::move(denseSet)));
				} else {
					// Use ids range
					scan.emplace_back(IdType::Zero(), IdType::FromNumber(maxIterations));
				}
			}
			// Iterator Field Kind: -scan. Sorting Context! -> None
			std::ignore = qres.AppendFront<SelectIterator>(OpAnd, std::move(scan), IsDistinct_False, std::string(scanName),
														   IndexValueType::NotSet, ForcedFirst_True);
		}

		// Rewind all results iterators
		qres.VisitForEach([](const KnnRawSelectResult&) { throw_as_assert; },
						  Skip<JoinSelectIterator, SelectIteratorsBracket, AlwaysTrue, ComparatorsPackT>{},
						  [reverse, maxIterations](SelectIterator& it) { it.Start(reverse, maxIterations); });

		// Get maximum iterations count, for right calculation comparators costs
		qres.SortByCost(maxIterations);

		// Check IdSet must be 1st
		qres.CheckFirstQuery();

		explain.AddPostprocessTime();

		// Do not calculate total in the select loop for a single non-distinct IdSet: its exact cardinality can be probed after the loop.
		// A distinct iterator cannot use that shortcut because ProbeMaxIterations counts row IDs rather than unique values.
		lctx.calcTotal = needCalcTotal &&
						 (hasComparators || qPreproc.MoreThanOneEvaluation() || qres.Size() > 1 || qres.Get<SelectIterator>(0).size() > 1 ||
						  qres.Get<SelectIterator>(0).IsDistinct() || qres.IsStreamingKnnMode());

		// Aggregations can be calculated correctly in a single pass over the items array
		// only if there is no limit and offset in the query,
		// or items are already ordered according to the sorting from the query.
		// At the same time, for a single Distinct-aggregation we must select
		// items with unique values, and recalculate the values of Distinct-aggregation
		// on a correctly formed set of items after applying a select loop.
		lctx.calcAggsImmediately =
			(!ctx.HasLimit() && !ctx.HasOffset()) || ctx.sortingContext.isOptimizationEnabled() || ctx.sortingContext.sortId();
		aggregationsOnly = aggregationsOnlyOrig && lctx.calcAggsImmediately;
		// Sum and count change when duplicate rows are removed, so those rows must stay until dedup.
		// Min and max do not: a repeated document has the same value. Facet, avg and distinct are rejected for MERGE.
		if (ctx.isMergeQuery == IsMergeQuery_True && aggregationsOnly) {
			for (const AggregateEntry& agg : aggregationQueryRef.Aggregations()) {
				if (agg.Type() == AggSum || agg.Type() == AggCount || agg.Type() == AggCountCached) {
					aggregationsOnly = false;
					break;
				}
			}
		}

		if (qPreproc.IsFtExcluded()) {
			auto& ftMergeStatuses = qPreproc.GetFtMergeStatuses();
			ftMergeStatuses.PreparePreselectBuffers();
			if (reverse) {
				selectLoop<true, false>(lctx, ftMergeStatuses, rdxCtx);
			} else {
				selectLoop<false, false>(lctx, ftMergeStatuses, rdxCtx);
			}
		} else {
			if (reverse) {
				if (aggregationsOnly) {
					selectLoop<true, true>(lctx, result, rdxCtx);
				} else {
					selectLoop<true, false>(lctx, result, rdxCtx);
				}
			} else {
				if (aggregationsOnly) {
					selectLoop<false, true>(lctx, result, rdxCtx);
				} else {
					selectLoop<false, false>(lctx, result, rdxCtx);
				}
			}

			// Get total count for simple query with 1 condition and 1 IdSet
			if (needCalcTotal && !lctx.calcTotal) {
				if (!ctx.query.Entries().Empty()) {
					// ReqTotal requires exact cardinality. For a lazy iterator this may perform a full metadata-only index walk,
					// which is still preferable to restarting the payload-level select loop.
					const auto estimate = qres.Get<SelectIterator>(0).ProbeMaxIterations(std::numeric_limits<size_t>::max());
					assertrx_dbg(estimate.IsExact());
					result.totalCount += estimate.value;
				} else {
					result.totalCount += ns_->itemsCount();
				}
			}
		}

		explain.AddLoopTime();
		explain.AddIterations(maxIterations);
		if (!ctx.inTransaction) {
			ThrowOnCancel(rdxCtx);
		}
	} while (qPreproc.NeedNextEvaluation(lctx.start, lctx.count, ctx.matchedAtLeastOnce, qresHolder, needCalcTotal, ctx));

	if constexpr (IsJoinSelectCtx<SelectCtxT>) {
		// MIN/MAX can return no item rows even when their input fills the preselect limit.
		if (ctx.preSelect.Mode() == joins::PreSelectMode::ForInsertion && lctx.count == 0) {
			ctx.preSelect.Reject();
			return;
		}
	}

	// Aggregations should be recalculated if they were not calculated during selectLoop.
	// There is special case for single AggDistinct, because it also contains result items and was not included into aggregationsOnlyOrig
	// flags.
	const bool hasOnlyDistinctAgg = aggregators.size() == 1 && aggregators[0].Type() == AggDistinct;
	if ((aggregationsOnlyOrig || hasOnlyDistinctAgg) && !lctx.calcAggsImmediately) {
		for (auto it = result.begin() + initTotalCount; it != result.end(); ++it) {
			auto& pl = ns_->items_[it.GetItemRef().Id()];
			for (auto& aggregator : aggregators) {
				aggregator.Aggregate(pl);
			}
		}

		if (!hasOnlyDistinctAgg) {
			result.Erase(result.Items().begin() + initTotalCount, result.Items().end());
		}
	}

	if (joinSelectStrategy.ShouldCollectJoinedItems()) {
		processLeftJoins(result, ctx, resultInitSize, rdxCtx);
	}
	if (!ctx.sortingContext.expressions.empty()) {
		joinSelectStrategy.SetPreSelectValuesAfterSorting(ns_->items_);
		resultHandler.SetItemsValuesAfterSorting(ns_->items_, resultInitSize);
	}
	assertrx(fieldsFilter);
	holdFloatVectors(result, ctx, resultInitSize, *fieldsFilter);
	if (ctx.isMergeQuerySubQuery()) [[unlikely]] {
		writeAggregationResultMergeSubQuery(result, std::move(aggregators), ctx);
	} else {
		for (auto& aggregator : aggregators) {
			result.aggregationResults.emplace_back(std::move(aggregator).MoveResult());
		}
	}
	//	Put count/count_cached to aggregations
	if (aggregationQueryRef.HasCalcTotal() || containAggCount || containAggCountCached) {
		AggType t = (aggregationQueryRef.CalcTotal() == ModeAccurateTotal || containAggCount) ? AggCount : AggCountCached;
		if (ctx.isMergeQuerySubQuery()) {
			assertrx_dbg(!result.aggregationResults.empty());
			auto& agg = result.aggregationResults.back();
			assertrx_dbg(agg.GetType() == t);
			agg.UpdateValue(result.totalCount);
		} else {
			AggregationResult ret{t, {"*"}, double(result.totalCount)};
			result.aggregationResults.emplace_back(std::move(ret));
		}
	}

	explain.AddPostprocessTime();
	explain.StopTiming();
	explain.SetSortOptimization(ctx.sortingContext.isOptimizationEnabled());
	explain.PutSortIndex(ctx.sortingContext.sortIndex() ? ctx.sortingContext.sortIndex()->Name() : "-"sv);
	explain.PutSelectors(&qresHolder.GetResultsRef());
	explain.PutItemsProcessors(ctx.joinItemsProcessors);
	explainPutCount(ctx, explain, result);

	if (logLevel >= LogInfo) [[unlikely]] {
		logFmt(LogInfo, "{}", ctx.query.GetSQL());
		explain.LogDump(logLevel);
	}
	if (ctx.query.NeedExplain()) {
		assertrx_dbg(explain.IsEnabled());
		updateExplain(ctx, explain);
	}
	if (logLevel >= LogTrace) [[unlikely]] {
		logFmt(LogInfo, "Query returned: [{}]; total={}", result.Dump(), result.totalCount);
		logPreSelectState(ctx, explain);
	}
	if (needPutCachedTotal) {
		if (logLevel >= LogTrace) [[unlikely]] {
			logFmt(LogInfo, "[{}] put totalCount value into query cache: {} ", ns_->name_, result.totalCount);
		}
		std::ignore = ns_->queryCountCache_.Put(ckey, {static_cast<size_t>(result.totalCount - initTotalCount)});
	}
}

template <>
void NsSelecter::holdFloatVectors(LocalQueryResults&, JoinPreSelectCtx& ctx, size_t, const FieldsFilter& filter) const {
	if (ctx.floatVectorsHolder) {
		if (auto* values = std::get_if<joins::PreSelect::Values>(&ctx.preSelect.Result().payload)) {
			ctx.floatVectorsHolder->Add(*ns_, values->begin(), values->end(), filter);
		}
	}
}

template <>
void NsSelecter::holdFloatVectors(LocalQueryResults& result, MainSelectCtx& ctx, size_t offset, const FieldsFilter& filter) const {
	if (ctx.floatVectorsHolder) {
		ctx.floatVectorsHolder->Add(*ns_, result.begin() + offset, result.end(), filter);
	}
}

template <>
void NsSelecter::holdFloatVectors(LocalQueryResults&, JoinSelectCtx&, size_t, const FieldsFilter&) const {}

bool NsSelecter::detectStreamingKnn(const QueryPreprocessor& qPreproc, QueryRankType queryRankType, const SelectCtx& ctx) const {
	const KnnQueryEntry* knnEntry = nullptr;
	const auto& entries = qPreproc.GetQueryEntries();
	for (size_t i = 0, sz = entries.Size(); i < sz; ++i) {
		if (entries.Is<KnnQueryEntry>(i)) {
			knnEntry = &entries.Get<KnnQueryEntry>(i);
			break;
		}
	}
	if (!knnEntry) {
		return false;
	}

	const KnnSearchParams params = knnEntry->Params();
	if (params.K().has_value()) {
		return false;  // Regular knn-by-k search
	}
	const Index& index = *ns_->indexes()[knnEntry->IndexNo()];
	if (params.Radius().has_value() || index.Opts().FloatVector().Radius().has_value()) {
		return false;  // Query (or index default) radius is set -> regular range search
	}

	// At this point the query is a KNN search without 'k' and without an effective 'radius' -> streaming mode.

	// Streaming search is available for pure KNN queries only (not hybrid / fulltext).
	switch (queryRankType) {
		case QueryRankType::KnnL2:
		case QueryRankType::KnnIP:
		case QueryRankType::KnnCos:
			break;
		case QueryRankType::Hybrid:
			throw Error(errQueryExec, "Streaming KNN search does not support hybrid queries");
		case QueryRankType::No:
		case QueryRankType::FullText:
		case QueryRankType::NotSet:
			throw_as_assert;  // streaming candidate implies a single KNN ranked query
	}

	if (index.Type() != IndexHnsw) {
		throw Error(errQueryExec,
					"KNN query without 'k' and 'radius' (streaming search) is supported for HNSW indexes only, but index '{}' is not HNSW",
					index.Name());
	}
	if (!ctx.query.GetSortingEntries().empty() || !ctx.query.ForcedSortOrder().empty()) {
		throw Error(errQueryExec, "Streaming KNN search does not support ORDER BY");
	}
	return true;
}

size_t NsSelecter::GetMaxScanIterations(const NamespaceImpl& ns, const SortingContext& sortingCtx) {
	const size_t itemsCount{ns.itemsCount()};
	if (sortingCtx.isOptimizationEnabled()) {
		return itemsCount;
	}
	const bool haveLotsOfFreeItems{(ns.free_.size() > 200'000) && (ns.free_.size() > (4 * itemsCount))};
	const bool useSortOrders{sortingCtx.isIndexOrdered() && sortingCtx.enableSortOrders};
	if (haveLotsOfFreeItems && !useSortOrders) {
		return itemsCount;
	} else {
		if (useSortOrders) {
			const Index* index{sortingCtx.sortIndex()};
			assertrx_throw(index);
			return index->SortOrders().size();
		}
		return ns.items_.size();
	}
}

template <>
class [[nodiscard]] NsSelecter::MainNsValueGetter<ItemRefVector::Iterator::RankedIt> {
public:
	explicit MainNsValueGetter(const NamespaceImpl& ns) noexcept : ns_{ns} {}
	const PayloadValue& Value(const ItemRef& itemRef) const noexcept { return ns_.items_[itemRef.Id()]; }
	ConstPayload Payload(const ItemRef& itemRef) const { return ConstPayload{ns_.payloadType(), Value(itemRef)}; }

private:
	const NamespaceImpl& ns_;
};

template <>
class [[nodiscard]] NsSelecter::MainNsValueGetter<ItemRefVector::Iterator::NotRankedIt> {
public:
	explicit MainNsValueGetter(const NamespaceImpl& ns) noexcept : ns_{ns} {}
	const PayloadValue& Value(const ItemRef& itemRef) const noexcept { return ns_.items_[itemRef.Id()]; }
	ConstPayload Payload(const ItemRef& itemRef) const { return ConstPayload{ns_.payloadType(), Value(itemRef)}; }

private:
	const NamespaceImpl& ns_;
};

template <>
class [[nodiscard]] NsSelecter::MainNsValueGetter<joins::PreSelect::Values::Iterator> {
public:
	explicit MainNsValueGetter(const NamespaceImpl& ns) noexcept : ns_{ns} {}
	const PayloadValue& Value(const ItemRef& itemRef) const noexcept { return itemRef.Value(); }
	ConstPayload Payload(const ItemRef& itemRef) const { return ConstPayload{ns_.payloadType(), Value(itemRef)}; }

private:
	const NamespaceImpl& ns_;
};

class [[nodiscard]] NsSelecter::JoinedNsValueGetter {
public:
	JoinedNsValueGetter(const PayloadType& payloadType, const NamespaceName& nsName, const joins::NamespaceResults& jr,
						size_t nsIdx) noexcept
		: payloadType_{payloadType}, nsName_{nsName}, joinedResults_{jr}, nsIdx_{nsIdx} {}
	const PayloadValue& Value(const ItemRef& itemRef) const {
		const joins::ItemIterator it{&joinedResults_, itemRef.Id()};
		const auto jfIt = it.At(nsIdx_);
		if (jfIt == it.End() || jfIt.ItemsCount() == 0) {
			throw Error(errQueryExec, "Not found value joined from ns {}", nsName_);
		}
		if (jfIt.ItemsCount() > 1) {
			throw Error(errQueryExec, "Found more than 1 value joined from ns {}", nsName_);
		}
		return jfIt[0].Value();
	}
	ConstPayload Payload(const ItemRef& itemRef) const { return ConstPayload{payloadType_, Value(itemRef)}; }

private:
	const PayloadType& payloadType_;
	const NamespaceName& nsName_;
	const joins::NamespaceResults& joinedResults_;
	const size_t nsIdx_;
};

template <bool desc, bool multiColumnSort, typename It>
It NsSelecter::applyForcedSort(It begin, It end, const ItemComparator& compare, const SelectCtx& ctx, const joins::NamespaceResults* jr) {
	assertrx_throw(!ctx.sortingContext.entries.empty());
	return std::visit(
		overloaded{
			[](const SortingContext::ExpressionEntry&) -> It { throw Error(errLogic, "Force sort could not be performed by expression"); },
			[&](const SortingContext::FieldEntry& e) {
				return applyForcedSortImpl<desc, multiColumnSort, It>(ns_->metadataView(), begin, end, compare, ctx.query.ForcedSortOrder(),
																	  e.data.expression, MainNsValueGetter<It>{*ns_});
			},
			[&](const SortingContext::JoinedFieldEntry& e) {
				assertrx_throw(!ctx.joinItemsProcessors.empty());
				assertrx_throw(ctx.joinItemsProcessors.size() >= e.nsIdx);
				assertrx_throw(jr);
				const auto& joinItemsProcessor = ctx.joinItemsProcessors[e.nsIdx];
				const auto metadata = joinItemsProcessor.RightNsMetadata();
				const auto resultMetadata = joinItemsProcessor.ResultMetadata();
				return applyForcedSortImpl<desc, multiColumnSort, It>(
					metadata, begin, end, compare, ctx.query.ForcedSortOrder(), std::string{e.field},
					JoinedNsValueGetter{metadata.GetPayloadType(), resultMetadata.nsName, *jr, e.nsIdx});
			},

		},
		ctx.sortingContext.entries[0].AsVariant());
}

template <bool desc, bool multiColumnSort, typename It, typename ValueGetter>
It NsSelecter::applyForcedSortImpl(const NamespaceMetadataView& metadata, It begin, It end, const ItemComparator& compare,
								   const VariantArray& forcedSortOrder, const std::string& fieldName, const ValueGetter& valueGetter) {
	if (const auto indexPos = metadata.TryGetIndexPosByNameOrJsonPath(fieldName)) {
		const int idx = *indexPos;
		if (metadata.IsArrayIndex(idx)) {
			throw Error(errQueryExec, force_sort_helpers::kForcedSortArrayErrorMsg);
		}
		const auto index = metadata.GetIndexMetadata(idx);
		const KeyValueType fieldType{index.KeyType()};
		if (idx < metadata.GetPayloadType().NumFields()) {
			// implementation for regular indexes
			fast_hash_map<Variant, std::ptrdiff_t> sortMap;
			force_sort_helpers::ForcedMapInserter inserter{sortMap};
			for (const auto& value : forcedSortOrder) {
				assertrx_dbg(!value.IsNullValue());
				inserter.Insert(value.convert(fieldType));
			}
			// clang-tidy reports that std::get_temporary_buffer is deprecated
			// NOLINTNEXTLINE (clang-diagnostic-deprecated-declarations)
			const auto boundary = std::stable_partition(
				begin, end, force_sort_helpers::ForcedPartitionerIndexed<desc, ValueGetter>{idx, valueGetter, sortMap});
			const It from = desc ? boundary : begin;
			const It to = desc ? end : boundary;
			std::sort(from, to,
					  force_sort_helpers::ForcedComparatorIndexed<desc, multiColumnSort, ValueGetter>(idx, valueGetter, compare, sortMap));
			return boundary;
		} else if (idx < metadata.GetCompositeIndexesRange().begin) {
			// implementation for sparse indexes
			fast_hash_map<Variant, std::ptrdiff_t> sortMap;
			force_sort_helpers::ForcedMapInserter inserter{sortMap};
			for (const auto& value : forcedSortOrder) {
				assertrx_dbg(!value.IsNullValue());
				inserter.Insert(value.convert(fieldType));
			}
			const auto& tagsPath = index.Fields().Paths().front();
			const auto kvt = index.KeyType();

			// clang-tidy reports that std::get_temporary_buffer is deprecated
			// NOLINTNEXTLINE (clang-diagnostic-deprecated-declarations)
			const auto boundary = std::stable_partition(
				begin, end,
				force_sort_helpers::ForcedPartitionerIndexedJsonPath<desc, ValueGetter>{tagsPath, kvt, index.Name(), valueGetter, sortMap});
			const It from = desc ? boundary : begin;
			const It to = desc ? end : boundary;
			std::sort(from, to,
					  force_sort_helpers::ForcedComparatorIndexedJsonPath<desc, multiColumnSort, ValueGetter>(tagsPath, kvt, valueGetter,
																											  compare, sortMap));
			return boundary;
		} else {
			// implementation for composite indexes
			const auto& payloadType = metadata.GetPayloadType();
			const FieldsSet& fields = index.Fields();
			unordered_payload_map_fast<std::ptrdiff_t> sortMap(PayloadType{payloadType}, FieldsSet{fields});
			force_sort_helpers::ForcedMapInserter inserter{sortMap};
			for (auto value : forcedSortOrder) {
				std::ignore = value.convert(fieldType, &payloadType, &fields);
				inserter.Insert(static_cast<const PayloadValue&>(value));
			}
			// clang-tidy reports that std::get_temporary_buffer is deprecated
			// NOLINTNEXTLINE (clang-diagnostic-deprecated-declarations)
			const auto boundary =
				std::stable_partition(begin, end, force_sort_helpers::ForcedPartitionerComposite<desc, ValueGetter>{valueGetter, sortMap});
			const It from = desc ? boundary : begin;
			const It to = desc ? end : boundary;
			std::sort(from, to,
					  force_sort_helpers::ForcedComparatorComposite<desc, multiColumnSort, ValueGetter>{valueGetter, compare, sortMap});
			return boundary;
		}
	} else {
		force_sort_helpers::ForcedSortMap sortMap{forcedSortOrder[0], 0, forcedSortOrder.size()};
		force_sort_helpers::ForcedMapInserter inserter{sortMap};
		for (size_t i = 1, s = forcedSortOrder.size(); i < s; ++i) {
			assertrx_dbg(!forcedSortOrder[i].IsNullValue());
			inserter.Insert(forcedSortOrder[i]);
		}
		const auto tagsPath = metadata.GetTagsPath(fieldName);
		// clang-tidy reports that std::get_temporary_buffer is deprecated
		// NOLINTNEXTLINE (clang-diagnostic-deprecated-declarations)
		const auto boundary = std::stable_partition(
			begin, end, force_sort_helpers::ForcedPartitionerNotIndexed<desc, ValueGetter>{tagsPath, valueGetter, sortMap});
		const It from = desc ? boundary : begin;
		const It to = desc ? end : boundary;
		std::sort(
			from, to,
			force_sort_helpers::ForcedComparatorNotIndexed<desc, multiColumnSort, ValueGetter>{tagsPath, valueGetter, compare, sortMap});
		return boundary;
	}
}

class [[nodiscard]] GeneralComparator {
public:
	explicit GeneralComparator(const ItemComparator& compare) noexcept : compare_{compare} {}

	bool operator()(const ItemRef& lhs, const ItemRef& rhs) { return compare_(lhs, rhs); }
	bool operator()(const ItemRefRanked& lhs, const ItemRefRanked& rhs) { return compare_(lhs.NotRanked(), rhs.NotRanked()); }

private:
	const ItemComparator& compare_;
};

template <typename It>
void NsSelecter::applyGeneralSort(It itFirst, It itLast, It itEnd, const ItemComparator& comparator) {
	std::partial_sort(itFirst, itLast, itEnd, GeneralComparator{comparator});
}

void NsSelecter::setLimitAndOffset(ItemRefVector& queryResult, size_t offset, size_t limit) {
	const unsigned totalRows = queryResult.Size();
	if (offset > 0) {
		auto end = offset < totalRows ? queryResult.begin() + offset : queryResult.end();
		queryResult.Erase(queryResult.begin(), end);
	}
	if (queryResult.Size() > limit) {
		queryResult.Erase(queryResult.begin() + limit, queryResult.end());
	}
}

void NsSelecter::processLeftJoins(LocalQueryResults& qr, SelectCtx& sctx, size_t startPos, const RdxContext& rdxCtx) {
	if (!checkIfThereAreLeftJoins(sctx)) {
		return;
	}
	for (size_t i = startPos; i < qr.Count(); ++i) {
		const auto it = qr[i];
		IdType rowid = it.GetItemRef().Id();
		ConstPayload pl(ns_->payloadType(), ns_->items_[rowid]);
		for (auto& joinItemsProcessor : sctx.joinItemsProcessors) {
			if (isLeftJoin(joinItemsProcessor, sctx)) {
				std::ignore = joinItemsProcessor.Process(rowid, pl, sctx.floatVectorsHolder, true);
			}
		}
		if (!sctx.inTransaction && (i % kCancelCheckFrequency == 0)) {
			ThrowOnCancel(rdxCtx);
		}
	}
}

bool NsSelecter::checkIfThereAreLeftJoins(SelectCtx& sctx) const {
	if (sctx.joinItemsProcessors.empty()) {
		return false;
	}
	return std::any_of(sctx.joinItemsProcessors.begin(), sctx.joinItemsProcessors.end(),
					   [&sctx](const auto& selector) { return isLeftJoin(selector, sctx); });
}

template <typename It, typename SelectCtxT>
void NsSelecter::sortResults(LoopCtx<SelectCtxT>& ctx, It begin, It end, const SortingOptions& sortingOptions,
							 const joins::NamespaceResults* jr) {
	SelectCtx& sctx = ctx.sctx;
	ctx.explain.StartSort();
#ifdef RX_WITH_STDLIB_DEBUG
	for (const auto& eR : sctx.sortingContext.exprResults) {
		assertrx_dbg(eR.size() == unsigned(end - begin));
	}
#endif	// RX_WITH_STDLIB_DEBUG

	ItemComparator comparator{ItemComparator::Context{.metadata = ns_->metadataView(), .items = ns_->items_}, sctx, jr};
	if (sortingOptions.forcedMode) {
		comparator.BindForForcedSort();
		assertrx_throw(!sctx.query.GetSortingEntries().empty());
		if (sctx.query.GetSortingEntries()[0].desc) {
			if (sctx.sortingContext.entries.size() > 1) {
				end = applyForcedSort<true, true>(begin, end, comparator, sctx, jr);
			} else {
				end = applyForcedSort<true, false>(begin, end, comparator, sctx, jr);
			}
		} else {
			if (sctx.sortingContext.entries.size() > 1) {
				begin = applyForcedSort<false, true>(begin, end, comparator, sctx, jr);
			} else {
				begin = applyForcedSort<false, false>(begin, end, comparator, sctx, jr);
			}
		}
	}
	if (sortingOptions.multiColumn || sortingOptions.usingGeneralAlgorithm) {
		comparator.BindForGeneralSort();
		size_t endPos = end - begin;
		if (sortingOptions.usingGeneralAlgorithm) {
			endPos = std::min(static_cast<size_t>(ctx.qPreproc.Count()) + ctx.qPreproc.Start(), endPos);
		}
		auto last = begin + endPos;
		applyGeneralSort(begin, last, end, comparator);
	}
	ctx.explain.StopSort();
}

/// Tracks the value of the first sort key during multi-column sort by btree index.
/// Rows come from the index already ordered by this key, and only the rows with equal key require additional sorting. So:
///  - rows collected inside of OFFSET are dropped, when the key changes;
///  - after LIMIT is reached, rows are collected until the key changes.
/// For any other kind of sort the tracker is finished from the start.
class [[nodiscard]] NsSelecter::FirstSortKeyTracker {
public:
	FirstSortKeyTracker(NsSelecter& selecter, const SelectCtx& sctx, const SortingOptions& sortingOptions, unsigned count, int shardId)
		: selecter_{selecter},
		  sctx_{sctx},
		  shardId_{shardId},
		  scalarField_{sortingOptions.multiColumnByBtreeIndex ? selecter.getSortIndexScalarField(sctx.sortingContext)
															  : IndexValueType::NotSet},
		  finished_{!sortingOptions.multiColumnByBtreeIndex || count == 0} {}

	/// @returns true if there is no need to collect rows out of the OFFSET/LIMIT range
	bool IsFinished() const noexcept { return finished_; }
	/// @returns count of the collected rows, which belong to OFFSET and have the current key
	size_t OffsetRowsCount() const noexcept { return offsetRowsCount_; }
	void CountOffsetRow() noexcept { ++offsetRowsCount_; }

	/// Compare key of the row with the current one and handle its change
	/// @param start - rows left to skip
	/// @param count - rows left to select
	RX_ALWAYS_INLINE void Check(IdType properRowId, unsigned start, unsigned count, LocalQueryResults& result) {
		if (finished_ || (!start && count)) {
			return;
		}
		check(properRowId, start, result);
	}

	/// Make key of the row the current one
	void StoreKey(IdType properRowId, RankT rank) {
		selecter_.getSortIndexValue(sctx_.sortingContext, properRowId, key_, rank, joins::LeftNsJoinedResults(sctx_.joinItemsProcessors),
									sctx_.joinItemsProcessors, shardId_);
	}

private:
	void check(IdType properRowId, unsigned start, LocalQueryResults& result) {
		if (!collateOpts_) {
			collateOpts_ = &selecter_.getSortIndexCollateOpts(sctx_.sortingContext, sctx_.joinItemsProcessors);
		}
		if (scalarField_ != IndexValueType::NotSet && !key_.empty()) {
			// Fast path without VariantArray
			const auto& ns = *selecter_.ns_;
			Variant value = ConstPayload(ns.payloadType(), ns.items_[properRowId]).Field(scalarField_).Get();
			if (value.Compare<NotComparable::Return, kDefaultNullsHandling>(key_.front(), *collateOpts_) != ComparationResult::Eq) {
				onKeyChanged(VariantArray{std::move(value)}, start, result);
			}
			return;
		}
		VariantArray key;
		// First sort key belongs to the main namespace here, so neither rank, nor joined items are required
		selecter_.getSortIndexValue(sctx_.sortingContext, properRowId, key, RankT{}, nullptr, sctx_.joinItemsProcessors, shardId_);
		if (key_.empty() && result.Items().Empty()) {
			key_ = std::move(key);
		} else if (key.CompareNoExcept<kDefaultNullsHandling>(key_, *collateOpts_) != ComparationResult::Eq) {
			onKeyChanged(std::move(key), start, result);
		}
	}

	void onKeyChanged(VariantArray&& key, unsigned start, LocalQueryResults& result) {
		if (start) {
			result.Items().Clear<false>();
			if (!sctx_.joinItemsProcessors.empty()) {
				// MERGE applies OFFSET to the combined result, and per-item JOIN queries use OFFSET 0.
				// Only a non-MERGE root query can reach this point, so we can clear all joined rows.
				assertrx_dbg(sctx_.nsid == 0 && !sctx_.isMergeQuery);
				result.Joined().ClearItems();
			}
			offsetRowsCount_ = 0;
			key_ = std::move(key);
		} else {
			// LIMIT is already reached
			finished_ = true;
		}
	}

	NsSelecter& selecter_;
	const SelectCtx& sctx_;
	const int shardId_;
	const int scalarField_;
	const CollateOpts* collateOpts_ = nullptr;
	VariantArray key_;
	size_t offsetRowsCount_ = 0;
	bool finished_;
};

template <bool reverse, bool aggregationsOnly, typename ResultsT, typename SelectCtxT>
void NsSelecter::selectLoop(LoopCtx<SelectCtxT>& ctx, ResultsT& result, const RdxContext& rdxCtx) {
	static constexpr bool kPreprocessingBeforeFT = !std::is_same_v<ResultsT, LocalQueryResults>;
	const auto selectLoopWard = rdxCtx.BeforeSelectLoop();

	SelectCtxT& sctx = ctx.sctx;
	ResultHandler<ResultsT, SelectCtxT> resultHandler{result};

	SelectIteratorContainer& qres = ctx.qres;
	// Is not using during ft preprocessing
	size_t initCount = 0;
	if constexpr (!kPreprocessingBeforeFT) {
		initCount = resultHandler.GetSize(sctx);
	}
	if (!sctx.isForceAll) {
		ctx.start = ctx.qPreproc.Start();
		ctx.count = ctx.qPreproc.Count();
	}

	// reserve query results, if we have only 1 condition with 1 idset
	if (qres.Size() == 1 && qres.IsSelectIterator(0) && qres.Get<SelectIterator>(0).size() == 1) {
		const auto estimate = qres.Get<SelectIterator>(0).GetPlanningEstimate();
		if (estimate.IsExact() && estimate.value < size_t(QueryEntry::kDefaultLimit)) {
			const auto newCount = std::min(estimate.value, size_t(ctx.count));
			resultHandler.Reserve(sctx, initCount + newCount, IsRanked(ranks_));
		}
	}

	const bool calcTotal = ctx.calcTotal;
	bool finish = (ctx.count == 0) && !sctx.reqMatchedOnceFlag && !calcTotal && !sctx.matchedAtLeastOnce;

	const SortingOptions sortingOptions(sctx.sortingContext);
	const Index* const firstSortIndex = sctx.sortingContext.sortIndexIfOrdered();
	FirstSortKeyTracker firstSortKeyTracker{*this, sctx, sortingOptions, ctx.count, rdxCtx.ShardId()};

	const auto distinctNodeIndexes = qres.CollectDistinctConditions();

	assertrx_throw(!qres.Empty());
	assertrx_throw(qres.IsSelectIterator(0));
	SelectIterator& firstIterator = qres.begin()->Value<SelectIterator>();
	auto* streamingKnnIterator = firstIterator.TryGetKnnStreamingIterator();
	IdType rowId = firstIterator.Val();
	const auto& nsItems = ns_->items_;
	const auto nsItemsSize = ns_->items_.size();
	const bool shouldCollectJoinedItems =
		!sctx.joinItemsProcessors.empty() && joins::SelectStrategy<SelectCtxT>{sctx}.ShouldCollectJoinedItems();
	const bool checkFirstSortKeyBeforeJoins = std::ranges::any_of(
		sctx.joinItemsProcessors,
		[](const joins::ItemsProcessor& itemsProcessor) noexcept { return itemsProcessor.Type() != JoinType::LeftJoin; });
	const std::span<const IdType> sortOrders =
		firstSortIndex ? std::span<const IdType>{firstSortIndex->SortOrders()} : std::span<const IdType>{};
	while (firstIterator.Next(rowId) && !finish) {
		if ((rowId.ToNumber() % kCancelCheckFrequency == 0) && !sctx.inTransaction) {
			ThrowOnCancel(rdxCtx);
		}
		rowId = firstIterator.Val();
		IdType properRowId = rowId;

		if (firstSortIndex) {
			if (sortOrders.size() <= static_cast<size_t>(rowId.ToNumber())) [[unlikely]] {
				throwIncorrectRowIdInSortOrders(rowId.ToNumber(), *firstSortIndex, firstIterator);
			}
			properRowId = sortOrders[rowId.ToNumber()];
		}

		if (static_cast<size_t>(properRowId.ToNumber()) > nsItemsSize) [[unlikely]] {
			throwUnexpectedItemID(rowId, properRowId);
		}
		const PayloadValue& pv = nsItems[properRowId];
		if (pv.IsFree()) {
			continue;
		}
		if constexpr (!kPreprocessingBeforeFT) {
			if (checkFirstSortKeyBeforeJoins) {
				firstSortKeyTracker.Check(properRowId, ctx.start, ctx.count, result);
			}
		}
		const bool withJoinedItems = shouldCollectJoinedItems && ((!ctx.start && ctx.count) || !firstSortKeyTracker.IsFinished());
		if (qres.Process<reverse>(pv, &finish, &rowId, properRowId, withJoinedItems, distinctNodeIndexes)) {
			if (streamingKnnIterator) {
				streamingKnnIterator->NotifyFilterMatch();
			}

			sctx.matchedAtLeastOnce = true;
			if constexpr (!kPreprocessingBeforeFT) {
				if (calcTotal && !ctx.count && !ctx.start && firstSortKeyTracker.IsFinished()) {
					++result.totalCount;
					continue;
				}
				if (!checkFirstSortKeyBeforeJoins) {
					firstSortKeyTracker.Check(properRowId, ctx.start, ctx.count, result);
				}
				const RankT rank = streamingKnnIterator ? streamingKnnIterator->CurrentRank()
														: (ranks_ ? ranks_->GetRank(firstIterator.PosUnsorted()) : RankT{});
				if ((ctx.start || !ctx.count) && !firstSortKeyTracker.IsFinished()) {
					const size_t lastResSize = result.Count();
					addSelectResult<aggregationsOnly, ResultsT>(sctx, resultHandler, rank, rowId, properRowId, ctx.aggregators,
																ctx.calcAggsImmediately, ctx.preselectForFt);
					if (lastResSize < result.Count()) {
						if (ctx.start) {
							firstSortKeyTracker.CountOffsetRow();
						}
					}
				}
				if (ctx.start) {
					--ctx.start;
				} else if (ctx.count) {
					addSelectResult<aggregationsOnly, ResultsT>(sctx, resultHandler, rank, rowId, properRowId, ctx.aggregators,
																ctx.calcAggsImmediately, ctx.preselectForFt);
					--ctx.count;
					if (!ctx.count && !firstSortKeyTracker.IsFinished()) {
						firstSortKeyTracker.StoreKey(properRowId, rank);
					}
				}
				if (!ctx.count && !calcTotal && firstSortKeyTracker.IsFinished()) {
					break;
				}
				result.totalCount += int(calcTotal);
			} else {
				assertrx_dbg(result.rowId2VdocId);
				assertrx_dbg(result.rowIds.size() == result.rowId2VdocId->size());
				// Rows, which have never been placed into the fulltext index (e.g. due to indexing_condition), are out of the map
				// range and have no document to match
				if (const auto rowNum = size_t(properRowId.ToNumber()); rowNum < result.rowId2VdocId->size()) {
					if (const auto vdocId = (*result.rowId2VdocId)[rowNum]; vdocId != kEmptyVDocId) {
						result.docsExcluded.reset(vdocId);
					}
					result.rowIds[rowNum] = true;
				}
			}
		}
	}

	if constexpr (!kPreprocessingBeforeFT) {
		bool toPreSelectValues = sortPreSelectBuildValues(ctx, initCount, sortingOptions);
		if (!toPreSelectValues) {
			if (sctx.isForceAll) {
				assertrx_throw(!ctx.qPreproc.Start() || !initCount);
				if (ctx.qPreproc.Start() <= result.Count()) {
					ctx.start = 0;
				} else {
					ctx.start = ctx.qPreproc.Start() - result.Count();
				}
			}
			if (sortingOptions.postLoopSortingRequired()) {
				const size_t offset = sctx.isForceAll ? ctx.qPreproc.Start() : firstSortKeyTracker.OffsetRowsCount();
				if (result.Count() > offset) {
					const auto* joinedNs = joins::LeftNsJoinedResults(sctx.joinItemsProcessors);
					if (result.haveRank) {
						sortResults(ctx, result.Items().begin().Ranked() + initCount, result.Items().end().Ranked(), sortingOptions,
									joinedNs);
					} else {
						sortResults(ctx, result.Items().begin().NotRanked() + initCount, result.Items().end().NotRanked(), sortingOptions,
									joinedNs);
					}
				}
				setLimitAndOffset(result.Items(), offset, ctx.qPreproc.Count() + initCount);
			} else if (sctx.isForceAll) {
				setLimitAndOffset(result.Items(), ctx.qPreproc.Start(), ctx.qPreproc.Count() + initCount);
			}
			if (sctx.isForceAll) {
				const size_t countChange = result.Count() - initCount;
				assertrx_throw(countChange <= ctx.qPreproc.Count());
				ctx.count = ctx.qPreproc.Count() - countChange;
			}
		}
	}
}

template <typename SelectCtxT>
bool NsSelecter::sortPreSelectBuildValues(LoopCtx<SelectCtxT>& ctx, size_t initSize, const SortingOptions& sortingOptions) {
	if constexpr (IsJoinPreSelectCtx<SelectCtxT>) {
		JoinPreSelectCtx& sctx = ctx.sctx;
		if (auto values = std::get_if<joins::PreSelect::Values>(&sctx.preSelect.Result().payload); values) {
			if (sctx.isForceAll) {
				assertrx_throw(!ctx.qPreproc.Start() || !initSize);
				if (ctx.qPreproc.Start() <= values->Size()) {
					ctx.start = 0;
				} else {
					ctx.start = ctx.qPreproc.Start() - values->Size();
				}
			}
			if (values->IsRanked()) {
				sortResults(ctx, values->begin().Ranked() + initSize, values->end().Ranked(), sortingOptions,
							joins::LeftNsJoinedResults(sctx.joinItemsProcessors));
			} else {
				sortResults(ctx, values->begin().NotRanked() + initSize, values->end().NotRanked(), sortingOptions,
							joins::LeftNsJoinedResults(sctx.joinItemsProcessors));
			}

			const size_t countChange = values->Size() - initSize;
			assertrx_throw(countChange <= ctx.qPreproc.Count());
			ctx.count = ctx.qPreproc.Count() - countChange;

			return true;
		}
		return false;
	} else if constexpr (IsJoinSelectCtx<SelectCtxT> || IsMainSelectCtx<SelectCtxT>) {
		return false;
	} else {
		static_assert(always_false<SelectCtxT>::value, "Unsupported Context type");
	}
}

void NsSelecter::getSortIndexValue(const SortingContext& sortCtx, IdType rowId, VariantArray& value, RankT rank,
								   const joins::NamespaceResults* joinResults, std::span<const joins::ItemsProcessor> js, int shardId) {
	std::visit(
		overloaded{[&](const SortingContext::ExpressionEntry& e) {
					   assertrx_throw(e.expression < sortCtx.expressions.size());
					   ConstPayload pv(ns_->payloadType(), ns_->items_[rowId]);
					   value = VariantArray{Variant{
						   sortCtx.expressions[e.expression].Calculate(rowId, pv, joinResults, js, rank, ns_->tagsMatcher(), shardId)}};
				   },
				   [&](const SortingContext::JoinedFieldEntry& e) {
					   assertrx_throw(joinResults);
					   value = SortExpression::GetJoinedFieldValues(rowId, *joinResults, js, e.nsIdx, e.field, e.index);
				   },
				   [&](const SortingContext::FieldEntry& e) {
					   if (e.rawData.ptr) {
						   value = VariantArray{e.rawData.type.EvaluateOneOf(
							   [&e, rowId](KeyValueType::Bool) noexcept {
								   return Variant(*(static_cast<const bool*>(e.rawData.ptr) + rowId.ToNumber()));
							   },
							   [&e, rowId](KeyValueType::Int) noexcept {
								   return Variant(*(static_cast<const int*>(e.rawData.ptr) + rowId.ToNumber()));
							   },
							   [&e, rowId](KeyValueType::Int64) noexcept {
								   return Variant(*(static_cast<const int64_t*>(e.rawData.ptr) + rowId.ToNumber()));
							   },
							   [&e, rowId](KeyValueType::Double) noexcept {
								   return Variant(*(static_cast<const double*>(e.rawData.ptr) + rowId.ToNumber()));
							   },
							   [&e, rowId](KeyValueType::String) noexcept {
								   return Variant(p_string(static_cast<const std::string_view*>(e.rawData.ptr) + rowId.ToNumber()),
												  Variant::noHold);
							   },
							   [&e, rowId](KeyValueType::Uuid) noexcept {
								   return Variant(*(static_cast<const Uuid*>(e.rawData.ptr) + rowId.ToNumber()));
							   },
							   [](KeyValueType::Float) -> Variant {
								   // Indexed fields can not contain float
								   throw_as_assert;
							   },
							   [](concepts::OneOf<KeyValueType::Tuple, KeyValueType::Undefined, KeyValueType::Composite, KeyValueType::Null,
												  KeyValueType::FloatVector> auto) -> Variant { throw_as_assert; })};
						   return;
					   }
					   // No column data available
					   ConstPayload pv(ns_->payloadType(), ns_->items_[rowId]);
					   if ((e.data.index == IndexValueType::SetByJsonPath) || ns_->indexes()[e.data.index]->Opts().IsSparse()) {
						   pv.GetByJsonPath(e.data.expression, ns_->tagsMatcher(), value, KeyValueType::Undefined{});
						   return;
					   }
					   auto& idx = *ns_->indexes()[e.data.index];
					   if (!IsComposite(idx.Type())) {
						   pv.Get(e.data.index, value);
					   } else {
						   value.Clear();
						   const auto& fields = idx.Fields();
						   VariantArray tmp;
						   for (const auto field : fields) {
							   const auto* fieldIdx = field.TryIndex();
							   if (!fieldIdx) [[unlikely]] {
								   throw Error(errQueryExec, "Unexpected non-indexed field in the composite index");
							   }
							   pv.Get(*fieldIdx, tmp);
							   if (tmp.IsArrayValue()) [[unlikely]] {
								   throw Error(errQueryExec, "Unexpected array field in the composite index");
							   }
							   value.insert(value.end(), std::make_move_iterator(tmp.begin()), std::make_move_iterator(tmp.end()));
						   }
					   }
				   }},
		sortCtx.getFirstColumnEntry().AsVariant());
	if (value.empty()) {
		// Treat empty values (missing fields) as 'null' in this context
		value.emplace_back();
	}
}

int NsSelecter::getSortIndexScalarField(const SortingContext& sortCtx) const {
	const auto* entry = std::get_if<SortingContext::FieldEntry>(&sortCtx.getFirstColumnEntry().AsVariant());
	if (!entry || entry->data.index < 0) {
		return IndexValueType::NotSet;
	}
	const Index& index = *ns_->indexes()[entry->data.index];
	if (index.Opts().IsSparse() || IsComposite(index.Type()) || ns_->payloadType().Field(entry->data.index).IsArray()) {
		return IndexValueType::NotSet;
	}
	return entry->data.index;
}

const CollateOpts& NsSelecter::getSortIndexCollateOpts(const SortingContext& sortCtx,
													   std::span<const joins::ItemsProcessor> joinItemsProcessors) {
	const static CollateOpts kDefaultCollateOpts;
	return std::visit(
		overloaded{
			[&](const SortingContext::ExpressionEntry&) { return std::cref(kDefaultCollateOpts); },
			[&](const SortingContext::JoinedFieldEntry& e) {
				if (e.index == IndexValueType::SetByJsonPath) {
					return std::cref(kDefaultCollateOpts);
				}
				const auto& js = joinItemsProcessors[e.nsIdx];
				return std::visit(overloaded{[&](const joins::PreSelect::Values&) noexcept { return std::cref(kDefaultCollateOpts); },
											 [&js, &e]<concepts::OneOf<IdSetPlain, SelectIteratorContainer> T>(const T&) noexcept {
												 const auto metadata = js.RightNsMetadata();
												 return std::cref(metadata.GetIndexCollateOpts(e.index));
											 }},
								  js.PreSelectResults().payload);
			},
			[&](const SortingContext::FieldEntry& e) {
				return (e.data.index == IndexValueType::SetByJsonPath) ? std::cref(kDefaultCollateOpts)
																	   : std::cref(ns_->indexes()[e.data.index]->Opts().collateOpts_);
			}},
		sortCtx.getFirstColumnEntry().AsVariant());
}

template <bool aggregationsOnly, typename ResultType, typename SelectCtxT>
void NsSelecter::addSelectResult(SelectCtxT& ctx, ResultHandler<ResultType, SelectCtxT>& resultHandler, RankT rank, IdType rowId,
								 IdType properRowId, h_vector<Aggregator, 4>& aggregators, bool needCalcAggs, bool preselectForFt) {
	if (preselectForFt) {
		return;
	}

	if (needCalcAggs) {
		for (auto& aggregator : aggregators) {
			aggregator.Aggregate(ns_->items_[properRowId]);
		}
	}
	if constexpr (aggregationsOnly) {
		return;
	}

	const PayloadValue& pv{ns_->items_[properRowId]};
	resultHandler.AddItem(ctx, rank, rowId, properRowId, pv, ns_->tagsMatcher(), ns_->payloadType(), ns_->name_);
}

void NsSelecter::checkStrictModeAgg(StrictMode strictMode, std::string_view name, const NamespaceName& nsName,
									const TagsMatcher& tagsMatcher) const {
	if (ns_->tryGetIndexByName(name)) {
		return;
	}

	if (strictMode == StrictModeIndexes) [[unlikely]] {
		throw Error(errStrictMode,
					"Current query strict mode allows aggregate index fields only. There are no indexes with name '{}' in namespace '{}'",
					name, nsName);
	}
	if (strictMode == StrictModeNames) {
		if (tagsMatcher.path2tag(name).empty()) [[unlikely]] {
			throw Error(
				errStrictMode,
				"Current query strict mode allows aggregate existing fields only. There are no fields with name '{}' in namespace '{}'",
				name, nsName);
		}
	}
}

RX_NO_INLINE void NsSelecter::throwUnexpectedItemID(IdType rowId, IdType properRowId) {
	throw Error(errAssert, "Unexpected rowID ({}:{}). Items size: {}", rowId, properRowId, ns_->items_.size());
}

h_vector<Aggregator, 4> NsSelecter::getAggregators(const std::vector<AggregateEntry>& aggEntries, StrictMode strictMode) const {
	static constexpr int NotFilled = -2;
	h_vector<Aggregator, 4> ret;
	h_vector<size_t, 4> distinctIndexes;

	for (const auto& ag : aggEntries) {
		if (ag.Type() == AggCount || ag.Type() == AggCountCached) {
			continue;
		}
		bool compositeIndexFields = false;

		FieldsSet fields;
		h_vector<Aggregator::SortingEntry, 1> sortingEntries;
		sortingEntries.reserve(ag.Sorting().size());
		for (const auto& s : ag.Sorting()) {
			sortingEntries.emplace_back((iequals("count"sv, s.expression) ? Aggregator::SortingEntry::Count : NotFilled), s.desc);
		}
		for (size_t i = 0; i < ag.Fields().size(); ++i) {
			size_t fieldsCount = fields.Size();
			checkStrictModeAgg(strictMode == StrictModeNotSet ? ns_->config_.strictMode : strictMode, ag.Fields()[i], ns_->name_,
							   ns_->tagsMatcher());

			for (size_t j = 0; j < sortingEntries.size(); ++j) {
				if (iequals(ag.Fields()[i], ag.Sorting()[j].expression)) {
					sortingEntries[j].field = i;
				}
			}
			if (const auto idx = ns_->tryGetIndexByNameOrJsonPath(ag.Fields()[i])) {
				auto& idxRef = *ns_->indexes()[*idx];
				if (idxRef.IsFloatVector()) [[unlikely]] {
					throw Error(errQueryExec, "Aggregation by float vector index is not allowed: {}", ag.Fields()[i]);
				}
				if (ag.Type() == AggFacet && ag.Fields().size() > 1 && idxRef.Opts().IsArray()) [[unlikely]] {
					throw Error(errQueryExec, "Multifield facet cannot contain an array field");
				}
				if (idxRef.Opts().IsSparse()) {
					auto& idxFields = idxRef.Fields();
					assertrx_throw(idxFields.Paths().size() == 1);
					fields.PushBack(idxFields.Paths().front());
				} else if (IsComposite(idxRef.Type())) {
					if (ag.Type() == AggDistinct) [[likely]] {
						if (ag.Fields().size() > 1) [[unlikely]] {
							throw Error(errQueryExec, "DISTINCT multi field not support composite index");
						}
						fields = idxRef.Fields();
						compositeIndexFields = true;
					} else {
						throw Error(errQueryExec, "Only DISTINCT aggregations are allowed over composite fields");
					}
				} else {
					fields.PushBack(*idx);
				}
			} else {
				fields.PushBack(ns_->tagsMatcher().path2tag(ag.Fields()[i]));
			}
			if (fieldsCount == fields.Size()) [[unlikely]] {
				throw Error(errQueryExec, "Aggregation function fields use one field twice. Field name '{}'", ag.Fields()[i]);
			}
		}
		for (size_t i = 0; i < sortingEntries.size(); ++i) {
			if (sortingEntries[i].field == NotFilled) [[unlikely]] {
				throw Error(errQueryExec, "The aggregation {} cannot provide sort by '{}'", AggTypeToStr(ag.Type()),
							ag.Sorting()[i].expression);
			}
		}
		if (ag.Type() == AggDistinct) {
			distinctIndexes.push_back(ret.size());
		}
		ret.emplace_back(ns_->payloadType(), fields, ag.Type(), ag.Fields(), sortingEntries, ag.Limit(), ag.Offset(), compositeIndexFields);
	}

	if (distinctIndexes.size() <= 1) {
		return ret;
	}
	for (const Aggregator& agg : ret) {
		if (agg.Type() == AggDistinct) {
			continue;
		}
		for (const std::string& name : agg.Names()) {
			if (std::find_if(distinctIndexes.cbegin(), distinctIndexes.cend(),
							 [&ret, &name](size_t idx) { return ret[idx].Names()[0] == name; }) == distinctIndexes.cend()) [[unlikely]] {
				throw Error(errQueryExec, "Cannot be combined several distinct and non distinct aggregator on index {}", name);
			}
		}
	}

	return ret;
}

void NsSelecter::prepareSortIndex(const NamespaceMetadataView& metadata, const NamespaceName& nsName, std::string& column, int& index,
								  StrictMode strictMode, IsRanked isRanked) {
	SortExpression::PrepareSortIndex(column, index, metadata, isRanked);
	if (index == IndexValueType::SetByJsonPath) {
		validateField(strictMode, column, nsName, metadata.GetTagsMatcher());
	}
}

void NsSelecter::prepareSortJoinedIndex(size_t nsIdx, std::string_view column, int& index,
										std::span<const joins::ItemsProcessor> joinItemsProcessors, StrictMode strictMode) {
	assertrx_throw(!column.empty());
	index = IndexValueType::SetByJsonPath;
	assertrx_throw(nsIdx < joinItemsProcessors.size());
	const auto metadata = joinItemsProcessors[nsIdx].ResultMetadata();
	if (!metadata.payloadType.FieldByName(column, index) || index == IndexValueType::SetByJsonPath) {
		validateField(strictMode, column, metadata.nsName, metadata.tagsMatcher);
	}
}

void NsSelecter::validateField(StrictMode strictMode, std::string_view name, const NamespaceName& nsName, const TagsMatcher& tagsMatcher) {
	if (strictMode == StrictModeIndexes) [[unlikely]] {
		throw Error(errStrictMode,
					"Current query strict mode allows sort by index fields only. There are no indexes with name '{}' in namespace '{}'",
					name, nsName);
	}
	if (strictMode == StrictModeNames && tagsMatcher.path2tag(name).empty()) [[unlikely]] {
		throw Error(errStrictMode,
					"Current query strict mode allows sort by existing fields only. There are no fields with name '{}' in namespace '{}'",
					name, nsName);
	}
}

static void removeQuotesFromExpression(std::string& expression) {
	expression.erase(std::remove(expression.begin(), expression.end(), '"'), expression.end());
}

static void rejectDuplicateSortExpression(const SortExpression& expr, std::string_view written, std::span<const SortExpression> parsed) {
	for (const SortExpression& prev : parsed) {
		if (prev == expr) {
			throw Error(errQueryExec, "You cannot sort by the same expression twice: {}", written);
		}
	}
}

void NsSelecter::prepareSortingContext(SortingEntries& sortBy, SelectCtx& ctx, QueryRankType queryRankType, int rankedIndexNo,
									   bool availableSelectBySortIndex, bool installSort) const {
	using namespace SortExprFuncs;
	const auto strictMode = queryStrictMode(ctx, ns_->config_.strictMode);
	if (installSort) {
		ctx.sortingContext.entries.clear();
		ctx.sortingContext.expressions.clear();
	}
	ctx.parsedSortExpressions.clear();
	ctx.parsedSortExpressions.reserve(sortBy.size());
	for (size_t i = 0; i < sortBy.size(); ++i) {
		SortingEntry& sortingEntry(sortBy[i]);
		assertrx_throw(!sortingEntry.expression.empty());
		SortExpression expr{SortExpression::Parse(sortingEntry.expression, ctx.joinItemsProcessors)};
		if (expr.ByMergedQueryId()) {
			// The value is constant for every row of this query, so sorting by it does not change the order.
			// Forced values are only defined for a field. This expression never becomes a sort entry, so reject them here.
			if (i == 0 && !ctx.query.ForcedSortOrder().empty()) {
				throw Error(errLogic, "Force sort could not be performed by expression");
			}
			expr.Get<MergedQueryId>(0).SetId(ctx.mergedQueryId);
			rejectDuplicateSortExpression(expr, sortingEntry.expression, ctx.parsedSortExpressions);
			ctx.parsedSortExpressions.emplace_back(std::move(expr));
			continue;
		}
		if (expr.ByField()) {
			SortingContext::FieldEntry entry{.data = sortingEntry};
			removeQuotesFromExpression(sortingEntry.expression);
			sortingEntry.index = ns_->tryGetIndexByNameOrJsonPath(sortingEntry.expression).value_or(IndexValueType::SetByJsonPath);
			if (sortingEntry.index != IndexValueType::SetByJsonPath) {
				reindexer::Index* sortIndex = ns_->indexes()[sortingEntry.index].get();
				if (sortIndex->IsFloatVector()) [[unlikely]] {
					throw Error(errQueryExec, "Ordering by float vector index is not allowed: '{}'", sortingEntry.expression);
				}
				entry.index = sortIndex;
				entry.rawData = SortingContext::RawDataParams(sortIndex->ColumnData(), ns_->payloadType(), sortingEntry.index);
				const auto& idxOpts = sortIndex->Opts();
				entry.opts = &idxOpts.collateOpts_;

				if (installSort && ctx.sortingContext.entries.empty()) {
					const bool isOrdered = sortIndex->IsOrdered();
					if (isOrdered && !idxOpts.IsArray() && !ctx.sortingContext.enableSortOrders && availableSelectBySortIndex) {
						ctx.sortingContext.uncommitedIndex = sortingEntry.index;
						ctx.isForceAll = ctx.sortingContext.forcedMode;
					} else if (!isOrdered || idxOpts.IsArray() || queryRankType != QueryRankType::No ||
							   !ctx.sortingContext.enableSortOrders || !availableSelectBySortIndex) {  // empty
						ctx.isForceAll = true;
						entry.index = nullptr;
					}
				}
			} else {
				validateField(strictMode, sortingEntry.expression, ns_->name_, ns_->tagsMatcher());
				if (installSort) {
					ctx.isForceAll = true;
				}
			}
			expr.Get<SortExprFuncs::Index>(0).index = sortingEntry.index;
			rejectDuplicateSortExpression(expr, sortingEntry.expression, ctx.parsedSortExpressions);
			ctx.parsedSortExpressions.emplace_back(expr);
			if (installSort) {
				ctx.sortingContext.entries.emplace_back(std::move(entry));
			}
		} else if (expr.ByJoinedField()) {
			auto& je{expr.GetJoinedIndex()};
			const auto& js = ctx.joinItemsProcessors[je.nsIdx];
			assertrx_throw(!std::holds_alternative<joins::PreSelect::Values>(js.PreSelectResults().payload));
			int jeIndex = IndexValueType::NotSet;
			prepareSortIndex(js.RightNsMetadata(), js.ResultMetadata().nsName, je.column, jeIndex, strictMode, IsRanked_False);
			je.index = jeIndex;
			rejectDuplicateSortExpression(expr, sortingEntry.expression, ctx.parsedSortExpressions);
			ctx.parsedSortExpressions.emplace_back(expr);

			if (installSort) {
				ctx.sortingContext.entries.emplace_back(
					SortingContext::JoinedFieldEntry(sortingEntry, je.nsIdx, std::move(je.column), jeIndex));
				ctx.isForceAll = true;
			}
		} else {
			struct {
				StrictMode strictMode;
				std::span<const joins::ItemsProcessor> joinItemsProcessors;
			} lCtx{strictMode, ctx.joinItemsProcessors};
			expr.VisitForEach(
				Skip<SortExpressionOperation, SortExpressionBracket, SortExprFuncs::Value, SortExprFuncs::SortHash>{},
				[this, &lCtx](SortExprFuncs::Index& exprIndex) {
					prepareSortIndex(ns_->metadataView(), ns_->name_, exprIndex.column, exprIndex.index, lCtx.strictMode, IsRanked_False);
				},
				[&lCtx](JoinedIndex& exprIndex) {
					prepareSortJoinedIndex(exprIndex.nsIdx, exprIndex.column, exprIndex.index, lCtx.joinItemsProcessors, lCtx.strictMode);
				},
				[queryRankType](Rank&) {
					if (queryRankType == QueryRankType::No || queryRankType == QueryRankType::Hybrid) {
						throw Error(errQueryExec, "Sorting by rank() is only available for query with single fulltext or knn condition");
					}
				},
				[mergedQueryId = ctx.mergedQueryId](MergedQueryId& id) { id.SetId(mergedQueryId); },
				[&](RankNamed& r) {
					prepareSortIndex(ns_->metadataView(), ns_->name_, r.IndexName(), r.IndexNoRef(), lCtx.strictMode, IsRanked_True);
					if (r.IndexNo() != rankedIndexNo && queryRankType != QueryRankType::Hybrid) {
						throw Error(errQueryExec, "Rank by not used in query fulltext of vector index '{}'", r.IndexName());
					}
				},
				[queryRankType](const Rrf&) {
					if (queryRankType != QueryRankType::Hybrid) {
						throw Error(errQueryExec, "Reciprocal rank fusion (RRF) is allowed in hybrid queries only");
					}
				},
				[this, &lCtx](DistanceFromPoint& exprIndex) {
					prepareSortIndex(ns_->metadataView(), ns_->name_, exprIndex.column, exprIndex.index, lCtx.strictMode, IsRanked_False);
				},
				[&lCtx](DistanceJoinedIndexFromPoint& exprIndex) {
					prepareSortJoinedIndex(exprIndex.nsIdx, exprIndex.column, exprIndex.index, lCtx.joinItemsProcessors, lCtx.strictMode);
				},
				[this, &lCtx](DistanceBetweenIndexes& exprIndex) {
					prepareSortIndex(ns_->metadataView(), ns_->name_, exprIndex.column1, exprIndex.index1, lCtx.strictMode, IsRanked_False);
					prepareSortIndex(ns_->metadataView(), ns_->name_, exprIndex.column2, exprIndex.index2, lCtx.strictMode, IsRanked_False);
				},
				[this, &lCtx](DistanceBetweenIndexAndJoinedIndex& exprIndex) {
					prepareSortIndex(ns_->metadataView(), ns_->name_, exprIndex.column, exprIndex.index, lCtx.strictMode, IsRanked_False);
					prepareSortJoinedIndex(exprIndex.jNsIdx, exprIndex.jColumn, exprIndex.jIndex, lCtx.joinItemsProcessors,
										   lCtx.strictMode);
				},
				[&lCtx](DistanceBetweenJoinedIndexes& exprIndex) {
					prepareSortJoinedIndex(exprIndex.nsIdx1, exprIndex.column1, exprIndex.index1, lCtx.joinItemsProcessors,
										   lCtx.strictMode);
					prepareSortJoinedIndex(exprIndex.nsIdx2, exprIndex.column2, exprIndex.index2, lCtx.joinItemsProcessors,
										   lCtx.strictMode);
				},
				[&lCtx](DistanceBetweenJoinedIndexesSameNs& exprIndex) {
					prepareSortJoinedIndex(exprIndex.nsIdx, exprIndex.column1, exprIndex.index1, lCtx.joinItemsProcessors, lCtx.strictMode);
					prepareSortJoinedIndex(exprIndex.nsIdx, exprIndex.column2, exprIndex.index2, lCtx.joinItemsProcessors, lCtx.strictMode);
				});

			rejectDuplicateSortExpression(expr, sortingEntry.expression, ctx.parsedSortExpressions);
			ctx.parsedSortExpressions.emplace_back(expr);
			if (installSort) {
				ctx.sortingContext.expressions.emplace_back(std::move(expr));
				ctx.sortingContext.entries.emplace_back(
					SortingContext::ExpressionEntry{sortingEntry, ctx.sortingContext.expressions.size() - 1});
				ctx.isForceAll = true;
			}
		}
	}
	if (installSort) {
		ctx.sortingContext.exprResults.clear();
		ctx.sortingContext.exprResults.resize(ctx.sortingContext.expressions.size());
	}
}

bool NsSelecter::isSortOptimizationEffective(const QueryEntries& qentries, const SelectCtx& ctx, bool needCalcTotal,
											 const RdxContext& rdxCtx) {
	sorting_heuristics::NamespaceData nsData{.indexes = ns_->indexes(), .itemsCount = ns_->itemsCount()};
	return sorting_heuristics::IsSortOptimizationEffective(qentries, ctx, needCalcTotal, nsData, rdxCtx);
}

void NsSelecter::writeAggregationResultMergeSubQuery(LocalQueryResults& result, h_vector<Aggregator, 4>&& aggregators, SelectCtx& ctx) {
	if (result.aggregationResults.size() < aggregators.size()) {
		throw Error(errQueryExec, "Merged query({}) aggregators count ({}) does not match to the parent query aggregations ({})",
					ctx.query.GetSQL(false), aggregators.size(), result.aggregationResults.size());
	}
	for (size_t i = 0; i < aggregators.size(); i++) {
		AggregationResult r = std::move(aggregators[i]).MoveResult();
		AggregationResult& parentRes = result.aggregationResults[i];
		if (!r.IsEquals(parentRes)) {
			std::stringstream strParentRes;
			std::stringstream strR;
			throw Error(errQueryExec, "Aggregation incorrect ns {} type of parent {} type of query {} parent field {} query field {}",
						ns_->name_, AggTypeToStr(parentRes.GetType()), AggTypeToStr(r.GetType()), parentRes.DumpFields(strParentRes).str(),
						r.DumpFields(strR).str());
		}
		switch (r.GetType()) {
			case AggSum: {
				std::optional<double> newVal = r.GetValue();
				std::optional<double> curVal = parentRes.GetValue();
				if (newVal.has_value()) {
					double cur = 0.0;
					if (curVal.has_value()) {
						cur = curVal.value();
					}
					parentRes.UpdateValue(newVal.value() + cur);
				}
				break;
			}
			case AggMin: {
				std::optional<double> newVal = r.GetValue();
				std::optional<double> curVal = parentRes.GetValue();
				if (newVal.has_value()) {
					if (!curVal.has_value() || newVal.value() < curVal.value()) {
						parentRes.UpdateValue(newVal.value());
					}
				}
				break;
			}
			case AggMax: {
				std::optional<double> newVal = r.GetValue();
				std::optional<double> curVal = parentRes.GetValue();
				if (newVal.has_value()) {
					if (!curVal.has_value() || newVal.value() > curVal.value()) {
						parentRes.UpdateValue(newVal.value());
					}
				}
				break;
			}
			case AggAvg:
			case AggFacet:
			case AggDistinct:
			case AggCount:
			case AggCountCached:
			case AggUnknown:
				throw_as_assert;
		}
	}
}

RX_NO_INLINE void NsSelecter::throwIncorrectRowIdInSortOrders(int rowId, const Index& firstSortIndex, const SelectIterator& firstIterator) {
	throw Error(errLogic, "FirstIterator: {}, firstSortIndex: {}, firstSortIndex size: {}, rowId: {}", firstIterator.name,
				firstSortIndex.Name(), static_cast<int>(firstSortIndex.SortOrders().size()), rowId);
}

template void NsSelecter::operator()(LocalQueryResults&, SelectAndPreSelectCtx<void>&, const RdxContext&);
template void NsSelecter::operator()(LocalQueryResults&, SelectAndPreSelectCtx<joins::PreSelectBuildCtx>&, const RdxContext&);
template void NsSelecter::operator()(LocalQueryResults&, SelectAndPreSelectCtx<joins::PreSelectExecuteCtx>&, const RdxContext&);

}  // namespace reindexer
