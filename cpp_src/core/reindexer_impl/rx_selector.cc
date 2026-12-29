#include "rx_selector.h"
#include <tuple>
#include "core/nsselecter/comparator/arithmetic_comparator.h"
#include "core/nsselecter/joins/query_joins_table.h"
#include "core/nsselecter/joins/results.h"
#include "core/nsselecter/nsselecter.h"
#include "core/nsselecter/query_field_resolver.h"
#include "core/nsselecter/querypreprocessor.h"
#include "core/query/query_impl.h"
#include "core/queryresults/context.h"
#include "core/queryresults/queryresults.h"
#include "core/sorting/sortexpression.h"
#include "subquery_pushdown.h"
#include "tools/logger.h"
#include "tools/stringstools.h"

namespace reindexer {
namespace {
/// Recursively checks if the query or its joined queries contain subqueries.
/// Merged queries are intentionally ignored.
///
/// @param q - The query to inspect.
/// @returns true if at least one subquery is found in the main query or its join tree.
bool HasSubqueries(ConstQueryImpl q) noexcept {
	if (!q.SubQueries().empty()) {
		return true;
	}
	for (const JoinedQuery& jq : q.JoinQueries()) {
		if (HasSubqueries(Impl(jq))) {
			return true;
		}
	}
	return false;
}

bool requestsMergedTotal(ConstQueryImpl query) noexcept {
	if (query.HasCalcTotal()) {
		return true;
	}
	for (const AggregateEntry& agg : query.Aggregations()) {
		if (agg.Type() == AggCount || agg.Type() == AggCountCached) {
			return true;
		}
	}
	return false;
}

// Dedup compares item ids inside one namespace. Only a namespace that appears more than once can lose rows.
bool namespaceIsRepeated(ConstQueryImpl query, std::string_view nsName) noexcept {
	size_t count = 0;
	if (iequals(query.NsName(), nsName)) {
		++count;
	}
	for (const JoinedQuery& merged : query.MergeQueries()) {
		if (iequals(Impl(merged).NsName(), nsName)) {
			if (++count > 1) {
				return true;
			}
		}
	}
	return false;
}

}  // namespace

class [[nodiscard]] ItemRefLess {
public:
	bool operator()(const ItemRef& lhs, const ItemRef& rhs) const noexcept {
		if (lhs.Nsid() == rhs.Nsid()) {
			return lhs.Id() < rhs.Id();
		}
		return lhs.Nsid() < rhs.Nsid();
	}
};

template <RankOrdering rankOrdering>
class [[nodiscard]] ItemRefRankedLess : private ItemRefLess {
public:
	bool operator()(const ItemRefRanked& lhs, const ItemRefRanked& rhs) const noexcept {
		static_assert(rankOrdering != RankOrdering::Off);
		if (lhs.Rank() > rhs.Rank()) {
			return rankOrdering == RankOrdering::Desc;
		} else if (lhs.Rank() < rhs.Rank()) {
			return rankOrdering == RankOrdering::Asc;
		} else {
			return ItemRefLess::operator()(lhs.NotRanked(), rhs.NotRanked());
		}
	}
};

template <typename LockerType>
void RxSelector::preselectSubQueriesMain(ConstQueryImpl q, std::optional<Query>& queryCopy, LockerType& locks, FtFunctionsHolder& func,
										 std::vector<SubQueryExplain>& subQueryExplains, Explain::Duration& preselectTimeTotal,
										 std::vector<LocalQueryResults>& queryResultsHolder, LogLevel logLevel, const RdxContext& ctx) {
	if (HasSubqueries(q)) {
		if (q.DebugLevel() >= LogInfo || logLevel >= LogInfo) {
			logFmt(LogInfo, "Query before subqueries substitution: {}", q.GetSQL());
		}
		if (!queryCopy) {
			queryCopy.emplace(*q);
		}
		const auto preselectStartTime = Explain::Clock::now();
		if (!q.SubQueries().empty()) {
			preselectSubQueries(Impl(*queryCopy), queryResultsHolder, locks, func, subQueryExplains, ctx);
		}
		preselectSubQueriesInJoins(Impl(*queryCopy), queryResultsHolder, locks, func, subQueryExplains, ctx);
		preselectTimeTotal += Explain::Clock::now() - preselectStartTime;
	}
}

RankOrdering GetRankOrdering(QueryRankType type, const SortingEntries& sortingEntries) {
	switch (type) {
		case QueryRankType::No:
			return RankOrdering::Off;
		case QueryRankType::FullText:
		case QueryRankType::KnnIP:
		case QueryRankType::KnnCos:
			return RankOrdering::Desc;
		case QueryRankType::KnnL2:
			return RankOrdering::Asc;
		case QueryRankType::Hybrid:
			return (sortingEntries.empty() || sortingEntries[0].desc) ? RankOrdering::Desc : RankOrdering::Asc;
		case QueryRankType::NotSet:
			break;
	}
	throw_as_assert;
}

template <typename LockerType>
void RxSelector::DoSelect(ConstQueryImpl q, std::optional<Query>& queryCopy, LocalQueryResults& result, LockerType& locks,
						  FtFunctionsHolder& func, const RdxContext& ctx) {
	auto ns = locks.Get(q.NsName());
	std::vector<LocalQueryResults> queryResultsHolder;
	Explain::Duration preselectTimeTotal{0};
	std::vector<SubQueryExplain> subQueryExplains;
	preselectSubQueriesMain(q, queryCopy, locks, func, subQueryExplains, preselectTimeTotal, queryResultsHolder, ns->config_.logLevel, ctx);

	ConstQueryImpl query = queryCopy ? Impl(*queryCopy) : q;
	std::vector<QueryResultsContext> joinQueryResultsContexts;
	bool withJoins = !query.JoinQueries().empty();
	if (!withJoins) {
		for (const Query& mq : query.MergeQueries()) {
			if (!Impl(mq).JoinQueries().empty()) {
				withJoins = true;
				break;
			}
		}
	}

	joins::ItemsProcessors mainJoinItemsProcessors;
	if (withJoins) {
		const auto& joinsTable = result.Joined().SetJoinsTable(query);
		joinQueryResultsContexts.reserve(joinsTable.GetJoinQueriesCount());
		if (!query.JoinQueries().empty()) {
			const int nsid = 0;
			const auto preselectStartTime = Explain::Clock::now();
			mainJoinItemsProcessors =
				joins::ItemsProcessor::BuildForQuery(nsid, query, result, locks, func, joinQueryResultsContexts, IsModifyQuery_False, ctx);
			preselectTimeTotal += Explain::Clock::now() - preselectStartTime;
		}
	}
	QueryRankType commonQueryRankType{QueryRankType::NotSet};
	auto commonLimit = query.Limit();
	auto commonOffset = query.Offset();
	const bool totalForRepeatedNs = requestsMergedTotal(query);
	auto commonRankOrdering = RankOrdering::Off;
	Explain explain;
	// Bound sort trees and namespaces, in select order.
	h_vector<SortExpressions, 4> mergeParsedSort;
	h_vector<NamespaceImpl*, 4> mergeNs;
	// Rows each namespace appended, in select order. Sorting does not change them.
	h_vector<size_t, 4> mergeNsRows;
	{
		MainSelectCtx selCtx(query, std::nullopt, &result.GetFloatVectorsHolder());
		selCtx.joinItemsProcessors = mainJoinItemsProcessors;
		selCtx.joinPreSelectTimeTotal = preselectTimeTotal;
		selCtx.contextCollectingMode = true;
		selCtx.functions = &func;
		selCtx.explain = &explain;
		selCtx.nsid = 0;
		selCtx.subQueriesExplains = std::move(subQueryExplains);
		if (!query.MergeQueries().empty()) {
			selCtx.isMergeQuery = IsMergeQuery_True;
			for (const auto& a : query.Aggregations()) {
				switch (a.Type()) {
					case AggCount:
					case AggCountCached:
					case AggSum:
					case AggMin:
					case AggMax:
						continue;
					case AggAvg:
					case AggFacet:
					case AggDistinct:
					case AggUnknown:
						throw Error{errNotValid, "Aggregation '{}' in merge query is not implemented yet",
									AggTypeToStr(a.Type())};  // TODO #1506
				}
			}
			if (QueryEntry::kDefaultLimit - commonOffset > commonLimit) {
				commonLimit += commonOffset;
			} else {
				commonLimit = QueryEntry::kDefaultLimit;
			}
			commonOffset = QueryEntry::kDefaultOffset;
		}
		selCtx.requiresCrashTracking = true;
		if (totalForRepeatedNs && namespaceIsRepeated(query, query.NsName())) {
			selCtx.limit = QueryEntry::kDefaultLimit;
			selCtx.offset = QueryEntry::kDefaultOffset;
		} else {
			selCtx.limit = commonLimit;
			selCtx.offset = commonOffset;
		}
		const size_t rowsBefore = result.Items().Size();
		ns->Select(result, selCtx, ctx);
		ns->retainForResults(result);
		commonQueryRankType = selCtx.queryRankType;
		if (!query.MergeQueries().empty()) {
			mergeNs.push_back(ns.get());
			mergeNsRows.push_back(result.Items().Size() - rowsBefore);
			mergeParsedSort.emplace_back(std::move(selCtx.parsedSortExpressions));
		}
	}
	// should be destroyed after results.lockResults()
	std::vector<joins::ItemsProcessors> mergeJoinItemsProcessors;
	if (!query.MergeQueries().empty()) {
		// Hybrid keeps its own rank expressions. A field sort does not merge by rank.
		const bool propagateSort = commonQueryRankType != QueryRankType::Hybrid && !query.GetSortingEntries().empty();
		commonRankOrdering = propagateSort ? RankOrdering::Off : GetRankOrdering(commonQueryRankType, query.GetSortingEntries());
		mergeJoinItemsProcessors.reserve(query.MergeQueries().size());
		uint16_t counter = 0;

		auto hasUnsupportedAggregations = [](const std::vector<AggregateEntry>& aggVector, AggType& t) -> bool {
			for (const auto& a : aggVector) {
				if (a.Type() != AggCount && a.Type() != AggCountCached) {
					t = a.Type();
					return true;
				}
			}
			t = AggUnknown;
			return false;
		};
		AggType errType;
		if ((query.HasLimit() || query.HasOffset()) && hasUnsupportedAggregations(query.Aggregations(), errType)) [[unlikely]] {
			throw Error(errParams, "Limit and offset are not supported for aggregations '{}'", AggTypeToStr(errType));
		}
		for (const JoinedQuery& mq : query.MergeQueries()) {
			ConstQueryImpl mqImpl = Impl(mq);
			if (isSystemNamespaceNameFast(mqImpl.NsName())) [[unlikely]] {
				throw Error(errParams, "Queries to system namespaces ('{}') are not supported inside MERGE statement", mqImpl.NsName());
			}
			if (commonQueryRankType != QueryRankType::Hybrid && !mqImpl.GetSortingEntries().empty()) [[unlikely]] {
				throw Error(errParams, "Sorting in inner merge query is not allowed");
			}
			if (!propagateSort && commonRankOrdering != GetRankOrdering(commonQueryRankType, mqImpl.GetSortingEntries())) [[unlikely]] {
				throw Error(errParams, "All merging queries should have the same ordering (ASC or DESC)");
			}
			if (!mqImpl.Aggregations().empty() || mqImpl.HasCalcTotal()) [[unlikely]] {
				throw Error(errParams, "Aggregations in inner merge query are not allowed");
			}
			if (mqImpl.HasLimit() || mqImpl.HasOffset()) [[unlikely]] {
				throw Error(errParams, "Limit and offset in inner merge query is not allowed");
			}
			if (!mqImpl.MergeQueries().empty()) [[unlikely]] {
				throw Error(errParams, "MERGEs nested into the MERGEs are not supported");
			}
			Explain::Duration mergePreselectTimeTotal{0};
			std::optional<JoinedQuery> mQueryCopy;
			std::vector<SubQueryExplain> mSubQueryExplains;
			const bool hasSubqueries{HasSubqueries(mqImpl)};
			if (hasSubqueries || propagateSort) {
				mQueryCopy.emplace(mq);
			}
			if (hasSubqueries) {
				const auto preselectStartTime = Explain::Clock::now();
				if (!mqImpl.SubQueries().empty()) {
					preselectSubQueries(Impl(*mQueryCopy), queryResultsHolder, locks, func, mSubQueryExplains, ctx);
				}
				preselectSubQueriesInJoins(Impl(*mQueryCopy), queryResultsHolder, locks, func, mSubQueryExplains, ctx);
				mergePreselectTimeTotal += Explain::Clock::now() - preselectStartTime;
			}
			if (propagateSort) {
				// Root sort is copied onto every merge subquery and executed inside that namespace.
				// The concatenated rows are not reordered by it yet.
				Impl(*mQueryCopy).CopySortingFrom(query);
			}
			const JoinedQuery& mQuery{mQueryCopy ? *mQueryCopy : mq};
			ConstQueryImpl mQueryImpl = Impl(mQuery);
			MainSelectCtx mctx(mQueryImpl, query, &result.GetFloatVectorsHolder());
			if (mQueryCopy.has_value()) {
				mctx.subQueriesExplains = std::move(mSubQueryExplains);
			}

			auto mns = locks.Get(mQueryImpl.NsName());
			assertrx_throw(mns);
			mctx.nsid = ++counter;
			if (counter >= std::numeric_limits<uint8_t>::max()) [[unlikely]] {
				throw Error(errForbidden, "Too many namespaces requested in query result: {}", counter);
			}
			mctx.mergedQueryId = static_cast<uint8_t>(counter);
			mctx.isMergeQuery = IsMergeQuery_True;
			mctx.queryRankType = commonQueryRankType;
			mctx.functions = &func;
			mctx.contextCollectingMode = true;
			if (totalForRepeatedNs && namespaceIsRepeated(query, mQueryImpl.NsName())) {
				mctx.limit = QueryEntry::kDefaultLimit;
				mctx.offset = QueryEntry::kDefaultOffset;
			} else {
				mctx.limit = commonLimit;
				mctx.offset = commonOffset;
			}
			mctx.explain = &explain;
			auto& mjs = mergeJoinItemsProcessors.emplace_back();
			if (withJoins && !mQueryImpl.JoinQueries().empty()) {
				const auto preselectStartTime = Explain::Clock::now();
				mjs = joins::ItemsProcessor::BuildForQuery(mctx.nsid, mQueryImpl, result, locks, func, joinQueryResultsContexts,
														   IsModifyQuery_False, ctx);
				mctx.joinItemsProcessors = mjs;
				mergePreselectTimeTotal += Explain::Clock::now() - preselectStartTime;
			}
			mctx.joinPreSelectTimeTotal = mergePreselectTimeTotal;
			mctx.requiresCrashTracking = true;
			const size_t rowsBefore = result.Items().Size();
			mns->Select(result, mctx, ctx);
			mns->retainForResults(result);
			mergeNs.push_back(mns.get());
			mergeNsRows.push_back(result.Items().Size() - rowsBefore);
			if (propagateSort) {
				mergeParsedSort.emplace_back(std::move(mctx.parsedSortExpressions));
			}
		}
		assertrx_dbg(!propagateSort || mergeParsedSort.size() == query.MergeQueries().size() + 1);
		ItemRefVector& itemRefVec = result.Items();
		if (query.Offset() >= itemRefVec.Size()) {
			result.Erase(itemRefVec.begin(), itemRefVec.end());
		} else {
			const auto mergedSortStart = q.NeedExplain() ? Explain::Clock::now() : Explain::Clock::time_point();
			if (propagateSort) {
				std::vector<joins::ItemsProcessors> joinProcs;
				joinProcs.reserve(mergeNs.size());
				joinProcs.emplace_back(std::move(mainJoinItemsProcessors));
				for (auto& procs : mergeJoinItemsProcessors) {
					joinProcs.emplace_back(std::move(procs));
				}
				sortMergedItems(itemRefVec, mergeNs, mergeNsRows, mergeParsedSort, query.GetSortingEntries(), query.ForcedSortOrder(),
								joinProcs, result.Joined());
			} else {
				switch (commonRankOrdering) {
					case RankOrdering::Off:
						assertrx_dbg(!itemRefVec.IsRanked());
						boost::sort::pdqsort(itemRefVec.begin().NotRanked(), itemRefVec.end().NotRanked(), ItemRefLess());
						break;
					case RankOrdering::Asc:
						boost::sort::pdqsort(itemRefVec.begin().Ranked(), itemRefVec.end().Ranked(),
											 ItemRefRankedLess<RankOrdering::Asc>());
						break;
					case RankOrdering::Desc:
						boost::sort::pdqsort(itemRefVec.begin().Ranked(), itemRefVec.end().Ranked(),
											 ItemRefRankedLess<RankOrdering::Desc>());
						break;
				}
			}
			const size_t itemsBeforeDedup = itemRefVec.Size();
			deduplicateMergedItems(itemRefVec, mergeNs, mergeNsRows, result);
			adjustAggregationsAfterDedup(result, mergeNs, itemsBeforeDedup);
			{  // Min, max and sum do not return rows. Rows are present here only when sum or count had to be recalculated.
				size_t nonCount = 0;
				bool nonDistinct = false;
				for (const AggregateEntry& agg : query.Aggregations()) {
					if (agg.Type() == AggCount || agg.Type() == AggCountCached) {
						continue;
					}
					++nonCount;
					nonDistinct = nonDistinct || agg.Type() != AggDistinct;
				}
				if (nonCount > 1 || (nonCount == 1 && nonDistinct)) {
					result.Erase(itemRefVec.begin(), itemRefVec.end());
				}
			}
			if (query.Offset() >= itemRefVec.Size()) {
				result.Erase(itemRefVec.begin(), itemRefVec.end());
			} else {
				if (query.HasOffset()) {
					result.Erase(itemRefVec.begin(), itemRefVec.begin() + query.Offset());
				}
				if (itemRefVec.Size() > query.Limit()) {
					result.Erase(itemRefVec.begin() + query.Limit(), itemRefVec.end());
				}
			}
			if (q.NeedExplain()) [[unlikely]] {
				explain.AddSortTime(Explain::Clock::now() - mergedSortStart);
			}
		}
	}
	// Adding context to QueryResults
	for (const auto& jctx : joinQueryResultsContexts) {
		result.addNSContext(jctx.type_, jctx.tagsMatcher_, jctx.fieldsFilter_, jctx.schema_, jctx.nsIncarnationTag_);
	}
	if (q.NeedExplain()) [[unlikely]] {
		result.explainResults = explain.GetJSON();
	}
}

void RxSelector::DoPreSelectForUpdateDelete(ConstQueryImpl q, std::optional<Query>& queryCopy, LocalQueryResults& result, NsLockerW& locks,
											FloatVectorsHolderMap* fvHolder, const RdxContext& rdxCtx) {
	FtFunctionsHolder func;
	auto ns = locks.Get(q.NsName());

	std::vector<LocalQueryResults> queryResultsHolder;
	Explain::Duration preselectTimeTotal{0};
	std::vector<SubQueryExplain> subQueryExplains;
	preselectSubQueriesMain(q, queryCopy, locks, func, subQueryExplains, preselectTimeTotal, queryResultsHolder, ns->config_.logLevel,
							rdxCtx);

	ConstQueryImpl query = queryCopy.has_value() ? Impl(*queryCopy) : q;
	joins::ItemsProcessors mainJoinItemsProcessors;
	if (!q.JoinQueries().empty()) {
		const int nsid = 0;
		const auto preselectStartTime = Explain::Clock::now();
		std::vector<QueryResultsContext> joinQueryResultsContexts;
		std::ignore = result.Joined().SetJoinsTable(query);
		mainJoinItemsProcessors =
			joins::ItemsProcessor::BuildForQuery(nsid, query, result, locks, func, joinQueryResultsContexts, IsModifyQuery_True, rdxCtx);
		preselectTimeTotal += Explain::Clock::now() - preselectStartTime;
	}

	Explain explain;
	MainSelectCtx selCtx(query, std::nullopt, fvHolder);
	selCtx.joinItemsProcessors = mainJoinItemsProcessors;
	selCtx.joinPreSelectTimeTotal = preselectTimeTotal;
	selCtx.contextCollectingMode = true;
	selCtx.functions = &func;
	selCtx.nsid = 0;
	selCtx.requiresCrashTracking = true;
	selCtx.explain = &explain;

	NsSelecter selecter(ns.get());
	selecter(result, selCtx, rdxCtx);
	ns->retainForResults(result);

	if (q.NeedExplain()) [[unlikely]] {
		// TODO: Add update/delete explain some day. Issue #2399
		result.explainResults = explain.GetJSON();
	}
}

template <typename LockerT>
bool RxSelector::selectSubQuery(ConstQueryImpl subQuery, ConstQueryImpl mainQuery, LockerT& locks, FtFunctionsHolder& func,
								std::vector<SubQueryExplain>& explainsOut, const RdxContext& rdxCtx) {
	auto ns = locks.Get(subQuery.NsName());
	assertrx_throw(ns);

	Explain explain;
	LocalQueryResults result;
	MainSelectCtx sctx{subQuery, mainQuery, &result.GetFloatVectorsHolder()};
	sctx.nsid = 0;
	sctx.requiresCrashTracking = true;
	sctx.reqMatchedOnceFlag = true;
	sctx.contextCollectingMode = true;
	sctx.functions = &func;
	sctx.explain = &explain;

	ns->Select(result, sctx, rdxCtx);
	locks.Delete(ns);
	if (subQuery.NeedExplain()) {
		explainsOut.emplace_back(subQuery.NsName(), explain.GetJSON());
	}
	return sctx.matchedAtLeastOnce;
}

struct [[nodiscard]] RxSelector::SubQueryProjection {
	int idxNo = IndexValueType::NotSet;
	QueryField::CompositeTypesVecT compositeTypes{};
};

template <typename LockerT, std::invocable<> MakeExplainFieldOrKeys>
VariantArray RxSelector::selectSubQuery(ConstQueryImpl subQuery, ConstQueryImpl mainQuery, const NamespaceImpl::Ptr& ns,
										const SubQueryProjection& projection, SubQueryValues valuesLayout, LockerT& locks,
										LocalQueryResults& qr, FtFunctionsHolder& func, MakeExplainFieldOrKeys&& explainFieldOrKeys,
										std::vector<SubQueryExplain>& explainsOut, const RdxContext& rdxCtx) {
	const auto& [idxNo, compositeTypes] = projection;
	const auto& selectedFields = subQuery.SelectFilters().Fields();
	if (idxNo >= 0 && ns->indexes()[idxNo]->IsFloatVector()) {
		throw Error{errQueryExec, "Returning float vector field '{}' from a WHERE subquery is not supported", selectedFields.front()};
	}

	Explain explain;
	MainSelectCtx sctx{subQuery, mainQuery, &qr.GetFloatVectorsHolder()};
	sctx.nsid = 0;
	sctx.requiresCrashTracking = true;
	sctx.contextCollectingMode = true;
	sctx.functions = &func;
	sctx.explain = &explain;

	ns->Select(qr, sctx, rdxCtx);
	ns->retainForResults(qr);
	VariantArray result, buf;
	const auto appendItemValues = [&] {
		switch (valuesLayout) {
			case SubQueryValues::Flat:
				for (Variant& v : buf) {
					result.emplace_back(std::move(v));
				}
				break;
			case SubQueryValues::PointPerItem:
				if (buf.size() >= 2 && buf[0].Type().IsNumeric() && buf[1].Type().IsNumeric()) {
					result.emplace_back(Point{buf[0].As<double>(), buf[1].As<double>()});
				}
				break;
			case SubQueryValues::MarkEmptyItems:
				if (QueryEntries::CheckIfSatisfyCondition(buf, CondEmpty, {})) {
					result.emplace_back();
				}
				for (Variant& v : buf) {
					if (!v.IsNullValue()) {
						result.emplace_back(std::move(v));
					}
				}
				break;
		}
	};
	if (qr.GetAggregationResults().empty()) {
		assertrx_throw(selectedFields.size() == 1);
		const std::string_view field = selectedFields.front();
		result.reserve(qr.Count());
		if (idxNo >= 0 && !ns->indexes()[idxNo]->Opts().IsSparse()) {
			if (idxNo < ns->indexes().firstCompositePos()) {
				for (const auto& it : qr) {
					if (!it.Status().ok()) {
						throw it.Status();
					}
					ConstPayload{ns->payloadType(), ns->items_[it.GetItemRef().Id()]}.Get(idxNo, buf);
					appendItemValues();
				}
			} else {
				const auto& fields = ns->indexes()[idxNo]->Fields();
				for (const auto& it : qr) {
					if (!it.Status().ok()) {
						throw it.Status();
					}
					result.emplace_back(
						ConstPayload{ns->payloadType(), ns->items_[it.GetItemRef().Id()]}.GetComposite(fields, compositeTypes));
				}
			}
		} else {
			if (idxNo == IndexValueType::SetByJsonPath) {
				switch (mainQuery.GetStrictMode()) {
					case StrictModeIndexes:
						throw Error(errStrictMode,
									"Current query strict mode allows aggregate index fields only. There are no indexes with name '{}' in "
									"namespace '{}'",
									field, subQuery.NsName());
					case StrictModeNames:
						if (ns->tagsMatcher().path2tag(field).empty()) {
							throw Error(errStrictMode,
										"Current query strict mode allows aggregate existing fields only. There are no fields with name "
										"'{}' in namespace '{}'",
										field, subQuery.NsName());
						}
						break;
					case StrictModeNone:
					case StrictModeNotSet:
						break;
				}
			}
			TagsPathWithSubscripts path;
			if (idxNo >= 0) {
				const auto paths = ns->indexes()[idxNo]->Fields().Paths();
				assertrx_throw(paths.size() == 1);
				path = TagsPathWithSubscripts{paths.front()};
			} else {
				path = ns->tagsMatcher().path2indexedtag(field);
			}
			for (const auto& it : qr) {
				if (!it.Status().ok()) {
					throw it.Status();
				}
				ConstPayload{ns->payloadType(), ns->items_[it.GetItemRef().Id()]}.GetByJsonPath(path, buf, KeyValueType::Undefined{});
				appendItemValues();
			}
		}
	} else {
		const auto v = qr.GetAggregationResults()[0].GetValue();
		if (v.has_value()) {
			result.emplace_back(*v);
		}
	}
	locks.Delete(ns);
	if (subQuery.NeedExplain()) {
		explainsOut.emplace_back(subQuery.NsName(), explain.GetJSON());
		explainsOut.back().SetFieldOrKeys(explainFieldOrKeys());
	}
	return result;
}

template <typename LockerT>
void RxSelector::preselectSubQueries(QueryImpl mainQuery, std::vector<LocalQueryResults>& queryResultsHolder, LockerT& locks,
									 FtFunctionsHolder& func, std::vector<SubQueryExplain>& explains, const RdxContext& ctx) {
	if (mainQuery.NeedExplain() || mainQuery.DebugLevel() >= LogInfo) {
		explains.reserve(explains.size() + mainQuery.SubQueries().size());
	}
	const auto preprocess = [&](size_t queryIndex, const auto& replaceEntry) {
		try {
			replaceEntry(Impl(mainQuery.GetSubQueriesSpan()[queryIndex]));
		} catch (const std::exception& e) {
			const Error err{e};
			throw Error(err.code(), "Error during preprocessing of subquery '{}': {}", mainQuery.SubQueries()[queryIndex].GetSQL(),
						err.what());
		}
	};
	const auto resolveProjection = [](ConstQueryImpl subQuery, const NamespaceImpl::Ptr& ns) -> SubQueryProjection {
		assertrx_throw(ns);
		const auto& fields = subQuery.SelectFilters().Fields();
		if (fields.empty()) {
			return {};
		}
		const int idxNo = ns->tryGetIndexByNameOrJsonPath(fields.front()).value_or(IndexValueType::SetByJsonPath);
		if (idxNo < ns->indexes().firstCompositePos()) {
			return {.idxNo = idxNo};
		}
		const auto metadata = ns->metadataView();
		return {.idxNo = idxNo, .compositeTypes = QueryFieldResolver{metadata}.GetCompositeFieldTypes(metadata.GetIndexMetadata(idxNo))};
	};
	const auto isNonIndexedFieldPushable = [&mainQuery](ConstQueryImpl subQuery, const NamespaceImpl& ns, int idxNo) {
		if (idxNo != IndexValueType::SetByJsonPath || mainQuery.GetStrictMode() == StrictModeIndexes) {
			return false;
		}
		const auto strictMode = subQuery.GetStrictMode() == StrictModeNotSet ? ns.config_.strictMode : subQuery.GetStrictMode();
		return strictMode != StrictModeIndexes && !ns.tagsMatcher().path2tag(subQuery.SelectFilters().Fields().front()).empty();
	};
	const auto selectValues = [&](ConstQueryImpl subQuery, const auto& explainFieldOrKeys) {
		queryResultsHolder.resize(queryResultsHolder.size() + 1);
		const auto ns = locks.Get(subQuery.NsName());
		return selectSubQuery(subQuery, mainQuery, ns, resolveProjection(subQuery, ns), SubQueryValues::Flat, locks,
							  queryResultsHolder.back(), func, explainFieldOrKeys, explains, ctx);
	};
	const auto evaluateSubQuery = [&](QueryImpl subQuery, SubQueryEntry& entry) {
		const CondType cond = entry.Condition();
		if (cond == CondEmpty) {
			return !selectSubQuery(subQuery, mainQuery, locks, func, explains, ctx);
		}
		if (cond == CondAny) {
			return selectSubQuery(subQuery, mainQuery, locks, func, explains, ctx);
		}
		const auto ns = locks.Get(subQuery.NsName());
		const auto projection = resolveProjection(subQuery, ns);
		const auto& [idxNo, compositeTypes] = projection;
		const Index* index = nullptr;
		if (idxNo >= 0) {
			QueryFieldResolver{ns->metadataView()}.VerifyFloatVectorCondition(idxNo, cond);
			index = ns->indexes()[idxNo].get();
		}
		const size_t valuesCount = entry.Values().size();
		const bool nullComparison = subquery_pushdown::ExtractComparedNulls(entry);
		if (nullComparison && index && !index->Opts().IsSparse() && !index->Opts().IsArray()) {
			throw Error(errParams, "The 'is NULL' condition is supported only by 'sparse' or 'array' indexes");
		}
		if (cond == CondDWithin && index && index->Type() != IndexRTree) {
			throw Error(errQueryExec, "{} query on index '{}'", CondTypeToStrShort(cond), index->Name());
		}
		subquery_pushdown::NormalizeValuesForIndex(entry, index, compositeTypes);
		if (subquery_pushdown::IsConditionPushable(subQuery, entry, nullComparison) &&
			(index ? subquery_pushdown::IsIndexPushable(*index, cond) : isNonIndexedFieldPushable(subQuery, *ns, idxNo))) {
			if (auto pushedValues = subquery_pushdown::TryTakePushedValues(entry, index, compositeTypes)) {
				if (nullComparison) {
					pushedValues->emplace_back();
				}
				subQuery.RewriteAsExistenceCheck(cond, std::move(*pushedValues));
				return selectSubQuery(subQuery, mainQuery, locks, func, explains, ctx);
			}
		}
		const CollateOpts collate = index && !IsComposite(index->Type()) ? index->Opts().collateOpts_ : CollateOpts{};
		const SubQueryValues valuesLayout = cond == CondDWithin ? SubQueryValues::PointPerItem
											: nullComparison	? SubQueryValues::MarkEmptyItems
																: SubQueryValues::Flat;
		LocalQueryResults qr;
		const auto values =
			selectSubQuery(subQuery, mainQuery, ns, projection, valuesLayout, locks, qr, func, [&] { return valuesCount; }, explains, ctx);
		const IsIndexed isIndexed{idxNo != IndexValueType::SetByJsonPath};
		return nullComparison ? subquery_pushdown::ApplyNullComparison(entry, values, collate, isIndexed)
							  : entry.ApplySubqueryValues(values, collate, isIndexed);
	};
	for (size_t i = 0; i < mainQuery.Entries().Size();) {
		[[maybe_unused]] const size_t cur = i;
		mainQuery.Entries().Visit(
			i, overloaded{[&i](const concepts::OneOf<QueryEntriesBracket, QueryEntry, BetweenFieldsQueryEntry, JoinQueryEntry, AlwaysTrue,
													 AlwaysFalse, KnnQueryEntry, MultiDistinctQueryEntry, QueryFunctionEntry,
													 QueryArithmeticEntry> auto&) noexcept { ++i; },
						  [&](const SubQueryEntry& sqe) {
							  preprocess(sqe.QueryIndex(), [&](QueryImpl subQuery) {
								  const bool satisfied = evaluateSubQuery(subQuery, mainQuery.GetSubQueryEntry(i));
								  i += satisfied ? mainQuery.ReplaceQueryEntry<AlwaysTrue>(i) : mainQuery.ReplaceQueryEntry<AlwaysFalse>(i);
							  });
						  },
						  [&](const SubQueryFieldEntry& sqe) {
							  const auto ns = locks.Get(mainQuery.NsName());
							  if (const auto idxNo = ns->tryGetIndexByNameOrJsonPath(sqe.FieldName())) {
								  QueryFieldResolver{ns->metadataView()}.VerifyFloatVectorCondition(*idxNo, sqe.Condition());
							  }
							  preprocess(sqe.QueryIndex(), [&](ConstQueryImpl subQuery) {
								  auto values = selectValues(subQuery, [&] { return sqe.FieldName(); });
								  if (sqe.GetSubqueryType() == SubQueryFieldEntry::SubQueryType::Left) {
									  if (sqe.Condition() != CondRange) {
										  VerifyQueryEntryValues(sqe.Condition(), values);
									  }
									  i += mainQuery.ReplaceQueryEntry<QueryArithmeticEntry>(i, std::move(values), sqe.Condition(),
																							 std::string{sqe.FieldName()});
								  } else {
									  i += mainQuery.ReplaceQueryEntry<QueryEntry>(i, sqe.FieldName(), sqe.Condition(), std::move(values));
								  }
							  });
						  },
						  [&](const SubQueryFunctionEntry& sqe) {
							  preprocess(sqe.QueryIndex(), [&](ConstQueryImpl subQuery) {
								  assertrx_throw(sqe.GetSubqueryType() == SubQueryFunctionEntry::SubQueryType::Right);
								  auto values = selectValues(subQuery, [&] { return sqe.Function().ToString(); });
								  sqe.ValidateSubqueryValues(values);
								  i += mainQuery.ReplaceQueryEntry<QueryFunctionEntry>(i, sqe.FunctionVariant(), sqe.Condition(),
																					   std::move(values));
							  });
						  },
						  [&](const SubQueryArithmeticEntry& sqe) {
							  preprocess(sqe.QueryIndex(), [&](ConstQueryImpl subQuery) {
								  auto entry = sqe.ApplySubqueryValues(selectValues(subQuery, [&] { return sqe.Expression().Dump(); }));
								  if (ArithmeticComparator::IsRowIndependent(entry)) {
									  const auto ns = locks.Get(mainQuery.NsName());
									  i += ArithmeticComparator::EvaluateRowIndependent(std::move(entry), ns->metadataView(),
																						mainQuery.ExecutionNowNsec())
											   ? mainQuery.ReplaceQueryEntry<AlwaysTrue>(i)
											   : mainQuery.ReplaceQueryEntry<AlwaysFalse>(i);
									  return;
								  }
								  i += mainQuery.ReplaceQueryEntry<QueryArithmeticEntry>(i, std::move(entry));
							  });
						  }});
		assertrx_dbg(i > cur);
	}
}

template <typename LockerType>
void RxSelector::preselectSubQueriesInJoins(QueryImpl q, std::vector<LocalQueryResults>& queryResultsHolder, LockerType& locks,
											FtFunctionsHolder& func, std::vector<SubQueryExplain>& subQueryExplains,
											const RdxContext& ctx) {
	for (JoinedQuery& jq : q.GetJoinQueriesSpan()) {
		auto jqImpl = Impl(jq);
		if (!jqImpl.SubQueries().empty()) {
			preselectSubQueries(jqImpl, queryResultsHolder, locks, func, subQueryExplains, ctx);
		}
		preselectSubQueriesInJoins(jqImpl, queryResultsHolder, locks, func, subQueryExplains, ctx);
	}
}

template void RxSelector::DoSelect<RxSelector::NsLocker<const RdxContext>>(ConstQueryImpl, std::optional<Query>&, LocalQueryResults&,
																		   NsLocker<const RdxContext>&, FtFunctionsHolder&,
																		   const RdxContext&);

}  // namespace reindexer
