#include "items_processor.h"
#include <tuple>

#include "core/namespace/namespaceimpl.h"
#include "core/nsselecter/joins/query_joins_table.h"
#include "core/nsselecter/joins/results.h"
#include "core/nsselecter/nsselecter.h"
#include "core/nsselecter/query_field_resolver.h"
#include "core/nsselecter/selectctx_traits.h"
#include "core/query/condition_inversion.h"
#include "core/query/queryconditions_evaluator.h"
#include "core/queryresults/context.h"
#include "core/reindexer_impl/rx_selector.h"
#include "estl/algorithm.h"
#include "helpers.h"
#include "tools/float_comparison.h"
#include "vendor/sparse-map/sparse_set.h"

using namespace reindexer;

namespace reindexer::joins {
namespace {

constexpr size_t kMaxNestedJoinDepth = 64;

struct [[nodiscard]] RightNsItemQuery {
	Query query;
	size_t joinEntriesStart = 0;
};

void removeNullValues(VariantArray& values) {
	values.erase(unstable_remove_if(values.begin(), values.end(), [](const Variant& v) noexcept { return v.IsNullValue(); }),
				 values.cend());
}

size_t updateQueryEntryValues(Query& itemQuery, std::optional<Query>& itemQueryCopy, VariantArray& values, size_t qeIdx) {
	auto itemQueryImpl = Impl(itemQueryCopy.has_value() ? itemQueryCopy.value() : itemQuery);

#ifdef RX_WITH_STDLIB_DEBUG
	const auto initialCond = itemQueryImpl.Entries().Get<QueryEntry>(qeIdx).Condition();
	const auto initialSize = itemQueryImpl.Entries().Size();
#endif	// RX_WITH_STDLIB_DEBUG

	removeNullValues(values);
	if (!values.empty() && itemQueryImpl.TryUpdateQueryEntryInplace(qeIdx, values)) {
#ifdef RX_WITH_STDLIB_DEBUG
		assertrx_dbg(initialCond == itemQueryImpl.Entries().Get<QueryEntry>(qeIdx).Condition());
		assertrx_dbg(initialSize == itemQueryImpl.Entries().Size());
#endif	// RX_WITH_STDLIB_DEBUG
		return 1;
	}
	if (!itemQueryCopy.has_value()) {
		itemQueryImpl = Impl(itemQueryCopy.emplace(itemQuery));
	}
	if (values.empty()) {
		return itemQueryImpl.ReplaceQueryEntry<AlwaysFalse>(qeIdx);
	}
	const auto& qentry = itemQueryImpl.Entries().Get<QueryEntry>(qeIdx);
	const auto updatedEntries = itemQueryImpl.ReplaceQueryEntry<QueryEntry>(qeIdx, qentry, qentry.Condition(), std::move(values));
	values = {};
	return updatedEntries;
}

/**
 * Building a per-item query for the Right NS.
 * If the source query with joins looks like this:
 *
 *     SELECT * FROM ns
 *     INNER JOIN (
 *         SELECT * FROM ns2
 *         INNER JOIN ns3 ON ns2.x = ns3.x OR ns2.y = ns3.y
 *         WHERE ns2.active = true
 *     ) ON ns.id = ns2.owner_id OR ns.alt_id = ns2.owner_id;
 *
 * and the preselect returned rows (preselected_rows), then the per-item Right NS query
 * (with such ids: {"id": 10, "alt_id": 20}) looks like this:
 *
 *     SELECT * FROM ns2
 *     INNER JOIN ns3 ON ns2.x = ns3.x OR ns2.y = ns3.y
 *     WHERE ns2.active = true
 *       AND ns2.owner_id = 10 OR ns2.owner_id = 20;
 *
 * ON conditions are appended without brackets. OR binds to the previous condition,
 * so this WHERE means ns2.active = true AND (ns2.owner_id = 10 OR ns2.owner_id = 20).
 *
 * In other cases (no nested JOINs or no_preselect) WHERE and nested JOINs are taken from the preselect,
 * and the per-item query keeps only sorting and ON conditions:
 *
 *     SELECT * FROM ns2
 *     WHERE ns2.owner_id = 10 OR ns2.owner_id = 20;
 **/
RightNsItemQuery buildRightNsItemQuery(ConstQueryImpl mainQuery, ConstJoinedQueryImpl joinedQuery,
									   const PreSelect::PreSelectT& preSelectPayload) {
	const auto joinedQueryImpl = Impl(*joinedQuery);
	const bool copyJoinedQuery{!joinedQueryImpl.JoinQueries().empty() &&
							   !std::holds_alternative<SelectIteratorContainer>(preSelectPayload)};

	Query itemQuery{copyJoinedQuery ? static_cast<const Query&>(*joinedQuery) : Query{joinedQueryImpl.NsName()}};
	auto itemQueryImpl = Impl(itemQuery);
	itemQuery.Explain(mainQuery.NeedExplain())
		.Debug(joinedQueryImpl.DebugLevel())
		.Limit(joinedQueryImpl.Limit())
		.Strict(mainQuery.GetStrictMode());
	if (!copyJoinedQuery) {
		itemQueryImpl.CopySortingFrom(joinedQueryImpl);
	}

	itemQuery.Offset(0);
	itemQueryImpl.ReserveQueryEntries(itemQueryImpl.Entries().Size() + joinedQuery.JoinEntries().size());

	const size_t joinEntriesStart{itemQueryImpl.Entries().Size()};
	for (const auto& je : joinedQuery.JoinEntries()) {
		itemQueryImpl.AddCondition<QueryEntry>(je.Operation(), QueryField(je.RightFieldData()), InvertCondition(je.Condition()),
											   QueryEntry::IgnoreEmptyValues{});
	}

	return {std::move(itemQuery), joinEntriesStart};
}

void resolveJoinFields(ConstJoinedQueryImpl joinedQuery, const QueryFieldResolver& leftFields, const QueryFieldResolver& rightFields,
					   StrictMode strictMode) {
	for (const auto& je : joinedQuery.JoinEntries()) {
		leftFields.Resolve(const_cast<QueryJoinEntry&>(je).LeftFieldData());
		leftFields.VerifyJoinField(je.LeftFieldData(), strictMode);
		rightFields.Resolve(const_cast<QueryJoinEntry&>(je).RightFieldData());
		rightFields.VerifyJoinField(je.RightFieldData(), strictMode);
	}
}

void setJoinedFieldsCount(Results& joined, int nsid, uint32_t joinedFields) {
	// A zero count only pads the vector with an empty NamespaceResults. Its fast_hash_map allocates on
	// construction, and Insert never uses that slot: rows are stored under the left namespace id.
	if (joinedFields == 0) {
		return;
	}
	if (size_t minSize = nsid + 1; minSize > joined.size()) {
		joined.resize(minSize);
	}
	if (joined[nsid].GetFieldsCount() < joinedFields) {
		joined[nsid].SetJoinedFieldsCount(joinedFields);
	}
}

PreSelect::ValuesOptimizationStatus getValuesOptimizationStatus(ConstJoinedQueryImpl joinedQuery,
																const NamespaceMetadataView& rightNsMetadata, ConstQueryImpl mainQuery) {
	const auto joinedQueryImpl = Impl(*joinedQuery);
	if (!joinedQueryImpl.JoinQueries().empty()) {
		// PreSelect::Values cannot evaluate JoinQueryEntry, we need other paths to be able
		// to call SelectIteratorContainer::Process (which already handles JOIN logic).
		return PreSelect::ValuesOptimizationStatus::DisabledByNestedJoin;
	}
	const int firstCompositeIndex = rightNsMetadata.GetCompositeIndexesRange().begin;
	for (const auto& je : joinedQuery.JoinEntries()) {
		if (je.RightFieldData().IndexNo() >= firstCompositeIndex) {
			return PreSelect::ValuesOptimizationStatus::DisabledByCompositeIndex;
		}
	}
	for (const auto& se : mainQuery.GetSortingEntries()) {
		if (IsSortedByJoinedField(se.expression, joinedQueryImpl.NsName())) {
			return PreSelect::ValuesOptimizationStatus::DisabledByJoinedFieldSort;	// TODO maybe allow #1410
		}
	}
	return PreSelect::ValuesOptimizationStatus::Enabled;
}

}  // namespace

ItemsProcessor::ItemsProcessor(NamespaceImplPtr leftNs, NamespaceImplPtr rightNs, int leftNsId, int rightNsId, CacheRes&& joinRes,
							   Query&& itemQuery, std::shared_ptr<const FieldsFilter> fieldsFilter, LocalQueryResults& result,
							   ConstJoinedQueryImpl joinQuery, size_t joinEntriesStart, PreSelect::CPtr preSelect, uint16_t joinedFieldIdx,
							   ItemsProcessors&& childItemsProcessors, FtFunctionsHolder& selectFunctions, int64_t lastUpdateTime,
							   SetLimit0ForChangeJoin limit0, const RdxContext& rdxCtx)
	: joinType_(joinQuery.GetJoinType()),
	  called_(0),
	  matched_(0),
	  leftNs_(std::move(leftNs)),
	  rightNs_(std::move(rightNs)),
	  leftNsId_(leftNsId),
	  rightNsId_(rightNsId),
	  joinRes_(std::move(joinRes)),
	  itemQuery_(std::move(itemQuery)),
	  fieldsFilter_(std::move(fieldsFilter)),
	  result_(result),
	  joinQuery_(joinQuery),
	  joinEntriesStart_(joinEntriesStart),
	  preSelect_(std::move(preSelect)),
	  joinedFieldIdx_(joinedFieldIdx),
	  selectFunctions_(selectFunctions),
	  rdxCtx_(rdxCtx),
	  lastUpdateTime_{lastUpdateTime},
	  limit0_(limit0),
	  childItemsProcessors_{std::move(childItemsProcessors)},
	  skipJoinCache_{!Impl(*joinQuery_).JoinQueries().empty() || Impl(itemQuery_).HasVolatileExpressions() ||
					 joinQuery_.HasVolatileExpressions()} {
#ifndef NDEBUG
	for (const auto& jqe : joinQuery_.JoinEntries()) {
		assertrx_throw(jqe.FieldsHaveBeenSet());
	}
#endif
}

ItemsProcessor::ItemsProcessor(ItemsProcessor&&) noexcept = default;
ItemsProcessor::~ItemsProcessor() = default;

ItemsProcessor::ResultMetadataView ItemsProcessor::ResultMetadata() const& noexcept {
	if (const auto* values = std::get_if<PreSelect::Values>(&PreSelectResults().payload); values) {
		return {.payloadType = values->payloadType, .tagsMatcher = values->tagsMatcher, .nsName = values->nsName};
	}
	assertrx_dbg(rightNs_);
	return {.payloadType = rightNs_->payloadType(), .tagsMatcher = rightNs_->tagsMatcher(), .nsName = rightNs_->name_};
}

const NamespaceResults* ItemsProcessor::LeftNsJoinedResults() const& noexcept {
	const auto& joined = result_.Joined();
	return static_cast<size_t>(leftNsId_) < joined.size() ? &joined[leftNsId_] : nullptr;
}

NamespaceMetadataView ItemsProcessor::RightNsMetadata() const& noexcept {
	assertrx_dbg(!std::holds_alternative<PreSelect::Values>(PreSelectResults().payload));
	assertrx_dbg(rightNs_);
	return rightNs_->metadataView();
}

bool ItemsProcessor::Process(IdType rowId, ConstPayload payload, FloatVectorsHolderMap* floatVectorsHolder, bool withJoinedItems) {
	++called_;
	if (optimized_ && !withJoinedItems) {
		matched_++;
		return true;
	}

	const auto startTime = Explain::Clock::now();

	std::optional<Query> itemQueryCopy;
	size_t qeIdx = joinEntriesStart_;
	for (auto& je : joinQuery_.JoinEntries()) {
		payload.GetByFieldsSet(je.LeftFields(), tmpValues_, je.LeftFieldType(), je.LeftCompositeFieldsTypes());
		qeIdx += updateQueryEntryValues(itemQuery_, itemQueryCopy, tmpValues_, qeIdx);
	}
	Query& itemQuery{itemQueryCopy.has_value() ? itemQueryCopy.value() : itemQuery_};
	itemQuery.Limit((withJoinedItems && !limit0_) ? Impl(*joinQuery_).Limit() : 0);

	const auto selectExplainSource = withJoinedItems ? SelectExplainSource::WithJoinedItems : SelectExplainSource::WithoutJoinedItems;
	const bool explainAlreadyStored = Impl(itemQuery).NeedExplain() && selectExplainSource_ >= selectExplainSource;
	if (explainAlreadyStored) {
		itemQuery.Explain(false);
	}

	LocalQueryResults qr;
	const auto* values = std::get_if<PreSelect::Values>(&preSelect_->payload);
	const bool matchedAtLeastOnce = values ? selectFromPreSelectValues(qr, Impl(itemQuery), *values)
										   : selectFromRightNs(qr, Impl(itemQuery), floatVectorsHolder, selectExplainSource);
	if (explainAlreadyStored && !itemQueryCopy.has_value()) {
		itemQuery_.Explain(true);
	}
	if (selectExplainSource_ == SelectExplainSource::WithJoinedItems && Impl(itemQuery_).NeedExplain()) {
		itemQuery_.Explain(false);
	}

	if (withJoinedItems && !qr.Items().Empty()) {
		assertrx_throw(leftNsId_ < static_cast<int>(result_.Joined().size()));
		joins::NamespaceResults& nsJoinRes = result_.Joined()[leftNsId_];
		assertrx_dbg(nsJoinRes.GetFieldsCount());
		if (floatVectorsHolder && !values) {
			floatVectorsHolder->Add(*rightNs_, qr.begin(), qr.end(), *fieldsFilter_);
		}
		nsJoinRes.Insert(rowId, rightNsId_, joinedFieldIdx_, std::move(qr));
	}
	if (matchedAtLeastOnce) {
		++matched_;
	}

	selectTime_ += (Explain::Clock::now() - startTime);

	return matchedAtLeastOnce;
}

void ItemsProcessor::BuildSelectIteratorsOfIndexedFields(int* maxIterations, unsigned sortId, const FtFunction::Ptr& ftFunc,
														 const RdxContext& rdxCtx, SelectIteratorContainer& iterators) {
	static constexpr size_t kMaxIterationsScaleForInnerJoinOptimization = 100;

	assertrx_throw(!ftFunc || ftFunc->Empty());
	std::ignore = ftFunc;

	const auto& preselect = PreSelectResults();
	if (joinType_ != JoinType::InnerJoin ||
		std::visit(overloaded{[](const SelectIteratorContainer&) { return true; },
							  [maxIterations]<concepts::OneOf<IdSetPlain, PreSelect::Values> T>(const T& v) {
								  return v.Size() > *maxIterations * kMaxIterationsScaleForInnerJoinOptimization;
							  }},
				   preselect.payload)) {
		return;
	}

	unsigned optimized = 0;
	const auto joinedQueryImpl = joinQuery_;
	assertrx_throw(!std::holds_alternative<PreSelect::Values>(preselect.payload) ||
				   Impl(itemQuery_).Entries().Size() == joinedQueryImpl.JoinEntries().size());
	for (size_t i = 0; i < joinedQueryImpl.JoinEntries().size(); ++i) {
		const QueryJoinEntry& joinEntry = joinedQueryImpl.JoinEntries()[i];
		if (!joinEntry.IsLeftFieldIndexed() || joinEntry.Operation() != OpAnd ||
			(joinEntry.Condition() != CondEq && joinEntry.Condition() != CondSet) ||
			(i + 1 < joinedQueryImpl.JoinEntries().size() && joinedQueryImpl.JoinEntries()[i + 1].Operation() == OpOr)) {
			continue;
		}
		const auto& leftIndex = leftNs_->indexes()[joinEntry.LeftIdxNo()];
		if (IsFullText(leftIndex->Type()) || IsComposite(leftIndex->Type())) {
			continue;
		}

		// Avoid using GetByJsonPath() when extracting values.
		// TODO: This substitution can sometimes be effective with GetByJsonPath(),
		// so users should be allowed to hint at this optimization.
		if (!joinEntry.RightFields().Paths().empty()) {
			continue;
		}

		VariantArray values = std::visit(overloaded{[&](const IdSetPlain& preselected) {
														const std::vector<IdType>* sortOrders = nullptr;
														if (preselect.sortOrder.index) {
															sortOrders = &(preselect.sortOrder.index->SortOrders());
														}
														return readValuesOfRightNsFrom(
															preselected,
															[this, sortOrders](IdType rowId) noexcept {
																const auto properRowId =
																	sortOrders ? (*sortOrders)[rowId.ToNumber()] : rowId;
																return ConstPayload{rightNs_->payloadType(), rightNs_->items_[properRowId]};
															},
															joinEntry, rightNs_->payloadType());
													},
													[&](const PreSelect::Values&) { return readValuesFromPreSelect(joinEntry); },
													[](const SelectIteratorContainer&) -> VariantArray { throw_as_assert; }},
										 preselect.payload);

		if (leftIndex->Opts().GetCollateMode() == CollateUTF8) {
			values.EnsureUTF8();
		}
		const auto selectType = leftIndex->SelectKeyType();
		const auto& pt = leftIndex->GetPayloadType();
		const auto& fields = leftIndex->Fields();
		for (auto& key : values) {
			std::ignore = key.convert(selectType, &pt, &fields);
		}

		Index::SelectContext selectContext;
		selectContext.opts.maxIterations = iterators.GetPlanningBudget();
		selectContext.opts.indexesNotOptimized = !leftNs_->SortOrdersBuilt();

		auto selectResults = leftIndex->SelectKey(values, CondSet, sortId, selectContext, rdxCtx);
		auto* selectKeyResultsVector = std::get_if<SelectKeyResultsVector>(&selectResults);
		if (!selectKeyResultsVector || selectKeyResultsVector->empty()) {
			continue;
		}

		SelectIterator selectIterator{std::move(*selectKeyResultsVector->begin()), IsDistinct_False, std::string(joinEntry.LeftFieldName()),
									  joinEntry.LeftIdxNo()};
		for (auto it = selectKeyResultsVector->begin() + 1, end = selectKeyResultsVector->end(); it != end; ++it) {
			selectIterator.Append(std::move(*it));
		}
		const size_t fallback = *maxIterations > 0 ? size_t(*maxIterations) : 0;
		const size_t estimatedIterations = int(selectIterator.EstimateMaxIterations(fallback));
		const int curIterations = std::min(estimatedIterations, size_t(std::numeric_limits<int>::max()));
		if (curIterations && curIterations < *maxIterations) {
			*maxIterations = curIterations;
		}
		std::ignore = iterators.Append(OpAnd, std::move(selectIterator));
		++optimized;
	}
	optimized_ = optimized == 1 && joinedQueryImpl.JoinEntries().size() == 1;
}

joins::PreSelect::CPtr ItemsProcessor::buildPreSelect(ConstQueryImpl query, ConstJoinedQueryImpl joinedQuery, size_t joinedField,
													  int rightNsId, std::span<ItemsProcessor> itemsProcessors,
													  const FieldsFilter& rightNsFilter, const NamespaceImplPtr& ns,
													  const NamespaceImplPtr& jns, LocalQueryResults& result, FtFunctionsHolder& func,
													  CacheRes& cacheRes, const RdxContext& rdxCtx) {
	Query preSelectQuery{static_cast<const Query&>(*joinedQuery)};
	auto preSelectQueryImpl = Impl(preSelectQuery);
	if (joinedQuery.GetJoinType() == InnerJoin || joinedQuery.GetJoinType() == OrInnerJoin) {
		const auto metadata = ns->metadataView();
		std::ignore = preSelectQueryImpl.InsertConditionsFromOnConditions<JoinConditionInsertionDirection::FromMain>(
			preSelectQueryImpl.Entries().Size(), joinedQuery.JoinEntries(), query.Entries(), joinedField, &metadata);
	}
	preSelectQuery.Offset(QueryEntry::kDefaultOffset);
	preSelectQuery.Limit(QueryEntry::kDefaultLimit);

	const auto storedValuesOptStatus = getValuesOptimizationStatus(joinedQuery, jns->metadataView(), query);
	const bool mayUsePreselectedValues = storedValuesOptStatus == PreSelect::ValuesOptimizationStatus::Enabled;
	// Vector views in PreSelect::Values are owned by the current query's results.
	const bool mayHoldVectors = mayUsePreselectedValues && rightNsFilter.HasVectors() && jns->haveFloatVectorsIndexes();
	if (!mayHoldVectors && !preSelectQueryImpl.NeedExplain() && !preSelectQueryImpl.HasVolatileExpressions()) {
		jns->getFromJoinCache(preSelectQueryImpl, mayUsePreselectedValues, itemsProcessors, cacheRes);
	}

	joins::PreSelect::CPtr preSelect;
	if (cacheRes.haveData) {
		preSelect = std::move(cacheRes.it.val.preSelect);
	} else {
		JoinPreSelectCtx ctx{preSelectQueryImpl, query, joins::PreSelectBuildCtx{std::make_shared<joins::PreSelect>()},
							 &result.GetFloatVectorsHolder()};
		ctx.nsid = rightNsId;
		ctx.joinItemsProcessors = itemsProcessors;
		ctx.preSelect.Result().storedValuesOptStatus = storedValuesOptStatus;
		ctx.functions = &func;
		ctx.requiresCrashTracking = true;
		LocalQueryResults jr;
		jns->Select(jr, ctx, rdxCtx);
		if (auto* values = std::get_if<PreSelect::Values>(&ctx.preSelect.Result().payload)) {
			values->PreselectAllowed(size_t(jns->config().maxPreselectSize) >= values->Size());
			values->Lock();
		}
		preSelect = ctx.preSelect.ResultPtr();
		if (cacheRes.needPut) {
			jns->putToJoinCache(cacheRes, preSelect);
		}
	}

	return preSelect;
}

template <typename Locker>
ItemsProcessor ItemsProcessor::buildItemsProcessor(int nsid, ConstQueryImpl query, size_t joinedField, LocalQueryResults& result,
												   Locker& locks, FtFunctionsHolder& func,
												   std::vector<QueryResultsContext>& queryResultsContexts, IsModifyQuery isModifyQuery,
												   const RdxContext& rdxCtx, size_t depth) {
	if (depth > kMaxNestedJoinDepth) [[unlikely]] {
		throw Error(errParams, "Maximum nested join depth exceeded: {} > {}", depth, kMaxNestedJoinDepth);
	}
	const auto joinedQuery = JoinedImpl(query.JoinQueries()[joinedField]);
	const auto joinedQueryImpl = Impl(*joinedQuery);
	if (isSystemNamespaceNameFast(joinedQueryImpl.NsName())) [[unlikely]] {
		throw Error(errParams, "Queries to system namespaces ('{}') are not supported inside JOIN statement", joinedQueryImpl.NsName());
	}
	if (!joinedQueryImpl.MergeQueries().empty()) [[unlikely]] {
		throw Error(errParams, "MERGEs nested into the JOINs are not supported");
	}
	if (!joinedQueryImpl.Aggregations().empty()) [[unlikely]] {
		throw Error(errParams, "Aggregations are not allowed in joined subqueries");
	}
	if (joinedQueryImpl.HasCalcTotal()) [[unlikely]] {
		throw Error(errParams, "Count()/count_cached() are not allowed in joined subqueries");
	}
	if (joinedQuery.JoinEntries().empty()) [[unlikely]] {
		throw Error{errQueryExec, "Join without ON conditions"};
	}
	if (joinedQuery.JoinEntries().front().Operation() == OpOr) [[unlikely]] {
		throw Error{errQueryExec, "OR operator in first condition or after left join"};
	}

	auto ns{locks.Get(query.NsName())};
	auto jns{locks.Get(joinedQueryImpl.NsName())};
	assertrx_throw(ns);
	assertrx_throw(jns);
	if (!isModifyQuery && joinedQueryImpl.Limit() != 0) {
		jns->retainForResults(result);
	}

	const auto& joinsTable{result.Joined().GetJoinsTable()};
	assertrx_throw(joinsTable.has_value());

	const int rightNsId{joinsTable->GetJoinedNsId(nsid, joinedField)};	// NOLINT(bugprone-unchecked-optional-access)
	auto rightNsFilter = FieldsFilter::Create(joinedQueryImpl.SelectFilters(), jns->metadataView());
	if (!isModifyQuery) {
		queryResultsContexts.emplace_back(jns->payloadType(), jns->tagsMatcher(), rightNsFilter, jns->schema_, jns->incarnationTag_);
	}

	ItemsProcessors childItemsProcessors;
	childItemsProcessors.reserve(joinedQueryImpl.JoinQueries().size());
	for (size_t i = 0; i < joinedQueryImpl.JoinQueries().size(); ++i) {
		childItemsProcessors.emplace_back(buildItemsProcessor(rightNsId, joinedQueryImpl, i, result, locks, func, queryResultsContexts,
															  isModifyQuery, rdxCtx, depth + 1));
	}
	setJoinedFieldsCount(result.Joined(), rightNsId, childItemsProcessors.size());

	const StrictMode strictMode{(query.GetStrictMode() != StrictModeNotSet) ? query.GetStrictMode() : ns->config_.strictMode};
	resolveJoinFields(joinedQuery, QueryFieldResolver{ns->metadataView()}, QueryFieldResolver{jns->metadataView()}, strictMode);

	CacheRes joinRes;
	joins::PreSelect::CPtr preSelect{buildPreSelect(query, joinedQuery, joinedField, rightNsId, childItemsProcessors, *rightNsFilter, ns,
													jns, result, func, joinRes, rdxCtx)};
	RightNsItemQuery rightNsItemQuery{buildRightNsItemQuery(query, joinedQuery, preSelect->payload)};

	const auto nsUpdateTime{jns->lastUpdateTimeNano()};

	if (std::holds_alternative<PreSelect::Values>(preSelect->payload)) {
		locks.Delete(jns);
		jns.reset();
	}

	ThrowOnCancel(rdxCtx);

	return ItemsProcessor{std::move(ns),
						  std::move(jns),
						  nsid,
						  rightNsId,
						  std::move(joinRes),
						  std::move(rightNsItemQuery.query),
						  std::move(rightNsFilter),
						  result,
						  joinedQuery,
						  rightNsItemQuery.joinEntriesStart,
						  std::move(preSelect),
						  static_cast<uint16_t>(joinedField),
						  std::move(childItemsProcessors),
						  func,
						  nsUpdateTime,
						  isModifyQuery ? SetLimit0ForChangeJoin_True : SetLimit0ForChangeJoin_False,
						  rdxCtx};
}

template <typename LockerType>
ItemsProcessors ItemsProcessor::BuildForQuery(int nsid, ConstQueryImpl q, LocalQueryResults& result, LockerType& locks,
											  FtFunctionsHolder& func, std::vector<QueryResultsContext>& queryResultsContexts,
											  IsModifyQuery isModifyQuery, const RdxContext& rdxCtx) {
	if (q.JoinQueries().empty()) {
		return {};
	}
	ItemsProcessors itemsProcessors;
	itemsProcessors.reserve(q.JoinQueries().size());
	for (size_t i = 0; i < q.JoinQueries().size(); ++i) {
		itemsProcessors.emplace_back(buildItemsProcessor(nsid, q, i, result, locks, func, queryResultsContexts, isModifyQuery, rdxCtx, 1));
	}
	if (size_t size = 1 + q.MergeQueries().size(); size > result.Joined().size()) {
		result.Joined().resize(size);
	}
	setJoinedFieldsCount(result.Joined(), nsid, itemsProcessors.size());
	return itemsProcessors;
}

bool ItemsProcessor::isOnConditionPreselectEnabled() const noexcept {
	assertrx_dbg(rightNs_);
	const auto& cfg = rightNs_->config();
	return cfg.maxPreselectSize != 0 || !fp::IsZero(cfg.maxPreselectPart);
}

bool ItemsProcessor::selectForOnCondition(Query& query, LocalQueryResults& qr, Explain& explain, int mainQueryMaxIterations,
										  FloatVectorsHolderMap* floatVectorsHolder, const RdxContext& rdxCtx) {
	assertrx_dbg(rightNs_);
	const auto& cfg = rightNs_->config();
	int64_t limit = cfg.maxPreselectSize;
	if (limit == 0 || !fp::IsZero(cfg.maxPreselectPart)) {
		const auto relativeLimit =
			std::max(cfg.minPreselectSize, static_cast<int64_t>(static_cast<double>(rightNs_->itemsCount()) * cfg.maxPreselectPart));
		limit = limit == 0 ? relativeLimit : std::min(relativeLimit, limit);
	}
	if (limit < 0 || limit >= std::numeric_limits<unsigned>::max()) {
		limit = std::numeric_limits<unsigned>::max() - 1;
	}
	// With no filters, DISTINCT on a scalar primary key has exactly one value per live row.
	auto queryImpl = Impl(query);
	const auto& aggs = queryImpl.Aggregations();
	const auto* iterators = std::get_if<SelectIteratorContainer>(&PreSelectResults().payload);
	if (iterators && iterators->Empty() && queryImpl.Entries().Empty() && childItemsProcessors_.empty() &&
		queryImpl.GetSortingEntries().empty() && rightNs_->itemsCount() > size_t(limit) && aggs.size() == 1 &&
		aggs.front().Type() == AggDistinct && aggs.front().Fields().size() == 1) {
		const auto idx = rightNs_->tryGetNonCompositeIndexByName(aggs.front().Fields().front());
		if (idx && rightNs_->indexes()[*idx]->Opts().IsPK()) {
			return false;
		}
	}
	// One extra match lets the select loop detect that the preselect is too large.
	query.Limit(static_cast<unsigned>(limit) + 1).Offset(QueryEntry::kDefaultOffset);
	queryImpl.ClearSorting();
	const auto& sortOrder = PreSelectResults().sortOrder;
	if (sortOrder.index) {
		query.Sort(sortOrder.sortingEntry.expression, sortOrder.sortingEntry.desc ? SortOrder::Desc : SortOrder::Asc);
	}

	JoinSelectCtx ctx{queryImpl, std::nullopt, PreSelectExecuteCtx{preSelect_, mainQueryMaxIterations}, floatVectorsHolder};
	// Nested JOINs only filter the rows of the right namespace here: their joined items are not put into the results at any depth
	ctx.nsid = rightNsId_;
	ctx.joinItemsProcessors = childItemsProcessors_;
	ctx.explain = &explain;
	rightNs_->Select(qr, ctx, rdxCtx);
	return ctx.preSelect.Mode() != PreSelectMode::InsertionRejected;
}

bool ItemsProcessor::selectFromRightNs(LocalQueryResults& joinItemR, ConstQueryImpl query, FloatVectorsHolderMap* floatVectorsHolder,
									   SelectExplainSource selectExplainSource) {
	assertrx_dbg(rightNs_);

	CacheRes joinResLong;
	if (!skipJoinCache_) {
		assertrx_dbg(Impl(*joinQuery_).JoinQueries().empty());
		rightNs_->getFromJoinCache(query, *joinQuery_, joinResLong);
		rightNs_->getInsideFromJoinCache(joinRes_);
		if (joinRes_.needPut) {
			rightNs_->putToJoinCache(joinRes_, preSelect_);
		}
	}
	if (joinResLong.haveData) {
		rightNs_->FillResult(joinItemR, *joinResLong.it.val.ids);
		return joinResLong.it.val.matchedAtLeastOnce;
	}

	Explain explain;
	JoinSelectCtx ctx(query, std::nullopt, PreSelectExecuteCtx{preSelect_}, floatVectorsHolder);
	ctx.nsid = rightNsId_;
	ctx.joinItemsProcessors = childItemsProcessors_;
	ctx.reqMatchedOnceFlag = true;
	ctx.skipIndexesLookup = true;
	ctx.functions = &selectFunctions_;
	ctx.explain = &explain;
	rightNs_->Select(joinItemR, ctx, rdxCtx_);
	const bool found = !joinItemR.Items().Empty();
	if (query.NeedExplain() && (found || selectExplainSource_ == SelectExplainSource::None)) {
		explainSelect_ = explain.GetJSON();
		selectExplainSource_ = found ? selectExplainSource : SelectExplainSource::WithoutJoinedItems;
	}
	if (joinResLong.needPut) {
		CacheVal val;
		val.ids = make_intrusive<intrusive_atomic_rc_wrapper<IdSetPlain>>();
		val.matchedAtLeastOnce = ctx.matchedAtLeastOnce;
		for (const auto& it : joinItemR.Items()) {
			val.ids->AddUnordered(it.GetItemRef().Id());
		}
		rightNs_->putToJoinCache(joinResLong, std::move(val));
	}
	return ctx.matchedAtLeastOnce;
}

bool ItemsProcessor::selectFromPreSelectValues(LocalQueryResults& joinItemR, ConstQueryImpl query, const PreSelect::Values& values) {
	size_t matched = 0;
	const auto& entries = query.Entries();
	const auto& pt = values.payloadType;
	const auto evaluator = QueryConditionsEvaluator::PrepareForEvaluation(entries, pt);
	for (auto it : values) {
		const auto& item = it.GetItemRef();
		const auto& v = item.Value();
		assertrx_throw(!v.IsFree());
		if (!evaluator.Evaluate(entries, {pt, v})) {
			continue;
		}
		if (++matched > query.Limit()) {
			break;
		}
		if (it.IsRanked()) {
			joinItemR.AddItemRef(it.Ranked()->Rank(), item);
		} else {
			joinItemR.AddItemRef(item);
		}
	}
	return matched != 0;
}

template <typename Cont, typename Fn>
VariantArray ItemsProcessor::readValuesOfRightNsFrom(const Cont& data, const Fn& createPayload, const QueryJoinEntry& entry,
													 const PayloadType& pt) const {
	const auto rightFieldType = entry.RightFieldType();
	const auto leftFieldType = entry.LeftFieldType();
	VariantArray res;
	if (rightFieldType.Is<KeyValueType::Composite>()) {
		unordered_payload_ref_set set(data.Size(), hash_composite_ref(pt, entry.RightFields()),
									  equal_composite_ref(pt, entry.RightFields()));
		for (const auto& v : data) {
			const auto pl = createPayload(v);
			if (!pl.Value()->IsFree()) {
				set.insert(*pl.Value());
			}
		}
		res.reserve(set.size());
		for (auto& s : set) {
			res.emplace_back(std::move(s));
		}
	} else {
		tsl::sparse_set<Variant> set(data.Size());
		VariantArray values;
		for (const auto& val : data) {
			const auto pl = createPayload(val);
			if (pl.Value()->IsFree()) {
				continue;
			}
			pl.GetByFieldsSet(entry.RightFields(), values, entry.RightFieldType(), entry.RightCompositeFieldsTypes());
			if (!leftFieldType.Is<KeyValueType::Undefined>() && !leftFieldType.Is<KeyValueType::Composite>()) {
				for (Variant& v : values) {
					if (!v.IsNullValue()) {
						set.insert(std::move(v.convert(leftFieldType)));
					}
				}
			} else {
				for (Variant& v : values) {
					if (!v.IsNullValue()) {
						set.insert(std::move(v));
					}
				}
			}
		}
		res.reserve(set.size() + res.size());
		for (auto& s : set) {
			res.emplace_back(std::move(s));
		}
	}
	return res;
}

VariantArray ItemsProcessor::readValuesFromPreSelect(const QueryJoinEntry& entry) const {
	const PreSelect::Values& values = std::get<PreSelect::Values>(PreSelectResults().payload);
	return readValuesOfRightNsFrom(
		values, [&values](const auto& it) noexcept { return ConstPayload{values.payloadType, it.GetItemRef().Value()}; }, entry,
		values.payloadType);
}

template std::vector<ItemsProcessor> ItemsProcessor::BuildForQuery<RxSelector::NsLocker<const RdxContext>>(
	int, ConstQueryImpl, LocalQueryResults&, RxSelector::NsLocker<const RdxContext>&, FtFunctionsHolder&, std::vector<QueryResultsContext>&,
	IsModifyQuery isModifyQuery, const RdxContext&);

template std::vector<ItemsProcessor> ItemsProcessor::BuildForQuery<RxSelector::NsLockerW>(int, ConstQueryImpl, LocalQueryResults&,
																						  RxSelector::NsLockerW&, FtFunctionsHolder&,
																						  std::vector<QueryResultsContext>&,
																						  IsModifyQuery isModifyQuery, const RdxContext&);

}  // namespace reindexer::joins
