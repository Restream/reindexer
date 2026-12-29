#pragma once

#include <memory>
#include <optional>
#include <span>
#include <string_view>
#include "aggregator.h"
#include "core/enums.h"
#include "core/index/ft_preselect.h"
#include "core/keyvalue/key_string.h"
#include "core/nsselecter/joins/items_processor.h"
#include "core/query/queryentry.h"
#include "estl/h_vector.h"
#include "query_field_resolver.h"
#include "selectctx_traits.h"

namespace reindexer {

class Index;
class QresExplainHolder;
class SelectIteratorContainer;

class [[nodiscard]] QueryPreprocessor : private QueryEntries {
	class Merger;
	struct [[nodiscard]] Ranked {
		QueryRankType queryRankType;
		int rankedIndexNo = IndexValueType::NotSet;
	};
	enum class [[nodiscard]] EvaluationStage : uint8_t {
		First,
		Second	// Currently we do not have queries with more than 2 stages
	};

public:
	enum class [[nodiscard]] ValuesType : bool { Scalar, Composite };
	enum class [[nodiscard]] AllowForcedSortOptimization : bool { No = false, Yes = true };

	struct [[nodiscard]] Context {
		NamespaceMetadataView metadata;
		std::span<const std::unique_ptr<Index>> indexes;
		size_t itemsCount;
		std::string_view nsName;
		StrictMode strictMode;
		AllowForcedSortOptimization allowForcedSortOptimization;
	};

	QueryPreprocessor(QueryEntries&&, Context&&, const SelectCtx&);
	const QueryEntries& GetQueryEntries() const& noexcept { return *this; }
	auto GetQueryEntries() const&& = delete;
	Changed LookupQueryIndexes() {
		const unsigned lookupEnd = container_.size();
		assertrx_throw(lookupEnd <= uint32_t(std::numeric_limits<uint16_t>::max() - 1));
		const auto [merged, changed] = lookupQueryIndexes(lookupEnd);
		if (merged != 0) {
			container_.resize(container_.size() - merged);
			return Changed_True;
		}
		return changed;
	}
	Ranked GetQueryRankType() const;
	bool ContainsForcedSortOrder() const noexcept {
		if (HasForcedSortOptimizationQueryEntry()) {
			return forcedStage();
		}
		return forcedSortOrder_;
	}
	Changed SubstituteCompositeIndexes() { return Changed{substituteCompositeIndexes(0, container_.size()) != 0}; }
	void HoldStrings();
	h_vector<key_string, 1> TakeCompositeStrings(const SelectIteratorContainer&) &&;
	void InitIndexedQueries() { initIndexedQueries(0, Size()); }
	void AddDistinctEntries(const h_vector<Aggregator, 4>&);
	bool NeedNextEvaluation(unsigned start, unsigned count, bool& matchedAtLeastOnce, QresExplainHolder& qresHolder, bool needCalcTotal,
							const SelectCtx&);
	unsigned Start() const noexcept { return start_; }
	unsigned Count() const noexcept { return count_; }
	// Estimated number of items passing all the non-KNN conditions.
	// Used by the streaming KNN estimator to size 'ef'/'batchSize'.
	int CalculateMaxIterationsForStreamingKnn(bool inTransaction, bool enableSortOrders, const RdxContext& rdxCtx) const;
	bool MoreThanOneEvaluation() const noexcept { return HasForcedSortOptimizationQueryEntry(); }
	bool AvailableSelectBySortIndex() const noexcept { return !HasForcedSortOptimizationQueryEntry() || !forcedStage(); }
	std::optional<int64_t> ExecutionNowNsec() const noexcept { return query_.ExecutionNowNsec(); }
	void InsertConditionsFromJoins(std::span<joins::ItemsProcessor> js, OnConditionInsertions& explainOnInsertions, LogLevel,
								   bool inTransaction, bool enableSortOrders, const RdxContext& rdxCtx);
	void Reduce();
	using QueryEntries::Size;
	using QueryEntries::Dump;
	using QueryEntries::ToDsl;
	template <typename SelectCtxType>
	SortingEntries GetSortingEntries(const SelectCtxType&, QueryRankType queryRankType) const {
		if (ftEntry_) {
			return {};
		}
		// DO NOT use deducted sort order in the following cases:
		// - query contains explicit specified sort order
		// - query contains ranked query.
		const bool disableOptimizedSortOrder =
			!query_.GetSortingEntries().empty() || queryRankType != QueryRankType::No || !IsMainSelectCtx<SelectCtxType>;
		// Queries with ordered indexes may have different selection plan depending on filters' values.
		// This may lead to items reordering when SingleRange becomes main selection method.
		// By default, all the results are ordered by internal IDs, but with SingleRange results will be ordered by values first.
		// So we're trying to order results by values in any case, even if there are no SingleRange in selection plan.
		return disableOptimizedSortOrder ? query_.GetSortingEntries() : detectOptimalSortOrder();
	}

	bool IsFtExcluded() const noexcept { return ftEntry_.has_value(); }
	void ExcludeFtQuery(const RdxContext&);
	FtMergeStatuses& GetFtMergeStatuses() {
		assertrx_throw(ftPreselect_);
		return *ftPreselect_;
	}
	FtPreselectT&& MoveFtPreselect() {
		assertrx_throw(ftPreselect_);
		return std::move(*ftPreselect_);
	}
	bool IsFtPreselected() const noexcept { return ftPreselect_ && !ftEntry_; }
	bool IsSecondForcedSortStage() const noexcept {
		return hasForcedSortOptimizationEntry_ && (evaluationStage_ == EvaluationStage::Second);
	}
	bool HasForcedSortOptimizationQueryEntry() const noexcept { return hasForcedSortOptimizationEntry_; }
	void RemoveForcedSortOptimizationQueryEntry();

private:
	enum class [[nodiscard]] NeedSwitch : bool { Yes = true, No = false };
	enum class [[nodiscard]] MergeOrdered : bool { Yes = true, No = false };

	void substituteTrivialArithmeticExpressions();
	void substituteTrivialArithmeticExpressions(size_t from, size_t to);
	SortingEntries detectOptimalSortOrder() const;
	bool forcedStage() const noexcept {
		return desc_ ? (evaluationStage_ == EvaluationStage::Second) : (evaluationStage_ == EvaluationStage::First);
	}
	std::pair<size_t, Changed> lookupQueryIndexes(uint16_t srcEnd);
	size_t substituteCompositeIndexes(size_t from, size_t to);
	template <QueryPreprocessor::ValuesType vt, typename... CmpArgs>
	MergeResult mergeQueryEntries(size_t lhs, size_t rhs, MergeOrdered, const CmpArgs&...);
	template <ValuesType, typename... CmpArgs>
	MergeResult mergeQueryEntriesSetSet(QueryEntry& lqe, QueryEntry& rqe, IsDistinct, size_t position, const CmpArgs&...);
	template <ValuesType, typename... CmpArgs>
	MergeResult mergeQueryEntriesAllSetSet(NeedSwitch, QueryEntry& lqe, QueryEntry& rqe, IsDistinct, size_t position, const CmpArgs&...);
	template <ValuesType, typename... CmpArgs>
	MergeResult mergeQueryEntriesAllSetAllSet(QueryEntry& lqe, QueryEntry& rqe, IsDistinct, size_t position, const CmpArgs&...);
	MergeResult mergeQueryEntriesAny(NeedSwitch, QueryEntry& lqe, QueryEntry& rqe, IsDistinct, size_t position);
	template <ValuesType, typename F>
	MergeResult mergeQueryEntriesSetNotSet(NeedSwitch, QueryEntry& lqe, QueryEntry& rqe, F filter, IsDistinct, size_t position,
										   MergeOrdered);
	template <ValuesType, typename F, typename... CmpArgs>
	MergeResult mergeQueryEntriesAllSetNotSet(NeedSwitch, QueryEntry& lqe, QueryEntry& rqe, F filter, IsDistinct, size_t position,
											  const CmpArgs&...);
	MergeResult mergeQueryEntriesDWithin(QueryEntry& lqe, QueryEntry& rqe, IsDistinct, size_t position);
	template <ValuesType, typename... CmpArgs>
	MergeResult mergeQueryEntriesLt(QueryEntry& lqe, QueryEntry& rqe, IsDistinct, const CmpArgs&...);
	template <ValuesType, typename... CmpArgs>
	MergeResult mergeQueryEntriesGt(QueryEntry& lqe, QueryEntry& rqe, IsDistinct, const CmpArgs&...);
	template <ValuesType, typename... CmpArgs>
	MergeResult mergeQueryEntriesLtGt(QueryEntry& lqe, QueryEntry& rqe, size_t position, const CmpArgs&...);
	template <ValuesType, typename... CmpArgs>
	MergeResult mergeQueryEntriesLeGe(NeedSwitch, QueryEntry& lqe, QueryEntry& rqe, IsDistinct, size_t position, const CmpArgs&...);
	template <ValuesType, typename... CmpArgs>
	MergeResult mergeQueryEntriesRangeLt(NeedSwitch, QueryEntry& range, QueryEntry& ge, IsDistinct, size_t position, const CmpArgs&...);
	template <ValuesType, typename... CmpArgs>
	MergeResult mergeQueryEntriesRangeLe(NeedSwitch, QueryEntry& range, QueryEntry& ge, IsDistinct, size_t position, const CmpArgs&...);
	template <ValuesType, typename... CmpArgs>
	MergeResult mergeQueryEntriesRangeGt(NeedSwitch, QueryEntry& range, QueryEntry& ge, IsDistinct, size_t position, const CmpArgs&...);
	template <ValuesType, typename... CmpArgs>
	MergeResult mergeQueryEntriesRangeGe(NeedSwitch, QueryEntry& range, QueryEntry& ge, IsDistinct, size_t position, const CmpArgs&...);
	template <ValuesType, typename... CmpArgs>
	MergeResult mergeQueryEntriesRange(QueryEntry& range, QueryEntry& ge, IsDistinct, size_t position, const CmpArgs&...);
	void initIndexedQueries(size_t begin, size_t end);
	/** @brief recurrently checks and injects Join ON conditions
	 *  @returns inserted conditions and EntryBrackets count
	 */
	template <typename ExplainPolicy>
	size_t insertConditionsFromJoins(size_t from, size_t to, std::span<joins::ItemsProcessor>, OnConditionInsertions&,
									 int embracedMaxIterations, h_vector<int, 256>& maxIterations, bool inTransaction,
									 bool enableSortOrders, const RdxContext&);
	std::pair<CondType, VariantArray> queryValuesFromOnCondition(std::string& outExplainStr, AggType&, Query joinQuery,
																 joins::ItemsProcessor& joinItemsProcessor, const QueryJoinEntry&, CondType,
																 int mainQueryMaxIterations, const RdxContext&);
	std::pair<CondType, VariantArray> queryValuesFromOnCondition(CondType condition, const QueryJoinEntry&,
																 const joins::ItemsProcessor& joinItemsProcessor, const CollateOpts&);
	void checkStrictMode(const QueryField&) const;
	void checkAllowedCondition(const QueryField&, CondType) const;
	void checkRangeRightField(const QueryField&) const;
	void checkNotFulltext(const QueryField&, std::string_view conditionKind) const;
	int calculateMaxIterations(size_t from, size_t to, int maxMaxIters, std::span<int>& maxIterations, bool inTransaction,
							   bool enableSortOrders, const RdxContext&) const;
	Changed removeBrackets();
	size_t removeBrackets(size_t begin, size_t end);
	bool canRemoveBracket(size_t i) const;
	Changed removeAlwaysFalse();
	std::pair<size_t, Changed> removeAlwaysFalse(size_t begin, size_t end);
	Changed removeAlwaysTrue();
	std::pair<size_t, Changed> removeAlwaysTrue(size_t begin, size_t end);
	bool containsJoin(size_t) noexcept;

	template <typename JS>
	size_t briefDump(size_t from, size_t to, std::span<JS> joinItemsProcessors, WrSerializer& ser) const;

	Context context_;
	QueryFieldResolver fieldResolver_;
	ConstQueryImpl query_;
	Desc desc_ = Desc_False;
	bool forcedSortOrder_ = false;
	bool reqMatchedOnce_ = false;
	EvaluationStage evaluationStage_ = EvaluationStage::First;
	unsigned start_ = QueryEntry::kDefaultOffset;
	unsigned count_ = QueryEntry::kDefaultLimit;
	std::optional<QueryEntry> ftEntry_;
	std::optional<FtPreselectT> ftPreselect_;
	FloatVectorsHolderMap* floatVectorsHolder_ = nullptr;
	bool hasForcedSortOptimizationEntry_ = false;
	h_vector<key_string, 16> compositeStringsContainer_;
};

}  // namespace reindexer
