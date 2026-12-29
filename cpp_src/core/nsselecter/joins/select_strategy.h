#pragma once

#include <algorithm>
#include <span>
#include <tuple>
#include "core/nsselecter/joins/items_processor.h"
#include "core/nsselecter/joins/preselect.h"
#include "core/nsselecter/selectctx.h"
#include "core/nsselecter/selectctx_traits.h"
#include "tools/logger.h"

namespace reindexer::joins {

template <typename SelectCtxT>
class SelectStrategy;

template <typename SelectCtxT>
class [[nodiscard]] SelectStrategyContract {
public:
	explicit SelectStrategyContract(SelectCtxT& selectCtx) noexcept : selectCtx_{selectCtx} {}

	void InitializeSortOrders() {}
	void DisableBtreeIndexOptimization() {}
	void FetchPreSelectResults(SelectIteratorContainer&) {}
	void SetPreSelectValuesAfterSorting(std::span<const PayloadValue>) {}
	bool ExecutePreSelect(int) { return true; }
	bool ShouldCollectJoinedItems() const noexcept { return true; }
	void BuildSelectIteratorsOfIndexedFields(int&, IsRanked, SelectIteratorContainer&, const RdxContext&, const FtFunction::Ptr&) {}

protected:
	SelectCtxT& selectCtx_;
};

template <>
class [[nodiscard]] SelectStrategy<JoinPreSelectCtx> : private SelectStrategyContract<JoinPreSelectCtx> {
	using Base = SelectStrategyContract<JoinPreSelectCtx>;

public:
	struct [[nodiscard]] PreSelectBuildData {
		size_t maxScanIterations;
		int64_t maxIterationsIdSetPreSelect;
		const PayloadType& payloadType;
		const TagsMatcher& tagsMatcher;
		const NamespaceName& nsName;
	};

	explicit SelectStrategy(JoinPreSelectCtx& selectCtx) noexcept : SelectStrategyContract(selectCtx) {}

	using Base::FetchPreSelectResults;
	using Base::BuildSelectIteratorsOfIndexedFields;
	using Base::ExecutePreSelect;

	static constexpr bool ShouldCollectJoinedItems() noexcept { return false; }

	RX_ALWAYS_INLINE void InitializeSortOrders() {
		// All further queries to this Join MUST have the same enableSortOrders flag.
		selectCtx_.preSelect.Result().enableSortOrders = selectCtx_.sortingContext.enableSortOrders;
	}

	RX_ALWAYS_INLINE void DisableBtreeIndexOptimization() { selectCtx_.preSelect.Result().btreeIndexOptimizationEnabled = false; }

	bool BuildPreSelect(SelectIteratorContainer& iterators, SortingEntries& sortBy, LogLevel logLevel, const PreSelectBuildData& data) {
		auto& preSelect = selectCtx_.preSelect.Result();
		if (auto sortFieldEntry = selectCtx_.sortingContext.sortFieldEntryIfOrdered(); sortFieldEntry) {
			preSelect.sortOrder = PreSelect::SortOrderContext{.index = sortFieldEntry->index, .sortingEntry = sortFieldEntry->data};
		}
		auto& preselectProps = preSelect.properties.emplace(
			std::min(static_cast<int64_t>(iterators.GetPlanningBudget()), static_cast<int64_t>(data.maxScanIterations)),
			data.maxIterationsIdSetPreSelect);
		assertrx_throw(preselectProps.maxIterationsIdSetPreSelect > PreSelect::MaxIterationsForValuesOptimization);
		if (preSelect.storedValuesOptStatus == PreSelect::ValuesOptimizationStatus::Enabled &&
			preselectProps.qresMaxIterations <= PreSelect::MaxIterationsForValuesOptimization) {
			preSelect.payload.template emplace<PreSelect::Values>(data.payloadType, data.tagsMatcher, data.nsName);
		} else {
			preselectProps.isLimitExceeded = (preselectProps.qresMaxIterations >= preselectProps.maxIterationsIdSetPreSelect);
			preselectProps.isUnorderedIndexSort =
				!preselectProps.isLimitExceeded && (selectCtx_.sortingContext.entries.size() && !selectCtx_.sortingContext.sortIndex());
			// Keep the iterators when the result is too large or the index cannot provide the requested order.
			if (preselectProps.isLimitExceeded || preselectProps.isUnorderedIndexSort || preSelect.btreeIndexOptimizationEnabled) {
				preSelect.payload.template emplace<SelectIteratorContainer>();
				std::get<SelectIteratorContainer>(preSelect.payload).Append(iterators.cbegin(), iterators.cend());
				if (logLevel >= LogInfo) [[unlikely]] {
					logFmt(LogInfo, "Built preResult (expected {} iterations) with {} iterators, q='{}'", preselectProps.qresMaxIterations,
						   iterators.Size(), selectCtx_.query.GetSQL());
				}
				return false;
			} else {  // Build pre-result as single IdSet
				preSelect.payload.template emplace<IdSetPlain>();
				// For building join pre-result always use ASC sort orders
				for (SortingEntry& se : sortBy) {
					se.desc = Desc_False;
				}
			}
		}
		return true;
	}

	RX_ALWAYS_INLINE void SetPreSelectValuesAfterSorting(std::span<const PayloadValue> items) {
		if (auto* values = std::get_if<PreSelect::Values>(&selectCtx_.preSelect.Result().payload)) {
			for (const auto& it : *values) {
				ItemRef& iref = it.GetItemRef();
				if (!iref.ValueInitialized()) {
					iref.SetValue(items[iref.Id().ToNumber()]);
				}
			}
		}
	}
};

template <>
class [[nodiscard]] SelectStrategy<JoinSelectCtx> : private SelectStrategyContract<JoinSelectCtx> {
	using Base = SelectStrategyContract<JoinSelectCtx>;

public:
	explicit SelectStrategy(JoinSelectCtx& selectCtx) noexcept : SelectStrategyContract(selectCtx) {}

	using Base::DisableBtreeIndexOptimization;
	using Base::SetPreSelectValuesAfterSorting;
	using Base::BuildSelectIteratorsOfIndexedFields;

	RX_ALWAYS_INLINE bool ShouldCollectJoinedItems() const noexcept { return selectCtx_.preSelect.Mode() == PreSelectMode::Execute; }

	RX_ALWAYS_INLINE void InitializeSortOrders() {
		// If sort orders are disabled in the current join query,
		// then the appropriate flag in preSelect query should also be disabled.
		// If this assertion fails, it's possible namespace is unlocked or
		// ns->sortOrdersFlag_ was reset under read lock!
		assertrx_throw(selectCtx_.sortingContext.enableSortOrders || !selectCtx_.preSelect.Result().enableSortOrders);
		selectCtx_.sortingContext.enableSortOrders = selectCtx_.preSelect.Result().enableSortOrders;
	}

	RX_ALWAYS_INLINE void FetchPreSelectResults(SelectIteratorContainer& dst) {
		assertrx_throw(selectCtx_.preSelect.Mode() == PreSelectMode::Execute || selectCtx_.preSelect.Mode() == PreSelectMode::ForInsertion);
		std::visit(overloaded{[&](const IdSetPlain& ids) {
								  SelectKeyResult res;
								  res.emplace_back(ids);
								  // Iterator Field Kind: Preselect IdSet -> None
								  std::ignore = dst.Append(
									  OpAnd, SelectIterator(std::move(res), IsDistinct_False, "-preresult", IndexValueType::NotSet));
							  },
							  [&](const SelectIteratorContainer& iterators) {
								  if (selectCtx_.preSelect.Mode() == PreSelectMode::Execute) {
									  dst.Append(iterators.begin(), iterators.end());
								  }
							  },
							  [](const PreSelect::Values&) { throw_as_assert; }},
				   selectCtx_.preSelect.Result().payload);
	}

	RX_ALWAYS_INLINE bool ExecutePreSelect(int maxIterations) {
		// Main sorting index must be the same during join preselect build and execution
		assertrx_throw(selectCtx_.preSelect.Result().sortOrder.index == selectCtx_.sortingContext.sortIndexIfOrdered());
		if (selectCtx_.preSelect.Mode() == PreSelectMode::ForInsertion &&
			maxIterations > int64_t(selectCtx_.preSelect.MainQueryMaxIterations()) * selectCtx_.preSelect.MainQueryMaxIterations()) {
			selectCtx_.preSelect.Reject();
			return false;
		}
		return true;
	}
};

template <>
class [[nodiscard]] SelectStrategy<MainSelectCtx> : private SelectStrategyContract<MainSelectCtx> {
	using Base = SelectStrategyContract<MainSelectCtx>;

public:
	explicit SelectStrategy(MainSelectCtx& selectCtx) noexcept : SelectStrategyContract(selectCtx) {}

	using Base::InitializeSortOrders;
	using Base::DisableBtreeIndexOptimization;
	using Base::FetchPreSelectResults;
	using Base::SetPreSelectValuesAfterSorting;
	using Base::ExecutePreSelect;
	using Base::ShouldCollectJoinedItems;

	RX_ALWAYS_INLINE void BuildSelectIteratorsOfIndexedFields(int& maxIterations, IsRanked isRanked, SelectIteratorContainer& iterators,
															  const RdxContext& rdxCtx, const FtFunction::Ptr& ftFunc) {
		if (!selectCtx_.sortingContext.isOptimizationEnabled() && !isRanked && maxIterations > kMinIterationsForInnerJoinOptimization) {
			for (size_t i = 0, size = iterators.Size(); i < size; i = iterators.Next(i)) {
				// for optimization use only isolated InnerJoin
				if (iterators.GetOperation(i) == OpAnd && iterators.IsJoinIterator(i) &&
					(iterators.Next(i) >= size || iterators.GetOperation(iterators.Next(i)) != OpOr)) {
					const JoinSelectIterator& it = iterators.Get<JoinSelectIterator>(i);
					assertrx_throw(selectCtx_.joinItemsProcessors.size() > it.joinIndex);
					ItemsProcessor& js = selectCtx_.joinItemsProcessors[it.joinIndex];
					js.BuildSelectIteratorsOfIndexedFields(&maxIterations, selectCtx_.sortingContext.sortId(), ftFunc, rdxCtx, iterators);
				}
			}
		}
	}

private:
	static constexpr int kMinIterationsForInnerJoinOptimization = 100;
};

}  // namespace reindexer::joins
