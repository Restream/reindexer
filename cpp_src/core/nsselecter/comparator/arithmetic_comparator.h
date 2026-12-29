#pragma once

#include "const.h"
#include "core/function/expression_ast.h"
#include "core/id_type.h"
#include "core/keyvalue/variant.h"
#include "core/namespace/namespace_metadata_view.h"
#include "core/payload/payloadiface.h"
#include "core/payload/payloadtype.h"
#include "core/query/expression/internal/condition_evaluator.h"
#include "core/query/queryentry.h"

namespace reindexer {

/// Evaluates WHERE arithmetic operands via ExpressionAst and applies CondType comparison.
class [[nodiscard]] ArithmeticComparator {
public:
	ArithmeticComparator(QueryArithmeticEntry&& entry, PayloadType pt, NamespaceMetadataView metadata, std::optional<int64_t> nowNsec);

	static bool IsRowIndependent(const QueryArithmeticEntry& entry) noexcept;
	static bool EvaluateRowIndependent(QueryArithmeticEntry&& entry, NamespaceMetadataView metadata, std::optional<int64_t> nowNsec);

	RX_ALWAYS_INLINE bool Compare(const PayloadValue& pv, IdType /*rowId*/) {
		++totalCalls_;
		const ConstPayload item{pt_, pv};
		const bool matched = compare(item);
		if (matched) {
			++matchedCount_;
		}
		return matched;
	}

	int GetMatchedCount(bool invert) const noexcept {
		assertrx_dbg(totalCalls_ >= matchedCount_);
		return invert ? (totalCalls_ - matchedCount_) : matchedCount_;
	}

	double Cost(double expectedIterations) const noexcept {
		if (const auto* fields = bindings_.FlatArrayLenField(); bindings_.numericValues && fields) {
			if (const size_t paths = fields->Paths().size(); paths == 0) {
				return expectedIterations + 1.0;
			} else {
				return comparators::kNonIdxFieldComparatorCostMultiplier * expectedIterations + static_cast<double>(paths) + 1.0;
			}
		}
		return comparators::kNonIdxFieldComparatorCostMultiplier * expectedIterations + 1.0;
	}

	size_t ApproximateHeapSize() const noexcept {
		if (bindings_.numericValues) {
			return entry_.LeftValues().heap_size() + entry_.Values().heap_size() + bindings_.numericValues->HeapSize();
		}
		return entry_.LeftValues().HeldHeapSize() + entry_.Values().HeldHeapSize();
	}

	std::string ConditionStr() const;
	std::string Name() const& { return entry_.Dump(); }
	std::optional<int64_t> NowNsec() const noexcept {
		return nowTimes_ ? std::optional{(*nowTimes_)[static_cast<size_t>(TimeUnit::nsec)]} : std::nullopt;
	}
	std::string Dump() const& { return Name() + ' ' + ConditionStr(); }

	reindexer::IsDistinct IsDistinct() const noexcept { return IsDistinct_False; }
	void ExcludeDistinctValues(const PayloadValue&, IdType) const noexcept {}

private:
	RX_ALWAYS_INLINE bool compare(const ConstPayload& item) const {
		return bindings_.Evaluate(entry_, item, exprScratch_, fieldValuesScratch_, nowTimes_ ? &*nowTimes_ : nullptr);
	}

	QueryArithmeticEntry entry_;
	ArithmeticConditionBindings bindings_;
	PayloadType pt_;
	std::optional<NowTimes> nowTimes_;
	mutable VariantArray fieldValuesScratch_;
	mutable VariantArray exprScratch_;
	int totalCalls_ = 0;
	int matchedCount_ = 0;
};

}  // namespace reindexer
