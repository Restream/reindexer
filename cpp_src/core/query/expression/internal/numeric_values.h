#pragma once

#include <algorithm>
#include "core/function/expression_ast.h"

namespace reindexer {

class QueryArithmeticEntry;

namespace expressions {

class [[nodiscard]] NumericValues {
public:
	static std::optional<NumericValues> Prepare(const VariantArray&, CondType);
	static std::optional<NumericValues> Prepare(const QueryArithmeticEntry&);
	size_t HeapSize() const noexcept { return scalars_.heap_size() + sortedInts_.capacity() * sizeof(int64_t); }
	bool Compare(ExprScalar) const;
	RX_ALWAYS_INLINE bool CompareInt(int64_t left) const {
		if (!allIntegers_) {
			return compareScalars(ExprScalar::FromInt(left));
		}
		switch (condition_) {
			case CondEq:
			case CondSet:
				return sortedInts_.empty() ? std::ranges::any_of(scalars_, [left](const ExprScalar& v) noexcept { return left == v.i; })
										   : std::ranges::binary_search(sortedInts_, left);
			case CondAllSet:
				return !scalars_.empty() && std::ranges::all_of(scalars_, [left](const ExprScalar& v) noexcept { return left == v.i; });
			case CondLt:
				return std::ranges::any_of(scalars_, [left](const ExprScalar& v) noexcept { return left < v.i; });
			case CondLe:
				return std::ranges::any_of(scalars_, [left](const ExprScalar& v) noexcept { return left <= v.i; });
			case CondGt:
				return std::ranges::any_of(scalars_, [left](const ExprScalar& v) noexcept { return left > v.i; });
			case CondGe:
				return std::ranges::any_of(scalars_, [left](const ExprScalar& v) noexcept { return left >= v.i; });
			case CondRange:
				return left >= scalars_[0].i && left <= scalars_[1].i;
			case CondAny:
			case CondEmpty:
			case CondLike:
			case CondDWithin:
			case CondKnn:
				break;
		}
		assertrx_throw(false);
		return false;
	}

private:
	explicit NumericValues(CondType condition) noexcept : condition_{condition} {}
	bool compareScalars(ExprScalar) const;

	CondType condition_;
	bool allIntegers_{true};
	h_vector<ExprScalar, 2> scalars_;
	std::vector<int64_t> sortedInts_;
};

}  // namespace expressions
}  // namespace reindexer
