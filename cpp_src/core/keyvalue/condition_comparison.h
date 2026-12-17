#pragma once

#include <cmath>
#include "tools/compare.h"
#include "variant.h"

namespace reindexer {

namespace condition_comparison_detail {

RX_ALWAYS_INLINE bool IsScalarNaN(const Variant& value, KeyValueType type) noexcept {
	return (type.Is<KeyValueType::Double>() && std::isnan(static_cast<double>(value))) ||
		   (type.Is<KeyValueType::Float>() && std::isnan(static_cast<float>(value)));
}

template <WithString withString, NotComparable notComparable, NullsHandling nullsHandling>
ComparationResult CompareForConditionImpl(const Variant& lhs, const Variant& rhs, KeyValueType lhsType, KeyValueType rhsType,
										  const CollateOpts& collate) {
	if (IsScalarNaN(lhs, lhsType) || IsScalarNaN(rhs, rhsType)) [[unlikely]] {
		return ComparationResult::NotComparable;
	}
	if (lhsType.Is<KeyValueType::Tuple>() && rhsType.Is<KeyValueType::Tuple>()) {
		const auto left = lhs.As<VariantArray>();
		const auto right = rhs.As<VariantArray>();
		auto l = left.cbegin();
		auto r = right.cbegin();
		for (; l != left.cend() && r != right.cend(); ++l, ++r) {
			const auto result = CompareForCondition<withString, notComparable, nullsHandling>(*l, *r, collate);
			if (result != ComparationResult::Eq) {
				return result;
			}
		}
		return l == left.cend() ? (r == right.cend() ? ComparationResult::Eq : ComparationResult::Lt) : ComparationResult::Gt;
	}
	return lhs.RelaxCompare<withString, notComparable, nullsHandling>(rhs, collate);
}

}  // namespace condition_comparison_detail

RX_ALWAYS_INLINE bool IsNaN(const Variant& value) noexcept { return condition_comparison_detail::IsScalarNaN(value, value.Type()); }

// Compare values for WHERE and JOIN ON conditions, not for sorting or ordering index keys.
// Float/double NaN is NotComparable; string conversion, incompatible types and NULL follow the template policies.
// Tuples are compared lexicographically: an earlier unequal component may determine the result before a NaN.
// Array matching and the semantics of individual conditions (IN, ALLSET, NOT, etc.) remain in the caller.
template <WithString withString, NotComparable notComparable, NullsHandling nullsHandling>
RX_ALWAYS_INLINE ComparationResult CompareForCondition(const Variant& lhs, const Variant& rhs, const CollateOpts& collate) {
	const auto lhsType = lhs.Type();
	const auto rhsType = rhs.Type();
	if (lhsType.IsSame(rhsType)) {
		// Inlined hotpath for joins
		if (lhsType.Is<KeyValueType::Int>()) {
			return compare(lhs.variant_.value_int, rhs.variant_.value_int);
		}
		if (lhsType.Is<KeyValueType::Int64>()) {
			return compare(lhs.variant_.value_int64, rhs.variant_.value_int64);
		}
	}
	return condition_comparison_detail::CompareForConditionImpl<withString, notComparable, nullsHandling>(lhs, rhs, lhsType, rhsType,
																										  collate);
}

template <NotComparable notComparable>
struct [[nodiscard]] ConditionComparator {
	static bool equal(const Variant& lhs, const Variant& rhs) {
		return CompareForCondition<WithString::Yes, notComparable, kDefaultNullsHandling>(lhs, rhs) == ComparationResult::Eq;
	}
};

}  // namespace reindexer
