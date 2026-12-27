#pragma once

#include <algorithm>
#include <cmath>

#include "core/function/expression_ast.h"
#include "core/keyvalue/condition_comparison.h"
#include "tools/compare.h"

namespace reindexer::expressions {

inline ComparationResult CompareScalars(const ExprScalar& lhs, const ExprScalar& rhs) noexcept {
	if (lhs.empty() || rhs.empty() || (lhs.kind == ExprScalar::Kind::Double && std::isnan(lhs.d)) ||
		(rhs.kind == ExprScalar::Kind::Double && std::isnan(rhs.d))) [[unlikely]] {
		return ComparationResult::NotComparable;
	}
	if (lhs.kind == ExprScalar::Kind::Int && rhs.kind == ExprScalar::Kind::Int) {
		return compare(lhs.i, rhs.i);
	}
	if (lhs.kind == ExprScalar::Kind::Int) {
		return compare(lhs.i, rhs.d);
	}
	if (rhs.kind == ExprScalar::Kind::Int) {
		return compare(lhs.d, rhs.i);
	}
	return compare(lhs.d, rhs.d);
}

inline ComparationResult CompareVariants(const Variant& lhs, const Variant& rhs) {
	return (rhs.IsNullValue() || lhs.IsNullValue())
			   ? CompareForCondition<WithString::Yes, NotComparable::Return, kWhereCompareNullHandling>(lhs, rhs)
			   : CompareForCondition<WithString::Yes, NotComparable::Throw, kWhereCompareNullHandling>(lhs, rhs);
}

inline ComparationResult CompareScalarAndVariant(const ExprScalar& lhs, const Variant& rhs) {
	if (auto scalar = ExprScalar::TryFromVariant(rhs)) {
		return CompareScalars(lhs, *scalar);
	}
	return CompareVariants(lhs.ToVariant(), rhs);
}

inline ComparationResult CompareVariantAndScalar(const Variant& lhs, const ExprScalar& rhs) {
	if (auto scalar = ExprScalar::TryFromVariant(lhs)) {
		return CompareScalars(*scalar, rhs);
	}
	return CompareVariants(lhs, rhs.ToVariant());
}

inline ComparationResult CompareScalarAndFieldBound(const ExprScalar& lhs, const Variant& rhs) {
	if (auto scalar = ExprScalar::TryFromVariant(rhs)) {
		return CompareScalars(lhs, *scalar);
	}
	return CompareForCondition<WithString::Yes, NotComparable::Return, kWhereCompareNullHandling>(lhs.ToVariant(), rhs);
}

inline bool IsNullBound(const Variant& bound) noexcept { return bound.IsNullValue(); }
inline bool IsNullBound(const ExprScalar& bound) noexcept { return bound.empty(); }

inline bool MatchCondition(ComparationResult res, CondType cond) {
	switch (cond) {
		case CondEq:
		case CondSet:
		case CondAllSet:
			return res == ComparationResult::Eq;
		case CondLt:
			return res == ComparationResult::Lt;
		case CondLe:
			return res & ComparationResult::Le;
		case CondGt:
			return res == ComparationResult::Gt;
		case CondGe:
			return res & ComparationResult::Ge;
		case CondRange:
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

template <typename Range, typename Compare>
bool SatisfyScalarVsRange(const ExprScalar& left, CondType cond, const Range& right, Compare compare) {
	switch (cond) {
		case CondEq:
		case CondSet:
			return std::ranges::any_of(right, [&](const auto& rhs) { return compare(left, rhs) == ComparationResult::Eq; });
		case CondAllSet:
			return !right.empty() &&
				   std::ranges::all_of(right, [&](const auto& rhs) { return compare(left, rhs) == ComparationResult::Eq; });
		case CondLt:
		case CondLe:
		case CondGt:
		case CondGe:
			return std::ranges::any_of(right, [&](const auto& rhs) { return MatchCondition(compare(left, rhs), cond); });
		case CondRange:
			if (right.size() != 2 || IsNullBound(right[0]) || IsNullBound(right[1])) {
				return false;
			}
			return (compare(left, right[0]) & ComparationResult::Ge) && (compare(left, right[1]) & ComparationResult::Le);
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

template <typename Range, typename Compare>
bool SatisfyRangeVsScalar(const Range& left, CondType cond, const ExprScalar& right, Compare compare) {
	switch (cond) {
		case CondEq:
		case CondSet:
		case CondAllSet:
			return std::ranges::any_of(left, [&](const auto& lhs) { return compare(lhs, right) == ComparationResult::Eq; });
		case CondLt:
		case CondLe:
		case CondGt:
		case CondGe:
			return std::ranges::any_of(left, [&](const auto& lhs) { return MatchCondition(compare(lhs, right), cond); });
		case CondRange:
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

}  // namespace reindexer::expressions
