#pragma once

#include <limits>
#include <type_traits>
#include "estl/comparation_result.h"
#include "tools/float_comparison.h"

namespace reindexer {

template <typename LHS, typename RHS>
RX_ALWAYS_INLINE constexpr std::enable_if_t<(std::is_integral_v<LHS> && std::is_integral_v<RHS>) ||
												(std::is_floating_point_v<LHS> && std::is_floating_point_v<RHS>),
											ComparationResult>
compare(LHS lhs, RHS rhs) noexcept {
	if (lhs < rhs) {
		return ComparationResult::Lt;
	} else if (lhs > rhs) {
		return ComparationResult::Gt;
	} else {
		return ComparationResult::Eq;
	}
}

template <typename LHS, typename RHS>
RX_ALWAYS_INLINE constexpr std::enable_if_t<std::is_integral_v<LHS> && std::is_floating_point_v<RHS>, ComparationResult> compare(
	LHS lhs, RHS rhs) noexcept {
	static_assert(std::numeric_limits<LHS>::radix == std::numeric_limits<RHS>::radix);
	static_assert(std::numeric_limits<RHS>::digits <= std::numeric_limits<long double>::digits);

	if constexpr (std::numeric_limits<LHS>::digits <= std::numeric_limits<RHS>::digits) {
		return compare(static_cast<RHS>(lhs), rhs);
	} else if constexpr (std::numeric_limits<RHS>::digits <= std::numeric_limits<double>::digits &&
						 std::numeric_limits<LHS>::digits <= std::numeric_limits<double>::digits) {
		return compare(static_cast<double>(lhs), static_cast<double>(rhs));
	} else if constexpr (std::numeric_limits<LHS>::digits <= std::numeric_limits<long double>::digits) {
		return compare(static_cast<long double>(lhs), static_cast<long double>(rhs));
	} else {
		const auto rounded = static_cast<long double>(lhs);
		if (!fp::ExactlyEqual(rounded, static_cast<long double>(rhs))) {
			return compare(rounded, rhs);
		}
		// Rounding the largest integers can produce 2^digits, just beyond the integer range.
		constexpr long double kUpperBound = static_cast<long double>(std::numeric_limits<LHS>::max() / 2 + 1) * 2;
		if (rounded >= kUpperBound) {
			return ComparationResult::Lt;
		}
		return compare(lhs, static_cast<LHS>(rounded));
	}
}

template <typename LHS, typename RHS>
RX_ALWAYS_INLINE constexpr std::enable_if_t<std::is_integral_v<RHS> && std::is_floating_point_v<LHS>, ComparationResult> compare(
	LHS lhs, RHS rhs) noexcept {
	return -compare(rhs, lhs);
}

}  // namespace reindexer
