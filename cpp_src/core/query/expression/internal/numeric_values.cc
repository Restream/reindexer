#include "numeric_values.h"

#include "core/query/condition_inversion.h"
#include "core/query/queryentry.h"
#include "numeric_comparison.h"

namespace reindexer::expressions {

std::optional<NumericValues> NumericValues::Prepare(const QueryArithmeticEntry& entry) {
	if (entry.GetLeftKind() == QueryArithmeticEntry::LeftKind::Arithmetic &&
		entry.GetRightKind() == QueryArithmeticEntry::RightKind::Values) {
		return Prepare(entry.Values(), entry.Condition());
	}
	if (entry.GetLeftKind() == QueryArithmeticEntry::LeftKind::Values &&
		entry.GetRightKind() == QueryArithmeticEntry::RightKind::Arithmetic) {
		return Prepare(entry.LeftValues(), InvertConditionWithScalarRhs(entry.Condition()));
	}
	return std::nullopt;
}

std::optional<NumericValues> NumericValues::Prepare(const VariantArray& values, CondType cond) {
	constexpr size_t kSortedInValuesThreshold = 16;
	NumericValues result{cond};
	result.scalars_.reserve(values.size());
	for (const Variant& value : values) {
		const auto scalar = ExprScalar::TryFromVariant(value);
		if (!scalar) {
			return std::nullopt;
		}
		result.scalars_.emplace_back(*scalar);
		result.allIntegers_ &= scalar->kind == ExprScalar::Kind::Int;
	}
	if (cond == CondSet && result.allIntegers_ && values.size() > kSortedInValuesThreshold) {
		result.sortedInts_.reserve(values.size());
		for (const auto& scalar : result.scalars_) {
			result.sortedInts_.push_back(scalar.i);
		}
		std::ranges::sort(result.sortedInts_);
		const auto duplicates = std::ranges::unique(result.sortedInts_);
		result.sortedInts_.erase(duplicates.begin(), duplicates.end());
	}
	return result;
}

bool NumericValues::Compare(ExprScalar value) const {
	if (value.empty()) {
		return false;
	}
	return value.kind == ExprScalar::Kind::Int ? CompareInt(value.i) : compareScalars(value);
}

bool NumericValues::compareScalars(ExprScalar value) const { return SatisfyScalarVsRange(value, condition_, scalars_, CompareScalars); }

}  // namespace reindexer::expressions
