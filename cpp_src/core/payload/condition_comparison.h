#pragma once

#include <algorithm>
#include "core/keyvalue/condition_comparison.h"
#include "payloadiface.h"

namespace reindexer {

namespace condition_comparison_detail {

inline bool FieldMayHaveNaN(const PayloadTypeImpl& type, FieldsSet::Field field) noexcept {
	const auto* index = field.TryIndex();
	if (!index) {
		return true;
	}
	const auto fieldType = type.Field(*index).Type();
	return fieldType.Is<KeyValueType::Double>() || fieldType.Is<KeyValueType::Float>();
}

inline void GetFieldValues(const ConstPayload& payload, FieldsSet::Field field, VariantArray& values) {
	if (const auto* index = field.TryIndex()) {
		payload.Get(*index, values);
		return;
	}
	payload.GetByJsonPath(field.GetPath(), values, KeyValueType::Undefined{});
	if (values.empty()) {
		values.Clear();
		values.emplace_back();
	}
}

inline bool ContainsNaN(const Variant& value) {
	if (IsNaN(value)) {
		return true;
	}
	if (value.Type().Is<KeyValueType::Tuple>()) {
		const auto values = value.As<VariantArray>();
		return std::any_of(values.begin(), values.end(), ContainsNaN);
	}
	return false;
}

}  // namespace condition_comparison_detail

template <NullsHandling nullsHandling = kWhereCompareNullHandling>
ComparationResult ComparePayloadsForCondition(const ConstPayload& lhs, const ConstPayload& rhs, const FieldsSet& fields,
											  const CollateOpts& collate = CollateOpts{}) {
	for (const auto field : fields) {
		VariantArray left, right;
		condition_comparison_detail::GetFieldValues(lhs, field, left);
		condition_comparison_detail::GetFieldValues(rhs, field, right);
		const bool byJsonPath = field.Type() == FieldsSet::Field::Kind::JsonPath;
		const size_t length = std::min(left.size(), right.size());
		for (size_t i = 0; i < length; ++i) {
			const auto result = byJsonPath
									? CompareForCondition<WithString::Yes, NotComparable::Return, nullsHandling>(left[i], right[i], collate)
									: CompareForCondition<WithString::No, NotComparable::Return, nullsHandling>(left[i], right[i], collate);
			if (result != ComparationResult::Eq) {
				return result;
			}
		}
		if (left.size() != right.size()) {
			return left.size() < right.size() ? ComparationResult::Lt : ComparationResult::Gt;
		}
	}
	return ComparationResult::Eq;
}

inline bool PayloadMayHaveNaN(const PayloadType& type, const FieldsSet& fields) noexcept {
	return std::any_of(fields.begin(), fields.end(), [&type](FieldsSet::Field field) noexcept {
		return condition_comparison_detail::FieldMayHaveNaN(*type.get(), field);
	});
}

inline bool PayloadHasNaN(const ConstPayload& payload, const FieldsSet& fields) {
	for (const auto field : fields) {
		if (!condition_comparison_detail::FieldMayHaveNaN(payload.Type(), field)) {
			continue;
		}
		VariantArray values;
		condition_comparison_detail::GetFieldValues(payload, field, values);
		if (std::any_of(values.begin(), values.end(), condition_comparison_detail::ContainsNaN)) {
			return true;
		}
	}
	return false;
}

}  // namespace reindexer
