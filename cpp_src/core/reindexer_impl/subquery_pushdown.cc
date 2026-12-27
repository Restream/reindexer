#include "subquery_pushdown.h"
#include <algorithm>
#include <cmath>
#include "core/index/index.h"
#include "core/query/query_impl.h"
#include "tools/assertrx.h"

namespace reindexer::subquery_pushdown {

namespace {

bool isEquality(CondType cond) noexcept { return cond == CondEq || cond == CondSet || cond == CondAllSet; }

std::optional<Variant> tryConvertLossless(const Variant& value, KeyValueType type) {
	auto converted = value.tryConvert(type);
	if (converted &&
		value.RelaxCompare<WithString::Yes, NotComparable::Return, kDefaultNullsHandling>(*converted) != ComparationResult::Eq) {
		return std::nullopt;
	}
	return converted;
}

std::optional<Variant> tryConvertToNumeric(const Variant& value, KeyValueType type) {
	const auto valueType = value.Type();
	if (valueType.IsNumeric()) {
		const auto asDouble = value.As<double>();
		if (!std::isfinite(asDouble)) {
			return std::nullopt;
		}
		if (type.Is<KeyValueType::Int64>() && valueType.IsOneOf<KeyValueType::Float, KeyValueType::Double>() &&
			(asDouble < -0x1p63 || asDouble >= 0x1p63)) {
			return std::nullopt;
		}
	}
	auto converted = tryConvertLossless(value, type);
	if (converted && type.IsOneOf<KeyValueType::Float, KeyValueType::Double>() && !std::isfinite(converted->As<double>())) {
		return std::nullopt;
	}
	return converted;
}

std::optional<Variant> tryConvertToUuid(const Variant& value) {
	if (value.Type().Is<KeyValueType::Uuid>()) {
		return value;
	}
	if (!value.Type().Is<KeyValueType::String>()) {
		return std::nullopt;
	}
	const auto uuid = Uuid::TryParse(value.As<p_string>());
	return uuid ? std::optional<Variant>{*uuid} : std::nullopt;
}

std::optional<Variant> tryConvertValueToType(const Variant& value, KeyValueType type) {
	const bool isString = value.Type().Is<KeyValueType::String>();
	if (type.Is<KeyValueType::String>()) {
		return isString ? std::optional<Variant>{value} : std::nullopt;
	}
	if (type.Is<KeyValueType::Uuid>()) {
		return tryConvertToUuid(value);
	}
	if (!isString && !value.Type().IsNumeric()) {
		return std::nullopt;
	}
	if (type.Is<KeyValueType::Bool>()) {
		return tryConvertLossless(value, type);
	}
	if (type.IsOneOf<KeyValueType::Int, KeyValueType::Int64, KeyValueType::Double, KeyValueType::Float>()) {
		return tryConvertToNumeric(value, type);
	}
	return std::nullopt;
}

std::optional<Variant> tryConvertCompositeValue(const Variant& value, std::span<const KeyValueType> fieldTypes) {
	VariantArray components = value.Type().Is<KeyValueType::Tuple>() ? value.getCompositeValues() : VariantArray{value};
	if (components.size() != fieldTypes.size()) {
		return std::nullopt;
	}
	for (size_t i = 0; i < components.size(); ++i) {
		auto converted = tryConvertValueToType(components[i], fieldTypes[i]);
		if (!converted) {
			return std::nullopt;
		}
		components[i] = std::move(*converted);
	}
	return Variant{components};
}

std::optional<VariantArray> tryConvertEach(const VariantArray& values, const auto& tryConvertValue) {
	VariantArray convertedValues;
	convertedValues.reserve(values.size());
	for (const Variant& value : values) {
		auto converted = tryConvertValue(value);
		if (!converted) {
			return std::nullopt;
		}
		convertedValues.emplace_back(std::move(*converted));
	}
	return convertedValues;
}

std::optional<Variant> tryConvertNumberToString(const Variant& value, KeyValueType fieldType) {
	if (!fieldType.Is<KeyValueType::String>() || !value.Type().IsNumeric()) {
		return std::nullopt;
	}
	return value.tryConvert(KeyValueType::String{});
}

std::optional<Variant> tryNormalizeCompositeValue(const Variant& value, std::span<const KeyValueType> fieldTypes) {
	if (!value.Type().Is<KeyValueType::Tuple>()) {
		return fieldTypes.size() == 1 ? tryConvertNumberToString(value, fieldTypes[0]) : std::nullopt;
	}
	VariantArray components = value.getCompositeValues();
	if (components.size() != fieldTypes.size()) {
		return std::nullopt;
	}
	bool changed = components.size() == 1;
	for (size_t i = 0; i < components.size(); ++i) {
		if (auto converted = tryConvertNumberToString(components[i], fieldTypes[i])) {
			components[i] = std::move(*converted);
			changed = true;
		}
	}
	if (!changed) {
		return std::nullopt;
	}
	return components.size() == 1 ? std::move(components[0]) : Variant{components};
}

}  // namespace

void NormalizeValuesForIndex(SubQueryEntry& entry, const Index* index, std::span<const KeyValueType> compositeTypes) {
	if (!index) {
		return;
	}
	const bool isComposite = IsComposite(index->Type());
	for (size_t i = 0; i < entry.Values().size(); ++i) {
		const Variant& value = entry.Values()[i];
		auto normalized =
			isComposite ? tryNormalizeCompositeValue(value, compositeTypes) : tryConvertNumberToString(value, index->SelectKeyType());
		if (normalized) {
			entry.ReplaceValue(i, std::move(*normalized));
		}
	}
}

bool ExtractComparedNulls(SubQueryEntry& entry) {
	return entry.GetSubqueryType() == SubQueryEntry::SubQueryType::Left && isEquality(entry.Condition()) && entry.RemoveNullValues();
}

bool ApplyNullComparison(const SubQueryEntry& entry, const VariantArray& subqueryValues, const CollateOpts& collate, IsIndexed isIndexed) {
	const bool allSet = entry.Condition() == CondAllSet;
	const bool hasEmpty = std::ranges::any_of(subqueryValues, [](const Variant& v) noexcept { return v.IsNullValue(); });
	if (hasEmpty && !allSet) {
		return true;
	}
	if (entry.Values().empty()) {
		return hasEmpty;
	}
	return entry.ApplySubqueryValues(subqueryValues, collate, isIndexed) && (hasEmpty || !allSet);
}

bool IsConditionPushable(ConstQueryImpl subQuery, const SubQueryEntry& entry, bool nullComparison) {
	if (entry.GetSubqueryType() != SubQueryEntry::SubQueryType::Left || subQuery.HasLimit() || subQuery.HasOffset() ||
		subQuery.Entries().ContainsKnnCondition() || !subQuery.Aggregations().empty()) {
		return false;
	}
	switch (entry.Condition()) {
		case CondEq:
		case CondSet:
		case CondLt:
		case CondLe:
		case CondGt:
		case CondGe:
		case CondRange:
		case CondDWithin:
		case CondLike:
			return true;
		case CondAllSet:
			return nullComparison ? entry.Values().empty() : entry.Values().size() == 1;
		case CondAny:
		case CondEmpty:
		case CondKnn:
			break;
	}
	return false;
}

bool IsIndexPushable(const Index& index, CondType cond) {
	if (index.IsFulltext() || (cond == CondDWithin) != (index.Type() == IndexRTree)) {
		return false;
	}
	const KeyValueType keyType = index.SelectKeyType();
	if (cond == CondLike && !keyType.Is<KeyValueType::String>()) {
		return false;
	}
	if (IsComposite(index.Type())) {
		assertrx_dbg(std::all_of(index.Fields().begin(), index.Fields().end(), [&index](const auto field) {
			const auto* fieldIdx = field.TryIndex();
			return fieldIdx && !index.GetPayloadType().Field(*fieldIdx).IsArray();
		}));
		return index.Opts().collateOpts_.mode == CollateNone || isEquality(cond);
	}
	return isEquality(cond) || !keyType.IsOneOf<KeyValueType::Uuid, KeyValueType::Bool>();
}

std::optional<VariantArray> TryTakePushedValues(SubQueryEntry& entry, const Index* index, std::span<const KeyValueType> compositeTypes) {
	if (entry.Condition() == CondDWithin) {
		return std::move(entry).Values();
	}
	if (index && IsComposite(index->Type())) {
		return tryConvertEach(entry.Values(), [&](const Variant& v) { return tryConvertCompositeValue(v, compositeTypes); });
	}
	const bool isString = index && index->SelectKeyType().Is<KeyValueType::String>();
	if (index && !isString) {
		return tryConvertEach(entry.Values(), [type = index->SelectKeyType()](const Variant& v) { return tryConvertValueToType(v, type); });
	}
	const bool acceptable = std::ranges::all_of(entry.Values(), [isString](const Variant& v) {
		return v.Type().Is<KeyValueType::String>() || (!isString && v.Type().IsNumeric());
	});
	if (!acceptable) {
		return std::nullopt;
	}
	return std::move(entry).Values();
}

}  // namespace reindexer::subquery_pushdown
