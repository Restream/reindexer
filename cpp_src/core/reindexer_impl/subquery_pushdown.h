#pragma once

#include <optional>
#include <span>
#include "core/type_consts.h"

namespace reindexer {

class ConstQueryImpl;
class Index;
class IsIndexed;
class KeyValueType;
class SubQueryEntry;
class VariantArray;
struct CollateOpts;

// Moves a condition on the values selected by a subquery into this subquery, if the index gives the same result as comparing the values
namespace subquery_pushdown {

// Converts numbers compared with a string index to strings
void NormalizeValuesForIndex(SubQueryEntry& entry, const Index* index, std::span<const KeyValueType> compositeTypes);
// Removes NULLs from the values of the entry. Returns true if there was at least one
bool ExtractComparedNulls(SubQueryEntry& entry);
// Compares the values after ExtractComparedNulls. NULL in subqueryValues marks an item with an empty value
bool ApplyNullComparison(const SubQueryEntry& entry, const VariantArray& subqueryValues, const CollateOpts& collate, IsIndexed isIndexed);
bool IsConditionPushable(ConstQueryImpl subQuery, const SubQueryEntry& entry, bool nullComparison);
bool IsIndexPushable(const Index& index, CondType cond);
// Returns std::nullopt and keeps the values of the entry, if some value cannot be converted to the index type without loss
std::optional<VariantArray> TryTakePushedValues(SubQueryEntry& entry, const Index* index, std::span<const KeyValueType> compositeTypes);

}  // namespace subquery_pushdown

}  // namespace reindexer
