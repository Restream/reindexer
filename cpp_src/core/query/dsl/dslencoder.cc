#include "dslencoder.h"

#include "core/cjson/jsonbuilder.h"
#include "core/keyvalue/p_string.h"
#include "core/query/query_impl.h"
#include "core/queryresults/aggregationresult.h"
#include "core/type_consts_helpers.h"
#include "vendor/frozen/unordered_map.h"

namespace reindexer {

using namespace std::string_view_literals;

namespace dsl {

constexpr static auto kJoinTypes =
	frozen::make_unordered_map<JoinType, std::string_view>({{InnerJoin, "inner"sv}, {LeftJoin, "left"sv}, {OrInnerJoin, "orinner"sv}});

constexpr static auto kCondMap = frozen::make_unordered_map<CondType, std::string_view>({
	{CondAny, "any"sv},
	{CondEq, "eq"sv},
	{CondLt, "lt"sv},
	{CondLe, "le"sv},
	{CondGt, "gt"sv},
	{CondGe, "ge"sv},
	{CondRange, "range"sv},
	{CondSet, "set"sv},
	{CondAllSet, "allset"sv},
	{CondEmpty, "empty"sv},
	{CondLike, "like"sv},
	{CondDWithin, "dwithin"sv},
	{CondKnn, "knn"sv},
});

constexpr static auto kOpMap = frozen::make_unordered_map<OpType, std::string_view>({{OpOr, "or"sv}, {OpAnd, "and"sv}, {OpNot, "not"sv}});

constexpr static auto kReqTotalValues = frozen::make_unordered_map<CalcTotalMode, std::string_view>(
	{{ModeNoTotal, "disabled"sv}, {ModeAccurateTotal, "enabled"sv}, {ModeCachedTotal, "cached"sv}});

enum class [[nodiscard]] QueryScope { Main, Subquery };

constexpr static auto kExpressionTypeMap = frozen::make_unordered_map<ExpressionType, std::string_view>({
	{ExpressionType::ExpressionTypeField, "field"sv},
	{ExpressionType::ExpressionTypeExpression, "expression"sv},
	{ExpressionType::ExpressionTypeValues, "values"sv},
	{ExpressionType::ExpressionTypeSubQuery, "subquery"sv},
});

template <typename T, size_t N>
std::string_view get(const frozen::unordered_map<T, std::string_view, N>& m, const T& key) {
	auto it = m.find(key);
	if (it != m.end()) {
		return it->second;
	}
	assertrx(it != m.end());
	return std::string_view();
}

static void encodeSorting(const SortingEntries& sortingEntries, JsonBuilder& builder, const VariantArray& forcedSortOrders) {
	auto arrNode = builder.Array("sort"sv);

	for (size_t i = 0, s = sortingEntries.size(); i < s; ++i) {
		const SortingEntry& sortingEntry = sortingEntries[i];
		auto obj = arrNode.Object();
		obj.Put("field"sv, sortingEntry.expression);
		obj.Put("desc"sv, *sortingEntry.desc);
		if (i == 0 && !forcedSortOrders.empty()) {
			obj.Array("values"sv, std::span<const Variant>(forcedSortOrders));
		}
	}
}

static void encodeSingleJoinQuery(ConstJoinedQueryImpl joinQuery, JsonBuilder& builder);

static void encodeJoins(ConstQueryImpl query, JsonBuilder& builder) {
	for (const auto& joinQuery : query.JoinQueries()) {
		if (JoinedImpl(joinQuery).GetJoinType() == LeftJoin) {
			auto node = builder.Object();
			encodeSingleJoinQuery(JoinedImpl(joinQuery), node);
		}
	}
}

static void encodeEqualPositions(const EqualPositions_t& equalPositions, JsonBuilder& builder) {
	if (equalPositions.empty()) {
		return;
	}
	auto node = builder.Object();
	auto epNodePositions = node.Array("equal_positions"sv);
	for (const auto& eqPos : equalPositions) {
		auto epNodePosition = epNodePositions.Object(std::string_view());
		auto epNodePositionArr = epNodePosition.Array("positions"sv);
		for (const auto& field : eqPos) {
			epNodePositionArr.Put(TagName::Empty(), field);
		}
	}
}

static void encodeFilters(ConstQueryImpl query, JsonBuilder& builder) {
	auto arrNode = builder.Array("filters"sv);
	query.Entries().ToDsl(*query, arrNode);
	encodeJoins(query, arrNode);
	encodeEqualPositions(query.Entries().equalPositions, arrNode);
}

static void toDsl(ConstQueryImpl query, QueryScope scope, JsonBuilder& builder);

static void encodeMergedQueries(ConstQueryImpl query, JsonBuilder& builder) {
	auto arrNode = builder.Array("merge_queries"sv);

	for (const auto& mq : query.MergeQueries()) {
		auto node = arrNode.Object();
		toDsl(Impl(mq), QueryScope::Main, node);
	}
}

static void encodeSelectFilter(const FieldsNamesFilter& filter, JsonBuilder& builder) {
	auto arrNode = builder.Array("select_filter"sv);
	if (filter.Empty()) {
		return;
	}
	if (filter.AllRegularFields() && !filter.OnlyAllRegularFields()) {
		arrNode.Put(TagName::Empty(), FieldsNamesFilter::kAllRegularFieldsName);
	}
	for (const auto& str : filter.Fields()) {
		arrNode.Put(TagName::Empty(), str);
	}
	if (filter.AllVectorFields()) {
		arrNode.Put(TagName::Empty(), FieldsNamesFilter::kAllVectorFieldsName);
	}
}

static void encodeSelectFunctions(ConstQueryImpl query, JsonBuilder& builder) {
	auto arrNode = builder.Array("select_functions"sv);
	for (auto& str : query.SelectFunctions()) {
		arrNode.Put(TagName::Empty(), str);
	}
}

static void encodeAggregationFunctions(ConstQueryImpl query, JsonBuilder& builder) {
	auto arrNode = builder.Array("aggregations"sv);

	for (const auto& entry : query.Aggregations()) {
		auto aggNode = arrNode.Object();
		aggNode.Put("type"sv, AggTypeToStr(entry.Type()));
		switch (entry.Type()) {
			case AggDistinct:
			case AggFacet:
				encodeSorting(entry.Sorting(), aggNode, {});
			case AggSum:
			case AggAvg:
			case AggMin:
			case AggMax:
			case AggCount:
			case AggCountCached:
			case AggUnknown:
			default:
				break;
		}

		if (entry.Limit() != QueryEntry::kDefaultLimit) {
			aggNode.Put("limit"sv, entry.Limit());
		}
		if (entry.Offset() != QueryEntry::kDefaultOffset) {
			aggNode.Put("offset"sv, entry.Offset());
		}
		auto fldNode = aggNode.Array("fields"sv);
		for (const auto& field : entry.Fields()) {
			fldNode.Put(TagName::Empty(), field);
		}
	}
}

static void encodeJoinEntry(const QueryJoinEntry& joinEntry, JsonBuilder& builder) {
	builder.Put("op"sv, get(kOpMap, joinEntry.Operation()));
	builder.Put("left_field"sv, joinEntry.LeftFieldName());
	builder.Put("right_field"sv, joinEntry.RightFieldName());
	builder.Put("cond"sv, get(kCondMap, joinEntry.Condition()));
}

static void encodeSingleJoinQuery(ConstJoinedQueryImpl joinQuery, JsonBuilder& builder) {
	auto node = builder.Object("join_query"sv);

	ConstQueryImpl joinQueryImpl = Impl(*joinQuery);
	node.Put("type"sv, get(kJoinTypes, joinQuery.GetJoinType()));
	node.Put("namespace"sv, joinQueryImpl.NsName());
	node.Put("limit"sv, joinQueryImpl.Limit());
	node.Put("offset"sv, joinQueryImpl.Offset());

	encodeFilters(joinQueryImpl, node);
	encodeSorting(joinQueryImpl.GetSortingEntries(), node, joinQueryImpl.ForcedSortOrder());

	auto arr1 = node.Array("on"sv);

	for (auto& joinEntry : joinQuery.JoinEntries()) {
		auto obj1 = arr1.Object();
		encodeJoinEntry(joinEntry, obj1);
	}
	arr1.End();	 // Close array

	encodeSelectFilter(joinQueryImpl.SelectFilters(), node);
}

static void putValues(JsonBuilder& builder, const VariantArray& values) {
	if (values.empty()) {
		return;
	} else if (values.size() > 1 || values[0].Type().Is<KeyValueType::Tuple>() || values[0].IsNullValue()) {
		auto arrNode = builder.Array("value"sv);
		for (const Variant& kv : values) {
			arrNode.Put(TagName::Empty(), kv);
		}
	} else {
		builder.Put("value"sv, values[0]);
	}
}

void putExpressionValue(ExpressionType type, std::string_view expr, JsonBuilder& builder) {
	if (type == ExpressionTypeField) {
		builder.Put("value"sv, expr);
	}
}

void putExpressionValue(ExpressionType type, const QueryEntry& expr, JsonBuilder& builder) {
	if (type == ExpressionTypeField) {
		builder.Put("value"sv, expr.FieldName());
	} else if (type == ExpressionTypeValues) {
		putValues(builder, expr.Values());
	}
}

void putExpressionValue(ExpressionType type, const QueryFunctionEntry& expr, JsonBuilder& builder) {
	if (type == ExpressionTypeExpression) {
		builder.Put("value"sv, expr.Function().ToString());
	} else if (type == ExpressionTypeField) {
		builder.Put("value"sv, expr.ComparisonField().FieldName());
	} else if (type == ExpressionTypeValues) {
		putValues(builder, expr.Values());
	}
}

template <typename Expression>
static void encodeExpression(ExpressionType type, const Expression& expr, JsonBuilder& builder) {
	builder.Put("type"sv, get(kExpressionTypeMap, type));
	putExpressionValue(type, expr, builder);
}

template <typename Expression>
static void encodeLeftExpression(ExpressionType type, const Expression& expr, JsonBuilder& builder) {
	auto expression = builder.Object("left_expression");
	encodeExpression(type, expr, expression);
}

template <typename Expression>
static void encodeRightExpression(ExpressionType type, const Expression& expr, JsonBuilder& builder) {
	auto expression = builder.Object("right_expression");
	encodeExpression(type, expr, expression);
}

static void encodeFilter(const QueryEntry& qentry, JsonBuilder& builder) {
	if (qentry.Distinct()) {
		return;
	}
	builder.Put("cond"sv, get(kCondMap, CondType(qentry.Condition())));
	encodeLeftExpression(ExpressionTypeField, qentry, builder);
	encodeRightExpression(ExpressionTypeValues, qentry, builder);
}

static void encodeFilter(const QueryFunctionEntry& qentry, JsonBuilder& builder) {
	builder.Put("cond"sv, get(kCondMap, CondType(qentry.Condition())));
	const FunctionType type{qentry.Function().Type()};
	switch (type) {
		case FunctionType::FunctionNow:
		case FunctionType::FunctionSerial:
			encodeLeftExpression(ExpressionTypeField, qentry, builder);
			encodeRightExpression(ExpressionTypeExpression, qentry, builder);
			break;
		case FunctionType::FunctionFlatArrayLen:
			encodeLeftExpression(ExpressionTypeExpression, qentry, builder);
			encodeRightExpression(ExpressionTypeValues, qentry, builder);
			break;
		default:
			throw Error{errLogic, "Function type={} is not supported in DSL", int(type)};
	}
}

static void encodeFilter(const QueryArithmeticEntry& qentry, JsonBuilder& builder) {
	builder.Put("cond"sv, get(kCondMap, CondType(qentry.Condition())));
	{
		auto expression = builder.Object("left_expression");
		switch (qentry.GetLeftKind()) {
			case QueryArithmeticEntry::LeftKind::Field:
				expression.Put("type"sv, get(kExpressionTypeMap, ExpressionTypeField));
				expression.Put("value"sv, qentry.LeftField().FieldName());
				break;
			case QueryArithmeticEntry::LeftKind::Arithmetic:
				expression.Put("type"sv, get(kExpressionTypeMap, ExpressionTypeExpression));
				expression.Put("value"sv, qentry.LeftExpr().Dump());
				break;
			case QueryArithmeticEntry::LeftKind::Values:
				expression.Put("type"sv, get(kExpressionTypeMap, ExpressionTypeValues));
				putValues(expression, qentry.LeftValues());
				break;
		}
	}
	{
		auto expression = builder.Object("right_expression");
		switch (qentry.GetRightKind()) {
			case QueryArithmeticEntry::RightKind::Values:
				expression.Put("type"sv, get(kExpressionTypeMap, ExpressionTypeValues));
				putValues(expression, qentry.Values());
				break;
			case QueryArithmeticEntry::RightKind::Field:
				expression.Put("type"sv, get(kExpressionTypeMap, ExpressionTypeField));
				expression.Put("value"sv, qentry.RightField().FieldName());
				break;
			case QueryArithmeticEntry::RightKind::Arithmetic:
				expression.Put("type"sv, get(kExpressionTypeMap, ExpressionTypeExpression));
				expression.Put("value"sv, qentry.RightExpr().Dump());
				break;
		}
	}
}

static void encodeDropFields(ConstQueryImpl query, JsonBuilder& builder) {
	auto dropFields = builder.Array("drop_fields"sv);
	for (const UpdateEntry& updateEntry : query.UpdateFields()) {
		if (updateEntry.Mode() == FieldModeDrop) {
			dropFields.Put(TagName::Empty(), updateEntry.Column());
		}
	}
}

static void encodeUpdateFields(ConstQueryImpl query, JsonBuilder& builder) {
	auto updateFields = builder.Array("update_fields"sv);
	for (const UpdateEntry& updateEntry : query.UpdateFields()) {
		if (updateEntry.Mode() == FieldModeSet || updateEntry.Mode() == FieldModeSetJson) {
			bool isObject = (updateEntry.Mode() == FieldModeSetJson);
			auto field = updateFields.Object();
			if (isObject) {
				field.Put("type"sv, "object"sv);
			} else if (updateEntry.IsExpression()) {
				field.Put("type"sv, "expression"sv);
			} else {
				field.Put("type"sv, "value"sv);
			}
			field.Put("name"sv, updateEntry.Column());
			field.Put("is_array"sv, updateEntry.Values().IsArrayValue());
			auto values = field.Array("values"sv);
			for (const Variant& v : updateEntry.Values()) {
				if (isObject) {
					values.Json(p_string(v));
				} else {
					values.Put(TagName::Empty(), v);
				}
			}
		}
	}
}

static void toDsl(ConstQueryImpl query, QueryScope scope, JsonBuilder& builder) {
	switch (query.Type()) {
		case QueryType::QuerySelect: {
			builder.Put("namespace"sv, query.NsName());
			builder.Put("limit"sv, query.Limit());
			builder.Put("offset"sv, query.Offset());
			builder.Put("req_total"sv, get(kReqTotalValues, query.CalcTotal()));
			if (scope != QueryScope::Subquery) {
				builder.Put("explain"sv, query.NeedExplain());
				if (query.IsLocal()) {
					builder.Put("local"sv, true);
				}
				builder.Put("type"sv, "select"sv);
				auto strictMode = strictModeToString(query.GetStrictMode());
				if (!strictMode.empty()) {
					builder.Put("strict_mode"sv, strictMode);
				}
				builder.Put("select_with_rank"sv, query.IsWithRank());
			}

			encodeSelectFilter(query.SelectFilters(), builder);
			if (scope != QueryScope::Subquery) {
				encodeSelectFunctions(query, builder);
			}
			encodeSorting(query.GetSortingEntries(), builder, query.ForcedSortOrder());
			encodeFilters(query, builder);
			if (scope != QueryScope::Subquery) {
				encodeMergedQueries(query, builder);
			}
			encodeAggregationFunctions(query, builder);
			break;
		}
		case QueryType::QueryUpdate: {
			builder.Put("namespace"sv, query.NsName());
			builder.Put("explain"sv, query.NeedExplain());
			builder.Put("type"sv, "update"sv);
			encodeSelectFilter(query.SelectFilters(), builder);
			encodeFilters(query, builder);
			bool withDropEntries = false, withUpdateEntries = false;
			for (const UpdateEntry& updateEntry : query.UpdateFields()) {
				if (updateEntry.Mode() == FieldModeDrop) {
					withDropEntries = true;
				}
				if (updateEntry.Mode() == FieldModeSet || updateEntry.Mode() == FieldModeSetJson) {
					withUpdateEntries = true;
				}
			}
			if (withDropEntries) {
				encodeDropFields(query, builder);
			}
			if (withUpdateEntries) {
				encodeUpdateFields(query, builder);
			}
			break;
		}
		case QueryType::QueryDelete: {
			builder.Put("namespace"sv, query.NsName());
			builder.Put("explain"sv, query.NeedExplain());
			builder.Put("type"sv, "delete"sv);
			encodeSelectFilter(query.SelectFilters(), builder);
			encodeFilters(query, builder);
			break;
		}
		case QueryType::QueryTruncate: {
			builder.Put("namespace"sv, query.NsName());
			builder.Put("type"sv, "truncate"sv);
			break;
		}
	}
}

std::string toDsl(ConstQueryImpl query) {
	WrSerializer ser;
	JsonBuilder builder(ser);
	toDsl(query, QueryScope::Main, builder);

	builder.End();
	return std::string(ser.Slice());
}

template <typename SubQueryEntryT>
static void encodeSubqueryCondition(JsonBuilder& node, ConstQueryImpl parentQuery, const SubQueryEntryT& sqe, std::string_view expression) {
	const bool subqueryOnTheLeft = sqe.GetSubqueryType() == SubQueryEntryT::SubQueryType::Left;
	node.Put("cond"sv, get(kCondMap, CondType(sqe.Condition())));
	const auto putExpression = [&](std::string_view side) {
		auto expressionNode = node.Object(side);
		expressionNode.Put("type"sv, "expression"sv);
		expressionNode.Put("value"sv, expression);
	};
	if (!subqueryOnTheLeft) {
		putExpression("left_expression"sv);
	}
	{
		auto subquery = node.Object("subquery"sv);
		toDsl(Impl(parentQuery.SubQueries()[sqe.QueryIndex()]), QueryScope::Subquery, subquery);
	}
	if (subqueryOnTheLeft) {
		putExpression("right_expression"sv);
	}
}

}  // namespace dsl

void QueryEntries::toDsl(const_iterator it, const_iterator to, const Query& parentQuery, JsonBuilder& builder) {
	const auto parentQueryImpl = Impl(parentQuery);
	for (; it != to; ++it) {
		auto node = builder.Object();
		node.Put("op"sv, dsl::get(dsl::kOpMap, it->operation));
		it->Visit([](const AlwaysFalse&) { throw Error(errLogic, "Unexpected 'AlwaysFalse' query entry in DSL"); },
				  [](const AlwaysTrue&) { throw Error(errLogic, "Unexpected 'AlwaysTrue' query entry in DSL"); },
				  [&node, parentQueryImpl](const SubQueryEntry& sqe) {
					  node.Put("cond"sv, dsl::get(dsl::kCondMap, CondType(sqe.Condition())));
					  if (sqe.GetSubqueryType() == SubQueryEntry::SubQueryType::Right) {
						  auto expression = node.Object("left_expression"sv);
						  expression.Put("type"sv, dsl::get(dsl::kExpressionTypeMap, ExpressionTypeValues));
						  dsl::putValues(expression, sqe.Values());
					  }
					  {
						  auto subquery = node.Object("subquery"sv);
						  dsl::toDsl(Impl(parentQueryImpl.SubQueries()[sqe.QueryIndex()]), dsl::QueryScope::Subquery, subquery);
					  }
					  if (sqe.GetSubqueryType() == SubQueryEntry::SubQueryType::Left) {
						  dsl::putValues(node, sqe.Values());
					  }
				  },
				  [&node, parentQueryImpl](const SubQueryFieldEntry& sqe) {
					  node.Put("cond"sv, dsl::get(dsl::kCondMap, CondType(sqe.Condition())));
					  if (sqe.GetSubqueryType() == SubQueryFieldEntry::SubQueryType::Right) {
						  dsl::encodeLeftExpression(ExpressionTypeField, sqe.FieldName(), node);
					  }
					  {
						  auto subquery = node.Object("subquery"sv);
						  dsl::toDsl(Impl(parentQueryImpl.SubQueries()[sqe.QueryIndex()]), dsl::QueryScope::Subquery, subquery);
					  }
					  if (sqe.GetSubqueryType() == SubQueryFieldEntry::SubQueryType::Left) {
						  dsl::encodeRightExpression(ExpressionTypeField, sqe.FieldName(), node);
					  }
				  },
				  [&node, parentQueryImpl](const SubQueryFunctionEntry& sqe) {
					  dsl::encodeSubqueryCondition(node, parentQueryImpl, sqe, sqe.Function().ToString());
				  },
				  [&node, parentQueryImpl](const SubQueryArithmeticEntry& sqe) {
					  dsl::encodeSubqueryCondition(node, parentQueryImpl, sqe, sqe.Expression().Dump());
				  },
				  [&it, &node, &parentQuery](const QueryEntriesBracket& bracket) {
					  auto arrNode = node.Array("filters"sv);
					  toDsl(it.cbegin(), it.cend(), parentQuery, arrNode);
					  dsl::encodeEqualPositions(bracket.equalPositions, arrNode);
				  },
				  [&node](const QueryEntry& qe) { dsl::encodeFilter(qe, node); },
				  [&node](const QueryFunctionEntry& qe) { dsl::encodeFilter(qe, node); },
				  [&node](const QueryArithmeticEntry& qe) { dsl::encodeFilter(qe, node); },
				  [&node, parentQueryImpl](const JoinQueryEntry& jqe) {
					  assertrx(jqe.joinIndex < parentQueryImpl.JoinQueries().size());
					  dsl::encodeSingleJoinQuery(JoinedImpl(parentQueryImpl.JoinQueries()[jqe.joinIndex]), node);
				  },
				  [&node](const BetweenFieldsQueryEntry& qe) {
					  node.Put("cond"sv, dsl::get(dsl::kCondMap, CondType(qe.Condition())));
					  dsl::encodeLeftExpression(ExpressionTypeField, qe.LeftFieldName(), node);
					  dsl::encodeRightExpression(ExpressionTypeField, qe.RightFieldName(), node);
				  },
				  [](const MultiDistinctQueryEntry&) {}, [&node](const KnnQueryEntry& qe) { qe.ToDsl(node); });
	}
}

}  // namespace reindexer
