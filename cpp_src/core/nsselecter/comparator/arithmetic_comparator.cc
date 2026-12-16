#include "arithmetic_comparator.h"

#include "core/nsselecter/query_field_resolver.h"
#include "core/query/expression/internal/expression_bindings.h"
#include "helpers.h"
#include "tools/timetools.h"

namespace reindexer {

ArithmeticComparator::ArithmeticComparator(QueryArithmeticEntry&& entry, PayloadType pt, NamespaceMetadataView metadata,
										   std::optional<int64_t> nowNsec)
	: entry_{std::move(entry)}, pt_{std::move(pt)} {
	const QueryFieldResolver fieldResolver{metadata};
	const auto resolveField = [&fieldResolver](std::string_view name) {
		QueryField field{name};
		fieldResolver.Resolve(field);
		return field;
	};
	if (entry_.GetLeftKind() == QueryArithmeticEntry::LeftKind::Arithmetic) {
		bindings_.leftExpr = expressions::BindExpression(entry_.LeftExpr(), pt_, resolveField);
	}
	if (entry_.GetRightKind() == QueryArithmeticEntry::RightKind::Arithmetic) {
		bindings_.rightExpr = expressions::BindExpression(entry_.RightExpr(), pt_, resolveField);
	}
	if (entry_.UsesNow()) {
		if (!nowNsec.has_value()) [[unlikely]] {
			throw Error(errLogic, "now() snapshot is not provided for arithmetic condition '{}'", entry_.Dump());
		}
		nowTimes_ = MakeNowTimes(*nowNsec);
	}
	bindings_.numericValues = expressions::NumericValues::Prepare(entry_);
}

ArithmeticComparator::ArithmeticComparator(const QueryFunctionEntry& entry, PayloadType pt)
	: entry_{MakeFlatArrayLenEntry(entry)}, pt_{std::move(pt)} {
	const auto& field = entry.FieldData(0);
	bindings_.leftExpr =
		expressions::BindExpression(entry_.LeftExpr(), pt_, [&field](std::string_view) -> const QueryField& { return field; });
	bindings_.numericValues = expressions::NumericValues::Prepare(entry_.Values(), entry_.Condition());
}

bool ArithmeticComparator::IsRowIndependent(const QueryArithmeticEntry& entry) noexcept {
	const auto independentOfRow = [](const expressions::ArithmeticExpression& expr) noexcept {
		return expr.Ast().FieldNames().empty() && expr.Ast().ReferencedFields().empty();
	};
	if (entry.GetLeftKind() != QueryArithmeticEntry::LeftKind::Arithmetic || !independentOfRow(entry.LeftExpr())) {
		return false;
	}
	switch (entry.GetRightKind()) {
		case QueryArithmeticEntry::RightKind::Values:
			return true;
		case QueryArithmeticEntry::RightKind::Arithmetic:
			return independentOfRow(entry.RightExpr());
		case QueryArithmeticEntry::RightKind::Field:
			break;
	}
	return false;
}

bool ArithmeticComparator::EvaluateRowIndependent(QueryArithmeticEntry&& entry, NamespaceMetadataView metadata,
												  std::optional<int64_t> nowNsec) {
	assertrx_dbg(IsRowIndependent(entry));
	const ArithmeticComparator comparator{std::move(entry), metadata.GetPayloadType(), metadata, nowNsec};
	const PayloadValue noRow;
	return comparator.compare(ConstPayload{comparator.pt_, noRow});
}

std::string ArithmeticComparator::ConditionStr() const {
	switch (entry_.Condition()) {
		case CondGt:
			return std::string{comparators::CondToStr<CondGt>()};
		case CondGe:
			return std::string{comparators::CondToStr<CondGe>()};
		case CondLt:
			return std::string{comparators::CondToStr<CondLt>()};
		case CondLe:
			return std::string{comparators::CondToStr<CondLe>()};
		case CondEq:
			return std::string{comparators::CondToStr<CondEq>()};
		case CondSet:
			return "IN";
		case CondRange:
			return "RANGE";
		case CondAllSet:
			return "ALLSET";
		case CondAny:
		case CondEmpty:
		case CondLike:
		case CondDWithin:
		case CondKnn:
			break;
	}
	return {};
}

}  // namespace reindexer
