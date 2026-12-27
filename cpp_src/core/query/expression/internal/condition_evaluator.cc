#include "condition_evaluator.h"

#include "core/query/queryconditions_evaluator.h"
#include "core/query/queryentry.h"
#include "numeric_comparison.h"

namespace reindexer {

namespace {
const VariantArray& fieldValues(const ConstPayload& item, const QueryField& field, VariantArray& scratch) {
	scratch.Clear();
	item.GetByFieldsSet(field.Fields(), scratch, field.FieldType(), field.CompositeFieldsTypes());
	if (scratch.IsNullValue()) {
		scratch.Clear();
		return scratch;
	}
	if (!scratch.empty() && (scratch[0].Type().Is<KeyValueType::Composite>() || scratch[0].Type().Is<KeyValueType::Tuple>())) {
		throw Error(errQueryExec, "Composite or tuple field in WHERE arithmetic expression: {}", field.FieldName());
	}
	return scratch;
}

}  // namespace

void ArithmeticConditionBindings::SetRightFieldCollate(const QueryArithmeticEntry& entry, const CollateOpts& collate) {
	if (collate.mode == CollateUTF8 && entry.GetLeftKind() == QueryArithmeticEntry::LeftKind::Values) {
		for (const Variant& value : entry.LeftValues()) {
			value.EnsureUTF8();
		}
	}
	rightFieldCollate_ = collate;
}

bool ArithmeticConditionBindings::evaluateOperands(const QueryArithmeticEntry& entry, const ConstPayload& item, VariantArray& exprScratch,
												   VariantArray& fieldScratch, const NowTimes* nowTimes) const {
	const auto evalExpr = [&](const expressions::ArithmeticExpression& expr, const Operand& operand) {
		if (const auto* field = operand.FlatArrayLenField()) {
			return ExprScalar::FromInt(functions::FlatArrayLen::Evaluate(item, *field));
		}
		ConditionExprContext ctx{.payload = item, .bindings = operand.bindings, .fieldScratch = exprScratch, .nowTimes = nowTimes};
		return expr.Ast().EvaluateScalar(ctx);
	};
	if (numericValues) {
		const auto value = entry.GetLeftKind() == QueryArithmeticEntry::LeftKind::Arithmetic ? evalExpr(entry.LeftExpr(), leftExpr)
																							 : evalExpr(entry.RightExpr(), rightExpr);
		return numericValues->Compare(value);
	}
	if (entry.GetLeftKind() == QueryArithmeticEntry::LeftKind::Field) {
		const auto& left = fieldValues(item, entry.LeftField(), fieldScratch);
		const auto right = evalExpr(entry.RightExpr(), rightExpr);
		if (left.empty() || right.empty()) {
			return false;
		}
		return expressions::SatisfyRangeVsScalar(left, entry.Condition(), right, expressions::CompareVariantAndScalar);
	}
	if (entry.GetLeftKind() == QueryArithmeticEntry::LeftKind::Values) {
		switch (entry.GetRightKind()) {
			case QueryArithmeticEntry::RightKind::Values:
				return QueryEntries::CheckIfSatisfyCondition(entry.LeftValues(), entry.Condition(), entry.Values());
			case QueryArithmeticEntry::RightKind::Field: {
				const auto& right = fieldValues(item, entry.RightField(), fieldScratch);
				if (right.empty()) {
					return false;
				}
				return entry.Condition() == CondRange
						   ? QueryConditionsEvaluator::CheckIfSatisfyRangeFromField(entry.LeftValues(), right, rightFieldCollate_)
						   : QueryEntries::CheckIfSatisfyCondition(entry.LeftValues(), entry.Condition(), right, rightFieldCollate_);
			}
			case QueryArithmeticEntry::RightKind::Arithmetic: {
				const auto right = evalExpr(entry.RightExpr(), rightExpr);
				return !right.empty() && expressions::SatisfyRangeVsScalar(entry.LeftValues(), entry.Condition(), right,
																		   expressions::CompareVariantAndScalar);
			}
		}
	}

	const auto left = evalExpr(entry.LeftExpr(), leftExpr);
	switch (entry.GetRightKind()) {
		case QueryArithmeticEntry::RightKind::Values:
			if (left.empty()) {
				return false;
			}
			return expressions::SatisfyScalarVsRange(left, entry.Condition(), entry.Values(), expressions::CompareScalarAndVariant);
		case QueryArithmeticEntry::RightKind::Field: {
			const auto& right = fieldValues(item, entry.RightField(), fieldScratch);
			if (left.empty() || right.empty()) {
				return false;
			}
			if (entry.Condition() == CondRange) {
				return expressions::SatisfyScalarVsRange(left, CondRange, right, expressions::CompareScalarAndFieldBound);
			}
			return expressions::SatisfyScalarVsRange(left, entry.Condition(), right, expressions::CompareScalarAndVariant);
		}
		case QueryArithmeticEntry::RightKind::Arithmetic: {
			const auto right = evalExpr(entry.RightExpr(), rightExpr);
			if (left.empty() || right.empty()) {
				return false;
			}
			return expressions::MatchCondition(expressions::CompareScalars(left, right), entry.Condition());
		}
	}
	assertrx_throw(false);
	return false;
}

}  // namespace reindexer
