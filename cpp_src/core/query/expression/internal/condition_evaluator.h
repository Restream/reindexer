#pragma once

#include "core/function/expression_ast.h"
#include "core/function/function.h"
#include "core/payload/payloadiface.h"
#include "numeric_values.h"

namespace reindexer {

class QueryArithmeticEntry;
class QueryFunctionEntry;

QueryArithmeticEntry MakeFlatArrayLenEntry(const QueryFunctionEntry&);

struct [[nodiscard]] ArithmeticConditionBindings {
	struct [[nodiscard]] Operand {
		ExprBindings bindings;
		bool rootIsFlatArrayLen{false};

		const FieldsSet* FlatArrayLenField() const noexcept {
			return rootIsFlatArrayLen ? &bindings.functionFields.front().fields : nullptr;
		}
	};

	Operand leftExpr;
	Operand rightExpr;
	std::optional<expressions::NumericValues> numericValues;

	const FieldsSet* FlatArrayLenField() const noexcept {
		if (const auto* field = leftExpr.FlatArrayLenField()) {
			return field;
		}
		return rightExpr.FlatArrayLenField();
	}

	RX_ALWAYS_INLINE bool Evaluate(const QueryArithmeticEntry& entry, const ConstPayload& item, VariantArray& exprScratch,
								   VariantArray& fieldScratch, const NowTimes* nowTimes = nullptr) const {
		if (const auto* field = FlatArrayLenField(); numericValues && field) {
			return numericValues->CompareInt(functions::FlatArrayLen::Evaluate(item, *field));
		}
		return evaluateOperands(entry, item, exprScratch, fieldScratch, nowTimes);
	}

private:
	bool evaluateOperands(const QueryArithmeticEntry&, const ConstPayload&, VariantArray& exprScratch, VariantArray& fieldScratch,
						  const NowTimes*) const;
};

}  // namespace reindexer
