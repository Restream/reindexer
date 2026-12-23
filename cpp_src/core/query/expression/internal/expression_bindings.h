#pragma once

#include "condition_evaluator.h"
#include "core/payload/payloadtype.h"
#include "core/query/expression/arithmetic_expression.h"
#include "core/query/queryentry.h"

namespace reindexer::expressions {

inline void VerifyFlatArrayLenField(const QueryField& field) {
	if (field.Fields().Size() != 1) {
		throw Error(errQueryExec,
					"Conditions with user-defined functions are not allowed for composite indexes with more than one jsonpath.");
	}
}

template <typename Resolver>
ArithmeticConditionBindings::Operand BindExpression(const ArithmeticExpression& expression, const PayloadType& payloadType,
													const Resolver& resolveField,
													void (*verifyFunctionField)(const QueryField&) = VerifyFlatArrayLenField) {
	ArithmeticConditionBindings::Operand bound;
	auto& bindings = bound.bindings;
	bindings.fields.reserve(expression.Ast().FieldNames().size());
	for (const auto& name : expression.Ast().FieldNames()) {
		const auto& field = resolveField(name);
		if (field.IsFieldIndexed() && field.IndexNo() < payloadType.NumFields()) {
			bindings.fields.emplace_back(field.IndexNo(), payloadType.Field(field.IndexNo()));
		} else {
			bindings.fields.emplace_back(field.Fields(), field.FieldType(), field.CompositeFieldsTypes());
		}
	}
	const auto resolveFunctionField = [&resolveField, verifyFunctionField](std::string_view name) {
		const auto& field = resolveField(name);
		verifyFunctionField(field);
		return field.Fields();
	};
	const auto bindFunctions = [&bindings, &resolveFunctionField](const auto& self, const ExprNode* node) -> void {
		if (!node) {
			return;
		}
		switch (node->Type()) {
			case ExprNodeType::Function: {
				const auto& function = static_cast<const ExprFunction&>(*node);
				if (function.kind == ExprFunction::Kind::Now) {
					return;
				}
				if (function.kind != ExprFunction::Kind::FlatArrayLen) {
					throw Error(errParams, "Function '{}' is not supported in condition expressions", function.Dump());
				}
				assertrx_throw(function.stringArgs.size() == 1);
				const auto& name = function.stringArgs.front().value;
				bindings.functionFields.push_back({.name = name, .fields = resolveFunctionField(name)});
				return;
			}
			case ExprNodeType::UnaryMinus:
				self(self, static_cast<const ExprUnaryMinus&>(*node).child.get());
				return;
			case ExprNodeType::Binary: {
				const auto& binary = static_cast<const ExprBinary&>(*node);
				self(self, binary.left.get());
				self(self, binary.right.get());
				return;
			}
			case ExprNodeType::Number:
			case ExprNodeType::Field:
			case ExprNodeType::ArrayLiteral:
				return;
		}
	};
	const auto* root = expression.Ast().Root();
	bindFunctions(bindFunctions, root);
	bound.rootIsFlatArrayLen =
		root && root->Type() == ExprNodeType::Function && static_cast<const ExprFunction&>(*root).kind == ExprFunction::Kind::FlatArrayLen;
	return bound;
}

}  // namespace reindexer::expressions
