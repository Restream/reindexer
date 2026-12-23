#include "expression_ast.h"

#include <algorithm>
#include <cctype>
#include <cmath>
#include <cstring>
#include <limits>

#ifndef _MSC_VER
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wswitch-enum"
#pragma GCC diagnostic ignored "-Wold-style-cast"
#endif
#include "core/function/expression_yy.hh"
#ifndef _MSC_VER
#pragma GCC diagnostic pop
#endif
#include "core/function/builtin_function.h"
#include "core/item_tree/data_extractor.h"
#include "core/namespace/namespaceimpl.h"
#include "core/payload/payloadfieldtype.h"
#include "core/payload/payloadiface.h"
#include "tools/float_comparison.h"
#include "tools/overflow.h"
#include "tools/serilize/wrserializer.h"

namespace reindexer {

using namespace std::string_view_literals;

namespace {
constexpr char kWrongFieldTypeError[] = "Only integral type non-array fields are supported in arithmetical expressions: {}";
constexpr char kScalarsInConcatenationError[] = "Unable to use scalar values in the arrays concatenation expressions: {}";
constexpr char kArrayNullOutsideConcatError[] = "Unable to use array and null values outside of the arrays concatenation";
constexpr char kArrayInArithmeticError[] = "Array result is not allowed in arithmetic expression";
constexpr char kMixConcatArithmeticError[] = "Unable to mix arrays concatenation and arithmetic operations. Got token: '{}'";

[[noreturn]] void throwWrongFieldType(std::string_view name) { throw Error(errParams, kWrongFieldTypeError, name); }

template <typename T>
T loadPayloadValue(const uint8_t* data) noexcept {
	T value;
	std::memcpy(&value, data, sizeof(value));
	return value;
}

ExprScalar readPayloadScalar(const ExprFieldBinding& binding, const uint8_t* payloadData) noexcept {
	const uint8_t* data = payloadData + binding.payloadOffset;
	switch (binding.directRead) {
		case ExprFieldBinding::DirectRead::Int:
			return ExprScalar::FromInt(loadPayloadValue<int>(data));
		case ExprFieldBinding::DirectRead::Int64:
			return ExprScalar::FromInt(loadPayloadValue<int64_t>(data));
		case ExprFieldBinding::DirectRead::Double:
			return ExprScalar::FromDouble(loadPayloadValue<double>(data));
		case ExprFieldBinding::DirectRead::None:
			break;
	}
	return {};
}

[[noreturn]] void throwMultidimensionalArray(std::string_view name) {
	throw Error(errParams, "Concatenation and remove are not supported for multidimensional arrays: '{}'", name);
}

bool isConcatNode(const ExprNode& node) noexcept {
	return node.Type() == ExprNodeType::Binary && static_cast<const ExprBinary&>(node).op == ExprBinOp::Concat;
}

std::string_view tokenForOp(ExprBinOp op) noexcept {
	switch (op) {
		case ExprBinOp::Add:
			return "+";
		case ExprBinOp::Sub:
			return "-";
		case ExprBinOp::Mul:
			return "*";
		case ExprBinOp::Div:
			return "/";
		case ExprBinOp::Concat:
			return "||";
	}
	return {};
}

VariantArray asArrayResult(VariantArray values) {
	std::ignore = values.MarkArray();
	return values;
}

VariantArray& fieldBuf(auto& ctx) {
	ctx.fieldScratch.Clear();
	return ctx.fieldScratch;
}

ExprScalar scalarFromNumeric(const Variant& v, std::string_view name) {
	if (auto scalar = ExprScalar::TryFromVariant(v)) {
		return *scalar;
	}
	throwWrongFieldType(name);
}

bool hasExplicitElementIndex(std::string_view path) noexcept {
	for (size_t i = 0; i + 1 < path.size(); ++i) {
		if (path[i] == '[' && path[i + 1] != '*') {
			return true;
		}
	}
	return false;
}

enum class [[nodiscard]] ScalarContext { Condition, Update };

[[noreturn]] void throwArrayField(std::string_view name, ScalarContext context) {
	if (context == ScalarContext::Condition) {
		throwWrongFieldType(name);
	}
	throw Error(errParams, kArrayNullOutsideConcatError);
}

ExprScalar scalarFromFieldValues(const VariantArray& values, std::string_view name) {
	if (values.empty() || values.IsNullValue()) {
		return {};
	}
	if (values.size() != 1) {
		throwWrongFieldType(name);
	}
	return scalarFromNumeric(values.front(), name);
}

ExprScalar scalarFromIndexedField(const auto& extractor, int fieldIdx, VariantArray& values, std::string_view name, ScalarContext context) {
	const auto& fieldType = extractor.Type().Field(fieldIdx);
	if (fieldType.IsArray()) {
		throwArrayField(name, context);
	}
	if (fieldType.IsFloatVector()) {
		throwWrongFieldType(name);
	}
	extractor.Get(fieldIdx, values);
	if (values.empty() || values.IsNullValue()) {
		throw Error(errParams, "Calculating value of an empty field is impossible: '{}'", name);
	}
	return scalarFromNumeric(values.front(), name);
}

ExprScalar scalarFromBoundField(const auto& extractor, const ExprFieldBinding& binding, VariantArray& values, std::string_view name) {
	extractor.GetByFieldsSet(binding.fields, values, binding.fieldType, binding.compositeFieldsTypes);
	return scalarFromFieldValues(values, name);
}

template <typename Context>
ExprScalar evaluateScalar(const ExprNode& node, Context& ctx);

std::string literalToken(const Variant& v) {
	if (v.Type().Is<KeyValueType::Bool>()) {
		return v.As<bool>() ? "true" : "false";
	}
	if (v.Type().Is<KeyValueType::Null>()) {
		return "null";
	}
	return v.Dump();
}

void printDouble(WrSerializer& ser, double value) {
	if (std::isinf(value)) {
		ser << (value < 0 ? "-1e999"sv : "1e999"sv);
		return;
	}
	const auto text = fmt::format("{}", value);
	if (text.find_first_of(".e"sv) != std::string::npos) {
		ser << text;
		return;
	}
	std::string_view digits{text};
	size_t exponent = 0;
	while (digits.size() > 1 && digits.back() == '0' && std::isdigit(static_cast<unsigned char>(digits[digits.size() - 2]))) {
		digits.remove_suffix(1);
		++exponent;
	}
	ser << digits << 'e' << exponent;
}

void printLiteral(WrSerializer& ser, const Variant& v) {
	if (v.Type().IsOneOf<KeyValueType::Int, KeyValueType::Int64>()) {
		ser << v.As<int64_t>();
	} else if (v.Type().IsOneOf<KeyValueType::Double, KeyValueType::Float>()) {
		printDouble(ser, v.As<double>());
	} else if (v.Type().Is<KeyValueType::String>()) {
		PrintQuotedString(ser, v.As<p_string>());
	} else {
		ser << literalToken(v);
	}
}

bool isNegativeNumber(const ExprNode& node) noexcept {
	if (node.Type() != ExprNodeType::Number) {
		return false;
	}
	const Variant& value = static_cast<const ExprNumber&>(node).value;
	if (value.Type().IsOneOf<KeyValueType::Int, KeyValueType::Int64>()) {
		return value.As<int64_t>() < 0;
	}
	if (value.Type().IsOneOf<KeyValueType::Double, KeyValueType::Float>()) {
		return std::signbit(value.As<double>());
	}
	return false;
}

enum class [[nodiscard]] ExprPrecedence : uint8_t { Additive, Multiplicative, Concat, Unary, Primary };

ExprPrecedence precedence(ExprBinOp op) noexcept {
	switch (op) {
		case ExprBinOp::Add:
		case ExprBinOp::Sub:
			return ExprPrecedence::Additive;
		case ExprBinOp::Mul:
		case ExprBinOp::Div:
			return ExprPrecedence::Multiplicative;
		case ExprBinOp::Concat:
			return ExprPrecedence::Concat;
	}
	return ExprPrecedence::Primary;
}

ExprPrecedence precedence(const ExprNode& node) noexcept {
	switch (node.Type()) {
		case ExprNodeType::Binary:
			return precedence(static_cast<const ExprBinary&>(node).op);
		case ExprNodeType::UnaryMinus:
			return ExprPrecedence::Unary;
		case ExprNodeType::Number:
			return isNegativeNumber(node) ? ExprPrecedence::Unary : ExprPrecedence::Primary;
		case ExprNodeType::Field:
		case ExprNodeType::ArrayLiteral:
		case ExprNodeType::Function:
			return ExprPrecedence::Primary;
	}
	return ExprPrecedence::Primary;
}

bool leftOperandNeedsBrackets(const ExprBinary& node) noexcept { return precedence(*node.left) < precedence(node.op); }

bool startsWithMinus(const ExprNode& node) noexcept {
	switch (node.Type()) {
		case ExprNodeType::UnaryMinus:
			return true;
		case ExprNodeType::Number:
			return isNegativeNumber(node);
		case ExprNodeType::Binary: {
			const auto& binary = static_cast<const ExprBinary&>(node);
			return !leftOperandNeedsBrackets(binary) && startsWithMinus(*binary.left);
		}
		case ExprNodeType::Field:
		case ExprNodeType::ArrayLiteral:
		case ExprNodeType::Function:
			return false;
	}
	return false;
}

void printOperand(WrSerializer& ser, const ExprNode& node, bool brackets) {
	if (brackets) {
		ser << '(';
	}
	node.Print(ser);
	if (brackets) {
		ser << ')';
	}
}

ExprScalar evaluateScalarNumber(const ExprNumber& node) {
	if (node.scalar) {
		return *node.scalar;
	}
	throwWrongFieldType(literalToken(node.value));
}

template <typename Context>
ExprScalar evaluateScalarUnary(const ExprUnaryMinus& node, Context& ctx) {
	const auto v = evaluateScalar(*node.child, ctx);
	if (v.empty()) {
		return {};
	}
	if (v.kind == ExprScalar::Kind::Int) {
		int64_t result = 0;
		if (SubOverflow(int64_t{0}, v.i, result)) {
			throw Error(errLogic, kIntegerOverflowError);
		}
		return ExprScalar::FromInt(result);
	}
	return ExprScalar::FromDouble(-v.d);
}

template <typename Context>
ExprScalar evaluateScalarBinary(const ExprBinary& node, Context& ctx) {
	if (node.op == ExprBinOp::Concat) {
		throw Error(errParams, kArrayInArithmeticError);
	}
	if (isConcatNode(*node.left) || isConcatNode(*node.right)) {
		throw Error(errParams, kMixConcatArithmeticError, tokenForOp(node.op));
	}
	const auto lhs = evaluateScalar(*node.left, ctx);
	const auto rhs = evaluateScalar(*node.right, ctx);
	if (lhs.empty() || rhs.empty()) {
		return {};
	}
	if (node.op != ExprBinOp::Div && lhs.kind == ExprScalar::Kind::Int && rhs.kind == ExprScalar::Kind::Int) {
		int64_t result = 0;
		bool overflow = false;
		switch (node.op) {
			case ExprBinOp::Add:
				overflow = AddOverflow(lhs.i, rhs.i, result);
				break;
			case ExprBinOp::Sub:
				overflow = SubOverflow(lhs.i, rhs.i, result);
				break;
			case ExprBinOp::Mul:
				overflow = MulOverflow(lhs.i, rhs.i, result);
				break;
			case ExprBinOp::Div:
			case ExprBinOp::Concat:
				assertrx_throw(false);
		}
		if (overflow) {
			throw Error(errLogic, kIntegerOverflowError);
		}
		return ExprScalar::FromInt(result);
	}
	const double l = lhs.AsDouble();
	const double r = rhs.AsDouble();
	switch (node.op) {
		case ExprBinOp::Add:
			return ExprScalar::FromDouble(l + r);
		case ExprBinOp::Sub:
			return ExprScalar::FromDouble(l - r);
		case ExprBinOp::Mul:
			return ExprScalar::FromDouble(l * r);
		case ExprBinOp::Div:
			if (fp::IsZero(r)) {
				throw Error(errLogic, "Division by zero!");
			}
			return ExprScalar::FromDouble(l / r);
		case ExprBinOp::Concat:
			break;
	}
	assertrx_throw(false);
	return {};
}

template <typename Context>
ExprScalar evaluateScalar(const ExprNode& node, Context& ctx) {
	switch (node.Type()) {
		case ExprNodeType::Number:
			return evaluateScalarNumber(static_cast<const ExprNumber&>(node));
		case ExprNodeType::Field:
			return static_cast<const ExprField&>(node).EvaluateScalar(ctx);
		case ExprNodeType::UnaryMinus:
			return evaluateScalarUnary(static_cast<const ExprUnaryMinus&>(node), ctx);
		case ExprNodeType::Binary:
			return evaluateScalarBinary(static_cast<const ExprBinary&>(node), ctx);
		case ExprNodeType::Function:
			return static_cast<const ExprFunction&>(node).EvaluateScalar(ctx);
		case ExprNodeType::ArrayLiteral:
			throw Error(errParams, kArrayInArithmeticError);
	}
	assertrx_throw(false);
	return {};
}

void appendConcatOperand(const ExprNode& node, UpdateExprContext& ctx, VariantArray& out) {
	if (isConcatNode(node)) {
		const auto& binary = static_cast<const ExprBinary&>(node);
		appendConcatOperand(*binary.left, ctx, out);
		appendConcatOperand(*binary.right, ctx, out);
		return;
	}
	if (node.Type() == ExprNodeType::ArrayLiteral) {
		const auto& values = static_cast<const ExprArrayLiteral&>(node).values;
		out.reserve(out.size() + values.size());
		out.insert(out.end(), values.begin(), values.end());
		return;
	}
	auto values = node.Evaluate(ctx);
	if (!values.IsArrayValue() && !values.empty()) {
		throw Error(errParams, kScalarsInConcatenationError, node.Dump());
	}
	out.reserve(out.size() + values.size());
	for (auto& value : values) {
		out.emplace_back(std::move(value));
	}
}
}  // namespace

ExprParseContext::ExprParseContext(std::string_view expr, bool whereMode) : input{expr}, whereMode_{whereMode}, tokenizer_{expr} {}

ExprNodePtr ExprParseContext::MakeField(std::string name, bool quoted) {
	size_t slot = 0;
	if (InternFieldNames()) {
		const auto existing = std::find(fieldNames_.begin(), fieldNames_.end(), name);
		slot = existing == fieldNames_.end() ? fieldNames_.size() : size_t(existing - fieldNames_.begin());
		if (existing == fieldNames_.end()) {
			fieldNames_.push_back(name);
		}
	}
	return std::make_unique<ExprField>(std::move(name), slot, quoted);
}

void ExprParseContext::PushFunctionCall(std::string_view name) {
	const auto* fn = BuiltinFunction::Find(name);
	internFieldArgs_.emplace_back(!fn || fn->ExprArgs() ? uint8_t{1} : uint8_t{0});
}

void ExprParseContext::PopFunctionCall() noexcept {
	if (!internFieldArgs_.empty()) {
		internFieldArgs_.pop_back();
	}
}

ExprNodePtr ExprParseContext::MakeFunction(std::string_view name, ExprNodeArgs args) {
	PopFunctionCall();
	return BuiltinFunction::Create(name, std::move(args), *this);
}

void ExprParseContext::ThrowError(std::string_view msg) const { throw Error(errParams, "{} (expression: '{}')", msg, input); }

void ExprParseContext::ThrowNumberOutOfRange(std::string_view literal) const {
	ThrowError(fmt::format("Can't convert '{}' to number", literal));
}

void ExprParseContext::SetResult(ExprNodePtr root) {
	if (!int64MinAbs_.empty()) {
		ThrowNumberOutOfRange(kInt64MinAbs);
	}
	result_ = std::move(root);
}

ExprNodePtr ExprParseContext::MakeInt64MinAbs() {
	auto node = std::make_unique<ExprNumber>(Variant{std::numeric_limits<int64_t>::min()});
	int64MinAbs_.emplace_back(node.get());
	return node;
}

ExprNodePtr ExprParseContext::MakeUnaryMinus(ExprNodePtr child) {
	if (const auto it = std::ranges::find(int64MinAbs_, child.get()); it != int64MinAbs_.end()) {
		int64MinAbs_.erase(it);
		return child;
	}
	return std::make_unique<ExprUnaryMinus>(std::move(child));
}

ExpressionAst ExpressionAst::Parse(std::string_view expr, bool whereMode) {
	if (expr.empty()) {
		throw Error(errParams, whereMode ? "Empty WHERE arithmetic expression" : "Empty expression");
	}
	ExprParseContext ctx{expr, whereMode};
	expr_yy::Parser parser{ctx};
	if (parser.parse() != 0) {
		ctx.ThrowError("Failed to parse expression");
	}
	auto root = ctx.TakeResult();
	if (!root) {
		ctx.ThrowError("Empty parse result");
	}
	return ExpressionAst{std::move(root), ctx.TakeFieldNames()};
}

VariantArray ExpressionAst::Evaluate(UpdateExprContext& ctx) const {
	assertrx_throw(root_);
	return root_->Evaluate(ctx);
}

ExprScalar ExpressionAst::EvaluateScalar(UpdateExprContext& ctx) const {
	assertrx_throw(root_);
	return evaluateScalar(*root_, ctx);
}

ExprScalar ExpressionAst::EvaluateScalar(ConditionExprContext& ctx) const {
	assertrx_throw(root_);
	return evaluateScalar(*root_, ctx);
}

VariantArray ExprNumber::Evaluate(UpdateExprContext&) const { return VariantArray{value}; }

std::string ExprNode::Dump() const {
	WrSerializer ser;
	Print(ser);
	return std::string{ser.Slice()};
}

void ExprNumber::Print(WrSerializer& ser) const { printLiteral(ser, value); }

ExprFieldBinding::ExprFieldBinding(int idx, const PayloadFieldType& fieldType) noexcept
	: payloadFieldIdx{idx}, payloadOffset{static_cast<uint32_t>(fieldType.Offset())} {
	if (fieldType.IsArray()) {
		return;
	}
	directRead = fieldType.Type().EvaluateOneOf(
		[](KeyValueType::Int) noexcept { return DirectRead::Int; }, [](KeyValueType::Int64) noexcept { return DirectRead::Int64; },
		[](KeyValueType::Double) noexcept { return DirectRead::Double; },
		[](concepts::OneOf<KeyValueType::Bool, KeyValueType::String, KeyValueType::Uuid, KeyValueType::FloatVector, KeyValueType::Float,
						   KeyValueType::Tuple, KeyValueType::Undefined, KeyValueType::Composite, KeyValueType::Null> auto) noexcept {
			return DirectRead::None;
		});
}

bool ExprField::tryGetIndex(const UpdateExprContext& ctx, int& fieldIdx) const {
	if (!ctx.updateFieldBindings.empty()) {
		assertrx_throw(slot < ctx.updateFieldBindings.size());
		if (const auto* indexNo = std::get_if<int>(&ctx.updateFieldBindings[slot])) {
			fieldIdx = *indexNo;
			return true;
		}
		return false;
	}
	return ctx.dataExtractor.Type().FieldByName(name, fieldIdx);
}

void ExprField::getByJsonPath(UpdateExprContext& ctx, VariantArray& out) const {
	if (ctx.dataExtractor.ContainsMultidimensionalArray(ctx.ns.tagsMatcher().path2tag(name))) {
		throwMultidimensionalArray(name);
	}
	TagsPathWithSubscripts unboundPath;
	auto& path = ctx.updateFieldBindings.empty() ? unboundPath : std::get<TagsPathWithSubscripts>(ctx.updateFieldBindings[slot]);
	if (path.empty()) {
		// Earlier SET clauses can introduce tags by assigning a JSON object.
		path = ctx.ns.tagsMatcher().path2indexedtag(name);
	}
	ctx.dataExtractor.GetByPath(path, out, KeyValueType::Undefined{});
}

VariantArray ExprField::Evaluate(UpdateExprContext& ctx) const {
	int fieldIdx = 0;
	VariantArray fieldValues;
	if (tryGetIndex(ctx, fieldIdx)) {
		if (fieldIdx >= ctx.dataExtractor.Type().NumFields()) {
			const auto& index = *ctx.ns.indexes()[fieldIdx];
			if (index.Opts().IsArray()) {
				const auto& fields = index.Fields();
				for (const auto& path : fields.Paths()) {
					if (ctx.dataExtractor.ContainsMultidimensionalArray(path)) {
						throwMultidimensionalArray(name);
					}
				}
			}
			ctx.dataExtractor.Get(fieldIdx, fieldValues);
			if (index.Opts().IsArray()) {
				return asArrayResult(std::move(fieldValues));
			}
			if (fieldValues.empty() || fieldValues.IsNullValue()) {
				return {};
			}
			if (fieldValues.size() != 1) {
				throwWrongFieldType(name);
			}
			return VariantArray{fieldValues.front()};
		}
		const auto& fieldType = ctx.dataExtractor.Type().Field(fieldIdx);
		if (fieldType.Type().Is<KeyValueType::FloatVector>()) {
			throwWrongFieldType(name);
		}
		if (fieldType.IsArray()) {
			const auto& jsonPaths = fieldType.JsonPaths();
			for (const auto& jsonPath : jsonPaths) {
				if (ctx.dataExtractor.ContainsMultidimensionalArray(ctx.ns.tagsMatcher().path2tag(jsonPath))) {
					throwMultidimensionalArray(name);
				}
			}
			ctx.dataExtractor.Get(fieldIdx, fieldValues);
			return asArrayResult(std::move(fieldValues));
		}
		return fieldType.Type().EvaluateOneOf(
			[&](concepts::OneOf<KeyValueType::Int, KeyValueType::Int64, KeyValueType::Double, KeyValueType::Float> auto) -> VariantArray {
				ctx.dataExtractor.Get(fieldIdx, fieldValues);
				if (fieldValues.empty() || fieldValues.IsNullValue()) {
					throw Error(errParams, "Calculating value of an empty field is impossible: '{}'", name);
				}
				return VariantArray{fieldValues.front()};
			},
			[&](concepts::OneOf<KeyValueType::Bool, KeyValueType::String, KeyValueType::Uuid> auto) -> VariantArray {
				ctx.dataExtractor.Get(fieldIdx, fieldValues);
				if (fieldValues.empty()) {
					return VariantArray{};
				}
				return VariantArray{fieldValues.front()};
			},
			[&](KeyValueType::FloatVector) -> VariantArray { throwWrongFieldType(name); },
			[](concepts::OneOf<KeyValueType::Tuple, KeyValueType::Undefined, KeyValueType::Composite, KeyValueType::Null> auto)
				-> VariantArray {
				assertrx_throw(false);
				abort();
			});
	}

	getByJsonPath(ctx, fieldValues);
	if (fieldValues.IsNullValue()) {
		return {};
	}
	if (fieldValues.IsArrayValue()) {
		return asArrayResult(std::move(fieldValues));
	}
	if (fieldValues.empty()) {
		return {};
	}
	if (fieldValues.size() == 1) {
		return VariantArray{fieldValues.front()};
	}
	return VariantArray{};
}

void ExprField::Print(WrSerializer& ser) const {
	if (quoted) {
		PrintQuotedFieldName(ser, name);
	} else {
		PrintFieldName(ser, name);
	}
}

ExprScalar ExprField::EvaluateScalar(UpdateExprContext& ctx) const {
	int fieldIdx = 0;
	if (tryGetIndex(ctx, fieldIdx)) {
		if (fieldIdx >= ctx.dataExtractor.Type().NumFields()) {
			const auto& index = *ctx.ns.indexes()[fieldIdx];
			if (index.Opts().IsArray()) {
				throwWrongFieldType(name);
			}
			VariantArray values;
			ctx.dataExtractor.Get(fieldIdx, values);
			return scalarFromFieldValues(values, name);
		}
		VariantArray values;
		return scalarFromIndexedField(ctx.dataExtractor, fieldIdx, values, name, ScalarContext::Update);
	}

	auto& fieldValues = fieldBuf(ctx);
	getByJsonPath(ctx, fieldValues);
	if (fieldValues.IsNullValue() || fieldValues.empty()) {
		return {};
	}
	if (fieldValues.IsArrayValue()) {
		if (fieldValues.size() == 1 && hasExplicitElementIndex(name)) {
			return scalarFromNumeric(fieldValues.front(), name);
		}
		throwArrayField(name, ScalarContext::Update);
	}
	return scalarFromFieldValues(fieldValues, name);
}

ExprScalar ExprField::EvaluateScalar(ConditionExprContext& ctx) const {
	assertrx_throw(slot < ctx.bindings.fields.size());
	const auto& binding = ctx.bindings.fields[slot];
	if (binding.directRead != ExprFieldBinding::DirectRead::None) {
		const auto* value = ctx.payload.Value();
		if (const auto* data = value && !value->IsFree() ? value->Ptr() : nullptr) {
			return readPayloadScalar(binding, data);
		}
	}
	if (!binding.compositeFieldsTypes.empty()) {
		throwWrongFieldType(name);
	}
	auto& values = fieldBuf(ctx);
	if (binding.payloadFieldIdx) {
		return scalarFromIndexedField(ctx.payload, *binding.payloadFieldIdx, values, name, ScalarContext::Condition);
	}
	return scalarFromBoundField(ctx.payload, binding, values, name);
}

void ExprUnaryMinus::Print(WrSerializer& ser) const {
	assertrx_throw(child);
	ser << '-';
	printOperand(ser, *child, precedence(*child) < ExprPrecedence::Unary || startsWithMinus(*child));
}

VariantArray ExprUnaryMinus::Evaluate(UpdateExprContext& ctx) const {
	const auto result = evaluateScalarUnary(*this, ctx);
	if (result.empty()) {
		throw Error(errParams, kArrayNullOutsideConcatError);
	}
	return VariantArray{result.ToVariant()};
}

void ExprBinary::Print(WrSerializer& ser) const {
	assertrx_throw(left && right);
	printOperand(ser, *left, leftOperandNeedsBrackets(*this));
	ser << tokenForOp(op);
	printOperand(ser, *right, precedence(*right) <= precedence(op) || (op == ExprBinOp::Sub && startsWithMinus(*right)));
}

VariantArray ExprBinary::Evaluate(UpdateExprContext& ctx) const {
	if (op != ExprBinOp::Concat) {
		const auto result = evaluateScalarBinary(*this, ctx);
		if (result.empty()) {
			throw Error(errParams, kArrayNullOutsideConcatError);
		}
		return VariantArray{result.ToVariant()};
	}

	VariantArray out;
	std::ignore = out.MarkArray();
	appendConcatOperand(*left, ctx, out);
	appendConcatOperand(*right, ctx, out);
	return out;
}

void ExprArrayLiteral::Print(WrSerializer& ser) const {
	ser << '[';
	for (size_t i = 0; i < values.size(); ++i) {
		if (i != 0) {
			ser << ',';
		}
		printLiteral(ser, values[i]);
	}
	ser << ']';
}

VariantArray ExprArrayLiteral::Evaluate(UpdateExprContext&) const {
	VariantArray out = values;
	std::ignore = out.MarkArray();
	return out;
}

void ExprFunctionArg::Print(WrSerializer& ser) const {
	switch (kind) {
		case Kind::Name:
			PrintFieldName(ser, value);
			return;
		case Kind::QuotedName:
			PrintQuotedFieldName(ser, value);
			return;
		case Kind::String:
			PrintQuotedString(ser, value);
			return;
	}
}

ExprFunction::ExprFunction(const BuiltinFunction& fn, Kind functionKind, ExprFunctionArgs stringArguments, TimeUnit unit)
	: ExprNode{ExprNodeType::Function}, kind{functionKind}, stringArgs{std::move(stringArguments)}, timeUnit{unit}, fn_{&fn} {}

ExprFunction::ExprFunction(const BuiltinFunction& fn, Kind functionKind, ExprNodeArgs expressionArguments)
	: ExprNode{ExprNodeType::Function}, kind{functionKind}, exprArgs{std::move(expressionArguments)}, fn_{&fn} {}

void ExprFunction::Print(WrSerializer& ser) const {
	assertrx_throw(fn_);
	ser << fn_->Name() << '(';
	if (!stringArgs.empty()) {
		for (size_t i = 0; i < stringArgs.size(); ++i) {
			if (i != 0) {
				ser << ',';
			}
			stringArgs[i].Print(ser);
		}
	} else {
		for (size_t i = 0; i < exprArgs.size(); ++i) {
			if (i != 0) {
				ser << ',';
			}
			if (exprArgs[i]) {
				exprArgs[i]->Print(ser);
			}
		}
	}
	ser << ')';
}

VariantArray ExprFunction::Evaluate(UpdateExprContext& ctx) const { return fn_->Execute(ctx, *this); }

ExprScalar ExprFunction::EvaluateScalar(UpdateExprContext& ctx) const { return fn_->ExecuteScalar(ctx, *this); }

ExprScalar ExprFunction::EvaluateScalar(ConditionExprContext& ctx) const { return fn_->ExecuteScalar(ctx, *this); }

void ExprFunction::CollectReferencedFields(ExprReferencedFields& fields) const {
	fn_->CollectReferencedFields(stringArgs, fields);
	for (const auto& arg : exprArgs) {
		if (arg) {
			arg->CollectReferencedFields(fields);
		}
	}
}

bool ExprFunction::UsesNow() const noexcept {
	if (kind == Kind::Now) {
		return true;
	}
	for (const auto& arg : exprArgs) {
		if (arg && arg->UsesNow()) {
			return true;
		}
	}
	return false;
}

bool ExprFunction::ReturnsArray() const noexcept { return fn_->ReturnsArray(); }

}  // namespace reindexer
