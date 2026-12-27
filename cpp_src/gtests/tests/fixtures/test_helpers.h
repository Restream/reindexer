#pragma once

#include <gtest/gtest.h>
#include "core/query/expression/expression.h"
#include "core/query/query.h"
#include "estl/overloaded.h"
#include "gtests/tests/gtest_cout.h"
#include "tools/serilize/serializer.h"

namespace reindexer_tests {

class [[nodiscard]] QueryWatcher {
public:
	QueryWatcher(const reindexer::Query& q) noexcept : q_{q} {}

	~QueryWatcher() {
		if (::testing::Test::HasFailure()) {
			TEST_COUT << "Failed query dest: " << q_.GetSQL() << std::endl;
		}
	}

private:
	const reindexer::Query& q_;
};

template <typename ItemType>
std::string PrintItem(const ItemType& item) {
	std::stringstream out;
	for (auto idx = 1; idx < item.NumFields(); idx++) {
		out << item[idx].Name() << '=';
		const auto values = item[idx].operator reindexer::VariantArray();
		if (values.size() == 1) {
			out << values[0].template As<std::string>() << ' ';
		} else {
			out << '[';
			for (size_t i = 0, s = values.size(); i < s; ++i) {
				if (i != 0) {
					out << ", ";
				}
				out << values[i].template As<std::string>();
			}
			out << "] ";
		}
	}
	return out.str();
}

inline reindexer::Query DeserializeComparison(std::string_view ns, const reindexer::expressions::ExpressionValue& left, CondType cond,
											  const reindexer::expressions::ExpressionValue& right) {
	reindexer::WrSerializer wser;
	const auto serialize = [&wser](const reindexer::expressions::ExpressionValue& operand) {
		std::visit(
			reindexer::overloaded{
				[&](const std::string& field) { reindexer::expressions::Field{field}.Serialize(wser); },
				[&](const reindexer::VariantArray& values) { reindexer::expressions::Values{values}.Serialize(wser); },
				[&](const reindexer::functions::FunctionVariant& function) { reindexer::expressions::Function{function}.Serialize(wser); },
				[&](const reindexer::Query& subQuery) { reindexer::expressions::SubQuery{subQuery, QueryFormatV2}.Serialize(wser); },
				[&](const reindexer::expressions::ArithmeticExpression& expression) { expression.Serialize(wser); }},
			operand);
	};
	wser.PutVarUint(QueryFormatV2);
	wser.PutVString(ns);
	wser.PutVarUint(QueryExpressions);
	serialize(left);
	wser.PutVarUint(OpAnd);
	wser.PutVarUint(cond);
	serialize(right);
	wser.PutVarUint(QueryEnd);
	wser.PutVarUint(0);
	wser.PutVarUint(0);
	reindexer::Serializer ser{wser.Slice()};
	return reindexer::Query::Deserialize(ser, QueryFormatV2);
}

}  // namespace reindexer_tests
