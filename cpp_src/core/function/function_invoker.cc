#include "function_invoker.h"
#include "core/item_tree/data_extractor.h"
#include "core/namespace/namespaceimpl.h"
#include "precomputed_values.h"

namespace reindexer {
namespace functions {

Variant FunctionInvoker::Invoke(const FunctionVariant& function, const NsContext& ctx, const IItemValuesExtractor& de) const {
	if (auto v = precomputedValues_.Get(function); v.has_value()) {
		return v.value();
	}
	return std::visit(
		overloaded{[&](const FlatArrayLen& flatArrayLen) { return Variant(static_cast<int>(flatArrayLen.Evaluate(de, pt_))); },
				   [&](const Serial& serial) { return Variant(serial.Evaluate(ns_, replUpdates_, ctx)); },
				   [&](const Now& now) { return Variant(now.Evaluate()); }},
		function);
}

}  // namespace functions
}  // namespace reindexer
