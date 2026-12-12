#pragma once

#include <span>
#include <string>
#include <utility>
#include <vector>
#include "core/embedding/embedder.h"

namespace reindexer {

struct [[nodiscard]] UpsertEmbeddingBuffers {
	std::vector<std::pair<std::string, VariantArray>> source;
	embedding::ValueT products;
};

template <typename GetSource>
VariantArray CalculateUpsertEmbedding(const UpsertEmbedder& embedder, const RdxContext& ctx, IsArray isArray, GetSource&& getSource,
									  UpsertEmbeddingBuffers& buffers) {
	buffers.source.clear();
	buffers.source.reserve(embedder.Fields().size());
	for (const auto& field : embedder.Fields()) {
		buffers.source.emplace_back(field, getSource(field));
	}

	embedder.Calculate(ctx, std::span{&buffers.source, 1}, buffers.products);
	if (buffers.products.size() != 1 && !isArray) {
		throw Error(errLogic, "Unable to set vector values with incorrect embedding result");
	}

	VariantArray values;
	values.reserve(buffers.products.size());
	for (auto& product : buffers.products) {
		values.emplace_back(std::move(product));
	}
	buffers.products.clear<false>();
	// ItemEditor marks array fields when assigning them; ItemModifier uses unmarked index keys.
	return values;
}

}  // namespace reindexer
