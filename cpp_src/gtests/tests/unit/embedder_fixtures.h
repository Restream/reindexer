#pragma once

#include "core/embedding/rx_embed.h"

namespace reindexer_tests {

// A model fixture whose metadata.json the module refuses at the load. ModelMetadata::Parse refuses it too, and its error names `field`.
struct [[nodiscard]] RefusedMetadataFixture {
	const char* name;
	rx_embed_status status;
	const char* field;
};

inline constexpr RefusedMetadataFixture kRefusedMetadataFixtures[] = {
	{"invalid_pooling", RX_EMBED_ERR_MODEL_INVALID, "inference.pooling"},
	{"invalid_truncation", RX_EMBED_ERR_MODEL_INVALID, "tokenizer.truncation"},
	{"invalid_padding", RX_EMBED_ERR_MODEL_INVALID, "tokenizer.padding"},
	{"missing_graph_file", RX_EMBED_ERR_MODEL_INVALID, "graph.file"},
	{"missing_tokenizer_file", RX_EMBED_ERR_MODEL_INVALID, "tokenizer.file"},
	{"missing_graph_output", RX_EMBED_ERR_MODEL_INVALID, "graph.output"},
	{"missing_normalize", RX_EMBED_ERR_MODEL_INVALID, "inference.normalize"},
	{"missing_input_role", RX_EMBED_ERR_MODEL_INVALID, "graph.inputs.attention_mask"},
	{"duplicate_input_roles", RX_EMBED_ERR_MODEL_INVALID, "graph.inputs"},
	// Each half is legal on its own; only the combination is refused, and with a different status.
	{"cls_with_left_padding", RX_EMBED_ERR_MODEL_UNSUPPORTED, "cls cannot be combined"},
};

}  // namespace reindexer_tests
