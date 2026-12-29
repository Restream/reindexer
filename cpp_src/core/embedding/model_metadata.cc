#include "model_metadata.h"

#include <algorithm>
#include <optional>
#include <tuple>
#include <type_traits>
#include "core/embedding/embedding_module.h"
#include "vendor/gason/gason.h"
#include "vendor/utf8cpp/utf8/core.h"

namespace reindexer::embedding {

namespace {

constexpr std::string_view kUtf8Bom = "\xEF\xBB\xBF";

[[nodiscard]] std::string fieldPath(std::string_view parent, std::string_view key) {
	return parent.empty() ? std::string(key) : std::string(parent).append(".").append(key);
}

// The rules of the format for the whole document, not only for the fields Reindexer reads, duplicate keys included.
void checkDocument(const gason::JsonNode& node, std::string_view path) {
	const auto checkString = [&path](std::string_view value, std::string_view what) {
		if (value.find('\0') != std::string_view::npos) {
			throw Error(errParams, "metadata.json: {} at '{}' contains U+0000", what, path.empty() ? "<root>" : path);
		}
		// The file is valid UTF-8, so only an escaped surrogate without its pair gives invalid UTF-8 here.
		if (!utf8::is_valid(value.begin(), value.end())) {
			throw Error(errParams, "metadata.json: {} at '{}' has an escaped surrogate without its pair", what,
						path.empty() ? "<root>" : path);
		}
	};
	if (node.value.getTag() == gason::JsonTag::STRING) {
		checkString(node.value.toString(), "a string");
		return;
	}
	if (!node.isObject() && !node.isArray()) {
		return;
	}
	std::vector<std::string_view> keys;
	size_t index = 0;
	for (const auto& child : node) {
		if (node.isObject()) {
			const std::string_view key = child.key;
			checkString(key, "a key");
			if (std::find(keys.begin(), keys.end(), key) != keys.end()) {
				throw Error(errParams, "metadata.json: duplicate key '{}'", fieldPath(path, key));
			}
			keys.emplace_back(key);
			checkDocument(child, fieldPath(path, key));
		} else {
			checkDocument(child, std::string(path).append("[").append(std::to_string(index)).append("]"));
		}
		++index;
	}
}

[[nodiscard]] const gason::JsonNode& requireObject(const gason::JsonNode& parent, std::string_view key, std::string_view path) {
	const auto& node = parent[key];
	if (node.isEmpty()) {
		throw Error(errParams, "metadata.json: the required object '{}' is missing", fieldPath(path, key));
	}
	if (!node.isObject()) {
		throw Error(errParams, "metadata.json: '{}' must be an object", fieldPath(path, key));
	}
	return node;
}

// Reads a field with As<T>, which checks the JSON type and the bounds. An error names the field by its path.
template <typename T, typename... Bounds>
[[nodiscard]] std::optional<T> optionalField(const gason::JsonNode& parent, std::string_view key, std::string_view path, Bounds... bounds) {
	const auto& node = parent[key];
	if (node.isEmpty()) {
		return std::nullopt;
	}
	// A fractional number is refused even when its value is whole: the format allows integers only.
	if constexpr (std::is_integral_v<T> && !std::is_same_v<T, bool>) {
		if (node.value.getTag() == gason::JsonTag::DOUBLE) {
			throw Error(errParams, "metadata.json: '{}' must be an integer", fieldPath(path, key));
		}
	}
	try {
		// Without CheckUnsigned_True As<T> wraps a negative number into an unsigned T: -4294967288 becomes 8.
		if constexpr (std::is_unsigned_v<T> && !std::is_same_v<T, bool>) {
			return node.As<T>(CheckUnsigned_True, T{}, bounds...);
		} else {
			return node.As<T>(T{}, bounds...);
		}
	} catch (const gason::Exception& e) {
		throw Error(errParams, "metadata.json: '{}': {}", fieldPath(path, key), e.what());
	}
}

template <typename T, typename... Bounds>
[[nodiscard]] T requireField(const gason::JsonNode& parent, std::string_view key, std::string_view path, Bounds... bounds) {
	if (auto value = optionalField<T>(parent, key, path, bounds...); value) {
		return std::move(*value);
	}
	throw Error(errParams, "metadata.json: the required field '{}' is missing", fieldPath(path, key));
}

enum class [[nodiscard]] Side : uint8_t { Right, Left };

[[nodiscard]] Side parseSide(const gason::JsonNode& parent, std::string_view key, std::string_view path) {
	const std::string value = requireField<std::string>(parent, key, path);
	if (value == "right") {
		return Side::Right;
	}
	if (value == "left") {
		return Side::Left;
	}
	throw Error(errParams, "metadata.json: '{}' is '{}', expected 'right' or 'left'", fieldPath(path, key), value);
}

[[nodiscard]] ModelMetadata::Pooling parsePooling(const gason::JsonNode& parent, std::string_view key, std::string_view path) {
	const std::string value = requireField<std::string>(parent, key, path);
	ModelMetadata::Pooling pooling = ModelMetadata::Pooling::Mean;
	if (!ModelMetadata::ParsePooling(value, pooling)) {
		throw Error(errParams, "metadata.json: '{}' is '{}', expected one of mean, cls, last_token, none", fieldPath(path, key), value);
	}
	return pooling;
}

[[nodiscard]] std::string requirePrefix(const gason::JsonNode& parent, std::string_view key, std::string_view path) {
	std::string value = requireField<std::string>(parent, key, path);
	if (value.size() > Module::kMaxPrefixBytes) {
		throw Error(errParams, "metadata.json: '{}' is {} bytes, the limit is {}", fieldPath(path, key), value.size(),
					Module::kMaxPrefixBytes);
	}
	return value;
}

// Names are compared byte by byte, with case: the table of contents keeps the exact spelling.
void requireInToc(std::string_view name, std::string_view field, std::span<const ContainerEntry> toc) {
	if (std::none_of(toc.begin(), toc.end(), [name](const ContainerEntry& e) { return e.name == name; })) {
		throw Error(errParams, "metadata.json: '{}' names '{}', which is not in the table of contents of the container", field, name);
	}
}

}  // namespace

std::string_view ModelMetadata::PoolingName(Pooling pooling) noexcept {
	switch (pooling) {
		case Pooling::Mean:
			return "mean";
		case Pooling::Cls:
			return "cls";
		case Pooling::LastToken:
			return "last_token";
		case Pooling::None:
			return "none";
	}
	return "unknown";
}

bool ModelMetadata::ParsePooling(std::string_view name, Pooling& out) noexcept {
	for (const auto pooling : {Pooling::Mean, Pooling::Cls, Pooling::LastToken, Pooling::None}) {
		if (name == PoolingName(pooling)) {
			out = pooling;
			return true;
		}
	}
	return false;
}

ModelMetadata ModelMetadata::Parse(std::string_view json, std::span<const ContainerEntry> toc) {
	if (json.size() > kMaxFileSize) {
		throw Error(errParams, "metadata.json is {} bytes, the limit is {}", json.size(), kMaxFileSize);
	}
	if (json.starts_with(kUtf8Bom)) {
		throw Error(errParams, "metadata.json must be UTF-8 without a byte order mark");
	}
	if (!utf8::is_valid(json.begin(), json.end())) {
		throw Error(errParams, "metadata.json is not valid UTF-8");
	}

	gason::JsonParser parser;
	gason::JsonNode root = gason::JsonNode::EmptyNode();
	try {
		root = parser.Parse(json);
	} catch (const gason::Exception& e) {
		throw Error(errParams, "metadata.json is not valid JSON: {}", e.what());
	}
	if (!root.isObject()) {
		throw Error(errParams, "metadata.json must hold a JSON object");
	}
	checkDocument(root, {});

	ModelMetadata md;
	// Exactly 1: a reader of version 1 must not guess what 0, a negative or a larger number means.
	const auto& version = root["metadata_version"];
	if (version.isEmpty()) {
		throw Error(errParams, "metadata.json: the required integer 'metadata_version' is missing");
	}
	if (version.value.getTag() != gason::JsonTag::NUMBER || version.value.isNegative() || version.value.toNumber() != 1) {
		throw Error(errParams, "metadata.json: unsupported 'metadata_version', only the integer 1 is supported");
	}

	const auto& model = requireObject(root, "model", {});
	md.modelName = requireField<std::string>(model, "name", "model");
	md.modelSource = optionalField<std::string>(model, "source", "model").value_or(std::string());
	std::ignore = optionalField<std::string>(model, "revision", "model");
	std::ignore = requireField<std::string>(model, "packed_at", "model");
	std::ignore = requireField<std::string>(model, "packed_by", "model");

	const auto& graph = requireObject(root, "graph", {});
	requireInToc(requireField<std::string>(graph, "file", "graph"), "graph.file", toc);
	if (const auto& externalData = graph["external_data"]; !externalData.isEmpty()) {
		if (!externalData.isArray()) {
			throw Error(errParams, "metadata.json: 'graph.external_data' must be an array of strings");
		}
		for (const auto& item : externalData) {
			if (item.value.getTag() != gason::JsonTag::STRING) {
				throw Error(errParams, "metadata.json: 'graph.external_data' must be an array of strings");
			}
			// Packaging hygiene, not a security check: the graph itself may refer to other files, and ORT guards that.
			requireInToc(item.value.toString(), "graph.external_data", toc);
		}
	}
	const auto& inputs = requireObject(graph, "inputs", "graph");
	const auto inputIds = requireField<std::string>(inputs, "input_ids", "graph.inputs");
	const auto attentionMask = requireField<std::string>(inputs, "attention_mask", "graph.inputs");
	const auto tokenTypeIds = optionalField<std::string>(inputs, "token_type_ids", "graph.inputs");
	if (inputIds == attentionMask || (tokenTypeIds && (*tokenTypeIds == inputIds || *tokenTypeIds == attentionMask))) {
		throw Error(errParams, "metadata.json: 'graph.inputs' gives one input of the graph to two roles");
	}
	std::ignore = requireField<std::string>(graph, "output", "graph");
	md.dimension = requireField<uint32_t>(graph, "dimension", "graph", uint32_t(1), Module::kMaxDimension);

	const auto& tokenizer = requireObject(root, "tokenizer", {});
	requireInToc(requireField<std::string>(tokenizer, "file", "tokenizer"), "tokenizer.file", toc);
	md.maxLength = requireField<uint32_t>(tokenizer, "max_length", "tokenizer", uint32_t(1), Module::kMaxInputTokens);
	std::ignore = parseSide(tokenizer, "truncation", "tokenizer");
	const Side padding = parseSide(tokenizer, "padding", "tokenizer");

	const auto& inference = requireObject(root, "inference", {});
	md.pooling = parsePooling(inference, "pooling", "inference");
	md.normalize = requireField<bool>(inference, "normalize", "inference");
	// cls takes position 0, which is a padding position when the padding is on the left.
	if (md.pooling == Pooling::Cls && padding == Side::Left) {
		throw Error(errParams, "metadata.json: 'inference.pooling' cls cannot be combined with 'tokenizer.padding' left");
	}

	// An absent key is an error and an empty string is a valid value: the packer must state that no prefix is needed.
	const auto& prefixes = requireObject(root, "prefixes", {});
	md.queryPrefix = requirePrefix(prefixes, "query", "prefixes");
	md.passagePrefix = requirePrefix(prefixes, "passage", "prefixes");
	return md;
}

}  // namespace reindexer::embedding
