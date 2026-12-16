#pragma once

#include <cstdint>
#include <span>
#include <string>
#include <string_view>
#include "core/embedding/model_container.h"

namespace reindexer::embedding {

/// The fields of metadata.json, format version 1, that Reindexer uses; Parse() checks the other fields too. The module reads the same
/// file on its own.
struct [[nodiscard]] ModelMetadata {
	enum class [[nodiscard]] Pooling : uint8_t { Mean, Cls, LastToken, None };

	static constexpr size_t kMaxFileSize = 64 * 1024;

	/// Checks the encoding, the size, duplicate keys, U+0000, the types, ranges and enumerations of the fields, the cls and left padding
	/// combination, and that every file the metadata names is an entry of `toc`. Throws Error(errParams) that names the field.
	static ModelMetadata Parse(std::string_view json, std::span<const ContainerEntry> toc);

	/// The name of a pooling as metadata.json spells it, and back. ParsePooling returns false for an unknown name and leaves `out` as it
	/// was.
	static std::string_view PoolingName(Pooling pooling) noexcept;
	static bool ParsePooling(std::string_view name, Pooling& out) noexcept;

	/// model.name and model.source; the source is empty when the file has none.
	std::string modelName;
	std::string modelSource;
	uint32_t dimension = 0;
	uint32_t maxLength = 0;
	Pooling pooling = Pooling::Mean;
	bool normalize = false;
	std::string queryPrefix;
	std::string passagePrefix;
};

}  // namespace reindexer::embedding
