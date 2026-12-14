#pragma once

#include <core/cjson/tagspath.h>
#include <core/type_consts.h>
#include "core/payload/fieldsset.h"

#include <optional>

namespace reindexer {

namespace ns_indexes {
class Registry;
}

class [[nodiscard]] NsFtFuncInterface {
public:
	explicit NsFtFuncInterface(const ns_indexes::Registry& registry) noexcept : registry_(registry) {}
	std::optional<int> getIndexByName(std::string_view name) const noexcept;
	int getIndexesCount() const noexcept;
	const std::string& getIndexName(int id) const noexcept;
	IndexType getIndexType(int id) const noexcept;
	const FieldsSet& getIndexFields(int id) const noexcept;
	std::string GetPathName(const TagsPath&) const;

private:
	const ns_indexes::Registry& registry_;
};

}  // namespace reindexer
