#pragma once

#include "core/storage/storagetype.h"
#include "tools/errors.h"

namespace reindexer::datastorage {
class IDataStorage;
}  // namespace reindexer::datastorage

namespace reindexer_tool {

class [[nodiscard]] RepairTool {
public:
	static reindexer::Error RepairStorage(const std::string& dsn) noexcept;

private:
	static reindexer::Error repairNamespace(reindexer::datastorage::IDataStorage* storage, const std::string& storagePath,
											const std::string& name, reindexer::datastorage::StorageType storageType) noexcept;
};

}  // namespace reindexer_tool
