#pragma once

#include <string>
#include <string_view>
#include <vector>
#include "core/storage/storagetype.h"

namespace reindexer {
namespace datastorage {

class IDataStorage;

class [[nodiscard]] StorageFactory {
public:
	static IDataStorage* create(StorageType);
	static IDataStorage* create(std::string_view type);
	static std::vector<StorageType> getAvailableTypes();
	static bool HasStorageMarker(std::string path);
};
}  // namespace datastorage
}  // namespace reindexer
