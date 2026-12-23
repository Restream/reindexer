#pragma once

#include "reindexer_api.h"

namespace reindexer_tests {

class [[nodiscard]] NamespaceDatasetTestBase : public ReindexerApi {
protected:
	void defineDefaultNamespace();
	void fillDefaultNamespace(int count = 1000);
	void addNestedDataset();
	void createEmptyArraysNamespace(std::string_view nsName);

	const std::string idIdxName_ = "id";
	const std::string intField_ = "int_field";
	const std::string doubleField_ = "double_field";
	const std::string boolField_ = "bool_field";
	const std::string sparseField_ = "sparse_field";
	const std::string stringField_ = "string_field";
	const std::string indexedArrayField_ = "indexed_array_field";
	const std::string emptyField_ = "empty_field";
};

}  // namespace reindexer_tests
