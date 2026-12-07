#include "namespace_dataset_test_base.h"

namespace reindexer_tests {

void NamespaceDatasetTestBase::defineDefaultNamespace() {
	using reindexer::IndexOpts;

	rt.OpenNamespace(default_namespace);
	// clang-format off
	DefineNamespaceDataset(default_namespace, {IndexDeclaration{idIdxName_, "hash", "int", IndexOpts().PK(), 0},
											   IndexDeclaration{stringField_, "hash", "string", IndexOpts(), 0},
											   IndexDeclaration{intField_, "hash", "int", IndexOpts(), 0},
											   IndexDeclaration{sparseField_, "hash", "int", IndexOpts().Sparse(), 0},
											   IndexDeclaration{indexedArrayField_, "hash", "int", IndexOpts().Array(), 0},
											   IndexDeclaration{doubleField_, "tree", "double", IndexOpts(), 0},
											   IndexDeclaration{boolField_, "-", "bool", IndexOpts(), 0},
											   IndexDeclaration{emptyField_, "hash", "string", IndexOpts(), 0}});
	// clang-format on
}

void NamespaceDatasetTestBase::fillDefaultNamespace(int count) {
	for (int i = 0; i < count; ++i) {
		Item item = NewItem(default_namespace);

		item[idIdxName_] = i;
		item[intField_] = i;
		item[boolField_] = i % 2 == 0;
		item[doubleField_] = double(rand() % 100) + 3.33333;
		item[stringField_] = std::to_string(i);
		item[indexedArrayField_] = RandIntVector(10, 0, 100);
		item[sparseField_] = i * 3;

		Upsert(default_namespace, item);
	}
}

void NamespaceDatasetTestBase::addNestedDataset() {
	using reindexer::IndexOpts;

	rt.AddIndex(default_namespace,
				reindexer::IndexDef("objects.more.array", {"objects.more.array"}, "hash", "int64", IndexOpts().Array(), 100000000000));
	constexpr auto jsonPattern =
		R"json({{"id": {},
		"int_field":1,
		"int_field2":88,
		"indexed_array_field": [11,22,33,44,55,66,77,88,99],
		"objects":[{{"more":[{{"array":[9,8,7,6,5]}},{{"array":[4,3,2,1,0]}}]}}],
		"":{{"empty_obj_field":"not empty"}},
		"array_field": [1,2,3],
		"string_array":["first", "second", "third"],
		"bool_array":[true, false],
		"bool_array2":[false, true],
		"extra" : "{}",
		"sparse_field": null,
		"nested":{{
			"bonus":{},
			"nested_array":[
				{{"id":1,"name":"first", "prices":[1,2,3]}},
				{{"id":2,"name":"second", "prices":[4,5,6]}},
				{{"id":3,"name":"third", "nested":{{"array":[0,0,0]}}, "prices":[7,8,9]}}
			]
		}},
		"nested2":{{"bonus2":{}}}}})json";
	for (size_t i = 1000; i < 2000; ++i) {
		std::string serial = std::to_string(i);
		auto json = fmt::format(jsonPattern, serial, serial, i, i * 2, i * 3);
		rt.UpsertJSON(default_namespace, json);
	}
}

void NamespaceDatasetTestBase::createEmptyArraysNamespace(std::string_view nsName) {
	using reindexer::IndexOpts;

	rt.OpenNamespace(nsName);
	DefineNamespaceDataset(nsName, {IndexDeclaration{idIdxName_, "hash", "int", IndexOpts().PK(), 0},
									IndexDeclaration{indexedArrayField_, "hash", "int", IndexOpts().Array(), 0}});
	for (size_t i = 100; i < 200; ++i) {
		rt.UpsertJSON(nsName, fmt::format(R"json({{"id": {}, "indexed_array_field": [], "non_indexed_array_field": []}})json", i));
	}
}

}  // namespace reindexer_tests
