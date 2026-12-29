#include "namespace_dataset_test_base.h"
#include "update_test_helpers.h"

namespace reindexer_tests {
using reindexer::Query;
using reindexer::Error;

using QueryResults = reindexer::QueryResults;
using Item = reindexer::Item;
using reindexer::IndexOpts;
using reindexer::Variant;
using reindexer::VariantArray;
using reindexer::HasExpression_False;

class [[nodiscard]] UpdateArrayElements : public NamespaceDatasetTestBase {};

static void addHeterogeneousNestedData(ReindexerTestApi<reindexer::Reindexer>& rt, std::string_view nsName) {
	constexpr auto jsonPattern =
		R"json({{
		"id": {},
		"int_field":1,
		"indexed_array_field": [11,22,33,44,55,66,77,88,99],
		"objects":[{{"array":[{{"field":[9,8,7,6,5]}},{{"field":11}},{{"field":[4,3,2,1,0]}},{{"field":[99]}}]}}],
		"":{{"empty_obj_field":"not empty"}},
		"array_field": [1,2,3],
		"string_array":["first", "second", "third"],
		"extra" : "{}",
		"sparse_field": null,
		"nested":{{"bonus":{}, "nested_array":[{{"id":1,"name":"first", "prices":[1,2,3]}},{{"id":2,"name":"second","prices":[4,5,6]}},{{"id":3,"name":"third", "nested":{{"array":[0,0,0]}}, "prices":[7,8,9]}}]}}, "nested2":{{"bonus2":{}}}
		}})json";

	for (size_t i = 1000; i < 2000; ++i) {
		std::string serial = std::to_string(i);
		auto json = fmt::format(jsonPattern, serial, serial, i, i * 2, i * 3);

		rt.UpsertJSON(nsName, json);
	}
}

static void setAndCheckArrayItem(ReindexerTestApi<reindexer::Reindexer>& rt, std::string_view ns, std::string_view fullItemPath,
								 std::string_view jsonPath, std::string_view description, int i = IndexValueType::NotSet,
								 int j = IndexValueType::NotSet) {
	SCOPED_TRACE(description);

	// Set array item to 777
	QueryResults qrUpdate;
	Query updateQuery{Query(ns).Where("nested.bonus", CondGe, Variant(500)).Set(fullItemPath, static_cast<int64_t>(777))};
	Error err = rt.UpdateErr(updateQuery, qrUpdate);
	ASSERT_TRUE(err.ok()) << err.what();

	// Get all items for the same query
	QueryResults qrAll;
	err = rt.SelectErr(Query(ns).Where("nested.bonus", CondGe, Variant(500)), qrAll);
	ASSERT_TRUE(err.ok()) << err.what();

	const int kPricesSize = 3;

	// Check if array item with appropriate index equals to 777 and
	// is a type of Int64.
	auto checkItem = [](const VariantArray& values, size_t index, std::string_view description) {
		SCOPED_TRACE(description);
		ASSERT_LT(index, values.size());
		ASSERT_TRUE(values[index].Type().Is<reindexer::KeyValueType::Int64>());
		ASSERT_EQ(values[index].As<int64_t>(), 777);
	};

	// Check every item according to it's index, where i is the index of parent's array
	// and j is the index of a nested array:
	// 1) objects[1].prices[0]: i = 1, j = 0
	// 2) objects[2].prices[*]: i = 2, j = IndexValueType::NotSet
	// etc.
	for (QueryResults::Iterator it : qrAll) {
		Item item = it.GetItem(false);
		expectItemJsonValid(it);
		VariantArray values = item[jsonPath];
		if (i == j && i == IndexValueType::NotSet) {
			for (size_t k = 0; k < values.size(); ++k) {
				checkItem(values, k, description);
			}
		} else if (i == IndexValueType::NotSet) {
			for (int k = 0; k < kPricesSize; ++k) {
				checkItem(values, k * kPricesSize + j, description);
			}
		} else if (j == IndexValueType::NotSet) {
			for (int k = 0; k < kPricesSize; ++k) {
				checkItem(values, i * kPricesSize + k, description);
			}
		} else {
			checkItem(values, i * kPricesSize + j, description);
		}
	}
}

TEST_F(UpdateArrayElements, SetsNestedElementsByIndexAndWildcard) {
	// 1. Define NS
	// 2. Fill NS
	// 3. Set array item(s) value to 777 and check if it was set properly
	defineDefaultNamespace();
	addNestedDataset();
	setAndCheckArrayItem(rt, default_namespace, "nested.nested_array[0].prices[2]", "nested.nested_array.prices",
						 "nested.nested_array[0].prices[2]", 0, 2);
	setAndCheckArrayItem(rt, default_namespace, "nested.nested_array[2].nested.array[1]", "nested.nested_array.nested.array",
						 "nested.nested_array[2].nested.array[1]", 0, 1);
	setAndCheckArrayItem(rt, default_namespace, "nested.nested_array[2].nested.array[*]", "nested.nested_array.nested.array",
						 "nested.nested_array[2].nested.array[*]", 0);
	setAndCheckArrayItem(rt, default_namespace, "nested.nested_array[1].prices[*]", "nested.nested_array.prices",
						 "nested.nested_array[1].prices[*]", 1);
}

TEST_F(UpdateArrayElements, SetsNestedElementsAcrossAllObjects) {
	// 1. Define NS
	// 2. Fill NS
	// 3. Set array item(s) value to 777 and check if it was set properly
	defineDefaultNamespace();
	addNestedDataset();
	setAndCheckArrayItem(rt, default_namespace, "nested.nested_array[*].prices[0]", "nested.nested_array.prices",
						 "nested.nested_array[*].prices[0]", IndexValueType::NotSet, 0);
	setAndCheckArrayItem(rt, default_namespace, "nested.nested_array[*].name", "nested.nested_array.name", "nested.nested_array[*].name");
}

TEST_F(UpdateArrayElements, SetsFirstIndexedArrayElement) {
	// 1. Define NS
	// 2. Fill NS
	defineDefaultNamespace();
	addNestedDataset();

	// 3. Set array item(s) value to 777 and check if it was set properly
	Query updateQuery{
		Query(default_namespace).Where("nested.bonus", CondGe, Variant(500)).Set("indexed_array_field[0]", static_cast<int>(777))};
	const auto qrUpdate = rt.UpdateQR(updateQuery);
	ASSERT_GT(qrUpdate.Count(), 0);

	// 4. Make sure each item's indexed_array_field[0] is of type Int and equal to 777
	for (auto it : qrUpdate) {
		Item item = it.GetItem(false);
		expectItemJsonValid(it);
		VariantArray values = item[indexedArrayField_];
		ASSERT_TRUE(values[0].Type().Is<reindexer::KeyValueType::Int>());
		ASSERT_EQ(values[0].As<int>(), 777);
	}
}

TEST_F(UpdateArrayElements, SetsAllIndexedArrayElements) {
	// 1. Define NS
	// 2. Fill NS
	defineDefaultNamespace();
	addNestedDataset();

	// 3. Set array item(s) value to 777 and check if it was set properly
	Query updateQuery{
		Query(default_namespace).Where("nested.bonus", CondGe, Variant(500)).Set("indexed_array_field[*]", static_cast<int>(777))};
	const auto qrUpdate = rt.UpdateQR(updateQuery);
	ASSERT_GT(qrUpdate.Count(), 0);

	// 4. Make sure all items of indexed_array_field are of type Int and set to 777
	for (auto it : qrUpdate) {
		Item item = it.GetItem(false);
		expectItemJsonValid(it);
		VariantArray values = item[indexedArrayField_];
		ASSERT_EQ(values.size(), 9);
		for (size_t i = 0; i < values.size(); ++i) {
			ASSERT_TRUE(values[i].Type().Is<reindexer::KeyValueType::Int>());
			ASSERT_EQ(values[i].As<int>(), 777);
		}
	}
}

static void dropArrayItem(ReindexerTestApi<reindexer::Reindexer>& rt, const std::string& ns, const std::string& fullItemPath,
						  const std::string& jsonPath, int i = IndexValueType::NotSet, int j = IndexValueType::NotSet) {
	// Drop item(s) with name = fullItemPath
	QueryResults qrUpdate;
	Query updateQuery{Query(ns).Where("nested.bonus", CondGe, Variant(500)).Drop(fullItemPath)};
	Error err = rt.UpdateErr(updateQuery, qrUpdate);
	ASSERT_TRUE(err.ok()) << err.what();

	// Get all items of the same query
	QueryResults qrAll;
	err = rt.SelectErr(Query(ns).Where("nested.bonus", CondGe, Variant(500)), qrAll);
	ASSERT_TRUE(err.ok()) << err.what();

	const int kPricesSize = 3;

	// Check every item according to it's index, where i is the index of parent's array
	// and j is the index of a nested array:
	// 1) objects[1].prices[0]: i = 1, j = 0
	// 2) objects[2].prices[*]: i = 2, j = IndexValueType::NotSet
	// etc.
	// Approach is to check array size (because after removing some of its items
	// it should decrease).
	for (QueryResults::Iterator it : qrAll) {
		expectItemJsonValid(it);
		Item item = it.GetItem(false);
		VariantArray values = item[jsonPath];
		if (i == IndexValueType::NotSet && j == IndexValueType::NotSet) {
			ASSERT_EQ(values.size(), 0);
		} else if (i == IndexValueType::NotSet || j == IndexValueType::NotSet) {
			ASSERT_EQ(int(values.size()), kPricesSize * 2);
		} else {
			ASSERT_EQ(int(values.size()), kPricesSize * 3 - 1);
		}
	}
}

TEST_F(UpdateArrayElements, DropsSingleNestedArrayElement) {
	// 1. Define NS
	// 2. Fill NS
	// 3. Drop array item(s) and check it was properly removed
	defineDefaultNamespace();
	addNestedDataset();
	dropArrayItem(rt, default_namespace, "nested.nested_array[0].prices[0]", "nested.nested_array.prices", 0, 0);
}

TEST_F(UpdateArrayElements, DropsAllElementsOfOneNestedArray) {
	// 1. Define NS
	// 2. Fill NS
	// 3. Drop array item(s) and check it was properly removed
	defineDefaultNamespace();
	addNestedDataset();
	dropArrayItem(rt, default_namespace, "nested.nested_array[1].prices[*]", "nested.nested_array.prices", 1);
}

TEST_F(UpdateArrayElements, DropsAllElementsAcrossNestedArrays) {
	// 1. Define NS
	// 2. Fill NS
	// 3. Drop array item(s) and check it was properly removed
	defineDefaultNamespace();
	addNestedDataset();
	dropArrayItem(rt, default_namespace, "nested.nested_array[*].prices[*]", "nested.nested_array.prices");
}

TEST_F(UpdateArrayElements, SetArrayFieldWithSql) {
	// 1. Define NS
	// 2. Fill NS
	defineDefaultNamespace();
	addNestedDataset();

	// 3. Set all items of array to 777
	Query updateQuery = Query::FromSQL("update test_namespace set nested.nested_array[1].prices[*] = 777");
	const auto qrUpdate = rt.UpdateQR(updateQuery);
	ASSERT_GT(qrUpdate.Count(), 0);

	constexpr int kElements = 3;
	// 4. Make sure all items of array nested.nested_array.prices are equal to 777 and of type Int
	for (auto it : qrUpdate) {
		Item item = it.GetItem(false);
		VariantArray values = item["nested.nested_array.prices"];
		for (int i = 0; i < kElements; ++i) {
			ASSERT_EQ(values[kElements + i].As<int>(), 777);
		}
		expectItemJsonValid(it);
	}
}

TEST_F(UpdateArrayElements, DropArrayFieldWithSql) {
	// 1. Define NS
	// 2. Fill NS
	defineDefaultNamespace();
	addNestedDataset();

	// 3. Drop all items of array nested.nested_array[1].prices
	Query updateQuery = Query::FromSQL("update test_namespace drop nested.nested_array[1].prices[*]");
	const auto qrUpdate = rt.UpdateQR(updateQuery);

	constexpr int kElements = 3;
	// 4. Check if items were really removed
	for (auto it : qrUpdate) {
		Item item = it.GetItem(false);
		VariantArray values = item["nested.nested_array.prices"];
		ASSERT_TRUE(values.size() == kElements * 2);
		expectItemJsonValid(it);
	}
}

static void validateUpdateJSONResults(ReindexerTestApi<reindexer::Reindexer>& rt, const Query& updateQuery, std::string_view expectation,
									  std::string_view description) {
	SCOPED_TRACE(description);

	QueryResults qr;
	auto err = rt.UpdateErr(updateQuery, qr);
	ASSERT_TRUE(err.ok()) << err.what();

	std::vector<std::string> initialResults;
	initialResults.reserve(qr.Count());
	for (QueryResults::Iterator it : qr) {
		Item item = it.GetItem(false);
		expectItemJsonValid(it);
		const auto json = item.GetJSON();
		ASSERT_NE(json.find(expectation), std::string::npos) << "JSON: " << json << ";\nexpectation: " << expectation;
		initialResults.emplace_back(json);
	}

	// Check select results
	QueryResults qrSelect;
	err = rt.reindexer->ExecSQL("SELECT * FROM test_namespace", qrSelect);
	ASSERT_TRUE(err.ok()) << err.what();
	ASSERT_EQ(qrSelect.Count(), qr.Count());
	unsigned i = 0;
	for (QueryResults::Iterator it : qrSelect) {
		Item item = it.GetItem(false);
		expectItemJsonValid(it);
		const auto json = item.GetJSON();
		ASSERT_EQ(json, initialResults[i++]);
	}
}

TEST_F(UpdateArrayElements, ReplacesOneObjectViaSql) {
	defineDefaultNamespace();
	addNestedDataset();

	Query updateQuery =
		Query::FromSQL(R"(update test_namespace set nested.nested_array[1] = {"id":1,"name":"modified", "prices":[4,5,6]})");
	validateUpdateJSONResults(rt, updateQuery, R"({"id":1,"name":"modified","prices":[4,5,6]})",
							  "Make sure nested.nested_array[1] is set to a new value properly");
}

TEST_F(UpdateArrayElements, ReplacesAllObjectsViaSql) {
	defineDefaultNamespace();
	addNestedDataset();

	Query updateQuery = Query::FromSQL(R"(update test_namespace set nested.nested_array[*] = {"ein":1,"zwei":2, "drei":3})");
	validateUpdateJSONResults(rt, updateQuery,
							  R"("nested_array":[{"ein":1,"zwei":2,"drei":3},{"ein":1,"zwei":2,"drei":3},{"ein":1,"zwei":2,"drei":3}]})",
							  "Make sure all items of nested.nested_array are set to a new value correctly");
}

TEST_F(UpdateArrayElements, ReplacesAllObjectsViaBuilder) {
	// 1. Define NS
	// 2. Fill NS
	defineDefaultNamespace();
	addNestedDataset();

	// 3. Set all items of the object array to a new value via Query builder
	Query updateQuery =
		Query(default_namespace).SetObject("nested.nested_array[*]", Variant(R"({"ein":1,"zwei":2, "drei":3})"), HasExpression_False);
	const auto qrUpdate = rt.UpdateQR(updateQuery);
	ASSERT_GT(qrUpdate.Count(), 0);

	// 4. Make sure all items of nested.nested_array are set to a new value correctly
	for (auto it : qrUpdate) {
		Item item = it.GetItem(false);
		expectItemJsonValid(it);
		const auto json = item.GetJSON();
		ASSERT_NE(json.find(R"("nested_array":[{"ein":1,"zwei":2,"drei":3},{"ein":1,"zwei":2,"drei":3},{"ein":1,"zwei":2,"drei":3}]})"),
				  std::string::npos)
			<< json;
		ASSERT_NE(json.find(R"("objects":[{"more":[{"array":[9,8,7,6,5]},{"array":[4,3,2,1,0]}]}])"), std::string::npos) << json;
	}
}

TEST_F(UpdateArrayElements, UpdatesHeterogeneousNestedFieldsAcrossIndexTypes) {
	// 1. Define NS
	defineDefaultNamespace();
	const std::vector<std::string_view> indexTypes = {"regular", "sparse", "none"};
	constexpr char kIndexName[] = "objects.array.field";
	const Query kBaseQuery = Query(default_namespace).Where("id", CondSet, {1199, 1201, 1203, 1210, 1240});

	auto ValidateResults = [this, &kBaseQuery](const QueryResults& qr, std::string_view pattern, std::string_view description) {
		SCOPED_TRACE(description);
		// Check initial result
		ASSERT_EQ(qr.Count(), 5);
		std::vector<std::string> initialResults;
		initialResults.reserve(qr.Count());
		for (auto it : qr) {
			Item item = it.GetItem(false);
			expectItemJsonValid(it);
			const auto json = item.GetJSON();
			ASSERT_NE(json.find(pattern), std::string::npos) << "JSON: " << json << ";\npattern: " << pattern;
			initialResults.emplace_back(json);
		}
		// Check select results
		const auto qrSelect = rt.Select(kBaseQuery);
		ASSERT_EQ(qrSelect.Count(), qr.Count());
		unsigned i = 0;
		for (auto it : qrSelect) {
			Item item = it.GetItem(false);
			expectItemJsonValid(it);
			const auto json = item.GetJSON();
			ASSERT_EQ(json, initialResults[i++]);
		}
	};

	for (const auto& index : indexTypes) {
		rt.TruncateNamespace(default_namespace);
		// 2. Refill NS
		addHeterogeneousNestedData(rt, default_namespace);
		std::ignore = rt.reindexer->DropIndex(default_namespace, reindexer::IndexDef(kIndexName));
		if (index != "none") {
			rt.AddIndex(default_namespace,
						reindexer::IndexDef(kIndexName, {kIndexName}, "hash", "int64", IndexOpts().Array().Sparse(index == "sparse")));
		}

		SCOPED_TRACE(fmt::format("Index type is '{}' ", index));
		{
			const auto description = "Update array field, nested into objects array with explicit index (1 element)";
			Query updateQuery = Query(kBaseQuery).Set("objects[0].array[0].field[4]", {777}, HasExpression_False);
			auto qr = rt.UpdateQR(updateQuery);
			ValidateResults(qr, R"("objects":[{"array":[{"field":[9,8,7,6,777]},{"field":11},{"field":[4,3,2,1,0]},{"field":[99]}]}])",
							description);
		}
		{
			const auto description = "Update array field, nested into objects array with explicit index (1 element, different position)";
			Query updateQuery = Query(kBaseQuery).Set("objects[0].array[2].field[3]", {8387}, HasExpression_False);
			auto qr = rt.UpdateQR(updateQuery);
			ValidateResults(qr, R"("objects":[{"array":[{"field":[9,8,7,6,777]},{"field":11},{"field":[4,3,2,8387,0]},{"field":[99]}]}])",
							description);
		}
		{
			const auto description = "Update array field, nested into objects array without explicit index with scalar type";
			// Make sure, that internal field's type ('scalar') was not changed
			Query updateQuery = Query(kBaseQuery).Set("objects[0].array[1].field", {537}, HasExpression_False);
			auto qr = rt.UpdateQR(updateQuery);
			ValidateResults(qr, R"("objects":[{"array":[{"field":[9,8,7,6,777]},{"field":537},{"field":[4,3,2,8387,0]},{"field":[99]}]}])",
							description);
		}
		{
			const auto description = "Update scalar field, nested into objects array with explicit index with array type";
			// Make sure, that internal field's type ('array') was not changed
			Query updateQuery = Query(kBaseQuery).Set("objects[0].array[3].field[0]", {999}, HasExpression_False);
			auto qr = rt.UpdateQR(updateQuery);
			ValidateResults(qr, R"("objects":[{"array":[{"field":[9,8,7,6,777]},{"field":537},{"field":[4,3,2,8387,0]},{"field":[999]}]}])",
							description);
		}
		{
			const auto description =
				"Update array field, nested into objects array without explicit index. Change field type from array[1] to scalar";
			// Make sure, that internal field's type (array of 1 element) was changed to scalar
			Query updateQuery = Query(kBaseQuery).Set("objects[0].array[3].field", {837}, HasExpression_False);
			auto qr = rt.UpdateQR(updateQuery);
			ValidateResults(qr, R"("objects":[{"array":[{"field":[9,8,7,6,777]},{"field":537},{"field":[4,3,2,8387,0]},{"field":837}]}])",
							description);
		}
		{
			const auto description =
				"Update array field, nested into objects array without explicit index. Change field type from array[4] to scalar";
			// Make sure, that internal field's type (array of 4 elements) was changed to scalar
			Query updateQuery = Query(kBaseQuery).Set("objects[0].array[0].field", {2345}, HasExpression_False);
			auto qr = rt.UpdateQR(updateQuery);
			ValidateResults(qr, R"("objects":[{"array":[{"field":2345},{"field":537},{"field":[4,3,2,8387,0]},{"field":837}]}])",
							description);
		}
		{
			const auto description =
				"Update array field, nested into objects array without explicit index. Change field type from scalar to array[1]";
			// Make sure, that internal field's type ('scalar') was changed to array
			Query updateQuery =
				Query(kBaseQuery).Set("objects[0].array[1].field", VariantArray{Variant{1847}}.MarkArray(), HasExpression_False);
			auto qr = rt.UpdateQR(updateQuery);
			ValidateResults(qr, R"("objects":[{"array":[{"field":2345},{"field":[1847]},{"field":[4,3,2,8387,0]},{"field":837}]}])",
							description);
		}
		{
			const auto description = "Update array field, nested into objects array without explicit index. Increase array size";
			Query updateQuery =
				Query(kBaseQuery)
					.Set("objects[0].array[1].field", VariantArray{Variant{115}, Variant{1000}, Variant{501}}, HasExpression_False);
			auto qr = rt.UpdateQR(updateQuery);
			ValidateResults(qr, R"("objects":[{"array":[{"field":2345},{"field":[115,1000,501]},{"field":[4,3,2,8387,0]},{"field":837}]}])",
							description);
		}
		{
			const auto description =
				"Update array field, nested into objects array without explicit index. Reduce array size (to multiple elements)";
			Query updateQuery =
				Query(kBaseQuery).Set("objects[0].array[1].field", VariantArray{Variant{100}, Variant{999}}, HasExpression_False);
			auto qr = rt.UpdateQR(updateQuery);
			ValidateResults(qr, R"("objects":[{"array":[{"field":2345},{"field":[100,999]},{"field":[4,3,2,8387,0]},{"field":837}]}])",
							description);
		}
		{
			const auto description =
				"Update array field, nested into objects array without explicit index. Reduce array size (to single element)";
			Query updateQuery =
				Query(kBaseQuery).Set("objects[0].array[1].field", VariantArray{Variant{150}}.MarkArray(), HasExpression_False);
			auto qr = rt.UpdateQR(updateQuery);
			ValidateResults(qr, R"("objects":[{"array":[{"field":2345},{"field":[150]},{"field":[4,3,2,8387,0]},{"field":837}]}])",
							description);
		}
		{
			const auto description = "Set array-value(1 element) by explicit index";
			Query updateQuery =
				Query(kBaseQuery).Set("objects[0].array[1].field[0]", VariantArray{Variant{199}}.MarkArray(), HasExpression_False);
			auto qr = rt.UpdateQR(updateQuery);
			ValidateResults(qr, R"("objects":[{"array":[{"field":2345},{"field":[[199]]},{"field":[4,3,2,8387,0]},{"field":837}]}])",
							description);
		}
		{
			const auto description = "Set array-value(multiple elements) by explicit index";
			VariantArray v{Variant{199}, Variant{200}, Variant{300}};
			Query updateQuery = Query(kBaseQuery).Set("objects[0].array[1].field[0]", v, HasExpression_False);
			auto qr = rt.UpdateQR(updateQuery);
			ValidateResults(qr,
							R"("objects":[{"array":[{"field":2345},{"field":[[199,200,300]]},{"field":[4,3,2,8387,0]},{"field":837}]}])",
							description);
		}
		{
			const auto description = "Set array-value(1 element) by *-index";
			Query updateQuery =
				Query(kBaseQuery).Set("objects[0].array[1].field[*]", VariantArray{Variant{199}}.MarkArray(), HasExpression_False);
			auto qr = rt.UpdateQR(updateQuery);
			ValidateResults(qr, R"("objects":[{"array":[{"field":2345},{"field":[[199]]},{"field":[4,3,2,8387,0]},{"field":837}]}])",
							description);
		}
		{
			const auto description = "Set array-value(multiple elements) by *-index";
			VariantArray v{Variant{199}, Variant{200}, Variant{300}};
			Query updateQuery = Query(kBaseQuery).Set("objects[0].array[1].field[*]", v, HasExpression_False);
			auto qr = rt.UpdateQR(updateQuery);
			ValidateResults(qr,
							R"("objects":[{"array":[{"field":2345},{"field":[[199,200,300]]},{"field":[4,3,2,8387,0]},{"field":837}]}])",
							description);
		}
		{
			const auto description = "Update array field, nested into objects array with *-index";
			Query updateQuery = Query(kBaseQuery).Set("objects[0].array[2].field[*]", {199}, HasExpression_False);
			auto qr = rt.UpdateQR(updateQuery);
			ValidateResults(
				qr, R"("objects":[{"array":[{"field":2345},{"field":[[199,200,300]]},{"field":[199,199,199,199,199]},{"field":837}]}])",
				description);
		}
		{
			const auto description = "Attempt to update scalar value by *-index";
			VariantArray v{Variant{199}, Variant{200}, Variant{300}};
			Query updateQuery = Query(kBaseQuery).Set("objects[0].array[0].field[*]", v, HasExpression_False);
			QueryResults qr;
			const auto err = rt.UpdateErr(updateQuery, qr);
			ASSERT_EQ(err.code(), errParams) << err.what();

			qr = rt.Select(kBaseQuery);
			// Make sure, that item was not changed
			ValidateResults(
				qr, R"("objects":[{"array":[{"field":2345},{"field":[[199,200,300]]},{"field":[199,199,199,199,199]},{"field":837}]}])",
				description);
		}
		{
			const auto description = "Update array field, nested into objects array without explicit index. Reduce array size to 0";
			Query updateQuery = Query(kBaseQuery).Set("objects[0].array[1].field", VariantArray().MarkArray(), HasExpression_False);
			auto qr = rt.UpdateQR(updateQuery);
			ValidateResults(qr, R"("objects":[{"array":[{"field":2345},{"field":[]},{"field":[199,199,199,199,199]},{"field":837}]}])",
							description);
		}
		{
			const auto description = "Update array field, nested into objects array without explicit index. Increase array size from 0";
			VariantArray v{Variant{11199}, Variant{11200}, Variant{11300}};
			Query updateQuery = Query(kBaseQuery).Set("objects[0].array[1].field", v, HasExpression_False);
			auto qr = rt.UpdateQR(updateQuery);
			ValidateResults(
				qr, R"("objects":[{"array":[{"field":2345},{"field":[11199,11200,11300]},{"field":[199,199,199,199,199]},{"field":837}]}])",
				description);
		}
	}
}

TEST_F(UpdateArrayElements, UpdateOutOfBoundsArrayField) {
	// Check, that item modifier does not allow to set value in the array without of bound index
	const int kTargetID = 1500;

	// 1. Define NS
	// 2. Fill NS
	defineDefaultNamespace();
	addNestedDataset();

	struct [[nodiscard]] Case {
		const std::string_view name;
		const std::string baseUpdateExpr;
		const std::vector<int> arrayIdx;
		const std::function<Query(const std::string&)> createQueryF;
	};
	const std::vector<Case> cases = {
		{.name = "update-index-array-field",
		 .baseUpdateExpr = "indexed_array_field[{}]",
		 .arrayIdx = {9, 10, 100, 10000, 5000000},
		 .createQueryF =
			 [&](const std::string& path) {
				 return Query(default_namespace).Where("id", CondEq, kTargetID).Set(path, static_cast<int>(777));
			 }},
		{.name = "update-non-indexed-array-field",
		 .baseUpdateExpr = "array_field[{}]",
		 .arrayIdx = {3, 4, 100, 10000, 5000000},
		 .createQueryF =
			 [&](const std::string& path) {
				 return Query(default_namespace).Where("id", CondEq, kTargetID).Set(path, static_cast<int>(777));
			 }},
		{.name = "update-object-array-field",
		 .baseUpdateExpr = "nested.nested_array[{}]",
		 .arrayIdx = {3, 4, 100, 10000, 5000000},
		 .createQueryF = [&](const std::string& path) {
			 return Query(default_namespace)
				 .Where("id", CondEq, kTargetID)
				 .SetObject(path, Variant(R"({"id":5,"name":"fifth", "prices":[3,5,5]})"), HasExpression_False);
		 }}};

	for (auto& c : cases) {
		SCOPED_TRACE(c.name);

		for (auto idx : c.arrayIdx) {
			// 3. Get initial array value
			std::string initialItemJSON;
			{
				auto qr = rt.Select(Query(default_namespace).Where("id", CondEq, kTargetID));
				ASSERT_EQ(qr.Count(), 1);
				reindexer::WrSerializer ser;
				auto err = qr.begin().GetJSON(ser, false);
				ASSERT_TRUE(err.ok()) << err.what();
				initialItemJSON = ser.Slice();
			}

			// 4. Set item without of bound index to specific value via Query builder
			const auto path = fmt::format(fmt::runtime(c.baseUpdateExpr), idx);
			SCOPED_TRACE(path);
			QueryResults qrUpdate;
			const auto updateQuery = c.createQueryF(path);
			Error err = rt.UpdateErr(updateQuery, qrUpdate);
			EXPECT_FALSE(err.ok());

			{
				// 5. Make sure, that item was not changed
				auto qr = rt.Select(Query(default_namespace).Where("id", CondEq, kTargetID));
				ASSERT_EQ(qr.Count(), 1);
				reindexer::WrSerializer ser;
				err = qr.begin().GetJSON(ser, false);
				ASSERT_TRUE(err.ok()) << err.what();
				ASSERT_EQ(initialItemJSON, ser.Slice());
			}
		}
	}
}

TEST_F(UpdateArrayElements, AccessForIndexedArrayItem) {
	// 1. Define NS
	// 2. Fill NS
	defineDefaultNamespace();
	addNestedDataset();

	// 3. Set indexed_array_field[0] to 777
	const auto qr = rt.UpdateQR(Query(default_namespace).Set("indexed_array_field[0]", Variant(int(777))));
	ASSERT_GT(qr.Count(), 0);

	// 4. Try to access elements of different arrays with Item object functionality
	// to make sure if GetValueByJSONPath() works properly.
	for (auto it : qr) {
		expectItemJsonValid(it);

		reindexer::Item item = it.GetItem(false);

		Variant value1 = item["indexed_array_field[0]"];
		ASSERT_TRUE(value1.Type().Is<reindexer::KeyValueType::Int>());
		ASSERT_EQ(static_cast<int>(value1), 777);

		Variant value2 = item["objects[0].more[0].array[0]"];
		ASSERT_TRUE(value2.Type().Is<reindexer::KeyValueType::Int64>());
		ASSERT_EQ(static_cast<int64_t>(value2), 9);

		Variant value3 = item["objects[0].more[0].array[1]"];
		ASSERT_TRUE(value3.Type().Is<reindexer::KeyValueType::Int64>());
		ASSERT_EQ(static_cast<int64_t>(value3), 8);

		Variant value4 = item["objects[0].more[0].array[2]"];
		ASSERT_TRUE(value4.Type().Is<reindexer::KeyValueType::Int64>());
		ASSERT_EQ(static_cast<int64_t>(value4), 7);

		Variant value5 = item["objects[0].more[0].array[3]"];
		ASSERT_TRUE(value5.Type().Is<reindexer::KeyValueType::Int64>());
		ASSERT_EQ(static_cast<int64_t>(value5), 6);

		Variant value6 = item["objects[0].more[0].array[4]"];
		ASSERT_TRUE(value6.Type().Is<reindexer::KeyValueType::Int64>());
		ASSERT_EQ(static_cast<int64_t>(value6), 5);

		Variant value7 = item["nested.nested_array[1].prices[1]"];
		ASSERT_TRUE(value7.Type().Is<reindexer::KeyValueType::Int64>());
		ASSERT_EQ(static_cast<int64_t>(value7), 5);
	}
}

TEST_F(UpdateArrayElements, UpdateComplexArrayItem) {
	// 1. Define NS
	// 2. Fill NS
	defineDefaultNamespace();
	addNestedDataset();

	// 3. Set objects[0].more[1].array[1] to 777
	const auto qr = rt.UpdateQR(
		Query(default_namespace).Where(idIdxName_, CondEq, Variant(1000)).Set("objects[0].more[1].array[1]", Variant(int64_t(777))));
	ASSERT_GT(qr.Count(), 0);

	// 4. Make sure the value of objects[0].more[1].array[1] which was updated above,
	// can be accesses correctly with no problems.
	for (auto it : qr) {
		expectItemJsonValid(it);

		reindexer::Item item = it.GetItem(false);

		Variant value = item["objects[0].more[1].array[1]"];
		ASSERT_TRUE(value.Type().Is<reindexer::KeyValueType::Int64>());
		ASSERT_EQ(static_cast<int64_t>(value), 777);

		Variant value2 = item["objects[0].more[1].array[2]"];
		ASSERT_TRUE(value2.Type().Is<reindexer::KeyValueType::Int64>());
		ASSERT_EQ(static_cast<int64_t>(value2), 2);
	}
}

TEST_F(UpdateArrayElements, CheckIndexedArrayItem) {
	// 1. Define NS
	// 2. Fill NS
	defineDefaultNamespace();
	addNestedDataset();

	// 3. Select all items of the namespace
	const auto qr = rt.Select(Query(default_namespace));
	ASSERT_GT(qr.Count(), 0);

	// 4. Check if the value of indexed array objects[0].more[1].array[1]
	// can be accessed easily.
	for (auto it : qr) {
		expectItemJsonValid(it);

		reindexer::Item item = it.GetItem(false);

		Variant value = item["objects[0].more[1].array[1]"];
		ASSERT_TRUE(value.Type().Is<reindexer::KeyValueType::Int64>());
		ASSERT_EQ(static_cast<int64_t>(value), 3);

		Variant value1 = item["objects[0].more[1].array[3]"];
		ASSERT_TRUE(value1.Type().Is<reindexer::KeyValueType::Int64>());
		ASSERT_EQ(static_cast<int64_t>(value1), 1);

		Variant value2 = item["objects[0].more[0].array[4]"];
		ASSERT_TRUE(value2.Type().Is<reindexer::KeyValueType::Int64>());
		ASSERT_EQ(static_cast<int64_t>(value2), 5);
	}
}

}  // namespace reindexer_tests
