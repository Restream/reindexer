#include "gmock/gmock.h"
#include "namespace_dataset_test_base.h"
#include "update_test_helpers.h"
#include "vendor/gason/gason.h"

namespace reindexer_tests {
using reindexer::Query;
using reindexer::Error;

using QueryResults = reindexer::QueryResults;
using Item = reindexer::Item;
using reindexer::IndexOpts;
using reindexer::Variant;
using reindexer::VariantArray;
using reindexer::HasExpression_True;

class [[nodiscard]] UpdateArrayTransforms : public NamespaceDatasetTestBase {};

TEST_F(UpdateArrayTransforms, ExtendArrayFromTopWithSql) {
	// 1. Define NS
	// 2. Fill NS
	defineDefaultNamespace();
	addNestedDataset();

	// Append the following items: [88, 88, 88] to the top of the array array_field
	Query updateQuery = Query::FromSQL("update test_namespace set array_field = [88,88,88] || array_field");
	const auto qrUpdate = rt.UpdateQR(updateQuery);

	constexpr int kElements = 3;
	// Check if these items were really added to array_field
	for (auto it : qrUpdate) {
		Item item = it.GetItem(false);
		expectItemJsonValid(it);
		VariantArray values = item["array_field"];
		ASSERT_EQ(values.size(), kElements * 2);
		for (int i = 0; i < kElements; ++i) {
			ASSERT_EQ(values[i].As<int>(), 88);
			ASSERT_EQ(values[kElements + i].As<int>(), i + 1);
		}
	}
}

TEST_F(UpdateArrayTransforms, AppendToArrayWithSql) {
	// 1. Define NS
	// 2. Fill NS
	defineDefaultNamespace();
	addNestedDataset();

	// 3. Extend array_field with expression substantially
	Query updateQuery =
		Query::FromSQL("update test_namespace set array_field = array_field || objects[*].more[1].array[4] || [22,22,22] || [11]");
	const auto qrUpdate = rt.UpdateQR(updateQuery);

	constexpr int kElements = 3;
	// 4. Make sure all items of array have proper values
	for (auto it : qrUpdate) {
		Item item = it.GetItem(false);
		expectItemJsonValid(it);
		VariantArray values = item["array_field"];
		int i = 0;
		ASSERT_EQ(values.size(), kElements * 2 + 1 + 1);
		for (; i < kElements; ++i) {
			ASSERT_EQ(values[i].As<int>(), i + 1);
		}
		ASSERT_EQ(values[i++].As<int>(), 0);
		for (; i < 7; ++i) {
			ASSERT_EQ(values[i].As<int>(), 22);
		}
		ASSERT_EQ(values[i].As<int>(), 11);
	}
}

TEST_F(UpdateArrayTransforms, AppendToSparseArrayWithSql) {
	// 1. Define NS
	defineDefaultNamespace();

	rt.AddIndex(default_namespace, reindexer::IndexDef{"sparse_array", {"field"}, "hash", "int", IndexOpts().Array().Sparse()});

	// 2. Fill NS
	{
		Item item = NewItem(default_namespace);
		Error err = item.FromJSON(R"({"id": 0, "field": [11,22,33]})");
		ASSERT_TRUE(err.ok()) << err.what();
		Upsert(default_namespace, item);
	}
	{
		Item item = NewItem(default_namespace);
		Error err = item.FromJSON(R"({"id": 1, "field": []})");
		ASSERT_TRUE(err.ok()) << err.what();
		Upsert(default_namespace, item);
	}

	// 3. Concatenate sparse_array with non empty array
	Query updateQuery{Query::FromSQL("update test_namespace set sparse_array = sparse_array || [44,55,66] where id = 0;")};
	auto qr{rt.UpdateQR(updateQuery)};
	ASSERT_EQ(qr.Count(), 1);

	std::string json;
	gason::JsonParser parser;

	auto getSparseArray = [&](auto it) -> gason::JsonNode {
		Item item{it.GetItem(false)};
		expectItemJsonValid(it);

		json = item.GetJSON();
		auto root = parser.Parse(std::string_view{json});
		return root["field"];
	};

	for (const auto& it : qr) {
		auto sparseArrayField{getSparseArray(it)};

		int i = 0;
		for (const auto& item : sparseArrayField) {
			ASSERT_EQ(item.As<int>(), ++i * 11);
		}

		ASSERT_EQ(i, 6);
	}

	// 3. Concatenate sparse_array with empty array
	updateQuery = Query::FromSQL("update test_namespace set sparse_array = sparse_array || [];");
	qr = rt.UpdateQR(updateQuery);
	ASSERT_EQ(qr.Count(), 2);

	auto it = qr.begin();
	{
		int i = 0;
		for (const auto& item : getSparseArray(it)) {
			ASSERT_EQ(item.As<int>(), ++i * 11);
		}
		ASSERT_EQ(i, 6);
	}

	++it;
	{
		int i = 0;
		for (const auto& item : getSparseArray(it)) {
			(void)item;
			++i;
		}
		ASSERT_EQ(i, 0);
	}
}

TEST_F(UpdateArrayTransforms, ExtendArrayWithExpressions) {
	// 1. Define NS
	// 2. Fill NS
	defineDefaultNamespace();
	addNestedDataset();

	// 3. Extend array_field with expression via Query builder
	Query updateQuery =
		Query(default_namespace)
			.Set("array_field",
				 Variant(std::string("[88,88,88] || array_field || [99, 99, 99] || indexed_array_field || objects[*].more[1].array[4]")),
				 HasExpression_True);
	const auto qrUpdate = rt.UpdateQR(updateQuery);

	constexpr int kElements = 3;
	// Check if array_field was modified properly
	for (auto it : qrUpdate) {
		Item item = it.GetItem(false);
		expectItemJsonValid(it);
		VariantArray values = item["array_field"];
		ASSERT_EQ(values.size(), kElements * 3 + 9 + 1);
		int i = 0;
		for (; i < kElements; ++i) {
			ASSERT_EQ(values[i].As<int>(), 88);
		}
		ASSERT_EQ(values[i++].As<int>(), 1);
		ASSERT_EQ(values[i++].As<int>(), 2);
		ASSERT_EQ(values[i++].As<int>(), 3);
		for (; i < 9; ++i) {
			ASSERT_EQ(values[i].As<int>(), 99);
		}
		for (int k = 1; k < 10; ++i, ++k) {
			ASSERT_EQ(values[i].As<int>(), k * 11);
		}
		ASSERT_EQ(values[i++].As<int>(), 0);
	}
}

// Check if it's possible to use append operation with empty arrays and null fields
TEST_F(UpdateArrayTransforms, ExtendEmptyArrayWithExpressions) {
	constexpr std::string_view kEmptyArraysNs = "empty_arrays_ns";
	createEmptyArraysNamespace(kEmptyArraysNs);
	const Query kBaseQuery = Query(kEmptyArraysNs).Where("id", CondSet, {100, 105, 189, 113, 153});

	{
		const Query query =
			Query(kBaseQuery).Set("indexed_array_field", Variant("indexed_array_field || [99, 99, 99]"), HasExpression_True);
		checkUpdatedArrayResults(rt, kBaseQuery, query, kEmptyArraysNs, R"("indexed_array_field":[99,99,99],"non_indexed_array_field":[])",
								 "indexed_array_field", {Variant(99), Variant(99), Variant(99)}, "append value to the empty indexed array");
	}
	{
		const Query query = Query(kBaseQuery).Set("indexed_array_field", Variant("indexed_array_field || []"), HasExpression_True);
		checkUpdatedArrayResults(rt, kBaseQuery, query, kEmptyArraysNs, R"("indexed_array_field":[99,99,99],"non_indexed_array_field":[])",
								 "indexed_array_field", {Variant(99), Variant(99), Variant(99)}, "append empty array to the indexed array");
	}
	{
		const Query query =
			Query(kBaseQuery).Set("non_indexed_array_field", Variant("non_indexed_array_field || [88, 88]"), HasExpression_True);
		checkUpdatedArrayResults(rt, kBaseQuery, query, kEmptyArraysNs,
								 R"("indexed_array_field":[99,99,99],"non_indexed_array_field":[88,88])", "non_indexed_array_field",
								 {Variant(int64_t(88)), Variant(int64_t(88))}, "append value to the empty non-indexed array");
	}
	{
		const Query query = Query(kBaseQuery).Set("non_indexed_array_field", Variant("non_indexed_array_field || []"), HasExpression_True);
		checkUpdatedArrayResults(rt, kBaseQuery, query, kEmptyArraysNs,
								 R"("indexed_array_field":[99,99,99],"non_indexed_array_field":[88,88])", "non_indexed_array_field",
								 {Variant(int64_t(88)), Variant(int64_t(88))}, "append empty array to the non-indexed array");
	}
	{
		const Query query = Query(kBaseQuery).Set("non_existing_field", Variant("non_existing_field || []"), HasExpression_True);
		checkUpdatedArrayResults(rt, kBaseQuery, query, kEmptyArraysNs,
								 R"("indexed_array_field":[99,99,99],"non_indexed_array_field":[88,88],"non_existing_field":[])",
								 "non_existing_field", VariantArray().MarkArray(), "append empty array to the non-existing field");
	}
	{
		const Query query = Query(kBaseQuery).Set("non_existing_field1", Variant("non_existing_field1 || [546]"), HasExpression_True);
		checkUpdatedArrayResults(
			rt, kBaseQuery, query, kEmptyArraysNs,
			R"("indexed_array_field":[99,99,99],"non_indexed_array_field":[88,88],"non_existing_field":[],"non_existing_field1":[546])",
			"non_existing_field1", VariantArray{Variant(int64_t(546))}.MarkArray(), "append non-empty array to the non-existing field");
	}
}

TEST_F(UpdateArrayTransforms, ArrayRemove) {
	constexpr std::string_view kEmptyArraysNs = "empty_arrays_ns";
	createEmptyArraysNamespace(kEmptyArraysNs);
	const Query kBaseQuery = Query(kEmptyArraysNs).Where("id", CondSet, {100, 105, 189, 113, 153});
	const auto kEmptyArray = VariantArray().MarkArray();

	{
		// remove items from empty indexed non array field
		const Query query = Query(kBaseQuery).Set("id", Variant("array_remove(id, [1, 99])"), HasExpression_True);
		QueryResults qr;
		const auto err = rt.UpdateErr(query, qr);
		ASSERT_FALSE(err.ok());
		ASSERT_STREQ(err.what(), "Only an array field is expected as first parameter of command 'array_remove_once/array_remove'");
	}
	{
		const Query query =
			Query(kBaseQuery).Set("indexed_array_field", Variant("array_remove(indexed_array_field, [])"), HasExpression_True);
		checkUpdatedArrayResults(rt, kBaseQuery, query, kEmptyArraysNs, R"("indexed_array_field":[],"non_indexed_array_field":[])",
								 "indexed_array_field", kEmptyArray, "remove empty array from empty indexed array");
	}
	{
		const Query query =
			Query(kBaseQuery).Set("indexed_array_field", Variant("array_remove(indexed_array_field, [1, 99]) || []"), HasExpression_True);
		checkUpdatedArrayResults(rt, kBaseQuery, query, kEmptyArraysNs, R"("indexed_array_field":[],"non_indexed_array_field":[])",
								 "indexed_array_field", kEmptyArray, "remove all values from empty indexed array with append empty array");
	}
	{
		const Query query = Query(kBaseQuery)
								.Set("indexed_array_field", Variant("array_remove(indexed_array_field, [1, 2, 3, 99]) || [99, 99, 99]"),
									 HasExpression_True);
		checkUpdatedArrayResults(rt, kBaseQuery, query, kEmptyArraysNs, R"("indexed_array_field":[99,99,99],"non_indexed_array_field":[])",
								 "indexed_array_field", {Variant(99), Variant(99), Variant(99)},
								 "remove non-used values from empty indexed array with append");
	}
	{
		const Query query =
			Query(kBaseQuery)
				.Set("indexed_array_field", Variant(R"(array_remove(indexed_array_field, ['test', '99']))"), HasExpression_True);
		checkUpdatedArrayResults(rt, kBaseQuery, query, kEmptyArraysNs, R"("indexed_array_field":[],"non_indexed_array_field":[])",
								 "indexed_array_field", kEmptyArray, "remove string values from numeric indexed array");
	}
	{
		const Query query =
			Query(kBaseQuery)
				.Set("indexed_array_field", Variant("array_remove(indexed_array_field, [1]) || [4, 3, 3]"), HasExpression_True);
		checkUpdatedArrayResults(rt, kBaseQuery, query, kEmptyArraysNs, R"("indexed_array_field":[4,3,3],"non_indexed_array_field":[])",
								 "indexed_array_field", {Variant(4), Variant(3), Variant(3)},
								 "remove all values from empty indexed array with append");
	}
	{
		const Query query =
			Query(kBaseQuery).Set("indexed_array_field", Variant("array_remove(indexed_array_field, [2, 5, 3]) || []"), HasExpression_True);
		checkUpdatedArrayResults(rt, kBaseQuery, query, kEmptyArraysNs, R"("indexed_array_field":[4],"non_indexed_array_field":[])",
								 "indexed_array_field", VariantArray{Variant(4)}.MarkArray(),
								 "remove used/non-used values from indexed array with append empty array");
	}
	{
		const Query query =
			Query(kBaseQuery).Set("indexed_array_field", Variant("array_remove(indexed_array_field, 4)"), HasExpression_True);
		checkUpdatedArrayResults(rt, kBaseQuery, query, kEmptyArraysNs, R"("indexed_array_field":[],"non_indexed_array_field":[])",
								 "indexed_array_field", kEmptyArray, "remove items from indexed array by single value scalar");
	}
}

TEST_F(UpdateArrayTransforms, ArrayRemoveExtra) {
	constexpr std::string_view kEmptyArraysNs = "empty_arrays_ns";
	createEmptyArraysNamespace(kEmptyArraysNs);
	const Query kBaseQuery = Query(kEmptyArraysNs).Where("id", CondSet, {100, 105, 189, 113, 153});

	{
		const Query query =
			Query(kBaseQuery).Set("non_indexed_array_field", Variant("non_indexed_array_field || [99, 99, 99]"), HasExpression_True);
		checkUpdatedArrayResults(rt, kBaseQuery, query, kEmptyArraysNs, R"("indexed_array_field":[],"non_indexed_array_field":[99,99,99])",
								 "non_indexed_array_field", {Variant(int64_t(99)), Variant(int64_t(99)), Variant(int64_t(99))},
								 "add array to empty non-indexed array");
	}
	{
		const Query query =
			Query(kBaseQuery)
				.Set("indexed_array_field", Variant("array_remove(indexed_array_field, indexed_array_field) || non_indexed_array_field"),
					 HasExpression_True);
		checkUpdatedArrayResults(rt, kBaseQuery, query, kEmptyArraysNs,
								 R"("indexed_array_field":[99,99,99],"non_indexed_array_field":[99,99,99])", "indexed_array_field",
								 {Variant(99), Variant(99), Variant(99)},
								 "remove from yourself indexed array field (empty) with append non-indexed field");
	}
	{
		const Query query =
			Query(kBaseQuery)
				.Set("indexed_array_field", Variant("array_remove(indexed_array_field, indexed_array_field) || [1,2]"), HasExpression_True);
		checkUpdatedArrayResults(rt, kBaseQuery, query, kEmptyArraysNs,
								 R"("indexed_array_field":[1,2],"non_indexed_array_field":[99,99,99])", "indexed_array_field",
								 {Variant(1), Variant(2)}, "remove from yourself indexed array field with append");
	}
	{
		const Query query =
			Query(kBaseQuery)
				.Set("indexed_array_field",
					 Variant("array_remove(indexed_array_field, 1) || array_remove_once(non_indexed_array_field, 99) || [3]"),
					 HasExpression_True);
		checkUpdatedArrayResults(
			rt, kBaseQuery, query, kEmptyArraysNs, R"("indexed_array_field":[2,99,99,3],"non_indexed_array_field":[99,99,99])",
			"indexed_array_field", {Variant(2), Variant(99), Variant(99), Variant(3)},
			"mixed remove indexed array field with append remove in non-indexed field and append array (remove scalar)");
	}
}

TEST_F(UpdateArrayTransforms, ArrayRemoveOnce) {
	constexpr std::string_view kEmptyArraysNs = "empty_arrays_ns";
	createEmptyArraysNamespace(kEmptyArraysNs);
	const Query kBaseQuery = Query(kEmptyArraysNs).Where("id", CondSet, {100, 105, 189, 113, 153});
	const auto kEmptyArray = VariantArray().MarkArray();

	{
		// remove once value from empty indexed non array field
		const Query query = Query(kBaseQuery).Set("id", Variant("array_remove_once(id, [99])"), HasExpression_True);
		QueryResults qr;
		const auto err = rt.UpdateErr(query, qr);
		ASSERT_FALSE(err.ok());
		ASSERT_STREQ(err.what(), "Only an array field is expected as first parameter of command 'array_remove_once/array_remove'");
	}
	{
		const Query query =
			Query(kBaseQuery).Set("indexed_array_field", Variant("array_remove_once(indexed_array_field, [])"), HasExpression_True);
		checkUpdatedArrayResults(rt, kBaseQuery, query, kEmptyArraysNs, R"("indexed_array_field":[],"non_indexed_array_field":[])",
								 "indexed_array_field", kEmptyArray, "remove once empty array from empty indexed array");
	}
	{
		const Query query =
			Query(kBaseQuery).Set("indexed_array_field", Variant("array_remove_once(indexed_array_field, [1, 99])"), HasExpression_True);
		checkUpdatedArrayResults(rt, kBaseQuery, query, kEmptyArraysNs, R"("indexed_array_field":[],"non_indexed_array_field":[])",
								 "indexed_array_field", kEmptyArray, "remove once values from empty indexed array");
	}
	{
		const Query query = Query(kBaseQuery)
								.Set("indexed_array_field",
									 Variant("array_remove_once(indexed_array_field, [1, 2, 3, 99]) || [99, 99, 99]"), HasExpression_True);
		checkUpdatedArrayResults(rt, kBaseQuery, query, kEmptyArraysNs, R"("indexed_array_field":[99,99,99],"non_indexed_array_field":[])",
								 "indexed_array_field", {Variant(99), Variant(99), Variant(99)},
								 "remove once non-used values from empty indexed array with append");
	}
	{
		const Query query =
			Query(kBaseQuery).Set("indexed_array_field", Variant(R"(array_remove_once(indexed_array_field, 'Boo'))"), HasExpression_True);
		checkUpdatedArrayResults(rt, kBaseQuery, query, kEmptyArraysNs, R"("indexed_array_field":[99,99,99],"non_indexed_array_field":[])",
								 "indexed_array_field", {Variant(99), Variant(99), Variant(99)},
								 "remove once string non-used values from numeric indexed array");
	}
	{
		const Query query =
			Query(kBaseQuery).Set("indexed_array_field", Variant("array_remove_once(indexed_array_field, [])"), HasExpression_True);
		checkUpdatedArrayResults(rt, kBaseQuery, query, kEmptyArraysNs, R"("indexed_array_field":[99,99,99],"non_indexed_array_field":[])",
								 "indexed_array_field", {Variant(99), Variant(99), Variant(99)},
								 "remove once empty array from non empty indexed array");
	}
	{
		const Query query =
			Query(kBaseQuery).Set("indexed_array_field", Variant("array_remove_once(indexed_array_field, [1, 2, 3])"), HasExpression_True);
		checkUpdatedArrayResults(rt, kBaseQuery, query, kEmptyArraysNs, R"("indexed_array_field":[99,99,99],"non_indexed_array_field":[])",
								 "indexed_array_field", {Variant(99), Variant(99), Variant(99)},
								 "remove once non-used values from indexed array");
	}
	{
		const Query query =
			Query(kBaseQuery)
				.Set("indexed_array_field", Variant("array_remove_once(indexed_array_field, [99, 99]) || []"), HasExpression_True);
		checkUpdatedArrayResults(rt, kBaseQuery, query, kEmptyArraysNs, R"("indexed_array_field":[99],"non_indexed_array_field":[])",
								 "indexed_array_field", VariantArray{Variant(99)}.MarkArray(),
								 "remove one value twice from indexed array with duplicates and with append empty array");
	}
}

TEST_F(UpdateArrayTransforms, ArrayRemoveNonIndexed) {
	constexpr std::string_view kEmptyArraysNs = "empty_arrays_ns";
	createEmptyArraysNamespace(kEmptyArraysNs);
	const Query kBaseQuery = Query(kEmptyArraysNs).Where("id", CondSet, {100, 105, 189, 113, 153});

	{
		const Query query =
			Query(kBaseQuery).Set("non_indexed_array_field", Variant("non_indexed_array_field || [99, 99, 99]"), HasExpression_True);
		checkUpdatedArrayResults(rt, kBaseQuery, query, kEmptyArraysNs, R"("indexed_array_field":[],"non_indexed_array_field":[99,99,99])",
								 "non_indexed_array_field", {Variant(int64_t(99)), Variant(int64_t(99)), Variant(int64_t(99))},
								 "add array to empty non-indexed array");
	}
	{
		const Query query = Query(kBaseQuery)
								.Set("non_indexed_array_field", Variant(R"(array_remove_once(non_indexed_array_field, '99') || [1, 2])"),
									 HasExpression_True);
		checkUpdatedArrayResults(rt, kBaseQuery, query, kEmptyArraysNs, R"("indexed_array_field":[],"non_indexed_array_field":[99,99,1,2])",
								 "non_indexed_array_field",
								 {Variant(int64_t(99)), Variant(int64_t(99)), Variant(int64_t(1)), Variant(int64_t(2))},
								 "remove value from non-indexed array with append array");
	}
	{
		const Query query =
			Query(kBaseQuery).Set("non_indexed_array_field", Variant("array_remove(non_indexed_array_field, [99])"), HasExpression_True);
		checkUpdatedArrayResults(rt, kBaseQuery, query, kEmptyArraysNs, R"("indexed_array_field":[],"non_indexed_array_field":[1,2])",
								 "non_indexed_array_field", {Variant(int64_t(1)), Variant(int64_t(2))},
								 "remove with duplicates from non indexed array");
	}
}

TEST_F(UpdateArrayTransforms, ArrayRemoveSparseStrings) {
	rt.OpenNamespace(default_namespace);
	DefineNamespaceDataset(default_namespace, {IndexDeclaration{idIdxName_, "hash", "int", IndexOpts().PK(), 0},
											   IndexDeclaration{"str_h_field", "hash", "string", IndexOpts().Array().Sparse(), 0},
											   IndexDeclaration{"str_h_empty", "hash", "string", IndexOpts().Array().Sparse(), 0},
											   IndexDeclaration{"str_t_field", "tree", "string", IndexOpts().Array().Sparse(), 0},
											   IndexDeclaration{"str_t_empty", "tree", "string", IndexOpts().Array().Sparse(), 0}});
	constexpr std::string_view json =
		R"json({
				"id": 1,
				"str_h_field" : ["1", "2", "3", "3"],
				"str_t_field": ["11","22","33","33"],
			})json";
	rt.UpsertJSON(default_namespace, json);
	ASSERT_EQ(rt.ExecSQL("UPDATE test_namespace SET str_h_empty = [], str_t_empty = [] WHERE id = 1;").Count(), 1);

	constexpr int resCount = 1;
	const Query kBaseQuery = Query(default_namespace).Where("id", CondEq, {resCount});
	{
		const Query query = Query(kBaseQuery).Set("str_h_empty", Variant("array_remove_once(str_h_empty, [])"), HasExpression_True);
		checkUpdatedArrayResults(rt, kBaseQuery, query, default_namespace,
								 R"("str_h_field":["1","2","3","3"],"str_t_field":["11","22","33","33"],"str_h_empty":[])", "str_h_empty",
								 VariantArray().MarkArray(), "Step 1.1", resCount);
	}
	{
		const Query query = Query(kBaseQuery).Set("str_h_empty", Variant("array_remove_once([], str_h_empty)"), HasExpression_True);
		checkUpdatedArrayResults(rt, kBaseQuery, query, default_namespace,
								 R"("str_h_field":["1","2","3","3"],"str_t_field":["11","22","33","33"],"str_h_empty":[])", "str_h_empty",
								 VariantArray().MarkArray(), "Step 1.2", resCount);
	}
	{
		const Query query = Query(kBaseQuery).Set("str_h_empty", Variant("array_remove_once(str_h_empty, ['1'])"), HasExpression_True);
		checkUpdatedArrayResults(rt, kBaseQuery, query, default_namespace,
								 R"("str_h_field":["1","2","3","3"],"str_t_field":["11","22","33","33"],"str_h_empty":[])", "str_h_empty",
								 VariantArray().MarkArray(), "Step 1.3", resCount);
	}
	{
		const Query query =
			Query(kBaseQuery).Set("str_h_empty", Variant("array_remove_once(str_h_empty, str_h_field)"), HasExpression_True);
		checkUpdatedArrayResults(rt, kBaseQuery, query, default_namespace,
								 R"("str_h_field":["1","2","3","3"],"str_t_field":["11","22","33","33"],"str_h_empty":[])", "str_h_empty",
								 VariantArray().MarkArray(), "Step 1.4", resCount);
	}
	{
		const Query query =
			Query(kBaseQuery).Set("str_h_field", Variant("array_remove_once(str_h_field, str_h_empty)"), HasExpression_True);
		checkUpdatedArrayResults(rt, kBaseQuery, query, default_namespace,
								 R"("str_h_field":["1","2","3","3"],"str_t_field":["11","22","33","33"],"str_h_empty":[])", "str_h_field",
								 {Variant("1"), Variant("2"), Variant("3"), Variant("3")}, "Step 1.5", resCount);
	}
	{
		const Query query = Query(kBaseQuery).Set("str_h_empty", Variant("array_remove(str_h_field, ['1','3'])"), HasExpression_True);
		checkUpdatedArrayResults(rt, kBaseQuery, query, default_namespace,
								 R"("str_h_field":["1","2","3","3"],"str_t_field":["11","22","33","33"],"str_h_empty":["2"])",
								 "str_h_empty", VariantArray{Variant("2")}.MarkArray(), "Step 1.6", resCount);
	}
	{
		const Query query = Query(kBaseQuery).Set("str_h_empty", Variant("array_remove(['1'], str_h_empty)"), HasExpression_True);
		checkUpdatedArrayResults(rt, kBaseQuery, query, default_namespace,
								 R"("str_h_field":["1","2","3","3"],"str_t_field":["11","22","33","33"],"str_h_empty":["1"])",
								 "str_h_empty", VariantArray{Variant("1")}.MarkArray(), "Step 1.7", resCount);
	}
	{
		const Query query =
			Query(kBaseQuery)
				.Set("str_h_field", Variant("array_remove(str_h_field, ['1','3','first']) || ['POCOMAXA']"), HasExpression_True);
		checkUpdatedArrayResults(rt, kBaseQuery, query, default_namespace,
								 R"("str_h_field":["2","POCOMAXA"],"str_t_field":["11","22","33","33"],"str_h_empty":["1"])", "str_h_field",
								 {Variant("2"), Variant("POCOMAXA")}, "Step 1.8", resCount);
	}

	{
		const Query query = Query(kBaseQuery).Set("str_t_empty", Variant("array_remove_once(str_t_empty, [])"), HasExpression_True);
		checkUpdatedArrayResults(
			rt, kBaseQuery, query, default_namespace,
			R"("str_h_field":["2","POCOMAXA"],"str_t_field":["11","22","33","33"],"str_h_empty":["1"],"str_t_empty":[])", "str_t_empty",
			VariantArray().MarkArray(), "Step 2.1", resCount);
	}
	{
		const Query query = Query(kBaseQuery).Set("str_t_empty", Variant("array_remove_once(str_t_empty, ['1'])"), HasExpression_True);
		checkUpdatedArrayResults(
			rt, kBaseQuery, query, default_namespace,
			R"("str_h_field":["2","POCOMAXA"],"str_t_field":["11","22","33","33"],"str_h_empty":["1"],"str_t_empty":[])", "str_t_empty",
			VariantArray().MarkArray(), "Step 2.2", resCount);
	}
	{
		const Query query =
			Query(kBaseQuery).Set("str_t_empty", Variant("array_remove_once(str_t_empty, str_t_field)"), HasExpression_True);
		checkUpdatedArrayResults(
			rt, kBaseQuery, query, default_namespace,
			R"("str_h_field":["2","POCOMAXA"],"str_t_field":["11","22","33","33"],"str_h_empty":["1"],"str_t_empty":[])", "str_t_empty",
			VariantArray().MarkArray(), "Step 2.3", resCount);
	}
	{
		const Query query =
			Query(kBaseQuery).Set("str_t_empty", Variant("array_remove(str_t_empty, ['11','33','32'])"), HasExpression_True);
		checkUpdatedArrayResults(
			rt, kBaseQuery, query, default_namespace,
			R"("str_h_field":["2","POCOMAXA"],"str_t_field":["11","22","33","33"],"str_h_empty":["1"],"str_t_empty":[])", "str_t_empty",
			VariantArray().MarkArray(), "Step 2.4", resCount);
	}
	{
		const Query query = Query(kBaseQuery).Set("str_t_empty", Variant("array_remove(['7'], str_t_empty)"), HasExpression_True);
		checkUpdatedArrayResults(
			rt, kBaseQuery, query, default_namespace,
			R"("str_h_field":["2","POCOMAXA"],"str_t_field":["11","22","33","33"],"str_h_empty":["1"],"str_t_empty":["7"])", "str_t_empty",
			VariantArray{Variant("7")}.MarkArray(), "Step 2.5", resCount);
	}
	{
		const Query query =
			Query(kBaseQuery)
				.Set("str_t_field", Variant("array_remove_once(str_t_field, ['11', '33',  'first']) || ['POCOMAXA']"), HasExpression_True);
		checkUpdatedArrayResults(
			rt, kBaseQuery, query, default_namespace,
			R"("str_h_field":["2","POCOMAXA"],"str_t_field":["22","33","POCOMAXA"],"str_h_empty":["1"],"str_t_empty":["7"])", "str_t_field",
			{Variant("22"), Variant("33"), Variant("POCOMAXA")}, "Step 2.6", resCount);
	}

	{
		const Query query =
			Query(kBaseQuery)
				.Set("str_h_empty", Variant("array_remove_once(str_h_empty,   str_t_empty) || ['007','XXX']"), HasExpression_True);
		checkUpdatedArrayResults(
			rt, kBaseQuery, query, default_namespace,
			R"("str_h_field":["2","POCOMAXA"],"str_t_field":["22","33","POCOMAXA"],"str_h_empty":["1","007","XXX"],"str_t_empty":["7"])",
			"str_h_empty", {Variant("1"), Variant("007"), Variant("XXX")}, "Step 3.1", resCount);
	}
	{
		const Query query =
			Query(kBaseQuery)
				.Set("str_t_field", Variant("[ '7', 'XXX' ]  ||  array_remove_once( str_t_field , str_h_field ) "), HasExpression_True);
		checkUpdatedArrayResults(
			rt, kBaseQuery, query, default_namespace,
			R"("str_h_field":["2","POCOMAXA"],"str_t_field":["7","XXX","22","33"],"str_h_empty":["1","007","XXX"],"str_t_empty":["7"])",
			"str_t_field", {Variant("7"), Variant("XXX"), Variant("22"), Variant("33")}, "Step 3.2", resCount);
	}
	{
		const Query query = Query(kBaseQuery).Set("str_t_field", Variant("array_remove_once( str_t_field , '22' \t) "), HasExpression_True);
		checkUpdatedArrayResults(
			rt, kBaseQuery, query, default_namespace,
			R"("str_h_field":["2","POCOMAXA"],"str_t_field":["7","XXX","33"],"str_h_empty":["1","007","XXX"],"str_t_empty":["7"])",
			"str_t_field", {Variant("7"), Variant("XXX"), Variant("33")}, "Step 3.3", resCount);
	}
}

TEST_F(UpdateArrayTransforms, ArrayRemoveSparseDoubles) {
	rt.OpenNamespace(default_namespace);
	DefineNamespaceDataset(default_namespace, {IndexDeclaration{idIdxName_, "hash", "int", IndexOpts().PK(), 0},
											   IndexDeclaration{"double_field", "tree", "double", IndexOpts().Array().Sparse(), 0},
											   IndexDeclaration{"double_empty", "tree", "double", IndexOpts().Array().Sparse(), 0}});
	rt.UpsertJSON(default_namespace, R"json({"id": 1, "double_field": [1.11,2.22,3.33,3.33]})json");
	ASSERT_EQ(rt.ExecSQL("UPDATE test_namespace SET double_empty = [] WHERE id = 1;").Count(), 1);

	constexpr int resCount = 1;
	const Query kBaseQuery = Query(default_namespace).Where("id", CondEq, {resCount});
	{
		const Query query = Query(kBaseQuery).Set("double_empty", Variant("array_remove(double_empty, [])"), HasExpression_True);
		checkUpdatedArrayResults(rt, kBaseQuery, query, default_namespace, R"("double_field":[1.11,2.22,3.33,3.33],"double_empty":[])",
								 "double_empty", VariantArray{}.MarkArray(), "ArrayRemoveSparseDoubles Step 1.1", resCount);
	}
	{
		const Query query =
			Query(kBaseQuery).Set("double_empty", Variant("array_remove_once(double_empty, double_field) || [0.07]"), HasExpression_True);
		checkUpdatedArrayResults(rt, kBaseQuery, query, default_namespace, R"("double_field":[1.11,2.22,3.33,3.33],"double_empty":[0.07])",
								 "double_empty", VariantArray{Variant(0.07)}.MarkArray(), "ArrayRemoveSparseDoubles Step 1.2", resCount);
	}
	{
		const Query query =
			Query(kBaseQuery).Set("double_field", Variant("[7.77] || array_remove(double_field, double_empty)"), HasExpression_True);
		checkUpdatedArrayResults(
			rt, kBaseQuery, query, default_namespace, R"("double_field":[7.77,1.11,2.22,3.33,3.33],"double_empty":[0.07])", "double_field",
			{Variant(7.77), Variant(1.11), Variant(2.22), Variant(3.33), Variant(3.33)}, "ArrayRemoveSparseDoubles Step 1.3", resCount);
	}
	{
		const Query query =
			Query(kBaseQuery).Set("double_field", Variant("array_remove_once(double_field, [3.33,3.33,1.11,99])"), HasExpression_True);
		checkUpdatedArrayResults(rt, kBaseQuery, query, default_namespace, R"("double_field":[7.77,2.22],"double_empty":[0.07])",
								 "double_field", {Variant(7.77), Variant(2.22)}, "ArrayRemoveSparseDoubles Step 1.4", resCount);
	}
}

TEST_F(UpdateArrayTransforms, ArrayRemoveSparseBooleans) {
	rt.OpenNamespace(default_namespace);
	DefineNamespaceDataset(default_namespace, {IndexDeclaration{idIdxName_, "hash", "int", IndexOpts().PK(), 0},
											   IndexDeclaration{"bool_field", "-", "bool", IndexOpts().Array().Sparse(), 0},
											   IndexDeclaration{"bool_empty", "-", "bool", IndexOpts().Array().Sparse(), 0}});
	rt.UpsertJSON(default_namespace, R"json({"id": 1, "bool_field": [true,true,false,false]})json");
	ASSERT_EQ(rt.ExecSQL("UPDATE test_namespace SET bool_empty = [] WHERE id = 1;").Count(), 1);

	constexpr int resCount = 1;
	const Query kBaseQuery = Query(default_namespace).Where("id", CondEq, {resCount});
	{
		const Query query = Query(kBaseQuery).Set("bool_empty", Variant("array_remove(bool_empty, [])"), HasExpression_True);
		checkUpdatedArrayResults(rt, kBaseQuery, query, default_namespace, R"("bool_field":[true,true,false,false],"bool_empty":[])",
								 "bool_empty", VariantArray().MarkArray(), "ArrayRemoveSparseBooleans Step 1.1", resCount);
	}
	{
		const Query query =
			Query(kBaseQuery).Set("bool_empty", Variant("array_remove_once(bool_empty, bool_field) || [1]"), HasExpression_True);
		checkUpdatedArrayResults(rt, kBaseQuery, query, default_namespace, R"("bool_field":[true,true,false,false],"bool_empty":[true])",
								 "bool_empty", VariantArray{Variant(true)}.MarkArray(), "ArrayRemoveSparseBooleans Step 1.2", resCount);
	}
	{
		const Query query = Query(kBaseQuery).Set("bool_field", Variant("array_remove_once(bool_field, bool_empty)"), HasExpression_True);
		checkUpdatedArrayResults(rt, kBaseQuery, query, default_namespace, R"("bool_field":[true,false,false],"bool_empty":[true])",
								 "bool_field", {Variant(true), Variant(false), Variant(false)}, "ArrayRemoveSparseBooleans Step 1.3",
								 resCount);
	}
	{
		const Query query =
			Query(kBaseQuery)
				.Set("bool_field", Variant("[true] || array_remove(bool_field, [false]) || array_remove_once(bool_empty, [0])"),
					 HasExpression_True);
		checkUpdatedArrayResults(rt, kBaseQuery, query, default_namespace, R"("bool_field":[true,true,true],"bool_empty":[true])",
								 "bool_field", {Variant(true), Variant(true), Variant(true)}, "ArrayRemoveSparseBooleans Step 1.4",
								 resCount);
	}
}

TEST_F(UpdateArrayTransforms, ArrayRemoveWithSql) {
	defineDefaultNamespace();
	addNestedDataset();

	// Remove from array_field with expression substantially
	{
		auto updateQuery = Query::FromSQL(
			"update test_namespace set array_field = [0] || array_remove(array_field, [3,2,1])"
			" || array_remove_once(indexed_array_field, 99) || [7,9]");
		const auto qrUpdate = rt.UpdateQR(updateQuery);

		// Check if array_field was modified properly
		for (auto it : qrUpdate) {
			Item item = it.GetItem(false);
			expectItemJsonValid(it);
			VariantArray values = item["array_field"];
			ASSERT_EQ(values.size(), 1 + 8 + 2);  // [0] || [11,22,33,44,55,66,77,88] || [7,9] remove 99
			int i = 0;							  // 1
			for (; i < 9; ++i) {
				ASSERT_EQ(values[i].As<int>(), i * 11);	 // +8
			}
			ASSERT_EQ(values[i++].As<int>(), 7);
			ASSERT_EQ(values[i].As<int>(), 9);	// +2
		}
	}

	// Remove scalar value of an array_field
	{
		auto updateQuery = Query::FromSQL("update test_namespace set array_field = array_remove(array_field, 7)");
		const auto qrUpdate = rt.UpdateQR(updateQuery);

		// Check if array_field was modified properly
		for (auto it : qrUpdate) {
			Item item = it.GetItem(false);
			expectItemJsonValid(it);
			VariantArray values = item["array_field"];
			ASSERT_EQ(values.size(), 1 + 8 + 1);  // [0,11,22,33,44,55,66,77,88,9] remove 7
			int i = 0;							  // 1
			for (; i < 9; ++i) {
				ASSERT_EQ(values[i].As<int>(), i * 11);	 // +8
			}
			ASSERT_EQ(values[i].As<int>(), 9);	// +1
		}
	}

	// Remove & concatenate for string array field
	{
		auto updateQuery =
			Query::FromSQL(R"(update test_namespace set string_array = array_remove(string_array, ['first']) || ['POCOMAXA'])");
		const auto qrUpdate = rt.UpdateQR(updateQuery);

		// Check if array_field was modified properly
		for (auto it : qrUpdate) {
			Item item = it.GetItem(false);
			expectItemJsonValid(it);
			VariantArray values = item["string_array"];
			ASSERT_EQ(values.size(), 3);
			ASSERT_EQ(values[0].As<std::string>(), "second");
			ASSERT_EQ(values[1].As<std::string>(), "third");
			ASSERT_EQ(values[2].As<std::string>(), "POCOMAXA");
		}
	}

	// Remove scalar value from string array field
	{
		std::vector<std::string> words({"second", "third", "POCOMAXA"});
		for (size_t idx = 0, sz = words.size(); idx < sz; ++idx) {
			const auto& word = words[idx];
			auto updateQuery = Query::FromSQL(R"(update test_namespace set string_array = array_remove(string_array, ')" + word + R"('))");
			const auto qrUpdate = rt.UpdateQR(updateQuery);
			// Check if array_field was modified properly
			for (auto it : qrUpdate) {
				Item item = it.GetItem(false);
				expectItemJsonValid(it);
				VariantArray values = item["string_array"];
				ASSERT_EQ(values.size(), sz - 1 - idx);
				for (size_t i = 0, sz1 = values.size(); i < sz1; ++i) {
					ASSERT_EQ(values[i].As<std::string>(), words[i + idx + 1]);
				}
			}
		}
	}

	// Remove scalar value from bool array field
	{
		std::vector<std::string> boolVals({"false", "true"});
		for (size_t idx = 0, sz = boolVals.size(); idx < sz; ++idx) {
			const auto& boolVal = boolVals[idx];
			auto updateQuery = Query::FromSQL("update test_namespace set bool_array = array_remove(bool_array, " + boolVal + ")");
			const auto qrUpdate = rt.UpdateQR(updateQuery);
			// Check if array_field was modified properly
			for (auto it : qrUpdate) {
				Item item = it.GetItem(false);
				expectItemJsonValid(it);
				VariantArray values = item["bool_array"];
				ASSERT_EQ(values.size(), sz - 1 - idx);
				for (const auto& value : values) {
					ASSERT_EQ(value.As<bool>(), true);
				}
			}
		}
	}

	// Remove array value from bool array field
	{
		std::vector<std::string> boolVals({"true", "false"});
		for (size_t idx = 0, sz = boolVals.size(); idx < sz; ++idx) {
			const auto& boolVal = boolVals[idx];
			auto updateQuery = Query::FromSQL("update test_namespace set bool_array2 = array_remove(bool_array2, [" + boolVal + "])");
			const auto qrUpdate = rt.UpdateQR(updateQuery);
			// Check if array_field was modified properly
			for (auto it : qrUpdate) {
				Item item = it.GetItem(false);
				expectItemJsonValid(it);
				VariantArray values = item["bool_array2"];
				ASSERT_EQ(values.size(), sz - 1 - idx);
				for (const auto& value : values) {
					ASSERT_EQ(value.As<bool>(), false);
				}
			}
		}
	}

	// Remove value from array_field by index of an array_field
	{
		auto updateQuery = Query::FromSQL("update test_namespace set array_field = array_remove(array_field, array_field[0])");
		const auto qrUpdate = rt.UpdateQR(updateQuery);

		// Check if array_field was modified properly
		for (auto it : qrUpdate) {
			Item item = it.GetItem(false);
			expectItemJsonValid(it);
			VariantArray values = item["array_field"];
			ASSERT_EQ(values.size(), 9);  // [11,22,33,44,55,66,77,88,9] remove 0
			int i = 0;
			for (; i < 8; ++i) {
				ASSERT_EQ(values[i].As<int>(), (i + 1) * 11);  // +8
			}
			ASSERT_EQ(values[i].As<int>(), 9);	// +1
		}
	}

	// Remove value from int_field2{88} of an array_field
	{
		auto updateQuery = Query::FromSQL("update test_namespace set array_field = array_remove(array_field, int_field2)");
		const auto qrUpdate = rt.UpdateQR(updateQuery);

		// Check if array_field was modified properly
		for (auto it : qrUpdate) {
			Item item = it.GetItem(false);
			expectItemJsonValid(it);
			VariantArray values = item["array_field"];
			ASSERT_EQ(values.size(), 8);  // [11,22,33,44,55,66,77,9] remove 88
			int i = 0;
			for (; i < 7; ++i) {
				ASSERT_EQ(values[i].As<int>(), (i + 1) * 11);  // +7
			}
			ASSERT_EQ(values[i].As<int>(), 9);	// +1
		}
	}

	// Remove all elements from array_field. Destroy itself
	{
		auto updateQuery = Query::FromSQL("update test_namespace set array_field = array_remove(array_field, array_field)");
		const auto qrUpdate = rt.UpdateQR(updateQuery);

		// Check if array_field was modified properly
		for (auto it : qrUpdate) {
			Item item = it.GetItem(false);
			expectItemJsonValid(it);
			VariantArray values = item["array_field"];
			ASSERT_TRUE(values.empty());
		}
	}
}

TEST_F(UpdateArrayTransforms, TestUpdateExpressionConcatScalarNamesOperand) {
	defineDefaultNamespace();
	fillDefaultNamespace();

	for (const auto& [expression, token] : std::initializer_list<std::pair<std::string_view, std::string_view>>{
			 {"indexed_array_field || 1", "1"},
			 {"1 || indexed_array_field", "1"},
			 {"int_field || indexed_array_field", "int_field"},
			 {"indexed_array_field || null", "null"},
			 {"indexed_array_field || now(sec)", "now(sec)"},
			 {"indexed_array_field || now('nsec')", "now('nsec')"},
			 {"indexed_array_field || flat_array_len(indexed_array_field)", "flat_array_len(indexed_array_field)"},
			 {R"(indexed_array_field || flat_array_len("indexed_array_field"))", R"(flat_array_len("indexed_array_field"))"},
		 }) {
		QueryResults qr;
		const auto err = rt.UpdateErr(Query{default_namespace}
										  .Where(idIdxName_, CondEq, 0)
										  .Set(indexedArrayField_, Variant{std::string{expression}}, HasExpression_True),
									  qr);
		ASSERT_EQ(err.code(), errParams) << expression << ": " << err.what();
		EXPECT_THAT(err.what(),
					::testing::HasSubstr("Unable to use scalar values in the arrays concatenation expressions: " + std::string{token}))
			<< expression;
	}
}

TEST_F(UpdateArrayTransforms, TestUpdateExpressionNullArrayLiteral) {
	defineDefaultNamespace();
	fillDefaultNamespace();

	QueryResults qr;
	auto err = rt.UpdateErr(
		Query{default_namespace}.Where(idIdxName_, CondEq, 0).Set("array_field", Variant{std::string{"[null]||[]"}}, HasExpression_True),
		qr);
	ASSERT_TRUE(err.ok()) << err.what();
	ASSERT_EQ(qr.Count(), 1);
	VariantArray values = qr.begin().GetItem(false)["array_field"];
	ASSERT_EQ(values.size(), 1);
	EXPECT_TRUE(values.front().IsNullValue());
}

}  // namespace reindexer_tests
