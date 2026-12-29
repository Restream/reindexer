#include <iostream>
#include "estl/fast_hash_set.h"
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

class [[nodiscard]] UpdateWholeArrays : public NamespaceDatasetTestBase {};

static void checkUpdateArrayFieldResults(std::string_view updateFieldPath, const QueryResults& results, const VariantArray& values) {
	for (auto it : results) {
		Item item = it.GetItem(false);
		VariantArray val = item[updateFieldPath];
		if (values.empty()) {
			ASSERT_EQ(val.size(), 1);
			ASSERT_TRUE(val.IsNullValue()) << (val.empty() ? "<empty>" : val.front().Type().Name());
		} else {
			EXPECT_EQ(val.size(), values.size());
			if (val != values) {
				std::cerr << "val:\n";
				val.Dump(std::cout);
				std::cerr << std::endl;
				std::cerr << "values:\n";
				values.Dump(std::cout);
				std::cerr << std::endl;
				GTEST_FATAL_FAILURE_("");
			}
		}
		expectItemJsonValid(it);
	}
}

static void updateArrayField(ReindexerTestApi<reindexer::Reindexer>& rt, const std::string& ns, std::string_view updateFieldPath,
							 const VariantArray& values) {
	QueryResults qrUpdate;
	{
		SCOPED_TRACE("Checking array update");
		Query updateQuery{Query(ns).Where("id", CondGe, Variant("500")).Set(updateFieldPath, values)};
		Error err = rt.UpdateErr(updateQuery, qrUpdate);
		ASSERT_TRUE(err.ok()) << err.what();
		ASSERT_GT(qrUpdate.Count(), 0);
		SCOPED_TRACE("Checking array update results");
		checkUpdateArrayFieldResults(updateFieldPath, qrUpdate, values);
	}
	{
		SCOPED_TRACE("Checking selection after array update");
		QueryResults qrAll;
		Error err = rt.SelectErr(Query(ns).Where("id", CondGe, Variant("500")), qrAll);
		ASSERT_TRUE(err.ok()) << err.what();
		ASSERT_EQ(qrAll.Count(), qrUpdate.Count());
		checkUpdateArrayFieldResults(updateFieldPath, qrAll, values);
	}
}

TEST_F(UpdateWholeArrays, ClearsAndReplacesUnindexedIntegerArray) {
	defineDefaultNamespace();
	addNestedDataset();
	updateArrayField(rt, default_namespace, "array_field", {});
	updateArrayField(rt, default_namespace, "array_field",
					 {Variant(static_cast<int64_t>(3)), Variant(static_cast<int64_t>(4)), Variant(static_cast<int64_t>(5)),
					  Variant(static_cast<int64_t>(6))});
}

TEST_F(UpdateWholeArrays, ReplacesNestedScalarWithSingleObjectArray) {
	defineDefaultNamespace();
	addNestedDataset();

	auto qr = rt.ExecSQL(R"(update test_namespace set nested.bonus=[{"first":1,"second":2,"third":3}] where id = 1000;)");
	ASSERT_EQ(qr.Count(), 1);

	Item item = qr.begin().GetItem(false);
	std::string_view json = item.GetJSON();
	size_t pos = json.find(R"("nested":{"bonus":[{"first":1,"second":2,"third":3}])");
	ASSERT_TRUE(pos != std::string::npos) << "'nested.bonus' was not updated properly" << json;
}

TEST_F(UpdateWholeArrays, ReplacesNestedScalarWithMultiObjectArray) {
	defineDefaultNamespace();
	addNestedDataset();

	auto qr = rt.ExecSQL(R"(update test_namespace set nested.bonus=[{"id":1},{"id":2},{"id":3},{"id":4}] where id = 1000;)");
	ASSERT_EQ(qr.Count(), 1);

	Item item = qr.begin().GetItem(false);
	ASSERT_EQ(VariantArray(item["nested.bonus"]).size(), 4);

	size_t length = 0;
	std::string_view json = item.GetJSON();
	gason::JsonParser jsonParser;
	ASSERT_NO_THROW(jsonParser.Parse(json, &length));
	ASSERT_GT(length, 0);

	size_t pos = json.find(R"("nested":{"bonus":[{"id":1},{"id":2},{"id":3},{"id":4}])");
	ASSERT_TRUE(pos != std::string::npos) << "'nested.bonus' was not updated properly" << json;
}

TEST_F(UpdateWholeArrays, ReplacesNestedScalarWithSingleIntegerArray) {
	defineDefaultNamespace();
	addNestedDataset();

	auto qr = rt.ExecSQL(R"(update test_namespace set nested.bonus=[0] where id = 1000;)");
	ASSERT_EQ(qr.Count(), 1);

	Item item = qr.begin().GetItem(false);
	std::string_view json = item.GetJSON();
	size_t pos = json.find(R"("nested":{"bonus":[0])");
	ASSERT_NE(pos, std::string::npos) << "'nested.bonus' was not updated properly" << json;
}

TEST_F(UpdateWholeArrays, ClearsAndReplacesUnindexedStringArray) {
	defineDefaultNamespace();
	addNestedDataset();
	updateArrayField(rt, default_namespace, "string_array", {});
	updateArrayField(rt, default_namespace, "string_array",
					 VariantArray::Create({std::string("one"), std::string("two"), std::string("three"), std::string("four")}));
	updateArrayField(rt, default_namespace, "string_array", {Variant(std::string("single one"))});
}

TEST_F(UpdateWholeArrays, ReplacesIndexedArrayWithMultipleIntegers) {
	defineDefaultNamespace();
	fillDefaultNamespace();
	updateArrayField(rt, default_namespace, indexedArrayField_, VariantArray::Create({7, 8, 9, 10, 11, 12, 13}));
}

TEST_F(UpdateWholeArrays, ReplacesIndexedArrayWithSingleElement) {
	defineDefaultNamespace();
	addNestedDataset();

	VariantArray value;
	value.emplace_back(static_cast<int>(77));
	Query q{
		Query(default_namespace).Where(idIdxName_, CondEq, static_cast<int>(1000)).Set(indexedArrayField_, std::move(value.MarkArray()))};
	auto qr = rt.UpdateQR(q);
	ASSERT_EQ(qr.Count(), 1);

	Item item = qr.begin().GetItem(false);
	std::string_view json = item.GetJSON();
	size_t pos = json.find(R"("indexed_array_field":[77])");
	ASSERT_NE(pos, std::string::npos) << "'indexed_array_field' was not updated properly" << json;
}

TEST_F(UpdateWholeArrays, UpdateHeterogeneousArray) {
	constexpr std::string_view kEmptyArraysNs = "empty_namespace";
	constexpr int resCount = 100;
	createEmptyArraysNamespace(kEmptyArraysNs);
	const Query kQueryDummy{"dummy"};

	{
		Query query = Query::FromSQL(R"(UPDATE empty_namespace SET non_indexed_array_field = [1, null])");
		checkUpdatedArrayResults(rt, kQueryDummy, query, kEmptyArraysNs, R"("indexed_array_field":[],"non_indexed_array_field":[1,null])",
								 "non_indexed_array_field", {Variant(int64_t(1)), Variant()},
								 "Checking set heterogeneous non-indexed array with null", resCount);
	}
	{
		Query query = Query::FromSQL(R"(UPDATE empty_namespace SET non_indexed_array_field = [1,-2,3])");
		checkUpdatedArrayResults(rt, kQueryDummy, query, kEmptyArraysNs, R"("indexed_array_field":[],"non_indexed_array_field":[1,-2,3])",
								 "non_indexed_array_field", {Variant(int64_t(1)), Variant(int64_t(-2)), Variant(int64_t(3))},
								 "Set homogeneous non-indexed array", resCount);

		Query query2 = Query::FromSQL(R"(UPDATE empty_namespace SET non_indexed_array_field[1] = -505.6782)");
		checkUpdatedArrayResults(rt, kQueryDummy, query2, kEmptyArraysNs,
								 R"("indexed_array_field":[],"non_indexed_array_field":[1,-505.6782,3])", "non_indexed_array_field",
								 {Variant(int64_t(1)), Variant(-505.6782), Variant(int64_t(3))},
								 "Check the possibility of making a homogeneous indexed array heterogeneous", resCount);
	}
	{
		Query query = Query::FromSQL(R"(UPDATE empty_namespace SET non_indexed_array_field = ['hi',true,'bro'])");
		checkUpdatedArrayResults(rt, kQueryDummy, query, kEmptyArraysNs,
								 R"("indexed_array_field":[],"non_indexed_array_field":["hi",true,"bro"])", "non_indexed_array_field",
								 {Variant("hi"), Variant(true), Variant("bro")}, "Checking set heterogeneous non-indexed array", resCount);
	}
	{
		Query query = Query::FromSQL("UPDATE empty_namespace SET non_indexed_array_field[1] = 3");
		checkUpdatedArrayResults(rt, kQueryDummy, query, kEmptyArraysNs,
								 R"("indexed_array_field":[],"non_indexed_array_field":["hi",3,"bro"])", "non_indexed_array_field",
								 {Variant("hi"), Variant(int64_t(3)), Variant("bro")},
								 "Checking overwrite in heterogeneous array one item via scalar value (middle)", resCount);
	}
	{
		Query query = Query::FromSQL("UPDATE empty_namespace SET non_indexed_array_field[2] = 24");
		checkUpdatedArrayResults(rt, kQueryDummy, query, kEmptyArraysNs,
								 R"("indexed_array_field":[],"non_indexed_array_field":["hi",3,24])", "non_indexed_array_field",
								 {Variant("hi"), Variant(int64_t(3)), Variant(int64_t(24))},
								 "Checking overwrite in heterogeneous array one item via scalar value (last)", resCount);
	}
	{
		Query query = Query::FromSQL("UPDATE empty_namespace SET non_indexed_array_field[0] = 81");
		checkUpdatedArrayResults(rt, kQueryDummy, query, kEmptyArraysNs, R"("indexed_array_field":[],"non_indexed_array_field":[81,3,24])",
								 "non_indexed_array_field", {Variant(int64_t(81)), Variant(int64_t(3)), Variant(int64_t(24))},
								 "Checking overwrite in heterogeneous array one item via scalar value (first)", resCount);
	}
	{
		Query query = Query::FromSQL("UPDATE empty_namespace SET non_indexed_array_field = 183042");
		checkUpdatedArrayResults(rt, kQueryDummy, query, kEmptyArraysNs, R"("indexed_array_field":[],"non_indexed_array_field":183042)",
								 "non_indexed_array_field", {Variant(int64_t(183042))},
								 "Checking overwrite heterogeneous non-indexed array by single scalar value", resCount);
	}
	{
		Query query = Query::FromSQL(R"(UPDATE empty_namespace SET non_indexed_array_field = ['pocomaxa','forever',true])");
		checkUpdatedArrayResults(rt, kQueryDummy, query, kEmptyArraysNs,
								 R"("indexed_array_field":[],"non_indexed_array_field":["pocomaxa","forever",true])",
								 "non_indexed_array_field", {Variant("pocomaxa"), Variant("forever"), Variant(true)},
								 "Checking overwrite non-indexed scalar with heterogeneous array", resCount);
	}
	{
		Query query = Query::FromSQL(R"(UPDATE empty_namespace SET non_indexed_array_field = [3.14,9811,'Boom'])");
		checkUpdatedArrayResults(rt, kQueryDummy, query, kEmptyArraysNs,
								 R"("indexed_array_field":[],"non_indexed_array_field":[3.14,9811,"Boom"])", "non_indexed_array_field",
								 {Variant(3.14), Variant(int64_t(9811)), Variant("Boom")},
								 "Checking overwrite non-indexed array with heterogeneous array", resCount);
	}
	{
		Query query = Query::FromSQL("UPDATE empty_namespace SET non_indexed_array_field = 3.14");
		checkUpdatedArrayResults(rt, kQueryDummy, query, kEmptyArraysNs, R"("indexed_array_field":[],"non_indexed_array_field":3.14)",
								 "non_indexed_array_field", {Variant(3.14)},
								 "Checking overwrite heterogeneous non-indexed array with scalar value (double)", resCount);
	}

	{
		Query query = Query::FromSQL(R"(UPDATE empty_namespace SET indexed_array_field = ['2',3])");
		checkUpdatedArrayResults(rt, kQueryDummy, query, kEmptyArraysNs, R"("indexed_array_field":[2,3],"non_indexed_array_field":3.14)",
								 "indexed_array_field", {Variant(2), Variant(3)},
								 "Checking set heterogeneous indexed array with conversion", resCount);
	}
	{
		Query query = Query::FromSQL("UPDATE empty_namespace SET indexed_array_field = 4");
		checkUpdatedArrayResults(rt, kQueryDummy, query, kEmptyArraysNs, R"("indexed_array_field":4,"non_indexed_array_field":3.14)",
								 "indexed_array_field", VariantArray{Variant(4)}.MarkArray(),
								 "Checking set heterogeneous indexed array with scalar value (int)", resCount);
	}
	{
		Query query = Query::FromSQL(R"(UPDATE empty_namespace SET indexed_array_field = ['111',222,333])");
		checkUpdatedArrayResults(rt, kQueryDummy, query, kEmptyArraysNs,
								 R"("indexed_array_field":[111,222,333],"non_indexed_array_field":3.14)", "indexed_array_field",
								 {Variant(111), Variant(222), Variant(333)},
								 "Checking overwrite scalar value field with heterogeneous array", resCount);
	}
	{
		const auto description = "Checking update of heterogeneous indexed array with invalid element - expected failure";
		Query query = Query::FromSQL(R"(UPDATE empty_namespace SET indexed_array_field = [555,'BOO'])");
		QueryResults qr;
		auto err = rt.UpdateErr(query, qr);
		ASSERT_FALSE(err.ok()) << description;
		ASSERT_STREQ(err.what(), "Can't convert 'BOO' to number") << description;
	}
	{
		Query query = Query::FromSQL(R"(UPDATE empty_namespace SET indexed_array_field[0] = '777')");
		checkUpdatedArrayResults(rt, kQueryDummy, query, kEmptyArraysNs,
								 R"("indexed_array_field":[777,222,333],"non_indexed_array_field":3.14)", "indexed_array_field",
								 {Variant(777), Variant(222), Variant(333)},
								 "Checking overwrite in heterogeneous indexed array one item via scalar value", resCount);
	}
	{
		Query query = Query::FromSQL(R"(UPDATE empty_namespace SET indexed_array_field = ['333', 33])");
		checkUpdatedArrayResults(rt, kQueryDummy, query, kEmptyArraysNs, R"("indexed_array_field":[333,33],"non_indexed_array_field":3.14)",
								 "indexed_array_field", {Variant(333), Variant(33)},
								 "Checking overwrite indexed array field with heterogeneous array", resCount);
	}
}

TEST_F(UpdateWholeArrays, UpdateArrayIndexFieldWithSeveralJsonPaths) {
	struct [[nodiscard]] Values {
		std::vector<std::string> valsList, newValsList;
	};
	const int fieldsCnt = 5;
	const int valsPerFieldCnt = 4;
	std::vector<Values> fieldsValues(fieldsCnt);
	for (int i = 0; i < fieldsCnt; ++i) {
		for (int j = 0; j < valsPerFieldCnt; ++j) {
			fieldsValues[i].valsList.emplace_back(fmt::format("data{}{}", i, j));
			fieldsValues[i].newValsList.emplace_back(fmt::format("data{}{}", i, j + i));
		}
	}

	enum class [[nodiscard]] OpT { Insert, Update };

	auto makeFieldsList = [&fieldsValues](const reindexer::fast_hash_set<int>& indexes, OpT type) {
		auto quote = type == OpT::Insert ? '"' : '\'';
		std::vector<std::string> Values::* list = type == OpT::Insert ? &Values::valsList : &Values::newValsList;
		const auto fieldsListTmplt = fmt::runtime(type == OpT::Insert ? R"({}"field{}": [{}])" : R"({}field{} = [{}])");
		std::string fieldsList;
		for (int idx : indexes) {
			std::string fieldList;
			for (const auto& data : fieldsValues[idx].*list) {
				fieldList += std::string(fieldList.empty() ? "" : ", ") + quote + data + quote;
			}
			fieldsList += fmt::format(fieldsListTmplt, fieldsList.empty() ? "" : ", ", idx, fieldList);
		}
		return fieldsList;
	};

	auto makeItem = [&makeFieldsList](int id, const reindexer::fast_hash_set<int>& indexes) {
		auto list = makeFieldsList(indexes, OpT::Insert);
		return fmt::format(R"({{"id": {}{}}})", id, (list.empty() ? "" : ", ") + list);
	};

	auto makeUpdate = [this, &makeFieldsList](int id, const reindexer::fast_hash_set<int>& indexes) {
		return fmt::format("UPDATE {} SET {} WHERE id = {}", default_namespace, makeFieldsList(indexes, OpT::Update), id);
	};

	struct [[nodiscard]] TestCase {
		reindexer::fast_hash_set<int> insertIdxs, updateIdxs;
		auto expected() const {
			auto res = insertIdxs;
			res.insert(updateIdxs.begin(), updateIdxs.end());
			return res;
		}
	};

	std::vector<TestCase> testCases{
		{{}, {0}},
		{{}, {2}},
		{{}, {0, 1, 2}},
		{{2, 3, 4}, {0}},
		{{3}, {0, 2, 4}},
		{{0, 3, 4}, {2, 1}},
		{{0, 1, 2, 3}, {4}},
		{{0, 1, 2}, {3, 4}},
		{{0, 2, 3}, {1, 4}},
		{{4}, {0, 1, 2, 3}},
		{{3, 4}, {0, 2, 1}},
		{{}, {0, 1, 2, 3, 4}},
		{{0, 1, 2, 3, 4}, {0}},
		{{0, 3, 4}, {0, 3, 4}},
		{{0, 1, 2}, {2, 3, 1}},
		{{0, 3, 4}, {2, 3, 4}},
		{{0, 1, 3}, {0, 1, 2, 3, 4}},
		{{0, 1, 2, 3, 4}, {0, 1, 2, 3, 4}},
	};

	rt.OpenNamespace(default_namespace);
	rt.AddIndex(default_namespace, {"id", "hash", "int", IndexOpts().PK()});
	rt.AddIndex(default_namespace, {"array_index", reindexer::JsonPaths{"field0", "field1", "field2", "field3", "field4"}, "hash", "string",
									IndexOpts().Array()});
	for (size_t i = 0; i < testCases.size(); ++i) {
		rt.UpsertJSON(default_namespace, makeItem(i, testCases[i].insertIdxs));
		{
			auto qr = rt.ExecSQL(makeUpdate(i, testCases[i].updateIdxs));
			ASSERT_EQ(qr.Count(), 1);

			auto item = qr.begin().GetItem(false);
			for (auto idx : testCases[i].expected()) {
				int varArrCnt = 0;
				for (auto&& var : VariantArray(item[fmt::format("field{}", idx)])) {
					const auto& data = testCases[i].updateIdxs.count(idx) ? fieldsValues[idx].newValsList : fieldsValues[idx].valsList;
					ASSERT_EQ(var.As<std::string>(), data[varArrCnt++]);
				}
			}
		}
	}

	// Check that prohibited updating an index array field with several json paths by index name
	QueryResults qr;
	auto err =
		rt.reindexer->ExecSQL(fmt::format("UPDATE {} SET array_index = ['data0', 'data1', 'data2'] WHERE id = 0", default_namespace), qr);
	ASSERT_FALSE(err.ok());
	ASSERT_STREQ(err.what(), "Ambiguity when updating field with several json paths by index name: 'array_index'");
}

TEST_F(UpdateWholeArrays, ArrayRemoveSeveralJsonPathsField) {
	constexpr std::string_view testNS = "remove_arrays_ns";
	const std::string intField0 = "int_field0";
	const std::string intField1 = "int_field1";
	const std::string multiPathArrayField = "array_index";
	const Query kBaseQuery = Query(testNS).Where("id", CondSet, {1, 5, 8, 3});

	rt.OpenNamespace(testNS);
	DefineNamespaceDataset(
		testNS, {IndexDeclaration{idIdxName_, "hash", "int", IndexOpts().PK(), 0},
				 IndexDeclaration{intField0, "hash", "int", IndexOpts(), 0}, IndexDeclaration{intField1, "hash", "int", IndexOpts(), 0}});
	rt.AddIndex(testNS, {multiPathArrayField, reindexer::JsonPaths{intField0, intField1}, "hash", "composite", IndexOpts().Array()});

	static constexpr int sz = 10;
	for (int i = 0; i < sz; ++i) {
		Item item = NewItem(testNS);
		item[idIdxName_] = i;
		item[intField0] = sz - i;
		item[intField1] = sz + i;
		Upsert(testNS, item);
	}

	const Query query =
		Query(kBaseQuery)
			.Set(multiPathArrayField, Variant(fmt::format("array_remove_once({}, ['99'])", multiPathArrayField)), HasExpression_True);
	QueryResults qr;
	auto err = rt.UpdateErr(query, qr);
	ASSERT_FALSE(err.ok());
	ASSERT_EQ(err.what(), fmt::format("Ambiguity when updating field with several json paths by index name: '{}'", multiPathArrayField));
}

TEST_F(UpdateWholeArrays, TestUpdateIndexArrayWithNull) {
	defineDefaultNamespace();
	fillDefaultNamespace();

	auto qr = rt.ExecSQL("update test_namespace set indexed_array_field = null where id = 1;");
	ASSERT_EQ(qr.Count(), 1);
	for (auto& it : qr) {
		Item item(it.GetItem(false));
		VariantArray fieldVal = item[indexedArrayField_];
		ASSERT_TRUE(fieldVal.empty());
	}
}

TEST_F(UpdateWholeArrays, TestUpdateEmptyArrayField) {
	defineDefaultNamespace();
	fillDefaultNamespace();

	auto qr = rt.ExecSQL("update test_namespace set indexed_array_field = [] where id = 1;");
	ASSERT_EQ(qr.Count(), 1);

	Item item(qr.begin().GetItem(false));
	ASSERT_EQ(item[idIdxName_].As<int>(), 1);

	VariantArray arrayFieldVal = item[indexedArrayField_];
	ASSERT_EQ(arrayFieldVal.size(), 0);
}

TEST_F(UpdateWholeArrays, TwistNullUpdate) {
	rt.OpenNamespace(default_namespace);
	DefineNamespaceDataset(default_namespace, {IndexDeclaration{idIdxName_, "hash", "int", IndexOpts().PK(), 0},
											   IndexDeclaration{"array_idx", "hash", "int", IndexOpts().Array().Sparse(true), 0}});

	rt.UpsertJSON(default_namespace, R"json({"id": 3, "array_idx": [1,1]})json");

	const Query query = Query::FromSQL("UPDATE test_namespace SET array_idx = [null, null, null] WHERE id=3");
	rt.Update(query);
	// second update - force read\parsing
	rt.Update(query);
}

TEST_F(UpdateWholeArrays, MultiDimensionalArrayQueryErrors) {
	defineDefaultNamespace();
	fillDefaultNamespace(10);
	const std::string indexedSparseArrayField = "indexed_sparse_array_field";
	rt.AddIndex(default_namespace,
				reindexer::IndexDef{indexedSparseArrayField, {indexedSparseArrayField}, "tree", "int", IndexOpts().Array().Sparse()});

	auto testSet = [this](std::string_view field) {
		SCOPED_TRACE(fmt::format("Running tests for '{}'", field));

		constexpr std::string_view kTupleErrorText =
			"Unable to use 'tuple'-value (array of arrays, array of points, etc) in UPDATE-query. Only single dimensional arrays and "
			"arrays of objects are supported";
		constexpr std::string_view kCompositeErrorText =
			"Unable to use 'composite'-value (object, array of objects, etc) in UPDATE-query. Probably 'object'/'json' type was not "
			"explicitly set in the query";

		QueryResults qr;

		// Set tuple to the field
		auto err = rt.UpdateErr(Query(default_namespace).Set(field, {Variant{VariantArray::Create({1, 2, 3})}}), qr);
		EXPECT_EQ(err.code(), errParams) << err.what();
		EXPECT_EQ(err.what(), kTupleErrorText);

		// Set another tuple to the field
		qr.Clear();
		err = rt.UpdateErr(Query(default_namespace).Set(field, {Variant{VariantArray::Create({1})}}), qr);
		EXPECT_EQ(err.code(), errParams) << err.what();
		EXPECT_EQ(err.what(), kTupleErrorText);

		// Set empty tuple to the field
		qr.Clear();
		err = rt.UpdateErr(Query(default_namespace).Set(field, {Variant{VariantArray::Create(std::initializer_list<int>{})}}), qr);
		EXPECT_EQ(err.code(), errParams) << err.what();
		EXPECT_EQ(err.what(), kTupleErrorText);

		// Set array of tuples to the field
		qr.Clear();
		err = rt.UpdateErr(
			Query(default_namespace).Set(field, {Variant{VariantArray::Create({1, 2, 3})}, Variant{VariantArray::Create({5, 2})}}), qr);
		EXPECT_TRUE(err.ok()) << err.what();
		EXPECT_EQ(qr.Count(), 10);

		// Set array of tuple and int to the field
		qr.Clear();
		err = rt.UpdateErr(Query(default_namespace).Set(field, {Variant{1}, Variant{VariantArray::Create({5, 2})}}), qr);
		EXPECT_TRUE(err.ok()) << err.what();
		EXPECT_EQ(qr.Count(), 10);

		// Set composite to the field
		qr.Clear();
		err = rt.UpdateErr(Query(default_namespace).Set(field, {reindexer::PayloadValue()}), qr);
		EXPECT_EQ(err.code(), errParams) << err.what();
		EXPECT_EQ(err.what(), kCompositeErrorText);

		// Set array of composite and int to the field
		qr.Clear();
		err = rt.UpdateErr(Query(default_namespace).Set(field, {Variant{1}, Variant{reindexer::PayloadValue()}}), qr);
		EXPECT_EQ(err.code(), errParams) << err.what();
		EXPECT_EQ(err.what(), kCompositeErrorText);
	};

	testSet("some_non_idx_field_112211");
	testSet(indexedArrayField_);
	testSet(indexedSparseArrayField);
}

TEST_F(UpdateWholeArrays, ClearNumericCollatedStringArray) {
	constexpr auto kFieldCollateNumericStr{"collate_numeric_str"};

	rt.OpenNamespace(default_namespace, StorageOpts().Enabled(false));
	rt.AddIndex(default_namespace, {"id", "hash", "int", IndexOpts().PK()});
	rt.AddIndex(default_namespace, {kFieldCollateNumericStr, "hash", "string", IndexOpts().Array().SetCollateMode(CollateNumeric)});
	rt.UpsertJSON(default_namespace, R"({"id":1,"collate_numeric_str":["10","20","30"]})");
	rt.UpsertJSON(default_namespace, R"({"id":2,"collate_numeric_str":["20","10"]})");
	rt.UpsertJSON(default_namespace, R"({"id":3,"collate_numeric_str":["10","20"]})");
	rt.UpsertJSON(default_namespace, R"({"id":4,"collate_numeric_str":["10"]})");

	const Query by10{Query(default_namespace).Where(kFieldCollateNumericStr, CondEq, "10")};
	const Query by20{Query(default_namespace).Where(kFieldCollateNumericStr, CondEq, "20")};
	const Query by30{Query(default_namespace).Where(kFieldCollateNumericStr, CondEq, "30")};
	ASSERT_EQ(rt.Select(by10).Count(), 4);
	ASSERT_EQ(rt.Select(by20).Count(), 3);
	ASSERT_EQ(rt.Select(by30).Count(), 1);

	ASSERT_EQ(rt.Update(Query::FromSQL("UPDATE test_namespace SET collate_numeric_str = null WHERE id = 1")), 1);
	auto remaining{rt.Select(by10)};
	ASSERT_EQ(remaining.Count(), 3);
	for (auto& row : remaining) {
		EXPECT_NE(row.GetItem()["id"].As<int>(), 1);
	}
	EXPECT_EQ(rt.Select(by20).Count(), 2);
	EXPECT_EQ(rt.Select(by30).Count(), 0);

	ASSERT_EQ(rt.Update(Query::FromSQL("UPDATE test_namespace SET collate_numeric_str = null")), 4);
	EXPECT_EQ(rt.Select(Query(default_namespace).Where(kFieldCollateNumericStr, CondEmpty, Variant{})).Count(), 4);
	EXPECT_EQ(rt.Select(by10).Count(), 0);
	EXPECT_EQ(rt.Select(by20).Count(), 0);
	EXPECT_EQ(rt.Select(by30).Count(), 0);
}

}  // namespace reindexer_tests
