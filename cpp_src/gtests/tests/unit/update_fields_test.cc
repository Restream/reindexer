#include "core/cjson/tagsmatcher.h"
#include "gmock/gmock.h"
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
using reindexer::HasExpression_True;

class [[nodiscard]] UpdateScalarFields : public NamespaceDatasetTestBase {};

TEST_F(UpdateScalarFields, TestUpdateIndexedField) {
	defineDefaultNamespace();
	fillDefaultNamespace();

	const Query updateQuery{Query(default_namespace).Where(intField_, CondGe, Variant(static_cast<int>(500))).Set(stringField_, "bingo!")};
	rt.Update(updateQuery);

	const auto qrAll = rt.Select(Query(default_namespace).Where(intField_, CondGe, Variant(static_cast<int>(500))));
	ASSERT_GT(qrAll.Count(), 0);
	for (auto it : qrAll) {
		Item item = it.GetItem(false);
		Variant val = item[stringField_];
		ASSERT_TRUE(val.Type().Is<reindexer::KeyValueType::String>());
		ASSERT_EQ(val.As<std::string>(), "bingo!");
		expectItemJsonValid(it);
	}
}

TEST_F(UpdateScalarFields, TestUpdateNonindexedField) {
	defineDefaultNamespace();
	addNestedDataset();

	const Query updateQuery{Query(default_namespace).Where("id", CondGe, Variant("1500")).Set("nested.bonus", static_cast<int>(100500))};
	auto qrUpdate = rt.UpdateQR(updateQuery);
	ASSERT_EQ(qrUpdate.Count(), 500);

	const auto qrAll = rt.Select(Query(default_namespace).Where("id", CondGe, Variant("1500")));
	ASSERT_EQ(qrAll.Count(), 500);
	for (auto it : qrAll) {
		Item item = it.GetItem(false);
		Variant val = item["nested.bonus"];
		ASSERT_TRUE(val.Type().Is<reindexer::KeyValueType::Int64>());
		ASSERT_TRUE(val.As<int64_t>() == 100500);
		expectItemJsonValid(it);
	}
}

TEST_F(UpdateScalarFields, TestUpdateSparseField) {
	defineDefaultNamespace();
	addNestedDataset();

	const Query updateQuery{Query(default_namespace).Where("id", CondGe, Variant("1500")).Set("sparse_field", static_cast<int>(100500))};
	auto qrUpdate = rt.UpdateQR(updateQuery);
	ASSERT_EQ(qrUpdate.Count(), 500);

	const auto qrAll = rt.Select(Query(default_namespace).Where("id", CondGe, Variant("1500")));
	ASSERT_EQ(qrAll.Count(), 500);
	for (auto it : qrAll) {
		Item item = it.GetItem(false);
		Variant val = item["sparse_field"];
		ASSERT_TRUE(val.Type().Is<reindexer::KeyValueType::Int64>());
		ASSERT_TRUE(val.As<int>() == 100500);
		expectItemJsonValid(it);
	}
}

TEST_F(UpdateScalarFields, TestUpdateNonIndexFieldWithNull) {
	defineDefaultNamespace();
	addNestedDataset();

	auto qr = rt.ExecSQL("update test_namespace set extra = null where id = 1001;");
	ASSERT_EQ(qr.Count(), 1);

	for (auto& it : qr) {
		Item item(it.GetItem(false));
		Variant fieldVal = item["extra"];
		ASSERT_TRUE(fieldVal.Type().Is<reindexer::KeyValueType::Null>());
	}
}

TEST_F(UpdateScalarFields, TestUpdateIndexedFieldWithNull) {
	defineDefaultNamespace();
	fillDefaultNamespace();

	QueryResults qr;
	auto err = rt.reindexer->ExecSQL("update test_namespace set string_field = null where id = 1;", qr);
	EXPECT_FALSE(err.ok());
}

TEST_F(UpdateScalarFields, TestUpdateEmptyIndexedField) {
	defineDefaultNamespace();
	addNestedDataset();

	Query q = Query(default_namespace)
				  .Where("id", CondEq, Variant(1001))
				  .Set(emptyField_, Variant("NEW GENERATION"))
				  .Set(indexedArrayField_, {Variant(static_cast<int>(4)), Variant(static_cast<int>(5)), Variant(static_cast<int>(6))});
	auto cnt = rt.Update(q);
	ASSERT_EQ(cnt, 1);

	auto qr2 = rt.ExecSQL("select * from test_namespace where id = 1001;");
	ASSERT_EQ(qr2.Count(), 1);
	for (auto it : qr2) {
		Item item = it.GetItem(false);

		Variant val = item[emptyField_];
		ASSERT_TRUE(val.As<std::string>() == "NEW GENERATION");

		std::string_view json = item.GetJSON();
		ASSERT_TRUE(json.find_first_of("\"empty_field\":\"NEW GENERATION\"") != std::string::npos);

		VariantArray arrayVals = item[indexedArrayField_];
		ASSERT_EQ(arrayVals.size(), 3);
		ASSERT_EQ(arrayVals[0].As<int>(), 4);
		ASSERT_EQ(arrayVals[1].As<int>(), 5);
		ASSERT_EQ(arrayVals[2].As<int>(), 6);
	}
}

class [[nodiscard]] UpdateJsonStructure : public NamespaceDatasetTestBase {};

// Test of the curious case: https://github.com/restream/reindexer/-/issues/697
// Updating entire object field and some indexed field at once.
TEST_F(UpdateJsonStructure, TestUpdateTwoFields) {
	// Set and fill Database
	defineDefaultNamespace();
	fillDefaultNamespace();

	// Try to update 2 fields at once: indexed field 'stringField_'
	// + adding and setting a new object-field called 'very_nested'
	const Query updateQuery = Query(default_namespace)
								  .Where(idIdxName_, CondEq, 1)
								  .Set(stringField_, "Bingo!")
								  .SetObject("very_nested", R"({"id":111, "name":"successfully updated!"})");
	const auto qrUpdate = rt.UpdateQR(updateQuery);
	ASSERT_EQ(qrUpdate.Count(), 1);
	// Make sure:
	// 1. JSON of the item is correct
	// 2. every new set&updated field has a correct value
	for (auto it : qrUpdate) {
		expectItemJsonValid(it);

		Item item = it.GetItem(false);
		Variant strField = item[stringField_];
		EXPECT_TRUE(strField.Type().Is<reindexer::KeyValueType::String>());
		EXPECT_TRUE(strField.As<std::string>() == "Bingo!");
		EXPECT_TRUE(item["very_nested.id"].As<int>() == 111);
		EXPECT_TRUE(item["very_nested.name"].As<std::string>() == "successfully updated!");
	}
}

static void addAndSetNonindexedField(ReindexerTestApi<reindexer::Reindexer>& rt, const std::string& ns,
									 const std::string& updateFieldPath) {
	QueryResults qrUpdate;
	Query updateQuery{Query(ns).Where("nested.bonus", CondGe, Variant(500)).Set(updateFieldPath, static_cast<int64_t>(777))};
	Error err = rt.UpdateErr(updateQuery, qrUpdate);
	ASSERT_TRUE(err.ok()) << err.what();

	QueryResults qrAll;
	err = rt.SelectErr(Query(ns).Where("nested.bonus", CondGe, Variant(500)), qrAll);
	ASSERT_TRUE(err.ok()) << err.what();

	for (QueryResults::Iterator it : qrAll) {
		Item item = it.GetItem(false);
		Variant val = item[updateFieldPath.c_str()];
		ASSERT_TRUE(val.Type().Is<reindexer::KeyValueType::Int64>());
		ASSERT_EQ(val.As<int64_t>(), 777);
		expectItemJsonValid(it);
	}
}

TEST_F(UpdateJsonStructure, AddsFieldUnderNewObject) {
	defineDefaultNamespace();
	addNestedDataset();
	addAndSetNonindexedField(rt, default_namespace, "nested3.extrabonus");
}

TEST_F(UpdateJsonStructure, AddsFieldUnderNewChildOfExistingObject) {
	defineDefaultNamespace();
	addNestedDataset();
	addAndSetNonindexedField(rt, default_namespace, "nested2.nested3.extrabonus");
}

TEST_F(UpdateJsonStructure, AddsFieldUnderTwoNewObjects) {
	defineDefaultNamespace();
	addNestedDataset();
	addAndSetNonindexedField(rt, default_namespace, "nested3.nested4.extrabonus");
}

// Update 2 fields with one query in this order: object field, ordinary field of type String
// https://github.com/restream/reindexer/-/tree/issue_777
TEST_F(UpdateJsonStructure, TestUpdateObjectFieldWithScalar) {
	// Define namespace's schema and fill with data
	defineDefaultNamespace();
	addNestedDataset();

	// Prepare and execute Update query
	Query q = Query(default_namespace).Set("int_field", 7).Set("extra", 8).SetObject("nested2", Variant(R"({"bonus2":13,"extra2":"new"})"));
	auto qr = rt.UpdateQR(q);
	ASSERT_GT(qr.Count(), 0);

	// Check in the loop that all the updated fields have correct values
	for (auto it : qr) {
		reindexer::Item item = it.GetItem(false);

		Variant intVal = item["int_field"];
		ASSERT_TRUE(intVal.Type().Is<reindexer::KeyValueType::Int>());
		ASSERT_EQ(intVal.As<int>(), 7);
		Variant extraVal = item["extra"];
		ASSERT_TRUE(extraVal.Type().Is<reindexer::KeyValueType::Int64>());
		ASSERT_EQ(extraVal.As<int>(), 8);

		std::string_view json = item.GetJSON();
		std::string_view::size_type pos = json.find(R"("nested2":{"bonus2":13,"extra2":"new"})");
		ASSERT_TRUE(pos != std::string_view::npos);

		Variant bonus2Val = item["nested2.bonus2"];
		ASSERT_TRUE(bonus2Val.Type().Is<reindexer::KeyValueType::Int64>());
		ASSERT_EQ(bonus2Val.As<int>(), 13);
		Variant extra2Val = item["nested2.extra2"];
		ASSERT_TRUE(extra2Val.Type().Is<reindexer::KeyValueType::String>());
		ASSERT_EQ(extra2Val.As<std::string>(), "new");
	}
}

TEST_F(UpdateJsonStructure, TestDropField) {
	defineDefaultNamespace();
	addNestedDataset();

	auto qr = rt.ExecSQL("update test_namespace drop extra where id >= 1000 and id < 1010;");
	ASSERT_EQ(qr.Count(), 10);
	for (auto it : qr) {
		Item item(it.GetItem(false));
		VariantArray val = item["extra"];
		EXPECT_TRUE(val.empty());
		EXPECT_TRUE(item.GetJSON().find("extra") == std::string::npos);
	}

	auto qr2 = rt.ExecSQL("update test_namespace drop nested.bonus where id >= 1005 and id < 1010;");
	ASSERT_EQ(qr2.Count(), 5);
	for (auto it : qr2) {
		Item item(it.GetItem(false));
		VariantArray val = item["nested.bonus"];
		EXPECT_TRUE(val.empty());
		EXPECT_TRUE(item.GetJSON().find("nested.bonus") == std::string::npos);
	}

	QueryResults qr3;
	auto err = rt.reindexer->ExecSQL("update test_namespace drop string_field where id >= 1000 and id < 1010;", qr3);
	ASSERT_FALSE(err.ok());

	auto qr4 = rt.ExecSQL("update test_namespace drop nested2 where id >= 1030 and id <= 1040;");
	for (auto it : qr4) {
		Item item(it.GetItem(false));
		EXPECT_TRUE(item.GetJSON().find("nested2") == std::string::npos);
	}
}

class [[nodiscard]] UpdateValueConversion : public NamespaceDatasetTestBase {};

static void checkFieldConversion(ReindexerTestApi<reindexer::Reindexer>& rt, const std::string& ns, const std::string& updateFieldPath,
								 const VariantArray& newValue, const VariantArray& updatedValue, reindexer::KeyValueType sourceType,
								 bool expectFail) {
	const Query selectQuery{Query(ns).Where("id", CondGe, Variant("500"))};
	QueryResults qrUpdate;
	Query updateQuery = selectQuery;
	updateQuery.Set(updateFieldPath, newValue);
	Error err = rt.UpdateErr(updateQuery, qrUpdate);
	if (expectFail) {
		if (err.ok()) {
			for (QueryResults::Iterator it : qrUpdate) {
				expectItemJsonValid(it, true);
			}
		}
		ASSERT_TRUE(!err.ok());
	} else {
		ASSERT_TRUE(err.ok()) << err.what();
		ASSERT_GT(qrUpdate.Count(), 0);

		QueryResults qrAll;
		err = rt.SelectErr(selectQuery, qrAll);
		ASSERT_TRUE(err.ok()) << err.what();
		ASSERT_EQ(qrAll.Count(), qrUpdate.Count());

		for (QueryResults::Iterator it : qrAll) {
			Item item = it.GetItem(false);
			VariantArray val = item[updateFieldPath];
			ASSERT_EQ(val.size(), updatedValue.size());
			if (sourceType.Is<reindexer::KeyValueType::Undefined>()) {
				ASSERT_TRUE(val == newValue) << "expected:" << val.Dump() << "\n;actual:" << newValue.Dump();
			} else {
				for (const Variant& v : val) {
					ASSERT_TRUE(v.Type().IsSame(sourceType)) << v.Type().Name();
				}
			}
			ASSERT_TRUE(val == updatedValue) << "expected:" << val.Dump() << "\n;actual:" << updatedValue.Dump();
			expectItemJsonValid(it);
		}
	}
}

TEST_F(UpdateValueConversion, TestIntIndexedFieldConversion) {
	defineDefaultNamespace();
	fillDefaultNamespace();

	checkFieldConversion(rt, default_namespace, intField_, {Variant(static_cast<double>(13.33f))}, {Variant(static_cast<int>(13.33f))},
						 reindexer::KeyValueType::Int{}, false);

	checkFieldConversion(rt, default_namespace, intField_, {Variant(static_cast<int64_t>(13))}, {Variant(static_cast<int>(13))},
						 reindexer::KeyValueType::Int{}, false);

	checkFieldConversion(rt, default_namespace, intField_, {Variant(static_cast<bool>(false))}, {Variant(static_cast<int>(0))},
						 reindexer::KeyValueType::Int{}, false);

	checkFieldConversion(rt, default_namespace, intField_, {Variant(static_cast<bool>(true))}, {Variant(static_cast<int>(1))},
						 reindexer::KeyValueType::Int{}, false);

	checkFieldConversion(rt, default_namespace, intField_, {Variant(std::string("100500"))}, {Variant(static_cast<int>(100500))},
						 reindexer::KeyValueType::Int{}, false);

	checkFieldConversion(rt, default_namespace, intField_, {Variant(std::string("Jesus Christ"))}, {Variant()},
						 reindexer::KeyValueType::Int{}, true);
}

TEST_F(UpdateValueConversion, TestDoubleIndexedFieldConversion) {
	defineDefaultNamespace();
	fillDefaultNamespace();

	checkFieldConversion(rt, default_namespace, doubleField_, {Variant(static_cast<int>(13333))}, {Variant(static_cast<double>(13333.0f))},
						 reindexer::KeyValueType::Double{}, false);
	checkFieldConversion(rt, default_namespace, doubleField_, {Variant(static_cast<int64_t>(13333))},
						 {Variant(static_cast<double>(13333.0f))}, reindexer::KeyValueType::Double{}, false);
	checkFieldConversion(rt, default_namespace, doubleField_, {Variant(static_cast<bool>(false))}, {Variant(static_cast<double>(0.0f))},
						 reindexer::KeyValueType::Double{}, false);
	checkFieldConversion(rt, default_namespace, doubleField_, {Variant(static_cast<bool>(true))}, {Variant(static_cast<double>(1.0f))},
						 reindexer::KeyValueType::Double{}, false);
	checkFieldConversion(rt, default_namespace, doubleField_, {Variant(std::string("100500.1"))},
						 {Variant(static_cast<double>(100500.100000))}, reindexer::KeyValueType::Double{}, false);
	checkFieldConversion(rt, default_namespace, doubleField_, {Variant(std::string("Jesus Christ"))}, {Variant()},
						 reindexer::KeyValueType::Double{}, true);
}

TEST_F(UpdateValueConversion, TestBoolIndexedFieldConversion) {
	defineDefaultNamespace();
	fillDefaultNamespace();

	checkFieldConversion(rt, default_namespace, boolField_, {Variant(static_cast<int>(100500))}, {Variant(true)},
						 reindexer::KeyValueType::Bool{}, false);
	checkFieldConversion(rt, default_namespace, boolField_, {Variant(static_cast<int64_t>(100500))}, {Variant(true)},
						 reindexer::KeyValueType::Bool{}, false);
	checkFieldConversion(rt, default_namespace, boolField_, {Variant(static_cast<double>(100500.1))}, {Variant(true)},
						 reindexer::KeyValueType::Bool{}, false);
	checkFieldConversion(rt, default_namespace, boolField_, {Variant(std::string("1"))}, {Variant(true)}, reindexer::KeyValueType::Bool{},
						 false);
	checkFieldConversion(rt, default_namespace, boolField_, {Variant(std::string("-70.0e-3"))}, {Variant(true)},
						 reindexer::KeyValueType::Bool{}, false);
	checkFieldConversion(rt, default_namespace, boolField_, {Variant(std::string("0"))}, {Variant(false)}, reindexer::KeyValueType::Bool{},
						 false);
	checkFieldConversion(rt, default_namespace, boolField_, {Variant(std::string("TrUe"))}, {Variant(true)},
						 reindexer::KeyValueType::Bool{}, false);
	checkFieldConversion(rt, default_namespace, boolField_, {Variant(std::string("fALsE"))}, {Variant(false)},
						 reindexer::KeyValueType::Bool{}, false);
}

TEST_F(UpdateValueConversion, TestStringIndexedFieldConversion) {
	defineDefaultNamespace();
	fillDefaultNamespace();

	checkFieldConversion(rt, default_namespace, stringField_, {Variant(static_cast<int>(100500))}, {Variant("100500")},
						 reindexer::KeyValueType::String{}, false);
	checkFieldConversion(rt, default_namespace, stringField_, {Variant(true)}, {Variant(std::string("true"))},
						 reindexer::KeyValueType::String{}, false);
	checkFieldConversion(rt, default_namespace, stringField_, {Variant(false)}, {Variant(std::string("false"))},
						 reindexer::KeyValueType::String{}, false);
}

TEST_F(UpdateValueConversion, TestIntNonindexedFieldConversion) {
	defineDefaultNamespace();
	addNestedDataset();

	checkFieldConversion(rt, default_namespace, "nested.bonus", {Variant(static_cast<double>(13.33f))},
						 {Variant(static_cast<double>(13.33f))}, reindexer::KeyValueType::Double{}, false);
	checkFieldConversion(rt, default_namespace, "nested.bonus", {Variant(static_cast<int>(13))}, {Variant(static_cast<int64_t>(13))},
						 reindexer::KeyValueType::Int64{}, false);
	checkFieldConversion(rt, default_namespace, "nested.bonus", {Variant(static_cast<bool>(false))}, {Variant(static_cast<bool>(false))},
						 reindexer::KeyValueType::Bool{}, false);
	checkFieldConversion(rt, default_namespace, "nested.bonus", {Variant(static_cast<bool>(true))}, {Variant(static_cast<bool>(true))},
						 reindexer::KeyValueType::Bool{}, false);
	checkFieldConversion(rt, default_namespace, "nested.bonus", {Variant(std::string("100500"))}, {Variant(std::string("100500"))},
						 reindexer::KeyValueType::String{}, false);
	checkFieldConversion(rt, default_namespace, "nested.bonus", {Variant(std::string("Jesus Christ"))},
						 {Variant(std::string("Jesus Christ"))}, reindexer::KeyValueType::String{}, false);
}

TEST_F(UpdateValueConversion, TestIndexedArrayFieldConversion) {
	defineDefaultNamespace();
	fillDefaultNamespace();

	checkFieldConversion(
		rt, default_namespace, indexedArrayField_,
		{Variant(static_cast<double>(1.33f)), Variant(static_cast<double>(2.33f)), Variant(static_cast<double>(3.33f)),
		 Variant(static_cast<double>(4.33f))},
		{Variant(static_cast<int>(1)), Variant(static_cast<int>(2)), Variant(static_cast<int>(3)), Variant(static_cast<int>(4))},
		reindexer::KeyValueType::Int{}, false);
}

TEST_F(UpdateValueConversion, TestNonIndexedArrayFieldConversion) {
	defineDefaultNamespace();
	addNestedDataset();

	VariantArray value{Variant(3.33f), Variant(4.33), Variant(5.33), Variant(6.33)};
	checkFieldConversion(rt, default_namespace, "array_field", value, value, reindexer::KeyValueType::Undefined{}, false);
}

class [[nodiscard]] UpdateTagsMatcher : public NamespaceDatasetTestBase {};

TEST_F(UpdateTagsMatcher, TestUpdateNewFieldCheckTmVersion) {
	defineDefaultNamespace();
	fillDefaultNamespace();

	auto check = [this](const Query& query, int tmVersion) {
		auto qrUpdate = rt.UpdateQR(query);
		ASSERT_EQ(qrUpdate.Count(), 1);
		ASSERT_EQ(qrUpdate.GetTagsMatcher(0).version(), tmVersion);
	};

	auto qr = rt.Select(Query(default_namespace).Where(idIdxName_, CondEq, 1));
	ASSERT_EQ(qr.Count(), 1);
	auto tmVersion = qr.GetTagsMatcher(0).version();
	Query updateQuery = Query(default_namespace).Where(idIdxName_, CondEq, 1).Set("some_new_field", "some_value");

	// Make sure the version increases by 1 when one new tag with non-object content is added
	check(updateQuery, ++tmVersion);

	// Make sure the version not change when the same update query applied
	check(updateQuery, tmVersion);

	updateQuery.SetObject("new_obj_field", R"({"id":111, "name":"successfully updated!"})");

	// Make sure that tm version updates correctly when new tags are added:
	// +1 by tag very_nested,
	// +1 by all new tags processed in ItemModifier::modifyCJSON for SetObject-method
	// version was not changed by the merge of the two compatible tagsmatchers
	check(updateQuery, tmVersion += 2);

	// Make sure that if no new tags were added to the tagsmatcher during the update,
	// then the version of the tagsmatcher will not change
	check(updateQuery, tmVersion);
}

// Tags, added by the rejected update, would never be replicated: the next update of the same field does not change tagsmatcher's version
TEST_F(UpdateTagsMatcher, RejectedUpdateExpressionDoesNotChangeTagsMatcher) {
	constexpr std::string_view kNewField = "brand_new";
	defineDefaultNamespace();
	rt.AddIndex(default_namespace, reindexer::IndexDef{"comp_idx", {idIdxName_, intField_}, "hash", "composite", IndexOpts()});
	fillDefaultNamespace();

	const auto getTmVersion = [this] { return rt.Select(Query{default_namespace}.Limit(1)).GetTagsMatcher(0).version(); };
	const auto tmVersion = getTmVersion();

	for (const auto& [expression, message] : std::initializer_list<std::pair<std::string_view, std::string_view>>{
			 {"skip_embedding()", "Function 'skip_embedding' is not supported"},
			 {"comp_idx", "Composite indexes are not supported in UPDATE expressions: comp_idx"},
			 {"comp_idx + 1", "Composite indexes are not supported in UPDATE expressions: comp_idx"},
		 }) {
		for (const std::string_view field : {"brand_new", "brand_new[0]", "brand_new.nested[*].field"}) {
			for (const int id : {-1, 1}) {
				const Query queries[]{
					Query{default_namespace}.Where(idIdxName_, CondEq, id).Set(field, Variant{std::string{expression}}, HasExpression_True),
					// Valid new field precedes the invalid one
					Query{default_namespace}
						.Where(idIdxName_, CondEq, id)
						.Set("another_new", 1)
						.Set(field, Variant{std::string{expression}}, HasExpression_True),
				};
				for (const auto& query : queries) {
					QueryResults qr;
					const auto err = rt.UpdateErr(query, qr);
					EXPECT_EQ(err.code(), errParams) << query.GetSQL() << ": " << err.what();
					EXPECT_THAT(err.what(), ::testing::HasSubstr(message)) << query.GetSQL();
					EXPECT_EQ(getTmVersion(), tmVersion) << query.GetSQL();
				}
			}
		}
	}

	const auto qr = rt.UpdateQR(Query{default_namespace}.Where(idIdxName_, CondEq, 1).Set(kNewField, 1));
	ASSERT_EQ(qr.Count(), 1);
	EXPECT_EQ(qr.begin().GetItem(false)[kNewField].As<int>(), 1);
	EXPECT_EQ(getTmVersion(), tmVersion + 1);
}

}  // namespace reindexer_tests
