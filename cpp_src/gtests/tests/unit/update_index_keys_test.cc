#include "namespace_dataset_test_base.h"
#include "tools/serilize/wrserializer.h"

namespace reindexer_tests {

using QueryResults = reindexer::QueryResults;
using Item = reindexer::Item;
using reindexer::IndexOpts;
using reindexer::Variant;
using reindexer::VariantArray;

class [[nodiscard]] UpdateIndexKeys : public NamespaceDatasetTestBase {};

TEST_F(UpdateIndexKeys, TestUpdatePkFieldNoConditions) {
	defineDefaultNamespace();
	fillDefaultNamespace();

	auto qrCount = rt.ExecSQL("select count(*) from test_namespace");
	auto qr = rt.ExecSQL("update test_namespace set id = id + " + std::to_string(qrCount.TotalCount() + 100));
	ASSERT_GT(qr.Count(), 0);
	int i = 0;
	for (auto& it : qr) {
		Item item = it.GetItem(false);
		Variant intFieldVal = item[idIdxName_];
		ASSERT_EQ(static_cast<int>(intFieldVal), i + qrCount.TotalCount() + 100);
		i++;
	}
}

TEST_F(UpdateIndexKeys, CompositeUpdateWithJSON) {
	const std::string kCompositeIdxName = "composite_idx";
	const std::string kIntFieldPath = "object.value";
	constexpr std::string_view kItem1JSON = R"json({"id":1,"object":{"value":10}})json";
	constexpr std::string_view kItem2JSON = R"json({"id":2,"object":{"value":5}})json";
	constexpr std::string_view kExpectedResultJSON = R"json({"id":1,"object":{"value":5,"new_field":"str"}})json";

	rt.OpenNamespace(default_namespace);
	DefineNamespaceDataset(default_namespace, {IndexDeclaration{idIdxName_, "hash", "int", IndexOpts().PK(), 0}});
	rt.AddIndex(default_namespace, reindexer::IndexDef(intField_, {kIntFieldPath}, "hash", "int", IndexOpts()));
	rt.AddIndex(default_namespace, reindexer::IndexDef(kCompositeIdxName, {intField_}, "hash", "composite", IndexOpts()));

	rt.UpsertJSON(default_namespace, kItem1JSON);
	rt.UpsertJSON(default_namespace, kItem2JSON);

	reindexer::WrSerializer ser;
	auto qr = rt.UpdateQR(
		Query(default_namespace).SetObject("object", R"json({ "value": 5, "new_field": "str" })json").Where(idIdxName_, CondEq, 1));
	ASSERT_EQ(qr.Count(), 1);
	auto err = qr.begin().GetJSON(ser, false);
	ASSERT_TRUE(err.ok()) << err.what();
	ASSERT_EQ(ser.Slice(), kExpectedResultJSON);

	qr = rt.Select(Query(default_namespace).Where(kCompositeIdxName, CondEq, {VariantArray::Create({10})}));
	EXPECT_EQ(qr.Count(), 0) << qr.ToLocalQr().Dump();
	qr = rt.Select(Query(default_namespace).Where(kCompositeIdxName, CondEq, {VariantArray::Create({5})}).Sort(idIdxName_, SortOrder::Asc));
	ASSERT_EQ(qr.Count(), 2) << qr.ToLocalQr().Dump();
	ser.Reset();
	err = qr.begin().GetJSON(ser, false);
	ASSERT_TRUE(err.ok()) << err.what();
	EXPECT_EQ(ser.Slice(), kExpectedResultJSON);
	ser.Reset();
	err = (qr.begin() + 1).GetJSON(ser, false);
	ASSERT_TRUE(err.ok()) << err.what();
	EXPECT_EQ(ser.Slice(), kItem2JSON);
}

TEST_F(UpdateIndexKeys, CompositeAndArray) {
	static constexpr char kFieldId[] = "id";
	static constexpr char kFieldV1[] = "v1";
	static constexpr char kFieldV2[] = "v2";
	static constexpr char kFieldV3[] = "v3";
	static constexpr char kFieldV4[] = "v4";
	static constexpr char kFieldV1V2[] = "v1_v2";
	static constexpr char kFieldV3V4[] = "v3_4";
	static constexpr char kFieldArray[] = "array";

	rt.OpenNamespace(default_namespace);
	DefineNamespaceDataset(
		default_namespace,
		{IndexDeclaration{kFieldId, "hash", "int", IndexOpts().PK(), 0}, IndexDeclaration{kFieldV1, "hash", "int", IndexOpts(), 0},
		 IndexDeclaration{kFieldV2, "tree", "int", IndexOpts(), 0}, IndexDeclaration{kFieldV3, "hash", "int", IndexOpts(), 0},
		 IndexDeclaration{kFieldV4, "hash", "string", IndexOpts(), 0},
		 IndexDeclaration{std::string(kFieldV1) + "+" + kFieldV2 + "=" + kFieldV1V2, "hash", "composite", IndexOpts(), 0},
		 IndexDeclaration{std::string(kFieldV3) + "+" + kFieldV4 + "=" + kFieldV3V4, "hash", "composite", IndexOpts(), 0},
		 IndexDeclaration{kFieldArray, "hash", "int", IndexOpts().Array(), 0}});
	rt.UpsertJSON(default_namespace, R"({"id":1, "array":[1,2,3], "v1": 1, "v2":200, "v3":1000, "v4":"v4"})");

	const auto checkResult = [](QueryResults& res, std::string_view item) {
		if (!item.empty()) {
			ASSERT_EQ(res.Count(), 1);
			reindexer::WrSerializer ser;
			auto err = res.begin().GetJSON(ser, false);
			ASSERT_TRUE(err.ok()) << err.what();
			ASSERT_EQ(ser.Slice(), item);
		} else {
			ASSERT_EQ(res.Count(), 0);
		}
	};
	{
		auto q = Query(default_namespace).Set(kFieldV1, 10).Set(kFieldArray, {10, 11}).Where(kFieldId, CondEq, 1);
		SCOPED_TRACE(q.GetSQL());
		auto result = rt.UpdateQR(q);
		checkResult(result, R"({"id":1,"array":[10,11],"v1":10,"v2":200,"v3":1000,"v4":"v4"})");
	}
	{
		auto q =
			Query(default_namespace).Set(kFieldV1, 20).Set(kFieldV4, "str").Set(kFieldArray, {10, 11, 20, 30}).Where(kFieldId, CondEq, 1);
		SCOPED_TRACE(q.GetSQL());
		auto result = rt.UpdateQR(q);
		checkResult(result, R"({"id":1,"array":[10,11,20,30],"v1":20,"v2":200,"v3":1000,"v4":"str"})");
	}
	{
		auto q = Query(default_namespace).WhereComposite(kFieldV1V2, CondEq, {{Variant(20), Variant(200)}});
		SCOPED_TRACE(q.GetSQL());
		auto result = rt.Select(q);
		checkResult(result, R"({"id":1,"array":[10,11,20,30],"v1":20,"v2":200,"v3":1000,"v4":"str"})");
	}
	{
		auto q = Query(default_namespace).WhereComposite(kFieldV1V2, CondEq, {{Variant(10), Variant(200)}});
		SCOPED_TRACE(q.GetSQL());
		auto result = rt.Select(q);
		checkResult(result, "");
	}
	{
		auto q = Query(default_namespace).Set(kFieldArray, {11, 11}).Set(kFieldV1, 11).Where(kFieldId, CondEq, 1);
		SCOPED_TRACE(q.GetSQL());
		auto result = rt.UpdateQR(q);
		checkResult(result, R"({"id":1,"array":[11,11],"v1":11,"v2":200,"v3":1000,"v4":"str"})");
	}
	{
		auto q = Query(default_namespace).Set(kFieldV1, 12).Set(kFieldArray, {12, 12}).Set(kFieldV4, "a").Where(kFieldId, CondEq, 1);
		SCOPED_TRACE(q.GetSQL());
		auto result = rt.UpdateQR(q);
		checkResult(result, R"({"id":1,"array":[12,12],"v1":12,"v2":200,"v3":1000,"v4":"a"})");
	}
	{
		auto q = Query(default_namespace)
					 .Set(kFieldV1, 22)
					 .Set(kFieldArray, {22, 22})
					 .Set(kFieldV4, "b")
					 .Set(kFieldV2, 22)
					 .Set(kFieldArray, {23, 23})
					 .Set(kFieldV1, 23)
					 .Where(kFieldId, CondEq, 1);
		SCOPED_TRACE(q.GetSQL());
		auto result = rt.UpdateQR(q);
		checkResult(result, R"({"id":1,"array":[23,23],"v1":23,"v2":22,"v3":1000,"v4":"b"})");
	}
}

}  // namespace reindexer_tests
