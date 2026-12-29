#include <set>
#include "distinct_api.h"
#include "gmock/gmock.h"
#include "tools/serilize/wrserializer.h"

namespace reindexer_tests {
using reindexer::Query;
using reindexer::Error;

TEST_F(DistinctApi, Serialize) {
	const std::string sql = "SELECT distinct(v1, v2, v3), * FROM " + default_namespace;
	const std::string json =
		R"#({"namespace":"test_namespace","limit":-1,"offset":0,"req_total":"disabled","explain":false,"type":"select","select_with_rank":false,"select_filter":[],"select_functions":[],"sort":[],"filters":[],"merge_queries":[],"aggregations":[{"type":"distinct","sort":[],"fields":["v1","v2","v3"]}]})#";
	{
		Query q{Query::FromSQL(sql)};
		ASSERT_EQ(sql, q.GetSQL());
	}
	{
		Query q{Query(default_namespace).Distinct("v1", "v2", "v3")};
		ASSERT_EQ(sql, q.GetSQL());
		ASSERT_EQ(json, q.GetJSON());
	}
	{
		auto q = Query::FromJSON(json);
		ASSERT_EQ(sql, q.GetSQL());
		ASSERT_EQ(json, q.GetJSON());
	}
}

TEST_F(DistinctApi, Verify) {
	rt.AddIndex(default_namespace, {"vi1", "hash", "int", reindexer::IndexOpts{}});
	rt.AddIndex(default_namespace, {"vi2", "hash", "string", reindexer::IndexOpts{}});

	auto insertItem = [&](std::string_view json) {
		Item item = NewItem(default_namespace);
		Error err = item.FromJSON(json);
		ASSERT_TRUE(err.ok()) << err.what();
		Upsert(default_namespace, item);
		saveItem(std::move(item), default_namespace);
	};
	auto verify = [this]() {
		auto q = Query::FromSQL("SELECT distinct(v0,v1,v2),* from " + default_namespace);
		auto res = rt.Select(q);
		Verify(res, std::move(q), *rt.reindexer);
	};

	insertItem(R"#({"id":0,"v0":1,"v1":2.12,"v2":"string"})#");
	verify();
	insertItem(R"#({"id":1,"v0":3,"v1":3.12,"v2":"string"})#");
	verify();
	insertItem(R"#({"id":2,"v0":4,"v1":3.12,"v2":"string"})#");
	verify();
	insertItem(R"#({"id":3,"v0":4,"v1":3.12})#");
	verify();
	insertItem(R"#({"id":4,"v1":3.12})#");
	verify();
	insertItem(R"#({"id":5})#");
	verify();
	insertItem(R"#({"id":6,"v0":"4","v1":3.12})#");
	verify();
	insertItem(R"#({"id":7,"v0":["45"],"v1":[4.12]})#");
	verify();
	insertItem(R"#({"id":8,"v0":["47","48"],"v1":[5.12,5.14],"v2":["100","101"]})#");
	verify();
	insertItem(R"#({"id":9,"v0":["47","48"],"v1":[5.12,5.14],"v2":["102","101"]})#");
	verify();
	insertItem(R"#({"id":10,"v0":["47","48"],"v1":[5.12,5.14],"v2":["102","101"]})#");
	verify();
	insertItem(R"#({"id":11,"v0":["50","51","52"],"v1":[6.12],"v2":["202","201"]})#");
	verify();
	insertItem(R"#({"id":12,"v0":["55","56","57"],"v1":6.15,"v2":"202"})#");
	verify();
	insertItem(R"#({"id":13,"v0":["61","62","63"],"v1":6.15})#");
	verify();

	insertItem(R"#({"id":100,"vi1":10,"vi2":"str1"})#");
	auto verifyIndex = [this]() {
		auto q = Query::FromSQL("SELECT distinct(vi1,vi2),* from " + default_namespace);
		auto res = rt.Select(q);
		Verify(res, std::move(q), *rt.reindexer);
	};
	verifyIndex();
}

TEST_F(DistinctApi, ArrayDistinct) {
	rt.AddIndex(default_namespace, {"idx", "hash", "int", reindexer::IndexOpts{}.Array()});

	// clang-format off
	const std::vector<std::string_view> docs = {
		R"j({"id":0, "idx":[0, 10]})j",
		R"j({"id":1, "idx":[10, 0]})j",
		R"j({"id":2, "idx":[1, 11]})j",
		R"j({"id":3, "idx":[0,10]})j",
		R"j({"id":4, "idx":[0]})j",
		R"j({"id":5, "idx":[]})j",
		R"j({"id":6, "idx":[10]})j",
		R"j({"id":7, "idx":[77]})j",
		R"j({"id":8, "idx":[1, 10, 45]})j",
		R"j({"id":9, "idx":[99]})j",
		R"j({"id":10, "idx":[100]})j"
	};
	// clang-format on

	for (auto& doc : docs) {
		rt.UpsertJSON(default_namespace, doc);
	}

	struct [[nodiscard]] Case {
		const std::string_view name;
		const Query query;
		const std::set<int> expectedIDs;
		const std::string_view expectedAggString;
	};
	const std::vector<Case> cases = {
		Case{.name = "no limit, no offset",
			 .query = reindexer::Query(default_namespace).Distinct("idx"),
			 .expectedIDs = {0, 2, 7, 8, 9, 10},
			 .expectedAggString = R"j(.*"distincts":\["11","1","77","99","100","10","45","0"\].*)j"},
		Case{.name = "no limit, with offset",
			 .query = reindexer::Query(default_namespace).Distinct("idx").Offset(2),
			 .expectedIDs = {7, 8, 9, 10},
			 .expectedAggString = R"j(.*"distincts":\["77","1","99","100","10","45"\].*)j"},
		Case{.name = "with limit, no offset",
			 .query = reindexer::Query(default_namespace).Distinct("idx").Limit(4),
			 .expectedIDs = {0, 2, 7, 8},
			 .expectedAggString = R"j(.*"distincts":\["11","1","77","10","45","0"\].*)j"},
		Case{.name = "with limit, with offset",
			 .query = reindexer::Query(default_namespace).Distinct("idx").Offset(1).Limit(2),
			 .expectedIDs = {2, 7},
			 .expectedAggString = R"j(.*"distincts":\["11","1","77"\].*)j"},
	};

	for (auto& c : cases) {
		SCOPED_TRACE(c.name);
		auto expectedIDs = c.expectedIDs;
		auto qr = rt.Select(c.query);
		for (auto& it : qr) {
			auto item = it.GetItem();
			if (!expectedIDs.erase(item["id"].As<int>())) {
				EXPECT_TRUE(false) << "Unexpected item: " << item.GetJSON();
			}
		}
		for (auto& exp : expectedIDs) {
			EXPECT_TRUE(false) << "Missing item: " << docs[exp];
		}
		reindexer::WrSerializer ser;
		qr.GetAggregationResults()[0].GetJSON(ser);
		EXPECT_THAT(ser.Slice(), testing::MatchesRegex(c.expectedAggString)) << ser.Slice();
	}
}

}  // namespace reindexer_tests
