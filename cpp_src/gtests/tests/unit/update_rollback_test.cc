#include "gmock/gmock.h"
#include "reindexer_api.h"

namespace reindexer_tests {
using reindexer::Query;

using QueryResults = reindexer::QueryResults;
using Item = reindexer::Item;
using reindexer::IndexOpts;
using reindexer::Variant;
using reindexer::VariantArray;
using reindexer::HasExpression_True;

class [[nodiscard]] UpdateRollback : public ReindexerApi {
protected:
	const std::string idIdxName_ = "id";
};

TEST_F(UpdateRollback, UpdateWithObjectAndFieldsDuplication) {
	rt.OpenNamespace(default_namespace);
	rt.AddIndex(default_namespace, {"id", "hash", "int", IndexOpts().PK()});
	rt.AddIndex(default_namespace, {"nested", reindexer::JsonPaths{"n.idv"}, "hash", "string", IndexOpts()});

	std::vector<std::string_view> items = {R"({"id":0,"data":"data0","n":{"idv":"index_str_1","dat":"data1"}})",
										   R"({"id":5,"data":"data5","n":{"idv":"index_str_3","dat":"data2"}})"};

	rt.UpsertJSON(default_namespace, items[0]);
	rt.UpsertJSON(default_namespace, items[1]);
	{
		QueryResults qr;
		auto err = rt.UpdateErr(Query(default_namespace)
									.SetObject("n", R"({"idv":"index_str_3_modified","idv":"index_str_5_modified","dat":"data2_mod"})")
									.Where("id", CondEq, 5),
								qr);
		ASSERT_EQ(err.code(), errLogic) << err.what();
	}
	{
		// Check all the items
		auto qr = rt.Select(Query(default_namespace).Sort("id", SortOrder::Asc));
		ASSERT_EQ(qr.Count(), 2);
		unsigned i = 0;
		for (auto it : qr) {
			ASSERT_EQ(it.GetItem().GetJSON(), items[i]) << i;
			++i;
		}
	}
	{
		// Check old indexed value (have to exist)
		auto qr = rt.Select(Query(default_namespace).Where("nested", CondEq, "index_str_3"));
		ASSERT_EQ(qr.Count(), 1);
		ASSERT_EQ(qr.begin().GetItem().GetJSON(), items[1]);
	}
	{
		// Check new indexed values (have to not exist)
		auto qr = rt.Select(Query(default_namespace).Where("nested", CondSet, {"index_str_3_modified", "index_str_5_modified"}));
		ASSERT_EQ(qr.Count(), 0);
	}
}

TEST_F(UpdateRollback, SetRejectsObjectInNumericIndex) {
	constexpr std::string_view original = R"({"id":1,"meta":{"score":7,"label":"original"}})";
	constexpr std::string_view missingScore = R"({"id":2,"meta":{"label":"original"}})";
	for (const bool sparse : {false, true}) {
		const auto ns = sparse ? "sparse_score" : "regular_score";
		SCOPED_TRACE(ns);
		rt.OpenNamespace(ns);
		rt.AddIndex(ns, {"id", "hash", "int", IndexOpts().PK()});
		rt.AddIndex(ns, {"score", reindexer::JsonPaths{"meta.score"}, "hash", "int", IndexOpts().Sparse(sparse)});
		rt.UpsertJSON(ns, original);

		QueryResults qr;
		const auto err = rt.UpdateErr(Query(ns).Where("id", CondEq, 1).SetObject("meta", R"({"label":"updated","score":{}})"), qr);
		ASSERT_EQ(err.code(), errLogic) << err.what();
		EXPECT_THAT(err.what(), ::testing::HasSubstr("field 'score' - unable to use object in this context"));

		const auto row = rt.Select(Query(ns).Where("id", CondEq, 1));
		ASSERT_EQ(row.Count(), 1);
		EXPECT_EQ(row.begin().GetItem().GetJSON(), original);
		EXPECT_EQ(rt.Select(Query(ns).Where("score", CondEq, 7)).Count(), 1);
		EXPECT_EQ(rt.Select(Query(ns).Where("score", CondEq, 0)).Count(), 0);

		rt.UpsertJSON(ns, missingScore);
		QueryResults childResults;
		const auto childErr =
			rt.UpdateErr(Query(ns).Where("id", CondEq, 2).Set("meta.label", "updated").Set("meta.score.extra", 1), childResults);
		EXPECT_EQ(childErr.code(), errParams) << childErr.what();

		const auto missingRow = rt.Select(Query(ns).Where("id", CondEq, 2));
		ASSERT_EQ(missingRow.Count(), 1);
		EXPECT_EQ(missingRow.begin().GetItem().GetJSON(), missingScore);
		EXPECT_EQ(rt.Select(Query(ns).Where("score", CondEq, 0)).Count(), sparse ? 0 : 1);
	}
}

TEST_F(UpdateRollback, UpdateRejectsInvalidUtf8ForCollateUtf8) {
	const std::string invalidUtf8("bad\xFF", 4);

	rt.OpenNamespace(default_namespace);
	rt.AddIndex(default_namespace, reindexer::IndexDef(idIdxName_, "hash", "int", IndexOpts().PK()));
	rt.AddIndex(default_namespace, reindexer::IndexDef("title", {"meta.title"}, "hash", "string", IndexOpts().SetCollateMode(CollateUTF8)));
	rt.AddIndex(default_namespace, reindexer::IndexDef("tags", "hash", "string", IndexOpts().Array().SetCollateMode(CollateUTF8)));

	Item item = NewItem(default_namespace);
	item[idIdxName_] = 1;
	item["title"] = "ok";
	item["tags"] = VariantArray{Variant{"ok"}}.MarkArray();
	item["raw_tags"] = VariantArray{Variant{invalidUtf8}}.MarkArray();
	Upsert(default_namespace, item);

	const auto expectRejected = [&](const Query& query) {
		QueryResults qr;
		const auto err = rt.UpdateErr(query, qr);
		EXPECT_EQ(err.code(), errParams) << err.what();
		EXPECT_THAT(err.what(), ::testing::HasSubstr("Invalid UTF8")) << err.what();
	};

	expectRejected(Query(default_namespace).Set("title", invalidUtf8));
	expectRejected(Query(default_namespace).Set("tags", Variant{std::string{"raw_tags||['z']"}}, HasExpression_True));

	expectRejected(Query(default_namespace).SetObject("meta", "{\"title\":\"bad\xFF\"}"));

	const auto selected = rt.Select(Query(default_namespace));
	ASSERT_EQ(selected.Count(), 1);
	Item stored = selected.begin().GetItem(false);
	EXPECT_EQ(stored["title"].As<std::string>(), "ok");
	const VariantArray tags = stored["tags"];
	ASSERT_EQ(tags.size(), 1);
	EXPECT_EQ(tags[0].As<std::string>(), "ok");
}

TEST_F(UpdateRollback, UpdateRollsBackPreviousSetAfterInvalidUtf8) {
	const std::string invalidUtf8("bad\xFF", 4);

	rt.OpenNamespace(default_namespace);
	rt.AddIndex(default_namespace, reindexer::IndexDef(idIdxName_, "hash", "int", IndexOpts().PK()));
	rt.AddIndex(default_namespace, reindexer::IndexDef("title", {"meta.title"}, "hash", "string", IndexOpts().SetCollateMode(CollateUTF8)));

	Item item = NewItem(default_namespace);
	item[idIdxName_] = 1;
	item["title"] = "old";
	Upsert(default_namespace, item);

	QueryResults qr;
	const auto err =
		rt.UpdateErr(Query(default_namespace).Where(idIdxName_, CondEq, 1).Set("title", "middle").Set("title", invalidUtf8), qr);
	ASSERT_EQ(err.code(), errParams) << err.what();
	ASSERT_THAT(err.what(), ::testing::HasSubstr("Invalid UTF8"));

	const auto oldResult = rt.Select(Query(default_namespace).Where("title", CondEq, "old"));
	ASSERT_EQ(oldResult.Count(), 1);
	EXPECT_EQ(oldResult.begin().GetItem(false)["title"].As<std::string>(), "old");

	const auto middleResult = rt.Select(Query(default_namespace).Where("title", CondEq, "middle"));
	EXPECT_EQ(middleResult.Count(), 0);
}

TEST_F(UpdateRollback, FloatVectorDropRollsBackOnDuplicatePk) {
	// DROP of an object that contains a float vector, together with SET of a duplicate PK.
	// vec is updated before id, so rollback must restore the original vector instead of calling Data() on a stripped view.
	constexpr std::string_view kNs = "ns_fv_drop_rollback";
	rt.OpenNamespace(kNs);
	rt.AddIndex(kNs, {"vec", reindexer::JsonPaths{"meta.vec"}, "vec_bf", "float_vector",
					  IndexOpts{}.SetFloatVector(IndexVectorBruteforce, reindexer::FloatVectorIndexOpts{}.SetDimension(4))});
	rt.AddIndex(kNs, {"id", "hash", "int", IndexOpts().PK()});

	rt.UpsertJSON(kNs, R"({"id":1,"meta":{"vec":[1,2,3,4]}})");
	rt.UpsertJSON(kNs, R"({"id":2,"meta":{"vec":[5,6,7,8]}})");

	QueryResults qr;
	const auto err = rt.UpdateErr(Query(kNs).Drop("meta").Set("id", 2).Where("id", CondEq, 1), qr);
	ASSERT_EQ(err.code(), errLogic) << err.what();

	auto res = rt.Select(Query(kNs).SelectAllFields().Where("id", CondEq, 1));
	ASSERT_EQ(res.Count(), 1);
	ASSERT_EQ(std::string{res.begin().GetItem().GetJSON()}, R"({"id":1,"meta":{"vec":[1.0,2.0,3.0,4.0]}})");
}

TEST_F(UpdateRollback, MultipleCompositeRollbackAfterDuplicatePk) {
	for (const auto indexType : {"hash", "tree"}) {
		for (const bool useTreeUpdate : {false, true}) {
			SCOPED_TRACE(fmt::format("type={}, tree update={}", indexType, useTreeUpdate));
			const auto ns = fmt::format("composite_rollback_{}_{}", indexType, useTreeUpdate);
			rt.OpenNamespace(ns);
			rt.AddIndex(ns, {"a", "hash", "int", IndexOpts()});
			rt.AddIndex(ns, {"b", "hash", "int", IndexOpts()});
			rt.AddIndex(ns, {"title", "hash", "string", IndexOpts().SetCollateMode(CollateUTF8)});
			rt.AddIndex(ns, {"before_pk", {"a", "title"}, indexType, "composite", IndexOpts()});
			rt.AddIndex(ns, {"pk", {"a", "b"}, indexType, "composite", IndexOpts().PK()});
			rt.AddIndex(ns, {"after_pk", {"a", "b", "title"}, indexType, "composite", IndexOpts()});
			rt.AddIndex(ns, {"unaffected", {"b", "title"}, indexType, "composite", IndexOpts()});
			rt.UpsertJSON(ns, R"({"a":1,"b":10,"title":"first","note":"old"})");
			rt.UpsertJSON(ns, R"({"a":2,"b":10,"title":"second","note":"old"})");

			Query query = Query(ns).Where("a", CondEq, 1).Set("a", 2);
			if (useTreeUpdate) {
				query.Set("note", "new");
			}
			QueryResults qr;
			const auto err = rt.UpdateErr(query, qr);
			ASSERT_EQ(err.code(), errLogic) << err.what();
			ASSERT_THAT(err.what(), ::testing::HasSubstr("Duplicate Primary Key"));

			const auto checkRow = [&](int a, const char* title) {
				const auto pkResult = rt.Select(Query(ns).WhereComposite("pk", CondEq, {VariantArray{Variant{a}, Variant{10}}}));
				ASSERT_EQ(pkResult.Count(), 1);
				auto item = pkResult.begin().GetItem(false);
				EXPECT_EQ(item["a"].As<int>(), a);
				EXPECT_EQ(item["title"].As<std::string>(), title);
				EXPECT_EQ(item["note"].As<std::string>(), "old");
				EXPECT_EQ(rt.Select(Query(ns).WhereComposite("before_pk", CondEq, {VariantArray{Variant{a}, Variant{title}}})).Count(), 1);
				EXPECT_EQ(rt.Select(Query(ns).WhereComposite("after_pk", CondEq, {VariantArray{Variant{a}, Variant{10}, Variant{title}}}))
							  .Count(),
						  1);
				EXPECT_EQ(rt.Select(Query(ns).WhereComposite("unaffected", CondEq, {VariantArray{Variant{10}, Variant{title}}})).Count(),
						  1);
			};
			checkRow(1, "first");
			checkRow(2, "second");
			EXPECT_EQ(rt.Select(Query(ns).WhereComposite("before_pk", CondEq, {VariantArray{Variant{2}, Variant{"first"}}})).Count(), 0);
			EXPECT_EQ(
				rt.Select(Query(ns).WhereComposite("after_pk", CondEq, {VariantArray{Variant{2}, Variant{10}, Variant{"first"}}})).Count(),
				0);
			EXPECT_EQ(rt.Update(Query(ns).Where("a", CondEq, 1).Set("a", 3)), 1);
			checkRow(3, "first");
			checkRow(2, "second");
		}
	}
}

TEST_F(UpdateRollback, RollbackRestoresMultipathArrayKeys) {
	constexpr auto original = R"({"id":1,"author":["alice"],"title":["orchard","garden"]})";
	for (const auto indexType : {"hash", "text"}) {
		SCOPED_TRACE(indexType);
		const auto ns = fmt::format("multipath_rollback_{}", indexType);
		rt.OpenNamespace(ns);
		// Register the array before the PK so that the conflict rolls back an already updated index.
		rt.AddIndex(ns, {"labels", reindexer::JsonPaths{"title", "author", "tags"}, indexType, "string", IndexOpts().Array()});
		rt.AddIndex(ns, {"id", "hash", "int", IndexOpts().PK()});
		rt.UpsertJSON(ns, original);
		rt.UpsertJSON(ns, R"({"id":2})");

		QueryResults qr;
		const auto err = rt.UpdateErr(Query(ns)
										  .Where("id", CondEq, 1)
										  .Set("tags", {"summer", "winter"})
										  .Set("title", VariantArray{Variant{"meadow"}}.MarkArray())
										  .Set("id", {2}),
									  qr);
		ASSERT_EQ(err.code(), errLogic) << err.what();
		ASSERT_THAT(err.what(), ::testing::HasSubstr("Duplicate Primary Key"));

		auto row = rt.Select(Query(ns).Where("id", CondEq, 1));
		ASSERT_EQ(row.Count(), 1);
		EXPECT_EQ(row.begin().GetItem().GetJSON(), original);
		for (const auto key : {"alice", "orchard", "garden"}) {
			EXPECT_EQ(rt.Select(Query(ns).Where("labels", CondEq, key)).Count(), 1) << key;
		}
		for (const auto key : {"summer", "winter", "meadow"}) {
			EXPECT_EQ(rt.Select(Query(ns).Where("labels", CondEq, key)).Count(), 0) << key;
		}
	}
}

// Payload of a multi-path string array follows cjson tag order. Rollback of a failed UPDATE
// must keep that order, so the rolled-back item's JSON stays the same.
TEST_F(UpdateRollback, FailedPkUpdateKeepsMultipathArrayJson) {
	rt.OpenNamespace(default_namespace, StorageOpts().Enabled(false));
	rt.AddIndex(default_namespace, reindexer::IndexDef{"arr", {"a", "b", "c"}, "-", "string", IndexOpts().Array()});
	rt.AddIndex(default_namespace, reindexer::IndexDef{"id", {"id"}, "hash", "string", IndexOpts().PK()});

	// JSON field order is the reverse of the index paths, so the payload array is not in path order.
	rt.UpsertJSON(default_namespace, R"({"id":"1","c":["c1"],"b":["b1","b2"]})");
	rt.UpsertJSON(default_namespace, R"({"id":"2","c":["c2","c3"],"b":["b3"]})");

	const auto jsonOf = [&](std::string_view id) {
		auto qr = rt.Select(Query(default_namespace).Where("id", CondEq, id));
		EXPECT_EQ(qr.Count(), 1);
		return qr.Count() == 1 ? std::string{qr.begin().GetItem().GetJSON()} : std::string{};
	};
	const std::string before = jsonOf("2");

	reindexer::QueryResults qr;
	const auto err = rt.UpdateErr(Query::FromSQL("UPDATE " + default_namespace + " SET c = 'cx', id = '1'"), qr);
	ASSERT_FALSE(err.ok()) << err.what();
	EXPECT_NE(err.whatStr().find("Duplicate"), std::string::npos) << err.what();

	EXPECT_EQ(jsonOf("2"), before);
}

}  // namespace reindexer_tests
