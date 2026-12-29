#include <array>
#include <optional>

#include "core/function/function.h"
#include "core/query/query_impl.h"
#include "core/system_ns_names.h"
#include "reindexer_api.h"
#include "yaml-cpp/yaml.h"

namespace reindexer_tests {
namespace {

using namespace reindexer;

class [[nodiscard]] SubqueryComparisonApi : public ReindexerApi {
protected:
	static constexpr std::string_view kMain = "subquery_main";
	static constexpr std::string_view kOther = "subquery_values";

	void SetUp() override {
		for (const auto ns : {kMain, kOther}) {
			rt.OpenNamespace(ns);
			rt.AddIndex(ns, IndexDef{"id", {"id"}, "hash", "int", IndexOpts{}.PK()});
		}
		for (const auto& [field, type] : {std::pair{"i", "int"}, {"i64", "int64"}, {"d", "double"}, {"s", "string"}}) {
			rt.AddIndex(kOther, IndexDef{field, {field}, "tree", type, IndexOpts{}});
		}
		rt.AddIndex(kOther, IndexDef{"arr", {"arr"}, "tree", "int", IndexOpts{}.Array()});
		rt.AddIndex(kOther, IndexDef{"sparse", {"sparse"}, "tree", "int", IndexOpts{}.Sparse()});
		for (const int id : {1, 2}) {
			rt.UpsertJSON(kMain, fmt::format(R"({{"id":{}}})", id));
		}
		for (const int value : {1, 2, 999}) {
			rt.UpsertJSON(kOther, fmt::format(R"({{"id":{0},"i":{0},"i64":{0},"d":{0},"s":"{0}","arr":[{0}],"sparse":{0},
												"plain":{0},"plain_arr":[{0}],"nil":null}})",
											  value));
		}
		rt.UpsertJSON(kOther, R"({"id":0,"i":null,"i64":null,"d":null,"arr":[],"nil":null})");
	}

	void checkEquivalent(const Query& unlimited, const Query& limited, std::optional<size_t> expected = std::nullopt,
						 std::string_view error = {}) {
		QueryResults reference;
		const auto referenceError = rt.reindexer->Select(limited, reference);
		if (!error.empty()) {
			ASSERT_FALSE(referenceError.ok());
			ASSERT_NE(std::string_view(referenceError.what()).find(error), std::string_view::npos) << referenceError.what();
		} else if (expected) {
			ASSERT_TRUE(referenceError.ok()) << referenceError.what();
			ASSERT_EQ(reference.Count(), *expected);
		}
		for (const Query& original : {unlimited, limited}) {
			const std::string sql = original.GetSQL();
			const std::string dsl = original.GetJSON();
			const auto fromSQL = Query::FromSQL(sql);
			const auto fromJSON = Query::FromJSON(dsl);
			EXPECT_EQ(original, fromSQL) << sql;
			EXPECT_EQ(original, fromJSON) << dsl;
			for (const Query& query : {original, fromSQL, fromJSON}) {
				SCOPED_TRACE(query.GetSQL());
				QueryResults result;
				const auto err = rt.reindexer->Select(query, result);
				ASSERT_EQ(err.code(), referenceError.code()) << err.what() << " / " << referenceError.what();
				if (err.ok()) {
					EXPECT_EQ(result.Count(), reference.Count());
				} else {
					const std::string_view actual = err.what(), referenceMessage = referenceError.what();
					EXPECT_EQ(actual.substr(actual.find("': ") + 3), referenceMessage.substr(referenceMessage.find("': ") + 3));
				}
				EXPECT_EQ(query.GetSQL(), sql);
				EXPECT_EQ(query.GetJSON(), dsl);
			}
		}
	}

	void checkValues(const Query& subquery, CondType cond, const VariantArray& values, std::optional<size_t> expected = std::nullopt,
					 std::string_view error = {}) {
		checkEquivalent(Query{kMain}.Where(Query{subquery}, cond, values), Query{kMain}.Where(Query{subquery}.Limit(1000), cond, values),
						expected, error);
	}

	enum class [[nodiscard]] SelectorMethod : uint8_t { Index, Any };

	static size_t countFieldSelectors(const YAML::Node& selectors, std::string_view field, SelectorMethod method);
	void expectPushdown(Query query, std::string_view field, SelectorMethod method = SelectorMethod::Index, size_t fieldSelectors = 1);

	enum class [[nodiscard]] Scenario : uint8_t { StringWithNumber, AllSetWithSeveralValues, Now };
	static constexpr std::array kScenarios{std::pair{Scenario::StringWithNumber, "string with number"},
										   std::pair{Scenario::AllSetWithSeveralValues, "ALLSET with several values"},
										   std::pair{Scenario::Now, "now()"}};

	static Query withScenario(Query query, Scenario scenario, bool limited);
};

TEST_F(SubqueryComparisonApi, ConditionsAndTypesMatchWithLimit) {
	const auto expectedByWhere = [&](std::string_view field, CondType cond, const VariantArray& values) -> std::optional<size_t> {
		const bool isInteger = field == "id" || field == "i" || field == "i64" || field == "arr" || field == "sparse";
		if (!isInteger && field != "d" && field != "s") {
			return std::nullopt;
		}
		// WHERE checks ALLSET for every document separately and loses precision converting numbers to the type of an integer index
		const bool isLossy = isInteger && std::ranges::any_of(values, [](const Variant& v) {
								 return v.Type().IsOneOf<KeyValueType::Int64, KeyValueType::Double>();
							 });
		if (isLossy || (cond == CondAllSet && values.size() > 1)) {
			return std::nullopt;
		}
		QueryResults where;
		if (!rt.reindexer->Select(Query{kOther}.Where(field, cond, values), where).ok()) {
			return std::nullopt;
		}
		return where.Count() ? 2 : 0;
	};
	for (const auto field : {"id", "i", "i64", "d", "s", "arr", "sparse", "plain", "plain_arr", "nil", "missing"}) {
		for (const auto cond : {CondEq, CondSet, CondLt, CondLe, CondGt, CondGe, CondRange, CondAllSet}) {
			const auto check = [&](const VariantArray& rhs) {
				SCOPED_TRACE(fmt::format("{} {} {}", field, CondTypeToStr(cond), rhs.Dump()));
				checkValues(Query{kOther}.Select(field), cond, rhs, expectedByWhere(field, cond, rhs));
			};
			for (const VariantArray& values :
				 {VariantArray{Variant{1}}, VariantArray{Variant{2.5}}, VariantArray{Variant{"2"}}, VariantArray{Variant{"abc"}},
				  VariantArray{Variant{""}}, VariantArray{Variant{int64_t{2147483648}}}, VariantArray{Variant{int64_t{9007199254740993}}},
				  VariantArray{Variant{0x1p63}}}) {
				VariantArray rhs{values};
				if (cond == CondRange) {
					rhs.emplace_back(1000);
				}
				check(rhs);
			}
			if (cond == CondSet || cond == CondAllSet || cond == CondRange) {
				check(VariantArray{Variant{1}, Variant{2}});
			}
		}
	}
}

TEST_F(SubqueryComparisonApi, LossyNumericConversionsKeepValueComparison) {
	rt.UpsertJSON(kOther, R"({"id":4,"i":2,"i64":9223372036854775807,"d":9007199254740992,"arr":[2]})");
	for (const auto& [field, value] : {std::pair{"i", Variant{2.5}},
									   {"arr", Variant{2.5}},
									   {"i", Variant{int64_t{4294967298}}},
									   {"i64", Variant{0x1p63}},
									   {"d", Variant{int64_t{9007199254740993}}}}) {
		const auto subquery = Query{kOther}.Select(field).Where("id", CondEq, 4);
		checkValues(subquery, CondEq, VariantArray{value}, 0);
		checkValues(subquery, CondLt, VariantArray{value}, 2);
		checkValues(subquery, CondGe, VariantArray{value}, 0);
	}
}

TEST_F(SubqueryComparisonApi, StringConversionsAndAllSet) {
	const auto name = Query{kOther}.Select("s").Where("id", CondEq, 999);
	checkValues(name, CondLt, VariantArray{Variant{1000}}, 0);
	checkValues(name, CondGt, VariantArray{Variant{1000}}, 2);
	checkValues(name, CondEq, VariantArray{Variant{999}}, 2);
	checkValues(Query{kOther}.Select("id"), CondAllSet, VariantArray{Variant{1}, Variant{2}}, 2);
	checkValues(Query{kOther}.Select("arr"), CondAllSet, VariantArray{Variant{1}, Variant{2}}, 2);
	checkValues(Query{kOther}.Select("id"), CondAllSet, VariantArray{}, 0);
	checkValues(Query{kOther}.Select("id"), CondAllSet, VariantArray{Variant{1}}, 2);

	rt.UpsertJSON(kOther, R"({"id":3,"s":"abc"})");
	const auto bad = Query{kOther}.Select("s").Where("id", CondEq, 3);
	checkValues(bad, CondEq, VariantArray{Variant{600}}, 0);
	checkValues(bad, CondGt, VariantArray{Variant{600}}, 2);
	checkValues(bad, CondLt, VariantArray{Variant{600}}, 0);
	checkValues(Query{kOther}.Select("s").Where("id", CondGe, 3).Sort("id", SortOrder::Asc), CondEq, VariantArray{Variant{999}}, 2);
	for (const auto& subquery : {name, bad}) {
		for (const auto cond : {CondEq, CondLt}) {
			checkEquivalent(Query{kMain}.Where(Query{subquery}, cond, functions::Now()),
							Query{kMain}.Where(Query{subquery}.Limit(1000), cond, functions::Now()), 0);
		}
	}
}

size_t SubqueryComparisonApi::countFieldSelectors(const YAML::Node& selectors, std::string_view field, SelectorMethod method) {
	size_t found = 0;
	for (const auto& selector : selectors) {
		if (selector["selectors"]) {
			found += countFieldSelectors(selector["selectors"], field, method);
		} else if (selector["field"]) {
			const auto name = selector["field"].as<std::string>();
			if (name == field || name == fmt::format("or {}", field) || name == fmt::format("{0} or {0}", field)) {
				++found;
				if (method == SelectorMethod::Index) {
					EXPECT_EQ(selector["method"].as<std::string>(), "index") << name;
				}
			}
		}
	}
	return found;
}

void SubqueryComparisonApi::expectPushdown(Query query, std::string_view field, SelectorMethod method, size_t fieldSelectors) {
	query.Explain();
	const auto sql = query.GetSQL();
	const auto dsl = query.GetJSON();
	SCOPED_TRACE(sql);
	auto result = rt.Select(query);
	ASSERT_EQ(result.Count(), 2) << result.GetExplainResults();
	const auto explain = result.GetExplainResults();
	const auto subqueries = YAML::Load(explain)["subqueries"];
	ASSERT_EQ(subqueries.size(), 1) << explain;
	EXPECT_EQ(countFieldSelectors(subqueries[0]["explain"]["selectors"], field, method), fieldSelectors) << explain;
	EXPECT_EQ(query.GetSQL(), sql);
	EXPECT_EQ(query.GetJSON(), dsl);
	EXPECT_EQ(query, Query::FromSQL(sql));
	EXPECT_EQ(query, Query::FromJSON(dsl));
	EXPECT_FALSE(Impl(Impl(query).SubQueries()[0]).HasLimit());
}

TEST_F(SubqueryComparisonApi, NumericIndexPushdownAndSerialization) {
	for (const auto field : {"i", "i64", "d", "arr"}) {
		expectPushdown(Query{kMain}.Where(Query{kOther}.Select(field), CondEq, 999), field);
		expectPushdown(Query{kMain}.Where(Query{kOther}.Select(field), CondLt, functions::Now(TimeUnit::sec)), field);
		expectPushdown(Query{kMain}.Where(Query{kOther}.Select(field), CondEq, "999"), field);
	}
	for (const auto& value : {Variant{999}, Variant{"999"}}) {
		expectPushdown(Query{kMain}.Where(Query{kOther}.Select("id"), CondEq, value), "id");
	}
	expectPushdown(Query{kMain}.Where(Query{kOther}.Select("id"), CondLt, 1000), "id", SelectorMethod::Any);
	for (const VariantArray& values : {VariantArray{Variant{0}, Variant{1000}}, VariantArray{Variant{"0"}, Variant{"1000"}}}) {
		expectPushdown(Query{kMain}.Where(Query{kOther}.Select("id"), CondRange, values), "id", SelectorMethod::Any);
	}
	for (const VariantArray& values : {VariantArray{Variant{1}, Variant{999}}, VariantArray{Variant{"1"}, Variant{"999"}}}) {
		expectPushdown(Query{kMain}.Where(Query{kOther}.Select("i"), CondSet, values), "i", SelectorMethod::Any);
	}
	const auto query = Query{kMain}.Where(Query{kOther}.Select("i"), CondLt, 1000);
	EXPECT_EQ(query.GetSQL(), "SELECT * FROM subquery_main WHERE (SELECT i FROM subquery_values) < 1000");
}

TEST_F(SubqueryComparisonApi, AggregationIsNotPushedDown) {
	const auto maxValue = Query{kOther}.Aggregate(AggMax, {"i"});
	checkValues(maxValue, CondEq, VariantArray{Variant{999}}, 2);
	checkValues(maxValue, CondEq, VariantArray{Variant{1}}, 0);
	expectPushdown(Query{kMain}.Where(Query{maxValue}, CondEq, 999), "i", SelectorMethod::Any, 0);
}

TEST_F(SubqueryComparisonApi, KnnIsNotPushedDown) {
	rt.AddIndex(kOther, IndexDef{"vec",
								 {"vec"},
								 "vec_bf",
								 "float_vector",
								 IndexOpts{}.SetFloatVector(IndexVectorBruteforce, FloatVectorIndexOpts{}.SetDimension(2))});
	rt.UpsertJSON(kOther, R"({"id":5,"i":5,"vec":[0.0,0.0]})");
	const std::array<float, 2> queryVector{0.0F, 0.0F};
	const auto knn = Query{kOther}.Select("i").WhereKNN("vec", ConstFloatVectorView{queryVector}, BruteForceSearchParams{}.K(1));
	checkValues(knn, CondEq, VariantArray{Variant{5}}, 2);
	expectPushdown(Query{kMain}.Where(Query{knn}, CondEq, 5), "i", SelectorMethod::Any, 0);
}

TEST_F(SubqueryComparisonApi, StringIndexCollation) {
	for (const auto& [field, type, mode] : {std::tuple{"s_none", "hash", CollateNone},
											{"s_ascii", "hash", CollateASCII},
											{"s_utf8", "tree", CollateUTF8},
											{"s_numeric", "tree", CollateNumeric}}) {
		rt.AddIndex(kOther, IndexDef{field, {field}, type, "string", IndexOpts{}.SetCollateMode(mode)});
	}
	rt.AddIndex(kOther, IndexDef{"s_arr", {"s_arr"}, "tree", "string", IndexOpts{}.Array().SetCollateMode(CollateASCII)});
	rt.UpsertJSON(kOther, R"({"id":5,"s_none":"john","s_ascii":"john","s_utf8":"привет","s_numeric":"10","s_arr":["john","mary"]})");

	const auto byId = [](std::string_view field) { return Query{kOther}.Select(field).Where("id", CondEq, 5); };
	checkValues(byId("s_none"), CondEq, VariantArray{Variant{"JOHN"}}, 0);
	checkValues(byId("s_none"), CondEq, VariantArray{Variant{"john"}}, 2);
	checkValues(byId("s_ascii"), CondEq, VariantArray{Variant{"JOHN"}}, 2);
	checkValues(byId("s_ascii"), CondSet, VariantArray{Variant{"x"}, Variant{"JOHN"}}, 2);
	checkValues(byId("s_ascii"), CondGt, VariantArray{Variant{"JOHA"}}, 2);
	checkValues(byId("s_utf8"), CondEq, VariantArray{Variant{"ПРИВЕТ"}}, 2);
	checkValues(byId("s_numeric"), CondGt, VariantArray{Variant{"9"}}, 2);
	checkValues(byId("s_numeric"), CondRange, VariantArray{Variant{"9"}, Variant{"11"}}, 2);
	checkValues(byId("s_arr"), CondAllSet, VariantArray{Variant{"MARY"}}, 2);
	checkValues(byId("s_arr"), CondAllSet, VariantArray{Variant{"JOHN"}, Variant{"MARY"}}, 2);
	for (const auto cond : {CondSet, CondAllSet}) {
		checkEquivalent(Query{kMain}.Where(VariantArray{Variant{"JOHN"}}, cond, byId("s_ascii")),
						Query{kMain}.Where(VariantArray{Variant{"JOHN"}}, cond, byId("s_ascii").Limit(1000)), 2);
	}

	for (const auto field : {"s_none", "s_ascii", "s_utf8", "s_numeric", "s_arr"}) {
		for (const auto cond : {CondEq, CondSet, CondLt, CondLe, CondGt, CondGe, CondRange, CondAllSet}) {
			for (const VariantArray& values :
				 {VariantArray{Variant{"JOHN"}}, VariantArray{Variant{"john"}}, VariantArray{Variant{"ПРИВЕТ"}}, VariantArray{Variant{"9"}},
				  VariantArray{Variant{"010"}}, VariantArray{Variant{""}}, VariantArray{Variant{10}}}) {
				VariantArray rhs{values};
				if (cond == CondRange) {
					rhs.emplace_back("z");
				}
				checkValues(Query{kOther}.Select(field), cond, rhs);
			}
		}
	}
	for (const auto& [field, value] :
		 {std::pair{"s", "999"}, {"s_none", "john"}, {"s_ascii", "JOHN"}, {"s_utf8", "ПРИВЕТ"}, {"s_numeric", "10"}, {"s_arr", "MARY"}}) {
		expectPushdown(Query{kMain}.Where(Query{kOther}.Select(field), CondEq, value), field);
	}

	constexpr std::string_view kInvalidUTF8Error = "Invalid UTF8 string passed to index with CollateUTF8 mode";
	const VariantArray invalidUTF8{Variant{"\xFF"}};
	for (const auto& subquery : {Query{kOther}.Select("s_utf8"), byId("s_utf8"), Query{kOther}.Select("s_utf8").Where("id", CondEq, -1)}) {
		for (const auto cond : {CondEq, CondLt, CondSet}) {
			checkValues(subquery, cond, invalidUTF8, std::nullopt, kInvalidUTF8Error);
		}
		checkEquivalent(Query{kMain}.Where(invalidUTF8, CondSet, Query{subquery}),
						Query{kMain}.Where(invalidUTF8, CondSet, Query{subquery}.Limit(1000)), std::nullopt, kInvalidUTF8Error);
	}
	checkValues(byId("s_none"), CondEq, invalidUTF8, 0);
}

TEST_F(SubqueryComparisonApi, PushdownErrorNamesSubqueryAndKeepsQuery) {
	const auto query = Query{kMain}.Strict(StrictModeNames).Where(Query{kOther}.Select("i").Where("no_such_field", CondEq, 1), CondEq, 1);
	const auto sql = query.GetSQL();
	QueryResults result;
	const auto err = rt.reindexer->Select(query, result);
	ASSERT_FALSE(err.ok());
	const auto expectedPrefix =
		fmt::format("Error during preprocessing of subquery 'SELECT * FROM {} WHERE no_such_field = 1 AND i = 1 LIMIT 0': ", kOther);
	EXPECT_TRUE(err.whatStr().starts_with(expectedPrefix)) << err.what();
	EXPECT_NE(err.whatStr().find("no_such_field", expectedPrefix.size()), std::string::npos) << err.what();
	EXPECT_EQ(query.GetSQL(), sql);
}

TEST_F(SubqueryComparisonApi, EqualPositionsDoNotAffectPushedCondition) {
	for (const auto field : {"ep_a", "ep_b"}) {
		rt.AddIndex(kOther, IndexDef{field, {field}, "tree", "int", IndexOpts{}.Array()});
	}
	rt.UpsertJSON(kOther, R"({"id":5,"ep_a":[1,2],"ep_b":[1,0]})");
	const auto topLevel = Query{kOther}.Select("ep_a").Where("ep_a", CondLt, 2).Where("ep_b", CondEq, 1).EqualPositions("ep_a", "ep_b");
	const auto nested = Query{kOther}
							.Select("ep_a")
							.OpenBracket()
							.Where("ep_a", CondLt, 2)
							.Where("ep_b", CondEq, 1)
							.EqualPositions("ep_a", "ep_b")
							.CloseBracket();
	for (const auto& subquery : {topLevel, nested}) {
		checkValues(subquery, CondEq, VariantArray{Variant{2}}, 2);
		checkValues(subquery, CondEq, VariantArray{Variant{1}}, 2);
		checkValues(subquery, CondEq, VariantArray{Variant{0}}, 0);
		checkValues(subquery, CondGt, VariantArray{Variant{1}}, 2);
		checkValues(subquery, CondAllSet, VariantArray{Variant{2}}, 2);
		expectPushdown(Query{kMain}.Where(Query{subquery}, CondEq, 2), "ep_a", SelectorMethod::Any, 2);
	}
}

TEST_F(SubqueryComparisonApi, GeometryIndexIsNotPushedDown) {
	rt.AddIndex(kOther, IndexDef{"point", {"point"}, "rtree", "point", IndexOpts{}.RTreeType(IndexOpts::Linear)});
	rt.UpsertJSON(kOther, R"({"id":5,"point":[0,2]})");
	for (const auto cond : {CondEq, CondLt, CondGt, CondSet}) {
		checkValues(Query{kOther}.Select("point"), cond, VariantArray{Variant{2}}, cond == CondGt ? 0 : 2);
	}
	const auto subquery = Query{kOther}.Select("point").Where("id", CondEq, 5);
	checkValues(subquery, CondEq, VariantArray{Variant{}}, 0);
	checkValues(subquery, CondSet, VariantArray{Variant{}, Variant{2}}, 2);
}

TEST_F(SubqueryComparisonApi, DWithinSubqueryInSQL) {
	const auto query =
		Query{kMain}.Where(Query{kOther}.Select("point").Where("id", CondEq, 5), CondDWithin, VariantArray::Create(Point{0.0, 0.5}, 1.5));
	const std::string sql = query.GetSQL();
	EXPECT_EQ(sql,
			  "SELECT * FROM subquery_main WHERE ST_DWithin((SELECT point FROM subquery_values WHERE id = 5), "
			  "ST_GeomFromText('POINT(0.0 0.5)'), 1.5)");
	EXPECT_EQ(query.GetSQL(true), "SELECT * FROM subquery_main WHERE ST_DWithin((SELECT point FROM subquery_values WHERE id = ?), ?, ?)");
	EXPECT_EQ(query, Query::FromSQL(sql));
	EXPECT_EQ(query, Query::FromJSON(query.GetJSON()));
	EXPECT_EQ(query, Query::FromSQL("SELECT * FROM subquery_main WHERE ST_DWithin(ST_GeomFromText('POINT(0 0.5)'), "
									"(SELECT point FROM subquery_values WHERE id = 5), 1.5)"));
	for (const auto& wrong :
		 {"ST_DWithin((SELECT point FROM subquery_values), point, 1.5)", "ST_DWithin(point, (SELECT point FROM subquery_values), 1.5)",
		  "ST_DWithin((SELECT point FROM subquery_values), (SELECT point FROM subquery_values), 1.5)"}) {
		EXPECT_THROW(std::ignore = Query::FromSQL(fmt::format("SELECT * FROM subquery_main WHERE {}", wrong)), Error) << wrong;
	}
}

TEST_F(SubqueryComparisonApi, DWithinChecksEveryPoint) {
	rt.AddIndex(kOther, IndexDef{"point", {"point"}, "rtree", "point", IndexOpts{}.RTreeType(IndexOpts::Linear)});
	rt.UpsertJSON(kOther, R"({"id":5,"point":[0,0],"loc":[0,0]})");
	rt.UpsertJSON(kOther, R"({"id":6,"point":[0.5,0.5],"loc":[0.5,0.5]})");
	rt.UpsertJSON(kOther, R"({"id":7,"point":[3,4],"loc":[3,4]})");
	rt.UpsertJSON(kOther, R"({"id":8,"point":[9,9],"loc":"abc"})");
	const auto check = [&](const Query& subquery, Point center, double distance, size_t expected) {
		const auto values = VariantArray::Create(center, distance);
		checkEquivalent(Query{kMain}.Where(Query{subquery}, CondDWithin, values),
						Query{kMain}.Where(Query{subquery}.Limit(1000), CondDWithin, values), expected);
	};
	for (const auto field : {"point", "loc"}) {
		SCOPED_TRACE(field);
		const auto points = Query{kOther}.Select(field).Where("id", CondGe, 5);
		check(points, Point{0.0, 0.0}, 1.0, 2);
		check(points, Point{3.0, 4.0}, 0.1, 2);
		check(points, Point{20.0, 20.0}, 1.0, 0);
		check(Query{points}.Where("id", CondEq, 6), Point{0.0, 0.0}, 0.5, 0);
		check(Query{points}.Where("id", CondEq, 6), Point{0.0, 0.0}, 1.0, 2);
		check(Query{points}.Where("id", CondEq, -1), Point{0.0, 0.0}, 1.0, 0);
	}
	check(Query{kOther}.Select("loc").Where("id", CondEq, 8), Point{0.0, 0.0}, 100.0, 0);
	for (const auto field : {"id", "i", "s", "arr"}) {
		checkValues(Query{kOther}.Select(field), CondDWithin, VariantArray::Create(Point{0.0, 0.0}, 1.0), std::nullopt,
					fmt::format("DWITHIN query on index '{}'", field));
	}
}

TEST_F(SubqueryComparisonApi, FullTextFieldsAreComparedAsValues) {
	rt.AddIndex(kOther, IndexDef{"type", {"type"}, "hash", "string", IndexOpts{}});
	rt.AddIndex(kOther, IndexDef{"body", {"body"}, "text", "string", IndexOpts{}, 0, "type = 'visible'"});
	rt.AddIndex(kOther, IndexDef{"search", {"title", "subtitle"}, "text", "composite", IndexOpts{}});
	rt.UpsertJSON(kOther, R"({"id":5,"type":"visible","body":"word alpha","title":"first word","subtitle":"one"})");
	rt.UpsertJSON(kOther, R"({"id":6,"type":"hidden","body":"secret beta","title":"second","subtitle":"two"})");
	rt.UpsertJSON(kOther, R"({"id":7,"title":"10","subtitle":"one"})");
	ASSERT_EQ(rt.Select(Query{kOther}.Where("body", CondEq, "word")).Count(), 1);
	const auto key = [](auto title, const char* subtitle) { return Variant{VariantArray{Variant{title}, Variant{subtitle}}}; };
	for (const auto& [field, cond, values, expected] :
		 {std::tuple{"body", CondEq, VariantArray{Variant{"word"}}, 0},
		  {"body", CondEq, VariantArray{Variant{"word alpha"}}, 2},
		  {"body", CondEq, VariantArray{Variant{"secret beta"}}, 2},
		  {"body", CondSet, VariantArray{Variant{"zzz"}, Variant{"secret beta"}}, 2},
		  {"body", CondSet, VariantArray{Variant{"word"}, Variant{"alpha"}}, 0},
		  {"body", CondLt, VariantArray{Variant{"x"}}, 2},
		  {"body", CondGt, VariantArray{Variant{"x"}}, 0},
		  {"body", CondLike, VariantArray{Variant{"word%"}}, 2},
		  {"body", CondAllSet, VariantArray{Variant{"word alpha"}, Variant{"secret beta"}}, 2},
		  {"search", CondEq, VariantArray{key("first word", "one")}, 2},
		  {"search", CondEq, VariantArray{key("first", "one")}, 0},
		  {"search", CondEq, VariantArray{key(5, "one")}, 0},
		  {"search", CondLt, VariantArray{key(5, "one")}, 0},
		  {"search", CondGt, VariantArray{key(5, "one")}, 2}}) {
		SCOPED_TRACE(fmt::format("{} {} {}", field, CondTypeToStr(cond), values.Dump()));
		checkValues(Query{kOther}.Select(field).Where("id", CondSet, {5, 6}), cond, values, expected);
	}
	for (const auto& [cond, number, expected] : {std::tuple{CondEq, 10, 2}, {CondEq, 9, 0}, {CondLt, 9, 2}, {CondGt, 9, 0}}) {
		SCOPED_TRACE(fmt::format("search {} {}", CondTypeToStr(cond), number));
		checkValues(Query{kOther}.Select("search").Where("id", CondEq, 7), cond, VariantArray{key(number, "one")}, expected);
	}
	for (const auto& [cond, values] : {std::pair{CondEq, VariantArray{Variant{"first"}}},
									   {CondLt, VariantArray{Variant{"a"}}},
									   {CondRange, VariantArray{Variant{"a"}, Variant{"z"}}},
									   {CondAllSet, VariantArray{Variant{"first"}}},
									   {CondLike, VariantArray{Variant{"fir%"}}},
									   {CondDWithin, VariantArray::Create(Point{0.0, 0.0}, 1.0)}}) {
		SCOPED_TRACE(fmt::format("search {} {}", CondTypeToStr(cond), values.Dump()));
		checkValues(Query{kOther}.Select("search"), cond, values);
	}
	expectPushdown(Query{kMain}.Where(Query{kOther}.Select("body"), CondEq, "word alpha"), "body", SelectorMethod::Any, 0);
}

TEST_F(SubqueryComparisonApi, CompositeIndexCollationIsNotAppliedToValues) {
	rt.AddIndex(kOther, IndexDef{"name", {"name"}, "hash", "string", IndexOpts{}});
	rt.AddIndex(kOther, IndexDef{"cmp", {"id", "name"}, "hash", "composite", IndexOpts{}.SetCollateMode(CollateASCII)});
	rt.UpsertJSON(kOther, R"({"id":5,"name":"john"})");
	for (const auto& [name, expected] : {std::pair{"JOHN", 0}, {"john", 1}}) {
		const VariantArray key{Variant{5}, Variant{name}};
		EXPECT_EQ(rt.Select(Query{kOther}.WhereComposite("cmp", CondEq, {key})).Count(), expected) << name;
		checkValues(Query{kOther}.Select("cmp").Where("id", CondEq, 5), CondEq, VariantArray{Variant{key}}, expected * 2);
	}
}

TEST_F(SubqueryComparisonApi, CompositeKeysFollowFieldTypes) {
	rt.AddIndex(kOther, IndexDef{"b", {"b"}, "hash", "int", IndexOpts{}});
	rt.AddIndex(kOther, IndexDef{"name", {"name"}, "hash", "string", IndexOpts{}});
	rt.AddIndex(kOther, IndexDef{"cb", {"b"}, "hash", "composite", IndexOpts{}});
	rt.AddIndex(kOther, IndexDef{"cs", {"name"}, "hash", "composite", IndexOpts{}});
	rt.AddIndex(kOther, IndexDef{"bs", {"b", "name"}, "tree", "composite", IndexOpts{}});
	rt.UpsertJSON(kOther, R"({"id":5,"b":7,"name":"john"})");
	rt.UpsertJSON(kOther, R"({"id":6,"b":10,"name":"5"})");
	struct [[nodiscard]] Case {
		std::string_view index;
		int id;
		CondType cond;
		std::vector<VariantArray> keys;
		size_t expected;
	};
	const std::vector<Case> cases{
		{"cb", 5, CondEq, {VariantArray{Variant{7}}}, 1},
		{"cb", 5, CondSet, {VariantArray{Variant{1}}, VariantArray{Variant{7}}}, 1},
		{"cs", 5, CondEq, {VariantArray{Variant{"john"}}}, 1},
		{"cs", 6, CondEq, {VariantArray{Variant{5}}}, 1},
		{"bs", 5, CondEq, {VariantArray{Variant{7}, Variant{5}}}, 0},
		{"bs", 5, CondEq, {VariantArray{Variant{7}, Variant{"john"}}}, 1},
		{"bs", 6, CondEq, {VariantArray{Variant{10}, Variant{5}}}, 1},
		{"bs", 6, CondGt, {VariantArray{Variant{10}, Variant{10}}}, 1},
		{"bs", 6, CondLt, {VariantArray{Variant{10}, Variant{10}}}, 0},
	};
	for (const auto& [index, id, cond, keys, expected] : cases) {
		VariantArray values;
		for (const auto& key : keys) {
			values.emplace_back(key);
		}
		SCOPED_TRACE(fmt::format("{} {} {}", index, CondTypeToStr(cond), values.Dump()));
		ASSERT_EQ(rt.Select(Query{kOther}.Where("id", CondEq, id).WhereComposite(index, cond, keys)).Count(), expected);
		checkValues(Query{kOther}.Select(index).Where("id", CondEq, id), cond, values, expected * 2);
	}
	checkValues(Query{kOther}.Select("cs").Where("id", CondEq, 6), CondEq, VariantArray{Variant{5}}, 2);
}

TEST_F(SubqueryComparisonApi, NullComparisonMatchesEmptyValuesLikeWhere) {
	const Variant null{}, uuid{"1b4e28ba-2fa1-41d2-883f-0016d3cca427"}, otherUuid{"6fa459ea-ee8a-4ca4-894e-db77e160355e"};
	rt.AddIndex(kOther, IndexDef{"s_sparse", {"s_sparse"}, "hash", "string", IndexOpts{}.Sparse()});
	rt.AddIndex(kOther, IndexDef{"sparse_arr", {"sparse_arr"}, "tree", "int", IndexOpts{}.Array().Sparse()});
	rt.AddIndex(kOther, IndexDef{"u_arr", {"u_arr"}, "hash", "uuid", IndexOpts{}.Array()});
	rt.AddIndex(kOther, IndexDef{"b_arr", {"b_arr"}, "-", "bool", IndexOpts{}.Array()});
	rt.AddIndex(kOther, IndexDef{"b_sparse", {"b_sparse"}, "-", "bool", IndexOpts{}.Sparse()});
	rt.AddIndex(kOther, IndexDef{"b_sparse_arr", {"b_sparse_arr"}, "-", "bool", IndexOpts{}.Array().Sparse()});
	rt.UpsertJSON(kOther, R"({"id":5,"arr":[],"plain_arr":[],"y":null,"sparse_arr":[],"u_arr":[],"b_arr":[],"b_sparse_arr":[]})");
	rt.UpsertJSON(kOther, R"({"id":6,"arr":[6],"plain_arr":[6],"y":6,"sparse":6,"sparse_arr":[6],"s_sparse":"x",
							 "u_arr":["1b4e28ba-2fa1-41d2-883f-0016d3cca427"],"b_arr":[true],"b_sparse":true,"b_sparse_arr":[true]})");
	rt.UpsertJSON(kOther,
				  R"({"id":7,"arr":[null],"plain_arr":[null],"y":[null],"sparse_arr":[null],"b_arr":[null],"b_sparse_arr":[null]})");
	rt.UpsertJSON(kOther, R"({"id":8,"arr":[6,null],"plain_arr":[6,null],"y":[6,null],"sparse_arr":[6,null],"b_arr":[true,null],
							 "b_sparse_arr":[true,null]})");
	rt.UpsertJSON(kOther, R"({"id":9,"arr":[null,6],"plain_arr":[null,6],"y":[null,6],"sparse_arr":[null,6],"b_arr":[null,true],
							 "b_sparse_arr":[null,true]})");
	rt.UpsertJSON(kOther, R"({"id":10,"arr":[7],"plain_arr":[7],"y":7,"sparse":7,"sparse_arr":[7],"s_sparse":"y",
							 "u_arr":["6fa459ea-ee8a-4ca4-894e-db77e160355e"],"b_arr":[false],"b_sparse":false,"b_sparse_arr":[false]})");
	for (const auto& [field, value, other] : {std::tuple{"arr", Variant{6}, Variant{7}},
											  {"plain_arr", Variant{6}, Variant{7}},
											  {"y", Variant{6}, Variant{7}},
											  {"sparse", Variant{6}, Variant{7}},
											  {"nil", Variant{6}, Variant{7}},
											  {"sparse_arr", Variant{6}, Variant{7}},
											  {"s_sparse", Variant{"x"}, Variant{"y"}},
											  {"u_arr", uuid, otherUuid},
											  {"b_arr", Variant{true}, Variant{false}},
											  {"b_sparse", Variant{true}, Variant{false}},
											  {"b_sparse_arr", Variant{true}, Variant{false}}}) {
		for (const auto& [cond, values] : {std::pair{CondEq, VariantArray{null}},
										   {CondSet, VariantArray{null, null}},
										   {CondSet, VariantArray{null, value}},
										   {CondSet, VariantArray{value, null, null}},
										   {CondAllSet, VariantArray{null}},
										   {CondAllSet, VariantArray{null, value, other}}}) {
			for (const int id : {5, 6, 7, 8, 9, 10}) {
				SCOPED_TRACE(fmt::format("{} {} {} {}", field, id, CondTypeToStr(cond), values.Dump()));
				const auto where = rt.Select(Query{kOther}.Where("id", CondEq, id).Where(field, cond, values));
				checkValues(Query{kOther}.Select(field).Where("id", CondEq, id), cond, values, where.Count() ? 2 : 0);
			}
		}
	}
	checkValues(Query{kOther}.Select("arr").Where("id", CondEq, 5), CondEq, VariantArray{null}, 2);
}

TEST_F(SubqueryComparisonApi, NullComparisonIsPushedDownOnArraySparseAndNonIndexedFields) {
	rt.AddIndex(kOther, IndexDef{"s_sparse", {"s_sparse"}, "hash", "string", IndexOpts{}.Sparse()});
	rt.AddIndex(kOther, IndexDef{"sparse_arr", {"sparse_arr"}, "tree", "int", IndexOpts{}.Array().Sparse()});
	rt.AddIndex(kOther, IndexDef{"u_arr", {"u_arr"}, "hash", "uuid", IndexOpts{}.Array()});
	rt.AddIndex(kOther, IndexDef{"b_arr", {"b_arr"}, "-", "bool", IndexOpts{}.Array()});
	rt.AddIndex(kOther, IndexDef{"b_sparse", {"b_sparse"}, "-", "bool", IndexOpts{}.Sparse()});
	rt.AddIndex(kOther, IndexDef{"b_sparse_arr", {"b_sparse_arr"}, "-", "bool", IndexOpts{}.Array().Sparse()});
	rt.AddIndex(kOther, IndexDef{"ft_sparse", {"ft_sparse"}, "text", "string", IndexOpts{}.Sparse()});
	rt.AddIndex(kOther, IndexDef{"ft_arr", {"ft_arr"}, "text", "string", IndexOpts{}.Array()});
	rt.UpsertJSON(kOther, R"({"id":5,"arr":[6],"sparse":6,"s_sparse":"x","sparse_arr":[6],"u_arr":["1b4e28ba-2fa1-41d2-883f-0016d3cca427"],
							 "b_arr":[true],"b_sparse":false,"b_sparse_arr":[true],"plain_arr":[6],"ft_sparse":"word","ft_arr":["word"]})");
	rt.UpsertJSON(kOther, R"({"id":6,"arr":[],"sparse_arr":[],"u_arr":[],"b_arr":[],"b_sparse_arr":[],"plain_arr":[]})");
	for (const auto& [field, method] : {std::pair{"arr", SelectorMethod::Index},
										{"sparse", SelectorMethod::Index},
										{"s_sparse", SelectorMethod::Index},
										{"sparse_arr", SelectorMethod::Index},
										{"u_arr", SelectorMethod::Index},
										{"b_arr", SelectorMethod::Any},
										{"b_sparse", SelectorMethod::Any},
										{"b_sparse_arr", SelectorMethod::Any},
										{"plain_arr", SelectorMethod::Any}}) {
		for (const auto& [cond, values] : {std::pair{CondEq, VariantArray{Variant{}}},
										   {CondSet, VariantArray{Variant{}, Variant{}}},
										   {CondAllSet, VariantArray{Variant{}}},
										   {CondAllSet, VariantArray{Variant{}, Variant{}}}}) {
			SCOPED_TRACE(fmt::format("{} {} {}", field, CondTypeToStr(cond), values.Dump()));
			expectPushdown(Query{kMain}.Where(Query{kOther}.Select(field), cond, values), field, method);
		}
	}
	for (const auto& [field, value, method] : {std::tuple{"arr", Variant{6}, SelectorMethod::Index},
											   {"sparse", Variant{6}, SelectorMethod::Index},
											   {"s_sparse", Variant{"x"}, SelectorMethod::Index},
											   {"sparse_arr", Variant{6}, SelectorMethod::Index},
											   {"u_arr", Variant{"1b4e28ba-2fa1-41d2-883f-0016d3cca427"}, SelectorMethod::Index},
											   {"b_arr", Variant{true}, SelectorMethod::Any},
											   {"b_sparse", Variant{false}, SelectorMethod::Any},
											   {"b_sparse_arr", Variant{true}, SelectorMethod::Any},
											   {"plain_arr", Variant{6}, SelectorMethod::Any}}) {
		for (const VariantArray& values : {VariantArray{Variant{}, value}, VariantArray{value, Variant{}, Variant{}}}) {
			SCOPED_TRACE(fmt::format("{} {}", field, values.Dump()));
			expectPushdown(Query{kMain}.Where(Query{kOther}.Select(field), CondSet, values), field, method,
						   method == SelectorMethod::Index ? 1 : 2);
		}
	}
	for (const auto& [cond, values] :
		 {std::pair{CondSet, VariantArray{Variant{}, Variant{6.5}}}, {CondAllSet, VariantArray{Variant{}, Variant{6}}}}) {
		SCOPED_TRACE(fmt::format("arr {} {}", CondTypeToStr(cond), values.Dump()));
		expectPushdown(Query{kMain}.Where(Query{kOther}.Select("arr"), cond, values), "arr", SelectorMethod::Any, 0);
	}
	for (const auto field : {"ft_sparse", "ft_arr"}) {
		SCOPED_TRACE(field);
		expectPushdown(Query{kMain}.Where(Query{kOther}.Select(field), CondEq, VariantArray{Variant{}}), field, SelectorMethod::Any, 0);
		checkValues(Query{kOther}.Select(field).Where("id", CondEq, 5), CondEq, VariantArray{Variant{}}, 0);
		checkValues(Query{kOther}.Select(field).Where("id", CondEq, 6), CondEq, VariantArray{Variant{}}, 2);
	}
}

TEST_F(SubqueryComparisonApi, AllSetWithNullNeedsEmptyValueAndEveryOtherValue) {
	const auto null = Variant{};
	for (const auto field : {"arr", "sparse", "plain", "plain_arr"}) {
		const auto check = [&](const VariantArray& ids, const VariantArray& values, size_t expected) {
			SCOPED_TRACE(fmt::format("{} ids {} ALLSET {}", field, ids.Dump(), values.Dump()));
			checkValues(Query{kOther}.Select(field).Where("id", CondSet, ids), CondAllSet, values, expected);
		};
		check(VariantArray{Variant{0}, Variant{1}}, VariantArray{null, Variant{1}}, 2);
		check(VariantArray{Variant{0}, Variant{1}}, VariantArray{Variant{1}, null}, 2);
		check(VariantArray{Variant{0}, Variant{1}}, VariantArray{null, Variant{2}}, 0);
		check(VariantArray{Variant{0}, Variant{1}}, VariantArray{null}, 2);
		check(VariantArray{Variant{0}, Variant{1}}, VariantArray{null, null}, 2);
		check(VariantArray{Variant{0}, Variant{1}, Variant{2}}, VariantArray{null, Variant{1}, Variant{2}}, 2);
		check(VariantArray{Variant{0}, Variant{1}}, VariantArray{null, Variant{1}, Variant{2}}, 0);
		check(VariantArray{Variant{0}}, VariantArray{null, Variant{1}}, 0);
		check(VariantArray{Variant{0}}, VariantArray{null}, 2);
		check(VariantArray{Variant{1}}, VariantArray{null, Variant{1}}, 0);
		check(VariantArray{Variant{1}}, VariantArray{null}, 0);
		check(VariantArray{Variant{1}, Variant{2}}, VariantArray{null, Variant{1}, Variant{2}}, 0);
	}
}

TEST_F(SubqueryComparisonApi, NullComparisonErrorsOnIndexesWithoutSparseAndArray) {
	rt.AddIndex(kOther, IndexDef{"body", {"body"}, "text", "string", IndexOpts{}});
	rt.AddIndex(kOther, IndexDef{"search", {"title", "subtitle"}, "text", "composite", IndexOpts{}});
	rt.AddIndex(kOther, IndexDef{"cmp", {"i", "s"}, "hash", "composite", IndexOpts{}});
	rt.AddIndex(kOther, IndexDef{"cmp_t", {"i", "s"}, "tree", "composite", IndexOpts{}});
	rt.UpsertJSON(kOther, R"({"id":5,"i":5,"s":"five","body":"first word","title":"first word","subtitle":"one"})");
	const auto null = Variant{};
	const auto check = [&](std::string_view field, const Variant& first, const Variant& second) {
		for (const auto& [cond, values] : {std::pair{CondEq, VariantArray{null}},
										   {CondSet, VariantArray{null, null}},
										   {CondSet, VariantArray{first, null}},
										   {CondAllSet, VariantArray{null}},
										   {CondAllSet, VariantArray{first, null}},
										   {CondAllSet, VariantArray{null, first, second}}}) {
			SCOPED_TRACE(fmt::format("{} {} {}", field, CondTypeToStr(cond), values.Dump()));
			for (const int minId : {0, 1000}) {
				checkValues(Query{kOther}.Select(field).Where("id", CondGe, minId), cond, values, std::nullopt,
							"The 'is NULL' condition is supported only by 'sparse' or 'array' indexes");
			}
		}
	};
	check("i", Variant{1}, Variant{2});
	for (const auto field : {"s", "body", "search"}) {
		check(field, Variant{"first"}, Variant{"word"});
	}
	for (const auto field : {"cmp", "cmp_t"}) {
		check(field, Variant{VariantArray{Variant{5}, Variant{"five"}}}, Variant{VariantArray{Variant{2}, Variant{"ABC"}}});
	}
}

TEST_F(SubqueryComparisonApi, UuidAndBoolIndexesArePushedDown) {
	constexpr std::string_view kUuid = "1b4e28ba-2fa1-41d2-883f-0016d3cca427";
	rt.AddIndex(kOther, IndexDef{"u", {"u"}, "hash", "uuid", IndexOpts{}});
	rt.AddIndex(kOther, IndexDef{"b", {"b"}, "-", "bool", IndexOpts{}});
	rt.UpsertJSON(kOther, fmt::format(R"({{"id":5,"u":"{}","b":true}})", kUuid));
	expectPushdown(Query{kMain}.Where(Query{kOther}.Select("u"), CondEq, kUuid), "u");
	expectPushdown(Query{kMain}.Where(Query{kOther}.Select("u"), CondSet,
									  VariantArray{Variant{Uuid{kUuid}}, Variant{"6FA459EA-ee8a-4ca4-894e-DB77E160355E"}}),
				   "u");
	expectPushdown(Query{kMain}.Where(Query{kOther}.Select("u"), CondAllSet, kUuid), "u");
	expectPushdown(Query{kMain}.Where(Query{kOther}.Select("b"), CondEq, true), "b", SelectorMethod::Any);
	expectPushdown(Query{kMain}.Where(Query{kOther}.Select("b"), CondSet, VariantArray{Variant{1}, Variant{false}}), "b",
				   SelectorMethod::Any);
	expectPushdown(Query{kMain}.Where(Query{kOther}.Select("b"), CondAllSet, true), "b", SelectorMethod::Any);
	const auto upper = [&] {
		std::string result{kUuid};
		std::ranges::transform(result, result.begin(), [](unsigned char c) { return std::toupper(c); });
		return result;
	}();
	const auto digitsOnly = [&] {
		std::string result{upper};
		std::erase(result, '-');
		return result;
	}();
	const auto byId = [](std::string_view field) { return Query{kOther}.Select(field).Where("id", CondEq, 5); };
	checkValues(byId("u"), CondEq, VariantArray{Variant{kUuid}}, 2);
	checkValues(byId("u"), CondAllSet, VariantArray{Variant{kUuid}}, 2);
	checkValues(byId("b"), CondAllSet, VariantArray{Variant{true}}, 2);
	for (const auto& form : {upper, digitsOnly}) {
		SCOPED_TRACE(form);
		expectPushdown(Query{kMain}.Where(Query{kOther}.Select("u"), CondEq, form), "u");
		checkValues(byId("u"), CondEq, VariantArray{Variant{form}}, 2);
		checkValues(byId("u"), CondSet, VariantArray{Variant{"abc"}, Variant{form}}, 2);
	}
	checkValues(byId("b"), CondEq, VariantArray{Variant{true}}, 2);
	checkValues(byId("b"), CondEq, VariantArray{Variant{1}}, 2);
	checkValues(byId("b"), CondEq, VariantArray{Variant{0}}, 0);
	checkValues(byId("b"), CondEq, VariantArray{Variant{2}}, 0);
	for (const auto& [value, expected] : {std::pair{"true", 2}, {"TRUE", 2}, {"1", 2}, {"false", 0}, {"0", 0}}) {
		SCOPED_TRACE(value);
		expectPushdown(Query{kMain}.Where(Query{kOther}.Select("b"), CondEq, value), "b", SelectorMethod::Any);
		checkValues(byId("b"), CondEq, VariantArray{Variant{value}}, expected);
	}
	checkValues(byId("b"), CondEq, VariantArray{Variant{"2"}}, 0);
	checkValues(byId("b"), CondEq, VariantArray{Variant{"abc"}}, std::nullopt, "Can't convert 'abc' to number");
}

TEST_F(SubqueryComparisonApi, CompositeWithBoolIsPushedDownForStrings) {
	rt.AddIndex(kOther, IndexDef{"n", {"n"}, "hash", "int", IndexOpts{}});
	rt.AddIndex(kOther, IndexDef{"b", {"b"}, "-", "bool", IndexOpts{}});
	rt.AddIndex(kOther, IndexDef{"nb", {"n", "b"}, "hash", "composite", IndexOpts{}});
	rt.UpsertJSON(kOther, R"({"id":5,"n":19999,"b":true})");
	const auto key = [](std::string_view value) { return VariantArray{Variant{VariantArray{Variant{19999}, Variant{value}}}}; };
	for (const auto value : {"true", "1"}) {
		SCOPED_TRACE(value);
		expectPushdown(Query{kMain}.Where(Query{kOther}.Select("nb"), CondEq, key(value)), "nb");
		checkValues(Query{kOther}.Select("nb"), CondEq, key(value), 2);
	}
	for (const auto value : {"false", "2"}) {
		SCOPED_TRACE(value);
		checkValues(Query{kOther}.Select("nb"), CondEq, key(value), 0);
	}
}

TEST_F(SubqueryComparisonApi, UuidIsNotComparableWithNumber) {
	constexpr std::string_view kUuid = "1b4e28ba-2fa1-41d2-883f-0016d3cca427";
	rt.AddIndex(kOther, IndexDef{"u", {"u"}, "hash", "uuid", IndexOpts{}});
	rt.UpsertJSON(kOther, fmt::format(R"({{"id":5,"u":"{}"}})", kUuid));
	for (const auto& [cond, values] : {std::pair{CondEq, VariantArray{Variant{1}}},
									   {CondEq, VariantArray{Variant{true}}},
									   {CondLt, VariantArray{Variant{1.5}}},
									   {CondRange, VariantArray{Variant{1}, Variant{2}}},
									   {CondAllSet, VariantArray{Variant{1}}},
									   {CondSet, VariantArray{Variant{"abc"}, Variant{5}}}}) {
		SCOPED_TRACE(fmt::format("{} {}", CondTypeToStr(cond), values.Dump()));
		checkValues(Query{kOther}.Select("u").Where("id", CondEq, 5), cond, values, std::nullopt,
					fmt::format("Can't convert '{}' to number", kUuid));
	}
}

TEST_F(SubqueryComparisonApi, CompositeSparseGeometryAndNonIndexedFieldsArePushedDown) {
	rt.AddIndex(kOther, IndexDef{"b", {"b"}, "hash", "int", IndexOpts{}});
	rt.AddIndex(kOther, IndexDef{"name", {"name"}, "hash", "string", IndexOpts{}.SetCollateMode(CollateASCII)});
	rt.AddIndex(kOther, IndexDef{"cb", {"b"}, "hash", "composite", IndexOpts{}});
	rt.AddIndex(kOther, IndexDef{"bs", {"b", "name"}, "tree", "composite", IndexOpts{}});
	rt.AddIndex(kOther, IndexDef{"bs_ci", {"b", "name"}, "hash", "composite", IndexOpts{}.SetCollateMode(CollateASCII)});
	rt.AddIndex(kOther, IndexDef{"point", {"point"}, "rtree", "point", IndexOpts{}.RTreeType(IndexOpts::Linear)});
	rt.UpsertJSON(kOther, R"({"id":5,"b":7,"name":"john","point":[3,4],"loc":[3,4]})");
	const auto key = [](auto... components) { return VariantArray{Variant{VariantArray{Variant{components}...}}}; };
	const auto pushed = [&](std::string_view field, CondType cond, const VariantArray& values, SelectorMethod method) {
		expectPushdown(Query{kMain}.Where(Query{kOther}.Select(field), cond, values), field, method);
		checkValues(Query{kOther}.Select(field), cond, values, 2);
	};
	const auto notPushed = [&](std::string_view field, CondType cond, const VariantArray& values) {
		expectPushdown(Query{kMain}.Where(Query{kOther}.Select(field), cond, values), field, SelectorMethod::Any, 0);
		checkValues(Query{kOther}.Select(field), cond, values, 2);
	};
	pushed("bs", CondEq, key(7, "john"), SelectorMethod::Index);
	checkValues(Query{kOther}.Select("bs"), CondEq, key(7, "JOHN"), 0);
	pushed("bs", CondSet, VariantArray{key(1, "x")[0], key("7", "john")[0]}, SelectorMethod::Any);
	pushed("bs", CondLt, key(7, "zzz"), SelectorMethod::Any);
	pushed("cb", CondEq, VariantArray{Variant{7}}, SelectorMethod::Index);
	pushed("cb", CondEq, key(7), SelectorMethod::Index);
	pushed("bs_ci", CondEq, key(7, "john"), SelectorMethod::Any);
	pushed("sparse", CondEq, VariantArray{Variant{999}}, SelectorMethod::Index);
	pushed("sparse", CondGt, VariantArray{Variant{2}}, SelectorMethod::Any);
	pushed("point", CondDWithin, VariantArray::Create(Point{3.0, 4.0}, 0.1), SelectorMethod::Index);
	pushed("loc", CondDWithin, VariantArray::Create(Point{3.0, 4.0}, 0.1), SelectorMethod::Any);
	pushed("plain", CondEq, VariantArray{Variant{999}}, SelectorMethod::Any);
	pushed("plain", CondSet, VariantArray{Variant{"999"}, Variant{1000}}, SelectorMethod::Any);
	expectPushdown(Query{kMain}.Where(Query{kOther}.Select("plain"), CondEq, VariantArray{Variant{999}, Variant{}}), "plain",
				   SelectorMethod::Any, 2);
	pushed("plain_arr", CondAllSet, VariantArray{Variant{2}}, SelectorMethod::Any);
	notPushed("bs", CondLt, key(7.5, "a"));
	notPushed("bs_ci", CondLt, key(7, "zzz"));
	notPushed("cb", CondEq, VariantArray{Variant{6.5}, Variant{7}});
	notPushed("plain_arr", CondAllSet, VariantArray{Variant{1}, Variant{2}});
	for (const bool limited : {false, true}) {
		auto subquery = Query{kOther}.Select("plain");
		if (limited) {
			subquery.Limit(1000);
		}
		QueryResults qr;
		const auto err = rt.reindexer->Select(Query{kMain}.Strict(StrictModeIndexes).Where(std::move(subquery), CondEq, 999), qr);
		EXPECT_EQ(err.code(), errStrictMode) << err.what();
		EXPECT_NE(err.whatStr().find("allows aggregate index fields only"), std::string::npos) << err.what();
	}
	rt.UpsertJSON(reindexer::kConfigNamespace,
				  fmt::format(R"({{"type":"namespaces","namespaces":[{{"namespace":"{}","strict_mode":"indexes"}}]}})", kOther));
	checkValues(Query{kOther}.Select("plain"), CondEq, VariantArray{Variant{999}}, 2);
}

TEST_F(SubqueryComparisonApi, IncomparableValuesOfNonIndexedFieldsAreSkipped) {
	rt.UpsertJSON(kOther, R"({"id":5,"mixed":["abc",5]})");
	rt.UpsertJSON(kOther, R"({"id":6,"mixed":"abc"})");
	EXPECT_EQ(rt.Select(Query{kOther}.Where("mixed", CondEq, 5)).Count(), 1);
	const auto mixed = Query{kOther}.Select("mixed").Where("id", CondGe, 5).Sort("id", SortOrder::Desc);
	checkValues(mixed, CondEq, VariantArray{Variant{5}}, 2);
	checkValues(mixed, CondGt, VariantArray{Variant{4}}, 2);
	checkValues(mixed, CondEq, VariantArray{Variant{6}}, 0);
	checkValues(mixed, CondSet, VariantArray{Variant{6}, Variant{5}}, 2);
	checkValues(mixed, CondRange, VariantArray{Variant{4}, Variant{6}}, 2);
	checkValues(mixed, CondEq, VariantArray{Variant{"abc"}}, 2);
	checkEquivalent(Query{kMain}.Where(VariantArray{Variant{5}}, CondSet, Query{mixed}),
					Query{kMain}.Where(VariantArray{Variant{5}}, CondSet, Query{mixed}.Limit(1000)), 2);
}

TEST_F(SubqueryComparisonApi, NumbersAreComparedWithStringIndexesAsStrings) {
	rt.AddIndex(kOther, IndexDef{"s_hash", {"s_hash"}, "hash", "string", IndexOpts{}});
	rt.AddIndex(kOther, IndexDef{"s_arr", {"s_arr"}, "tree", "string", IndexOpts{}.Array()});
	rt.AddIndex(kOther, IndexDef{"s_sparse", {"s_sparse"}, "hash", "string", IndexOpts{}.Sparse()});
	rt.AddIndex(kOther, IndexDef{"s_numeric", {"s_numeric"}, "tree", "string", IndexOpts{}.SetCollateMode(CollateNumeric)});
	rt.AddIndex(kOther, IndexDef{"s_text", {"s_text"}, "text", "string", IndexOpts{}});
	for (const auto& [id, value] : {std::pair{5, "999"}, {6, "abc"}, {7, "10"}, {8, "02"}}) {
		rt.UpsertJSON(
			kOther,
			fmt::format(R"({{"id":{0},"s":"{1}","s_hash":"{1}","s_text":"{1}","s_arr":["{1}","x"],"s_sparse":"{1}","s_numeric":"{1}"}})",
						id, value));
	}
	const std::vector<std::pair<CondType, VariantArray>> conditions{
		{CondEq, VariantArray{Variant{999}}},
		{CondEq, VariantArray{Variant{2}}},
		{CondEq, VariantArray{Variant{1.5}}},
		{CondEq, VariantArray{Variant{true}}},
		{CondLt, VariantArray{Variant{1000}}},
		{CondGt, VariantArray{Variant{1000}}},
		{CondGe, VariantArray{Variant{int64_t{999}}}},
		{CondSet, VariantArray{Variant{1}, Variant{999}}},
		{CondSet, VariantArray{Variant{"abc"}, Variant{10}}},
		{CondRange, VariantArray{Variant{1}, Variant{5}}},
		{CondAllSet, VariantArray{Variant{999}}},
		{CondAllSet, VariantArray{Variant{999}, Variant{"x"}}},
	};
	for (const auto field : {"s", "s_hash", "s_arr", "s_sparse", "s_numeric", "s_text"}) {
		for (const auto& [cond, values] : conditions) {
			const auto subquery = Query{kOther}.Select(field).Where("id", CondGe, 5);
			const auto where =
				rt.Select(Query{kOther}.Where("id", CondGe, 5).Where(field == std::string_view{"s_text"} ? "s_hash" : field, cond, values));
			SCOPED_TRACE(fmt::format("{} {} {}", field, int(cond), values.Dump()));
			checkValues(subquery, cond, values, where.Count() ? 2 : 0);
			VariantArray asStrings;
			for (const auto& value : values) {
				asStrings.emplace_back(value.As<std::string>());
			}
			if (cond != CondRange && cond != CondAllSet) {
				const auto expected = rt.Select(Query{kMain}.Where(asStrings, cond, Query{subquery})).Count();
				checkEquivalent(Query{kMain}.Where(values, cond, Query{subquery}),
								Query{kMain}.Where(values, cond, Query{subquery}.Limit(1000)), expected);
			}
		}
	}
	expectPushdown(Query{kMain}.Where(Query{kOther}.Select("s_hash"), CondEq, 999), "s_hash");
}

TEST_F(SubqueryComparisonApi, UnknownFieldInSubquerySelectsNoValues) {
	const auto subquery = Query{kOther}.Select("no_such_field");
	checkValues(subquery, CondEq, VariantArray{Variant{1}}, 0);
	checkEquivalent(Query{kMain}.Where(VariantArray{Variant{1}}, CondSet, Query{subquery}),
					Query{kMain}.Where(VariantArray{Variant{1}}, CondSet, Query{subquery}.Limit(1000)), 0);
	EXPECT_EQ(rt.Select(Query{kMain}.Where("id", CondSet, Query{subquery})).Count(), 0);
	for (const bool limited : {false, true}) {
		auto strictSubquery = Query{subquery};
		if (limited) {
			strictSubquery.Limit(1000);
		}
		QueryResults qr;
		const auto err = rt.reindexer->Select(Query{kMain}.Strict(StrictModeNames).Where(std::move(strictSubquery), CondEq, 1), qr);
		EXPECT_EQ(err.code(), errStrictMode) << err.what();
	}
}

TEST_F(SubqueryComparisonApi, SparseIndexValuesAreReadByJsonPath) {
	rt.AddIndex(kOther, IndexDef{"score_idx", {"meta.score"}, "tree", "int", IndexOpts{}.Sparse()});
	rt.UpsertJSON(kOther, R"({"id":5,"meta":{"score":7}})");
	rt.UpsertJSON(kOther, R"({"id":6,"meta":{"score":8}})");
	for (const auto field : {"score_idx", "meta.score"}) {
		SCOPED_TRACE(field);
		checkValues(Query{kOther}.Select(field), CondEq, VariantArray{Variant{7}}, 2);
		checkValues(Query{kOther}.Select(field), CondGt, VariantArray{Variant{7}}, 2);
		checkValues(Query{kOther}.Select(field), CondSet, VariantArray{Variant{6}, Variant{9}}, 0);
		checkValues(Query{kOther}.Select(field).Where("id", CondEq, 5), CondGt, VariantArray{Variant{7}}, 0);
		checkValues(Query{kOther}.Select(field).Where("id", CondEq, 5), CondAllSet, VariantArray{Variant{7}}, 2);
	}
}

TEST_F(SubqueryComparisonApi, LikeIsPushedDownOnStringAndNonIndexedFields) {
	rt.AddIndex(kOther, IndexDef{"s_ascii", {"s_ascii"}, "tree", "string", IndexOpts{}.SetCollateMode(CollateASCII)});
	rt.AddIndex(kOther, IndexDef{"s_arr", {"s_arr"}, "hash", "string", IndexOpts{}.Array()});
	rt.AddIndex(kOther, IndexDef{"s_sparse", {"s_sparse"}, "hash", "string", IndexOpts{}.Sparse()});
	rt.AddIndex(kOther, IndexDef{"names", {"meta.names"}, "tree", "string", IndexOpts{}.Array().Sparse()});
	rt.AddIndex(kOther, IndexDef{"body", {"body"}, "text", "string", IndexOpts{}});
	rt.AddIndex(kOther, IndexDef{"cs", {"s"}, "hash", "composite", IndexOpts{}});
	rt.UpsertJSON(kOther, R"({"id":5,"s":"john","s_ascii":"john","s_arr":["x","john"],"s_sparse":"john","body":"john","plain_s":"john",
							 "meta":{"names":[null,"john"]}})");
	rt.UpsertJSON(kOther, R"({"id":6,"meta":{"names":["john",null]}})");
	rt.UpsertJSON(kOther, R"({"id":7,"meta":{"names":[null]}})");
	for (const auto field : {"s", "s_ascii", "s_arr", "s_sparse", "plain_s", "names"}) {
		expectPushdown(Query{kMain}.Where(Query{kOther}.Select(field), CondLike, "jo%"), field, SelectorMethod::Any);
		for (const int id : {5, 6, 7}) {
			for (const auto pattern : {"jo%", "JO%", "_ohn", "x%", "zz%"}) {
				SCOPED_TRACE(fmt::format("{} {} {}", field, id, pattern));
				const auto where = rt.Select(Query{kOther}.Where("id", CondEq, id).Where(field, CondLike, pattern));
				checkValues(Query{kOther}.Select(field).Where("id", CondEq, id), CondLike, VariantArray{Variant{pattern}},
							where.Count() ? 2 : 0);
			}
		}
	}
	for (const auto field : {"body", "cs"}) {
		expectPushdown(Query{kMain}.Where(Query{kOther}.Select(field), CondLike, "jo%"), field, SelectorMethod::Any, 0);
	}
}

Query SubqueryComparisonApi::withScenario(Query query, Scenario scenario, bool limited) {
	const auto limit = [limited](Query subquery) {
		if (limited) {
			subquery.Limit(1000);
		}
		return subquery;
	};
	switch (scenario) {
		case Scenario::StringWithNumber:
			query.Where(limit(Query{kOther}.Select("s").Where("id", CondEq, 999)), CondGt, 1000);
			break;
		case Scenario::AllSetWithSeveralValues:
			query.Where(limit(Query{kOther}.Select("id")), CondAllSet, VariantArray{Variant{1}, Variant{2}});
			break;
		case Scenario::Now:
			query.Where(limit(Query{kOther}.Select("i")), CondLt, functions::Now());
			break;
	}
	return query;
}

TEST_F(SubqueryComparisonApi, UpdateAndDeleteMatchLimitedSubqueries) {
	const auto runModification = [&](Scenario scenario, bool update, bool limited) {
		SCOPED_TRACE(limited ? "LIMIT 1000" : "without LIMIT");
		std::ignore = rt.Delete(Query{kMain});
		for (const int id : {1, 2}) {
			rt.UpsertJSON(kMain, fmt::format(R"({{"id":{}}})", id));
		}
		auto query = withScenario(Query{kMain}, scenario, limited);
		if (update) {
			query.Set("updated", 1);
		}
		QueryResults result;
		const auto err = update ? rt.reindexer->Update(query, result) : rt.reindexer->Delete(query, result);
		EXPECT_TRUE(err.ok()) << err.what();
		const size_t remaining = rt.Select(Query{kMain}).Count();
		const size_t marked = update ? rt.Select(Query{kMain}.Where("updated", CondEq, 1)).Count() : 0;
		return std::tuple{err.code(), result.Count(), remaining, marked};
	};
	for (const auto& [scenario, name] : kScenarios) {
		for (const bool update : {false, true}) {
			SCOPED_TRACE(fmt::format("{} / {}", name, update ? "UPDATE" : "DELETE"));
			const auto unlimited = runModification(scenario, update, false);
			const auto limited = runModification(scenario, update, true);
			EXPECT_EQ(unlimited, limited);
			EXPECT_EQ(std::get<0>(unlimited), errOK);
			EXPECT_EQ(std::get<1>(unlimited), 2);
			EXPECT_EQ(std::get<2>(unlimited), update ? 2 : 0);
			EXPECT_EQ(std::get<3>(unlimited), update ? 2 : 0);
		}
	}
}

TEST_F(SubqueryComparisonApi, JoinMatchesLimitedSubqueries) {
	for (const auto& [scenario, name] : kScenarios) {
		for (const bool limited : {false, true}) {
			SCOPED_TRACE(fmt::format("{} / {}", name, limited ? "LIMIT 1000" : "without LIMIT"));
			const auto query = Query{kMain}.InnerJoin(withScenario(Query{kOther}, scenario, limited), "id", CondEq, "id");
			const auto sql = query.GetSQL();
			const auto dsl = query.GetJSON();
			EXPECT_EQ(query, Query::FromSQL(sql));
			EXPECT_EQ(query, Query::FromJSON(dsl));
			for (const Query& current : {query, Query::FromSQL(sql), Query::FromJSON(dsl)}) {
				SCOPED_TRACE(current.GetSQL());
				QueryResults result;
				const auto err = rt.reindexer->Select(current, result);
				ASSERT_TRUE(err.ok()) << err.what();
				EXPECT_EQ(result.Count(), 2);
			}
		}
	}
}

TEST_F(SubqueryComparisonApi, SeveralSubqueriesInOneQuery) {
	struct [[nodiscard]] Condition {
		std::string_view field;
		CondType cond;
		VariantArray values;
		bool matches;
		bool pushed;
	};
	const Condition pushedConditions[]{{"i", CondEq, VariantArray{Variant{999}}, true, true},
									   {"i", CondEq, VariantArray{Variant{5}}, false, true}};
	const Condition comparedConditions[]{{"id", CondAllSet, VariantArray{Variant{1}, Variant{2}}, true, false},
										 {"id", CondAllSet, VariantArray{Variant{1}, Variant{5}}, false, false}};
	const auto check = [&](const Condition& first, const Condition& second, OpType op) {
		const auto makeQuery = [&](bool limited) {
			Query query = Query{kMain}.Where("id", CondEq, 1);
			for (const Condition* condition : {&first, &second}) {
				Query subquery = Query{kOther}.Select(condition->field);
				if (limited) {
					subquery.Limit(1000);
				}
				if (condition == &second && op == OpOr) {
					query.Or();
				}
				query.Where(std::move(subquery), condition->cond, condition->values);
			}
			return query;
		};
		Query query = makeQuery(false);
		SCOPED_TRACE(query.GetSQL());
		const bool expected = op == OpOr ? first.matches || second.matches : first.matches && second.matches;
		checkEquivalent(query, makeQuery(true), expected ? 1 : 0);

		auto result = rt.Select(query.Explain());
		const auto explain = result.GetExplainResults();
		const auto subqueries = YAML::Load(explain)["subqueries"];
		ASSERT_EQ(subqueries.size(), 2) << explain;
		for (const auto& [i, condition] : {std::pair{0, &first}, {1, &second}}) {
			EXPECT_EQ(countFieldSelectors(subqueries[i]["explain"]["selectors"], condition->field, SelectorMethod::Any),
					  condition->pushed ? 1 : 0)
				<< explain;
		}
	};
	for (const auto& pushed : pushedConditions) {
		for (const auto& compared : comparedConditions) {
			for (const auto op : {OpAnd, OpOr}) {
				check(pushed, compared, op);
				check(compared, pushed, op);
			}
		}
	}
}

TEST_F(SubqueryComparisonApi, SmallLimitCutsComparedValues) {
	const auto check = [&](const Query& subquery, unsigned limit, CondType cond, const VariantArray& values, size_t expected) {
		SCOPED_TRACE(fmt::format("LIMIT {} {} {}", limit, CondTypeToStr(cond), values.Dump()));
		const auto unlimited = Query{kMain}.Where(Query{subquery}, cond, values);
		checkEquivalent(unlimited, unlimited, 2);
		const auto limited = Query{kMain}.Where(Query{subquery}.Limit(limit), cond, values);
		checkEquivalent(limited, limited, expected);
	};
	const auto ids = Query{kOther}.Select("id").Sort("id", SortOrder::Desc);
	check(ids, 0, CondEq, VariantArray{Variant{999}}, 0);
	check(ids, 1, CondEq, VariantArray{Variant{999}}, 2);
	check(ids, 1, CondEq, VariantArray{Variant{2}}, 0);
	check(ids, 2, CondEq, VariantArray{Variant{2}}, 2);
	check(ids, 1, CondSet, VariantArray{Variant{1}, Variant{2}}, 0);
	check(ids, 2, CondSet, VariantArray{Variant{1}, Variant{2}}, 2);
	check(ids, 1, CondLt, VariantArray{Variant{999}}, 0);
	check(ids, 2, CondLt, VariantArray{Variant{999}}, 2);
	check(ids, 1, CondAllSet, VariantArray{Variant{2}, Variant{999}}, 0);
	check(ids, 2, CondAllSet, VariantArray{Variant{2}, Variant{999}}, 2);

	const auto withoutLast = Query{ids}.Offset(1);
	check(withoutLast, 1, CondEq, VariantArray{Variant{2}}, 2);
	check(withoutLast, 1, CondEq, VariantArray{Variant{1}}, 0);

	const auto sparse = Query{kOther}.Select("sparse");
	check(Query{sparse}.Sort("id", SortOrder::Desc), 1, CondEq, VariantArray{Variant{}}, 0);
	check(Query{sparse}.Sort("id", SortOrder::Asc), 1, CondEq, VariantArray{Variant{}}, 2);
}

TEST_F(SubqueryComparisonApi, PreservesFilteringOffsetsAndOperandDirection) {
	for (const auto& subquery :
		 {Query{kOther}.Select("i").Where("id", CondEq, 1).Or().Where("id", CondEq, 2),
		  Query{kOther}.Select("i").Not().Where("id", CondEq, 999), Query{kOther}.Select("i").Sort("id", SortOrder::Asc).Offset(1),
		  Query{kOther}.Select("i").Where("id", CondEq, -1)}) {
		for (const auto cond : {CondEq, CondLt, CondGt, CondAllSet}) {
			checkValues(subquery, cond, VariantArray{Variant{999}});
		}
	}
	for (const auto cond : {CondSet, CondAllSet}) {
		checkEquivalent(Query{kMain}.Where(VariantArray{Variant{1}, Variant{2}}, cond, Query{kOther}.Select("id")),
						Query{kMain}.Where(VariantArray{Variant{1}, Variant{2}}, cond, Query{kOther}.Select("id").Limit(1000)));
	}
}

}  // namespace
}  // namespace reindexer_tests
