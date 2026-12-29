#include <gtest/gtest.h>
#include "core/query/query_impl.h"
#include "tools/jsontools.h"
#include "tools/serilize/wrserializer.h"

namespace reindexer_tests {

using reindexer::Query;
using reindexer::Variant;

namespace {
constexpr char kDefaultNs[] = "test_namespace";
constexpr char kAuthorsNs[] = "authors_namespace";
constexpr char kBooksNs[] = "books_namespace";
constexpr char kCountriesNs[] = "countries_namespace";
constexpr char kGenresNs[] = "genres_namespace";
constexpr char kLocationNs[] = "location_namespace";
constexpr char kAge[] = "age";
constexpr char kAuthorId[] = "authorid";
constexpr char kAuthorIdFk[] = "authorid_fk";
constexpr char kBookId[] = "bookid";
constexpr char kCountryId[] = "countryid";
constexpr char kCountryIdFk[] = "countryid_fk";
constexpr char kGenreId[] = "genreid";
constexpr char kGenreIdFk[] = "genreid_fk";
constexpr char kLocationId[] = "locationid";
constexpr char kLocationIdFk[] = "locationid_fk";
constexpr char kPages[] = "pages";
constexpr char kPrice[] = "price";
constexpr char kTitle[] = "title";
}  // namespace

static void checkQueryDslParse(const reindexer::Query& q) {
	const std::string dsl = Impl(q).GetJSON();
	Query parsedQuery = Query::FromJSON(dsl);
	ASSERT_EQ(q, parsedQuery) << "DSL:\n" << dsl << "\nOriginal query:\n" << q.GetSQL() << "\nParsed query:\n" << parsedQuery.GetSQL();
}

TEST(QueryDslRoundTrip, JoinsDSLTest) {
	Query queryGenres(kGenresNs);
	Query queryAuthors(kAuthorsNs);
	const auto queryBooks = Query(kBooksNs)
								.Limit(10)
								.Where(kPrice, CondGe, 500)
								.Or()
								.InnerJoin(std::move(queryGenres), kGenreIdFk, CondEq, kGenreId)
								.LeftJoin(std::move(queryAuthors), kAuthorIdFk, CondEq, kAuthorId);
	checkQueryDslParse(queryBooks);
}

TEST(QueryDslRoundTrip, NestedJoinsDSLTest) {
	auto queryLocations = Query{kLocationNs}.Limit(100).LeftJoin(Query{kCountriesNs}, kCountryIdFk, CondEq, kCountryId);

	auto queryAuthors = Query{kAuthorsNs}.Limit(100).InnerJoin(std::move(queryLocations), kLocationIdFk, CondEq, kLocationId);

	auto queryBooks = Query{kBooksNs}.Limit(50).InnerJoin(std::move(queryAuthors), kAuthorIdFk, CondEq, kAuthorId);

	checkQueryDslParse(queryBooks);
}

TEST(QueryDslRoundTrip, EqualPositionDSLTest) {
	const auto query = Query(kDefaultNs)
						   .Where("f1", CondEq, 1)
						   .Where("f2", CondEq, 2)
						   .Or()
						   .Where("f3", CondEq, 2)
						   .EqualPositions({"f1", "f2"})
						   .EqualPositions({"f1", "f3"})
						   .OpenBracket()
						   .Where("f4", CondEq, 4)
						   .Where("f5", CondLt, 10)
						   .EqualPositions({"f4", "f5"})
						   .CloseBracket();
	checkQueryDslParse(query);
}

TEST(QueryDslRoundTrip, MergedQueriesDSLTest) {
	Query mainBooksQuery{Query(kBooksNs).Limit(10).Where(kPrice, CondGe, 500)};
	Query firstMergedQuery{Query(kBooksNs).Offset(10).Limit(100).Where(kPages, CondLe, 250)};
	Query secondMergedQuery{Query(kBooksNs).Offset(100).Limit(50).Where(kBookId, CondGe, 100)};

	mainBooksQuery.Merge(std::move(firstMergedQuery));
	mainBooksQuery.Merge(std::move(secondMergedQuery));
	checkQueryDslParse(mainBooksQuery);
}

TEST(QueryDslRoundTrip, AggregateFunctonsDSLTest) {
	Query query{Query(kBooksNs).Offset(10).Limit(100).Where(kPages, CondGe, 150)};
	query.Aggregate(AggAvg, {kPrice});
	query.Aggregate(AggSum, {kPages});
	query.Aggregate(AggFacet, {kTitle, kPages}, {{{kTitle, true}}}, 100, 10);
	checkQueryDslParse(query);
}

TEST(QueryDslRoundTrip, SelectFilterDSLTest) {
	auto query = Query(kBooksNs).Offset(10).Limit(100).Where(kPages, CondGe, 150).Select(kPrice, kPages, kTitle);
	checkQueryDslParse(query);
}

TEST(QueryDslRoundTrip, ModifySelectFilterDSLTest) {
	checkQueryDslParse(Query::FromSQL("UPDATE ns SET field1 = 'x' WHERE a = true"));
	checkQueryDslParse(Query::FromSQL("UPDATE ns SET field1 = 'x' WHERE a = true").Select("id"));
	checkQueryDslParse(Query::FromSQL("UPDATE ns SET field1 = 'x' WHERE a = true").SelectAllFields());
	checkQueryDslParse(Query::FromSQL("DELETE FROM ns WHERE a = true"));
	checkQueryDslParse(Query::FromSQL("DELETE FROM ns WHERE a = true").Select("id", "vectors()"));
	checkQueryDslParse(Query::FromSQL("DELETE FROM ns WHERE a = true").SelectAllFields());
}

TEST(QueryDslRoundTrip, SelectFilterInJoinDSLTest) {
	Query queryBooks = Query(kBooksNs).Limit(10).Select(kPrice, kTitle);
	{
		Query queryAuthors = Query(kAuthorsNs).Select(kAuthorId, kAge);

		queryBooks.LeftJoin(std::move(queryAuthors), kAuthorIdFk, CondEq, kAuthorId);
	}
	checkQueryDslParse(queryBooks);
}

TEST(QueryDslRoundTrip, ReqTotalDSLTest) {
	Query query{Query(kBooksNs).Offset(10).Limit(100).Where(kPages, CondGe, 150)};
	checkQueryDslParse(query);

	query.CachedTotal();
	checkQueryDslParse(query);

	query.ReqTotal();
	checkQueryDslParse(query);
}

TEST(QueryDslRoundTrip, SelectFunctionsDSLTest) {
	const auto query =
		Query(kBooksNs).Offset(10).Limit(100).Where(kPages, CondGe, 150).AddFunction("f1()").AddFunction("f2()").AddFunction("f3()");
	checkQueryDslParse(query);
}

TEST(QueryDslRoundTrip, CompositeValuesDSLTest) {
	std::string pagesBookidIndex = kPages + std::string("+") + kBookId;
	Query query{Query(kBooksNs).WhereComposite(pagesBookidIndex, CondGe, {{Variant(500), Variant(10)}})};
	checkQueryDslParse(query);
}

TEST(QueryDslRoundTrip, GeneralDSLTest) {
	Query queryGenres(kGenresNs);
	Query queryAuthors(kAuthorsNs);
	Query queryBooks{Query(kBooksNs).Limit(10).Where(kPrice, CondGe, 500)};
	Query innerJoinQuery = queryBooks.InnerJoin(std::move(queryAuthors), kAuthorIdFk, CondEq, kAuthorId);

	Query testDslQuery = innerJoinQuery.Or().InnerJoin(std::move(queryGenres), kGenreIdFk, CondEq, kGenreId);
	testDslQuery.Merge(std::move(queryBooks));
	testDslQuery.Merge(std::move(innerJoinQuery));
	testDslQuery.Select(kGenreId, kBookId, kAuthorIdFk);
	testDslQuery.AddFunction("f1()");
	testDslQuery.AddFunction("f2()");
	testDslQuery.Aggregate(AggDistinct, {kBookId});

	checkQueryDslParse(testDslQuery);
}

TEST(QueryDslRoundTrip, DSL_SQLConvertionTest) {
	auto json = R"json({
		"namespace":"ns1",
		"type":"select",
		"select_filter":[
			"*",
			"vectors()"
		],
		"filters":[
			{
				"op":"NOT",
				"join_query":{
					"namespace":"ns2",
					"select_filter":[
						"*",
						"vectors()"
					],
					"type":"INNER",
					"on":[
						{
							"op":"NOT",
							"left_field":"lfield",
							"cond":"SET",
							"right_field":"rfield"
						}
					]
				}
			}
		],
		"sort":{
			"field":"ns2.respons",
			"desc":false
		},
		"limit":12
	})json";

	const auto testQueryFromDSL = Query::FromJSON(json);
	const auto sql = testQueryFromDSL.GetSQL();
	const Query testQueryFromSQL = Query::FromSQL(sql);
	ASSERT_EQ(sql, testQueryFromSQL.GetSQL()) << "SQL: " << sql;
	ASSERT_EQ("SELECT *, vectors() FROM ns1 WHERE NOT INNER JOIN ns2 ON NOT ns1.lfield IN ns2.rfield ORDER BY 'ns2.respons' LIMIT 12", sql);
}

static void checkQueryDsl(const Query& src) {
	reindexer::ConstQueryImpl srcImpl = Impl(src);
	const std::string dsl = srcImpl.GetJSON();
	Query dst;
	EXPECT_NO_THROW(dst = Query::FromJSON(dsl));
	reindexer::ConstQueryImpl dstImpl = Impl(dst);
	bool objectValues = false;
	if (srcImpl.UpdateFields().size() > 0) {
		EXPECT_TRUE(srcImpl.UpdateFields().size() == dstImpl.UpdateFields().size());
		for (size_t i = 0; i < srcImpl.UpdateFields().size(); ++i) {
			if (srcImpl.UpdateFields()[i].Mode() == FieldModeSetJson) {
				ASSERT_EQ(srcImpl.UpdateFields()[i].Values().size(), 1);
				EXPECT_TRUE(srcImpl.UpdateFields()[i].Values().front().Type().Is<reindexer::KeyValueType::String>());
				ASSERT_EQ(dstImpl.UpdateFields()[i].Values().size(), 1);
				EXPECT_TRUE(dstImpl.UpdateFields()[i].Values().front().Type().Is<reindexer::KeyValueType::String>());
				reindexer::WrSerializer wrser1;
				reindexer::prettyPrintJSON(std::string_view(srcImpl.UpdateFields()[i].Values().front()), wrser1);
				reindexer::WrSerializer wrser2;
				reindexer::prettyPrintJSON(std::string_view(dstImpl.UpdateFields()[i].Values().front()), wrser2);
				EXPECT_EQ(wrser1.Slice(), wrser2.Slice());
				objectValues = true;
			}
		}
	}
	if (objectValues) {
		EXPECT_EQ(srcImpl.Entries(), dstImpl.Entries());
		EXPECT_EQ(srcImpl.Aggregations(), dstImpl.Aggregations());
		EXPECT_EQ(srcImpl.NsName(), dstImpl.NsName());
		EXPECT_EQ(srcImpl.GetSortingEntries(), dstImpl.GetSortingEntries());
		EXPECT_EQ(srcImpl.CalcTotal(), dstImpl.CalcTotal());
		EXPECT_EQ(srcImpl.Offset(), dstImpl.Offset());
		EXPECT_EQ(srcImpl.Limit(), dstImpl.Limit());
		EXPECT_EQ(srcImpl.DebugLevel(), dstImpl.DebugLevel());
		EXPECT_EQ(srcImpl.GetStrictMode(), dstImpl.GetStrictMode());
		EXPECT_EQ(srcImpl.ForcedSortOrder(), dstImpl.ForcedSortOrder());
		EXPECT_EQ(srcImpl.SelectFilters(), dstImpl.SelectFilters());
		EXPECT_EQ(srcImpl.SelectFunctions(), dstImpl.SelectFunctions());
		ASSERT_EQ(srcImpl.JoinQueries().size(), dstImpl.JoinQueries().size());
		for (size_t i = 0; i < srcImpl.JoinQueries().size(); ++i) {
			EXPECT_EQ(srcImpl.JoinQueries()[i], dstImpl.JoinQueries()[i]);
			EXPECT_EQ(JoinedImpl(srcImpl.JoinQueries()[i]).GetJoinType(), JoinedImpl(dstImpl.JoinQueries()[i]).GetJoinType());
			EXPECT_EQ(JoinedImpl(srcImpl.JoinQueries()[i]).JoinEntries(), JoinedImpl(dstImpl.JoinQueries()[i]).JoinEntries());
		}
		ASSERT_EQ(srcImpl.MergeQueries().size(), dstImpl.MergeQueries().size());
		for (size_t i = 0; i < srcImpl.MergeQueries().size(); ++i) {
			EXPECT_EQ(srcImpl.MergeQueries()[i], dstImpl.MergeQueries()[i]);
			EXPECT_EQ(JoinedImpl(srcImpl.MergeQueries()[i]).GetJoinType(), JoinedImpl(dstImpl.MergeQueries()[i]).GetJoinType());
			EXPECT_EQ(JoinedImpl(srcImpl.MergeQueries()[i]).JoinEntries(), JoinedImpl(dstImpl.MergeQueries()[i]).JoinEntries());
		}
	} else {
		EXPECT_EQ(dst, src);
	}
}

TEST(QueryDslRoundTrip, TestModifyQueriesSqlEncoder) {
	constexpr std::string_view sqlUpdate =
		"UPDATE ns SET field1 = 'mrf', field2 = field2+1, field3 = ['one', 'two', 'three', 'four', 'five'] WHERE a = true AND location = "
		"'msk'";
	Query q1 = Query::FromSQL(sqlUpdate);
	EXPECT_EQ(q1.GetSQL(), sqlUpdate);
	checkQueryDsl(q1);

	constexpr std::string_view sqlDrop = "UPDATE ns DROP field1, field2 WHERE a = true AND location = 'msk'";
	Query q2 = Query::FromSQL(sqlDrop);
	EXPECT_EQ(q2.GetSQL(), sqlDrop);
	checkQueryDsl(q2);

	constexpr std::string_view sqlUpdateWithObject =
		R"(UPDATE ns SET field = {"id":0,"name":"apple","price":1000,"nested":{"n_id":1,"desription":"good","array":[{"id":1,"description":"first"},{"id":2,"description":"second"},{"id":3,"description":"third"}]},"bonus":7} WHERE a = true AND location = 'msk')";
	Query q3 = Query::FromSQL(sqlUpdateWithObject);
	EXPECT_EQ(q3.GetSQL(), sqlUpdateWithObject);
	checkQueryDsl(q3);

	constexpr std::string_view sqlTruncate = R"(TRUNCATE ns)";
	Query q4 = Query::FromSQL(sqlTruncate);
	EXPECT_EQ(q4.GetSQL(), sqlTruncate);
	checkQueryDsl(q4);

	constexpr std::string_view sqlArrayAppend = R"(UPDATE ns SET array = array||[1,2,3]||array2||objects[0].nested.prices[0])";
	Query q5 = Query::FromSQL(sqlArrayAppend);
	EXPECT_EQ(q5.GetSQL(), sqlArrayAppend);
	checkQueryDsl(q5);

	constexpr std::string_view sqlIndexUpdate = R"(UPDATE ns SET objects[0].nested.prices[*] = 'NE DOROGO!')";
	Query q6 = Query::FromSQL(sqlIndexUpdate);
	EXPECT_EQ(q6.GetSQL(), sqlIndexUpdate);
	checkQueryDsl(q6);

	constexpr std::string_view sqlSpeccharsUpdate = R"(UPDATE ns SET f1 = 'HELLO\n\r\b\f', f2 = '\t', f3 = '\"')";
	Query q7 = Query::FromSQL(sqlSpeccharsUpdate);
	EXPECT_EQ(q7.GetSQL(), R"(UPDATE ns SET f1 = 'HELLO\n\r\b\f', f2 = '\t', f3 = '"')");
	checkQueryDsl(q7);

	{
		// Check from #674
		auto q = Query::FromSQL(
			"explain select id, name, count(*) from ns where (a = 100 and b = 10 equal_position(a,b)) or (c < 10 and d = 77 "
			"equal_position(c,d)) inner join (select * from ns2 where not a == 0) on ns.id == ns2.id order by id limit 100 offset 10");
		q.Merge(Query("ns3"));
		q.Merge(Query("ns4"));
		Query dst;
		EXPECT_NO_THROW(dst = Query::FromJSON(q.GetJSON()));
		ASSERT_EQ(q.GetSQL(), dst.GetSQL());
	}
}

}  // namespace reindexer_tests
