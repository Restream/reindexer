#include <gmock/gmock.h>
#include "core/query/query_impl.h"

#include <functional>
#include <limits>
#include <optional>
#include <set>
#include <stdexcept>
#include <thread>
#include <tuple>

#include "core/cjson/csvbuilder.h"
#include "core/enums.h"
#include "core/function/function.h"
#include "core/function/precomputed_values.h"
#include "core/query/expression/arithmetic_expression.h"
#include "core/query/expression/expression.h"
#include "core/query/functions_optimizations.h"
#include "core/query/queryconditions_evaluator.h"
#include "core/schema.h"
#include "core/system_ns_names.h"
#include "csv2jsonconverter.h"
#include "queries_api.h"
#include "tools/json2kv.h"
#include "tools/jsontools.h"
#include "tools/timetools.h"

namespace reindexer_tests {

using reindexer::Error;
using reindexer::IndexOpts;

TEST(QueryImplWrapper, EqualityAndNestedWalk) {
	using namespace reindexer;

	Query left{"main"};
	Query right{"main"};
	Impl(left).Join(OpAnd, JoinedQuery{JoinType::LeftJoin, Query{"joined"}});
	Impl(right).Join(OpAnd, JoinedQuery{JoinType::InnerJoin, Query{"joined"}});
	EXPECT_NE(left, right);

	JoinedQuery leftJoin{JoinType::LeftJoin, Query{"joined"}};
	JoinedQuery rightJoin{JoinType::LeftJoin, Query{"joined"}};
	JoinedImpl(leftJoin).EmplaceBackOnEntry(OpAnd, "left", CondEq, "right");
	JoinedImpl(rightJoin).EmplaceBackOnEntry(OpAnd, "left", CondEq, "other");
	EXPECT_NE(leftJoin, rightJoin);

	Query nested{"main"};
	Impl(nested).Join(OpAnd, std::move(leftJoin));
	nested.Merge(Query{"merged"});
	size_t visited = 0;
	Impl(std::as_const(nested)).WalkNested(true, true, true, [&visited](ConstQueryImpl) noexcept { ++visited; });
	EXPECT_EQ(visited, 3);
}

TEST_F(ReindexerApi, PayloadConditionsMatchWhere) {
	using namespace reindexer;
	const std::string ns = "payload_conditions";
	rt.OpenNamespace(ns);
	rt.AddIndex(ns, IndexDef{"id", {"id"}, "hash", "int", IndexOpts{}.PK()});
	for (const auto json : {
			 R"({"id":1})",
			 R"({"id":2,"x":null,"y":null})",
			 R"({"id":3,"x":[],"y":[]})",
			 R"({"id":4,"x":{},"y":{}})",
			 R"({"id":5,"x":{"value":1},"y":{"value":1}})",
			 R"({"id":6,"x":[null],"y":[null]})",
			 R"({"id":7,"x":[null,1],"y":[1]})",
			 R"({"id":8,"x":2,"y":"2"})",
			 R"({"id":9,"x":"10","y":2})",
			 R"({"id":10,"x":2,"y":2.0})",
			 R"({"id":11,"x":"abc","y":"abc"})",
			 R"({"id":12,"x":true,"y":1})",
			 R"({"id":13,"x":[0,2,4],"y":[2,2]})",
			 R"({"id":14,"x":["abc",2],"y":[2,"abc"]})",
			 R"({"id":15,"x":["2","02"],"y":[1,2]})",
			 R"({"id":16,"x":["2"],"y":[1]})",
			 R"({"id":17,"x":["02"],"y":[2]})",
		 }) {
		rt.UpsertJSON(ns, json);
	}

	std::vector<Query> queries;
	for (const auto cond : {CondAny, CondEmpty}) {
		queries.emplace_back(Query(ns).Where("x", cond, VariantArray{}));
	}
	for (const auto cond : {CondEq, CondLt, CondLe, CondGt, CondGe, CondSet, CondAllSet}) {
		queries.emplace_back(Query(ns).Where("x", cond, 2));
		queries.emplace_back(Query(ns).WhereBetweenFields("x", cond, "y"));
	}
	queries.emplace_back(Query(ns).Where("x", CondRange, {1, 3}));
	queries.emplace_back(Query(ns).Where("x", CondAllSet, {2, 2}));
	queries.emplace_back(Query(ns).Where("x", CondAllSet, {"2", "02"}));
	queries.emplace_back(Query(ns).Where("x", CondAllSet, {"02", "2"}));
	queries.emplace_back(Query(ns).Where("x", CondAllSet, {"02", "2", "2.0", "002"}));
	queries.emplace_back(Query::FromSQL("SELECT * FROM " + ns + " WHERE x ALLSET (true,1,'true','01')"));
	queries.emplace_back(Query(ns)
							 .OpenBracket()
							 .Where("x", CondAllSet, {"2", "02"})
							 .Or()
							 .Where("y", CondAllSet, {1, 2})
							 .CloseBracket()
							 .Not()
							 .Where("x", CondAllSet, {"missing", "value"}));
	queries.emplace_back(Query(ns).Where("x", CondAllSet, VariantArray{}));
	queries.emplace_back(Query(ns).Where("x", CondLike, "a%"));
	queries.emplace_back(Query(ns)
							 .OpenBracket()
							 .Where("x", CondEq, 2)
							 .Or()
							 .Where("x", CondEmpty, VariantArray{})
							 .CloseBracket()
							 .Not()
							 .Where("x", CondEq, 10));

	const auto all = rt.Select(Query(ns));
	const auto pt = all.GetPayloadType(0);
	const auto tm = all.GetTagsMatcher(0);
	for (const auto& query : queries) {
		SCOPED_TRACE(query.GetSQL());
		QueryEntries entries{Impl(query).Entries()};
		const auto bind = [&tm](QueryField& field) {
			FieldsSet fields;
			fields.PushBack(tm.path2tag(field.FieldName()));
			field.SetField(std::move(fields));
		};
		for (size_t i = 0; i < entries.Size(); ++i) {
			if (entries.Is<QueryEntry>(i)) {
				bind(entries.Get<QueryEntry>(i).FieldData());
			} else if (entries.Is<BetweenFieldsQueryEntry>(i)) {
				auto& entry = entries.Get<BetweenFieldsQueryEntry>(i);
				bind(entry.LeftFieldData());
				bind(entry.RightFieldData());
			}
		}
		std::set<int> expected;
		for (auto it : rt.Select(query)) {
			expected.insert(it.GetItem()["id"].As<int>());
		}
		const auto evaluator = QueryConditionsEvaluator::PrepareForEvaluation(entries, pt);
		std::set<int> actual;
		for (auto it : all) {
			const auto itemRef = it.GetItemRef();
			if (evaluator.Evaluate(entries, ConstPayload{pt, itemRef.Value()})) {
				actual.insert(it.GetItem()["id"].As<int>());
			}
		}
		EXPECT_EQ(actual, expected);
	}

	EXPECT_THROW(std::ignore = QueryEntries::CheckIfSatisfyCondition(VariantArray{Variant{"abc"}}, CondEq, VariantArray{Variant{1}}),
				 Error);
	EXPECT_FALSE(QueryEntries::CheckIfSatisfyCondition(VariantArray{Variant{1}}, CondAllSet, VariantArray{}));
}

TEST_F(ReindexerApi, PreparedConditionEvaluatorPreservesStateOnCopyAndMove) {
	using namespace reindexer;
	const std::string ns = "copied_condition_evaluator";
	rt.OpenNamespace(ns);
	rt.AddIndex(ns, IndexDef{"id", {"id"}, "hash", "int", IndexOpts{}.PK()});
	rt.AddIndex(ns, IndexDef{"labels", {"labels"}, "hash", "string", IndexOpts{}.Array().SetCollateMode(CollateASCII)});
	rt.AddIndex(ns, IndexDef{"tag", {"tag"}, "hash", "string", IndexOpts{}.SetCollateMode(CollateASCII)});
	for (const auto json : {R"({"id":1,"labels":["ALPHA","BETA"],"tag":"YES"})", R"({"id":2,"labels":["ALPHA"],"tag":"YES"})",
							R"({"id":3,"labels":["ALPHA","BETA"],"tag":"NO"})"}) {
		rt.UpsertJSON(ns, json);
	}
	const auto all = rt.Select(Query(ns));
	const auto pt = all.GetPayloadType(0);
	QueryEntries copiedEntries;
	std::optional<QueryConditionsEvaluator> copiedEvaluator;
	{
		const auto query = Query(ns).Where("labels", CondAllSet, {"alpha", "beta"}).Where("tag", CondEq, "yes");
		QueryEntries entries{Impl(query).Entries()};
		for (size_t i = 0; i < entries.Size(); ++i) {
			auto& entry = entries.Get<QueryEntry>(i);
			const auto field = pt.FieldByName(entry.FieldName());
			entry.SetIndexData(field, entry.FieldName(), FieldsSet{field}, KeyValueType::String{}, KeyValueType::String{},
							   pt.Field(field).IsArray(), {});
		}
		std::vector<CollateOpts> collations(entries.Size(), CollateOpts{CollateASCII});
		const auto evaluator = QueryConditionsEvaluator::PrepareForEvaluation(entries, pt, collations);
		for (auto& collate : collations) {
			collate.mode = CollateNone;
		}
		copiedEntries = QueryEntries{entries};
		copiedEvaluator = evaluator;
	}
	const auto entries = std::move(copiedEntries);
	ASSERT_TRUE(copiedEvaluator.has_value());
	const auto evaluator = std::move(*copiedEvaluator);
	std::set<int> actual;
	for (auto it : all) {
		const auto itemRef = it.GetItemRef();
		if (evaluator.Evaluate(entries, ConstPayload{pt, itemRef.Value()})) {
			actual.insert(it.GetItem()["id"].As<int>());
		}
	}
	EXPECT_EQ(actual, (std::set<int>{1}));
}

TEST_F(QueriesApi, QueriesStandardTestSet) {
	try {
		FillDefaultNamespace(0, 2500, 20);
		FillDefaultNamespace(2500, 2500, 0);
		FillCompositeIndexesNamespace(0, 1000);
		FillTestSimpleNamespace();
		FillComparatorsNamespace();
		FillTestJoinNamespace(0, 300);
		FillGeomNamespace();

		CheckStandardQueries();
		CheckAggregationQueries();
		CheckSqlQueries();
		CheckDslQueries();
		CheckCompositeIndexesQueries();
		CheckComparatorsQueries();
		CheckArithmeticQueries();
		CheckDistinctQueries();
		CheckGeomQueries();
		CheckMergeQueriesWithLimit();
		CheckMergeQueriesWithAggregation();

		int itemsCount = 0;
		auto& items = insertedItems_[default_namespace];
		for (auto it = items.begin(); it != items.end();) {
			rt.Delete(default_namespace, it->second);
			it = items.erase(it);
			if (++itemsCount == 4000) {
				break;
			}
		}

		FillDefaultNamespace(0, 500, 0);
		FillDefaultNamespace(0, 1000, 5);

		itemsCount = 0;
		for (auto it = items.begin(); it != items.end();) {
			rt.Delete(default_namespace, it->second);
			it = items.erase(it);
			if (++itemsCount == 5000) {
				break;
			}
		}

		for (size_t i = 0; i < 5000; ++i) {
			auto itToRemove = items.begin();
			if (itToRemove != items.end()) {
				rt.Delete(default_namespace, itToRemove->second);
				items.erase(itToRemove);
			}
			FillDefaultNamespace(rand() % 100, 1, 0);

			if (!items.empty()) {
				itToRemove = items.begin();
				std::advance(itToRemove, rand() % std::min(100, int(items.size())));
				if (itToRemove != items.end()) {
					rt.Delete(default_namespace, itToRemove->second);
					items.erase(itToRemove);
				}
			}
		}

		for (auto it = items.begin(); it != items.end();) {
			rt.Delete(default_namespace, it->second);
			it = items.erase(it);
		}

		FillDefaultNamespace(3000, 1000, 20);
		FillDefaultNamespace(1000, 500, 00);
		FillCompositeIndexesNamespace(1000, 1000);
		FillComparatorsNamespace();
		FillGeomNamespace();

		CheckStandardQueries();
		CheckAggregationQueries();
		CheckSqlQueries();
		CheckDslQueries();
		CheckCompositeIndexesQueries();
		CheckComparatorsQueries();
		CheckArithmeticQueries();
		CheckDistinctQueries();
		CheckGeomQueries();
		CheckMergeQueriesWithLimit();
		CheckConditionsMergingQueries();
	} catch (const reindexer::Error& e) {
		ASSERT_TRUE(false) << e.what() << std::endl;
	} catch (const std::exception& e) {
		ASSERT_TRUE(false) << e.what() << std::endl;
	} catch (...) {
		ASSERT_TRUE(false);
	}
}

TEST_F(QueriesApi, SelectionResultsJsonTest) {
	// Check, that selected JSON corresponds to CJSON for each individual field
	FillDefaultNamespace(0, 100, 1);
	QueryResults qr = rt.Select(Query(default_namespace));
	VariantArray jsonArr, cjsonArr;
	reindexer::fast_hash_set<std::string_view> found;
	std::vector<std::string_view> testFields{kFieldNameId,			kFieldNameYear,		 kFieldNameYearSparse, kFieldNameGenre,
											 kFieldNameName,		kFieldNameCountries, kFieldNameAge,		   kFieldNameDescription,
											 kFieldNamePackages,	kFieldNameRate,		 kFieldNamePriceId,	   kFieldNameLocation,
											 kFieldNameStartTime,	kFieldNameEndTime,	 kFieldNameActor,	   kFieldNameNumeric,
											 kFieldNameBtreeIdsets, kFieldNameUuid,		 kFieldNameUuidArr};
	for (auto it : qr) {
		auto item = it.GetItem();
		gason::JsonParser parser;
		auto json = parser.Parse(item.GetJSON());
		for (auto field : testFields) {
			SCOPED_TRACE(field);
			auto node = json[field];
			jsonArr.Clear();
			if (!node.isEmpty()) {
				if (node.isArray()) {
					for (auto& it : node) {
						jsonArr.emplace_back(reindexer::jsonValue2Variant(it.value, reindexer::KeyValueType::Undefined{}, field, nullptr,
																		  reindexer::ConvertToString_False, reindexer::ConvertNull_False));
					}
					std::ignore = jsonArr.MarkArray();
				} else {
					jsonArr.emplace_back(reindexer::jsonValue2Variant(node.value, reindexer::KeyValueType::Undefined{}, field, nullptr,
																	  reindexer::ConvertToString_False, reindexer::ConvertNull_False));
				}
			}
			auto cjsonArr = VariantArray(item[field]);
			for (auto& v : cjsonArr) {
				if (v.Type().Is<reindexer::KeyValueType::Uuid>()) {
					std::ignore = v.convert(reindexer::KeyValueType::String{});
				}
			}
			EXPECT_EQ(jsonArr, cjsonArr) << "jsonArr: " << jsonArr.Dump() << "\ncjsonArr: " << cjsonArr.Dump();
			if (!jsonArr.empty()) {
				found.emplace(field);
			}
		}
	}

	// Check if all fields were found with non-empty values
	std::vector<std::string_view> foundFields(found.begin(), found.end());
	std::ranges::sort(foundFields);
	std::ranges::sort(testFields);
	ASSERT_EQ(foundFields, testFields);
}

TEST_F(QueriesApi, QueriesConditions) {
	FillConditionsNs();
	CheckConditions();
}

TEST_F(QueriesApi, UuidQueries) {
	FillUUIDNs();
	// hack to obtain not index not string uuid fields
	/*rt.DropIndex(uuidNs, {kFieldNameUuidNotIndex2});  // TODO uncomment this #1470
	rt.DropIndex(uuidNs, {kFieldNameUuidNotIndex3});*/
	CheckUUIDQueries();
}

TEST_F(QueriesApi, IndexCacheInvalidationTest) {
	std::vector<std::pair<int, int>> data{{0, 10}, {1, 9}, {2, 8}, {3, 7}, {4, 6},	{5, 5},
										  {6, 4},  {7, 3}, {8, 2}, {9, 1}, {10, 0}, {11, -1}};
	for (auto values : data) {
		UpsertBtreeIdxOptNsItem(values);
	}
	auto q = Query(btreeIdxOptNs).Where(kFieldNameId, CondSet, {3, 5, 7}).Where(kFieldNameStartTime, CondGt, 2).Debug(LogTrace);
	std::this_thread::sleep_for(std::chrono::seconds(1));
	for (size_t i = 0; i < 10; ++i) {
		ExecuteAndVerify(q);
	}

	UpsertBtreeIdxOptNsItem({5, 0});
	std::this_thread::sleep_for(std::chrono::seconds(5));
	for (size_t i = 0; i < 10; ++i) {
		ExecuteAndVerify(q);
	}
}

TEST_F(QueriesApi, SelectRaceWithIdxCommit) {
	FillDefaultNamespace(0, 1000, 1);
	Query q{Query(default_namespace)
				.Where(kFieldNameYear, CondGt, {2025})
				.Where(kFieldNameYear, CondLt, {2045})
				.Where(kFieldNameGenre, CondGt, {25})
				.Where(kFieldNameGenre, CondLt, {45})};
	for (unsigned i = 0; i < 50; ++i) {
		ExecuteAndVerify(q);
	}
}

TEST_F(QueriesApi, TransactionStress) {
	std::vector<std::thread> pool;
	FillDefaultNamespace(0, 350, 20);
	FillDefaultNamespace(3500, 350, 0);
	std::atomic_uint current_size;
	current_size = 350;
	uint32_t stepSize = 1000;

	constexpr size_t kThreads = 4;
	pool.reserve(kThreads);
	for (size_t i = 0; i < kThreads; i++) {
		pool.emplace_back([this, i, &current_size, stepSize]() {
			size_t start_pos = i * stepSize;
			if (i % 2 == 0) {
				uint32_t steps = 10;
				for (uint32_t j = 0; j < steps; ++j) {
					current_size += stepSize / steps;
					AddToDefaultNamespace(start_pos, start_pos + stepSize / steps, 20);
					start_pos = start_pos + stepSize / steps;
				}
			} else if (i % 2 == 1) {
				uint32_t oldsize = current_size.load();
				current_size += oldsize;
				FillDefaultNamespaceTransaction(current_size, start_pos + oldsize, 10);
			}
		});
	}

	for (auto& tr : pool) {
		tr.join();
	}
}

TEST_F(QueriesApi, SqlParseGenerate) {
	using namespace std::string_literals;
	using reindexer::expressions::ArithmeticExpression;
	enum [[nodiscard]] Direction { PARSE = 1, GEN = 2, BOTH = PARSE | GEN };
	struct {
		std::string sql;
		std::variant<Query, Error> expected;
		Direction direction = BOTH;
	} cases[]{
		{"SELECT * FROM test_namespace WHERE index = 5", Query{"test_namespace"}.Where("index", CondEq, 5)},
		{"SELECT * FROM test_namespace WHERE index LIKE 'str'", Query{"test_namespace"}.Where("index", CondLike, "str")},
		{"SELECT * FROM test_namespace WHERE index <= field", Query{"test_namespace"}.WhereBetweenFields("index", CondLe, "field")},
		{"SELECT * FROM test_namespace WHERE index+field = 5",
		 Query{"test_namespace"}.Where(ArithmeticExpression("index+field"), CondEq, {5})},
		{"SELECT * FROM ns WHERE a+b > 5", Query{"ns"}.Where(ArithmeticExpression("a+b"), CondGt, {5})},
		{"SELECT * FROM ns WHERE a > b*2", Query{"ns"}.Where("a", CondGt, ArithmeticExpression("b*2"))},
		{"SELECT * FROM ns WHERE a+1 = b-1", Query{"ns"}.Where(ArithmeticExpression("a+1"), CondEq, ArithmeticExpression("b-1"))},
		{"SELECT * FROM ns WHERE a*2 < b", Query{"ns"}.Where(ArithmeticExpression("a*2"), CondLt, "b"s)},
		{"SELECT * FROM ns WHERE 5 < a+b", Query{"ns"}.Where(ArithmeticExpression("a+b"), CondGt, {5}), PARSE},
		{"SELECT * FROM ns WHERE 2*3 >= a", Query{"ns"}.Where(ArithmeticExpression("2*3"), CondGe, "a"s), PARSE},
		{"SELECT * FROM ns WHERE -a > 0", Query{"ns"}.Where(ArithmeticExpression("-a"), CondGt, VariantArray{Variant{0}})},
		{"SELECT * FROM ns WHERE -(a+b) > 0", Query{"ns"}.Where(ArithmeticExpression("-(a+b)"), CondGt, VariantArray{Variant{0}})},
		{"SELECT * FROM ns WHERE (a+b)*2 > 5", Query{"ns"}.Where(ArithmeticExpression("(a+b)*2"), CondGt, {5})},
		{"SELECT * FROM ns WHERE a = (b+1)*2", Query{"ns"}.Where("a", CondEq, ArithmeticExpression("(b+1)*2"))},
		{"SELECT * FROM ns WHERE a + b   <=  c / 2 AND x = 1",
		 Query{"ns"}.Where(ArithmeticExpression("a + b"), CondLe, ArithmeticExpression("c / 2")).Where("x", CondEq, 1), PARSE},
		{"SELECT * FROM ns WHERE a+b IN (1, 2, 3)", Query{"ns"}.Where(ArithmeticExpression("a+b"), CondSet, VariantArray::Create(1, 2, 3))},
		{"SELECT * FROM ns WHERE a+b RANGE (1, 5)", Query{"ns"}.Where(ArithmeticExpression("a+b"), CondRange, VariantArray::Create(1, 5))},
		{"SELECT * FROM ns WHERE a-b <> 3", Query{"ns"}.Not().Where(ArithmeticExpression("a-b"), CondEq, {3}), PARSE},
		{"SELECT * FROM ns WHERE ((a+b) > 1 OR c = 2)",
		 Query{"ns"}.OpenBracket().Where(ArithmeticExpression("(a+b)"), CondGt, {1}).Or().Where("c", CondEq, 2).CloseBracket(), PARSE},
		{"SELECT * FROM ns WHERE (a+b > 1 OR c = 2)",
		 Query{"ns"}.OpenBracket().Where(ArithmeticExpression("a+b"), CondGt, {1}).Or().Where("c", CondEq, 2).CloseBracket()},
		{"SELECT * FROM ns WHERE (((a+b) > 1) AND ((c = 2)))",
		 Query{"ns"}
			 .OpenBracket()
			 .OpenBracket()
			 .Where(ArithmeticExpression("(a+b)"), CondGt, {1})
			 .CloseBracket()
			 .OpenBracket()
			 .OpenBracket()
			 .Where("c", CondEq, 2)
			 .CloseBracket()
			 .CloseBracket()
			 .CloseBracket(),
		 PARSE},
		{"SELECT * FROM ns WHERE ((c = 2) OR ((a+b)) > 1 AND ((d+1)*2 < 5)) AND ((e = 3))",
		 Query{"ns"}
			 .OpenBracket()
			 .OpenBracket()
			 .Where("c", CondEq, 2)
			 .CloseBracket()
			 .Or()
			 .Where(ArithmeticExpression("((a+b))"), CondGt, {1})
			 .OpenBracket()
			 .Where(ArithmeticExpression("(d+1)*2"), CondLt, {5})
			 .CloseBracket()
			 .CloseBracket()
			 .OpenBracket()
			 .OpenBracket()
			 .Where("e", CondEq, 3)
			 .CloseBracket()
			 .CloseBracket(),
		 PARSE},
		{"SELECT * FROM ns WHERE ((NOT (a+b) > 1) AND (NOT (c = 2)))",
		 Query{"ns"}
			 .OpenBracket()
			 .OpenBracket()
			 .Not()
			 .Where(ArithmeticExpression("(a+b)"), CondGt, {1})
			 .CloseBracket()
			 .OpenBracket()
			 .Not()
			 .OpenBracket()
			 .Where("c", CondEq, 2)
			 .CloseBracket()
			 .CloseBracket()
			 .CloseBracket(),
		 PARSE},
		{"SELECT * FROM ns WHERE NOT (a+b) = 3", Query{"ns"}.Not().Where(ArithmeticExpression("(a+b)"), CondEq, {3}), PARSE},
		{"SELECT * FROM ns WHERE NOT a+b = 3", Query{"ns"}.Not().Where(ArithmeticExpression("a+b"), CondEq, {3})},
		{"SELECT * FROM ns WHERE x = 1 AND NOT (a+b) = 3 OR y = 2",
		 Query{"ns"}.Where("x", CondEq, 1).Not().Where(ArithmeticExpression("(a+b)"), CondEq, {3}).Or().Where("y", CondEq, 2), PARSE},
		{"SELECT * FROM ns WHERE (a) = 5", Query{"ns"}.Where("a", CondEq, 5), PARSE},
		{"SELECT * FROM ns WHERE (a) IS NULL", Query{"ns"}.Where("a", CondEmpty, VariantArray{}), PARSE},
		{"SELECT * FROM ns WHERE now()-ts > 60", Query{"ns"}.Where(ArithmeticExpression("now() - ts"), CondGt, {60})},
		{"SELECT * FROM ns WHERE now() > 60", Query{"ns"}.Where(ArithmeticExpression("now()"), CondGt, {60})},
		{"SELECT * FROM ns WHERE now(msec) > 60", Query{"ns"}.Where(ArithmeticExpression("now(msec)"), CondGt, {60})},
		{"SELECT * FROM ns WHERE 60 < now()", Query{"ns"}.Where(ArithmeticExpression("now()"), CondGt, {60}), PARSE},
		{"SELECT * FROM ns WHERE now() > id", Query{"ns"}.Where(ArithmeticExpression("now()"), CondGt, "id"s)},
		{"SELECT * FROM ns WHERE (now()) --аов\n > id", Query{"ns"}.Where(ArithmeticExpression("(now())"), CondGt, "id"s), PARSE},
		{"SELECT * FROM ns WHERE id -- field\n = 1", Query{"ns"}.Where("id", CondEq, 1), PARSE},
		{"SELECT * FROM ns WHERE a+b -- tail\n > 1", Query{"ns"}.Where(ArithmeticExpression("a+b"), CondGt, {1}), PARSE},
		{"SELECT * FROM ns WHERE ts < now(msec) - 1000", Query{"ns"}.Where("ts", CondLt, ArithmeticExpression("now(msec)-1000")), PARSE},
		{"SELECT * FROM ns WHERE flat_array_len(arr)+1 = 3", Query{"ns"}.Where(ArithmeticExpression("flat_array_len(arr)+1"), CondEq, {3})},
		{"SELECT * FROM ns WHERE flat_array_len(arr) > a+1",
		 Query{"ns"}.Where(ArithmeticExpression("flat_array_len(arr)"), CondGt, ArithmeticExpression("a+1"))},
		{"SELECT * FROM ns WHERE x > 2*3", Query{"ns"}.Where("x", CondGt, ArithmeticExpression("2*3")), PARSE},
		{"SELECT * FROM ns WHERE x = (10-4)/4", Query{"ns"}.Where("x", CondEq, ArithmeticExpression("(10-4)/4")), PARSE},
		{"SELECT * FROM ns WHERE x = -5", Query{"ns"}.Where("x", CondEq, -5)},
		{"SELECT * FROM ns WHERE x = (-5)", Query{"ns"}.Where("x", CondEq, -5), PARSE},
		{"SELECT * FROM ns WHERE x = -(5)", Query{"ns"}.Where("x", CondEq, -5), PARSE},
		{"SELECT * FROM ns WHERE x = -(1.5)", Query{"ns"}.Where("x", CondEq, -1.5), PARSE},
		{"SELECT * FROM ns WHERE x = -(-5)", Query{"ns"}.Where("x", CondEq, ArithmeticExpression("-(-5)")), PARSE},
		{"SELECT * FROM ns WHERE x IN (-(5), +2)", Query{"ns"}.Where("x", CondSet, {-5, 2}), PARSE},
		{"SELECT * FROM ns WHERE id = +1", Query{"ns"}.Where("id", CondEq, 1), PARSE},
		{"SELECT * FROM ns WHERE id = +1.5", Query{"ns"}.Where("id", CondEq, 1.5), PARSE},
		{"SELECT * FROM ns WHERE id = +1e2", Query{"ns"}.Where("id", CondEq, 100.0), PARSE},
		{"SELECT * FROM ns WHERE id = +.5", Query{"ns"}.Where("id", CondEq, 0.5), PARSE},
		{"SELECT * FROM ns WHERE id = -.5", Query{"ns"}.Where("id", CondEq, -0.5), PARSE},
		{"SELECT * FROM ns WHERE id = +9223372036854775807", Query{"ns"}.Where("id", CondEq, std::numeric_limits<int64_t>::max()), PARSE},
		{"SELECT * FROM ns WHERE id IN (+1, +.5)", Query{"ns"}.Where("id", CondSet, VariantArray::Create(1, 0.5)), PARSE},
		{"SELECT * FROM ns WHERE +1 = id", Query{"ns"}.Where("id", CondEq, 1), PARSE},
		{"SELECT * FROM ns WHERE id = 1 + +1", Query{"ns"}.Where("id", CondEq, ArithmeticExpression("1 + +1")), PARSE},
		{"SELECT * FROM ns WHERE +a > 0", Query{"ns"}.Where("a", CondGt, 0), PARSE},
		{"SELECT * FROM ns WHERE id = +(a+1)", Query{"ns"}.Where("id", CondEq, ArithmeticExpression("+(a+1)")), PARSE},
		{"SELECT * FROM ns WHERE id = 1 -- note\n + 1", Query{"ns"}.Where("id", CondEq, ArithmeticExpression("1 + 1")), PARSE},
		{"SELECT * FROM ns WHERE a -- note\n + b > 1", Query{"ns"}.Where(ArithmeticExpression("a + b"), CondGt, {1}), PARSE},
		{"SELECT * FROM ns WHERE id = (a -- note\n + 1) * 2", Query{"ns"}.Where("id", CondEq, ArithmeticExpression("(a + 1) * 2")), PARSE},
		{"SELECT * FROM ns WHERE empty = 1", Query{"ns"}.Where("empty", CondEq, 1)},
		{"SELECT * FROM ns WHERE empty IS NULL", Query{"ns"}.Where("empty", CondEmpty, VariantArray{}), PARSE},
		{"SELECT * FROM ns WHERE x = empty", Query{"ns"}.WhereBetweenFields("x", CondEq, "empty")},
		{"SELECT * FROM ns WHERE x < EMPTY", Query{"ns"}.WhereBetweenFields("x", CondLt, "EMPTY")},
		{"SELECT * FROM ns WHERE x LIKE empty", Query{"ns"}.WhereBetweenFields("x", CondLike, "empty")},
		{"SELECT * FROM ns WHERE x IN (empty)", Query{"ns"}.WhereBetweenFields("x", CondSet, "empty"), PARSE},
		{"SELECT * FROM ns WHERE x = empty+1", Query{"ns"}.Where("x", CondEq, ArithmeticExpression("empty + 1"))},
		{"SELECT * FROM ns WHERE 1 = empty", Query{"ns"}.Where("empty", CondEq, 1), PARSE},
		{"SELECT * FROM ns WHERE x IS EMPTY", Query{"ns"}.Where("x", CondEmpty, VariantArray{}), PARSE},
		{"SELECT * FROM ns WHERE x IS NOT EMPTY", Query{"ns"}.Where("x", CondAny, VariantArray{}), PARSE},
		{"SELECT * FROM ns WHERE (SELECT id FROM ns2) = empty", Query{"ns"}.Where("empty", CondEq, Query{"ns2"}.Select("id")), PARSE},
		{"SELECT * FROM ns WHERE (SELECT id FROM ns2) = not", Query{"ns"}.Where("not", CondEq, Query{"ns2"}.Select("id")), PARSE},
		{"SELECT * FROM ns WHERE (SELECT id FROM ns2) = not NULL",
		 Error{errParseSQL, "Expected parameter, but found 'not' in query, line: 1 column: 46 49"}},
		{"SELECT * FROM ns WHERE x = not", Query{"ns"}.WhereBetweenFields("x", CondEq, "not"), PARSE},
		{"SELECT * FROM ns WHERE x IN not", Query{"ns"}.WhereBetweenFields("x", CondSet, "not"), PARSE},
		{"SELECT * FROM ns WHERE x+1 = not", Query{"ns"}.Where(ArithmeticExpression("x+1"), CondEq, "not"), PARSE},
		{"SELECT * FROM ns WHERE x = not AND y = 1", Query{"ns"}.WhereBetweenFields("x", CondEq, "not").Where("y", CondEq, 1), PARSE},
		{"SELECT * FROM ns WHERE x = not EMPTY", Error{errParseSQL, "Expected parameter, but found 'not' in query, line: 1 column: 27 30"}},
		{"SELECT * FROM ns WHERE and = or", Query{"ns"}.WhereBetweenFields("and", CondEq, "or"), PARSE},
		{"SELECT * FROM ns WHERE or = and", Query{"ns"}.WhereBetweenFields("or", CondEq, "and"), PARSE},
		{"SELECT * FROM ns WHERE x = y", Query{"ns"}.WhereBetweenFields("x", CondEq, "y")},
		{"SELECT * FROM ns WHERE \"id+date\" = (1,2)", Query{"ns"}.Where("id+date", CondEq, {1, 2}), PARSE},
		{"SELECT * FROM ns WHERE id+date = 5", Query{"ns"}.Where(ArithmeticExpression("id+date"), CondEq, {5})},
		{"SELECT * FROM ns ORDER BY 'id+date'", Query{"ns"}.Sort("id+date", SortOrder::Asc)},
		{"SELECT * FROM ns WHERE a+b > 5 ORDER BY 'id+date' LIMIT 10",
		 Query{"ns"}.Where(ArithmeticExpression("a+b"), CondGt, {5}).Sort("id+date", SortOrder::Asc).Limit(10), PARSE},
		{"SELECT * FROM ns WHERE id IN (SELECT id FROM ns2 WHERE a+b > 5)",
		 Query{"ns"}.Where("id", CondSet, Query{"ns2"}.Select("id").Where(ArithmeticExpression("a+b"), CondGt, {5}))},
		{"SELECT * FROM ns WHERE a+b LIKE 'x'",
		 Error{errParseSQL, "Condition LIKE is not supported by arithmetic expressions in WHERE, line: 1 column: 27 31"}},
		{"SELECT * FROM ns WHERE a+b IS NULL",
		 Error{errParseSQL, "Condition IS NULL/IS NOT NULL is not supported by arithmetic expressions in WHERE, line: 1 column: 27 29"}},
		{"SELECT * FROM ns WHERE a+b = (SELECT id FROM ns2)",
		 Query{"ns"}.Where(ArithmeticExpression("a+b"), CondEq, Query{"ns2"}.Select("id"))},
		{"SELECT * FROM ns WHERE (SELECT id FROM ns2) = id+1",
		 Query{"ns"}.Where(Query{"ns2"}.Select("id"), CondEq, ArithmeticExpression("id+1"))},
		{"SELECT * FROM ns WHERE id+1 > (SELECT id FROM ns2 WHERE a > 1)",
		 Query{"ns"}.Where(ArithmeticExpression("id+1"), CondGt, Query{"ns2"}.Select("id").Where("a", CondGt, 1))},
		{"SELECT * FROM ns WHERE (SELECT id FROM name) < age*2",
		 Query{"ns"}.Where(Query{"name"}.Select("id"), CondLt, ArithmeticExpression("age*2"))},
		{"SELECT * FROM ns WHERE 2*3 > (SELECT id FROM ns2)",
		 Query{"ns"}.Where(ArithmeticExpression("2*3"), CondGt, Query{"ns2"}.Select("id"))},
		{"SELECT * FROM ns WHERE (SELECT id FROM ns2) < 2*3",
		 Query{"ns"}.Where(Query{"ns2"}.Select("id"), CondLt, ArithmeticExpression("2*3"))},
		{"SELECT * FROM ns WHERE 5 >= (SELECT id FROM ns2)", Query{"ns"}.Where(Query{"ns2"}.Select("id"), CondLe, 5), PARSE},
		{"SELECT * FROM ns WHERE -5 < (SELECT id FROM ns2)", Query{"ns"}.Where(Query{"ns2"}.Select("id"), CondGt, -5), PARSE},
		{"SELECT * FROM ns WHERE (SELECT id FROM ns2) ALLSET 2*3",
		 Query{"ns"}.Where(Query{"ns2"}.Select("id"), CondAllSet, ArithmeticExpression("2*3"))},
		{"SELECT * FROM ns WHERE (SELECT id FROM ns2) RANGE 2*3",
		 Error{errParseSQL,
			   "Condition RANGE with a subquery on the left side requires two values or a field on the right side, line: 1 column: 44 49"}},
		{"SELECT * FROM ns WHERE 2*3 ALLSET (SELECT id FROM ns2)",
		 Query{"ns"}.Where(ArithmeticExpression("2*3"), CondAllSet, Query{"ns2"}.Select("id"))},
		{"SELECT * FROM ns WHERE 5 ALLSET (SELECT id FROM ns2)",
		 Query{"ns"}.Where(ArithmeticExpression("5"), CondAllSet, Query{"ns2"}.Select("id"))},
		{"SELECT * FROM ns WHERE -5 RANGE (SELECT id FROM ns2)",
		 Query{"ns"}.Where(ArithmeticExpression("-5"), CondRange, Query{"ns2"}.Select("id"))},
		{"SELECT * FROM ns WHERE (1, 7) ALLSET (SELECT id FROM ns2)",
		 Query{"ns"}.Where(VariantArray::Create(1, 7), CondAllSet, Query{"ns2"}.Select("id"))},
		{"SELECT * FROM ns WHERE (1, 7) RANGE (SELECT id FROM ns2)",
		 Query{"ns"}.Where(VariantArray::Create(1, 7), CondRange, Query{"ns2"}.Select("id"))},
		{"SELECT * FROM ns WHERE (1, 7) = (SELECT id FROM ns2)", Query{"ns"}.Where(Query{"ns2"}.Select("id"), CondEq, {1, 7}), PARSE},
		{"SELECT * FROM ns WHERE (1, 7) > (SELECT id FROM ns2)",
		 Error{errParseSQL, "Condition CondGt must have exact 1 argument, but 2 arguments were provided, line: 1 column: 23 31"}},
		{"SELECT * FROM ns WHERE now()-60 RANGE (SELECT id FROM ns2)",
		 Query{"ns"}.Where(ArithmeticExpression("now()-60"), CondRange, Query{"ns2"}.Select("id"))},
		{"SELECT * FROM ns WHERE 'abc' ALLSET (SELECT id FROM ns2)",
		 Query{"ns"}.Where(VariantArray{Variant{"abc"}}, CondAllSet, Query{"ns2"}.Select("id"))},
		{"SELECT * FROM ns WHERE {1} ALLSET (SELECT id FROM ns2)",
		 Query{"ns"}.Where(VariantArray{Variant{VariantArray{Variant{1}}}}, CondAllSet, Query{"ns2"}.Select("id"))},
		{"SELECT * FROM ns WHERE ({1}) ALLSET (SELECT id FROM ns2)",
		 Query{"ns"}.Where(VariantArray{Variant{VariantArray{Variant{1}}}}, CondAllSet, Query{"ns2"}.Select("id")), PARSE},
		{"SELECT * FROM ns WHERE {1, 'a'} = \"id+name\"",
		 Query{"ns"}.Where("id+name", CondEq, VariantArray{Variant{VariantArray{Variant{1}, Variant{"a"}}}}), PARSE},
		{"SELECT * FROM ns WHERE (SELECT id FROM ns2) = (now())",
		 Query{"ns"}.Where(Query{"ns2"}.Select("id"), CondEq, reindexer::functions::Now()), PARSE},
		{"SELECT * FROM ns WHERE flat_array_len(arr) = (SELECT id FROM ns2)",
		 Query{"ns"}.Where(reindexer::functions::FlatArrayLen("arr"), CondEq, Query{"ns2"}.Select("id"))},
		{"SELECT * FROM ns WHERE (SELECT id FROM ns2) = now(sec)",
		 Query{"ns"}.Where(Query{"ns2"}.Select("id"), CondEq, reindexer::functions::Now())},
		{"SELECT * FROM ns WHERE (SELECT id FROM ns2) < now('msec')",
		 Query{"ns"}.Where(Query{"ns2"}.Select("id"), CondLt, reindexer::functions::Now("msec")), PARSE},
		{"SELECT * FROM ns WHERE (SELECT id FROM ns2) < now('msec')-60",
		 Query{"ns"}.Where(Query{"ns2"}.Select("id"), CondLt, ArithmeticExpression("now('msec')-60"))},
		{"SELECT * FROM ns WHERE (SELECT id FROM ns2) < now(\"msec\")",
		 Error{errParseSQL, "Unexpected argument type in expression function (expression: 'now(\"msec\")'), line: 1 column: 46 57"}},
		{"SELECT * FROM ns WHERE (SELECT id FROM ns2) < now(\"msec\")-60",
		 Error{errParseSQL, "Unexpected argument type in expression function (expression: 'now(\"msec\")-60'), line: 1 column: 46 60"}},
		{"SELECT * FROM ns WHERE now(\"msec\") > (SELECT id FROM ns2)",
		 Error{errParseSQL, "Unexpected argument type in expression function (expression: 'now(\"msec\")'), line: 1 column: 23 34"}},
		{"SELECT * FROM ns WHERE id < now(\"msec\")",
		 Error{errParseSQL, "Unexpected argument type in expression function (expression: 'now(\"msec\")'), line: 1 column: 28 39"}},
		{"SELECT * FROM ns WHERE now() > (SELECT id FROM ns2)",
		 Query{"ns"}.Where(Query{"ns2"}.Select("id"), CondLt, reindexer::functions::Now()), PARSE},
		{"SELECT * FROM ns WHERE now()-0 > (SELECT id FROM ns2)",
		 Query{"ns"}.Where(ArithmeticExpression("now()-0"), CondGt, Query{"ns2"}.Select("id"))},
		{"SELECT * FROM ns WHERE (SELECT id FROM ns2) = flat_array_len(arr)",
		 Query{"ns"}.Where(Query{"ns2"}.Select("id"), CondEq,
						   reindexer::functions::FunctionVariant{reindexer::functions::FlatArrayLen("arr")})},
		{"SELECT * FROM ns WHERE (\"select\"*name) > field/2",
		 Query{"ns"}.Where(ArithmeticExpression("(\"select\"*name)"), CondGt, ArithmeticExpression("field/2")), PARSE},
		{"SELECT * FROM ns WHERE id+(SELECT id FROM ns2) > 1",
		 Error{errParseSQL, "Subqueries are not supported by arithmetic expressions in WHERE, line: 1 column: 26 27"}},
		{"SELECT * FROM ns WHERE \"select\" = 'abc'", Query{"ns"}.Where("select", CondEq, "abc"), PARSE},
		{"SELECT * FROM ns WHERE \"now\" = 'abc'", Query{"ns"}.Where("now", CondEq, "abc"), PARSE},
		{"SELECT * FROM ns WHERE \"select\" > id+1", Query{"ns"}.Where("select", CondGt, ArithmeticExpression("id+1")), PARSE},
		{"SELECT * FROM ns WHERE select = 'abc'", Query{"ns"}.Where("select", CondEq, "abc"), PARSE},
		{R"(SELECT * FROM ns WHERE "select" = 'abc')", Query{"ns"}.Where("select", CondEq, "abc")},
		{"SELECT * FROM ns WHERE now = 'abc'", Query{"ns"}.Where("now", CondEq, "abc")},
		{"SELECT * FROM ns WHERE serial+1 > now*2",
		 Query{"ns"}.Where(ArithmeticExpression("serial+1"), CondGt, ArithmeticExpression("now*2"))},
		{"SELECT * FROM ns WHERE Select = 1", Query{"ns"}.Where("Select", CondEq, 1), PARSE},
		{"SELECT * FROM ns WHERE x = select", Query{"ns"}.WhereBetweenFields("x", CondEq, "select"), PARSE},
		{R"(SELECT * FROM ns WHERE x = "Select")", Query{"ns"}.WhereBetweenFields("x", CondEq, "Select")},
		{R"(SELECT * FROM ns WHERE id = ("select"))", Query{"ns"}.WhereBetweenFields("id", CondEq, "select"), PARSE},
		{R"(SELECT * FROM ns WHERE id IN ("select"))", Query{"ns"}.WhereBetweenFields("id", CondSet, "select"), PARSE},
		{"SELECT * FROM ns WHERE name IN ('select', 'from')", Query{"ns"}.Where("name", CondSet, {"select", "from"}), PARSE},
		{"SELECT * FROM ns WHERE id IN ('select')", Query{"ns"}.Where("id", CondSet, VariantArray{Variant{"select"}}), PARSE},
		{R"(SELECT * FROM ns WHERE (1, 2) = ("select"))", Query{"ns"}.Where("select", CondEq, VariantArray::Create(1, 2)), PARSE},
		{R"(SELECT * FROM ns WHERE (1, 2) IN ("select"))", Query{"ns"}.Where("select", CondSet, VariantArray::Create(1, 2)), PARSE},
		{"SELECT * FROM ns WHERE (1, 2) IN ('select')",
		 Query::FromJSON(
			 R"j({"namespace":"ns","filters":[{"cond":"SET","left_expression":{"type":"values","value":[1,2]},"right_expression":{"type":"values","value":"select"}}]})j")},
		{"SELECT * FROM ns WHERE (SELECT id FROM ns2) = select+1",
		 Error{errParseSQL, "Keyword 'select' must be double-quoted when used as a field name, line: 1 column: 46 52"}},
		{"SELECT * FROM ns WHERE (select*name) > 1",
		 Error{errParseSQL, "Expected 'FROM', but found 'name' in query, line: 1 column: 31 35"}},
		{"SELECT * FROM ns WHERE order+1 > (SELECT id FROM ns2)",
		 Query{"ns"}.Where(ArithmeticExpression("order+1"), CondGt, Query{"ns2"}.Select("id"))},
		{"SELECT * FROM ns WHERE (SELECT id FROM ns2) = left+1",
		 Query{"ns"}.Where(Query{"ns2"}.Select("id"), CondEq, ArithmeticExpression("left+1"))},
		{"SELECT * FROM ns WHERE select+1 > 5",
		 Error{errParseSQL, "Keyword 'select' must be double-quoted when used as a field name, line: 1 column: 23 29"}},
		{"SELECT * FROM ns WHERE id+select > 1",
		 Error{errParseSQL, "Keyword 'select' must be double-quoted when used as a field name, line: 1 column: 26 32"}},
		{"SELECT * FROM ns WHERE flat_array_len(select) > 1", Query{"ns"}.Where(reindexer::functions::FlatArrayLen("select"), CondGt, 1),
		 PARSE},
		{R"(SELECT * FROM ns WHERE flat_array_len("select") > 1)",
		 Query{"ns"}.Where(reindexer::functions::FlatArrayLen("select"), CondGt, 1)},
		{"SELECT * FROM ns WHERE flat_array_len(select)+1 > 1",
		 Query{"ns"}.Where(ArithmeticExpression("flat_array_len(select)+1"), CondGt, {1}), PARSE},
		{R"(SELECT * FROM ns WHERE flat_array_len("select")+1 > 1)",
		 Query{"ns"}.Where(ArithmeticExpression("flat_array_len(select)+1"), CondGt, {1})},
		{"SELECT * FROM ns WHERE (SELECT id FROM ns2) LIKE id+1",
		 Error{errParseSQL, "Condition LIKE is not supported by arithmetic expressions in WHERE, line: 1 column: 44 53"}},
		{"SELECT * FROM ns WHERE (SELECT id FROM ns2) RANGE id+1",
		 Error{errParseSQL,
			   "Condition RANGE with a subquery on the left side requires two values or a field on the right side, line: 1 column: 44 49"}},
		{"SELECT * FROM ns WHERE (SELECT id FROM ns2) ALLSET age",
		 Query{"ns"}.Where(Query{"ns2"}.Select("id"), CondAllSet, ArithmeticExpression("age"))},
		{"SELECT * FROM ns WHERE (SELECT id FROM ns2) RANGE age",
		 Query{"ns"}.Where(Query{"ns2"}.Select("id"), CondRange, ArithmeticExpression("age"))},
		{"SELECT * FROM ns WHERE id+1 > (SELECT * FROM ns2)",
		 Error{errParseSQL,
			   "Subquery should contain exactly one of aggregation, select field filter or total request, line: 1 column: 23 29"}},
		{"SELECT * FROM ns WHERE (SELECT * FROM ns2) > id+1",
		 Error{errParseSQL,
			   "Subquery should contain exactly one of aggregation, select field filter or total request, line: 1 column: 43 49"}},
		{"SELECT * FROM ns WHERE x > not*2",
		 Error{errParseSQL, "Keyword 'not' must be double-quoted when used as a field name, line: 1 column: 27 30"}},
		{"SELECT * FROM ns WHERE id+equal_position > 1",
		 Error{errParseSQL, "Keyword 'equal_position' must be double-quoted when used as a field name, line: 1 column: 26 40"}},
		{"SELECT * FROM ns WHERE (SELECT id FROM ns2) = 1+not",
		 Error{errParseSQL, "Keyword 'not' must be double-quoted when used as a field name, line: 1 column: 48 51"}},
		{"SELECT * FROM ns WHERE \"not\"+1 > 5", Query{"ns"}.Where(ArithmeticExpression("\"not\"+1"), CondGt, {5})},
		{"SELECT * FROM ns WHERE flat_array_len(not)+1 > 1", Query{"ns"}.Where(ArithmeticExpression("flat_array_len(not)+1"), CondGt, {1}),
		 PARSE},
		{R"(SELECT * FROM ns WHERE flat_array_len("not")+1 > 1)",
		 Query{"ns"}.Where(ArithmeticExpression("flat_array_len(not)+1"), CondGt, {1})},
		{"SELECT * FROM ns WHERE (SELECT id FROM ns2) IS id+1",
		 Error{errParseSQL, "Condition IS NULL/IS NOT NULL is not supported by arithmetic expressions in WHERE, line: 1 column: 44 46"}},
		{"SELECT * FROM ns WHERE a+ > 5",
		 Error{errParseSQL, "Unexpected token in expression: 'end of expression' (expression: 'a+'), line: 1 column: 23 25"}},
		{"SELECT * FROM ns WHERE 2*3 = 6", Query{"ns"}.Where(ArithmeticExpression("2*3"), CondEq, {6}), PARSE},
		{"SELECT * FROM ns WHERE order+1 > 5", Query{"ns"}.Where(ArithmeticExpression("order+1"), CondGt, {5})},
		{"SELECT * FROM ns WHERE order = 1", Query{"ns"}.Where("order", CondEq, 1)},
		{"SELECT * FROM ns WHERE price+limit > 1", Query{"ns"}.Where(ArithmeticExpression("price+limit"), CondGt, {1})},
		{"SELECT * FROM ns WHERE items.limit+1 > 0",
		 Query{"ns"}.Where(ArithmeticExpression("items.limit+1"), CondGt, VariantArray{Variant{0}}), PARSE},
		{"SELECT * FROM ns WHERE x = offset*2 AND and+or > merge-join",
		 Query{"ns"}
			 .Where("x", CondEq, ArithmeticExpression("offset*2"))
			 .Where(ArithmeticExpression("and+or"), CondGt, ArithmeticExpression("merge-join"))},
		{"SELECT * FROM ns WHERE a+b > 5 AND c = 1 ORDER BY 'x' LIMIT 1",
		 Query{"ns"}.Where(ArithmeticExpression("a+b"), CondGt, {5}).Where("c", CondEq, 1).Sort("x", SortOrder::Asc).Limit(1)},
		{"SELECT * FROM ns WHERE id = (name)", Query{"ns"}.WhereBetweenFields("id", CondEq, "name"), PARSE},
		{"SELECT * FROM ns WHERE id IN (name)", Query{"ns"}.WhereBetweenFields("id", CondSet, "name"), PARSE},
		{"SELECT * FROM ns WHERE id IN name", Query{"ns"}.WhereBetweenFields("id", CondSet, "name")},
		{"SELECT * FROM ns WHERE id ALLSET (name)", Query{"ns"}.WhereBetweenFields("id", CondAllSet, "name"), PARSE},
		{"SELECT * FROM ns WHERE id ALLSET (\"name\")", Query{"ns"}.WhereBetweenFields("id", CondAllSet, "name"), PARSE},
		{"SELECT * FROM ns WHERE a+b = (name)", Query{"ns"}.Where(ArithmeticExpression("a+b"), CondEq, "name"s), PARSE},
		{"SELECT * FROM ns WHERE ts > (now())", Query{"ns"}.Where("ts", CondGt, reindexer::functions::Now()), PARSE},
		{"SELECT * FROM ns WHERE (now()) > 1", Query{"ns"}.Where(ArithmeticExpression("(now())"), CondGt, 1), PARSE},
		{"SELECT * FROM ns WHERE (flat_array_len(arr)) > 2", Query{"ns"}.Where(reindexer::functions::FlatArrayLen("arr"), CondGt, 2),
		 PARSE},
		{"SELECT * FROM ns WHERE id IN (1+2, 3)",
		 Error{errParseSQL, "Expected literal value, but found '1+2' in query, line: 1 column: 30 33"}},
		{"SELECT * FROM ns WHERE id IN ((1+2), 3)",
		 Error{errParseSQL, "Expected literal value, but found '(1+2)' in query, line: 1 column: 30 35"}},
		{"SELECT * FROM ns WHERE id IN ((1+2),3)",
		 Error{errParseSQL, "Expected literal value, but found '(1+2)' in query, line: 1 column: 30 35"}},
		{"SELECT * FROM ns WHERE id IN (((1+2)), (4-1))",
		 Error{errParseSQL, "Expected literal value, but found '((1+2))' in query, line: 1 column: 30 37"}},
		{"SELECT * FROM ns WHERE idx IN ({-1})", Query{"ns"}.Where("idx", CondSet, VariantArray{Variant{VariantArray{Variant{-1}}}}),
		 PARSE},
		{"SELECT * FROM ns WHERE composite_idx IN ({1+2, 3}, {4, 4})",
		 Error{errParseSQL, "Expected literal value, but found '1+2' in query, line: 1 column: 42 45"}},
		{"SELECT * FROM ns WHERE composite_idx IN ({(1+2), 3}, {4, 4})",
		 Error{errParseSQL, "Expected literal value, but found '(1+2)' in query, line: 1 column: 42 47"}},
		{"SELECT * FROM ns WHERE id RANGE ((1+1), (10/2))",
		 Error{errParseSQL, "Expected literal value, but found '(1+1)' in query, line: 1 column: 33 38"}},
		{"SELECT * FROM ns WHERE id IN ((a+1), 2)",
		 Error{errParseSQL, "Expected literal value, but found '(a+1)' in query, line: 1 column: 30 35"}},
		{"SELECT * FROM ns WHERE id = 9223372036854775808",
		 Error{errParseSQL, "Can't convert '9223372036854775808' to number, line: 1 column: 28 47"}},
		{"SELECT * FROM ns WHERE id = 99999999999999999999", Query{"ns"}.Where("id", CondEq, "99999999999999999999"), PARSE},
		{"SELECT * FROM ns WHERE id = -99999999999999999999", Query{"ns"}.Where("id", CondEq, "-99999999999999999999"), PARSE},
		{"SELECT * FROM ns WHERE id = -9223372036854775808", Query{"ns"}.Where("id", CondEq, std::numeric_limits<int64_t>::min())},
		{"SELECT * FROM ns WHERE id = (-9223372036854775808)",
		 Query{"ns"}.Where("id", CondEq, VariantArray{Variant{std::numeric_limits<int64_t>::min()}}), PARSE},
		{"SELECT * FROM ns WHERE id = ((-9223372036854775808))", Query{"ns"}.Where("id", CondEq, std::numeric_limits<int64_t>::min()),
		 PARSE},
		{"SELECT * FROM ns WHERE (-9223372036854775808) = id", Query{"ns"}.Where("id", CondEq, std::numeric_limits<int64_t>::min()), PARSE},
		{"SELECT * FROM ns WHERE id = - 9223372036854775808", Query{"ns"}.Where("id", CondEq, std::numeric_limits<int64_t>::min()), PARSE},
		{"SELECT * FROM ns WHERE id = -(9223372036854775808)", Query{"ns"}.Where("id", CondEq, std::numeric_limits<int64_t>::min()), PARSE},
		{"SELECT * FROM ns WHERE id IN ((-9223372036854775808), 0)",
		 Query{"ns"}.Where("id", CondSet, VariantArray::Create(std::numeric_limits<int64_t>::min(), int64_t{0})), PARSE},
		{"SELECT * FROM ns WHERE id > -9223372036854775808+1",
		 Query{"ns"}.Where("id", CondGt, ArithmeticExpression("-9223372036854775808+1"))},
		{"SELECT * FROM ns WHERE id = 1-9223372036854775808",
		 Error{errParseSQL, "Can't convert '9223372036854775808' to number (expression: '1-9223372036854775808'), line: 1 column: 28 49"}},
		{"SELECT * FROM ns WHERE id = -(-9223372036854775808)",
		 Error{errParseSQL, "Integer overflow in arithmetic expression, line: 1 column: 28 51"}},
		{"SELECT * FROM ns WHERE id = - 99999999999999999999",
		 Error{errParseSQL,
			   "Can't convert '99999999999999999999' to number (expression: '- 99999999999999999999'), line: 1 column: 28 50"}},
		{"SELECT * FROM ns WHERE id = 99999999999999999999+1",
		 Error{errParseSQL,
			   "Can't convert '99999999999999999999' to number (expression: '99999999999999999999+1'), line: 1 column: 28 50"}},
		{"SELECT * FROM ns WHERE id = 9999999999999999999+1",
		 Error{errParseSQL, "Can't convert '9999999999999999999' to number (expression: '9999999999999999999+1'), line: 1 column: 28 49"}},
		{"SELECT * FROM ns WHERE (99999999999999999999) = id",
		 Error{errParseSQL,
			   "Can't convert '99999999999999999999' to number (expression: '(99999999999999999999)'), line: 1 column: 23 45"}},
		{"SELECT * FROM ns WHERE now('nsec') > 1", Query{"ns"}.Where(ArithmeticExpression("now('nsec')"), CondGt, {1})},
		{"SELECT * FROM ns WHERE id > now('nsec')", Query{"ns"}.Where("id", CondGt, reindexer::functions::Now("nsec")), PARSE},
		{"SELECT * FROM ns WHERE flat_array_len(\"a+b\") > 1", Query{"ns"}.Where(reindexer::functions::FlatArrayLen("a+b"), CondGt, 1)},
		{"SELECT * FROM ns WHERE flat_array_len(arr) IS NULL",
		 Error{errParseSQL, "Condition IS NULL/IS NOT NULL is not supported by arithmetic expressions in WHERE, line: 1 column: 43 45"}},
		{"SELECT * FROM ns WHERE flat_array_len(arr) IS NOT NULL",
		 Error{errParseSQL, "Condition IS NULL/IS NOT NULL is not supported by arithmetic expressions in WHERE, line: 1 column: 43 45"}},
		{"SELECT * FROM ns WHERE flat_array_len(arr) LIKE '1'",
		 Error{errParseSQL, "Condition LIKE is not supported by arithmetic expressions in WHERE, line: 1 column: 43 47"}},
		{"SELECT * FROM ns WHERE now('nope') > 1", Error{errParseSQL, "Unknown time unit parameter 'nope', line: 1 column: 23 34"}},
		{"SELECT * FROM ns WHERE id IN (a+1, 2)",
		 Error{errParseSQL, "Expected literal value, but found 'a+1' in query, line: 1 column: 30 33"}},
		{"SELECT * FROM ns WHERE arr1 = 1 AND EQUAL_POSITION(arr1, arr2) AND arr2 = 1",
		 Error{errParseSQL, "Expected condition operator, but found 'arr2' in query"}},
		{"SELECT * FROM ns WHERE arr1 = 1 OR EQUAL_POSITION(arr1, arr2) AND arr2 = 1",
		 Error{errParseSQL, "Expected condition operator, but found 'arr2' in query"}},
		{"SELECT * FROM ns WHERE id = (true)", Query{"ns"}.Where("id", CondEq, true), PARSE},
		{"SELECT * FROM ns WHERE left+1 > 5", Query{"ns"}.Where(ArithmeticExpression("left+1"), CondGt, {5})},
		{"SELECT * FROM ns WHERE inner*2 = 1", Query{"ns"}.Where(ArithmeticExpression("inner*2"), CondEq, {1})},
		{"SELECT * FROM ns WHERE join-1 < 3", Query{"ns"}.Where(ArithmeticExpression("join-1"), CondLt, {3})},
		{"SELECT * FROM ns WHERE left = 1", Query{"ns"}.Where("left", CondEq, 1)},
		{"SELECT * FROM ns WHERE inner IN (1, 2)", Query{"ns"}.Where("inner", CondSet, {1, 2})},
		{"SELECT * FROM ns WHERE join IS NULL", Query{"ns"}.Where("join", CondEmpty, VariantArray{})},
		{"SELECT * FROM ns WHERE a = 1 OR left+1 > 2",
		 Query{"ns"}.Where("a", CondEq, 1).Or().Where(ArithmeticExpression("left+1"), CondGt, {2})},
		{"SELECT * FROM ns WHERE a = 1 OR left = 2", Query{"ns"}.Where("a", CondEq, 1).Or().Where("left", CondEq, 2)},
		{"SELECT * FROM ns WHERE a = 1 OR (left = 2 AND inner < join)", Query{"ns"}
																			.Where("a", CondEq, 1)
																			.Or()
																			.OpenBracket()
																			.Where("left", CondEq, 2)
																			.WhereBetweenFields("inner", CondLt, "join")
																			.CloseBracket()},
		{"SELECT * FROM ns WHERE left = 1 LEFT JOIN ns2 ON ns.id = ns2.id",
		 Query{"ns"}.Where("left", CondEq, 1).LeftJoin(Query{"ns2"}, "id", CondEq, "id"), PARSE},
		{"SELECT * FROM ns WHERE a = 1 left = 1", Error{errParseSQL, "Unexpected 'left' in query, line: 1 column: 29 33"}},
		{"SELECT * FROM ns WHERE a = 1 OR LEFT JOIN ns2 ON ns.id = ns2.id",
		 Error{errParseSQL, "Left join with OR operation, line: 1 column: 32 36"}},
		{"SELECT * FROM ns WHERE a = 1 OR (LEFT JOIN ns2 ON ns.id = ns2.id)",
		 Error{errParseSQL, "Left join with OR operation, line: 1 column: 33 37"}},
		{"SELECT * FROM ns WHERE id IN (name, 1)",
		 Error{errParseSQL, "Expected parameter, but found 'name' in query, line: 1 column: 30 34"}},
		{"SELECT * FROM ns WHERE id ALLSET (a+1)", Query{"ns"}.Where("id", CondAllSet, ArithmeticExpression("(a+1)")), PARSE},
		{"SELECT * FROM ns WHERE id = (-a)", Query{"ns"}.Where("id", CondEq, ArithmeticExpression("(-a)")), PARSE},
		{"SELECT * FROM ns WHERE a+b ALLSET (1, 2)",
		 Query{"ns"}.Where(ArithmeticExpression("a+b"), CondAllSet, VariantArray::Create(1, 2))},
		{"SELECT * FROM ns WHERE 1 RANGE a+b", Error{errParseSQL,
													 "Condition RANGE with a value on the left side requires two values, a subquery or a "
													 "field on the right side, line: 1 column: 25 30"}},
		{"SELECT * FROM ns WHERE 1 ALLSET a+b", Query{"ns"}.Where(VariantArray{Variant{1}}, CondAllSet, ArithmeticExpression("a+b"))},
		{"SELECT * FROM ns WHERE flat_array_len(tags) ALLSET (SELECT id FROM ns2)",
		 Query{"ns"}.Where(ArithmeticExpression("flat_array_len(tags)"), CondAllSet, Query{"ns2"}.Select("id"))},
		{"SELECT * FROM ns WHERE flat_array_len(tags) = 5", Query{"ns"}.Where(reindexer::functions::FlatArrayLen("tags"), CondEq, 5)},
		{"SELECT * FROM ns WHERE 'a' IN ('a', 'b')",
		 Query::FromJSON(
			 R"j({"namespace":"ns","filters":[{"cond":"SET","left_expression":{"type":"values","value":"a"},"right_expression":{"type":"values","value":["a","b"]}}]})j"),
		 PARSE},
		{"SELECT * FROM ns WHERE 2 ALLSET id*2", Query{"ns"}.Where(VariantArray{Variant{2}}, CondAllSet, ArithmeticExpression("id*2"))},
		{"SELECT * FROM ns WHERE (1, 7) ALLSET tags", Query{"ns"}.Where(VariantArray::Create(1, 7), CondAllSet, "tags"s)},
		{"SELECT * FROM ns WHERE (1,7) ALLSET tags", Query{"ns"}.Where(VariantArray::Create(1, 7), CondAllSet, "tags"s), PARSE},
		{"SELECT * FROM ns WHERE 2 ALLSET tags", Query{"ns"}.Where(VariantArray{Variant{2}}, CondAllSet, "tags"s)},
		{"SELECT * FROM ns WHERE ('abc') ALLSET tags", Query{"ns"}.Where(VariantArray{Variant{"abc"}}, CondAllSet, "tags"s)},
		{"SELECT * FROM ns WHERE 'abc' ALLSET tags", Query{"ns"}.Where(VariantArray{Variant{"abc"}}, CondAllSet, "tags"s), PARSE},
		{"SELECT * FROM ns WHERE (1, 2) = id", Query{"ns"}.Where("id", CondEq, VariantArray::Create(1, 2)), PARSE},
		{"SELECT * FROM ns WHERE (1, 2) > id",
		 Error{errParams, "Condition CondGt must have exact 1 argument, but 2 arguments were provided"}},
		{"SELECT * FROM ns WHERE (1, 2) LIKE id",
		 Error{errParseSQL, "Condition LIKE is not supported by arithmetic expressions in WHERE, line: 1 column: 30 34"}},
		{"SELECT * FROM ns WHERE 3 > 1",
		 Query::FromJSON(
			 R"j({"namespace":"ns","filters":[{"cond":"GT","left_expression":{"type":"values","value":[3]},"right_expression":{"type":"values","value":[1]}}]})j")},
		{"SELECT * FROM ns WHERE 5 IN (1, 5)",
		 Query::FromJSON(
			 R"j({"namespace":"ns","filters":[{"cond":"SET","left_expression":{"type":"values","value":[5]},"right_expression":{"type":"values","value":[1,5]}}]})j")},
		{"SELECT * FROM ns WHERE 5 RANGE (1, 10)",
		 Query::FromJSON(
			 R"j({"namespace":"ns","filters":[{"cond":"RANGE","left_expression":{"type":"values","value":[5]},"right_expression":{"type":"values","value":[1,10]}}]})j")},
		{"SELECT * FROM ns WHERE ('a') = ('a')",
		 Query::FromJSON(
			 R"j({"namespace":"ns","filters":[{"cond":"EQ","left_expression":{"type":"values","value":"a"},"right_expression":{"type":"values","value":"a"}}]})j")},
		{"SELECT * FROM ns WHERE 5 = ('a')",
		 Query::FromJSON(
			 R"j({"namespace":"ns","filters":[{"cond":"EQ","left_expression":{"type":"values","value":5},"right_expression":{"type":"values","value":"a"}}]})j")},
		{"SELECT * FROM ns WHERE 'a' = 'b'",
		 Query::FromJSON(
			 R"j({"namespace":"ns","filters":[{"cond":"EQ","left_expression":{"type":"values","value":"a"},"right_expression":{"type":"values","value":"b"}}]})j"),
		 PARSE},
		{"SELECT * FROM ns WHERE ('a') = 'a'",
		 Query::FromJSON(
			 R"j({"namespace":"ns","filters":[{"cond":"EQ","left_expression":{"type":"values","value":"a"},"right_expression":{"type":"values","value":"a"}}]})j"),
		 PARSE},
		{"SELECT * FROM ns WHERE 5 = 'a'",
		 Query::FromJSON(
			 R"j({"namespace":"ns","filters":[{"cond":"EQ","left_expression":{"type":"values","value":5},"right_expression":{"type":"values","value":"a"}}]})j"),
		 PARSE},
		{"SELECT * FROM ns WHERE (1, 2) = 'a'",
		 Query::FromJSON(
			 R"j({"namespace":"ns","filters":[{"cond":"EQ","left_expression":{"type":"values","value":[1,2]},"right_expression":{"type":"values","value":"a"}}]})j"),
		 PARSE},
		{"SELECT * FROM ns WHERE 5 = true",
		 Query::FromJSON(
			 R"j({"namespace":"ns","filters":[{"cond":"EQ","left_expression":{"type":"values","value":5},"right_expression":{"type":"values","value":true}}]})j"),
		 PARSE},
		{"SELECT * FROM ns WHERE 'a' = 5",
		 Query::FromJSON(
			 R"j({"namespace":"ns","filters":[{"cond":"EQ","left_expression":{"type":"values","value":"a"},"right_expression":{"type":"values","value":5}}]})j"),
		 PARSE},
		{"SELECT * FROM ns WHERE (null) = (null)",
		 Query::FromJSON(
			 R"j({"namespace":"ns","filters":[{"cond":"EQ","left_expression":{"type":"values","value":[null]},"right_expression":{"type":"values","value":[null]}}]})j")},
		{"SELECT * FROM ns WHERE null = null",
		 Query::FromJSON(
			 R"j({"namespace":"ns","filters":[{"cond":"EQ","left_expression":{"type":"values","value":[null]},"right_expression":{"type":"values","value":[null]}}]})j"),
		 PARSE},
		{"SELECT * FROM ns WHERE ({1}) = ({1})",
		 Query::FromJSON(
			 R"j({"namespace":"ns","filters":[{"cond":"EQ","left_expression":{"type":"values","value":[[1]]},"right_expression":{"type":"values","value":[[1]]}}]})j")},
		{"SELECT * FROM ns WHERE {1,2} = {1,2}",
		 Query::FromJSON(
			 R"j({"namespace":"ns","filters":[{"cond":"EQ","left_expression":{"type":"values","value":[[1,2]]},"right_expression":{"type":"values","value":[[1,2]]}}]})j"),
		 PARSE},
		{"SELECT * FROM ns WHERE {1,2} = {'1','2'}",
		 Query::FromJSON(
			 R"j({"namespace":"ns","filters":[{"cond":"EQ","left_expression":{"type":"values","value":[[1,2]]},"right_expression":{"type":"values","value":[["1","2"]]}}]})j"),
		 PARSE},
		{"SELECT * FROM ns WHERE 1.33 = '1.33'",
		 Query::FromJSON(
			 R"j({"namespace":"ns","filters":[{"cond":"EQ","left_expression":{"type":"values","value":1.33},"right_expression":{"type":"values","value":"1.33"}}]})j"),
		 PARSE},
		{"SELECT * FROM ns WHERE '1.33' = 1.33",
		 Query::FromJSON(
			 R"j({"namespace":"ns","filters":[{"cond":"EQ","left_expression":{"type":"values","value":"1.33"},"right_expression":{"type":"values","value":1.33}}]})j"),
		 PARSE},
		{"SELECT * FROM ns WHERE ({1},) = {1}",
		 Error{errParseSQL, "Expected value after ',', but found ')' in query, line: 1 column: 28 29"}},
		{"SELECT * FROM ns WHERE id IN (1, 2,)",
		 Error{errParseSQL, "Expected value after ',', but found ')' in query, line: 1 column: 35 36"}},
		{"SELECT * FROM ns WHERE 1 RANGE a", Query{"ns"}.Where(VariantArray{Variant{1}}, CondRange, "a"s)},
		{"SELECT * FROM ns WHERE (1, 2) RANGE a", Query{"ns"}.Where(VariantArray::Create(1, 2), CondRange, "a"s)},
		{"SELECT * FROM ns WHERE 2*3 ALLSET a", Query{"ns"}.Where(ArithmeticExpression("2*3"), CondAllSet, "a"s), PARSE},
		{"SELECT * FROM test_namespace WHERE \"index+field\" > 5", Query{"test_namespace"}.Where("index+field", CondGt, 5)},
		{"SELECT * FROM test_namespace WHERE \"index+field\" LIKE index2.field2",
		 Query{"test_namespace"}.WhereBetweenFields("index+field", CondLike, "index2.field2")},
		{"SELECT * FROM test_namespace WHERE index2.field2 <> \"index+field\"",
		 Query{"test_namespace"}.Not().WhereBetweenFields("index2.field2", CondEq, "index+field"), PARSE},
		{"SELECT * FROM test_namespace WHERE NOT index2.field2 = \"index+field\"",
		 Query{"test_namespace"}.Not().WhereBetweenFields("index2.field2", CondEq, "index+field")},
		{"SELECT * FROM test_namespace WHERE 'index+field' = 5",
		 Query::FromJSON(
			 R"j({"namespace":"test_namespace","filters":[{"cond":"EQ","left_expression":{"type":"values","value":"index+field"},"right_expression":{"type":"values","value":5}}]})j"),
		 PARSE},
		{"SELECT * FROM test_namespace WHERE \"index\" = 5", Query{"test_namespace"}.Where("index", CondEq, 5), PARSE},
		{"SELECT * FROM test_namespace WHERE 'index' = 5",
		 Query::FromJSON(
			 R"j({"namespace":"test_namespace","filters":[{"cond":"EQ","left_expression":{"type":"values","value":"index"},"right_expression":{"type":"values","value":5}}]})j"),
		 PARSE},
		{"SELECT * FROM test_namespace WHERE index = true", Query{"test_namespace"}.Where("index", CondEq, true), PARSE},
		{"SELECT * FROM test_namespace WHERE true = index", Query{"test_namespace"}.Where("index", CondEq, true), PARSE},
		{"SELECT * FROM test_namespace WHERE TRUE = index", Query{"test_namespace"}.Where("index", CondEq, true), PARSE},
		{"SELECT * FROM test_namespace WHERE index = false", Query{"test_namespace"}.Where("index", CondEq, false), PARSE},
		{"SELECT * FROM test_namespace WHERE false = index", Query{"test_namespace"}.Where("index", CondEq, false), PARSE},
		{"SELECT * FROM test_namespace WHERE FALSE = index", Query{"test_namespace"}.Where("index", CondEq, false), PARSE},
		{"SELECT * FROM test_namespace WHERE 5 = index", Query{"test_namespace"}.Where("index", CondEq, 5), PARSE},
		{"SELECT * FROM test_namespace WHERE 5 > index", Query{"test_namespace"}.Where("index", CondLt, 5), PARSE},
		{"SELECT * FROM test_namespace WHERE 5 < index", Query{"test_namespace"}.Where("index", CondGt, 5), PARSE},
		{"SELECT * FROM test_namespace WHERE 'asd' = index", Query{"test_namespace"}.Where("index", CondEq, "asd"), PARSE},
		{"SELECT * FROM test_namespace WHERE index = 'true'", Query{"test_namespace"}.Where("index", CondEq, "true"), PARSE},
		{"SELECT * FROM test_namespace WHERE index = 'false'", Query{"test_namespace"}.Where("index", CondEq, "false"), PARSE},
		{"SELECT * FROM test_namespace WHERE index = \"true\"", Query{"test_namespace"}.WhereBetweenFields("index", CondEq, "true"), PARSE},
		{"SELECT * FROM test_namespace WHERE \"true\" = index", Query{"test_namespace"}.WhereBetweenFields("true", CondEq, "index"), PARSE},
		{"SELECT * FROM test_namespace WHERE index = \"false\"", Query{"test_namespace"}.WhereBetweenFields("index", CondEq, "false"),
		 PARSE},
		{"SELECT * FROM test_namespace WHERE \"false\" = index", Query{"test_namespace"}.WhereBetweenFields("false", CondEq, "index"),
		 PARSE},
		{"SELECT * FROM test_namespace WHERE true = \"index\"", Query{"test_namespace"}.Where("index", CondEq, true), PARSE},
		{"SELECT * FROM test_namespace WHERE false = \"index\"", Query{"test_namespace"}.Where("index", CondEq, false), PARSE},
		{"SELECT * FROM test_namespace WHERE \"true\" = 'asd'", Query{"test_namespace"}.Where("true", CondEq, "asd"), PARSE},
		{"SELECT * FROM test_namespace WHERE 'asd' = \"true\"", Query{"test_namespace"}.Where("true", CondEq, "asd"), PARSE},
		{"SELECT * FROM test_namespace WHERE 'asd' = \"false\"", Query{"test_namespace"}.Where("false", CondEq, "asd"), PARSE},
		{"SELECT * FROM test_namespace WHERE index = 'null'", Query{"test_namespace"}.Where("index", CondEq, "null"), PARSE},
		{"SELECT * FROM test_namespace WHERE index = \"null\"", Query{"test_namespace"}.WhereBetweenFields("index", CondEq, "null"), PARSE},
		{"SELECT * FROM test_namespace WHERE \"null\" = index", Query{"test_namespace"}.WhereBetweenFields("null", CondEq, "index"), PARSE},
		{"SELECT * FROM test_namespace WHERE index = \"not\"", Query{"test_namespace"}.WhereBetweenFields("index", CondEq, "not"), PARSE},
		{"SELECT * FROM test_namespace WHERE \"not\" = index", Query{"test_namespace"}.WhereBetweenFields("not", CondEq, "index"), PARSE},
		{"SELECT * FROM test_namespace WHERE index = \"join\"", Query{"test_namespace"}.WhereBetweenFields("index", CondEq, "join"), PARSE},
		{"SELECT * FROM test_namespace WHERE \"join\" = index", Query{"test_namespace"}.WhereBetweenFields("join", CondEq, "index"), PARSE},
		{"SELECT * FROM test_namespace WHERE NULL = index", Query{"test_namespace"}.Where("index", CondEmpty, VariantArray{}), PARSE},
		{"SELECT * FROM test_namespace WHERE NULL = \"index\"", Query{"test_namespace"}.Where("index", CondEmpty, VariantArray{}), PARSE},
		{"SELECT * FROM test_namespace WHERE true = false",
		 Query::FromJSON(
			 R"j({"namespace":"test_namespace","filters":[{"cond":"EQ","left_expression":{"type":"values","value":true},"right_expression":{"type":"values","value":false}}]})j"),
		 PARSE},
		{"SELECT * FROM test_namespace WHERE NOT index ALLSET 3489578", Query{"test_namespace"}.Not().Where("index", CondAllSet, 3489578)},
		{"SELECT * FROM test_namespace WHERE NOT index ALLSET (0, 1)", Query{"test_namespace"}.Not().Where("index", CondAllSet, {0, 1})},
		{"SELECT ID, Year, Genre FROM test_namespace WHERE year > '2016' ORDER BY 'year' DESC LIMIT 10000000",
		 Query{"test_namespace"}.Select("ID", "Year", "Genre").Where("year", CondGt, "2016").Sort("year", SortOrder::Desc).Limit(10000000)},
		{"SELECT ID FROM test_namespace WHERE name LIKE 'something' AND (genre IN ('1', '2', '3') AND year > '2016') OR age IN "
		 "('1', '2', '3', '4') LIMIT 10000000",
		 Query{"test_namespace"}
			 .Select("ID")
			 .Where("name", CondLike, "something")
			 .OpenBracket()
			 .Where("genre", CondSet, {"1", "2", "3"})
			 .Where("year", CondGt, "2016")
			 .CloseBracket()
			 .Or()
			 .Where("age", CondSet, {"1", "2", "3", "4"})
			 .Limit(10000000)},
		{"SELECT * FROM test_namespace WHERE INNER JOIN join_ns ON test_namespace.id = join_ns.id "
		 "ORDER BY 'year + join_ns.year * (5 - rand())'",
		 Query{"test_namespace"}
			 .InnerJoin(Query{"join_ns"}, "id", CondEq, "id")
			 .Sort("year + join_ns.year * (5 - rand())", SortOrder::Asc)},
		{"SELECT * FROM ns WHERE INNER JOIN (SELECT * FROM ns2 WHERE (SELECT id FROM ns2 WHERE id = 10) <= 10) "
		 "ON ns.id = ns2.id",
		 Query{"ns"}.InnerJoin(Query{"ns2"}.Where(Query{"ns2"}.Select("id").Where("id", CondEq, 10), CondLe, {10}), "id", CondEq, "id")},
		{"SELECT * FROM "s + geomNs + " WHERE ST_DWithin(" + kFieldNamePointNonIndex + ", ST_GeomFromText('POINT(1.25 -7.25)'), 0.5)",
		 Query{geomNs}.DWithin(kFieldNamePointNonIndex, reindexer::Point{1.25, -7.25}, 0.5)},
		{"SELECT * FROM test_namespace ORDER BY FIELD(index, 10, 20, 30)",
		 Query{"test_namespace"}.Sort("index", SortOrder::Asc, {10, 20, 30})},
		{"SELECT * FROM test_namespace ORDER BY FIELD(index, 'str1', 'str2', 'str3') DESC",
		 Query{"test_namespace"}.Sort("index", SortOrder::Desc, {"str1", "str2", "str3"})},
		{"SELECT * FROM test_namespace ORDER BY FIELD(index, {10, 'str1'}, {20, 'str2'}, {30, 'str3'})",
		 Query{"test_namespace"}.Sort("index", SortOrder::Asc,
									  std::vector<std::tuple<int, std::string>>{{10, "str1"}, {20, "str2"}, {30, "str3"}})},
		{"SELECT * FROM test_namespace WHERE index IS NULL", Query{"test_namespace"}.Where("index", CondEmpty, VariantArray{})},
		{"SELECT * FROM test_namespace WHERE index IS EMPTY", Query{"test_namespace"}.Where("index", CondEmpty, VariantArray{}), PARSE},
		{"SELECT * FROM test_namespace WHERE index = NULL", Query{"test_namespace"}.Where("index", CondEmpty, VariantArray{}), PARSE},
		{"SELECT * FROM test_namespace WHERE index < NULL",
		 Error{errParams, "Conditions CondGe|CondGt|CondLt|CondLe can't have null argument"}},
		{"SELECT * FROM test_namespace WHERE index > NULL",
		 Error{errParams, "Conditions CondGe|CondGt|CondLt|CondLe can't have null argument"}},
		{"SELECT * FROM test_namespace WHERE index <= NULL",
		 Error{errParams, "Conditions CondGe|CondGt|CondLt|CondLe can't have null argument"}},
		{"SELECT * FROM test_namespace WHERE index >= NULL",
		 Error{errParams, "Conditions CondGe|CondGt|CondLt|CondLe can't have null argument"}},
		{"SELECT * FROM test_namespace WHERE index < NOT NULL",
		 Error{errParseSQL, "Expected parameter, but found 'not' in query, line: 1 column: 43 46"}},
		{"SELECT * FROM main_ns WHERE (SELECT * FROM second_ns WHERE id < 10 LIMIT 0) IS NOT NULL",
		 Query{"main_ns"}.Where(Query{"second_ns"}.Where("id", CondLt, 10), CondAny, VariantArray{})},
		{"SELECT * FROM main_ns WHERE id = (SELECT id FROM second_ns WHERE id < 10)",
		 Query{"main_ns"}.Where("id", CondEq, Query{"second_ns"}.Select("id").Where("id", CondLt, 10))},
		{"SELECT * FROM main_ns WHERE (SELECT max(id) FROM second_ns WHERE id < 10) > 18",
		 Query{"main_ns"}.Where(Query{"second_ns"}.Aggregate(AggMax, {"id"}).Where("id", CondLt, 10), CondGt, {18})},
		{"SELECT * FROM main_ns WHERE id > (SELECT avg(id) FROM second_ns WHERE id < 10)",
		 Query{"main_ns"}.Where("id", CondGt, Query{"second_ns"}.Aggregate(AggAvg, {"id"}).Where("id", CondLt, 10))},
		{"SELECT * FROM main_ns WHERE id > (SELECT COUNT(*) FROM second_ns WHERE id < 10 LIMIT 0)",
		 Query{"main_ns"}.Where("id", CondGt, Query{"second_ns"}.Where("id", CondLt, 10).ReqTotal())},
		{"SELECT * FROM main_ns WHERE (SELECT * FROM second_ns WHERE id < 10 LIMIT 0) IS NOT NULL AND value IN (5, 4, 1)",
		 Query{"main_ns"}
			 .Where(Query{"second_ns"}.Where("id", CondLt, 10), CondAny, VariantArray{})
			 .Where("value", CondSet, {Variant{5}, Variant{4}, Variant{1}})},
		{"SELECT * FROM main_ns WHERE ((SELECT * FROM second_ns WHERE id < 10 LIMIT 0) IS NOT NULL) AND value IN (5, 4, 1)",
		 Query{"main_ns"}
			 .OpenBracket()
			 .Where(Query{"second_ns"}.Where("id", CondLt, 10), CondAny, VariantArray{})
			 .CloseBracket()
			 .Where("value", CondSet, {Variant{5}, Variant{4}, Variant{1}})},
		{"SELECT * FROM main_ns WHERE id IN (SELECT id FROM second_ns WHERE id < 999) AND value >= 1000",
		 Query{"main_ns"}.Where("id", CondSet, Query{"second_ns"}.Select("id").Where("id", CondLt, 999)).Where("value", CondGe, 1000)},
		{"SELECT * FROM main_ns WHERE (id IN (SELECT id FROM second_ns WHERE id < 999)) AND value >= 1000",
		 Query{"main_ns"}
			 .OpenBracket()
			 .Where("id", CondSet, Query{"second_ns"}.Select("id").Where("id", CondLt, 999))
			 .CloseBracket()
			 .Where("value", CondGe, 1000)},
		{"SELECT * FROM main_ns "
		 "WHERE (SELECT id FROM second_ns WHERE id < 999 AND xxx IS NULL ORDER BY 'value' DESC LIMIT 10) = 0 "
		 "ORDER BY 'tree'",
		 Query{"main_ns"}
			 .Where(Query{"second_ns"}
						.Select("id")
						.Where("id", CondLt, 999)
						.Where("xxx", CondEmpty, VariantArray{})
						.Limit(10)
						.Sort("value", SortOrder::Desc),
					CondEq, 0)
			 .Sort("tree", SortOrder::Asc)},
		{"SELECT * FROM main_ns "
		 "WHERE ((SELECT id FROM second_ns WHERE id < 999 AND xxx IS NULL ORDER BY 'value' DESC LIMIT 10) = 0) "
		 "ORDER BY 'tree'",
		 Query{"main_ns"}
			 .OpenBracket()
			 .Where(Query{"second_ns"}
						.Select("id")
						.Where("id", CondLt, 999)
						.Where("xxx", CondEmpty, VariantArray{})
						.Limit(10)
						.Sort("value", SortOrder::Desc),
					CondEq, 0)
			 .CloseBracket()
			 .Sort("tree", SortOrder::Asc)},
		{"SELECT * FROM main_ns "
		 "WHERE INNER JOIN (SELECT * FROM second_ns WHERE NOT val = 10) ON main_ns.id = second_ns.uid "
		 "AND id IN (SELECT id FROM third_ns WHERE id < 999) "
		 "AND INNER JOIN (SELECT * FROM fourth_ns WHERE val IS NOT NULL OFFSET 2 LIMIT 1) ON main_ns.uid = fourth_ns.id",
		 Query{"main_ns"}
			 .InnerJoin(Query("second_ns").Not().Where("val", CondEq, 10), "id", CondEq, "uid")
			 .Where("id", CondSet, Query{"third_ns"}.Select("id").Where("id", CondLt, 999))
			 .InnerJoin(Query("fourth_ns").Where("val", CondAny, VariantArray{}).Limit(1).Offset(2), "uid", CondEq, "id")},
		{"SELECT * FROM main_ns "
		 "WHERE INNER JOIN (SELECT * FROM second_ns WHERE NOT val = 10 OFFSET 2 LIMIT 1) ON main_ns.id = second_ns.uid "
		 "AND id IN (SELECT id FROM third_ns WHERE id < 999) "
		 "LEFT JOIN (SELECT * FROM fourth_ns WHERE val IS NOT NULL) ON main_ns.uid = fourth_ns.id",
		 Query{"main_ns"}
			 .InnerJoin(Query("second_ns").Not().Where("val", CondEq, 10).Limit(1).Offset(2), "id", CondEq, "uid")
			 .Where("id", CondSet, Query{"third_ns"}.Select("id").Where("id", CondLt, 999))
			 .LeftJoin(Query("fourth_ns").Where("val", CondAny, VariantArray{}), "uid", CondEq, "id")},
		{"SELECT * FROM main_ns "
		 "WHERE id IN (SELECT id FROM third_ns WHERE id < 999 OFFSET 7 LIMIT 5) "
		 "LEFT JOIN (SELECT * FROM second_ns WHERE NOT val = 10 OFFSET 2 LIMIT 1) ON main_ns.id = second_ns.uid "
		 "LEFT JOIN (SELECT * FROM fourth_ns WHERE val IS NOT NULL) ON main_ns.uid = fourth_ns.id",
		 Query{"main_ns"}
			 .LeftJoin(Query("second_ns").Not().Where("val", CondEq, 10).Limit(1).Offset(2), "id", CondEq, "uid")
			 .Where("id", CondSet, Query{"third_ns"}.Select("id").Where("id", CondLt, 999).Limit(5).Offset(7))
			 .LeftJoin(Query("fourth_ns").Where("val", CondAny, VariantArray{}), "uid", CondEq, "id")},
		{"SELECT * FROM ns WHERE ft = 'text' ORDER BY 'rank(ft, 10.0)'",
		 Query{"ns"}.Where("ft", CondEq, "text").Sort("rank(ft, 10.0)", SortOrder::Asc)},
		{"select ssdfs", Error{errParseSQL, "Expected 'FROM', but found '' in query, line: 1 column: 12 12"}},
		{"SELECT * FROM ns WHERE flat_array_len(arr1) > 2", Query{"ns"}.Where(reindexer::functions::FlatArrayLen("arr1"), CondGt, 2)},
		{"SELECT * FROM ns WHERE flat_array_len(arr2) = 12", Query{"ns"}.Where(reindexer::functions::FlatArrayLen("arr2"), CondEq, 12)},
		{"SELECT * FROM ns WHERE flat_array_len(arr3) <= 55", Query{"ns"}.Where(reindexer::functions::FlatArrayLen("arr3"), CondLe, 55)},
		{"SELECT * FROM ns WHERE f1 > now(sec)", Query{"ns"}.Where("f1", CondGt, reindexer::functions::Now())},
		{"SELECT * FROM ns WHERE f2 = now(msec)", Query{"ns"}.Where("f2", CondEq, reindexer::functions::Now("msec"))},
		{"SELECT * FROM ns WHERE f3 <= now(usec)", Query{"ns"}.Where("f3", CondLe, reindexer::functions::Now(reindexer::TimeUnit::usec))},
		{"SELECT * FROM ns WHERE INNER JOIN (SELECT * FROM ns WHERE field1 > 10) ON ns.id IN ns.id OR INNER JOIN (SELECT * FROM ns WHERE "
		 "field2 < 17) ON ns.id IN ns.id LEFT JOIN (SELECT * FROM ns WHERE field3 = 'media') ON ns.id = ns.id",
		 Query{"ns"}
			 .InnerJoin(Query{"ns"}.Where("field1", CondGt, 10), "id", CondSet, "id")
			 .Or()
			 .InnerJoin(Query{"ns"}.Where("field2", CondLt, 17), "id", CondSet, "id")
			 .LeftJoin(Query{"ns"}.Where("field3", CondEq, "media"), "id", CondEq, "id")}};

	for (const auto& [sql, expected, direction] : cases) {
		if (std::holds_alternative<Query>(expected)) {
			const Query& q = std::get<Query>(expected);
			if (direction & GEN) {
				EXPECT_EQ(q.GetSQL(), sql);
			}
			if (direction & PARSE) {
				try {
					Query parsed = Query::FromSQL(sql);
					EXPECT_EQ(parsed, q) << sql;
				} catch (const Error& err) {
					ADD_FAILURE() << "Unexpected error: " << err.what() << "\nSQL: " << sql;
					continue;
				}
			}
		} else {
			const Error& expectedErr = std::get<Error>(expected);
			try {
				std::ignore = Query::FromSQL(sql);
				ADD_FAILURE() << "Expected error: " << expectedErr.what() << "\nSQL: " << sql;
			} catch (const Error& err) {
				EXPECT_STREQ(err.what(), expectedErr.what()) << "\nSQL: " << sql;
			}
		}
	}
}

TEST_F(QueriesApi, SqlArithmeticWhereRoundTrip) {
	const std::string_view sqls[]{
		"SELECT * FROM ns WHERE 5 < a+b",
		"SELECT * FROM ns WHERE 10 >= a*2+b",
		"SELECT * FROM ns WHERE a + b   <=  c / 2 AND x = 1",
		"SELECT * FROM ns WHERE a-b <> 3",
		"SELECT * FROM ns WHERE x > 2*3 OR (a+b)*2 > 5",
		"SELECT * FROM ns WHERE (x = 1 OR -(a-b) < c) AND NOT now(msec) - ts > 60",
		"SELECT * FROM ns WHERE flat_array_len(arr) > a+1 equal_position(a, b)",
		"SELECT * FROM ns WHERE a+b > 5 INNER JOIN ns2 ON ns.id = ns2.id ORDER BY 'id+date' LIMIT 10",
	};
	for (auto sql : sqls) {
		try {
			const Query parsed = Query::FromSQL(sql);
			const std::string generated = parsed.GetSQL();
			EXPECT_EQ(Query::FromSQL(generated), parsed) << sql << "\nGenerated: " << generated;
		} catch (const Error& err) {
			ADD_FAILURE() << "Unexpected error: " << err.what() << "\nSQL: " << sql;
		}
	}
}

TEST_F(QueriesApi, SqlQuotesKeywordFieldsInExpressions) {
	using reindexer::expressions::ArithmeticExpression;
	const std::pair<Query, std::string_view> cases[]{
		{Query{"ns"}.Where(ArithmeticExpression("select+1"), CondGt, {1}), R"(SELECT * FROM ns WHERE "select"+1 > 1)"},
		{Query{"ns"}.Where("x", CondGt, ArithmeticExpression("Select * 2")), R"(SELECT * FROM ns WHERE x > "Select"*2)"},
		{Query{"ns"}.Where(ArithmeticExpression("select+1"), CondGt, Query{"ns2"}.Select("id")),
		 R"(SELECT * FROM ns WHERE "select"+1 > (SELECT id FROM ns2))"},
		{Query{"ns"}.Where(Query{"ns2"}.Select("id"), CondLt, ArithmeticExpression("(select*\"select\")")),
		 R"(SELECT * FROM ns WHERE (SELECT id FROM ns2) < "select"*"select")"},
		{Query{"ns"}.Where(ArithmeticExpression("flat_array_len(select)+selected"), CondGt, {1}),
		 R"(SELECT * FROM ns WHERE flat_array_len("select")+selected > 1)"},
		{Query{"ns"}.Where(ArithmeticExpression("not+1"), CondGt, {1}), R"(SELECT * FROM ns WHERE "not"+1 > 1)"},
		{Query{"ns"}.Where("x", CondLt, ArithmeticExpression("NOT*2")), R"(SELECT * FROM ns WHERE x < "NOT"*2)"},
		{Query{"ns"}.Where(ArithmeticExpression("equal_position-1"), CondEq, {1}), R"(SELECT * FROM ns WHERE "equal_position"-1 = 1)"},
		{Query{"ns"}.Where(ArithmeticExpression("not+1"), CondGt, Query{"ns2"}.Select("id")),
		 R"(SELECT * FROM ns WHERE "not"+1 > (SELECT id FROM ns2))"},
		{Query{"ns"}.Where(Query{"ns2"}.Select("id"), CondLt, ArithmeticExpression("equal_position*not")),
		 R"(SELECT * FROM ns WHERE (SELECT id FROM ns2) < "equal_position"*"not")"},
		{Query{"ns"}.Where(ArithmeticExpression("flat_array_len(not)+notice"), CondGt, {1}),
		 R"(SELECT * FROM ns WHERE flat_array_len("not")+notice > 1)"},
		{Query{"ns"}.Where(ArithmeticExpression("empty+null_count"), CondGt, {1}), R"(SELECT * FROM ns WHERE empty+null_count > 1)"},
		{Query{"ns"}.Where("id", CondEq, ArithmeticExpression("(select+1)")), R"(SELECT * FROM ns WHERE id = "select"+1)"},
	};
	for (const auto& [query, sql] : cases) {
		EXPECT_EQ(query.GetSQL(), sql);
		EXPECT_EQ(Query::FromSQL(sql).GetSQL(), sql);
	}
}

template <typename T>
static bool firstEntryIs(const Query& query) {
	return Impl(query).Entries().Is<T>(0);
}

static std::string_view firstEntryType(const Query& query) {
	return Impl(query).Entries().Visit(0, [](const auto& entry) { return std::string_view{typeid(entry).name()}; });
}

static Query binaryRoundTrip(const Query& query) {
	reindexer::WrSerializer wrser;
	query.Serialize(wrser, QueryFormatV2);
	reindexer::Serializer ser{wrser.Slice()};
	return Query::Deserialize(ser, QueryFormatV2);
}

TEST_F(QueriesApi, SqlAndDslQuoteFieldNames) {
	using reindexer::expressions::ArithmeticExpression;
	using reindexer::functions::FlatArrayLen;
	using reindexer::functions::FunctionVariant;
	const auto sub = [] { return Query{"other"}.Select("id"); };
	struct {
		Query query;
		std::string_view sql;
		bool dslIsArithmetic{false};
	} const cases[]{
		{Query{"ns"}.Where("true", CondEq, 1), R"(SELECT * FROM ns WHERE "true" = 1)"},
		{Query{"ns"}.Where("NULL", CondEq, 1), R"(SELECT * FROM ns WHERE "NULL" = 1)"},
		{Query{"ns"}.Where("not", CondEq, 1), R"(SELECT * FROM ns WHERE "not" = 1)"},
		{Query{"ns"}.Where("equal_position", CondEq, 1), R"(SELECT * FROM ns WHERE "equal_position" = 1)"},
		{Query{"ns"}.Where("123", CondEq, 1), R"(SELECT * FROM ns WHERE "123" = 1)"},
		{Query{"ns"}.Where("a-b", CondEq, 1), R"(SELECT * FROM ns WHERE "a-b" = 1)"},
		{Query{"ns"}.Where("a*b", CondEq, 1), R"(SELECT * FROM ns WHERE "a*b" = 1)"},
		{Query{"ns"}.Where("a.*", CondAny, VariantArray{}), R"(SELECT * FROM ns WHERE "a.*" IS NOT NULL)"},
		{Query{"ns"}.WhereBetweenFields("id", CondEq, "true"), R"(SELECT * FROM ns WHERE id = "true")"},
		{Query{"ns"}.WhereBetweenFields("id", CondEq, "123"), R"(SELECT * FROM ns WHERE id = "123")"},
		{Query{"ns"}.WhereBetweenFields("1e5", CondLt, "a*b"), R"(SELECT * FROM ns WHERE "1e5" < "a*b")"},
		{Query{"ns"}.Where("select", CondEq, sub()), R"(SELECT * FROM ns WHERE "select" = (SELECT id FROM other))"},
		{Query{"ns"}.Where("a+b", CondEq, ArithmeticExpression("id+1")), R"(SELECT * FROM ns WHERE "a+b" = id+1)"},
		{Query{"ns"}.Where(ArithmeticExpression("id+1"), CondEq, "null"), R"(SELECT * FROM ns WHERE id+1 = "null")"},
		{Query{"ns"}.Where("false", CondGt, reindexer::functions::Now{}), R"(SELECT * FROM ns WHERE "false" > now(sec))", true},
		{Query{"ns"}.Where(FlatArrayLen("true"), CondEq, 1), R"(SELECT * FROM ns WHERE flat_array_len("true") = 1)", true},
		{Query{"ns"}.Where(FlatArrayLen("123"), CondEq, 1), R"(SELECT * FROM ns WHERE flat_array_len("123") = 1)", true},
		{Query{"ns"}.Where(FlatArrayLen("a+b"), CondEq, 2), R"(SELECT * FROM ns WHERE flat_array_len("a+b") = 2)", true},
		{Query{"ns"}.Where(FunctionVariant{FlatArrayLen("a+b")}, CondEq, sub()),
		 R"(SELECT * FROM ns WHERE flat_array_len("a+b") = (SELECT id FROM other))"},
		{Query{"ns"}.Where("a+b", CondEq, 1).Where("123", CondEq, 2).EqualPositions("a+b", "123"),
		 R"(SELECT * FROM ns WHERE "a+b" = 1 AND "123" = 2 equal_position("a+b", "123"))"},
		{Query{"ns"}.Where(ArithmeticExpression(R"("true"+1)"), CondEq, 1), R"(SELECT * FROM ns WHERE "true"+1 = 1)"},
		{Query{"ns"}.Where("id", CondEq, ArithmeticExpression(R"("a*b"*2)")), R"(SELECT * FROM ns WHERE id = "a*b"*2)"},
		{Query{"ns"}.Where(ArithmeticExpression(R"("123"-"null")"), CondGt, "true"), R"(SELECT * FROM ns WHERE "123"-"null" > "true")"},
		{Query{"ns"}.Where(ArithmeticExpression(R"("equal_position"/2)"), CondGe, sub()),
		 R"(SELECT * FROM ns WHERE "equal_position"/2 >= (SELECT id FROM other))"},
		{Query{"ns"}.Where(sub(), CondLt, ArithmeticExpression(R"(flat_array_len("a+b")*not)")),
		 R"(SELECT * FROM ns WHERE (SELECT id FROM other) < flat_array_len("a+b")*"not")"},
		{Query{"ns"}.Where("nested.field", CondEq, 1).WhereBetweenFields("arr[*]", CondEq, "#pk"),
		 R"(SELECT * FROM ns WHERE nested.field = 1 AND arr[*] = #pk)"},
		{Query{"ns"}.Where("empty", CondEq, 1).Where(FlatArrayLen("arr[0]"), CondGt, 0),
		 R"(SELECT * FROM ns WHERE empty = 1 AND flat_array_len(arr[0]) > 0)", true},
		{Query{"ns"}.Where(ArithmeticExpression(R"(id + flat_array_len(arr))"), CondEq, "left"),
		 R"(SELECT * FROM ns WHERE id+flat_array_len(arr) = left)"},
		{Query{"ns"}.Where(ArithmeticExpression(R"("id" + flat_array_len("arr"))"), CondEq, "left"),
		 R"(SELECT * FROM ns WHERE "id"+flat_array_len("arr") = left)"},
	};
	for (const auto& [query, sql, dslIsArithmetic] : cases) {
		EXPECT_EQ(query.GetSQL(), sql);
		try {
			EXPECT_EQ(Query::FromSQL(sql), query) << sql;
		} catch (const std::exception& err) {
			ADD_FAILURE() << sql << ": " << err.what();
		}
		const auto dsl = query.GetJSON();
		try {
			const Query fromDsl = Query::FromJSON(dsl);
			EXPECT_EQ(fromDsl.GetSQL(), sql) << dsl;
			if (!dslIsArithmetic) {
				EXPECT_EQ(fromDsl, query) << dsl;
			}
		} catch (const std::exception& err) {
			ADD_FAILURE() << dsl << ": " << err.what();
		}
	}
	EXPECT_THAT(Query{"ns"}.Where(FunctionVariant{FlatArrayLen("a+b")}, CondEq, sub()).GetJSON(),
				::testing::HasSubstr(R"json("type":"expression","value":"flat_array_len(\"a+b\")")json"));
	EXPECT_EQ(FlatArrayLen("a+b").ToString(), R"(flat_array_len("a+b"))");
	EXPECT_EQ(FlatArrayLen("arr").ToString(), "flat_array_len(arr)");
}

TEST_F(QueriesApi, SqlAndDslRoundTripOfFieldNames) {
	using reindexer::expressions::ArithmeticExpression;
	using reindexer::functions::FlatArrayLen;
	using reindexer::functions::FunctionVariant;
	constexpr std::string_view kNeedQuotes[]{"true", "False", "NULL", "not",	"Select", "equal_position",
											 "123",	 "1e5",	  "1.5",  "123abc", "a-b",	  "a-1",
											 "1-2",	 "a--b",  "a+b",  "a*b",	"a.*"};
	constexpr std::string_view kNoQuotes[]{"id",	 "nested.field", "arr[*]", "arr[0]",		"#pk",	 "@x",	 "empty", "and",   "or",
										   "in",	 "is",			 "like",   "left",			"inner", "join", "merge", "order", "limit",
										   "offset", "knn",			 "now",	   "flat_array_len"};
	const auto sub = [] { return Query{"other"}.Select("id"); };
	const auto quoted = [](std::string_view name) { return fmt::format(R"("{}")", name); };
	using Builder = std::function<Query(const std::string& f, const std::string& e)>;
	struct {
		std::string_view description;
		Builder build;
		bool dslIsArithmetic{false};
	} const positions[]{
		{"field = 1", [](const std::string& f, const std::string&) { return Query{"ns"}.Where(f, CondEq, 1); }},
		{"field IS NULL", [](const std::string& f, const std::string&) { return Query{"ns"}.Where(f, CondEmpty, VariantArray{}); }},
		{"id = field", [](const std::string& f, const std::string&) { return Query{"ns"}.WhereBetweenFields("id", CondEq, f); }},
		{"field < id", [](const std::string& f, const std::string&) { return Query{"ns"}.WhereBetweenFields(f, CondLt, "id"); }},
		{"field = (subquery)", [sub](const std::string& f, const std::string&) { return Query{"ns"}.Where(f, CondEq, sub()); }},
		{"field = id+1",
		 [](const std::string& f, const std::string&) { return Query{"ns"}.Where(f, CondEq, ArithmeticExpression("id+1")); }},
		{"id+1 = field",
		 [](const std::string& f, const std::string&) { return Query{"ns"}.Where(ArithmeticExpression("id+1"), CondEq, f); }},
		{"field = now()",
		 [](const std::string& f, const std::string&) { return Query{"ns"}.Where(f, CondEq, reindexer::functions::Now{}); }, true},
		{"flat_array_len(field) = 1",
		 [](const std::string& f, const std::string&) { return Query{"ns"}.Where(FlatArrayLen(f), CondEq, 1); }, true},
		{"flat_array_len(field) = (subquery)",
		 [sub](const std::string& f, const std::string&) { return Query{"ns"}.Where(FunctionVariant{FlatArrayLen(f)}, CondEq, sub()); }},
		{"field+1 = 1",
		 [](const std::string&, const std::string& e) { return Query{"ns"}.Where(ArithmeticExpression(e + "+1"), CondEq, 1); }},
		{"id = field*2",
		 [](const std::string&, const std::string& e) { return Query{"ns"}.Where("id", CondEq, ArithmeticExpression(e + "*2")); }},
		{"field+1 = (subquery)",
		 [sub](const std::string&, const std::string& e) { return Query{"ns"}.Where(ArithmeticExpression(e + "+1"), CondEq, sub()); }},
		{"(subquery) = -field",
		 [sub](const std::string&, const std::string& e) { return Query{"ns"}.Where(sub(), CondEq, ArithmeticExpression("-" + e)); }},
		{"flat_array_len(field)+1 = 1",
		 [](const std::string&, const std::string& e) {
			 return Query{"ns"}.Where(ArithmeticExpression("flat_array_len(" + e + ")+1"), CondEq, 1);
		 }},
		{"equal_position(field, arr)",
		 [](const std::string& f, const std::string&) {
			 return Query{"ns"}.Where(f, CondEq, 1).Where("arr", CondEq, 2).EqualPositions(f, "arr");
		 }},
	};
	const auto check = [&](std::string_view name, bool needQuotes) {
		for (const auto& [description, build, dslIsArithmetic] : positions) {
			SCOPED_TRACE(fmt::format("{} with field '{}'", description, name));
			const Query query = build(std::string{name}, needQuotes ? quoted(name) : std::string{name});
			const auto sql = query.GetSQL();
			EXPECT_EQ(sql.find(quoted(name)) != std::string::npos, needQuotes) << sql;
			try {
				EXPECT_EQ(Query::FromSQL(sql), query) << sql;
			} catch (const std::exception& err) {
				ADD_FAILURE() << sql << ": " << err.what();
			}
			const auto dsl = query.GetJSON();
			try {
				const Query fromDsl = Query::FromJSON(dsl);
				EXPECT_EQ(fromDsl.GetSQL(), sql) << dsl;
				if (!dslIsArithmetic) {
					EXPECT_EQ(fromDsl, query) << dsl;
				}
			} catch (const std::exception& err) {
				ADD_FAILURE() << dsl << ": " << err.what();
			}
		}
	};
	for (auto name : kNeedQuotes) {
		check(name, true);
	}
	for (auto name : kNoQuotes) {
		check(name, false);
	}
}

TEST_F(QueriesApi, ComparisonsAgreeAcrossSqlDslAndApi) {
	using reindexer::expressions::ArithmeticExpression;
	using reindexer::functions::FlatArrayLen;
	using reindexer::functions::FunctionVariant;
	using reindexer::functions::Now;

	enum class [[nodiscard]] Kind { Field, Values, Function, Expression, SubQuery };
	struct [[nodiscard]] Operand {
		Kind kind;
		std::string_view sql;
		std::string_view dsl;
	};
	const auto subQuery = [] { return Query{"ns2"}.Select("id"); };
	constexpr std::string_view kSubQueryDsl = R"json({"namespace":"ns2","select_filter":["id"]})json";
	const Operand field{Kind::Field, "a", R"json({"type":"field","value":"a"})json"};
	const Operand literal{Kind::Values, "5", R"json({"type":"values","value":5})json"};
	const Operand values{Kind::Values, "(1, 2)", R"json({"type":"values","value":[1,2]})json"};
	const Operand constant{Kind::Expression, "5", R"json({"type":"expression","value":"5"})json"};
	const Operand flatArrayLen{Kind::Function, "flat_array_len(arr)", R"json({"type":"expression","value":"flat_array_len(arr)"})json"};
	const Operand now{Kind::Function, "now(sec)", R"json({"type":"expression","value":"now(sec)"})json"};
	const Operand expression{Kind::Expression, "a+1", R"json({"type":"expression","value":"a+1"})json"};
	const Operand subquery{Kind::SubQuery, "(SELECT id FROM ns2)", {}};
	const Operand lefts[]{field, literal, values, constant, flatArrayLen, now, expression, subquery};
	const Operand rights[]{field, literal, values, constant, flatArrayLen, now, expression, subquery};
	struct [[nodiscard]] Condition {
		CondType cond;
		std::string_view sql;
		std::string_view dsl;
	};
	const Condition conditions[]{{CondEq, "=", "EQ"},
								 {CondLt, "<", "LT"},
								 {CondLe, "<=", "LE"},
								 {CondGt, ">", "GT"},
								 {CondGe, ">=", "GE"},
								 {CondSet, "IN", "SET"},
								 {CondAllSet, "ALLSET", "ALLSET"},
								 {CondRange, "RANGE", "RANGE"},
								 {CondLike, "LIKE", "LIKE"}};

	const auto expr = [](const Operand& o) { return ArithmeticExpression(o.sql); };
	const auto vals = [&](const Operand& o) { return o.sql == values.sql ? VariantArray::Create(1, 2) : VariantArray{Variant{5}}; };
	const auto function = [&](const Operand& o) {
		return o.sql == flatArrayLen.sql ? FunctionVariant{FlatArrayLen("arr")} : FunctionVariant{Now{}};
	};
	const auto buildApi = [&](const Operand& l, CondType cond, const Operand& r, bool typedFunctions) {
		Query q{"ns"};
		if (l.kind == Kind::Field) {
			switch (r.kind) {
				case Kind::Field:
					q.WhereBetweenFields(l.sql, cond, r.sql);
					break;
				case Kind::Values:
					q.Where(l.sql, cond, vals(r));
					break;
				case Kind::Function:
					if (typedFunctions) {
						q.Where(l.sql, cond, function(r));
					} else {
						q.Where(l.sql, cond, expr(r));
					}
					break;
				case Kind::Expression:
					q.Where(l.sql, cond, expr(r));
					break;
				case Kind::SubQuery:
					q.Where(l.sql, cond, subQuery());
					break;
			}
		} else if (l.kind == Kind::SubQuery) {
			if (r.kind == Kind::Values) {
				q.Where(subQuery(), cond, vals(r));
			} else {
				q.Where(subQuery(), cond, expr(r));
			}
		} else if (l.kind == Kind::Values) {
			switch (r.kind) {
				case Kind::Field:
					q.Where(vals(l), cond, std::string{r.sql});
					break;
				case Kind::Values:
					throw std::logic_error{"The API has no comparison of two value lists"};
				case Kind::Function:
				case Kind::Expression:
					q.Where(vals(l), cond, expr(r));
					break;
				case Kind::SubQuery:
					q.Where(vals(l), cond, subQuery());
					break;
			}
		} else {
			switch (r.kind) {
				case Kind::Field:
					q.Where(expr(l), cond, std::string{r.sql});
					break;
				case Kind::Values:
					if (typedFunctions && l.kind == Kind::Function) {
						q.Where(function(l), cond, vals(r));
					} else {
						q.Where(expr(l), cond, vals(r));
					}
					break;
				case Kind::Function:
				case Kind::Expression:
					q.Where(expr(l), cond, expr(r));
					break;
				case Kind::SubQuery:
					q.Where(expr(l), cond, subQuery());
					break;
			}
		}
		return q;
	};
	const auto buildDsl = [&](const Operand& l, std::string_view cond, const Operand& r) {
		std::string filter;
		if (l.kind == Kind::SubQuery) {
			filter = fmt::format(R"json({{"cond":"{}","subquery":{},"right_expression":{}}})json", cond, kSubQueryDsl, r.dsl);
		} else if (r.kind == Kind::SubQuery) {
			filter = fmt::format(R"json({{"cond":"{}","subquery":{},"left_expression":{}}})json", cond, kSubQueryDsl, l.dsl);
		} else {
			filter = fmt::format(R"json({{"cond":"{}","left_expression":{},"right_expression":{}}})json", cond, l.dsl, r.dsl);
		}
		return fmt::format(R"json({{"namespace":"ns","filters":[{}]}})json", filter);
	};
	const auto expressionValue = [&](const Operand& o) -> reindexer::expressions::ExpressionValue {
		switch (o.kind) {
			case Kind::Field:
				return std::string{o.sql};
			case Kind::Values:
				return vals(o);
			case Kind::Function:
				return function(o);
			case Kind::Expression:
				return expr(o);
			case Kind::SubQuery:
				return subQuery();
		}
		std::abort();
	};

	struct [[nodiscard]] Outcome {
		std::optional<Query> query;
		std::string error;
		std::string position;
	};
	const auto outcome = [](const auto& build) {
		Outcome result;
		try {
			result.query = build();
		} catch (const Error& err) {
			result.error = err.whatStr();
			if (const auto position = result.error.rfind(", line: "); position != std::string::npos) {
				result.position = result.error.substr(position + 2);
				result.error.resize(position);
			}
			constexpr std::string_view kInt64Argument = "int64 argument";
			if (const auto position = result.error.find(kInt64Argument); position != std::string::npos) {
				result.error.replace(position, kInt64Argument.size(), "int argument");
			}
		}
		return result;
	};
	const auto expectSame = [](const Outcome& actual, const Outcome& expected, std::string_view source) {
		EXPECT_EQ(actual.error, expected.error) << source;
		if (actual.query && expected.query) {
			EXPECT_EQ(firstEntryType(*actual.query), firstEntryType(*expected.query)) << source;
			EXPECT_EQ(*actual.query, *expected.query) << source;
		}
	};
	const auto errorRange = [](const Outcome& o) -> std::optional<std::pair<size_t, size_t>> {
		std::istringstream position{o.position};
		std::string lineLabel, columnLabel;
		size_t line = 0, begin = 0, end = 0;
		if (!(position >> lineLabel >> line >> columnLabel >> begin >> end) || lineLabel != "line:" || line != 1 ||
			columnLabel != "column:" || !position.eof()) {
			return std::nullopt;
		}
		return std::pair{begin, end};
	};

	const auto isConstant = [&](const Operand& o) { return o.kind == Kind::Expression && o.sql == constant.sql; };

	const auto sqlMayOmitPosition = [](std::string_view condition, std::string_view error) {
		constexpr std::string_view kValueChecks[]{"must have exact ", "must have string argument"};
		constexpr std::string_view kConditions[]{"a LIKE flat_array_len(arr)", "flat_array_len(arr) LIKE (SELECT id FROM ns2)"};
		return std::ranges::any_of(kValueChecks, [error](std::string_view check) { return error.find(check) != std::string_view::npos; }) ||
			   std::ranges::find(kConditions, condition) != std::ranges::end(kConditions);
	};

	constexpr std::string_view kSelect = "SELECT * FROM ns WHERE ";
	for (const auto& l : lefts) {
		for (const auto& r : rights) {
			const bool withSubQuery = l.kind == Kind::SubQuery || r.kind == Kind::SubQuery;
			const bool sqlInfersLiteral = !withSubQuery && (isConstant(l) || isConstant(r));
			for (const auto& c : conditions) {
				const auto sql = fmt::format("{}{} {} {}", kSelect, l.sql, c.sql, r.sql);
				const size_t condBegin = kSelect.size() + l.sql.size() + 1;
				const size_t rightBegin = condBegin + c.sql.size() + 1;
				const auto fromSql = outcome([&] { return Query::FromSQL(sql); });
				const auto sqlErrorRange = errorRange(fromSql);
				if (l.kind == Kind::SubQuery && r.kind == Kind::SubQuery) {
					EXPECT_EQ(fromSql.error, "Expected parameter, but found 'select' in query") << sql;
					EXPECT_EQ(sqlErrorRange, (std::optional{std::pair{rightBegin + 1, rightBegin + 7}})) << sql;
					continue;
				}
				if (!fromSql.error.empty() && !sqlMayOmitPosition(std::string_view{sql}.substr(kSelect.size()), fromSql.error)) {
					EXPECT_TRUE(sqlErrorRange) << sql << ": " << fromSql.error;
				}
				if (sqlErrorRange) {
					const auto [begin, end] = *sqlErrorRange;
					const auto covered = sql.substr(std::min(begin, sql.size()), end - begin);
					const std::pair<size_t, size_t> ranges[]{{kSelect.size(), condBegin - 1},
															 {condBegin, rightBegin - 1},
															 {rightBegin, sql.size()},
															 {kSelect.size(), rightBegin - 1},
															 {condBegin, sql.size()}};
					EXPECT_THAT(ranges, ::testing::Contains(*sqlErrorRange)) << sql << ": " << fromSql.error << " at '" << covered << "'";
					constexpr std::string_view kFound = "but found '";
					if (const auto found = fromSql.error.find(kFound); found != std::string::npos) {
						const auto token = fromSql.error.substr(found + kFound.size());
						EXPECT_THAT(covered, ::testing::HasSubstr(token.substr(0, token.find('\'')))) << sql << ": " << fromSql.error;
					} else {
						EXPECT_TRUE(begin <= condBegin && end >= rightBegin - 1)
							<< sql << ": " << fromSql.error << " at '" << covered << "'";
					}
				}
				const auto expectSameAsSql = [&](const Outcome& built, std::string_view source) {
					if (c.cond == CondLike && l.kind == Kind::Values) {
						EXPECT_NE(fromSql.error, "") << source;
						EXPECT_NE(built.error, "") << source;
					} else {
						expectSame(fromSql, built, source);
					}
				};
				const auto fromBinary =
					outcome([&] { return DeserializeComparison("ns", expressionValue(l), c.cond, expressionValue(r)); });
				EXPECT_EQ(fromBinary.position, "") << "binary " << sql << ": " << fromBinary.error;
				if (!sqlInfersLiteral) {
					expectSameAsSql(fromBinary, fmt::format("binary {}", sql));
				}
				const auto dsl = buildDsl(l, c.dsl, r);
				const auto fromDsl = outcome([&] { return Query::FromJSON(dsl); });
				EXPECT_EQ(fromDsl.position, "") << dsl << ": " << fromDsl.error;
				if (l.kind == Kind::Values && r.kind == Kind::Values) {
					continue;
				}
				const auto fromTypedApi = outcome([&] { return buildApi(l, c.cond, r, true); });
				const auto fromExpressionApi = outcome([&] { return buildApi(l, c.cond, r, false); });
				if (!sqlInfersLiteral && !(l.kind == Kind::Values && r.kind == Kind::Function)) {
					expectSameAsSql(fromTypedApi, sql);
				}
				expectSame(fromDsl, fromExpressionApi, dsl);
				if (withSubQuery) {
					expectSame(fromDsl, fromTypedApi, dsl);
				}
				for (const auto* built : {&fromTypedApi, &fromExpressionApi}) {
					EXPECT_EQ(built->position, "") << dsl << ": " << built->error;
					if (built->query) {
						EXPECT_EQ(binaryRoundTrip(*built->query), *built->query) << sql;
					}
				}
			}
		}
	}
}

TEST_F(QueriesApi, ComparisonChoosesEntryByOperandKinds) {
	using reindexer::BetweenFieldsQueryEntry;
	using reindexer::QueryArithmeticEntry;
	using reindexer::QueryEntry;
	using reindexer::QueryFunctionEntry;
	using reindexer::SubQueryArithmeticEntry;
	using reindexer::SubQueryEntry;
	using reindexer::SubQueryFieldEntry;
	using reindexer::SubQueryFunctionEntry;
	using reindexer::expressions::ArithmeticExpression;
	using reindexer::functions::FlatArrayLen;
	using reindexer::functions::FunctionVariant;
	using reindexer::functions::Now;

	const auto sub = [] { return Query{"ns2"}.Select("id"); };
	const auto flat = [] { return FunctionVariant{FlatArrayLen("arr")}; };
	const auto now = [] { return FunctionVariant{Now{}}; };
	struct {
		std::string_view condition;
		Query query;
		bool (*isExpectedEntry)(const Query&);
	} const cases[]{
		{"a = 5", Query{"ns"}.Where("a", CondEq, 5), firstEntryIs<QueryEntry>},
		{"5 < a", Query{"ns"}.Where("a", CondGt, 5), firstEntryIs<QueryEntry>},
		{"5 <= a", Query{"ns"}.Where("a", CondGe, 5), firstEntryIs<QueryEntry>},
		{"a <= 5", Query{"ns"}.Where("a", CondLe, 5), firstEntryIs<QueryEntry>},
		{"(a) = 5", Query{"ns"}.Where("a", CondEq, 5), firstEntryIs<QueryEntry>},
		{"a = b", Query{"ns"}.WhereBetweenFields("a", CondEq, "b"), firstEntryIs<BetweenFieldsQueryEntry>},
		{"a+1 = 5", Query{"ns"}.Where(ArithmeticExpression("a+1"), CondEq, 5), firstEntryIs<QueryArithmeticEntry>},
		{"5 < a+1", Query{"ns"}.Where(ArithmeticExpression("a+1"), CondGt, 5), firstEntryIs<QueryArithmeticEntry>},
		{"5 >= a+1", Query{"ns"}.Where(ArithmeticExpression("a+1"), CondLe, 5), firstEntryIs<QueryArithmeticEntry>},
		{"flat_array_len(arr) = 5", Query{"ns"}.Where(flat(), CondEq, 5), firstEntryIs<QueryArithmeticEntry>},
		{"5 < flat_array_len(arr)", Query{"ns"}.Where(flat(), CondGt, 5), firstEntryIs<QueryArithmeticEntry>},
		{"flat_array_len(arr) >= 5", Query{"ns"}.Where(flat(), CondGe, 5), firstEntryIs<QueryArithmeticEntry>},
		{"5 >= flat_array_len(arr)", Query{"ns"}.Where(flat(), CondLe, 5), firstEntryIs<QueryArithmeticEntry>},
		{"flat_array_len(arr) IN (1, 2)", Query{"ns"}.Where(flat(), CondSet, {1, 2}), firstEntryIs<QueryArithmeticEntry>},
		{"flat_array_len(arr) < (1, 2)", Query{"ns"}.Where(flat(), CondLt, {1, 2}), firstEntryIs<QueryArithmeticEntry>},
		{"(1, 2) > flat_array_len(arr)", Query{"ns"}.Where(flat(), CondLt, {1, 2}), firstEntryIs<QueryArithmeticEntry>},
		{"flat_array_len(arr) ALLSET 2", Query{"ns"}.Where(flat(), CondAllSet, 2), firstEntryIs<QueryArithmeticEntry>},
		{"a > now(sec)", Query{"ns"}.Where("a", CondGt, now()), firstEntryIs<QueryFunctionEntry>},
		{"now(sec) > 5", Query{"ns"}.Where(now(), CondGt, 5), firstEntryIs<QueryArithmeticEntry>},
		{"5 < now(sec)", Query{"ns"}.Where(now(), CondGt, 5), firstEntryIs<QueryArithmeticEntry>},
		{"a = flat_array_len(arr)", Query{"ns"}.Where("a", CondEq, flat()), firstEntryIs<QueryArithmeticEntry>},
		{"a = (SELECT id FROM ns2)", Query{"ns"}.Where("a", CondEq, sub()), firstEntryIs<SubQueryFieldEntry>},
		{"(SELECT id FROM ns2) > a", Query{"ns"}.Where("a", CondLt, sub()), firstEntryIs<SubQueryFieldEntry>},
		{"(SELECT id FROM ns2) <= a", Query{"ns"}.Where("a", CondGe, sub()), firstEntryIs<SubQueryFieldEntry>},
		{"(SELECT id FROM ns2) = 5", Query{"ns"}.Where(sub(), CondEq, 5), firstEntryIs<SubQueryEntry>},
		{"5 > (SELECT id FROM ns2)", Query{"ns"}.Where(sub(), CondLt, 5), firstEntryIs<SubQueryEntry>},
		{"5 <= (SELECT id FROM ns2)", Query{"ns"}.Where(sub(), CondGe, 5), firstEntryIs<SubQueryEntry>},
		{"(SELECT id FROM ns2) >= 5", Query{"ns"}.Where(sub(), CondGe, 5), firstEntryIs<SubQueryEntry>},
		{"5 ALLSET (SELECT id FROM ns2)", Query{"ns"}.Where(ArithmeticExpression("5"), CondAllSet, sub()), firstEntryIs<SubQueryEntry>},
		{"flat_array_len(arr) = (SELECT id FROM ns2)", Query{"ns"}.Where(flat(), CondEq, sub()), firstEntryIs<SubQueryArithmeticEntry>},
		{"(SELECT id FROM ns2) > flat_array_len(arr)", Query{"ns"}.Where(sub(), CondGt, flat()), firstEntryIs<SubQueryArithmeticEntry>},
		{"(SELECT id FROM ns2) >= flat_array_len(arr)", Query{"ns"}.Where(sub(), CondGe, flat()), firstEntryIs<SubQueryArithmeticEntry>},
		{"flat_array_len(arr) ALLSET (SELECT id FROM ns2)", Query{"ns"}.Where(flat(), CondAllSet, sub()),
		 firstEntryIs<SubQueryArithmeticEntry>},
		{"now(sec) <= (SELECT id FROM ns2)", Query{"ns"}.Where(now(), CondLe, sub()), firstEntryIs<SubQueryFunctionEntry>},
		{"(SELECT id FROM ns2) > now(sec)", Query{"ns"}.Where(sub(), CondGt, now()), firstEntryIs<SubQueryFunctionEntry>},
		{"now(sec) > (SELECT id FROM ns2)", Query{"ns"}.Where(now(), CondGt, sub()), firstEntryIs<SubQueryFunctionEntry>},
		{"a+1 = (SELECT id FROM ns2)", Query{"ns"}.Where(ArithmeticExpression("a+1"), CondEq, sub()),
		 firstEntryIs<SubQueryArithmeticEntry>},
		{"(SELECT id FROM ns2) = a+1", Query{"ns"}.Where(sub(), CondEq, ArithmeticExpression("a+1")),
		 firstEntryIs<SubQueryArithmeticEntry>},
	};
	for (const auto& [condition, query, isExpectedEntry] : cases) {
		const auto sql = fmt::format("SELECT * FROM ns WHERE {}", condition);
		EXPECT_TRUE(isExpectedEntry(query)) << sql;
		EXPECT_EQ(Query::FromSQL(sql), query) << sql;
		EXPECT_EQ(Query::FromSQL(query.GetSQL()), query) << query.GetSQL();
		EXPECT_EQ(Query::FromJSON(query.GetJSON()).GetSQL(), query.GetSQL()) << query.GetJSON();
		EXPECT_EQ(binaryRoundTrip(query), query) << sql;
	}

	EXPECT_TRUE(firstEntryIs<SubQueryFieldEntry>(Query{"ns"}.Where(ArithmeticExpression("a"), CondEq, sub())));
	EXPECT_TRUE(firstEntryIs<SubQueryEntry>(Query{"ns"}.Where(ArithmeticExpression("5"), CondGt, sub())));
	EXPECT_TRUE(firstEntryIs<SubQueryArithmeticEntry>(Query{"ns"}.Where(ArithmeticExpression("flat_array_len(arr)"), CondEq, sub())));
	EXPECT_TRUE(firstEntryIs<SubQueryFunctionEntry>(Query{"ns"}.Where(ArithmeticExpression("now()"), CondGt, sub())));
}

TEST_F(QueriesApi, SqlInfersOperandKindsWhileExplicitExpressionsStayArithmetic) {
	using reindexer::BetweenFieldsQueryEntry;
	using reindexer::QueryArithmeticEntry;
	using reindexer::QueryEntry;
	using reindexer::QueryFunctionEntry;
	using reindexer::expressions::ArithmeticExpression;
	using reindexer::functions::FlatArrayLen;
	using reindexer::functions::FunctionVariant;
	using reindexer::functions::Now;

	struct {
		std::string_view condition;
		std::string_view generatedCondition;
		bool (*isSqlEntry)(const Query&);
		Query explicitExpressions;
	} const cases[]{
		{"a > now(sec)", "a > now(sec)", firstEntryIs<QueryFunctionEntry>,
		 Query{"ns"}.Where("a", CondGt, ArithmeticExpression("now(sec)"))},
		{"5 > a+1", "a+1 < 5", firstEntryIs<QueryArithmeticEntry>,
		 Query{"ns"}.Where(ArithmeticExpression("5"), CondGt, ArithmeticExpression("a+1"))},
		{"5 > a", "a < 5", firstEntryIs<QueryEntry>, Query{"ns"}.Where(ArithmeticExpression("5"), CondGt, std::string{"a"})},
		{"a = 5", "a = 5", firstEntryIs<QueryEntry>, Query{"ns"}.Where("a", CondEq, ArithmeticExpression("5"))},
		{"(a) = 5", "a = 5", firstEntryIs<QueryEntry>, Query{"ns"}.Where(ArithmeticExpression("a"), CondEq, 5)},
		{"a = (b)", "a = b", firstEntryIs<BetweenFieldsQueryEntry>, Query{"ns"}.Where("a", CondEq, ArithmeticExpression("b"))},
	};
	for (const auto& [condition, generatedCondition, isSqlEntry, explicitExpressions] : cases) {
		const auto sql = fmt::format("SELECT * FROM ns WHERE {}", condition);
		const Query fromSql = Query::FromSQL(sql);
		EXPECT_TRUE(isSqlEntry(fromSql)) << sql;
		EXPECT_EQ(fromSql.GetSQL(), fmt::format("SELECT * FROM ns WHERE {}", generatedCondition)) << sql;
		EXPECT_TRUE(firstEntryIs<QueryArithmeticEntry>(explicitExpressions)) << sql;
		EXPECT_NE(fromSql, explicitExpressions) << sql;
		EXPECT_EQ(Query::FromJSON(explicitExpressions.GetJSON()), explicitExpressions) << sql;
		EXPECT_EQ(binaryRoundTrip(explicitExpressions), explicitExpressions) << sql;
	}
	EXPECT_EQ(Query::FromSQL("SELECT * FROM ns WHERE flat_array_len(arr) = 5"),
			  Query{"ns"}.Where(ArithmeticExpression("flat_array_len(arr)"), CondEq, 5));
	EXPECT_TRUE(firstEntryIs<QueryArithmeticEntry>(Query::FromJSON(Query{"ns"}.Where(FlatArrayLen("arr"), CondEq, 5).GetJSON())));
	EXPECT_TRUE(firstEntryIs<QueryArithmeticEntry>(Query::FromJSON(Query{"ns"}.Where("a", CondGt, Now{}).GetJSON())));
}

TEST_F(QueriesApi, BinaryFunctionOperandsFollowComparisonRules) {
	using reindexer::functions::FunctionVariant;
	using reindexer::functions::Now;

	Query nowOnLeft{"ns"};
	Impl(nowOnLeft).AddCondition<reindexer::QueryFunctionEntry>(OpAnd, FunctionVariant{Now{}}, CondGt, VariantArray{Variant{5}});
	EXPECT_EQ(binaryRoundTrip(nowOnLeft), Query::FromSQL("SELECT * FROM ns WHERE now(sec) > 5"));
}

TEST_F(QueriesApi, ComparisonErrors) {
	using reindexer::expressions::ArithmeticExpression;
	using reindexer::functions::FunctionVariant;
	using reindexer::functions::Serial;

	const auto errorOf = [](const auto& build) {
		try {
			std::ignore = build();
		} catch (const Error& err) {
			return err;
		}
		return Error{};
	};
	const std::pair<std::string_view, std::string_view> sqlErrors[]{
		{"SELECT * FROM ns WHERE 5 RANGE a+1",
		 "Condition RANGE with a value on the left side requires two values, a subquery or a field on the right side, line: 1 column: 25 "
		 "30"},
		{"SELECT * FROM ns WHERE 5 RANGE now()",
		 "Condition RANGE with a value on the left side requires two values, a subquery or a field on the right side, line: 1 column: 25 "
		 "30"},
		{"SELECT * FROM ns WHERE a RANGE b+1",
		 "Condition RANGE with a field on the left side requires two values, a subquery or a field on the right side"
		 ", line: 1 column: 25 30"},
		{"SELECT * FROM ns WHERE a+1 RANGE now()",
		 "Condition RANGE with an expression on the left side requires two values, a subquery or a field on the right side, line: 1 "
		 "column: 27 32"},
		{"SELECT * FROM ns WHERE flat_array_len(arr) RANGE now()",
		 "Condition RANGE with an expression on the left side requires two values, a subquery or a field on the right side, line: 1 "
		 "column: 43 48"},
		{"SELECT * FROM ns WHERE (SELECT id FROM ns2) RANGE now()",
		 "Condition RANGE with a subquery on the left side requires two values or a field on the right side, line: 1 column: 44 49"},
		{"SELECT * FROM ns WHERE flat_array_len(arr) LIKE a",
		 "Condition LIKE is not supported by arithmetic expressions in WHERE, line: 1 column: 43 47"},
		{"SELECT * FROM ns WHERE flat_array_len(arr) LIKE now()",
		 "Condition LIKE is not supported by arithmetic expressions in WHERE, line: 1 column: 43 47"},
		{"SELECT * FROM ns WHERE a LIKE b+1", "Condition LIKE is not supported by arithmetic expressions in WHERE, line: 1 column: 25 29"},
	};
	for (const auto& [sql, message] : sqlErrors) {
		const auto err = errorOf([&] { return Query::FromSQL(sql); });
		EXPECT_EQ(err.code(), errParseSQL) << sql;
		EXPECT_EQ(err.whatStr(), message) << sql;
	}
	const auto sub = [] { return Query{"ns2"}.Select("id"); };
	const std::pair<std::function<Query()>, std::string_view> apiErrors[]{
		{[&] { return Query{"ns"}.Where(ArithmeticExpression("5"), CondLike, sub()); },
		 "Condition LIKE is not supported with value on the left side"},
		{[&] { return Query{"ns"}.Where(sub(), CondRange, ArithmeticExpression("a+1")); },
		 "Condition RANGE with a subquery on the left side requires two values or a field on the right side"},
		{[] { return Query{"ns"}.Where(FunctionVariant{Serial{"a"}}, CondEq, 5); },
		 "Function 'serial' is not supported as left expression"},
		{[&] { return Query{"ns"}.Where(FunctionVariant{Serial{"a"}}, CondEq, sub()); },
		 "Function 'serial' is not supported as left expression"},
		{[] { return Query{"ns"}.Where("a", CondEq, FunctionVariant{Serial{"b"}}); },
		 "Function 'serial' is not supported as right expression"},
		{[&] { return Query{"ns"}.Where(sub(), CondEq, FunctionVariant{Serial{"a"}}); },
		 "Function 'serial' is not supported as right expression"},
		{[&] { return Query{"ns"}.Where(sub(), CondAllSet, FunctionVariant{Serial{"a"}}); },
		 "Function 'serial' is not supported as right expression"},
		{[&] {
			 Query query{"ns"}, left = sub(), right = sub();
			 Impl(query).AddComparison(OpAnd, reindexer::comparison::SubQuery{&left}, CondEq, reindexer::comparison::SubQuery{&right});
			 return query;
		 },
		 "Comparison of two subqueries is not supported"},
	};
	for (const auto& [build, message] : apiErrors) {
		EXPECT_EQ(errorOf(build).whatStr(), message);
	}
}

TEST_F(QueriesApi, ArithmeticExpressionTextFromAst) {
	using reindexer::expressions::ArithmeticExpression;
	const std::pair<std::string_view, std::string_view> cases[]{
		{"a + b * c", "a+b*c"},
		{"(a + b) * c", "(a+b)*c"},
		{"a*(b+c)", "a*(b+c)"},
		{"((a)) - (b - c)", "a-(b-c)"},
		{"(a - b) - c", "a-b-c"},
		{"a / (b * c)", "a/(b*c)"},
		{"(a / b) * c", "a/b*c"},
		{"-(a + b)", "-(a+b)"},
		{"(-a) * b", "-a*b"},
		{"-(a * b)", "-(a*b)"},
		{"+a - +1", "a-1"},
		{"a--b", "a-(-b)"},
		{"a - -b * c", "a-(-b*c)"},
		{"a * -b", "a*-b"},
		{"-(-a)", "-(-a)"},
		{"a - -9223372036854775808", "a-(-9223372036854775808)"},
		{"(-9223372036854775808)*2", "-9223372036854775808*2"},
		{"a*2.0", "a*2"},
		{"a*1e5", "a*1e5"},
		{"a*2.5e1", "a*25e0"},
		{"a*0.1", "a*0.1"},
		{"a+1.5e-7", "a+1.5e-07"},
		{"a+1e400", "a+1e999"},
		{"id + 1", "id+1"},
		{R"("id" + 1)", R"("id"+1)"},
		{R"("true"+"Select"*not)", R"("true"+"Select"*"not")"},
		{R"(flat_array_len(arr) + flat_array_len("arr")*flat_array_len("a+b"))",
		 R"(flat_array_len(arr)+flat_array_len("arr")*flat_array_len("a+b"))"},
		{"flat_array_len(equal_position)-1", R"(flat_array_len("equal_position")-1)"},
		{"now(msec) - ts", "now(msec)-ts"},
		{"NOW() / 60", "now()/60"},
	};
	for (const auto& [source, text] : cases) {
		try {
			const ArithmeticExpression expression{source};
			EXPECT_EQ(expression.Dump(), text) << source;
			const ArithmeticExpression parsed{text};
			EXPECT_EQ(parsed.Dump(), text) << source;
			EXPECT_EQ(parsed, expression) << source;

			for (const Query& query : {Query{"ns"}.Where(ArithmeticExpression{source}, CondGt, 0),
									   Query{"ns"}.Where(Query{"other"}.Select("id"), CondLt, ArithmeticExpression{source})}) {
				const auto sql = query.GetSQL();
				EXPECT_THAT(sql, ::testing::HasSubstr(text));
				EXPECT_EQ(Query::FromSQL(sql), query) << sql;
				EXPECT_EQ(Query::FromJSON(query.GetJSON()), query) << query.GetJSON();
			}
		} catch (const std::exception& err) {
			ADD_FAILURE() << source << ": " << err.what();
		}
	}
	EXPECT_NE(ArithmeticExpression("a-(b-c)"), ArithmeticExpression("a-b-c"));
	EXPECT_NE(ArithmeticExpression("a/(b*c)"), ArithmeticExpression("a/b*c"));
	EXPECT_NE(ArithmeticExpression("a*1e5"), ArithmeticExpression("a*100000"));
}

TEST_F(QueriesApi, UnquotedFieldNamesAreParsedDifferently) {
	using reindexer::expressions::ArithmeticExpression;
	const auto parseError = [](auto&& parse) -> std::string {
		try {
			std::ignore = parse();
		} catch (const std::exception& err) {
			return err.what();
		}
		return {};
	};
	EXPECT_NE(Query::FromSQL("SELECT * FROM ns WHERE a*b = 1"), Query{"ns"}.Where("a*b", CondEq, 1));
	EXPECT_NE(Query::FromSQL("SELECT * FROM ns WHERE id = true"), Query{"ns"}.WhereBetweenFields("id", CondEq, "true"));
	EXPECT_NE(Query::FromSQL("SELECT * FROM ns WHERE id = 123"), Query{"ns"}.WhereBetweenFields("id", CondEq, "123"));
	EXPECT_NE(Query::FromSQL("SELECT * FROM ns WHERE true = 1"), Query{"ns"}.Where("true", CondEq, 1));
	EXPECT_THAT(parseError([] { return Query::FromSQL("SELECT * FROM ns WHERE flat_array_len(true) = 1"); }),
				::testing::HasSubstr("Unexpected argument type in expression function"));
	EXPECT_THAT(
		parseError([] {
			return Query::FromJSON(
				R"json({"namespace":"ns","filters":[{"op":"AND","cond":"EQ","left_expression":{"type":"expression","value":"flat_array_len(a+b)"},"right_expression":{"type":"values","value":2}}]})json");
		}),
		::testing::HasSubstr("Unexpected argument type in expression function"));
	EXPECT_FALSE(parseError([] { return Query::FromSQL("SELECT * FROM ns WHERE a--b > 0"); }).empty());
}

TEST_F(QueriesApi, QuotedFieldNamesInSql) {
	using reindexer::functions::FlatArrayLen;
	for (std::string_view name : {"-1", ".a", "+x", "a/b", "a b", "(a)", "a--b", "[1, 2]", "{abc}", "id = 1 OR x", "имя", "#pk "}) {
		const auto query = Query{"ns"}.Where(std::string{name}, CondEq, 1);
		const auto sql = query.GetSQL();
		EXPECT_EQ(sql, fmt::format(R"(SELECT * FROM ns WHERE "{}" = 1)", name));
		EXPECT_EQ(Query::FromSQL(sql), query) << sql;
		EXPECT_EQ(Query::FromJSON(query.GetJSON()), query) << query.GetJSON();
		const auto function = Query{"ns"}.Where(FlatArrayLen(std::string{name}), CondEq, 1);
		EXPECT_EQ(function.GetSQL(), fmt::format(R"(SELECT * FROM ns WHERE flat_array_len("{}") = 1)", name));
		EXPECT_EQ(Query::FromSQL(function.GetSQL()), function) << function.GetSQL();
	}
	const auto expression = Query::FromSQL(R"(SELECT * FROM ns WHERE "a b" + "имя" > 1)");
	EXPECT_EQ(Query::FromSQL(expression.GetSQL()), expression) << expression.GetSQL();
	EXPECT_THAT(expression.GetSQL(), ::testing::AllOf(::testing::HasSubstr(R"("a b")"), ::testing::HasSubstr(R"("имя")")));

	constexpr std::string_view kNs = "quoted_field_names_ns";
	rt.OpenNamespace(kNs);
	DefineNamespaceDataset(
		kNs, {IndexDeclaration{kFieldNameId, "hash", "int", IndexOpts().PK(), 0}, IndexDeclaration{"-1", "hash", "int", IndexOpts(), 0}});
	rt.UpsertJSON(kNs, R"json({"id":1,"-1":5,"a b":5,"(a)":5,"a/b":5,"{abc}":5,"имя":5,"#pk1":5,"#pk ":5})json");
	rt.UpsertJSON(kNs, R"json({"id":2,"-1":6,"a b":6,"(a)":6,"a/b":6,"{abc}":6,"имя":6,"#pk1":6,"#pk ":6})json");
	const auto selectIds = [this](auto&& select) {
		QueryResults qr;
		const auto err = select(qr);
		EXPECT_TRUE(err.ok()) << err.what();
		std::vector<int> ids;
		for (auto it : qr) {
			ids.push_back(it.GetItem()[kFieldNameId].As<int>());
		}
		return ids;
	};
	for (std::string_view where : {R"("-1" = 6)", R"("a b" = 6)", R"x("(a)" = 6)x", R"("a/b" = 6)", R"("{abc}" = 6)", R"("имя" = 6)",
								   R"("a b" + "имя" = 12)", "#pk1 = 6", R"("#pk1" = 6)", R"("#pk " = 6)"}) {
		const auto sql = fmt::format("SELECT * FROM {} WHERE {}", kNs, where);
		EXPECT_EQ(selectIds([&](QueryResults& qr) { return rt.reindexer->ExecSQL(sql, qr); }), std::vector<int>{2}) << sql;
		const auto dsl = Query::FromSQL(sql).GetJSON();
		EXPECT_EQ(selectIds([&](QueryResults& qr) { return rt.reindexer->Select(Query::FromJSON(dsl), qr); }), std::vector<int>{2}) << dsl;
	}
}

TEST_F(QueriesApi, FieldNamesOutsideWhereRoundTrip) {
	const auto check = [](const std::string& name, const std::string& printed) {
		const std::pair<Query, std::string> selects[]{
			{Query{"ns"}.Select(name), fmt::format("SELECT {} FROM ns", printed)},
			{Query{"ns"}.Select("id", name), fmt::format("SELECT id, {} FROM ns", printed)},
			{Query{"ns"}.Aggregate(AggMax, {name}), fmt::format("SELECT max({}) FROM ns", printed)},
			{Query{"ns"}.Distinct(name), fmt::format("SELECT distinct({}), * FROM ns", printed)},
		};
		for (const auto& [query, sql] : selects) {
			EXPECT_EQ(query.GetSQL(), sql);
			EXPECT_EQ(Query::FromSQL(sql), query) << sql;
			EXPECT_EQ(Query::FromJSON(query.GetJSON()), query) << query.GetJSON();
		}
		const std::pair<Query, std::string> updates[]{
			{Query{"ns"}.Set(name, 1), fmt::format("UPDATE ns SET {} = 1", printed)},
			{Query{"ns"}.Drop(name), fmt::format("UPDATE ns DROP {}", printed)},
		};
		for (const auto& [query, sql] : updates) {
			EXPECT_EQ(query.GetSQL(), sql);
			EXPECT_EQ(Query::FromSQL(sql).GetSQL(), sql);
		}
	};
	for (std::string_view name : {"true", "True", "not", "select", "Select", "123", "a+b", "a-b", "a*b", "A+B", "-1", ".a", "a b", "(a)"}) {
		check(std::string{name}, fmt::format(R"("{}")", name));
	}
	for (std::string_view name : {"id", "nested.field", "arr[*]", "arr[0]", "empty", "and", "MixedCase", "Nested.Field"}) {
		check(std::string{name}, std::string{name});
	}
	EXPECT_EQ(Query::FromSQL("SELECT distinct(Foo, \"Select\"), * FROM ns"), Query{"ns"}.Distinct("Foo", "Select"));
	EXPECT_EQ(Query{"ns"}.Select("*", "vectors()").GetSQL(), "SELECT *, vectors() FROM ns");

	const auto joinOn = [](const std::string& left, const std::string& right) {
		return Query{"ns"}.Join(InnerJoin, Query{"other"}, OpAnd, left, CondEq, right);
	};
	const auto checkJoin = [&](const std::string& name, const std::string& leftSide, const std::string& rightSide) {
		const std::pair<Query, std::string> joins[]{
			{joinOn(name, "id"), fmt::format("SELECT * FROM ns WHERE INNER JOIN other ON {} = other.id", leftSide)},
			{joinOn("id", name), fmt::format("SELECT * FROM ns WHERE INNER JOIN other ON ns.id = {}", rightSide)},
		};
		for (const auto& [query, sql] : joins) {
			EXPECT_EQ(query.GetSQL(), sql);
			EXPECT_EQ(Query::FromSQL(sql), query) << sql;
			EXPECT_EQ(Query::FromJSON(query.GetJSON()), query) << query.GetJSON();
		}
		const auto reversed = fmt::format("SELECT * FROM ns WHERE INNER JOIN other ON {} = {}", rightSide, leftSide);
		EXPECT_EQ(Query::FromSQL(reversed).GetSQL(), reversed);
	};
	for (std::string_view name : {"a+b", "a-b", "a*b", "-1", "a b", "(a)"}) {
		checkJoin(std::string{name}, fmt::format(R"("ns.{}")", name), fmt::format(R"("other.{}")", name));
	}
	for (std::string_view name : {"id", "true", "not", "123", "nested.field", "arr[0]"}) {
		checkJoin(std::string{name}, fmt::format("ns.{}", name), fmt::format("other.{}", name));
	}
	EXPECT_THROW(std::ignore = Query::FromSQL("SELECT * FROM ns WHERE INNER JOIN other ON ns.a+b = other.id"), Error);
}

TEST_F(QueriesApi, AggregationsKeepFieldNameCase) {
	constexpr std::string_view kNs = "agg_field_case_ns";
	rt.OpenNamespace(kNs);
	DefineNamespaceDataset(kNs, {IndexDeclaration{kFieldNameId, "hash", "int", IndexOpts().PK(), 0},
								 IndexDeclaration{kFieldNameAge, "tree", "int", IndexOpts(), 0}});
	rt.UpsertJSON(kNs, R"json({"id":1,"age":5,"Foo":10,"Select":20})json");
	rt.UpsertJSON(kNs, R"json({"id":2,"age":7,"Foo":30,"Select":40})json");
	const auto maxOf = [&](std::string_view field) {
		QueryResults qr;
		const auto err = rt.reindexer->ExecSQL(fmt::format("SELECT MAX({}) FROM {}", field, kNs), qr);
		EXPECT_TRUE(err.ok()) << field << ": " << err.what();
		return err.ok() && !qr.GetAggregationResults().empty() ? qr.GetAggregationResults()[0].GetValueOrZero() : -1.0;
	};
	EXPECT_EQ(maxOf("Foo"), 30.0);
	EXPECT_EQ(maxOf(R"("Select")"), 40.0);
	EXPECT_EQ(maxOf("age"), 7.0);
	EXPECT_EQ(maxOf("AGE"), 7.0);
	EXPECT_EQ(maxOf("Age"), 7.0);
	EXPECT_EQ(maxOf(R"("AGE")"), 7.0);
	EXPECT_EQ(maxOf(R"("Age")"), 7.0);
}

TEST_F(QueriesApi, KeywordAndDigitFieldNamesInSql) {
	constexpr std::string_view kNs = "keyword_fields_ns";
	constexpr std::string_view kOther = "keyword_fields_other";
	rt.OpenNamespace(kNs);
	rt.OpenNamespace(kOther);
	for (const std::string_view ns : {kNs, kOther}) {
		DefineNamespaceDataset(ns, {IndexDeclaration{kFieldNameId, "hash", "int", IndexOpts().PK(), 0}});
	}
	rt.UpsertJSON(
		kNs,
		R"json({"id":1,"and":1,"or":1,"not":1,"empty":2,"join":5,"merge":5,"order":2,"flat_array_len":[1],"0x1A":0,"123a":1,"1":1})json");
	rt.UpsertJSON(
		kNs,
		R"json({"id":2,"and":3,"or":4,"not":4,"empty":1,"join":1,"merge":2,"order":1,"flat_array_len":[1,2],"0x1A":1,"123a":5,"1":7})json");
	rt.UpsertJSON(
		kNs,
		R"json({"id":3,"and":3,"or":2,"not":3,"empty":3,"join":7,"merge":8,"order":3,"flat_array_len":[1,2,4],"0x1A":2,"123a":3,"1":3})json");
	rt.UpsertJSON(kOther, R"json({"id":1})json");
	rt.UpsertJSON(kOther, R"json({"id":2})json");

	const auto select = [&](const Query& query, bool ordered) {
		QueryResults qr;
		const auto err = rt.reindexer->Select(query, qr);
		EXPECT_TRUE(err.ok()) << err.what();
		std::vector<int> ids;
		for (auto it : qr) {
			ids.push_back(it.GetItem()[kFieldNameId].As<int>());
		}
		if (!ordered) {
			std::ranges::sort(ids);
		}
		return ids;
	};
	struct [[nodiscard]] Case {
		std::string_view clause;
		std::vector<int> ids;
		bool ordered{false};
	};
	const Case cases[]{
		{"where 0x1A = 0", {1}},
		{"where id = 123a", {1, 3}},
		{R"(where id = "1")", {1, 3}},
		{"where id = and and and = id", {1, 3}},
		{"where id = and and not and = or", {3}},
		{"where and = or", {1}},
		{"where or = and", {1}},
		{"where id = not", {1, 3}},
		{"where id IN not", {1, 3}},
		{"where id+0 = not", {1, 3}},
		{"where (select id from {other}) = not", {1}},
		{"where (select id from {other}) = empty", {1, 2}},
		{"where empty = (select id from {other})", {1, 2}},
		{"where flat_array_len(flat_array_len) = flat_array_len", {1, 2}},
		{"order by order", {2, 1, 3}, true},
		{"order by not", {1, 3, 2}, true},
		{"order by field (not, 4)", {2, 1, 3}, true},
		{"where join = merge merge (select * from {ns} where join = merge) join (select * from {ns}) on {ns}.join={ns}.merge", {1}},
	};
	for (const auto& [clause, ids, ordered] : cases) {
		const auto sql =
			fmt::format("select * from {} {}", kNs, fmt::format(fmt::runtime(clause), fmt::arg("ns", kNs), fmt::arg("other", kOther)));
		SCOPED_TRACE(sql);
		Query query;
		try {
			query = Query::FromSQL(sql);
		} catch (const std::exception& err) {
			ADD_FAILURE() << err.what();
			continue;
		}
		EXPECT_EQ(select(query, ordered), ids);
		EXPECT_EQ(select(Query::FromSQL(query.GetSQL()), ordered), ids) << query.GetSQL();
		EXPECT_EQ(select(Query::FromJSON(query.GetJSON()), ordered), ids) << query.GetJSON();
	}
}

TEST_F(QueriesApi, ArithmeticOperandsAreNormalizedLikeSql) {
	using reindexer::expressions::ArithmeticExpression;
	using reindexer::functions::FlatArrayLen;
	const auto sub = [] { return Query{"ns2"}.Select("id"); };
	const std::pair<Query, Query> cases[]{
		{Query{"ns"}.Where(ArithmeticExpression("age"), CondGt, sub()), Query{"ns"}.Where("age", CondGt, sub())},
		{Query{"ns"}.Where(ArithmeticExpression("(age)"), CondRange, sub()), Query{"ns"}.Where("age", CondRange, sub())},
		{Query{"ns"}.Where(sub(), CondGt, ArithmeticExpression("(age)")), Query{"ns"}.Where(sub(), CondGt, ArithmeticExpression("age"))},
		{Query{"ns"}.Where(sub(), CondSet, ArithmeticExpression(R"(("select"))")),
		 Query{"ns"}.Where(sub(), CondSet, ArithmeticExpression(R"("select")"))},
		{Query{"ns"}.Where(ArithmeticExpression("5"), CondGt, sub()), Query{"ns"}.Where(sub(), CondLt, 5)},
		{Query{"ns"}.Where(ArithmeticExpression("-5"), CondLe, sub()), Query{"ns"}.Where(sub(), CondGe, -5)},
		{Query{"ns"}.Where(sub(), CondAllSet, ArithmeticExpression("(-2.5)")), Query{"ns"}.Where(sub(), CondAllSet, -2.5)},
	};
	for (const auto& [query, expected] : cases) {
		EXPECT_EQ(query, expected) << query.GetSQL() << " vs " << expected.GetSQL();
		EXPECT_EQ(Query::FromSQL(query.GetSQL()), query) << query.GetSQL();
		EXPECT_EQ(Query::FromJSON(query.GetJSON()), query) << query.GetJSON();
	}
	for (const Query& query :
		 {Query{"ns"}.Where(ArithmeticExpression("2*3"), CondGt, sub()), Query{"ns"}.Where(sub(), CondLt, ArithmeticExpression("-(1+2)")),
		  Query{"ns"}.Where(sub(), CondLt, ArithmeticExpression("now()-60"))}) {
		EXPECT_TRUE(Impl(query).Entries().Is<reindexer::SubQueryArithmeticEntry>(0)) << query.GetSQL();
		EXPECT_EQ(Query::FromSQL(query.GetSQL()), query) << query.GetSQL();
		EXPECT_EQ(Query::FromJSON(query.GetJSON()), query) << query.GetJSON();
	}
	const std::pair<std::string_view, Query> sqlCases[]{
		{"SELECT * FROM ns WHERE (SELECT id FROM ns2) > age", Query{"ns"}.Where(sub(), CondGt, ArithmeticExpression("age"))},
		{"SELECT * FROM ns WHERE (SELECT id FROM ns2) <= (age)", Query{"ns"}.Where(sub(), CondLe, ArithmeticExpression("age"))},
		{R"(SELECT * FROM ns WHERE (SELECT id FROM ns2) = "order")", Query{"ns"}.Where(sub(), CondEq, ArithmeticExpression(R"("order")"))},
	};
	for (const auto& [sql, expected] : sqlCases) {
		EXPECT_EQ(Query::FromSQL(sql), expected) << sql;
	}

	EXPECT_EQ(Query{"ns"}.Where(sub(), CondRange, ArithmeticExpression("age")).GetSQL(),
			  "SELECT * FROM ns WHERE (SELECT id FROM ns2) RANGE age");
	EXPECT_EQ(Query::FromSQL("SELECT * FROM ns WHERE (SELECT id FROM ns2) RANGE age"),
			  Query{"ns"}.Where(sub(), CondRange, ArithmeticExpression("age")));

	const auto expectError = [](auto&& build, std::string_view message) {
		try {
			std::ignore = build();
			ADD_FAILURE() << "Expected error: " << message;
		} catch (const Error& err) {
			EXPECT_THAT(err.what(), ::testing::HasSubstr(message));
		}
	};
	const auto dslSubqueryField = [](std::string_view cond) {
		return Query::FromJSON(fmt::format(
			R"j({{"namespace":"ns","filters":[{{"cond":"{}","subquery":{{"namespace":"ns2","select_filter":["id"]}},"right_expression":{{"type":"field","value":"age"}}}}]}})j",
			cond));
	};
	EXPECT_EQ(dslSubqueryField("GT"), Query{"ns"}.Where(sub(), CondGt, ArithmeticExpression("age")));
	using SubQueryFieldType = reindexer::SubQueryFieldEntry::SubQueryType;
	const std::tuple<CondType, SubQueryFieldType, std::string_view> subqueryFieldCases[]{
		{CondEq, SubQueryFieldType::Right, "SELECT * FROM ns WHERE age = (SELECT id FROM ns2)"},
		{CondLt, SubQueryFieldType::Right, "SELECT * FROM ns WHERE age > (SELECT id FROM ns2)"},
		{CondAllSet, SubQueryFieldType::Left, "SELECT * FROM ns WHERE (SELECT id FROM ns2) ALLSET age"},
		{CondRange, SubQueryFieldType::Left, "SELECT * FROM ns WHERE (SELECT id FROM ns2) RANGE age"},
	};
	for (const auto& [cond, subqueryType, sql] : subqueryFieldCases) {
		const Query query = Query{"ns"}.Where(sub(), cond, ArithmeticExpression("age"));
		ASSERT_TRUE(Impl(query).Entries().Is<reindexer::SubQueryFieldEntry>(0)) << query.GetSQL();
		EXPECT_EQ(Impl(query).Entries().Get<reindexer::SubQueryFieldEntry>(0).GetSubqueryType(), subqueryType) << query.GetSQL();
		EXPECT_EQ(query.GetSQL(), sql);
		EXPECT_EQ(Query::FromSQL(query.GetSQL()), query) << query.GetSQL();
		EXPECT_EQ(Query::FromJSON(query.GetJSON()), query) << query.GetJSON();
	}
	const Query subqueryAllSetField = Query{"ns"}.Where(sub(), CondAllSet, ArithmeticExpression("age"));
	EXPECT_TRUE(Impl(subqueryAllSetField).Entries().Is<reindexer::SubQueryFieldEntry>(0));
	EXPECT_EQ(Query::FromSQL("SELECT * FROM ns WHERE (SELECT id FROM ns2) ALLSET age"), subqueryAllSetField);
	EXPECT_EQ(dslSubqueryField("ALLSET"), subqueryAllSetField);
	EXPECT_EQ(Query::FromJSON(subqueryAllSetField.GetJSON()), subqueryAllSetField);
	EXPECT_EQ(subqueryAllSetField.GetSQL(), "SELECT * FROM ns WHERE (SELECT id FROM ns2) ALLSET age");
	expectError([&] { return Query{"ns"}.Where("age", CondDWithin, sub()); }, "DWithin between field and subquery");
	expectError([&] { return Query{"ns"}.Where(sub(), CondDWithin, ArithmeticExpression("age")); }, "DWithin between subquery and field");
	expectError([&] { return Query{"ns"}.Where(VariantArray{Variant{1}}, CondDWithin, sub()); }, "DWithin between values and subquery");
	expectError([&] { return Query{"ns"}.Where(FlatArrayLen("a"), CondDWithin, sub()); },
				"Condition DWITHIN is not supported by arithmetic expressions in WHERE");
	expectError([&] { return Query{"ns"}.Where(Query{"ns2"}.Select("id"), CondDWithin, reindexer::functions::Now()); },
				"DWithin between subquery and function");
	expectError([&] { return Query{"ns"}.Where(sub(), CondRange, ArithmeticExpression("age+1")); },
				"Condition RANGE with a subquery on the left side requires two values or a field on the right side");
}

TEST_F(QueriesApi, DslGenerateParse) {
	using namespace std::string_literals;
	enum [[nodiscard]] Direction { PARSE = 1, GEN = 2, BOTH = PARSE | GEN };
	struct {
		std::string dsl;
		std::variant<Query, Error> expected;
		Direction direction = BOTH;
	} cases[]{{fmt::format(
				   R"({{
   "namespace": "{}",
   "limit": -1,
   "offset": 0,
   "req_total": "disabled",
   "explain": false,
   "type": "select",
   "select_with_rank": false,
   "select_filter": [],
   "select_functions": [],
   "sort": [
	  {{
		 "field": "rank(ft, 2.0) + 5",
		 "desc": false
	  }}
   ],
   "filters": [
	  {{
		 "op": "and",
		 "cond": "eq",
		 "left_expression": {{
			"type": "field",
			"value": "ft"
		 }},
		 "right_expression": {{
			"type": "values",
			"value": "text"
		 }}
	  }}
   ],
   "merge_queries": [],
   "aggregations": []
}})",
				   geomNs),
			   Query{geomNs}.Where("ft", CondEq, "text").Sort("rank(ft, 2.0) + 5", SortOrder::Asc)},
			  {fmt::format(
				   R"({{
   "namespace": "{}",
   "limit": -1,
   "offset": 0,
   "req_total": "disabled",
   "explain": false,
   "type": "select",
   "select_with_rank": false,
   "select_filter": [],
   "select_functions": [],
   "sort": [],
   "filters": [
	  {{
		 "op": "and",
		 "cond": "dwithin",
		 "left_expression": {{
			"type": "field",
			"value": "{}"
		 }},
		 "right_expression": {{
			"type": "values",
			"value": [
			   [
				  -9.2,
				  -0.145
			   ],
			   0.581
			]
		 }}
	  }}
   ],
   "merge_queries": [],
   "aggregations": []
}})",
				   geomNs, kFieldNamePointLinearRTree),
			   Query{geomNs}.DWithin(kFieldNamePointLinearRTree, reindexer::Point{-9.2, -0.145}, 0.581)},
			  {fmt::format(
				   R"({{
   "namespace": "{}",
   "limit": -1,
   "offset": 0,
   "req_total": "disabled",
   "explain": false,
   "type": "select",
   "select_with_rank": false,
   "select_filter": [],
   "select_functions": [],
   "sort": [],
   "filters": [
	  {{
		 "op": "and",
		 "cond": "gt",
		 "left_expression": {{
			"type": "field",
			"value": "{}"
		 }},
		 "right_expression": {{
			"type": "field",
			"value": "{}"
		 }}
	  }}
   ],
   "merge_queries": [],
   "aggregations": []
}})",
				   default_namespace, kFieldNameStartTime, kFieldNamePackages),
			   Query(default_namespace).WhereBetweenFields(kFieldNameStartTime, CondGt, kFieldNamePackages)},
			  {fmt::format(
				   R"({{
   "namespace": "{}",
   "limit": -1,
   "offset": 0,
   "req_total": "disabled",
   "explain": false,
   "type": "select",
   "select_with_rank": false,
   "select_filter": [],
   "select_functions": [],
   "sort": [],
   "filters": [
	  {{
		 "op": "and",
		 "cond": "gt",
		 "subquery": {{
			"namespace": "{}",
			"limit": 10,
			"offset": 10,
			"req_total": "disabled",
			"select_filter": [],
			"sort": [],
			"filters": [],
			"aggregations": [
			   {{
				  "type": "max",
				  "fields": [
					 "{}"
				  ]
			   }}
			]
		 }},
		 "value": 18
	  }}
   ],
   "merge_queries": [],
   "aggregations": []
}})",
				   default_namespace, joinNs, kFieldNameAge),
			   Query(default_namespace).Where(Query(joinNs).Aggregate(AggMax, {kFieldNameAge}).Limit(10).Offset(10), CondGt, {18})},
			  {fmt::format(
				   R"({{
   "namespace": "{}",
   "limit": -1,
   "offset": 0,
   "req_total": "disabled",
   "explain": false,
   "type": "select",
   "select_with_rank": false,
   "select_filter": [],
   "select_functions": [],
   "sort": [],
   "filters": [
	  {{
		 "op": "and",
		 "cond": "any",
		 "subquery": {{
			"namespace": "{}",
			"limit": 0,
			"offset": 0,
			"req_total": "disabled",
			"select_filter": [],
			"sort": [],
			"filters": [
			   {{
				  "op": "and",
				  "cond": "eq",
				  "left_expression": {{
					 "type": "field",
					 "value": "{}"
				  }},
				  "right_expression": {{
					 "type": "values",
					 "value": 1
				  }}
			   }}
			],
			"aggregations": []
		 }}
	  }}
   ],
   "merge_queries": [],
   "aggregations": []
}})",
				   default_namespace, joinNs, kFieldNameId),
			   Query(default_namespace).Where(Query(joinNs).Where(kFieldNameId, CondEq, 1), CondAny, VariantArray{})},
			  {fmt::format(
				   R"({{
   "namespace": "{}",
   "limit": -1,
   "offset": 0,
   "req_total": "disabled",
   "explain": false,
   "type": "select",
   "select_with_rank": false,
   "select_filter": [],
   "select_functions": [],
   "sort": [],
   "filters": [
	  {{
		 "op": "and",
		 "cond": "eq",
		 "left_expression": {{
			"type": "field",
			"value": "{}"
		 }},
		 "subquery": {{
			"namespace": "{}",
			"limit": -1,
			"offset": 0,
			"req_total": "disabled",
			"select_filter": [
			   "{}"
			],
			"sort": [],
			"filters": [
			   {{
				  "op": "and",
				  "cond": "set",
				  "left_expression": {{
					 "type": "field",
					 "value": "{}"
				  }},
				  "right_expression": {{
					 "type": "values",
					 "value": [
						1,
						10,
						100
					 ]
				  }}
			   }}
			],
			"aggregations": []
		 }}
	  }}
   ],
   "merge_queries": [],
   "aggregations": []
}})",
				   default_namespace, kFieldNameName, joinNs, kFieldNameName, kFieldNameId),
			   Query(default_namespace)
				   .Where(kFieldNameName, CondEq, Query(joinNs).Select(kFieldNameName).Where(kFieldNameId, CondSet, {1, 10, 100}))},
			  {fmt::format(
				   R"({{
   "namespace": "{}",
   "limit": -1,
   "offset": 0,
   "req_total": "disabled",
   "explain": false,
   "type": "select",
   "select_with_rank": false,
   "select_filter": [],
   "select_functions": [],
   "sort": [],
   "filters": [
	  {{
		 "op": "and",
		 "cond": "gt",
		 "left_expression": {{
			"type": "field",
			"value": "{}"
		 }},
		 "subquery": {{
			"namespace": "{}",
			"limit": -1,
			"offset": 0,
			"req_total": "disabled",
			"select_filter": [],
			"sort": [],
			"filters": [],
			"aggregations": [
			   {{
				  "type": "avg",
				  "fields": [
					 "{}"
				  ]
			   }}
			]
		 }}
	  }}
   ],
   "merge_queries": [],
   "aggregations": []
}})",
				   default_namespace, kFieldNameId, joinNs, kFieldNameId),
			   Query(default_namespace).Where(kFieldNameId, CondGt, Query(joinNs).Aggregate(AggAvg, {kFieldNameId}))},
			  {fmt::format(
				   R"({{
   "namespace": "{}",
   "limit": -1,
   "offset": 0,
   "req_total": "disabled",
   "explain": false,
   "type": "select",
   "select_with_rank": false,
   "select_filter": [],
   "select_functions": [],
   "sort": [],
   "filters": [
	  {{
		 "op": "and",
		 "cond": "gt",
		 "left_expression": {{
			"type": "field",
			"value": "{}"
		 }},
		 "subquery": {{
			"namespace": "{}",
			"limit": 0,
			"offset": 0,
			"req_total": "enabled",
			"select_filter": [],
			"sort": [],
			"filters": [],
			"aggregations": []
		 }}
	  }}
   ],
   "merge_queries": [],
   "aggregations": []
}})",
				   default_namespace, kFieldNameId, joinNs, kFieldNameId),
			   Query(default_namespace).Where(kFieldNameId, CondGt, Query(joinNs).ReqTotal())}};
	auto jsonPrettyPrint = [](const std::string_view& json) {
		reindexer::WrSerializer ser;
		reindexer::prettyPrintJSON(std::string_view(json), ser, 3);
		return std::string{ser.Slice()};
	};
	for (const auto& [dsl, expected, direction] : cases) {
		if (std::holds_alternative<Query>(expected)) {
			const Query& q = (std::get<Query>(expected));
			if (direction & GEN) {
				EXPECT_EQ(jsonPrettyPrint(q.GetJSON()), jsonPrettyPrint(dsl));
			}
			if (direction & PARSE) {
				try {
					auto parsed = Query::FromJSON(dsl);
					EXPECT_EQ(parsed, q) << dsl;
				} catch (const Error& err) {
					ADD_FAILURE() << "Unexpected error: " << err.what() << "\nDSL: " << dsl;
					continue;
				}
			}
		} else {
			const Error& expectedErr = std::get<Error>(expected);
			try {
				auto parsed = Query::FromJSON(dsl);
				ADD_FAILURE() << "Expected error: " << expectedErr.what() << "\nDSL: " << dsl;
			} catch (const Error& err) {
				EXPECT_STREQ(err.what(), expectedErr.what()) << "\nDSL: " << dsl;
			}
		}
	}
}

TEST_F(QueriesApi, FunctionDslTest) {
	const auto getFunction = [](const auto& function) -> const reindexer::functions::Function& {
		return std::visit([](const auto& f) -> const reindexer::functions::Function& { return f; }, function);
	};

	auto checkFunctionDsl = [&](const std::string& dsl, const reindexer::h_vector<std::string, 1>& fields, FunctionType type,
								std::string_view name, const VariantArray& args) {
		gason::JsonParser jsonParser;
		auto json = jsonParser.Parse(dsl);

		auto function = reindexer::functions::Function::FromJSON(json["function"]);
		EXPECT_EQ(getFunction(function).FieldNames(), fields);
		EXPECT_EQ(getFunction(function).Type(), type);
		EXPECT_EQ(getFunction(function).Name(), name);
		EXPECT_EQ(getFunction(function).Arguments(), args);

		reindexer::WrSerializer ser;
		reindexer::builders::JsonBuilder jsonBuilder{ser};
		getFunction(function).GetJSON(jsonBuilder);
		jsonBuilder.End();
		EXPECT_EQ(dsl, ser.Slice());
	};

	checkFunctionDsl(R"({"function":{"name":"flat_array_len","fields":["prices"]}})", {"prices"}, FunctionFlatArrayLen, "flat_array_len",
					 {});

	checkFunctionDsl(R"({"function":{"name":"now","arguments":["sec"]}})", {}, FunctionNow, "now", {Variant("sec")});
}

TEST_F(QueriesApi, ArithmeticFilterTest) {
	FillDefaultNamespace(0, 20, 0);
	UpsertArithmeticSampleItem();

	ExecuteAndVerify(
		Query(default_namespace).Where(reindexer::expressions::ArithmeticExpression("1+2*3"), CondEq, VariantArray{Variant{7}}));
	ExecuteAndVerify(
		Query(default_namespace)
			.Where(reindexer::expressions::ArithmeticExpression(std::string(kFieldNameAge) + "*2+1"), CondEq, VariantArray{Variant{21}}));
	ExecuteAndVerify(
		Query(default_namespace)
			.Where(reindexer::expressions::ArithmeticExpression(std::string(kFieldNameAge) + "+" + kFieldNameYear + "+" + kFieldNameAge),
				   CondEq, VariantArray{Variant{2030}}));
	ExecuteAndVerify(
		Query(default_namespace)
			.Where(kFieldNameAge, CondEq, reindexer::expressions::ArithmeticExpression(std::string(kFieldNameYear) + "-2000")));
	ExecuteAndVerify(Query(default_namespace)
						 .Where(reindexer::expressions::ArithmeticExpression(std::string(kFieldNameAge) + "*2"), CondEq,
								reindexer::expressions::ArithmeticExpression("(" + std::string(kFieldNameYear) + "-2000)*2")));
	ExecuteAndVerify(Query(default_namespace)
						 .Where(reindexer::expressions::ArithmeticExpression(std::string(kFieldNameAge) + "*2"), CondEq, kFieldNameYear));
	ExecuteAndVerify(
		Query(default_namespace)
			.Where(reindexer::expressions::ArithmeticExpression(std::string(kFieldNameAge) + "*2"), CondLt, VariantArray{Variant{100}}));
	ExecuteAndVerify(
		Query(default_namespace)
			.Where(reindexer::expressions::ArithmeticExpression(std::string(kFieldNameYear) + "-2000"), CondGt, VariantArray{Variant{0}}));
}

TEST_F(QueriesApi, ArithmeticTrivialExpressionsFastPathTest) {
	using reindexer::expressions::ArithmeticExpression;

	FillDefaultNamespace(0, 20, 0);
	UpsertArithmeticSampleItem();

	const auto expectIndex = [this](Query&& query) {
		QueryResults qr;
		ExecuteAndVerify(query, qr);
		EXPECT_NE(qr.GetExplainResults().find(",\"field\":\"year\","), std::string::npos) << qr.GetExplainResults();
		EXPECT_NE(qr.GetExplainResults().find(",\"method\":\"index\","), std::string::npos) << qr.GetExplainResults();
	};
	expectIndex(Query(default_namespace).Where(kFieldNameYear, CondGt, ArithmeticExpression("2000")));
	expectIndex(Query(default_namespace).Where(ArithmeticExpression("2000"), CondLt, ArithmeticExpression(kFieldNameYear)));
	expectIndex(Query(default_namespace).Where(ArithmeticExpression("2000"), CondLt, std::string{kFieldNameYear}));
	expectIndex(Query(default_namespace).Where(ArithmeticExpression(kFieldNameYear), CondGt, VariantArray{Variant{2000}}));

	const auto expectIndexNot = [this](Query&& query) {
		QueryResults qr;
		ExecuteAndVerify(query, qr);
		EXPECT_NE(qr.GetExplainResults().find("\"field\":\"not year\""), std::string::npos) << qr.GetExplainResults();
		EXPECT_NE(qr.GetExplainResults().find(",\"method\":\"index\","), std::string::npos) << qr.GetExplainResults();
	};
	expectIndexNot(Query(default_namespace).Not().Where(ArithmeticExpression(kFieldNameYear), CondGt, VariantArray{Variant{2000}}));
	expectIndexNot(Query(default_namespace)
					   .Not()
					   .OpenBracket()
					   .Where(ArithmeticExpression(kFieldNameYear), CondGt, VariantArray{Variant{2000}})
					   .CloseBracket());

	const auto expectTwoFieldsComparison = [this](Query&& query) {
		QueryResults qr;
		ExecuteAndVerify(query, qr);
		EXPECT_EQ(qr.GetExplainResults().find("\"type\":\"ArithmeticComparator\""), std::string::npos) << qr.GetExplainResults();
	};
	expectTwoFieldsComparison(Query(default_namespace).Where(ArithmeticExpression(kFieldNameAge), CondLt, std::string{kFieldNameYear}));
	expectTwoFieldsComparison(Query(default_namespace).Where(kFieldNameAge, CondLt, ArithmeticExpression(kFieldNameYear)));
	expectTwoFieldsComparison(
		Query(default_namespace).Where(ArithmeticExpression(kFieldNameAge), CondLt, ArithmeticExpression(kFieldNameYear)));
	{
		QueryResults qr;
		auto query = Query(default_namespace)
						 .Not()
						 .OpenBracket()
						 .Not()
						 .Where(ArithmeticExpression(kFieldNameYear), CondGt, VariantArray{Variant{2000}})
						 .CloseBracket();
		ExecuteAndVerify(query, qr);
		EXPECT_EQ(qr.GetExplainResults().find("\"type\":\"ArithmeticComparator\""), std::string::npos) << qr.GetExplainResults();
		EXPECT_NE(qr.GetExplainResults().find(",\"method\":\"index\","), std::string::npos) << qr.GetExplainResults();
	}
}

TEST_F(QueriesApi, ArithmeticCachedTotalTest) {
	FillDefaultNamespace(0, 20, 0);

	auto query =
		Query(default_namespace)
			.Where(reindexer::expressions::ArithmeticExpression(std::string(kFieldNameAge) + "*2"), CondGe, VariantArray{Variant{10}});
	ExecuteAndVerify(Query(query));
	const auto expectedTotal = rt.Select(query).Count();
	ASSERT_GT(expectedTotal, 0);

	for (int i = 0; i < 2; ++i) {
		QueryResults qr;
		auto cachedQuery = query;
		cachedQuery.CachedTotal().Limit(1);
		const auto err = rt.reindexer->Select(cachedQuery, qr);
		ASSERT_TRUE(err.ok()) << err.what();
		EXPECT_EQ(qr.TotalCount(), expectedTotal);
	}

	{
		auto totalQuery = query;
		totalQuery.ReqTotal().Limit(1);
		QueryResults qr;
		const auto err = rt.reindexer->Select(totalQuery, qr);
		ASSERT_TRUE(err.ok()) << err.what();
		EXPECT_EQ(qr.TotalCount(), expectedTotal);
	}
}

TEST_F(QueriesApi, ArithmeticConditionsTest) {
	FillDefaultNamespace(0, 20, 0);
	UpsertArithmeticSampleItem();

	ExecuteAndVerify(Query(default_namespace)
						 .Where(reindexer::expressions::ArithmeticExpression(std::string(kFieldNameAge) + "*2"), CondRange,
								VariantArray::Create(20, 20)));
	ExecuteAndVerify(
		Query(default_namespace)
			.Where(reindexer::expressions::ArithmeticExpression(std::string(kFieldNameAge) + "*2"), CondSet, VariantArray::Create(19, 20)));
	ExecuteAndVerify(
		Query(default_namespace)
			.Where(reindexer::expressions::ArithmeticExpression(std::string(kFieldNameAge) + "*2"), CondAllSet, VariantArray::Create(20)));
}

TEST_F(QueriesApi, ArithmeticNowIsConsistentTest) {
	FillDefaultNamespace(0, 5, 0);

	ExecuteAndVerify(
		Query(default_namespace)
			.Where(reindexer::expressions::ArithmeticExpression("now(msec)-now(sec)*1000"), CondRange, VariantArray::Create(0, 999)));
}

TEST_F(QueriesApi, ArithmeticNowMixedWithFunctionIsConsistentTest) {
	FillDefaultNamespace(0, 5, 0);

	ExecuteAndVerify(
		Query(default_namespace)
			.Where(kFieldNameStartTime, CondLt, reindexer::functions::Now(reindexer::TimeUnit::nsec))
			.Where(reindexer::expressions::ArithmeticExpression("now(msec)-now(sec)*1000"), CondRange, VariantArray::Create(0, 999)));
}

TEST_F(QueriesApi, ArithmeticBooleanTreeTest) {
	FillDefaultNamespace(0, 20, 0);
	UpsertArithmeticSampleItem();

	ExecuteAndVerify(
		Query(default_namespace)
			.Where(reindexer::expressions::ArithmeticExpression(std::string(kFieldNameAge) + "*2"), CondEq, VariantArray{Variant{20}})
			.Where(kFieldNameYear, CondEq, 2010)
			.Or()
			.Where(reindexer::expressions::ArithmeticExpression("1+1"), CondEq, VariantArray{Variant{3}}));
	ExecuteAndVerify(
		Query(default_namespace)
			.Not()
			.Where(reindexer::expressions::ArithmeticExpression(std::string(kFieldNameAge) + "*2"), CondEq, VariantArray{Variant{20}}));
	ExecuteAndVerify(
		Query(default_namespace)
			.Not()
			.OpenBracket()
			.Not()
			.Where(reindexer::expressions::ArithmeticExpression(std::string(kFieldNameAge) + "*2"), CondEq, VariantArray{Variant{20}})
			.CloseBracket());
	ExecuteAndVerify(
		Query(default_namespace)
			.OpenBracket()
			.Where(reindexer::expressions::ArithmeticExpression(std::string(kFieldNameAge) + "*2"), CondGe, VariantArray{Variant{0}})
			.Where(kFieldNameYear, CondEq, 2010)
			.CloseBracket()
			.Or()
			.Where(reindexer::expressions::ArithmeticExpression("1+1"), CondEq, VariantArray{Variant{2}}));
}

TEST_F(QueriesApi, ArithmeticEmptyAndNullFieldsTest) {
	using reindexer::expressions::ArithmeticExpression;
	const std::string kNs = "arith_empty_null_ns";
	constexpr const char* kSparse = "sparse_age";
	constexpr const char* kVal = "val";

	rt.OpenNamespace(kNs);
	DefineNamespaceDataset(kNs, {IndexDeclaration{kFieldNameId, "hash", "int", IndexOpts().PK(), 0},
								 IndexDeclaration{kFieldNameAge, "hash", "int", IndexOpts(), 0},
								 IndexDeclaration{kSparse, "hash", "int", IndexOpts().Sparse(), 0}});
	setPkFields(kNs, {kFieldNameId});
	addIndexFields(kNs, kFieldNameId, {{kFieldNameId, reindexer::KeyValueType::Int{}}});
	addIndexFields(kNs, kFieldNameAge, {{kFieldNameAge, reindexer::KeyValueType::Int{}}});
	addIndexFields(kNs, kSparse, {{kSparse, reindexer::KeyValueType::Int{}}});

	const auto upsertJson = [&](std::string_view json) {
		Item item = NewItem(kNs);
		const auto err = item.FromJSON(json);
		ASSERT_TRUE(err.ok()) << err.what() << ' ' << json;
		Upsert(kNs, item);
		saveItem(std::move(item), kNs);
	};
	upsertJson(R"json({"id":1,"age":10})json");
	upsertJson(R"json({"id":2,"age":10,"sparse_age":7})json");
	upsertJson(R"json({"id":3,"age":10,"val":null})json");
	upsertJson(R"json({"id":4,"age":10,"val":5})json");
	upsertJson(R"json({"id":5,"age":10,"sparse_age":7,"val":5})json");

	const auto executeAndExpectCount = [this](Query&& query, size_t expectedCount) {
		QueryResults qr;
		ExecuteAndVerify(query, qr);
		EXPECT_EQ(qr.Count(), expectedCount) << query.GetSQL() << '\n' << qr.GetExplainResults();
	};

	ExecuteAndVerify(Query(kNs).Where(ArithmeticExpression(std::string(kSparse) + "+1"), CondEq, VariantArray{Variant{8}}));
	ExecuteAndVerify(Query(kNs).Where(ArithmeticExpression(std::string(kSparse) + "+1"), CondRange, VariantArray::Create(0, 100)));
	ExecuteAndVerify(Query(kNs).Where(kFieldNameAge, CondAllSet, ArithmeticExpression(std::string(kSparse) + "+1")));
	{
		QueryResults qr;
		auto query = Query(kNs).Where(kFieldNameAge, CondAllSet, ArithmeticExpression(kSparse));
		ExecuteAndVerify(query, qr);
		EXPECT_EQ(qr.Count(), 0);
		EXPECT_NE(qr.GetExplainResults().find("\"type\":\"ArithmeticComparator\""), std::string::npos) << qr.GetExplainResults();
	}
	ExecuteAndVerify(Query(kNs).Not().Where(ArithmeticExpression(std::string(kSparse) + "+1"), CondGt, VariantArray{Variant{0}}));
	ExecuteAndVerify(Query(kNs).Not().Where(ArithmeticExpression(std::string(kSparse) + "+1"), CondGt, VariantArray{Variant{100}}));
	{
		QueryResults qr;
		auto query = Query(kNs).Not().Where(ArithmeticExpression(kSparse), CondEq, VariantArray{Variant{7}});
		ExecuteAndVerify(query, qr);
		EXPECT_EQ(qr.Count(), 3);
	}
	{
		QueryResults qr;
		auto query = Query(kNs).Not().OpenBracket().Where(ArithmeticExpression(kSparse), CondEq, VariantArray{Variant{7}}).CloseBracket();
		ExecuteAndVerify(query, qr);
		EXPECT_EQ(qr.Count(), 3);
	}
	{
		QueryResults qr;
		auto query =
			Query(kNs).Not().OpenBracket().Not().Where(ArithmeticExpression(kSparse), CondEq, VariantArray{Variant{7}}).CloseBracket();
		ExecuteAndVerify(query, qr);
		EXPECT_EQ(qr.Count(), 2);
		EXPECT_EQ(qr.GetExplainResults().find("\"type\":\"ArithmeticComparator\""), std::string::npos) << qr.GetExplainResults();
	}
	ExecuteAndVerify(Query(kNs)
						 .Not()
						 .OpenBracket()
						 .Where(ArithmeticExpression(std::string(kSparse) + "+1"), CondEq, VariantArray{Variant{8}})
						 .CloseBracket());
	ExecuteAndVerify(Query(kNs)
						 .Not()
						 .OpenBracket()
						 .Where(ArithmeticExpression(std::string(kSparse) + "+1"), CondEq, VariantArray{Variant{100}})
						 .CloseBracket());
	ExecuteAndVerify(Query(kNs)
						 .Not()
						 .OpenBracket()
						 .Not()
						 .Where(ArithmeticExpression(std::string(kSparse) + "+1"), CondEq, VariantArray{Variant{8}})
						 .CloseBracket());
	ExecuteAndVerify(Query(kNs)
						 .Not()
						 .OpenBracket()
						 .Not()
						 .Where(ArithmeticExpression(std::string(kSparse) + "+1"), CondEq, VariantArray{Variant{100}})
						 .CloseBracket());
	ExecuteAndVerify(Query(kNs).Where(ArithmeticExpression(std::string(kVal) + "+1"), CondEq, VariantArray{Variant{6}}));
	ExecuteAndVerify(Query(kNs).Not().Where(ArithmeticExpression(std::string(kVal) + "+1"), CondEq, VariantArray{Variant{6}}));
	ExecuteAndVerify(Query(kNs).Not().Where(ArithmeticExpression(std::string(kVal) + "+1"), CondEq, VariantArray{Variant{0}}));
	ExecuteAndVerify(Query(kNs).Not().Where(kVal, CondLt, ArithmeticExpression("now()")));
	ExecuteAndVerify(Query(kNs).Not().Where(ArithmeticExpression("now()"), CondLt, kVal));

	executeAndExpectCount(Query(kNs)
							  .Where(ArithmeticExpression(std::string(kSparse) + "+1"), CondEq, VariantArray{Variant{100}})
							  .Or()
							  .Where(kFieldNameAge, CondEq, Variant{10}),
						  5);
	executeAndExpectCount(Query(kNs)
							  .Where(ArithmeticExpression(std::string(kSparse) + "+1"), CondEq, VariantArray{Variant{100}})
							  .Or()
							  .Where(kFieldNameId, CondEq, Variant{999}),
						  0);
	executeAndExpectCount(Query(kNs)
							  .Not()
							  .OpenBracket()
							  .Where(ArithmeticExpression(std::string(kSparse) + "+1"), CondEq, VariantArray{Variant{100}})
							  .Or()
							  .Where(kFieldNameId, CondEq, Variant{999})
							  .CloseBracket(),
						  5);
}

TEST_F(QueriesApi, ArithmeticJoinTest) {
	FillDefaultNamespace(0, 40, 0);
	FillTestJoinNamespace(0, 40);
	ExecuteAndVerify(
		Query(default_namespace)
			.Where(reindexer::expressions::ArithmeticExpression(std::string(kFieldNameAge) + "*2"), CondGe, VariantArray{Variant{0}})
			.InnerJoin(Query(joinNs).Where(reindexer::expressions::ArithmeticExpression(std::string(kFieldNameAge) + "+1"), CondGe,
										   VariantArray{Variant{0}}),
					   kFieldNameId, CondEq, kFieldNameId));
}

TEST_F(QueriesApi, ArithmeticUpdateAndDeleteTest) {
	FillDefaultNamespace(0, 20, 0);
	UpsertArithmeticSampleItem();

	const Query filter =
		Query(default_namespace)
			.Where(reindexer::expressions::ArithmeticExpression(std::string(kFieldNameAge) + "*2"), CondEq, VariantArray{Variant{20}});
	ExecuteAndVerify(Query(filter));
	const auto matching = rt.Select(filter).Count();
	ASSERT_GE(matching, 1);

	auto updateQuery = filter;
	EXPECT_EQ(rt.Update(updateQuery.Set(kFieldNameGenre, 7)), matching);
	EXPECT_EQ(rt.Delete(Query(filter)), matching);
	EXPECT_EQ(rt.Select(filter).Count(), 0);
}

TEST_F(QueriesApi, ArithmeticNowSharedAcrossComparatorsTest) {
	FillDefaultNamespace(0, 5, 0);
	ExecuteAndVerify(Query(default_namespace)
						 .Where(reindexer::expressions::ArithmeticExpression("now(nsec)-now(nsec)"), CondEq, VariantArray{Variant{0}})
						 .Where(reindexer::expressions::ArithmeticExpression("now(nsec)"), CondEq,
								reindexer::expressions::ArithmeticExpression("now(nsec)")));
}

TEST_F(QueriesApi, ArithmeticNowSharesFunctionSnapshotTest) {
	Query query = Query(default_namespace)
					  .Where(kFieldNameStartTime, CondGt, reindexer::functions::Now(reindexer::TimeUnit::nsec))
					  .Where(reindexer::expressions::ArithmeticExpression("now(nsec)"), CondGt, VariantArray{Variant{0}});

	reindexer::functions::PrecomputedValues precomputedValues;
	std::optional<Query> queryCopy;
	reindexer::OptimizeFunctionEntries(query, queryCopy, precomputedValues);

	ASSERT_TRUE(queryCopy.has_value());
	// NOLINTBEGIN(bugprone-unchecked-optional-access) queryCopy / now snapshots checked with ASSERT_TRUE(...has_value()) above
	const auto queryCopyImpl = Impl(*queryCopy);
	ASSERT_TRUE(queryCopyImpl.ExecutionNowNsec().has_value());
	ASSERT_TRUE(precomputedValues.GetNowNsec().has_value());
	EXPECT_EQ(*queryCopyImpl.ExecutionNowNsec(), *precomputedValues.GetNowNsec());
	ASSERT_TRUE(queryCopyImpl.Entries().Is<reindexer::QueryEntry>(0));
	const auto& optimizedNow = queryCopyImpl.Entries().Get<reindexer::QueryEntry>(0).Values();
	ASSERT_EQ(optimizedNow.size(), 1);
	EXPECT_EQ(optimizedNow[0].As<int64_t>(), *queryCopyImpl.ExecutionNowNsec());
	// NOLINTEND(bugprone-unchecked-optional-access)
}

TEST_F(QueriesApi, NowAgainstSubqueryIsReplacedWithItsValue) {
	using reindexer::expressions::ArithmeticExpression;
	const auto years = [&] { return Query(joinNs).Select(kFieldNameYear); };
	for (const auto& [query, pushedCond] : std::initializer_list<std::pair<Query, CondType>>{
			 {Query(default_namespace).Where(years(), CondLt, reindexer::functions::Now()), CondLt},
			 {Query(default_namespace).Where(ArithmeticExpression("now()"), CondLt, years()), CondGt},
			 {Query(default_namespace).Where(reindexer::functions::Now(), CondLe, years()), CondGe},
			 {Query::FromSQL(fmt::format("SELECT * FROM {} WHERE now() < (SELECT {} FROM {})", default_namespace, kFieldNameYear, joinNs)),
			  CondGt}}) {
		reindexer::functions::PrecomputedValues precomputedValues;
		std::optional<Query> queryCopy;
		reindexer::OptimizeFunctionEntries(query, queryCopy, precomputedValues);
		if (!queryCopy.has_value()) {
			ADD_FAILURE() << "Query was not optimized: " << query.GetSQL();
			continue;
		}
		const Query& optimized = *queryCopy;
		const auto optimizedImpl = Impl(optimized);
		ASSERT_TRUE(optimizedImpl.Entries().Is<reindexer::SubQueryEntry>(0)) << optimized.GetSQL();
		const auto& sqe = optimizedImpl.Entries().Get<reindexer::SubQueryEntry>(0);
		EXPECT_EQ(sqe.Condition(), pushedCond) << optimized.GetSQL();
		EXPECT_EQ(sqe.Values().size(), 1) << optimized.GetSQL();
		const auto subQueryImpl = Impl(optimizedImpl.SubQueries()[sqe.QueryIndex()]);
		EXPECT_EQ(subQueryImpl.Entries().Size(), 0) << optimized.GetSQL();
		EXPECT_EQ(subQueryImpl.SelectFilters().Fields().size(), 1) << optimized.GetSQL();
	}
	for (const Query& query : {Query(default_namespace).Where(ArithmeticExpression("now()-60"), CondGt, years()),
							   Query(default_namespace).Where(years(), CondLt, ArithmeticExpression("now()-60"))}) {
		reindexer::functions::PrecomputedValues precomputedValues;
		std::optional<Query> queryCopy;
		reindexer::OptimizeFunctionEntries(query, queryCopy, precomputedValues);
		if (!queryCopy.has_value()) {
			ADD_FAILURE() << "now() snapshot was not set: " << query.GetSQL();
			continue;
		}
		const auto optimizedImpl = Impl(*queryCopy);
		EXPECT_TRUE(optimizedImpl.Entries().Is<reindexer::SubQueryArithmeticEntry>(0)) << query.GetSQL();
		EXPECT_TRUE(optimizedImpl.ExecutionNowNsec().has_value()) << query.GetSQL();
	}
}

TEST_F(QueriesApi, ArithmeticNowSnapshotIsSharedAcrossNestedQueries) {
	using reindexer::expressions::ArithmeticExpression;

	Query level3{"level3"};
	level3.Where(ArithmeticExpression("now(nsec)"), CondGt, VariantArray{Variant{0}});
	Query level2{"level2"};
	level2.InnerJoin(std::move(level3), "id", CondEq, "id");

	Query mergedChild{"merged_child"};
	mergedChild.Where(ArithmeticExpression("now(nsec)"), CondGt, VariantArray{Variant{0}});
	Query merged{"merged"};
	merged.InnerJoin(std::move(mergedChild), "id", CondEq, "id");

	Query sub{"sub"};
	sub.Where(ArithmeticExpression("now(nsec)"), CondGt, VariantArray{Variant{0}});

	Query level1{"level1"};
	level1.InnerJoin(std::move(level2), "id", CondEq, "id");
	level1.Merge(std::move(merged));
	level1.Where(std::move(sub), CondAny, VariantArray{});

	Query root{"root"};
	root.Where("start_time", CondGt, reindexer::functions::Now(reindexer::TimeUnit::nsec));
	root.InnerJoin(std::move(level1), "id", CondEq, "id");

	reindexer::functions::PrecomputedValues precomputedValues;
	std::optional<Query> queryCopy;
	reindexer::OptimizeFunctionEntries(root, queryCopy, precomputedValues);

	ASSERT_TRUE(queryCopy.has_value());
	const auto snapshot = precomputedValues.GetNowNsec();
	ASSERT_TRUE(snapshot.has_value());
	// NOLINTBEGIN(bugprone-unchecked-optional-access) queryCopy / now snapshots checked with ASSERT_TRUE(...has_value()) above
	const auto rootImpl = Impl(*queryCopy);
	ASSERT_TRUE(rootImpl.Entries().Is<reindexer::QueryEntry>(0));
	const auto& optimizedNow = rootImpl.Entries().Get<reindexer::QueryEntry>(0).Values();
	ASSERT_EQ(optimizedNow.size(), 1);
	EXPECT_EQ(optimizedNow[0].As<int64_t>(), *snapshot);
	EXPECT_FALSE(rootImpl.ExecutionNowNsec().has_value());

	ASSERT_EQ(rootImpl.JoinQueries().size(), 1);
	const auto& level1Join = rootImpl.JoinQueries()[0];
	EXPECT_EQ(JoinedImpl(level1Join).JoinEntries().size(), 1);
	EXPECT_FALSE(Impl(level1Join).ExecutionNowNsec().has_value());

	const auto level1Impl = Impl(level1Join);
	ASSERT_EQ(level1Impl.JoinQueries().size(), 1);
	const auto& level2Join = level1Impl.JoinQueries()[0];
	EXPECT_FALSE(Impl(level2Join).ExecutionNowNsec().has_value());
	ASSERT_EQ(Impl(level2Join).JoinQueries().size(), 1);
	EXPECT_EQ(Impl(Impl(level2Join).JoinQueries()[0]).ExecutionNowNsec(), snapshot);

	ASSERT_EQ(level1Impl.MergeQueries().size(), 1);
	const auto& mergedQuery = level1Impl.MergeQueries()[0];
	EXPECT_FALSE(Impl(mergedQuery).ExecutionNowNsec().has_value());
	ASSERT_EQ(Impl(mergedQuery).JoinQueries().size(), 1);
	EXPECT_EQ(Impl(Impl(mergedQuery).JoinQueries()[0]).ExecutionNowNsec(), snapshot);

	ASSERT_EQ(Impl(level1Join).SubQueries().size(), 1);
	EXPECT_EQ(Impl(Impl(level1Join).SubQueries()[0]).ExecutionNowNsec(), snapshot);
	// NOLINTEND(bugprone-unchecked-optional-access)

	Query onlyDeep{"only_deep_3"};
	onlyDeep.Where(ArithmeticExpression("now(nsec)"), CondGt, VariantArray{Variant{0}});
	Query onlyMid{"only_deep_2"};
	onlyMid.InnerJoin(std::move(onlyDeep), "id", CondEq, "id");
	Query onlyRoot{"only_deep_1"};
	onlyRoot.InnerJoin(std::move(onlyMid), "id", CondEq, "id");

	reindexer::functions::PrecomputedValues deepValues;
	std::optional<Query> deepCopy;
	reindexer::OptimizeFunctionEntries(onlyRoot, deepCopy, deepValues);
	ASSERT_TRUE(deepCopy.has_value());
	const auto deepSnapshot = deepValues.GetNowNsec();
	ASSERT_TRUE(deepSnapshot.has_value());
	// NOLINTNEXTLINE(bugprone-unchecked-optional-access) deepCopy checked with ASSERT_TRUE(...has_value()) above
	const auto deepRoot = Impl(*deepCopy);
	EXPECT_FALSE(deepRoot.ExecutionNowNsec().has_value());
	ASSERT_EQ(deepRoot.JoinQueries().size(), 1);
	const auto& deepMid = deepRoot.JoinQueries()[0];
	EXPECT_FALSE(Impl(deepMid).ExecutionNowNsec().has_value());
	ASSERT_EQ(Impl(deepMid).JoinQueries().size(), 1);
	EXPECT_EQ(Impl(Impl(deepMid).JoinQueries()[0]).ExecutionNowNsec(), deepSnapshot);
}

// Explain reports the now() snapshot of an arithmetic comparator as "now_nsec".
// The same select must use one value at the root and in a third-level join.
TEST_F(QueriesApi, ArithmeticNowSnapshotMatchesDuringNestedSelect) {
	FillDefaultNamespace(0, 3, 0);
	FillTestJoinNamespace(0, 3);

	Query level3{joinNs};
	level3.Where(reindexer::expressions::ArithmeticExpression("now(nsec)"), CondGt, VariantArray{Variant{int64_t{0}}});

	Query level2{joinNs};
	level2.Explain();
	level2.InnerJoin(std::move(level3), kFieldNameId, CondEq, kFieldNameId);

	Query root{default_namespace};
	root.Explain();
	root.Where(reindexer::expressions::ArithmeticExpression("now(nsec)"), CondGt, VariantArray{Variant{int64_t{0}}});
	root.InnerJoin(std::move(level2), kFieldNameId, CondEq, kFieldNameId);

	const int64_t before = reindexer::getTimeNow(reindexer::TimeUnit::nsec);
	QueryResults qr = rt.Select(root);
	const int64_t after = reindexer::getTimeNow(reindexer::TimeUnit::nsec);
	const std::string explain = qr.GetExplainResults();

	std::vector<int64_t> snapshots;
	constexpr std::string_view kKey = "\"now_nsec\":";
	for (size_t pos = explain.find(kKey); pos != std::string::npos; pos = explain.find(kKey, pos + kKey.size())) {
		snapshots.push_back(std::stoll(explain.substr(pos + kKey.size())));
	}

	ASSERT_GE(snapshots.size(), 2) << explain;
	for (const int64_t snapshot : snapshots) {
		EXPECT_EQ(snapshot, snapshots.front()) << explain;
		EXPECT_GE(snapshot, before) << explain;
		EXPECT_LE(snapshot, after) << explain;
	}
	EXPECT_NE(explain.find("\"field\":\"now(nsec) > 0\""), std::string::npos) << explain;
}

TEST_F(QueriesApi, ArithmeticNowBypassesCachedTotalTest) {
	FillDefaultNamespace(0, 5, 0);
	const Query query = Query(default_namespace)
							.Where(reindexer::expressions::ArithmeticExpression("now(nsec)"), CondGt, VariantArray{Variant{0}})
							.Where(reindexer::expressions::ArithmeticExpression("start_time + 1"), CondGt, VariantArray{Variant{0}})
							.CachedTotal()
							.Limit(1);
	const auto before = getMemStat(*rt.reindexer, default_namespace)["query_cache.items_count"].As<int64_t>();

	for (int i = 0; i < 5; ++i) {
		const auto qr = rt.Select(query);
		ASSERT_EQ(qr.TotalCount(), 5);
	}
	const auto after = getMemStat(*rt.reindexer, default_namespace)["query_cache.items_count"].As<int64_t>();
	EXPECT_EQ(after, before);
}

TEST_F(QueriesApi, ArithmeticDslRoundTripTest) {
	using reindexer::expressions::ArithmeticExpression;
	const auto query = Query(default_namespace)
						   .Where(ArithmeticExpression(std::string(kFieldNameAge) + "*2"), CondEq, VariantArray{Variant{20}})
						   .Where(kFieldNameYear, CondLt, ArithmeticExpression(std::string(kFieldNameAge) + "+2000"))
						   .Where(ArithmeticExpression(std::string(kFieldNameAge) + "*2"), CondGe,
								  ArithmeticExpression(std::string(kFieldNameYear) + "-2000"));
	EXPECT_EQ(Query::FromJSON(query.GetJSON()), query);
}

TEST_F(QueriesApi, ArithmeticResultsAgreeAcrossApiDslAndSql) {
	using reindexer::expressions::ArithmeticExpression;
	FillDefaultNamespace(0, 300, 10);
	FillTestJoinNamespace(0, 100);

	struct [[nodiscard]] Outcome {
		Error err;
		std::vector<int> ids;
	};
	const auto collect = [&](Error err, const QueryResults& qr, Query&& q) {
		Outcome out{std::move(err), {}};
		if (out.err.ok()) {
			for (auto& it : qr) {
				Item item(it.GetItem(false));
				out.ids.emplace_back(item[kFieldNameId].As<int>());
			}
			std::ranges::sort(out.ids);
			Verify(qr, std::move(q), *rt.reindexer);
		}
		return out;
	};
	const auto select = [&](const Query& q) {
		QueryResults qr;
		auto err = rt.reindexer->Select(q, qr);
		return collect(std::move(err), qr, Query{q});
	};
	const auto selectSql = [&](const std::string& sql) {
		QueryResults qr;
		auto err = rt.reindexer->ExecSQL(sql, qr);
		return collect(std::move(err), qr, Query::FromSQL(sql));
	};
	const auto expectSame = [](const Outcome& expected, const Outcome& actual, std::string_view source) {
		EXPECT_EQ(actual.err.code(), expected.err.code()) << source << ": '" << actual.err.what() << "' vs '" << expected.err.what() << "'";
		EXPECT_EQ(std::string_view{actual.err.what()}, std::string_view{expected.err.what()}) << source;
		EXPECT_EQ(actual.ids, expected.ids) << source;
	};
	const auto join = [&] { return Query(joinNs); };
	const auto joinAge = [&](int id) { return join().Select("age").Where("id", CondEq, id); };
	const auto joinAges = [&] { return join().Select("age").Where("genre", CondLt, 10); };
	const auto joinYears = [&] { return join().Select("year").Where("genre", CondLt, 10); };

	struct [[nodiscard]] Case {
		std::string where;
		Query query;
		bool fails{false};
	};
	const Case cases[]{
		{"age-10 > (SELECT age FROM {} WHERE id = 5)", Query(default_namespace).Where(ArithmeticExpression("age-10"), CondGt, joinAge(5))},
		{"age*2 > (SELECT max(age) FROM {} WHERE region < 3)",
		 Query(default_namespace)
			 .Where(ArithmeticExpression("age*2"), CondGt, join().Aggregate(AggMax, {"age"}).Where("region", CondLt, 3))},
		{"year-2000 <= (SELECT max(age) FROM {} WHERE region < 3)",
		 Query(default_namespace)
			 .Where(ArithmeticExpression("year-2000"), CondLe, join().Aggregate(AggMax, {"age"}).Where("region", CondLt, 3))},
		{"rate*10 >= (SELECT avg(age) FROM {})",
		 Query(default_namespace).Where(ArithmeticExpression("rate*10"), CondGe, join().Aggregate(AggAvg, {"age"}))},
		{"(SELECT age FROM {} WHERE id = 7) < age+genre",
		 Query(default_namespace).Where(joinAge(7), CondLt, ArithmeticExpression("age+genre"))},
		{"(SELECT min(age) FROM {} WHERE region = 1) >= genre/2",
		 Query(default_namespace)
			 .Where(join().Aggregate(AggMin, {"age"}).Where("region", CondEq, 1), CondGe, ArithmeticExpression("genre/2"))},
		{"genre*2 IN (SELECT age FROM {} WHERE id < 30)",
		 Query(default_namespace).Where(ArithmeticExpression("genre*2"), CondSet, join().Select("age").Where("id", CondLt, 30))},
		{"age+0 ALLSET (SELECT age FROM {} WHERE id = 3)",
		 Query(default_namespace).Where(ArithmeticExpression("age+0"), CondAllSet, joinAge(3))},
		{"age-1 RANGE (SELECT age FROM {} WHERE id IN (1,2) ORDER BY age)",
		 Query(default_namespace)
			 .Where(ArithmeticExpression("age-1"), CondRange,
					join().Select("age").Where("id", CondSet, {1, 2}).Sort("age", SortOrder::Asc))},
		{"genre < 10 OR 2*3 > (SELECT age FROM {} WHERE id = 1)",
		 Query(default_namespace).Where("genre", CondLt, 10).Or().Where(ArithmeticExpression("2*3"), CondGt, joinAge(1))},
		{"genre < 10 OR 10*5+2 > (SELECT age FROM {} WHERE id = 1)",
		 Query(default_namespace).Where("genre", CondLt, 10).Or().Where(ArithmeticExpression("10*5+2"), CondGt, joinAge(1))},
		{"genre < 10 OR (SELECT age FROM {} WHERE id = 1) <= 10*5-25",
		 Query(default_namespace).Where("genre", CondLt, 10).Or().Where(joinAge(1), CondLe, ArithmeticExpression("10*5-25"))},
		{"genre < 10 OR 6 > (SELECT age FROM {} WHERE genre < 10)",
		 Query(default_namespace).Where("genre", CondLt, 10).Or().Where(ArithmeticExpression("6"), CondGt, joinAges())},
		{"genre < 10 OR (SELECT age FROM {} WHERE genre < 10) < -5",
		 Query(default_namespace).Where("genre", CondLt, 10).Or().Where(joinAges(), CondLt, ArithmeticExpression("-5"))},
		{"genre < 10 OR (SELECT age FROM {} WHERE genre < 10) ALLSET 6",
		 Query(default_namespace).Where("genre", CondLt, 10).Or().Where(joinAges(), CondAllSet, ArithmeticExpression("6"))},
		{"genre < 10 OR 25 > (SELECT age FROM {} WHERE genre < 10)",
		 Query(default_namespace).Where("genre", CondLt, 10).Or().Where(joinAges(), CondLt, 25)},
		{"genre < 10 OR -5 > (SELECT age FROM {} WHERE genre < 10)",
		 Query(default_namespace).Where("genre", CondLt, 10).Or().Where(joinAges(), CondLt, -5)},
		{"genre < 10 AND now() > (SELECT year FROM {} WHERE id = 1)",
		 Query(default_namespace)
			 .Where("genre", CondLt, 10)
			 .Where(ArithmeticExpression("now()"), CondGt, join().Select("year").Where("id", CondEq, 1))},
		{"genre < 10 OR now() < (SELECT year FROM {} WHERE id = 1)",
		 Query(default_namespace)
			 .Where("genre", CondLt, 10)
			 .Or()
			 .Where(ArithmeticExpression("now()"), CondLt, join().Select("year").Where("id", CondEq, 1))},
		{"genre < 10 OR now() > (SELECT year FROM {} WHERE genre < 10)",
		 Query(default_namespace).Where("genre", CondLt, 10).Or().Where(ArithmeticExpression("now()"), CondGt, joinYears())},
		{"genre < 10 OR now()-60 > (SELECT year FROM {} WHERE genre < 10)",
		 Query(default_namespace).Where("genre", CondLt, 10).Or().Where(ArithmeticExpression("now()-60"), CondGt, joinYears()), true},
		{"genre < 10 OR now()-60 > (SELECT year FROM {} WHERE id = 1)",
		 Query(default_namespace)
			 .Where("genre", CondLt, 10)
			 .Or()
			 .Where(ArithmeticExpression("now()-60"), CondGt, join().Select("year").Where("id", CondEq, 1))},
		{"genre < 10 OR (SELECT year FROM {} WHERE id = 1) < now()-60",
		 Query(default_namespace)
			 .Where("genre", CondLt, 10)
			 .Or()
			 .Where(join().Select("year").Where("id", CondEq, 1), CondLt, ArithmeticExpression("now()-60"))},
		{"genre < 10 OR (SELECT year FROM {} WHERE genre < 10) < now()",
		 Query(default_namespace).Where("genre", CondLt, 10).Or().Where(joinYears(), CondLt, reindexer::functions::Now())},
		{"genre < 10 OR (SELECT year FROM {} WHERE genre < 10) < now()-60",
		 Query(default_namespace).Where("genre", CondLt, 10).Or().Where(joinYears(), CondLt, ArithmeticExpression("now()-60")), true},
		{"genre < 10 OR (SELECT year FROM {} WHERE genre < 10) > now()-60",
		 Query(default_namespace).Where("genre", CondLt, 10).Or().Where(joinYears(), CondGt, ArithmeticExpression("now()-60")), true},
		{"genre < 10 OR now() > (SELECT year FROM {} WHERE id < 0)",
		 Query(default_namespace)
			 .Where("genre", CondLt, 10)
			 .Or()
			 .Where(ArithmeticExpression("now()"), CondGt, join().Select("year").Where("id", CondLt, 0))},
		{"year < now()-60", Query(default_namespace).Where("year", CondLt, ArithmeticExpression("now()-60"))},
		{"now()-60 > year", Query(default_namespace).Where(ArithmeticExpression("now()-60"), CondGt, "year")},
		{"age+year < now()-60", Query(default_namespace).Where(ArithmeticExpression("age+year"), CondLt, ArithmeticExpression("now()-60"))},
		{"(SELECT age FROM {} WHERE id = 2) < flat_array_len(packages)+genre",
		 Query(default_namespace).Where(joinAge(2), CondLt, ArithmeticExpression("flat_array_len(packages)+genre"))},
		{"NOT age*2 > (SELECT max(age) FROM {} WHERE region = 0)",
		 Query(default_namespace)
			 .Not()
			 .Where(ArithmeticExpression("age*2"), CondGt, join().Aggregate(AggMax, {"age"}).Where("region", CondEq, 0))},
		{"id < 150 AND (age+genre > (SELECT max(age) FROM {}) OR genre = 1)",
		 Query(default_namespace)
			 .Where("id", CondLt, 150)
			 .OpenBracket()
			 .Where(ArithmeticExpression("age+genre"), CondGt, join().Aggregate(AggMax, {"age"}))
			 .Or()
			 .Where("genre", CondEq, 1)
			 .CloseBracket()},
		{"age+1 > (SELECT age FROM {} WHERE genre < 10)", Query(default_namespace).Where(ArithmeticExpression("age+1"), CondGt, joinAges()),
		 true},
		{"2*3 > (SELECT age FROM {} WHERE genre < 10)", Query(default_namespace).Where(ArithmeticExpression("2*3"), CondGt, joinAges()),
		 true},
		{"(SELECT age FROM {} WHERE genre < 10) < 2*3", Query(default_namespace).Where(joinAges(), CondLt, ArithmeticExpression("2*3")),
		 true},
		{"6+0 > (SELECT age FROM {} WHERE genre < 10)", Query(default_namespace).Where(ArithmeticExpression("6+0"), CondGt, joinAges()),
		 true},
		{"2*3 IN (SELECT age FROM {} WHERE genre < 10)", Query(default_namespace).Where(ArithmeticExpression("2*3"), CondSet, joinAges())},
		{"genre < 10 OR 2*3 ALLSET (SELECT age FROM {} WHERE id = 1)",
		 Query(default_namespace).Where("genre", CondLt, 10).Or().Where(ArithmeticExpression("2*3"), CondAllSet, joinAge(1))},
		{"age+1 > (SELECT age FROM {} WHERE id < 0)",
		 Query(default_namespace).Where(ArithmeticExpression("age+1"), CondGt, join().Select("age").Where("id", CondLt, 0)), true},
		{"2*3 > age", Query(default_namespace).Where(ArithmeticExpression("2*3"), CondGt, "age")},
		{"age < 10*2+5", Query(default_namespace).Where("age", CondLt, ArithmeticExpression("10*2+5"))},
		{"10000+3 > packages", Query(default_namespace).Where(ArithmeticExpression("10000+3"), CondGt, "packages")},
		{"age*2 > year-2000", Query(default_namespace).Where(ArithmeticExpression("age*2"), CondGt, ArithmeticExpression("year-2000"))},
	};

	for (const auto& c : cases) {
		const std::string sql = fmt::format("SELECT * FROM {} WHERE {}", default_namespace, fmt::format(fmt::runtime(c.where), joinNs));
		SCOPED_TRACE(sql);
		const Outcome api = select(c.query);
		EXPECT_EQ(!api.err.ok(), c.fails) << api.err.what();
		expectSame(api, select(Query::FromJSON(c.query.GetJSON())), "DSL");
		expectSame(api, selectSql(sql), "SQL");
		expectSame(api, select(Query::FromSQL(c.query.GetSQL())), "GetSQL");
	}
}

static std::vector<int> generateForcedSortOrder(int maxValue, size_t size) {
	std::set<int> res;
	while (res.size() < size) {
		res.insert(rand() % maxValue);
	}
	return {res.cbegin(), res.cend()};
}

TEST_F(QueriesApi, ForcedSortOffsetTest) {
	FillForcedSortNamespace();
#if RX_WITH_STDLIB_DEBUG
	constexpr size_t kIterations = 20;
#else	// !RX_WITH_STDLIB_DEBUG
	constexpr size_t kIterations = 100;
#endif	// RX_WITH_STDLIB_DEBUG
	for (size_t i = 0; i < kIterations; ++i) {
		const auto forcedSortOrder =
			generateForcedSortOrder(forcedSortOffsetMaxValue * 1.1, rand() % static_cast<int>(forcedSortOffsetNsSize * 1.1));
		const size_t offset = rand() % static_cast<size_t>(forcedSortOffsetNsSize * 1.1);
		const size_t limit = rand() % static_cast<size_t>(forcedSortOffsetNsSize * 1.1);
		const auto sortOrder = (rand() % 2) ? SortOrder::Desc : SortOrder::Asc;
		// Single column sort
		auto expectedResults = ForcedSortOffsetTestExpectedResults(offset, limit, sortOrder, forcedSortOrder, First);
		ExecuteAndVerify(Query(forcedSortNs).Sort(kFieldNameColumnHash, sortOrder, forcedSortOrder).Offset(offset).Limit(limit),
						 kFieldNameColumnHash, expectedResults);
		expectedResults = ForcedSortOffsetTestExpectedResults(offset, limit, sortOrder, forcedSortOrder, Second);
		ExecuteAndVerify(Query(forcedSortNs).Sort(kFieldNameColumnTree, sortOrder, forcedSortOrder).Offset(offset).Limit(limit),
						 kFieldNameColumnTree, expectedResults);
		// Multicolumn sort
		const auto sortOrder2 = (rand() % 2) ? SortOrder::Desc : SortOrder::Asc;
		auto expectedResultsMult = ForcedSortOffsetTestExpectedResults(offset, limit, sortOrder, sortOrder2, forcedSortOrder, First);
		ExecuteAndVerify(Query(forcedSortNs)
							 .Sort(kFieldNameColumnHash, sortOrder, forcedSortOrder)
							 .Sort(kFieldNameColumnTree, sortOrder2)
							 .Offset(offset)
							 .Limit(limit),
						 kFieldNameColumnHash, expectedResultsMult.first, kFieldNameColumnTree, expectedResultsMult.second);
		expectedResultsMult = ForcedSortOffsetTestExpectedResults(offset, limit, sortOrder, sortOrder2, forcedSortOrder, Second);
		ExecuteAndVerify(Query(forcedSortNs)
							 .Sort(kFieldNameColumnTree, sortOrder2, forcedSortOrder)
							 .Sort(kFieldNameColumnHash, sortOrder)
							 .Offset(offset)
							 .Limit(limit),
						 kFieldNameColumnHash, expectedResultsMult.first, kFieldNameColumnTree, expectedResultsMult.second);
	}
}

TEST_F(ReindexerApi, LocalMulticolumnSortCollateASCII) {
	constexpr std::string_view ns = "local_sort_collate_ascii";
	rt.OpenNamespace(ns);
	rt.AddIndex(ns, {"id", {"id"}, "hash", "int", IndexOpts{}.PK()});
	rt.AddIndex(ns, {"name", {"name"}, "hash", "string", IndexOpts{}.SetCollateMode(CollateASCII)});
	rt.AddIndex(ns, {"priority", {"priority"}, "hash", "int", IndexOpts{}});
	rt.UpsertJSON(ns, R"({"id":1,"name":"a","priority":20})");
	rt.UpsertJSON(ns, R"({"id":2,"name":"B","priority":20})");
	rt.UpsertJSON(ns, R"({"id":3,"name":"A","priority":10})");
	rt.UpsertJSON(ns, R"({"id":4,"name":"b","priority":10})");
	rt.UpsertJSON(ns, R"({"id":5,"name":"c","priority":20})");
	rt.UpsertJSON(ns, R"({"id":6,"name":"c","priority":10})");

	const auto checkOrder = [&](const Query& query, const std::vector<int>& expected) {
		SCOPED_TRACE(query.GetSQL());
		auto qr = rt.Select(query);
		std::vector<int> actual;
		for (auto it : qr) {
			actual.emplace_back(it.GetItem()["id"].As<int>());
		}
		EXPECT_EQ(actual, expected);
	};
	checkOrder(Query(ns).Sort("name", SortOrder::Asc).Sort("priority", SortOrder::Asc), {3, 1, 4, 2, 6, 5});
	// Sort the forced group by priority, then the remaining rows by name with CollateASCII and priority.
	checkOrder(Query(ns).Sort("name", SortOrder::Asc, {Variant{"c"}}).Sort("priority", SortOrder::Asc), {6, 5, 3, 1, 4, 2});
}

TEST_F(QueriesApi, ForcedSortByValuesOfWrongTypes) {
	FillForcedSortNamespace();
	reindexer::QueryResults qr;
	auto query =
		Query(forcedSortNs).Sort(kFieldNameColumnString, SortOrder::Desc, std::vector{Variant{VariantArray{Variant{1}, Variant{3}}}});
	const Error err = rt.reindexer->Select(query, qr);
	ASSERT_FALSE(err.ok()) << query.GetSQL();
}

TEST_F(QueriesApi, StrictModeTest) {
	FillTestSimpleNamespace();

	const std::string kNotExistingField = "some_random_name123";
	QueryResults qr;
	{
		Query query = Query(testSimpleNs).Where(kNotExistingField, CondEmpty, VariantArray{});
		Error err = rt.reindexer->Select(query.Strict(StrictModeNames), qr);
		EXPECT_EQ(err.code(), errStrictMode);
		qr.Clear();
		err = rt.reindexer->Select(query.Strict(StrictModeIndexes), qr);
		EXPECT_EQ(err.code(), errStrictMode);
		qr = rt.Select(query.Strict(StrictModeNone));
		Verify(qr, Query(testSimpleNs), *rt.reindexer);
		qr.Clear();
	}

	{
		Query query = Query(testSimpleNs).Where(kNotExistingField, CondEq, 0);
		Error err = rt.reindexer->Select(query.Strict(StrictModeNames), qr);
		EXPECT_EQ(err.code(), errStrictMode);
		qr.Clear();
		err = rt.reindexer->Select(query.Strict(StrictModeIndexes), qr);
		EXPECT_EQ(err.code(), errStrictMode);
		qr = rt.Select(query.Strict(StrictModeNone));
		EXPECT_EQ(qr.Count(), 0);
		qr.Clear();
	}

	{
		rt.UpsertJSON(testSimpleNs, R"({"id":3,"label":"blue"})");
		rt.UpsertJSON(reindexer::kConfigNamespace,
					  fmt::format(R"({{"type":"namespaces","namespaces":[{{"namespace":"{}","strict_mode":"indexes"}}]}})", testSimpleNs));

		Query query = Query(testSimpleNs).Where("label", CondEq, "blue");
		const auto err = rt.reindexer->Select(query, qr);
		EXPECT_EQ(err.code(), errStrictMode) << err.what();
		EXPECT_TRUE(err.whatStr().ends_with("in namespace '" + testSimpleNs + "'")) << err.what();
		qr = rt.Select(query.Strict(StrictModeNames));
		ASSERT_EQ(qr.Count(), 1);
		EXPECT_EQ(qr.begin().GetItem()[kFieldNameId].As<int>(), 3);
	}
}

TEST_F(QueriesApi, SQLLeftJoinSerialize) {
	const char* condNames[] = {"IS NOT NULL", "=", "<", "<=", ">", ">=", "RANGE", "IN", "ALLSET", "IS NULL", "LIKE"};
	constexpr auto sqlTemplate = "SELECT * FROM tleft LEFT JOIN tright ON {}.{} {} {}.{}";

	const std::string tLeft = "tleft";
	const std::string tRight = "tright";
	const std::string iLeft = "ileft";
	const std::string iRight = "iright";

	auto createQuery = [&sqlTemplate, &condNames](const std::string& leftTable, const std::string& rightTable, const std::string& leftIndex,
												  const std::string& rightIndex, CondType t) -> std::string {
		return fmt::format(sqlTemplate, leftTable, leftIndex, condNames[t], rightTable, rightIndex);
	};

	std::vector<std::pair<CondType, CondType>> conditions = {{CondLe, CondGe}, {CondGe, CondLe}, {CondLt, CondGt}, {CondGt, CondLt}};

	for (auto& c : conditions) {
		try {
			reindexer::Query q(tLeft);
			reindexer::Query qr(tRight);
			q.LeftJoin(std::move(qr), iLeft, c.first, iRight);

			{
				std::string sqlQCmp = createQuery(tLeft, tRight, iLeft, iRight, c.first);
				ASSERT_EQ(sqlQCmp, q.GetSQL());
			}

			{
				std::string sqlQ = createQuery(tLeft, tRight, iLeft, iRight, c.first);
				Query qSql = Query::FromSQL(sqlQ);
				ASSERT_EQ(sqlQ, qSql.GetSQL());
			}

			{
				std::string sqlQ = createQuery(tRight, tLeft, iRight, iLeft, c.second);
				auto qSql = Query::FromSQL(sqlQ);
				ASSERT_EQ(q.GetJSON(), qSql.GetJSON());
				reindexer::WrSerializer wrSer;
				Impl(qSql).GetSQL(wrSer);
				ASSERT_EQ(sqlQ, wrSer.Slice());
			}
		} catch (const Error& e) {
			ASSERT_TRUE(e.ok()) << e.what();
		}
	}
}

TEST_F(QueriesApi, JoinByNotIndexField) {
	static constexpr int kItemsCount = 10;
	const std::string leftNs = "join_by_not_index_field_left_ns";
	const std::string rightNs = "join_by_not_index_field_right_ns";

	reindexer::WrSerializer ser;
	for (const auto& nsName : {leftNs, rightNs}) {
		rt.OpenNamespace(nsName);
		rt.AddIndex(nsName, reindexer::IndexDef{"id", {"id"}, "tree", "int", IndexOpts{}.PK()});
		for (int i = 0; i < kItemsCount; ++i) {
			ser.Reset();
			reindexer::JsonBuilder json{ser};
			json.Put("id", i);
			if (i % 2 == 1) {
				json.Put("f", i);
			}
			json.End();
			Item item(rt.NewItem(nsName));
			ASSERT_TRUE(item.Status().ok()) << item.Status().what();
			auto err = item.FromJSON(ser.Slice());
			ASSERT_TRUE(err.ok()) << err.what();
			ASSERT_TRUE(item.Status().ok()) << item.Status().what();
			Upsert(nsName, item);
		}
	}
	auto qr = rt.Select(Query(leftNs).Strict(StrictModeNames).Join(InnerJoin, Query(rightNs).Where("id", CondGe, 5)).On("f", CondEq, "f"));
	const int expectedIds[] = {5, 7, 9};
	ASSERT_EQ(qr.Count(), sizeof(expectedIds) / sizeof(int));
	unsigned i = 0;
	for (auto& it : qr) {
		Item item(it.GetItem(false));
		ASSERT_TRUE(item.Status().ok()) << item.Status().what();
		VariantArray values = item["id"];
		ASSERT_EQ(values.size(), 1);
		EXPECT_EQ(values[0].As<int>(), expectedIds[i++]);
	}
}

TEST_F(QueriesApi, AllSet) {
	const std::string nsName = "allset_ns";
	rt.OpenNamespace(nsName);
	rt.AddIndex(nsName, reindexer::IndexDef{"id", {"id"}, "hash", "int", IndexOpts{}.PK()});
	reindexer::WrSerializer ser;
	reindexer::JsonBuilder json{ser};
	json.Put("id", 0);
	json.Array("array", {0, 1, 2});
	json.End();
	Item item(rt.NewItem(nsName));
	ASSERT_TRUE(item.Status().ok()) << item.Status().what();
	auto err = item.FromJSON(ser.Slice());
	ASSERT_TRUE(err.ok()) << err.what();
	ASSERT_TRUE(item.Status().ok()) << item.Status().what();
	Upsert(nsName, item);
	const auto q = Query(nsName).Where("array", CondAllSet, {0, 1, 2});
	auto qr = rt.Select(q);
	EXPECT_EQ(qr.Count(), 1);
}

TEST_F(QueriesApi, AllSetWithOtherConditions) {
	struct [[nodiscard]] FieldCase {
		std::string name;
		std::optional<IndexOpts> indexOpts;
		std::string indexType;
		bool isArray = false;
		bool isSparse = false;
	};
	std::vector<FieldCase> cases;
	for (const bool isArray : {false, true}) {
		const auto opts = [isArray](IndexOpts opts) { return opts.Array(isArray); };
		const std::string prefix = isArray ? "array_" : "scalar_";
		cases.emplace_back(prefix + "hash", opts(IndexOpts{}), "hash", isArray);
		cases.emplace_back(prefix + "tree", opts(IndexOpts{}), "tree", isArray);
		cases.emplace_back(prefix + "sparse_hash", opts(IndexOpts{}.Sparse()), "hash", isArray, true);
		cases.emplace_back(prefix + "sparse_tree", opts(IndexOpts{}.Sparse()), "tree", isArray, true);
		cases.emplace_back(prefix + "not_indexed", std::nullopt, "", isArray);
	}

	using Values = std::set<int>;
	using Ids = std::set<int>;
	std::map<int, Values> scalarDocs{{1, {1}}, {2, {2}}, {3, {3}}, {4, {4}}};
	std::map<int, Values> arrayDocs{{1, {1, 2}}, {2, {2, 3}}, {3, {1, 3}}, {4, {3, 4}}, {5, {1, 2, 3}}};
	constexpr int kSkewedDocsCount = 200;
	for (int id = 100; id < 100 + kSkewedDocsCount; ++id) {
		scalarDocs.emplace(id, Values{1});
		arrayDocs.emplace(id, Values{1, 2});
	}
	constexpr int kNullDocId = 6;
	constexpr int kMissingDocId = 7;
	const Values allSetValues{1, 2, 3};
	const Values allSetValues234{2, 3, 4};
	constexpr std::string_view kAllSet = "v ALLSET(1, 2, 3)";
	constexpr std::string_view kAllSet234 = "v ALLSET(2, 3, 4)";
	constexpr std::string_view kPartialAllSet = "v ALLSET(1, 2, 999)";
	const std::vector<std::string_view> withOneConds{"v = 1", "v IN (1)", "v RANGE(0, 1)", "v ALLSET(1)"};
	constexpr std::string_view kWithFourCond = "v = 4";
	constexpr std::string_view kLessThanThreeCond = "v < 3";

	for (const auto& fieldCase : cases) {
		auto docs = fieldCase.isArray ? arrayDocs : scalarDocs;
		if (fieldCase.isSparse) {
			docs.emplace(kNullDocId, Values{});
			docs.emplace(kMissingDocId, Values{});
		}
		const auto select = [&docs](auto&& pred) {
			Ids ids;
			for (const auto& [id, values] : docs) {
				if (pred(values)) {
					ids.insert(id);
				}
			}
			return ids;
		};
		const auto unite = [](Ids lhs, const Ids& rhs) {
			lhs.insert(rhs.begin(), rhs.end());
			return lhs;
		};
		const auto intersect = [](const Ids& lhs, const Ids& rhs) {
			Ids res;
			std::ranges::set_intersection(lhs, rhs, std::inserter(res, res.end()));
			return res;
		};
		const auto subtract = [](const Ids& lhs, const Ids& rhs) {
			Ids res;
			std::ranges::set_difference(lhs, rhs, std::inserter(res, res.end()));
			return res;
		};
		const Ids all = select([](const Values&) { return true; });
		const Ids withAllSet = select([&](const Values& v) { return std::ranges::includes(v, allSetValues); });
		const Ids withAllSet234 = select([&](const Values& v) { return std::ranges::includes(v, allSetValues234); });
		const Ids withOne = select([](const Values& v) { return v.contains(1); });
		const Ids withFour = select([](const Values& v) { return v.contains(4); });
		const Ids withLessThanThree = select([](const Values& v) { return !v.empty() && *v.begin() < 3; });
		const Ids withNull = select([](const Values& v) { return v.empty(); });
		const Ids withoutAllSet = subtract(all, withAllSet);

		const std::string nsName = "allset_with_other_conditions_" + fieldCase.name;
		rt.OpenNamespace(nsName);
		rt.AddIndex(nsName, reindexer::IndexDef{"id", {"id"}, "hash", "int", IndexOpts{}.PK()});
		if (fieldCase.indexOpts) {
			rt.AddIndex(nsName, reindexer::IndexDef{"v", {"v"}, fieldCase.indexType, "int", *fieldCase.indexOpts});
		}
		for (const auto& [id, values] : docs) {
			if (values.empty()) {
				if (id == kMissingDocId) {
					rt.UpsertJSON(nsName, fmt::format(R"({{"id":{}}})", id));
				} else {
					rt.UpsertJSON(nsName, fmt::format(R"({{"id":{},"v":null}})", id));
				}
				continue;
			}
			std::string v;
			for (const int value : values) {
				if (!v.empty()) {
					v += ',';
				}
				v += std::to_string(value);
			}
			rt.UpsertJSON(nsName, fmt::format(R"({{"id":{},"v":{}}})", id, fieldCase.isArray ? '[' + v + ']' : v));
		}

		const auto checkQuery = [&](const std::string& where, const Ids& expected) {
			const std::string sql = fmt::format("SELECT * FROM {} WHERE {}", nsName, where);
			SCOPED_TRACE(sql);
			auto qr = rt.ExecSQL(sql);
			Ids ids;
			for (auto it : qr) {
				ids.insert(it.GetItem()["id"].As<int>());
			}
			EXPECT_EQ(qr.Count(), expected.size());
			EXPECT_EQ(ids, expected);
		};
		const auto checkBothOrders = [&](std::string_view lhs, std::string_view rhs, std::string_view op, const Ids& expected) {
			checkQuery(fmt::format("{} {} {}", lhs, op, rhs), expected);
			checkQuery(fmt::format("{} {} {}", rhs, op, lhs), expected);
		};

		checkQuery(std::string{kAllSet}, withAllSet);
		checkQuery(fmt::format("NOT {}", kAllSet), withoutAllSet);
		checkBothOrders(kAllSet, kWithFourCond, "OR", unite(withAllSet, withFour));
		checkBothOrders(kAllSet, kWithFourCond, "AND", intersect(withAllSet, withFour));
		checkQuery(fmt::format("{} AND NOT {}", kAllSet, kWithFourCond), subtract(withAllSet, withFour));
		checkQuery(fmt::format("{} AND NOT {}", kWithFourCond, kAllSet), subtract(withFour, withAllSet));

		checkQuery(std::string{kPartialAllSet}, Ids{});
		checkQuery(fmt::format("NOT {}", kPartialAllSet), all);
		checkBothOrders(kPartialAllSet, kWithFourCond, "OR", withFour);
		checkQuery(fmt::format("NOT {} OR {}", kPartialAllSet, kWithFourCond), all);

		checkBothOrders(kAllSet, kAllSet234, "OR", unite(withAllSet, withAllSet234));
		checkBothOrders(kAllSet, kAllSet234, "AND", intersect(withAllSet, withAllSet234));

		if (fieldCase.isSparse) {
			checkQuery("v IS NULL", withNull);
			checkBothOrders("v IS NULL", kAllSet, "OR", unite(withNull, withAllSet));
		}

		const auto checkNotCombinations = [&](std::string_view cond, const Ids& ids) {
			checkQuery(fmt::format("NOT {} AND {}", kAllSet, cond), intersect(withoutAllSet, ids));
			checkQuery(fmt::format("NOT {} OR {}", kAllSet, cond), unite(withoutAllSet, ids));
			checkQuery(fmt::format("NOT {} AND NOT {}", kAllSet, cond), subtract(withoutAllSet, ids));
		};
		checkNotCombinations(kWithFourCond, withFour);

		for (const auto cond : withOneConds) {
			checkBothOrders(cond, kAllSet, "OR", unite(withOne, withAllSet));
			checkQuery(fmt::format("{} OR {} OR {}", cond, kAllSet, kWithFourCond), unite(unite(withOne, withAllSet), withFour));
			checkQuery(fmt::format("{} OR {} AND {}", cond, kAllSet, kLessThanThreeCond),
					   intersect(unite(withOne, withAllSet), withLessThanThree));
			checkBothOrders(cond, kAllSet, "AND", intersect(withOne, withAllSet));
			checkQuery(fmt::format("{} AND NOT {}", cond, kAllSet), subtract(withOne, withAllSet));
			checkQuery(fmt::format("{} AND NOT {}", kAllSet, cond), subtract(withAllSet, withOne));
			checkBothOrders(cond, kPartialAllSet, "OR", withOne);
			checkNotCombinations(cond, withOne);
		}
	}
}

TEST_F(QueriesApi, SetByTreeIndex) {
	// Execute query with sort and set condition by btree index
	const std::string nsName = "set_by_tree_ns";
	constexpr int kMaxID = 20;
	rt.OpenNamespace(nsName);
	rt.AddIndex(nsName, reindexer::IndexDef{"id", {"id"}, "tree", "int", IndexOpts{}.PK()});
	setPkFields(nsName, {"id"});
	for (int id = kMaxID; id != 0; --id) {
		Item item(rt.NewItem(nsName));
		ASSERT_TRUE(item.Status().ok()) << item.Status().what();
		item["id"] = id;
		Upsert(nsName, item);
		saveItem(std::move(item), nsName);
	}

	const auto q =
		Query(nsName).Where("id", CondSet, {rand() % kMaxID, rand() % kMaxID, rand() % kMaxID, rand() % kMaxID}).Sort("id", SortOrder::Asc);
	{
		QueryResults qr;
		ExecuteAndVerifyWithSql(q, qr);
		// Expecting no sort index and filtering by index
		EXPECT_NE(qr.GetExplainResults().find(",\"sort_index\":\"-\","), std::string::npos);
		EXPECT_NE(qr.GetExplainResults().find(",\"method\":\"index\","), std::string::npos);
		EXPECT_EQ(qr.GetExplainResults().find("\"scan\""), std::string::npos);
	}

	{
		// Execute the same query after indexes optimization
		AwaitIndexOptimization(nsName);
		QueryResults qr;
		ExecuteAndVerifyWithSql(q, qr);
		// Expecting 'id' as a sort index and filtering by index
		EXPECT_NE(qr.GetExplainResults().find(",\"sort_index\":\"id\","), std::string::npos);
		EXPECT_NE(qr.GetExplainResults().find(",\"method\":\"index\","), std::string::npos);
		EXPECT_EQ(qr.GetExplainResults().find("\"scan\""), std::string::npos);
	}
}

TEST_F(QueriesApi, MergedQueryIdLimitSortsAllRows) {
	// merged_query_id() is not a local sort entry, so the following hash field must still force a full read.
	// Otherwise LIMIT keeps the first matches in scan order and sorts only that page.
	const std::string nsName = "merged_query_id_limit_sort";
	rt.OpenNamespace(nsName);
	rt.AddIndex(nsName, reindexer::IndexDef{"id", {"id"}, "hash", "int", IndexOpts{}.PK()});
	// Row order is the opposite of id order. A backwards scan of the first LIMIT rows is then {1, 2}.
	for (int id : {4, 3, 2, 1}) {
		rt.UpsertJSON(nsName, fmt::format(R"({{"id":{}}})", id));
	}

	QueryResults qr = rt.Select(Query(nsName).Sort("merged_query_id()", SortOrder::Asc).Sort("id", SortOrder::Desc).Limit(2));
	std::vector<int> ids;
	ids.reserve(qr.Count());
	for (auto it : qr) {
		ids.emplace_back(it.GetItem()["id"].As<int>());
	}
	EXPECT_EQ(ids, (std::vector<int>{4, 3}));
}

TEST_F(QueriesApi, MergedQueryIdForcedSortRejected) {
	const std::string nsMain = "merged_query_id_forced_main";
	const std::string nsMerge = "merged_query_id_forced_merge";
	for (const std::string& ns : {nsMain, nsMerge}) {
		rt.OpenNamespace(ns);
		rt.AddIndex(ns, reindexer::IndexDef{"id", {"id"}, "hash", "int", IndexOpts{}.PK()});
	}
	rt.UpsertJSON(nsMain, R"({"id":1})");
	rt.UpsertJSON(nsMerge, R"({"id":2})");

	QueryResults qr;
	const Error err = rt.SelectErr(Query(nsMain).Merge(Query(nsMerge)).Sort("merged_query_id()", SortOrder::Asc, {1, 0}), qr);
	EXPECT_EQ(err, Error(errLogic, "Force sort could not be performed by expression")) << err.what();
}

TEST_F(QueriesApi, DuplicateSortExpression) {
	const std::string nsName = "duplicate_sort_expr";
	rt.OpenNamespace(nsName);
	rt.AddIndex(nsName, reindexer::IndexDef{"id", {"id"}, "hash", "int", IndexOpts{}.PK()});
	rt.AddIndex(nsName, reindexer::IndexDef{"year", {"year"}, "tree", "int", IndexOpts{}});
	rt.AddIndex(nsName, reindexer::IndexDef{"idxname", {"idxjson"}, "tree", "int", IndexOpts{}});
	rt.UpsertJSON(nsName, R"({"id":1,"year":2,"idxjson":3})");

	const auto expectDuplicate = [&](const Query& q, std::string_view expression) {
		QueryResults qr;
		const Error err = rt.SelectErr(q, qr);
		EXPECT_EQ(err, Error(errQueryExec, "You cannot sort by the same expression twice: {}", expression)) << err.what();
	};

	expectDuplicate(Query(nsName).Sort("year", SortOrder::Asc).Sort("year", SortOrder::Desc), "year");
	expectDuplicate(Query(nsName).Sort("year + 1", SortOrder::Asc).Sort("(year + 1)", SortOrder::Desc), "(year + 1)");
	expectDuplicate(Query(nsName).Sort("2 * year", SortOrder::Asc).Sort("year * 2", SortOrder::Asc), "year * 2");
	expectDuplicate(Query(nsName).Sort("year + 1 + 2", SortOrder::Asc).Sort("year + 3", SortOrder::Asc), "year + 3");
	expectDuplicate(Query(nsName).Sort("merged_query_id()", SortOrder::Asc).Sort("merged_query_id()", SortOrder::Desc),
					"merged_query_id()");
	expectDuplicate(Query(nsName).Sort("merged_query_id()", SortOrder::Asc).Sort("(merged_query_id())", SortOrder::Asc),
					"(merged_query_id())");
	expectDuplicate(Query(nsName).Sort("merged_query_id() + year", SortOrder::Asc).Sort("(merged_query_id() + year)", SortOrder::Asc),
					"(merged_query_id() + year)");
	expectDuplicate(Query(nsName).Merge(Query(nsName)).Sort("merged_query_id()", SortOrder::Asc).Sort("merged_query_id()", SortOrder::Asc),
					"merged_query_id()");
	expectDuplicate(Query(nsName).Sort("idxname", SortOrder::Asc).Sort("idxjson", SortOrder::Asc), "idxjson");
	expectDuplicate(Query(nsName).Sort("idxname + 1", SortOrder::Asc).Sort("idxjson + 1", SortOrder::Asc), "idxjson + 1");

	QueryResults qr = rt.Select(Query(nsName).Sort("year + 1", SortOrder::Asc).Sort("1 + year", SortOrder::Asc));
	EXPECT_EQ(qr.Count(), 1);
	qr = rt.Select(Query(nsName).Sort("merged_query_id()", SortOrder::Asc).Sort("id", SortOrder::Asc));
	EXPECT_EQ(qr.Count(), 1);
}

TEST_F(QueriesApi, TestCsvParsing) {
	std::vector<std::vector<std::string_view>> fieldsArr{
		{"field0", "", "\"field1\"", "field2", "", "", "", "field3", "field4", "", "", "field5", ""},
		{"", "", "\"field6\"", "field7", "field8", "field9", "", "", "", "", "", "field10", "field11"},
		{"field12", "field13", "\"field14\"", "", "", "", "", "field15", "field16", "", "", "field17", "field18"},
		{"", "", "\"field19\"", "field20", "", "", "", "field21", "", "", "field22", "", ""},
		{"", "", "\"\"", "", "", "", "", "", "", "", "", "", ""},
		{"", "field23", "\"field24\"", "field25", "", "", "", "", "field26", "", "", "", ""}};

	std::string_view dblQuote = "\"\"";

	for (const auto& fields : fieldsArr) {
		std::stringstream ss;
		for (size_t i = 0; i < fields.size(); ++i) {
			if (i == 2) {
				ss << dblQuote << fields[i] << dblQuote;
			} else {
				ss << fields[i];
			}
			if (i < fields.size() - 1) {
				ss << ',';
			}
		}

		auto resFields = parseCSVRow(ss.str());
		ASSERT_EQ(resFields.size(), fields.size());

		for (size_t i = 0; i < fields.size(); ++i) {
			ASSERT_EQ(resFields[i], fields[i]);
		}
	}
}

TEST_F(QueriesApi, TestCsvProcessingWithSchema) {
	using namespace std::string_literals;
	std::array<const std::string, 3> nsNames = {"csv_test1", "csv_test2", "csv_test3"};

	auto openNs = [this](std::string_view nsName) {
		rt.OpenNamespace(nsName);
		rt.AddIndex(nsName, reindexer::IndexDef{"id", {"id"}, "hash", "int", IndexOpts{}.PK()});
	};

	for (auto& nsName : nsNames) {
		openNs(nsName);
	}

	const std::string jsonschema = R"!(
	{
		"required":
		[
			"id",
			"Field0",
			"Field1",
			"Field2",
			"Field3",
			"Field4",
			"Field5",
			"Field6",
			"Field7",
			"quoted_field",
			"join_field",
			"Array_level0_id_0",
			"Array_level0_id_1",
			"Array_level0_id_2",
			"Array_level0_id_3",
			"Array_level0_id_4",
			"Object_level0_id_0",
			"Object_level0_id_1",
			"Object_level0_id_2",
			"Object_level0_id_3",
			"Object_level0_id_4"
		],
		"properties":
		{
			"id": { "type": "int" },
			"Field0": { "type": "string" },
			"Field1": { "type": "string" },
			"Field2": { "type": "string" },
			"Field3": { "type": "string" },
			"Field4": { "type": "string" },
			"Field5": { "type": "string" },
			"Field6": { "type": "string" },
			"Field7": { "type": "string" },

			"quoted_field":{ "type": "string" },
			"join_field": { "type": "int" },

			"Array_level0_id_0":{"items":{"type": "string"},"type": "array"},
			"Array_level0_id_1":{"items":{"type": "string"},"type": "array"},
			"Array_level0_id_2":{"items":{"type": "string"},"type": "array"},
			"Array_level0_id_3":{"items":{"type": "string"},"type": "array"},
			"Array_level0_id_4":{"items":{"type": "string"},"type": "array"}

			"Object_level0_id_0":{"additionalProperties": false,"type": "object"},
			"Object_level0_id_1":{"additionalProperties": false,"type": "object"},
			"Object_level0_id_2":{"additionalProperties": false,"type": "object"},
			"Object_level0_id_3":{"additionalProperties": false,"type": "object"},
			"Object_level0_id_4":{"additionalProperties": false,"type": "object"}
		},
		"additionalProperties": false,
		"type": "object"
	})!";

	rt.SetSchema(nsNames[0], jsonschema);
	int fieldNum = 0;
	const auto addItem = [&fieldNum, this](int id, std::string_view nsName, bool needJoinField = true) {
		reindexer::WrSerializer ser;
		{
			reindexer::JsonBuilder json{ser};
			json.Put("id", id);
			json.Put(fmt::format("Field{}", fieldNum), fmt::format("field_{}_data", fieldNum));
			++fieldNum;
			json.Put(fmt::format("Field{}", fieldNum), fmt::format("field_{}_data", fieldNum));
			++fieldNum;
			json.Put(fmt::format("Field{}", fieldNum), fmt::format("field_{}_data", fieldNum));
			++fieldNum;
			json.Put(fmt::format("Field{}", fieldNum), fmt::format("field_{}_data", fieldNum));
			json.Put("quoted_field", "\"field_with_\"quoted\"");
			if (needJoinField) {
				json.Put("join_field", id % 3);
			}
			{
				auto data0 = json.Array(fmt::format("Array_level0_id_{}", id));
				for (int i = 0; i < 5; ++i) {
					data0.Put(reindexer::TagName::Empty(), fmt::format("array_data_0_{}", i));
				}
				data0.Put(reindexer::TagName::Empty(), std::string("\"arr_quoted_field(\"this is quoted too\")\""));
			}
			{
				auto data0 = json.Object(fmt::format("Object_level0_id_{}", id));
				for (int i = 0; i < 5; ++i) {
					data0.Put(fmt::format("Object_{}", i), fmt::format("object_data_0_{}", i));
				}
				data0.Put("Quoted Field lvl0", "\"obj_quoted_field(\"this is quoted too\")\"");
				{
					auto data1 = data0.Object(fmt::format("Object_level1_id_{}", id));
					for (int j = 0; j < 5; ++j) {
						data1.Put(fmt::format("objectData1 {}", j), fmt::format("objectData1 {}", j));
					}
					data1.Put("Quoted Field lvl1", "\"obj_quoted_field(\"this is quoted too\")\"");
				}
			}
		}
		Item item(rt.NewItem(nsName));
		ASSERT_TRUE(item.Status().ok()) << item.Status().what();
		auto err = item.FromJSON(ser.Slice());
		ASSERT_TRUE(err.ok()) << err.what();
		ASSERT_TRUE(item.Status().ok()) << item.Status().what();
		Upsert(nsName, item);
	};

	for (auto& nsName : nsNames) {
		for (int i = 0; i < 5; i++) {
			addItem(i, nsName, !(i == 4 && nsName == "csv_test1"));	 // one item for check when item without joined nss
			fieldNum -= 2;
		}
	}

	const auto q = Query{nsNames[0]}
					   .Join(LeftJoin, Query(nsNames[1]), OpAnd, "join_field", CondEq, "join_field")
					   .Join(LeftJoin, Query(nsNames[2]), OpAnd, "id", CondEq, "join_field");
	auto qr = rt.Select(q);

	for (auto& ordering : std::array<reindexer::CsvOrdering, 2>{qr.GetSchema(0)->MakeCsvTagOrdering(qr.GetTagsMatcher(0)),
																qr.ToLocalQr().MakeCSVTagOrdering(std::numeric_limits<int>::max(), 0)}) {
		auto csv2jsonSchema = [&ordering, &qr] {
			std::vector<std::string> res;
			for (auto tag : ordering) {
				const auto tm = qr.GetTagsMatcher(0);
				res.emplace_back(tm.tag2name(tag));
			}
			res.emplace_back("joined_nss_map");
			return res;
		}();

		reindexer::WrSerializer serCsv, serJson;
		for (auto& q : qr) {
			auto err = q.GetCSV(serCsv, ordering);
			ASSERT_TRUE(err.ok()) << err.what();

			err = q.GetJSON(serJson, false);
			ASSERT_TRUE(err.ok()) << err.what();

			gason::JsonParser parserCsv, parserJson;
			auto converted = parserCsv.Parse(std::string_view(csv2json(serCsv.Slice(), csv2jsonSchema)));
			auto orig = parserJson.Parse(serJson.Slice());

			// for check that all tags related to joined nss from json-result are present in csv-result
			std::set<std::string_view> checkJoinedNssTags;
			for (const auto& node : orig) {
				if (std::string_view(node.key).substr(0, 7) == "joined_") {
					checkJoinedNssTags.insert(node.key);
				}
			}

			for (const auto& fieldName : csv2jsonSchema) {
				if (fieldName == "joined_nss_map" && !converted[fieldName].isEmpty()) {
					EXPECT_EQ(converted[fieldName].value.getTag(), gason::JsonTag::OBJECT);
					for (auto& node : converted[fieldName]) {
						EXPECT_TRUE(!orig[node.key].isEmpty()) << "not found joined data: " << node.key;
						auto origStr = reindexer::stringifyJson(orig[node.key]);
						auto convertedStr = reindexer::stringifyJson(node);
						EXPECT_EQ(origStr, convertedStr);
						checkJoinedNssTags.erase(node.key);
					}
					continue;
				}
				if (converted[fieldName].isEmpty() || orig[fieldName].isEmpty()) {
					EXPECT_TRUE(converted[fieldName].isEmpty() && orig[fieldName].isEmpty()) << "fieldName: " << fieldName;
					continue;
				}
				switch (orig[fieldName].value.getTag()) {
					case gason::JsonTag::NUMBER:
						EXPECT_EQ(orig[fieldName].As<int>(), converted[fieldName].As<int>());
						break;
					case gason::JsonTag::STRING:
						EXPECT_EQ(orig[fieldName].As<std::string>(), converted[fieldName].As<std::string>());
						break;
					case gason::JsonTag::OBJECT:
					case gason::JsonTag::ARRAY: {
						auto origStr = reindexer::stringifyJson(orig[fieldName]);
						auto convertedStr = reindexer::stringifyJson(converted[fieldName]);
						EXPECT_EQ(origStr, convertedStr);
					} break;
					case gason::JsonTag::DOUBLE:
					case gason::JsonTag::JFALSE:
					case gason::JsonTag::JTRUE:
					case gason::JsonTag::JSON_NULL:
					case gason::JsonTag::EMPTY:
						break;
				}
			}

			EXPECT_TRUE(checkJoinedNssTags.empty());
			serCsv.Reset();
			serJson.Reset();
		}
	}
}

TEST_F(QueriesApi, ConvertStringToDoubleDuringSorting) {
	using namespace std::string_literals;
	const std::string nsName = "ns_convert_string_to_double_during_sorting";
	rt.OpenNamespace(nsName);
	rt.AddIndex(nsName, reindexer::IndexDef{"id", {"id"}, "hash", "int", IndexOpts{}.PK()});
	rt.AddIndex(nsName, reindexer::IndexDef{"str_idx", {"str_idx"}, "hash", "string", IndexOpts{}});

	const auto addItem = [&](int id, std::string_view strIdx, std::string_view strFld) {
		reindexer::WrSerializer ser;
		{
			reindexer::JsonBuilder json{ser};
			json.Put("id", id);
			json.Put("str_idx", strIdx);
			json.Put("str_fld", strFld);
		}
		Item item(rt.NewItem(nsName));
		ASSERT_TRUE(item.Status().ok()) << item.Status().what();
		auto err = item.FromJSON(ser.Slice());
		ASSERT_TRUE(err.ok()) << err.what();
		ASSERT_TRUE(item.Status().ok()) << item.Status().what();
		Upsert(nsName, item);
		ASSERT_TRUE(item.Status().ok()) << item.Status().what();
	};
	addItem(0, "123.5", "123.5");
	addItem(1, " 23.5", " 23.5");
	addItem(2, "3.5 ", "3.5 ");
	addItem(3, " .5", " .5");
	addItem(4, " .15 ", " .15 ");
	addItem(10, "123.5 and something", "123.5 and something");
	addItem(11, " 23.5 and something", " 23.5 and something");
	addItem(12, "3.5 and something", "3.5 and something");
	addItem(13, " .5 and something", " .5 and something");

	for (const auto& f : {"str_idx"s, "str_fld"s}) {
		Query q = Query{nsName}.Where("id", CondLt, 5).Sort("2 * "s + f, SortOrder::Asc).Strict(StrictModeNames);
		auto qr = rt.Select(q);
		int prevId = 10;
		for (auto& it : qr) {
			ASSERT_TRUE(it.Status().ok()) << it.Status().what();
			const auto item = it.GetItem();
			ASSERT_TRUE(item.Status().ok()) << item.Status().what();
			const auto currId = item["id"].As<int>();
			EXPECT_LT(currId, prevId);
			prevId = currId;
		}
	}

	for (const auto& f : {"str_idx"s, "str_fld"s}) {
		Query q = Query{nsName}.Where("id", CondGt, 5).Sort("2 * "s + f, SortOrder::Asc).Strict(StrictModeNames);
		reindexer::QueryResults qr;
		auto err = rt.reindexer->Select(q, qr);
		EXPECT_FALSE(err.ok());
		EXPECT_THAT(err.what(), testing::MatchesRegex("Can't convert '.*' to number"));
	}
}

std::string print(const reindexer::Query& q, reindexer::QueryResults::Iterator& currIt, reindexer::QueryResults::Iterator& prevIt,
				  const reindexer::QueryResults& qr) {
	assertrx(currIt.Status().ok());
	std::string res = '\n' + q.GetSQL() + "\ncurr: ";
	reindexer::WrSerializer ser;
	const auto err = currIt.GetJSON(ser, false);
	assertrx(err.ok());
	res += ser.Slice();
	if (prevIt != qr.end()) {
		assertrx(prevIt.Status().ok());
		res += "\nprev: ";
		ser.Reset();
		const auto err = prevIt.GetJSON(ser, false);
		assertrx(err.ok());
		res += ser.Slice();
	}
	return res;
}

void QueriesApi::sortByNsDifferentTypesImpl(std::string_view fillingNs, const reindexer::Query& qTemplate, const std::string& sortPrefix) {
	const auto addItem = [&](int id, const auto& v) {
		reindexer::WrSerializer ser;
		{
			reindexer::JsonBuilder json{ser};
			json.Put("id", id);
			json.Put("value", v);
			{
				auto obj = json.Object("object");
				obj.Put("nested_value", v);
			}
		}
		Item item(rt.NewItem(fillingNs));
		ASSERT_TRUE(item.Status().ok()) << item.Status().what();
		const auto err = item.FromJSON(ser.Slice());
		ASSERT_TRUE(err.ok()) << err.what();
		ASSERT_TRUE(item.Status().ok()) << item.Status().what();
		Upsert(fillingNs, item);
		ASSERT_TRUE(item.Status().ok()) << item.Status().what();
	};
	for (int id = 0; id < 100; ++id) {
		addItem(id, id);
	}
	for (int id = 100; id < 200; ++id) {
		addItem(id, int64_t(id));
	}
	for (int id = 200; id < 300; ++id) {
		addItem(id, double(id) + 0.5);
	}
	for (int id = 500; id < 600; ++id) {
		addItem(id, std::to_string(id));
	}
	for (int id = 600; id < 700; ++id) {
		addItem(id, std::to_string(id) + RandString());
	}
	for (int id = 700; id < 800; ++id) {
		addItem(id, char('a' + (id % 100) / 10) + std::string{char('a' + id % 10)} + RandString());
	}

	const auto check = [&](CondType cond, std::vector<int> values, const char* expectedErr = nullptr) {
		for (auto sortOrder : {SortOrder::Asc, SortOrder::Desc}) {
			for (const char* sortField : {"value", "object.nested_value"}) {
				auto q = qTemplate;
				q.Where("id", cond, values).Sort(sortPrefix + sortField, sortOrder);
				reindexer::QueryResults qr;
				const auto err = rt.reindexer->Select(q, qr);
				if (expectedErr) {
					EXPECT_FALSE(err.ok()) << q.GetSQL();
					EXPECT_STREQ(err.what(), expectedErr) << q.GetSQL();
				} else {
					ASSERT_TRUE(err.ok()) << err.what() << '\n' << q.GetSQL();
					switch (cond) {
						case CondRange:
							EXPECT_EQ(qr.Count(), values.at(1) - values.at(0) + 1) << q.GetSQL();
							break;
						case CondSet:
						case CondEq:
							EXPECT_EQ(qr.Count(), values.size()) << q.GetSQL();
							break;
						case CondAny:
						case CondEmpty:
						case CondLike:
						case CondDWithin:
						case CondLt:
						case CondLe:
						case CondGt:
						case CondGe:
						case CondAllSet:
						case CondKnn:
							assert(0);
					}
					int prevId = 10000 * (sortOrder == SortOrder::Desc ? 1 : -1);
					auto prevIt = qr.end();
					for (auto& it : qr) {
						ASSERT_TRUE(it.Status().ok()) << it.Status().what() << print(q, it, prevIt, qr);
						const auto item = it.GetItem();
						ASSERT_TRUE(item.Status().ok()) << item.Status().what() << print(q, it, prevIt, qr);
						const auto currId = item["id"].As<int>();
						if (sortOrder == SortOrder::Desc) {
							EXPECT_LT(currId, prevId) << print(q, it, prevIt, qr);
						} else {
							EXPECT_GT(currId, prevId) << print(q, it, prevIt, qr);
						}
						prevId = currId;
						prevIt = it;
					}
				}
			}
		}
	};
	// same types
	for (int id : {0, 100, 200, 500, 600, 700}) {
		check(CondRange, {id, id + 99});
	}
	// numeric types
	check(CondRange, {0, 299});
	// string
	check(CondRange, {500, 799});
	// different types
	for (int i = 0; i < 10; ++i) {
		check(CondSet, {rand() % 100 + 100, 500 + rand() % 300}, "Not comparable types: string and int64");
		check(CondSet, {rand() % 100 + 200, 500 + rand() % 300}, "Not comparable types: string and double");
	}
}

TEST_F(QueriesApi, SortByJoinedNsDifferentTypes) {
	const std::string nsMain{"sort_by_joined_ns_different_types_main"};
	const std::string nsRight{"sort_by_joined_ns_different_types_right"};
	rt.OpenNamespace(nsMain);
	rt.AddIndex(nsMain, reindexer::IndexDef{"id", {"id"}, "hash", "int", IndexOpts{}.PK()});
	rt.OpenNamespace(nsRight);
	rt.AddIndex(nsRight, reindexer::IndexDef{"id", {"id"}, "hash", "int", IndexOpts{}.PK()});
	for (int id = 0; id < 1000; ++id) {
		Item item(rt.NewItem(nsMain));
		ASSERT_TRUE(item.Status().ok()) << item.Status().what();
		item["id"] = id;
		ASSERT_TRUE(item.Status().ok()) << item.Status().what();
		Upsert(nsMain, item);
		ASSERT_TRUE(item.Status().ok()) << item.Status().what();
	}

	sortByNsDifferentTypesImpl(nsRight, Query{nsMain}.InnerJoin(Query{nsRight}, "id", CondEq, "id"), nsRight + '.');
}

TEST_F(QueriesApi, SortByFieldWithDifferentTypes) {
	const std::string nsName{"sort_by_field_different_types"};
	rt.OpenNamespace(nsName);
	rt.AddIndex(nsName, reindexer::IndexDef{"id", {"id"}, "hash", "int", IndexOpts{}.PK()});
	sortByNsDifferentTypesImpl(nsName, Query{nsName}, "");
}

TEST_F(QueriesApi, SubqueryConditionWithForcedSort) {
	constexpr std::string_view ns = "subquery_condition_forced_sort";
	rt.OpenNamespace(ns);
	rt.AddIndex(ns, reindexer::IndexDef{"id", {"id"}, "hash", "int", IndexOpts{}.PK()});
	for (int id = 0; id < 3; ++id) {
		auto item = rt.NewItem(ns);
		item["id"] = id;
		rt.Upsert(ns, item);
	}
	for (const auto order : {SortOrder::Asc, SortOrder::Desc}) {
		for (const int value : {1, 10}) {
			auto subquery = Query{ns}.Select("id").Sort("id", order, {2, 0});
			const auto query = Query{ns}.Not().Where(std::move(subquery), CondEq, {value});
			SCOPED_TRACE(query.GetSQL());
			ASSERT_EQ(Impl(query).SubQueries().size(), 1);
			const auto original = Impl(Impl(query).SubQueries().front());
			EXPECT_FALSE(original.GetSortingEntries().empty());
			EXPECT_FALSE(original.ForcedSortOrder().empty());
			EXPECT_EQ(query, Query::FromSQL(query.GetSQL()));
			EXPECT_EQ(query, Query::FromJSON(query.GetJSON()));
			const auto result = rt.Select(query);
			EXPECT_EQ(result.Count(), value == 1 ? 0 : 3);
		}
	}
	// With LIMIT, forced ordering determines which value reaches the outer condition.
	const auto subquery = Query{ns}.Select("id").Sort("id", SortOrder::Asc, {2, 0}).Limit(1);
	for (const int value : {0, 2}) {
		const auto query = Query{ns}.Where(Query{subquery}, CondEq, {value});
		SCOPED_TRACE(query.GetSQL());
		ASSERT_EQ(Impl(query).SubQueries().size(), 1);
		EXPECT_EQ(Impl(query).SubQueries().front(), subquery);
		EXPECT_EQ(query, Query::FromSQL(query.GetSQL()));
		EXPECT_EQ(query, Query::FromJSON(query.GetJSON()));
		const auto result = rt.Select(query);
		EXPECT_EQ(result.Count(), value == 2 ? 3 : 0);
	}
}

TEST_F(QueriesApi, SerializeDeserialize) {
	Query queries[]{
		Query(default_namespace).Where(Query(default_namespace), CondAny, VariantArray{}),
		Query(default_namespace).Where(kFieldNameUuidArr, CondRange, reindexer_tests_tools::randHeterogeneousUuidArray(2, 2)),
		Query(default_namespace)
			.WhereComposite(kCompositeFieldUuidName, CondRange,
							{VariantArray::Create(reindexer_tests_tools::nilUuid(), RandString()),
							 VariantArray::Create(reindexer_tests_tools::randUuid(), RandString())}),
		Query(default_namespace).Where(Query(default_namespace).Where(kFieldNameId, CondEq, 10), CondAny, VariantArray{}),
		Query(default_namespace).Not().Where(Query(default_namespace), CondEmpty, VariantArray{}),
		Query(default_namespace).Where(kFieldNameId, CondLt, Query(default_namespace).Aggregate(AggAvg, {kFieldNameId})),
		Query(default_namespace)
			.Where(kFieldNameGenre, CondSet, Query(joinNs).Select(kFieldNameGenre).Where(kFieldNameId, CondSet, {10, 20, 30, 40})),

		Query(default_namespace).Where(Query(joinNs).Select(kFieldNameGenre).Where(kFieldNameId, CondGt, 10), CondSet, {10, 20, 30, 40}),
		Query(default_namespace)
			.Where(Query(joinNs).Select(kFieldNameGenre).Where(kFieldNameId, CondGt, 10).Offset(1), CondSet, {10, 20, 30, 40}),
		Query(default_namespace)
			.Where(Query(joinNs).Where(kFieldNameId, CondGt, 10).Aggregate(AggMax, {kFieldNameGenre}), CondRange, {48, 50}),
		Query(default_namespace).Where(Query(joinNs).Where(kFieldNameId, CondGt, 10).ReqTotal(), CondGt, {50}),
		Query(default_namespace)
			.Debug(LogTrace)
			.Where(kFieldNameGenre, CondEq, 5)
			.Not()
			.Where(Query(default_namespace).Where(kFieldNameGenre, CondEq, 5), CondAny, VariantArray{})
			.Or()
			.Where(kFieldNameGenre, CondSet, Query(joinNs).Select(kFieldNameGenre).Where(kFieldNameId, CondSet, {10, 20, 30, 40}))
			.Not()
			.OpenBracket()
			.Where(kFieldNameYear, CondRange, {2001, 2020})
			.Or()
			.Where(kFieldNameName, CondLike, RandLikePattern())
			.Or()
			.Where(Query(joinNs).Where(kFieldNameYear, CondEq, 2000 + rand() % 210), CondEmpty, VariantArray{})
			.CloseBracket()
			.Or()
			.Where(kFieldNamePackages, CondSet, RandIntVector(5, 10000, 50))
			.OpenBracket()
			.Where(kFieldNameNumeric, CondLt, std::to_string(600))
			.Not()
			.OpenBracket()
			.Where(kFieldNamePackages, CondSet, RandIntVector(5, 10000, 50))
			.Where(kFieldNameGenre, CondLt, 6)
			.Or()
			.Where(kFieldNameId, CondLt, Query(default_namespace).Aggregate(AggAvg, {kFieldNameId}))
			.CloseBracket()
			.Not()
			.Where(Query(joinNs).Where(kFieldNameId, CondGt, 10).Aggregate(AggMax, {kFieldNameGenre}), CondRange, {48, 50})
			.Or()
			.Where(kFieldNameYear, CondEq, 10)
			.CloseBracket(),

		Query(default_namespace)
			.Where(kCompositeFieldIdTemp, CondEq, Query(default_namespace).Select(kCompositeFieldIdTemp).Where(kFieldNameId, CondGt, 10)),
		Query(default_namespace)
			.Where(Query(default_namespace).Select(kCompositeFieldUuidName).Where(kFieldNameId, CondGt, 10), CondRange,
				   {VariantArray::Create(reindexer_tests_tools::nilUuid(), RandString()),
					VariantArray::Create(reindexer_tests_tools::randUuid(), RandString())}),
		Query(default_namespace)
			.Where(Query(default_namespace).Select(kCompositeFieldAgeGenre).Where(kFieldNameId, CondGt, 10).Limit(10), CondLe,
				   {Variant(VariantArray::Create(rand() % 50, rand() % 50))}),

		Query(default_namespace)
			.Where(reindexer::expressions::ArithmeticExpression(std::string(kFieldNameAge) + "*2+1"), CondEq, VariantArray{Variant{21}}),
		Query(default_namespace)
			.Where(kFieldNameAge, CondLt, reindexer::expressions::ArithmeticExpression(std::string(kFieldNameYear) + "-2000")),
		Query(default_namespace)
			.Where(reindexer::expressions::ArithmeticExpression(std::string(kFieldNameAge) + "*2"), CondGe,
				   reindexer::expressions::ArithmeticExpression("(" + std::string(kFieldNameYear) + "-2000)*2")),
		Query(default_namespace)
			.Where(reindexer::expressions::ArithmeticExpression("flat_array_len(" + std::string(kFieldNamePackages) + ")+1"), CondGt,
				   kFieldNameYear),
		Query(default_namespace)
			.Where(kFieldNameGenre, CondEq, 5)
			.Or()
			.OpenBracket()
			.Not()
			.Where(reindexer::expressions::ArithmeticExpression("now(sec)-" + std::string(kFieldNameAge)), CondLt,
				   VariantArray{Variant{100}})
			.CloseBracket(),
		Query(default_namespace)
			.Where(reindexer::expressions::ArithmeticExpression(std::string(kFieldNameAge) + "+1"), CondGt,
				   Query(joinNs).Select(kFieldNameAge).Where(kFieldNameId, CondEq, 1)),
		Query(default_namespace)
			.Where(Query(joinNs).Select(kFieldNameAge).Where(kFieldNameId, CondEq, 1), CondLe,
				   reindexer::expressions::ArithmeticExpression(std::string(kFieldNameYear) + "-2000")),
		Query(default_namespace).Where(reindexer::expressions::ArithmeticExpression("now()"), CondGt, Query(joinNs).Select(kFieldNameYear)),
		Query(default_namespace)
			.Where(Query(joinNs).Select(kFieldNameYear), CondLt, reindexer::expressions::ArithmeticExpression("now()-60")),
		Query(default_namespace).Where(Query(joinNs).Select(kFieldNameYear), CondLt, reindexer::functions::Now()),
		Query(default_namespace)
			.Where(reindexer::functions::FlatArrayLen(std::string(kFieldNamePackages)), CondEq,
				   Query(joinNs).Select(kFieldNameAge).Where(kFieldNameId, CondEq, 1)),
		Query(default_namespace)
			.Where(kFieldNameGenre, CondEq, 5)
			.Or()
			.OpenBracket()
			.Not()
			.Where(Query(joinNs).Select(kFieldNameAge), CondEq,
				   reindexer::expressions::ArithmeticExpression(std::string(kFieldNameAge) + "*2"))
			.CloseBracket(),
	};
	for (Query& q : queries) {
		reindexer::WrSerializer wser;
		BindingCapabilities caps{kBindingCapabilityQrIdleTimeouts | kBindingCapabilityResultsWithShardIDs |
								 kBindingCapabilityIncarnationTags | kBindingCapabilityComplexRank | kBindingCapabilityQueryFormatV2};
		Impl(q).Serialize(wser, Normal, caps.GetQueryFormat());
		reindexer::Serializer rser(wser.Slice());
		const auto deserializedQuery = QueryImpl::Deserialize(rser, caps.GetQueryFormat());
		EXPECT_EQ(q, deserializedQuery) << "Origin query:\n" << q.GetSQL() << "\nDeserialized query:\n" << deserializedQuery.GetSQL();
	}
}

TEST_F(QueriesApi, DeserializeRejectsBogusValuesCount) {
	auto expectParseBin = [](reindexer::WrSerializer& wser, std::string_view messagePart, int code = errParseBin) {
		reindexer::Serializer rser(wser.Slice());
		try {
			std::ignore = QueryImpl::Deserialize(rser, QueryFormatV2);
			FAIL() << "expected deserialization error";
		} catch (const reindexer::Error& err) {
			EXPECT_EQ(err.code(), code) << err.what();
			EXPECT_THAT(err.what(), ::testing::HasSubstr(messagePart)) << err.what();
		}
	};

	{
		reindexer::WrSerializer wser;
		wser.PutVarUint(QueryFormatV2);
		wser.PutVString(default_namespace);
		wser.PutVarUint(QueryExpressions);
		wser.PutVarUint(ExpressionTypeArithmetic);
		wser.PutVString(std::string(kFieldNameAge) + "*2");
		wser.PutVarUint(OpAnd);
		wser.PutVarUint(CondEq);
		wser.PutVarUint(ExpressionTypeValues);
		wser.PutVarUint(1'000'000'000'000'000ULL);
		wser.PutVarUint(QueryEnd);
		wser.PutVarUint(0);
		wser.PutVarUint(0);
		expectParseBin(wser, "values count");
	}
	{
		reindexer::WrSerializer wser;
		wser.PutVarUint(QueryFormatV2);
		wser.PutVString(default_namespace);
		wser.PutVarUint(QueryCondition);
		wser.PutVString(kFieldNameAge);
		wser.PutVarUint(OpAnd);
		wser.PutVarUint(CondEq);
		wser.PutVarUint(1'000'000'000'000'000ULL);
		wser.PutVarUint(QueryEnd);
		wser.PutVarUint(0);
		wser.PutVarUint(0);
		expectParseBin(wser, "values count");
	}
	{
		// The buffer ends on the missing second value. A trailing QueryEnd cannot stand in for it:
		// QueryEnd and KeyValueType::Tuple are both 11, so that byte would be parsed as a tuple.
		reindexer::WrSerializer wser;
		wser.PutVarUint(QueryFormatV2);
		wser.PutVString(default_namespace);
		wser.PutVarUint(QueryExpressions);
		wser.PutVarUint(ExpressionTypeArithmetic);
		wser.PutVString(std::string(kFieldNameAge) + "*2");
		wser.PutVarUint(OpAnd);
		wser.PutVarUint(CondEq);
		wser.PutVarUint(ExpressionTypeValues);
		wser.PutVarUint(2);
		wser.PutVariant(reindexer::Variant{1});
		const auto missingValueAt = wser.Slice().size();
		expectParseBin(wser, fmt::format("pos={},len={}", missingValueAt, missingValueAt));
	}
	{
		// One value is a tuple. The outer count is 1, so the unread-byte check on the value list does not see the
		// inner count. That count must be rejected before reserve.
		reindexer::WrSerializer wser;
		wser.PutVarUint(QueryFormatV2);
		wser.PutVString(default_namespace);
		wser.PutVarUint(QueryExpressions);
		wser.PutVarUint(ExpressionTypeArithmetic);
		wser.PutVString(std::string(kFieldNameAge) + "*2");
		wser.PutVarUint(OpAnd);
		wser.PutVarUint(CondEq);
		wser.PutVarUint(ExpressionTypeValues);
		wser.PutVarUint(1);
		wser.PutVarUint(reindexer::KeyValueType{reindexer::KeyValueType::Tuple{}}.ToNumber());
		wser.PutVarUint(1'000'000'000'000'000ULL);
		expectParseBin(wser, "values count");
	}
	{
		reindexer::VariantArray point;
		point.emplace_back(1);
		point.emplace_back(2);
		reindexer::WrSerializer wser;
		wser.PutVarUint(QueryFormatV2);
		wser.PutVString(default_namespace);
		wser.PutVarUint(QueryExpressions);
		wser.PutVarUint(ExpressionTypeArithmetic);
		wser.PutVString(std::string(kFieldNameAge) + "*2");
		wser.PutVarUint(OpAnd);
		wser.PutVarUint(CondEq);
		wser.PutVarUint(ExpressionTypeValues);
		wser.PutVarUint(1);
		wser.PutVariant(reindexer::Variant{point});
		wser.PutVarUint(QueryEnd);
		wser.PutVarUint(0);
		wser.PutVarUint(0);
		reindexer::Serializer rser(wser.Slice());
		const Query expected = Query(default_namespace)
								   .Where(reindexer::expressions::ArithmeticExpression(std::string(kFieldNameAge) + "*2"), CondEq,
										  reindexer::VariantArray{reindexer::Variant{point}});
		EXPECT_EQ(QueryImpl::Deserialize(rser, QueryFormatV2), expected);
	}
	{
		reindexer::WrSerializer wser;
		wser.PutVarUint(QueryFormatV2);
		wser.PutVString(default_namespace);
		wser.PutVarUint(QueryExpressions);
		wser.PutVarUint(ExpressionTypeExpression);
		wser.PutVarUint(1'000'000'000'000'000ULL);
		expectParseBin(wser, "values count");
	}
	{
		reindexer::WrSerializer wser;
		wser.PutVarUint(QueryFormatV2);
		wser.PutVString(default_namespace);
		wser.PutVarUint(QueryAggregation);
		wser.PutVarUint(AggSum);
		wser.PutVarUint(1'000'000'000'000'000ULL);
		expectParseBin(wser, "values count");
	}
	{
		reindexer::WrSerializer wser;
		wser.PutVarUint(QueryFormatV2);
		wser.PutVString(default_namespace);
		wser.PutVarUint(QuerySortIndex);
		wser.PutVString(kFieldNameAge);
		wser.PutVarUint(0);
		wser.PutVarUint(1'000'000'000'000'000ULL);
		expectParseBin(wser, "values count");
	}
	{
		reindexer::WrSerializer wser;
		wser.PutVarUint(QueryFormatV2);
		wser.PutVString(default_namespace);
		wser.PutVarUint(QueryEnd);
		wser.PutVarUint(1'000'000'000'000'000ULL);
		expectParseBin(wser, "values count");
	}
	{
		reindexer::WrSerializer wser;
		wser.PutVarUint(QueryFormatV2);
		wser.PutVString(default_namespace);
		wser.PutVarUint(QueryEnd);
		wser.PutVarUint(0);
		wser.PutVarUint(1'000'000'000'000'000ULL);
		expectParseBin(wser, "values count");
	}
	{
		reindexer::WrSerializer wser;
		wser.PutVarUint(QueryFormatV2);
		wser.PutVString(default_namespace);
		wser.PutVarUint(QueryExpressions);
		wser.PutVarUint(99);
		expectParseBin(wser, "not supported");
	}
	{
		reindexer::WrSerializer wser;
		wser.PutVarUint(QueryFormatV2);
		wser.PutVString(default_namespace);
		wser.PutVarUint(QueryExpressions);
		wser.PutVarUint(ExpressionTypeArithmetic);
		wser.PutVString("");
		expectParseBin(wser, "Empty WHERE arithmetic expression", errParams);
	}
	{
		reindexer::WrSerializer wser;
		wser.PutVarUint(QueryFormatV2);
		wser.PutVString(default_namespace);
		wser.PutVarUint(QueryExpressions);
		wser.PutVarUint(ExpressionTypeValues);
		wser.PutVarUint(0);
		wser.PutVarUint(OpAnd);
		wser.PutVarUint(CondEq);
		wser.PutVarUint(ExpressionTypeValues);
		wser.PutVarUint(0);
		expectParseBin(wser, "Condition = requires at least one value on the left side", errParams);
	}
	{
		reindexer::WrSerializer wser;
		wser.PutVarUint(QueryFormatV2);
		wser.PutVString(default_namespace);
		wser.PutVarUint(QueryExpressions);
		wser.PutVarUint(ExpressionTypeValues);
		wser.PutVarUint(1);
		wser.PutVariant(reindexer::Variant{1});
		wser.PutVarUint(OpAnd);
		wser.PutVarUint(CondEq);
		wser.PutVarUint(ExpressionTypeValues);
		wser.PutVarUint(1);
		wser.PutVariant(reindexer::Variant{1});
		wser.PutVarUint(QueryEnd);
		wser.PutVarUint(0);
		wser.PutVarUint(0);
		reindexer::Serializer rser(wser.Slice());
		EXPECT_EQ(QueryImpl::Deserialize(rser, QueryFormatV2),
				  Query::FromSQL(fmt::format("SELECT * FROM {} WHERE 1 = 1", default_namespace)));
	}
}

TEST_F(QueriesApi, DistinctWithDuplicatesWhereCondTest) {
	for (int id = 0; id < 10; ++id) {
		auto item = GenerateDefaultNsItem(id, 0);
		item[kFieldNameAge] = id / 4;
		Upsert(default_namespace, item);
	}

	auto check = [this](auto&&... args) {
		auto values = VariantArray::Create({std::forward<decltype(args)>(args)...});
		auto q = Query(default_namespace).Distinct(kFieldNameAge).Where(kFieldNameAge, CondEq, values);
		std::sort(values.begin(), values.end());
		auto it = std::unique(values.begin(), values.end());
		values.erase(it, values.end());

		auto qr = rt.Select(q);
		ASSERT_EQ(qr.Count(), values.size());

		unsigned int rows = qr.GetAggregationResults().front().GetDistinctRowCount();
		ASSERT_EQ(rows, values.size());
		VariantArray distincts;
		for (size_t i = 0; i < rows; ++i) {
			auto d = qr.GetAggregationResults().front().GetDistinctRow(i);
			ASSERT_EQ(d.size(), 1);
			distincts.emplace_back(d[0]);
		}
		std::sort(distincts.begin(), distincts.end());
		for (size_t i = 0; i < distincts.size(); ++i) {
			ASSERT_EQ(distincts[i], values[i]);
		}
	};

	check(1);
	check(0, 1);
	check(1, 0, 2);
	check(0, 1, 2);
	check(0, 0, 0, 0, 0);
	check(0, 1, 1, 1, 2);
	check(0, 0, 1, 1, 1, 1, 1, 1);
	check(0, 0, 1, 1, 1, 1, 2, 1);
	check(0, 0, 1, 1, 2, 1, 2, 1);
	check(1, 2, 0, 2, 0, 1, 2, 2, 1, 0);
}

TEST_F(QueriesApi, ExtraSpacesUpdateSQL) {
	{
		SCOPED_TRACE("ExtraSpacesUpdateSQL Step 1");
		Query updateQuery = Query::FromSQL(
			R"(update #config set "profiling.long_queries_logging.update_delete" = {"threshold_us":11, "normalized":false} where "type"='profiling')");
		std::ignore = rt.Update(updateQuery);
	}
	{
		SCOPED_TRACE("ExtraSpacesUpdateSQL Step 2");
		Query updateQuery = Query::FromSQL(
			R"(update #config set "profiling.long_queries_logging.update_delete"={ "threshold_us" : 11, "normalized":false } where "type"='profiling')");
		std::ignore = rt.Update(updateQuery);
	}
	{
		SCOPED_TRACE("ExtraSpacesUpdateSQL Step 3");
		Query updateQuery = Query::FromSQL(
			R"(update #config set "profiling.long_queries_logging.update_delete"={  "threshold_us" : 11,  "normalized": false } where "type" = 'profiling')");
		std::ignore = rt.Update(updateQuery);
	}
}

TEST_F(QueriesApi, EmptyResultForceSortedWithLimitTest) {
	for (int id = 0; id < 10; ++id) {
		auto item = GenerateDefaultNsItem(id, 0);
		item[kFieldNameIsDeleted] = true;
		Upsert(default_namespace, item);
	}

	auto check = [this](Query& q, int expected) {
		QueryResults qr = rt.Select(q);
		ASSERT_EQ(qr.Count(), expected);
	};

	auto query =
		Query(default_namespace).Where(kFieldNameIsDeleted, CondEq, {true}).Sort(kFieldNameGenre, SortOrder::Asc, {1, 2, 3}).Limit(10);
	check(query, 10);
	query.Where(kFieldNameIsDeleted, CondEq, {false});
	check(query, 0);
}

TEST_F(QueriesApi, ExplainWithCacheTest) {
	for (int i = 0; i < 100; ++i) {
		Item item = NewItem(default_namespace);
		item[kFieldNameId] = i * 100;
		item[kFieldNameAge] = 18 + i;
		item[kFieldNameName] = "name";
		Upsert(default_namespace, item);
		saveItem(std::move(item), default_namespace);
	}

	AwaitIndexOptimization(default_namespace);

	const auto q = Query{default_namespace}
					   .Where(kFieldNameAge, CondEq, {18, 19, 20, 21})
					   .Where(kFieldNameName, CondEq, "name")
					   .Sort(kFieldNameName, SortOrder::Asc);
	{
		QueryResults qr;
		ExecuteAndVerifyWithSql(q, qr);
		EXPECT_NE(qr.GetExplainResults().find(",\"method\":\"index\","), std::string::npos);
	}

	{
		QueryResults qr;
		ExecuteAndVerifyWithSql(q, qr);
		EXPECT_NE(qr.GetExplainResults().find(",\"method\":\"index(cached)\","), std::string::npos);
	}
}

TEST_F(QueriesApi, DistinctWithForcedSortAndLimitTest) {
	std::vector<Item> items;
	for (int id = 0; id < 10; ++id) {
		items.emplace_back(GenerateDefaultNsItem(id, 0));
		auto& item = items.back();
		item[kFieldNameAge] = id / 3;
		Upsert(default_namespace, item);
	}

	VariantArray forceSortOrder{Variant{5}, Variant{7}, Variant{1}};

	auto query = Query(default_namespace).Distinct(kFieldNameAge).Sort(kFieldNameId, SortOrder::Asc, forceSortOrder).Limit(5);

	int expectedCnt = 4;
	QueryResults qr = rt.Select(query);
	ASSERT_EQ(qr.Count(), expectedCnt);

	ASSERT_EQ(qr.GetAggregationResults().front().GetDistinctRowCount(), expectedCnt);

	size_t order = 0;
	for (auto it : qr) {
		auto item = it.GetItem();
		gason::JsonParser parser;
		auto root = parser.Parse(item.GetJSON());
		int id = root[kFieldNameId].As<int>();
		ASSERT_EQ(id, order < forceSortOrder.size() ? int(forceSortOrder[order]) : 9) << fmt::format("order: {}", order);
		ASSERT_EQ(root[kFieldNameAge].As<int>(), items[id][kFieldNameAge].As<int>()) << fmt::format("Id: {}; order: {}", id, order);
		order++;
	}

	const std::string bracketNs = "distinct_forced_sort_after_bracket";
	rt.OpenNamespace(bracketNs);
	rt.AddIndex(bracketNs, reindexer::IndexDef{"id", {"id"}, "hash", "int", IndexOpts{}.PK()});
	rt.AddIndex(bracketNs, reindexer::IndexDef{"v", {"v"}, "hash", "int", IndexOpts{}.Array()});
	rt.UpsertJSON(bracketNs, R"({"id":1,"v":[1,2],"g":7})");
	rt.UpsertJSON(bracketNs, R"({"id":2,"v":[4],"g":7})");
	const auto bracketQuery = [&bracketNs] {
		return Query(bracketNs).Distinct("g").Sort("id", SortOrder::Asc, VariantArray{Variant{1}}).Limit(2).Where("v", CondEq, 4).Or();
	};
	const std::vector<Query> bracketQueries{
		bracketQuery().Where("v", CondAllSet, {1, 2}),
		bracketQuery().OpenBracket().Where("v", CondEq, 1).Where("v", CondEq, 2).CloseBracket(),
	};
	for (const auto& q : bracketQueries) {
		SCOPED_TRACE(q.GetSQL());
		QueryResults qr = rt.Select(q);
		ASSERT_EQ(qr.Count(), 1);
		EXPECT_EQ(qr.begin().GetItem()["id"].As<int>(), 1);
		ASSERT_EQ(qr.GetAggregationResults().size(), 1);
		EXPECT_EQ(qr.GetAggregationResults().front().GetDistinctRowCount(), 1);
	}
}

TEST_F(QueriesApi, FlatArrayFunctionArrayTest) {
	unsigned countriesForCondition = 0, countriesActual = 0;
	unsigned pricesForCondition = 0, pricesActual = 0;

	static const std::string nonIndexPrefix = "_non_index";

	for (int i = 0; i < 1000; ++i) {
		Item item = NewItem(default_namespace);
		item[kFieldNameId] = i;

		const unsigned countriesCount = 1 + rand() % 5;
		item[kFieldNameCountries] = RandStrVector(countriesCount);
		item[kFieldNameCountries + nonIndexPrefix] = RandStrVector(countriesCount);
		if (countriesCount > 2) {
			++countriesForCondition;
		}

		Upsert(default_namespace, item);
	}
	for (int i = 1000; i < 2000; ++i) {
		Item item = NewItem(default_namespace);
		item[kFieldNameId] = i;

		const unsigned pricesCount = 1 + rand() % 5;
		item[kFieldNamePriceId] = RandIntVector(pricesCount, 0, 100);
		item[kFieldNamePriceId + nonIndexPrefix] = RandIntVector(pricesCount, 0, 100);
		if (pricesCount == 3) {
			++pricesForCondition;
		}

		Upsert(default_namespace, item);
	}

	unsigned sparseArrayForCondition = 0, sparseArrayActual = 0;
	const std::string kFieldNameSparseArray = "sparse_array";
	DefineNamespaceDataset(default_namespace, {IndexDeclaration{kFieldNameSparseArray, "tree", "string", IndexOpts{}.Sparse().Array(), 0}});

	for (int i = 2000; i < 3000; ++i) {
		Item item = NewItem(default_namespace);
		item[kFieldNameId] = i;

		const unsigned items = 1 + rand() % 10;
		item[kFieldNameSparseArray] = RandStrVector(items);
		if (items == 4) {
			++sparseArrayForCondition;
		}

		Upsert(default_namespace, item);
	}

	QueryResults qrCountries{rt.Select(Query(default_namespace).Where(reindexer::functions::FlatArrayLen(kFieldNameCountries), CondGt, 2))};
	for (auto it : qrCountries) {
		auto item = it.GetItem();

		auto countriesField = item[item.GetFieldIndex(kFieldNameCountries)];
		VariantArray countriesValues = countriesField;
		ASSERT_GT(countriesValues.size(), 2);

		unsigned countriesNonIndexedCount = 0;

		gason::JsonParser parser;
		auto root = parser.Parse(item.GetJSON());
		auto countriesNonIndexed = root[kFieldNameCountries + nonIndexPrefix];
		for (const auto& it : countriesNonIndexed) {
			if (!it.isEmpty()) {
				++countriesNonIndexedCount;
			}
		}
		ASSERT_GT(countriesNonIndexedCount, 2);

		++countriesActual;
	}
	ASSERT_EQ(countriesForCondition, countriesActual);

	QueryResults qrPrices{rt.Select(Query(default_namespace).Where(reindexer::functions::FlatArrayLen(kFieldNamePriceId), CondEq, 3))};
	for (auto it : qrPrices) {
		auto item = it.GetItem();
		auto pricesField = item[item.GetFieldIndex(kFieldNamePriceId)];
		VariantArray pricesValues = pricesField;
		ASSERT_EQ(pricesValues.size(), 3);
		++pricesActual;
	}
	ASSERT_EQ(pricesForCondition, pricesActual);

	pricesActual = 0;

	QueryResults qrPricesBothConditions{
		rt.Select(Query(default_namespace)
					  .Where(reindexer::functions::FlatArrayLen(kFieldNamePriceId), CondEq, 3)
					  .Where(reindexer::functions::FlatArrayLen(kFieldNamePriceId + nonIndexPrefix), CondEq, 3))};
	for (auto it : qrPricesBothConditions) {
		unsigned count = 0;
		auto item = it.GetItem();
		gason::JsonParser parser;
		auto root = parser.Parse(item.GetJSON());
		auto pricesNonIndexed = root[kFieldNamePriceId + nonIndexPrefix];
		for (const auto& it : pricesNonIndexed) {
			if (!it.isEmpty()) {
				++count;
			}
		}
		ASSERT_EQ(count, 3);
		++pricesActual;
	}
	ASSERT_EQ(pricesForCondition, pricesActual);

	QueryResults qrSparseArray{
		rt.Select(Query(default_namespace).Where(reindexer::functions::FlatArrayLen(kFieldNameSparseArray), CondEq, 4))};
	for (auto it : qrSparseArray) {
		auto item = it.GetItem();
		auto field = item[kFieldNameSparseArray];
		VariantArray values = field;
		ASSERT_EQ(values.size(), 4);
		++sparseArrayActual;
	}
	ASSERT_EQ(sparseArrayForCondition, sparseArrayActual);
}

TEST_F(QueriesApi, FlatArrayFunctionSingularFieldTest) {
	static const std::string nonIndexPrefix = "_non_index";

	for (int i = 0; i < 1000; ++i) {
		Item item = NewItem(default_namespace);
		item[kFieldNameId] = i;

		if (i % 2 == 0) {
			item[kFieldNameYear] = 2010 + rand() % 10;
			item[kFieldNameYear + nonIndexPrefix] = 2015 + rand() % 10;
			item[kFieldNameYearSparse] = RandString();
		}

		Upsert(default_namespace, item);
	}

	QueryResults qrYear{rt.Select(Query(default_namespace).Where(reindexer::functions::FlatArrayLen(kFieldNameYear), CondEq, 1))};
	ASSERT_EQ(qrYear.Count(), 1000);

	QueryResults qrYearSparse{
		rt.Select(Query(default_namespace).Where(reindexer::functions::FlatArrayLen(kFieldNameYearSparse), CondEq, 1))};
	ASSERT_EQ(qrYearSparse.Count(), 500);

	QueryResults qrYearSparseNull{
		rt.Select(Query(default_namespace).Where(reindexer::functions::FlatArrayLen(kFieldNameYearSparse), CondEq, 0))};
	ASSERT_EQ(qrYearSparseNull.Count(), 500);

	QueryResults qrYearNonIndexed{
		rt.Select(Query(default_namespace).Where(reindexer::functions::FlatArrayLen(kFieldNameYear + nonIndexPrefix), CondEq, 1))};
	ASSERT_EQ(qrYearNonIndexed.Count(), 500);
}

TEST_F(QueriesApi, FlatArrayFunctionNestedQueriesTest) {
	for (int i = 0; i < 1000; ++i) {
		Item item = NewItem(default_namespace);
		item[kFieldNameId] = i;
		item[kFieldNameYear] = 2015 + rand() % 10;
		if (i % 2 == 0) {
			item[kFieldNamePriceId] = RandIntVector(2, 0, 100);
		}
		Upsert(default_namespace, item);
	}

	QueryResults qrYear{
		rt.ExecSQL("SELECT * FROM test_namespace WHERE flat_array_len(price_id) = "
				   "(SELECT id FROM test_namespace WHERE id = 2 AND flat_array_len(year) = 1);")};
	ASSERT_EQ(qrYear.Count(), 500);
}

TEST_F(QueriesApi, FlatArrayFunctionObjectFieldTest) {
	auto upsertItem = [this](std::string_view json) {
		Item item = NewItem(default_namespace);
		Error err = item.FromJSON(json);
		ASSERT_TRUE(err.ok()) << err.what();
		Upsert(default_namespace, item);
	};

	for (int i = 0; i < 100; ++i) {
		upsertItem(fmt::format(R"({{"id":{},"obj":{{"name":"{}","price":{},"year":2025}}}})", i, RandString(), rand()));
	}
	QueryResults qr{rt.Select(Query(default_namespace).Where(reindexer::functions::FlatArrayLen("obj"), CondEq, 1))};
	ASSERT_EQ(qr.Count(), 100);

	for (int i = 100; i < 200; ++i) {
		upsertItem(fmt::format(R"({{"id":{},"empty_obj":{{}}}})", i));
	}
	qr = rt.Select(Query(default_namespace).Where(reindexer::functions::FlatArrayLen("empty_obj"), CondEq, 1));
	ASSERT_EQ(qr.Count(), 100);

	for (int i = 200; i < 300; ++i) {
		upsertItem(fmt::format(R"({{"id":{},"obj":null}})", i));
	}
	qr = rt.Select(Query(default_namespace).Where("id", CondRange, {200, 300}).Where(reindexer::functions::FlatArrayLen("obj"), CondEq, 0));
	ASSERT_EQ(qr.Count(), 100);

	for (int i = 300; i < 400; ++i) {
		upsertItem(fmt::format(R"({{"id":{}}})", i));
	}
	qr = rt.Select(Query(default_namespace).Where("id", CondRange, {300, 400}).Where(reindexer::functions::FlatArrayLen("obj"), CondEq, 0));
	ASSERT_EQ(qr.Count(), 100);
}

TEST_F(QueriesApi, FlatArrayFunctionObjectsArrayTest) {
	for (int i = 0; i < 1000; ++i) {
		Item item = NewItem(default_namespace);
		Error err = item.FromJSON(fmt::format(R"(
		{{
			"id":{},
			"items": [
				{{"obj":{{"name":"test1","year":2022}}}},
				{{"obj":{{"name":"test2","year":2023}}}},
				{{"obj":{{"name":"test3","year":2024}}}},
				{{"obj":{{"name":"test4","year":2025}}}},
				{{"obj":{{"name":"test5","year":2026}}}},
				{{"obj":{{}}}},
				{{"obj":null}}
			],
			"null_items": [
				{{"obj":null}},
				{{"obj":null}}
			]
		}})",
											  i));
		ASSERT_TRUE(err.ok()) << err.what();
		Upsert(default_namespace, item);
	}

	QueryResults qr{rt.Select(Query(default_namespace).Where(reindexer::functions::FlatArrayLen("items.obj"), CondEq, 6))};
	ASSERT_EQ(qr.Count(), 1000);

	qr = rt.Select(Query(default_namespace).Where(reindexer::functions::FlatArrayLen("null_items.obj"), CondEq, 0));
	ASSERT_EQ(qr.Count(), 1000);
}

TEST_F(QueriesApi, TestUpdateFieldWithFlatArrayLen) {
	for (int i = 0; i < 100; ++i) {
		Item item = NewItem(default_namespace);
		item[kFieldNameId] = i;
		item[kFieldNamePackages] = RandIntVector(5, 0, 100);
		Upsert(default_namespace, item);
	}
	auto qr = rt.ExecSQL(
		fmt::format("update {} set {} = flat_array_len({}) where id >= 49;", default_namespace, kFieldNameAge, kFieldNamePackages));
	ASSERT_EQ(qr.Count(), 51);
	for (auto it : qr) {
		auto item = it.GetItem();
		Variant age = item[kFieldNameAge];
		ASSERT_EQ(age.As<int>(), 5);
	}
}

TEST_F(QueriesApi, NowFunctionTest) {
	const int64_t nowSeconds{getTimeNow(reindexer::TimeUnit::sec)};
	for (int i = 0; i < 100; ++i) {
		Item item = NewItem(default_namespace);
		item[kFieldNameId] = i;
		item[kFieldNameStartTime] = nowSeconds + 60;
		Upsert(default_namespace, item);
		saveItem(std::move(item), default_namespace);
	}
	for (int i = 100; i < 200; ++i) {
		Item item = NewItem(default_namespace);
		item[kFieldNameId] = i;
		item[kFieldNameStartTime] = nowSeconds - 60;
		Upsert(default_namespace, item);
		saveItem(std::move(item), default_namespace);
	}
	{
		QueryResults qr{rt.Select(Query(default_namespace).Where(kFieldNameStartTime, CondGt, reindexer::functions::Now()))};
		ASSERT_EQ(qr.Count(), 100);
		for (auto it : qr) {
			auto item = it.GetItem();
			Variant id = item[kFieldNameId];
			ASSERT_LE(id.As<int>(), 99);
		}
	}
	{
		QueryResults qr1{rt.Select(Query(default_namespace).Where(kFieldNameStartTime, CondLt, reindexer::functions::Now()))};
		ASSERT_EQ(qr1.Count(), 100);
		for (auto it : qr1) {
			auto item = it.GetItem();
			Variant id = item[kFieldNameId];
			ASSERT_GE(id.As<int>(), 100);
			ASSERT_LE(id.As<int>(), 199);
		}
		QueryResults qr2{rt.ExecSQL(fmt::format("select * from {} where {} < now();", default_namespace, kFieldNameStartTime))};
		ASSERT_EQ(qr1.Count(), qr2.Count());
		auto it1 = qr1.begin();
		auto it2 = qr2.begin();
		while (it1 != qr1.end() && it2 != qr2.end()) {
			Variant t1 = it1.GetItem()[kFieldNameStartTime];
			Variant t2 = it2.GetItem()[kFieldNameStartTime];
			ASSERT_EQ(t1, t2);
			++it1;
			++it2;
		}
		ASSERT_EQ(it1, qr1.end());
		ASSERT_EQ(it2, qr2.end());
	}
	const struct {
		int id;
		CondType cond;
		size_t count;
	} subqueryOnTheLeftCases[]{{0, CondGt, 200}, {0, CondLt, 0}, {100, CondLt, 200}, {100, CondGe, 0}};
	for (const auto& [id, cond, count] : subqueryOnTheLeftCases) {
		Query query = Query(default_namespace)
						  .Where(Query(default_namespace).Select(kFieldNameStartTime).Where(kFieldNameId, CondEq, id), cond,
								 reindexer::functions::Now());
		EXPECT_EQ(rt.Select(query).Count(), count) << query.GetSQL();
		ExecuteAndVerify(query);
	}
}

TEST_F(QueriesApi, MergeDedupTotalCountsAllRows) {
	const std::string ns = "merge_dedup_total";
	const std::string other = "merge_dedup_total_other";
	rt.OpenNamespace(ns);
	rt.AddIndex(ns, reindexer::IndexDef{"id", {"id"}, "hash", "int", IndexOpts{}.PK()});
	rt.OpenNamespace(other);
	rt.AddIndex(other, reindexer::IndexDef{"id", {"id"}, "hash", "int", IndexOpts{}.PK()});
	for (int id = 1; id <= 8; ++id) {
		rt.UpsertJSON(ns, fmt::format(R"({{"id":{}}})", id));
	}
	rt.UpsertJSON(other, R"({"id":1})");

	{
		QueryResults qr = rt.Select(Query(ns).ReqTotal().Merge(Query(ns)).Limit(2));
		EXPECT_EQ(qr.TotalCount(), 8);
		EXPECT_EQ(qr.Count(), 2);
	}
	{
		QueryResults qr = rt.Select(Query(ns).ReqTotal().Merge(Query(ns)).Offset(3).Limit(2));
		EXPECT_EQ(qr.TotalCount(), 8);
		EXPECT_EQ(qr.Count(), 2);
	}
	{
		QueryResults qr = rt.ExecSQL(fmt::format("SELECT count(*) FROM {} MERGE (SELECT * FROM {})", ns, ns));
		EXPECT_EQ(qr.TotalCount(), 8);
		EXPECT_EQ(qr.Count(), 0);
		const auto& aggs = qr.GetAggregationResults();
		ASSERT_EQ(aggs.size(), 1);
		ASSERT_TRUE(aggs[0].GetValue().has_value());
		EXPECT_EQ(aggs[0].GetValue().value(), 8);  // NOLINT(bugprone-unchecked-optional-access)
	}
	{
		QueryResults qr = rt.Select(Query(ns).Aggregate(AggCount, {}).Merge(Query(ns)).Limit(2));
		const auto& aggs = qr.GetAggregationResults();
		ASSERT_EQ(aggs.size(), 1);
		ASSERT_TRUE(aggs[0].GetValue().has_value());
		EXPECT_EQ(aggs[0].GetValue().value(), 8);  // NOLINT(bugprone-unchecked-optional-access)
		EXPECT_EQ(qr.TotalCount(), 8);
	}
	{
		// The second branch overlaps the first. Unique rows are still the whole namespace.
		QueryResults qr = rt.Select(Query(ns).ReqTotal().Where("id", CondGt, 4).Merge(Query(ns)).Limit(2));
		EXPECT_EQ(qr.TotalCount(), 8);
		EXPECT_EQ(qr.Count(), 2);
	}
	{
		QueryResults qr = rt.Select(Query(ns).ReqTotal().Merge(Query(other)).Limit(2));
		EXPECT_EQ(qr.TotalCount(), 9);
		EXPECT_EQ(qr.Count(), 2);
	}
	{
		// Two branches share ns, the third is a different namespace. Only ns is read in full.
		const std::string third = "merge_dedup_total_third";
		rt.OpenNamespace(third);
		rt.AddIndex(third, reindexer::IndexDef{"id", {"id"}, "hash", "int", IndexOpts{}.PK()});
		for (int id = 1; id <= 5; ++id) {
			rt.UpsertJSON(third, fmt::format(R"({{"id":{}}})", id));
		}
		{
			QueryResults qr = rt.Select(Query(ns).ReqTotal().Merge(Query(ns)).Merge(Query(third)).Limit(2));
			EXPECT_EQ(qr.TotalCount(), 13);
			EXPECT_EQ(qr.Count(), 2);
		}
		{
			QueryResults qr = rt.Select(Query(third).ReqTotal().Merge(Query(ns)).Merge(Query(ns)).Limit(2));
			EXPECT_EQ(qr.TotalCount(), 13);
			EXPECT_EQ(qr.Count(), 2);
		}
		{
			QueryResults qr = rt.Select(Query(ns).ReqTotal().Merge(Query(third)).Merge(Query(ns)).Offset(3).Limit(2));
			EXPECT_EQ(qr.TotalCount(), 13);
			EXPECT_EQ(qr.Count(), 2);
		}
	}
}

TEST_F(QueriesApi, MergeUserSort) {
	using reindexer::Error;
	using reindexer::Query;

	constexpr std::string_view nsA = "merge_user_sort_a";
	constexpr std::string_view nsB = "merge_user_sort_b";
	constexpr std::string_view nsNoYear = "merge_user_sort_no_year";
	constexpr std::string_view nsJoin = "merge_user_sort_join";

	rt.OpenNamespace(nsA);
	rt.OpenNamespace(nsB);
	rt.OpenNamespace(nsNoYear);
	rt.OpenNamespace(nsJoin);
	rt.AddIndex(nsA, {"id", {"id"}, "hash", "int", IndexOpts{}.PK()});
	rt.AddIndex(nsA, {"year", {"year"}, "tree", "int", IndexOpts{}});
	rt.AddIndex(nsA, {"description", {"description"}, "text", "string", IndexOpts{}});
	rt.AddIndex(nsB, {"id", {"id"}, "hash", "int", IndexOpts{}.PK()});
	rt.AddIndex(nsB, {"year", {"year"}, "tree", "int", IndexOpts{}});
	rt.AddIndex(nsB, {"description", {"description"}, "text", "string", IndexOpts{}});
	rt.AddIndex(nsNoYear, {"id", {"id"}, "hash", "int", IndexOpts{}.PK()});
	rt.AddIndex(nsNoYear, {"description", {"description"}, "text", "string", IndexOpts{}});
	rt.AddIndex(nsJoin, {"id", {"id"}, "hash", "int", IndexOpts{}.PK()});
	rt.AddIndex(nsJoin, {"score", {"score"}, "tree", "int", IndexOpts{}});

	rt.UpsertJSON(nsA, R"({"id":1,"year":2000,"description":"alpha red"})");
	rt.UpsertJSON(nsA, R"({"id":2,"year":1990,"description":"alpha"})");
	rt.UpsertJSON(nsA, R"({"id":3,"year":2010,"description":"other"})");
	rt.UpsertJSON(nsA, R"({"id":4,"year":2020,"description":"gamma gamma delta"})");
	rt.UpsertJSON(nsB, R"({"id":10,"year":2005,"description":"alpha red blue"})");
	rt.UpsertJSON(nsB, R"({"id":11,"year":1980,"description":"nothing"})");
	rt.UpsertJSON(nsB, R"({"id":12,"year":2010,"description":"alpha"})");
	rt.UpsertJSON(nsNoYear, R"({"id":20,"description":"alpha"})");
	rt.UpsertJSON(nsJoin, R"({"id":1,"score":30})");
	rt.UpsertJSON(nsJoin, R"({"id":2,"score":10})");
	rt.UpsertJSON(nsJoin, R"({"id":3,"score":20})");
	rt.UpsertJSON(nsJoin, R"({"id":10,"score":5})");
	rt.UpsertJSON(nsJoin, R"({"id":11,"score":40})");
	rt.UpsertJSON(nsJoin, R"({"id":12,"score":15})");

	const auto idsOf = [](QueryResults& qr) {
		std::vector<int> ids;
		ids.reserve(qr.Count());
		for (auto it : qr) {
			ids.emplace_back(it.GetItem()["id"].As<int>());
		}
		return ids;
	};

	{
		QueryResults qr = rt.Select(Query(nsA).Merge(Query(nsB)).Sort("year", SortOrder::Asc));
		EXPECT_EQ(idsOf(qr), (std::vector<int>{11, 2, 1, 10, 3, 12, 4}));
	}
	{
		// year 2010 is shared. DESC puts the later subquery before the earlier one.
		QueryResults qr = rt.Select(Query(nsA).Merge(Query(nsB)).Sort("year", SortOrder::Desc));
		EXPECT_EQ(idsOf(qr), (std::vector<int>{4, 12, 3, 10, 1, 2, 11}));
	}
	{
		// Non-indexed JSON values keep their own numeric types. 1 and 2.5 must compare the same way as a single-namespace sort.
		constexpr std::string_view nsJsonA = "merge_user_sort_json_a";
		constexpr std::string_view nsJsonB = "merge_user_sort_json_b";
		rt.OpenNamespace(nsJsonA);
		rt.OpenNamespace(nsJsonB);
		rt.AddIndex(nsJsonA, {"id", {"id"}, "hash", "int", IndexOpts{}.PK()});
		rt.AddIndex(nsJsonB, {"id", {"id"}, "hash", "int", IndexOpts{}.PK()});
		rt.UpsertJSON(nsJsonA, R"({"id":1,"weight":1})");
		rt.UpsertJSON(nsJsonA, R"({"id":2,"weight":10})");
		rt.UpsertJSON(nsJsonB, R"({"id":3,"weight":2.5})");
		QueryResults qr = rt.Select(Query(nsJsonA).Merge(Query(nsJsonB)).Sort("weight", SortOrder::Asc));
		EXPECT_EQ(idsOf(qr), (std::vector<int>{1, 3, 2}));
	}
	{
		// The same field name may be int in one namespace and int64 in another.
		constexpr std::string_view nsInt = "merge_user_sort_int";
		constexpr std::string_view nsInt64 = "merge_user_sort_int64";
		rt.OpenNamespace(nsInt);
		rt.OpenNamespace(nsInt64);
		rt.AddIndex(nsInt, {"id", {"id"}, "hash", "int", IndexOpts{}.PK()});
		rt.AddIndex(nsInt, {"n", {"n"}, "tree", "int", IndexOpts{}});
		rt.AddIndex(nsInt64, {"id", {"id"}, "hash", "int", IndexOpts{}.PK()});
		rt.AddIndex(nsInt64, {"n", {"n"}, "tree", "int64", IndexOpts{}});
		rt.UpsertJSON(nsInt, R"({"id":1,"n":1})");
		rt.UpsertJSON(nsInt, R"({"id":2,"n":100})");
		rt.UpsertJSON(nsInt64, R"({"id":3,"n":50})");
		QueryResults qr = rt.Select(Query(nsInt).Merge(Query(nsInt64)).Sort("n", SortOrder::Asc));
		EXPECT_EQ(idsOf(qr), (std::vector<int>{1, 3, 2}));
	}
	{
		// The ascii namespace sorts its block as "A", "b", "C". The merge compares all rows with the first row's collation (none),
		// so that block is out of order and the merge sorts every row instead of merging the blocks.
		constexpr std::string_view nsNone = "merge_user_sort_collate_none";
		constexpr std::string_view nsAscii = "merge_user_sort_collate_ascii";
		rt.OpenNamespace(nsNone);
		rt.OpenNamespace(nsAscii);
		rt.AddIndex(nsNone, {"id", {"id"}, "hash", "int", IndexOpts{}.PK()});
		rt.AddIndex(nsNone, {"name", {"name"}, "tree", "string", IndexOpts{}});
		rt.AddIndex(nsAscii, {"id", {"id"}, "hash", "int", IndexOpts{}.PK()});
		rt.AddIndex(nsAscii, {"name", {"name"}, "tree", "string", IndexOpts{}.SetCollateMode(CollateASCII)});
		rt.UpsertJSON(nsNone, R"({"id":1,"name":"B"})");
		rt.UpsertJSON(nsNone, R"({"id":2,"name":"a"})");
		rt.UpsertJSON(nsAscii, R"({"id":10,"name":"A"})");
		rt.UpsertJSON(nsAscii, R"({"id":11,"name":"b"})");
		rt.UpsertJSON(nsAscii, R"({"id":12,"name":"C"})");
		QueryResults qr = rt.Select(Query(nsNone).Merge(Query(nsAscii)).Sort("name", SortOrder::Asc));
		EXPECT_EQ(idsOf(qr), (std::vector<int>{10, 1, 12, 2, 11}));
		// An empty first namespace must not supply its collation to the remaining rows.
		QueryResults emptyFirst = rt.Select(Query(nsNone).Where("id", CondEq, -1).Merge(Query(nsAscii)).Sort("name", SortOrder::Asc));
		EXPECT_EQ(idsOf(emptyFirst), (std::vector<int>{10, 11, 12}));
	}
	{
		// A string forced value is converted to each namespace's index type, so "10" matches both int 10 and int64 10.
		constexpr std::string_view nsIntId = "merge_user_sort_forced_str_int";
		constexpr std::string_view nsInt64Id = "merge_user_sort_forced_str_int64";
		rt.OpenNamespace(nsIntId);
		rt.OpenNamespace(nsInt64Id);
		rt.AddIndex(nsIntId, {"id", {"id"}, "hash", "int", IndexOpts{}.PK()});
		rt.AddIndex(nsInt64Id, {"id", {"id"}, "hash", "int64", IndexOpts{}.PK()});
		rt.UpsertJSON(nsIntId, R"({"id":1})");
		rt.UpsertJSON(nsInt64Id, R"({"id":10})");
		QueryResults qr = rt.Select(Query(nsIntId).Merge(Query(nsInt64Id)).Sort("id", SortOrder::Asc, {"10"}));
		EXPECT_EQ(idsOf(qr), (std::vector<int>{10, 1}));
	}
	{
		constexpr std::string_view nsSparseA = "merge_user_sort_sparse_a";
		constexpr std::string_view nsSparseB = "merge_user_sort_sparse_b";
		rt.OpenNamespace(nsSparseA);
		rt.OpenNamespace(nsSparseB);
		rt.AddIndex(nsSparseA, {"id", {"id"}, "hash", "int", IndexOpts{}.PK()});
		rt.AddIndex(nsSparseA, {"weight", {"weight"}, "hash", "int", IndexOpts().Sparse()});
		rt.AddIndex(nsSparseB, {"id", {"id"}, "hash", "int", IndexOpts{}.PK()});
		rt.AddIndex(nsSparseB, {"weight", {"weight"}, "hash", "int", IndexOpts().Sparse()});
		rt.UpsertJSON(nsSparseA, R"({"id":1,"weight":10})");
		rt.UpsertJSON(nsSparseA, R"({"id":2,"weight":1})");
		rt.UpsertJSON(nsSparseB, R"({"id":3,"weight":5})");
		QueryResults qr = rt.Select(Query(nsSparseA).Merge(Query(nsSparseB)).Sort("weight", SortOrder::Asc));
		EXPECT_EQ(idsOf(qr), (std::vector<int>{2, 3, 1}));
	}
	{
		// A missing sparse value compares equal to null. Ascending order follows insertion, not "missing before null".
		constexpr std::string_view nsNull = "merge_user_sort_sparse_null";
		rt.OpenNamespace(nsNull);
		rt.AddIndex(nsNull, {"id", {"id"}, "hash", "int", IndexOpts{}.PK()});
		rt.AddIndex(nsNull, {"weight", {"weight"}, "hash", "int", IndexOpts().Sparse()});
		rt.UpsertJSON(nsNull, R"({"id":1,"weight":null})");
		rt.UpsertJSON(nsNull, R"({"id":2})");
		rt.UpsertJSON(nsNull, R"({"id":3,"weight":null})");
		rt.UpsertJSON(nsNull, R"({"id":4})");
		rt.UpsertJSON(nsNull, R"({"id":5,"weight":5})");
		QueryResults single = rt.Select(Query(nsNull).Sort("weight", SortOrder::Asc));
		EXPECT_EQ(idsOf(single), (std::vector<int>{1, 2, 3, 4, 5}));

		constexpr std::string_view nsNullA = "merge_user_sort_sparse_null_a";
		constexpr std::string_view nsMissingB = "merge_user_sort_sparse_missing_b";
		rt.OpenNamespace(nsNullA);
		rt.OpenNamespace(nsMissingB);
		for (const std::string_view ns : {nsNullA, nsMissingB}) {
			rt.AddIndex(ns, {"id", {"id"}, "hash", "int", IndexOpts{}.PK()});
			rt.AddIndex(ns, {"weight", {"weight"}, "hash", "int", IndexOpts().Sparse()});
		}
		rt.UpsertJSON(nsNullA, R"({"id":1,"weight":null})");
		rt.UpsertJSON(nsNullA, R"({"id":2,"weight":10})");
		rt.UpsertJSON(nsNullA, R"({"id":3})");
		rt.UpsertJSON(nsMissingB, R"({"id":4})");
		rt.UpsertJSON(nsMissingB, R"({"id":5,"weight":1})");
		rt.UpsertJSON(nsMissingB, R"({"id":6,"weight":null})");
		QueryResults asc = rt.Select(Query(nsNullA).Merge(Query(nsMissingB)).Sort("weight", SortOrder::Asc));
		EXPECT_EQ(idsOf(asc), (std::vector<int>{1, 3, 4, 6, 5, 2}));

		constexpr std::string_view nsMissingA = "merge_user_sort_sparse_missing_a";
		constexpr std::string_view nsNullB = "merge_user_sort_sparse_null_b";
		rt.OpenNamespace(nsMissingA);
		rt.OpenNamespace(nsNullB);
		for (const std::string_view ns : {nsMissingA, nsNullB}) {
			rt.AddIndex(ns, {"id", {"id"}, "hash", "int", IndexOpts{}.PK()});
			rt.AddIndex(ns, {"weight", {"weight"}, "hash", "int", IndexOpts().Sparse()});
		}
		rt.UpsertJSON(nsMissingA, R"({"id":1})");
		rt.UpsertJSON(nsMissingA, R"({"id":2,"weight":10})");
		rt.UpsertJSON(nsMissingA, R"({"id":3,"weight":null})");
		rt.UpsertJSON(nsNullB, R"({"id":4,"weight":null})");
		rt.UpsertJSON(nsNullB, R"({"id":5,"weight":1})");
		rt.UpsertJSON(nsNullB, R"({"id":6})");
		QueryResults desc = rt.Select(Query(nsMissingA).Merge(Query(nsNullB)).Sort("weight", SortOrder::Desc));
		EXPECT_EQ(idsOf(desc), (std::vector<int>{2, 5, 6, 4, 3, 1}));
	}
	{
		// An empty sparse array compares equal to null, same as a missing value.
		constexpr std::string_view nsEmpty = "merge_user_sort_sparse_empty";
		rt.OpenNamespace(nsEmpty);
		rt.AddIndex(nsEmpty, {"id", {"id"}, "hash", "int", IndexOpts{}.PK()});
		rt.AddIndex(nsEmpty, {"weight", {"weight"}, "hash", "int", IndexOpts().Array().Sparse()});
		rt.UpsertJSON(nsEmpty, R"({"id":1,"weight":null})");
		rt.UpsertJSON(nsEmpty, R"({"id":2,"weight":[]})");
		rt.UpsertJSON(nsEmpty, R"({"id":3,"weight":null})");
		rt.UpsertJSON(nsEmpty, R"({"id":4,"weight":[]})");
		rt.UpsertJSON(nsEmpty, R"({"id":5,"weight":[5]})");
		QueryResults single = rt.Select(Query(nsEmpty).Sort("weight", SortOrder::Asc));
		EXPECT_EQ(idsOf(single), (std::vector<int>{1, 2, 3, 4, 5}));

		constexpr std::string_view nsNullA = "merge_user_sort_sparse_arr_null_a";
		constexpr std::string_view nsEmptyB = "merge_user_sort_sparse_arr_empty_b";
		rt.OpenNamespace(nsNullA);
		rt.OpenNamespace(nsEmptyB);
		for (const std::string_view ns : {nsNullA, nsEmptyB}) {
			rt.AddIndex(ns, {"id", {"id"}, "hash", "int", IndexOpts{}.PK()});
			rt.AddIndex(ns, {"weight", {"weight"}, "hash", "int", IndexOpts().Array().Sparse()});
		}
		rt.UpsertJSON(nsNullA, R"({"id":1,"weight":null})");
		rt.UpsertJSON(nsNullA, R"({"id":2,"weight":[10]})");
		rt.UpsertJSON(nsNullA, R"({"id":3,"weight":[]})");
		rt.UpsertJSON(nsEmptyB, R"({"id":4,"weight":[]})");
		rt.UpsertJSON(nsEmptyB, R"({"id":5,"weight":[1]})");
		rt.UpsertJSON(nsEmptyB, R"({"id":6,"weight":null})");
		QueryResults asc = rt.Select(Query(nsNullA).Merge(Query(nsEmptyB)).Sort("weight", SortOrder::Asc));
		EXPECT_EQ(idsOf(asc), (std::vector<int>{1, 3, 4, 6, 5, 2}));

		constexpr std::string_view nsEmptyA = "merge_user_sort_sparse_arr_empty_a";
		constexpr std::string_view nsNullB = "merge_user_sort_sparse_arr_null_b";
		rt.OpenNamespace(nsEmptyA);
		rt.OpenNamespace(nsNullB);
		for (const std::string_view ns : {nsEmptyA, nsNullB}) {
			rt.AddIndex(ns, {"id", {"id"}, "hash", "int", IndexOpts{}.PK()});
			rt.AddIndex(ns, {"weight", {"weight"}, "hash", "int", IndexOpts().Array().Sparse()});
		}
		rt.UpsertJSON(nsEmptyA, R"({"id":1,"weight":[]})");
		rt.UpsertJSON(nsEmptyA, R"({"id":2,"weight":[10]})");
		rt.UpsertJSON(nsEmptyA, R"({"id":3,"weight":null})");
		rt.UpsertJSON(nsNullB, R"({"id":4,"weight":null})");
		rt.UpsertJSON(nsNullB, R"({"id":5,"weight":[1]})");
		rt.UpsertJSON(nsNullB, R"({"id":6,"weight":[]})");
		QueryResults desc = rt.Select(Query(nsEmptyA).Merge(Query(nsNullB)).Sort("weight", SortOrder::Desc));
		EXPECT_EQ(idsOf(desc), (std::vector<int>{2, 5, 6, 4, 3, 1}));
	}
	{
		constexpr std::string_view nsCompA = "merge_user_sort_comp_a";
		constexpr std::string_view nsCompB = "merge_user_sort_comp_b";
		rt.OpenNamespace(nsCompA);
		rt.OpenNamespace(nsCompB);
		for (const std::string_view ns : {nsCompA, nsCompB}) {
			rt.AddIndex(ns, {"id", {"id"}, "hash", "int", IndexOpts{}.PK()});
			rt.AddIndex(ns, {"a", {"a"}, "tree", "int", IndexOpts{}});
			rt.AddIndex(ns, {"b", {"b"}, "tree", "int", IndexOpts{}});
			rt.AddIndex(ns, {"a+b", {"a", "b"}, "tree", "composite", IndexOpts{}});
		}
		rt.UpsertJSON(nsCompA, R"({"id":1,"a":1,"b":2})");
		rt.UpsertJSON(nsCompA, R"({"id":2,"a":1,"b":9})");
		rt.UpsertJSON(nsCompA, R"({"id":3,"a":3,"b":0})");
		rt.UpsertJSON(nsCompB, R"({"id":4,"a":1,"b":5})");
		rt.UpsertJSON(nsCompB, R"({"id":5,"a":2,"b":0})");
		QueryResults qr = rt.Select(Query(nsCompA).Merge(Query(nsCompB)).Sort("a+b", SortOrder::Asc));
		EXPECT_EQ(idsOf(qr), (std::vector<int>{1, 4, 2, 5, 3}));
	}
	{
		// Forced sort matches the whole composite key, so (2, 2) stays ahead of (1, 1) and (1, 9).
		constexpr std::string_view nsForcedA = "merge_user_sort_comp_forced_a";
		constexpr std::string_view nsForcedB = "merge_user_sort_comp_forced_b";
		rt.OpenNamespace(nsForcedA);
		rt.OpenNamespace(nsForcedB);
		for (const std::string_view ns : {nsForcedA, nsForcedB}) {
			rt.AddIndex(ns, {"id", {"id"}, "hash", "int", IndexOpts{}.PK()});
			rt.AddIndex(ns, {"a", {"a"}, "tree", "int", IndexOpts{}});
			rt.AddIndex(ns, {"b", {"b"}, "tree", "int", IndexOpts{}});
			rt.AddIndex(ns, {"a+b", {"a", "b"}, "tree", "composite", IndexOpts{}});
		}
		rt.UpsertJSON(nsForcedA, R"({"id":1,"a":1,"b":1})");
		rt.UpsertJSON(nsForcedA, R"({"id":3,"a":1,"b":9})");
		rt.UpsertJSON(nsForcedB, R"({"id":2,"a":2,"b":2})");
		const Variant forced22{VariantArray{Variant{2}, Variant{2}}};
		const Variant forced19{VariantArray{Variant{1}, Variant{9}}};
		{
			QueryResults qr = rt.Select(Query(nsForcedA).Merge(Query(nsForcedB)).Sort("a+b", SortOrder::Asc, {forced22}));
			EXPECT_EQ(idsOf(qr), (std::vector<int>{2, 1, 3}));
		}
		{
			QueryResults qr = rt.Select(Query(nsForcedA).Merge(Query(nsForcedB)).Sort("a+b", SortOrder::Asc, {forced19}));
			EXPECT_EQ(idsOf(qr), (std::vector<int>{3, 1, 2}));
		}
		{
			QueryResults qr = rt.Select(Query(nsForcedA).Merge(Query(nsForcedB)).Sort("a+b", SortOrder::Desc, {forced22}));
			EXPECT_EQ(idsOf(qr), (std::vector<int>{3, 1, 2}));
		}
	}
	{
		QueryResults qr = rt.Select(Query(nsA).Merge(Query(nsB)).Sort("year", SortOrder::Asc).Offset(2).Limit(3));
		EXPECT_EQ(idsOf(qr), (std::vector<int>{1, 10, 3}));
	}
	{
		QueryResults qr = rt.Select(Query(nsA).Merge(Query(nsB)).Sort("year * 10 + id", SortOrder::Asc));
		EXPECT_EQ(idsOf(qr), (std::vector<int>{11, 2, 1, 10, 3, 12, 4}));
	}
	{
		QueryResults qr = rt.Select(Query(nsA).Merge(Query(nsB)).Sort("merged_query_id()", SortOrder::Asc).Sort("id", SortOrder::Asc));
		EXPECT_EQ(idsOf(qr), (std::vector<int>{1, 2, 3, 4, 10, 11, 12}));
	}
	{
		QueryResults qr = rt.Select(Query(nsA).Merge(Query(nsB)).Sort("merged_query_id()", SortOrder::Desc).Sort("id", SortOrder::Asc));
		EXPECT_EQ(idsOf(qr), (std::vector<int>{10, 11, 12, 1, 2, 3, 4}));
	}
	{
		QueryResults qr = rt.Select(Query(nsA)
										.Where("id", CondEq, 1)
										.Merge(Query(nsB).Where("id", CondEq, 10))
										.Merge(Query(nsNoYear).Where("id", CondEq, 20))
										.Sort("merged_query_id()", SortOrder::Asc));
		EXPECT_EQ(idsOf(qr), (std::vector<int>{1, 10, 20}));
	}
	{
		QueryResults qr = rt.Select(Query(nsA).Merge(Query(nsB)).Sort("merged_query_id() * 100 + year", SortOrder::Asc));
		EXPECT_EQ(idsOf(qr), (std::vector<int>{2, 1, 3, 4, 11, 10, 12}));
	}
	{
		// Outside MERGE every row has merged_query_id() == 0, so the second key decides the order.
		QueryResults qr = rt.Select(Query(nsA).Sort("merged_query_id()", SortOrder::Asc).Sort("id", SortOrder::Desc));
		EXPECT_EQ(idsOf(qr), (std::vector<int>{4, 3, 2, 1}));
	}
	{
		// The joined query is not a MERGE subquery, so merged_query_id() is 0 and the joined rows follow score.
		QueryResults qr = rt.Select(Query(nsA)
										.Where("id", CondEq, 1)
										.InnerJoin(Query(nsJoin).Sort("merged_query_id()", SortOrder::Asc).Sort("score", SortOrder::Desc),
												   "year", CondGt, "score"));
		ASSERT_EQ(qr.Count(), 1);
		auto joinedCtx = qr.begin().GetJoinedContext();
		auto joinedField = joinedCtx.iterator.Begin();
		ASSERT_EQ(joinedField.ItemsCount(), 6);
		std::vector<int> joinedIds;
		joinedIds.reserve(6);
		for (auto jit : joinedField.ToQueryResults(joinedCtx)) {
			joinedIds.emplace_back(jit.GetItem()["id"].As<int>());
		}
		EXPECT_EQ(joinedIds, (std::vector<int>{11, 1, 3, 12, 2, 10}));
	}
	{
		QueryResults qr = rt.Select(Query(nsA).Merge(Query(nsB)).Sort("year", SortOrder::Asc).Sort("id", SortOrder::Desc));
		EXPECT_EQ(idsOf(qr), (std::vector<int>{11, 2, 1, 10, 12, 3, 4}));
	}
	{
		const std::string joinedScore = std::string(nsJoin) + ".score";
		QueryResults qr = rt.Select(Query(nsA)
										.InnerJoin(Query(nsJoin), "id", CondEq, "id")
										.Merge(Query(nsB).InnerJoin(Query(nsJoin), "id", CondEq, "id"))
										.Sort(joinedScore, SortOrder::Asc));
		EXPECT_EQ(idsOf(qr), (std::vector<int>{10, 2, 12, 3, 1, 11}));
	}
	{
		const std::string joinedScore = std::string(nsJoin) + ".score";
		QueryResults qr = rt.Select(Query(nsA)
										.InnerJoin(Query(nsJoin), "id", CondEq, "id")
										.Merge(Query(nsB).InnerJoin(Query(nsJoin), "id", CondEq, "id"))
										.Sort(joinedScore, SortOrder::Asc, {20, 5}));
		EXPECT_EQ(idsOf(qr), (std::vector<int>{3, 10, 2, 12, 1, 11}));
	}
	{
		const std::string joinedScore = std::string(nsJoin) + ".score";
		QueryResults qr = rt.Select(Query(nsA)
										.InnerJoin(Query(nsJoin), "id", CondEq, "id")
										.Merge(Query(nsB).InnerJoin(Query(nsJoin), "id", CondEq, "id"))
										.Sort(joinedScore, SortOrder::Desc, {20, 5}));
		EXPECT_EQ(idsOf(qr), (std::vector<int>{11, 1, 12, 2, 10, 3}));
	}
	{
		const std::string joinedExpr = std::string(nsJoin) + ".score + year";
		QueryResults qr = rt.Select(Query(nsA)
										.InnerJoin(Query(nsJoin), "id", CondEq, "id")
										.Merge(Query(nsB).InnerJoin(Query(nsJoin), "id", CondEq, "id"))
										.Sort(joinedExpr, SortOrder::Asc));
		EXPECT_EQ(idsOf(qr), (std::vector<int>{2, 10, 11, 12, 1, 3}));
	}
	{
		QueryResults qr;
		const Error err = rt.reindexer->Select(
			Query(nsA).InnerJoin(Query(nsJoin), "id", CondEq, "id").Merge(Query(nsB)).Sort(std::string(nsJoin) + ".score", SortOrder::Asc),
			qr);
		EXPECT_FALSE(err.ok());
		EXPECT_STREQ(
			err.what(),
			"Current query strict mode allows sort by existing fields only. There are no fields with name 'merge_user_sort_join.score' "
			"in namespace 'merge_user_sort_b'");
	}
	{
		QueryResults qr;
		const Error err = rt.reindexer->Select(
			Query(nsA).Where("description", CondEq, "alpha").WithRank().Merge(Query(nsB)).Sort("id", SortOrder::Asc), qr);
		EXPECT_FALSE(err.ok());
		EXPECT_STREQ(err.what(), "WithRank() is not available for a merge query that contains both ranked and not ranked results");
	}
	{
		// An empty ranked branch still has WithRank(). The following unranked rows must not be appended.
		QueryResults qr;
		const Error err = rt.reindexer->Select(
			Query(nsA).Where("description", CondEq, "no-such-token").WithRank().Merge(Query(nsB)).Sort("id", SortOrder::Asc), qr);
		EXPECT_FALSE(err.ok());
		EXPECT_STREQ(err.what(), "WithRank() is not available for a merge query that contains both ranked and not ranked results");
	}
	{
		QueryResults qr;
		const Error err = rt.reindexer->Select(Query(nsB)
												   .Where("id", CondEq, -1)
												   .Merge(Query(nsA).Where("description", CondEq, "no-such-token").WithRank())
												   .Sort("id", SortOrder::Asc),
											   qr);
		EXPECT_FALSE(err.ok());
		EXPECT_STREQ(err.what(), "WithRank() is not available for a merge query that contains both ranked and not ranked results");
	}
	{
		QueryResults qr = rt.Select(Query(nsA)
										.Where("description", CondEq, "alpha")
										.Merge(Query(nsB).Where("description", CondEq, "alpha"))
										.Sort("rank()", SortOrder::Desc));
		ASSERT_EQ(qr.Count(), 4);
		double prevRank = std::numeric_limits<double>::max();
		std::vector<int> ids;
		for (auto it : qr) {
			const double rank = it.GetItemRefRanked().Rank().Value();
			EXPECT_LE(rank, prevRank);
			prevRank = rank;
			ids.emplace_back(it.GetItem()["id"].As<int>());
		}
		std::sort(ids.begin(), ids.end());
		EXPECT_EQ(ids, (std::vector<int>{1, 2, 10, 12}));
	}
	{
		QueryResults qr = rt.Select(Query(nsA)
										.Where("description", CondEq, "alpha")
										.Merge(Query(nsB).Where("description", CondEq, "alpha"))
										.Sort("id + rank()", SortOrder::Asc));
		ASSERT_EQ(qr.Count(), 4);
		double prevKey = -std::numeric_limits<double>::max();
		for (auto it : qr) {
			const double key = it.GetItem()["id"].As<int>() + it.GetItemRefRanked().Rank().Value();
			EXPECT_GE(key, prevKey);
			prevKey = key;
		}
	}
	{
		QueryResults qr;
		const Error err = rt.reindexer->Select(
			Query(nsA).Where("description", CondEq, "alpha").Merge(Query(nsB)).Sort("id + rank()", SortOrder::Asc), qr);
		EXPECT_FALSE(err.ok());
		EXPECT_STREQ(err.what(), "Sorting by rank() is only available for query with single fulltext or knn condition");
	}
	{
		QueryResults qr;
		const Error err = rt.reindexer->Select(Query(nsA).Merge(Query(nsNoYear)).Sort("year", SortOrder::Asc), qr);
		EXPECT_FALSE(err.ok());
		EXPECT_STREQ(err.what(),
					 "Current query strict mode allows sort by existing fields only. There are no fields with name 'year' in namespace "
					 "'merge_user_sort_no_year'");
	}
	{
		QueryResults qr = rt.Select(Query(nsA).Merge(Query(nsNoYear)).Strict(StrictModeNone).Sort("year", SortOrder::Asc));
		EXPECT_EQ(idsOf(qr), (std::vector<int>{20, 2, 1, 3, 4}));
	}
	{
		QueryResults qr = rt.Select(Query(nsA).Where("id", CondSet, {1, 2}).Merge(Query(nsA).Where("id", CondSet, {2, 3})));
		std::vector<int> ids;
		int nsidOf2 = -1;
		for (auto it : qr) {
			const int id = it.GetItem()["id"].As<int>();
			ids.emplace_back(id);
			if (id == 2) {
				nsidOf2 = it.GetItemRef().Nsid();
			}
		}
		EXPECT_EQ(ids, (std::vector<int>{1, 2, 3}));
		EXPECT_EQ(nsidOf2, 0);
	}
	{
		QueryResults qr =
			rt.Select(Query(nsA).Where("id", CondSet, {1, 2}).Merge(Query(nsA).Where("id", CondSet, {2, 3})).Sort("id", SortOrder::Desc));
		std::vector<int> ids;
		int nsidOf2 = -1;
		for (auto it : qr) {
			const int id = it.GetItem()["id"].As<int>();
			ids.emplace_back(id);
			if (id == 2) {
				nsidOf2 = it.GetItemRef().Nsid();
			}
		}
		EXPECT_EQ(ids, (std::vector<int>{3, 2, 1}));
		// DESC keeps the copy from the later subquery.
		EXPECT_EQ(nsidOf2, 1);
	}
	{
		QueryResults qr = rt.Select(Query(nsA)
										.Where("id", CondSet, {1, 2})
										.Merge(Query(nsB).Where("id", CondEq, 10))
										.Merge(Query(nsA).Where("id", CondSet, {2, 3})));
		std::vector<int> ids;
		int nsidOf2 = -1;
		for (auto it : qr) {
			const int id = it.GetItem()["id"].As<int>();
			ids.emplace_back(id);
			if (id == 2) {
				nsidOf2 = it.GetItemRef().Nsid();
			}
		}
		EXPECT_EQ(ids, (std::vector<int>{1, 2, 10, 3}));
		EXPECT_EQ(nsidOf2, 0);
	}
	{
		QueryResults qr =
			rt.Select(Query(nsA).Select("id").Where("id", CondEq, 1).Merge(Query(nsA).Select("id", "year").Where("id", CondEq, 1)));
		ASSERT_EQ(qr.Count(), 2);
		auto it = qr.begin();
		EXPECT_EQ(it.GetItem()["id"].As<int>(), 1);
		EXPECT_EQ(it.GetItemRef().Nsid(), 0);
		++it;
		EXPECT_EQ(it.GetItem()["id"].As<int>(), 1);
		EXPECT_EQ(it.GetItemRef().Nsid(), 1);
	}
	{
		QueryResults qr = rt.Select(Query(nsA).Select("id").Where("id", CondEq, 1).Merge(Query(nsA).Select("id").Where("id", CondEq, 1)));
		ASSERT_EQ(qr.Count(), 1);
		EXPECT_EQ(qr.begin().GetItem()["id"].As<int>(), 1);
		EXPECT_EQ(qr.begin().GetItemRef().Nsid(), 0);
	}
	{
		// ids 1 and 2 overlap, so count/sum must ignore the dropped copy: ids {1, 2, 3}, years 2000+1990+2010.
		QueryResults qr = rt.Select(Query(nsA)
										.Where("id", CondSet, {1, 2})
										.Aggregate(AggCount, {})
										.Aggregate(AggSum, {"year"})
										.Merge(Query(nsA).Where("id", CondSet, {2, 3})));
		ASSERT_EQ(qr.Count(), 0);
		double count = -1;
		double sum = -1;
		for (const auto& agg : qr.GetAggregationResults()) {
			switch (agg.GetType()) {
				case AggCount:
					count = agg.GetValueOrZero();
					break;
				case AggSum:
					sum = agg.GetValueOrZero();
					break;
				case AggCountCached:
				case AggAvg:
				case AggFacet:
				case AggMin:
				case AggMax:
				case AggDistinct:
				case AggUnknown:
					break;
			}
		}
		EXPECT_DOUBLE_EQ(count, 3);
		EXPECT_DOUBLE_EQ(sum, 6000);
		EXPECT_EQ(qr.TotalCount(), 3);
	}
	{
		QueryResults qr =
			rt.Select(Query(nsA).Where("id", CondSet, {1, 2}).Aggregate(AggCountCached, {}).Merge(Query(nsA).Where("id", CondSet, {2, 3})));
		ASSERT_EQ(qr.Count(), 3);
		ASSERT_EQ(qr.GetAggregationResults().size(), 1);
		EXPECT_EQ(qr.GetAggregationResults()[0].GetType(), AggCountCached);
		EXPECT_DOUBLE_EQ(qr.GetAggregationResults()[0].GetValueOrZero(), 3);
		EXPECT_EQ(qr.TotalCount(), 3);
	}
	{
		// The repeated id 2 has the same year, so min/max stay 1990 and 2010 and no rows are returned.
		QueryResults qr = rt.Select(Query(nsA)
										.Where("id", CondSet, {1, 2})
										.Aggregate(AggMin, {"year"})
										.Aggregate(AggMax, {"year"})
										.Merge(Query(nsA).Where("id", CondSet, {2, 3})));
		ASSERT_EQ(qr.Count(), 0);
		double minYear = -1;
		double maxYear = -1;
		for (const auto& agg : qr.GetAggregationResults()) {
			if (agg.GetType() == AggMin) {
				minYear = agg.GetValueOrZero();
			} else if (agg.GetType() == AggMax) {
				maxYear = agg.GetValueOrZero();
			}
		}
		EXPECT_DOUBLE_EQ(minYear, 1990);
		EXPECT_DOUBLE_EQ(maxYear, 2010);
	}
	{
		QueryResults qr = rt.Select(Query(nsA)
										.Where("id", CondSet, {1, 2})
										.Aggregate(AggCount, {})
										.Aggregate(AggMin, {"year"})
										.Merge(Query(nsA).Where("id", CondSet, {2, 3})));
		ASSERT_EQ(qr.Count(), 0);
		double count = -1;
		double minYear = -1;
		for (const auto& agg : qr.GetAggregationResults()) {
			if (agg.GetType() == AggCount) {
				count = agg.GetValueOrZero();
			} else if (agg.GetType() == AggMin) {
				minYear = agg.GetValueOrZero();
			}
		}
		EXPECT_DOUBLE_EQ(count, 3);
		EXPECT_DOUBLE_EQ(minYear, 1990);
		EXPECT_EQ(qr.TotalCount(), 3);
	}
	for (AggType type : {AggFacet, AggAvg, AggDistinct}) {
		QueryResults qr;
		const Error err = rt.reindexer->Select(Query(nsA).Aggregate(type, {"year"}).Merge(Query(nsA).Where("id", CondSet, {2, 3})), qr);
		EXPECT_FALSE(err.ok());
		const std::string expected = fmt::format("Aggregation '{}' in merge query is not implemented yet", reindexer::AggTypeToStr(type));
		EXPECT_STREQ(err.what(), expected.c_str());
	}
	double firstRank = 0;
	double secondRank = 0;
	{
		QueryResults qr = rt.Select(Query(nsA).Where("description", CondEq, "gamma"));
		ASSERT_EQ(qr.Count(), 1);
		firstRank = qr.begin().GetItemRefRanked().Rank().Value();
	}
	{
		QueryResults qr = rt.Select(Query(nsA).Where("description", CondEq, "delta"));
		ASSERT_EQ(qr.Count(), 1);
		secondRank = qr.begin().GetItemRefRanked().Rank().Value();
	}
	ASSERT_NE(firstRank, secondRank);
	{
		QueryResults qr =
			rt.Select(Query(nsA).Where("description", CondEq, "gamma").Merge(Query(nsA).Where("description", CondEq, "delta")));
		ASSERT_EQ(qr.Count(), 1);
		const bool keepFirst = firstRank > secondRank;
		EXPECT_EQ(qr.begin().GetItemRef().Nsid(), keepFirst ? 0 : 1);
		EXPECT_DOUBLE_EQ(qr.begin().GetItemRefRanked().Rank().Value(), keepFirst ? firstRank : secondRank);
	}
	{
		// An empty fulltext preselect does not run the second pass, but the root sort is still applied to MERGE rows.
		constexpr std::string_view nsFt = "merge_user_sort_ft_preselect";
		constexpr std::string_view nsRows = "merge_user_sort_ft_rows";
		rt.OpenNamespace(nsFt);
		rt.OpenNamespace(nsRows);
		rt.AddIndex(nsFt, {"id", {"id"}, "hash", "int", IndexOpts{}.PK()});
		rt.AddIndex(nsFt, {"year", {"year"}, "tree", "int", IndexOpts{}});
		rt.AddIndex(nsFt, {"description",
						   {"description"},
						   "text",
						   "string",
						   IndexOpts{}.SetConfig(IndexFastFT, R"({"enable_preselect_before_ft":true})")});
		rt.AddIndex(nsRows, {"id", {"id"}, "hash", "int", IndexOpts{}.PK()});
		rt.AddIndex(nsRows, {"year", {"year"}, "tree", "int", IndexOpts{}});
		rt.UpsertJSON(nsFt, R"({"id":1,"year":2000,"description":"alpha"})");
		rt.UpsertJSON(nsRows, R"({"id":10,"year":1990})");
		rt.UpsertJSON(nsRows, R"({"id":11,"year":2010})");
		QueryResults qr = rt.Select(Query(nsFt)
										.Where("description", CondEq, "alpha")
										.Where("id", CondEq, 999)
										.Sort("year", SortOrder::Asc, {2010, 1990})
										.Merge(Query(nsRows)));
		EXPECT_EQ(idsOf(qr), (std::vector<int>{11, 10}));
	}
}

}  // namespace reindexer_tests
