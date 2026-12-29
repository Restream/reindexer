#include <optional>
#include <thread>
#include "arithmetic_expression_precedence_cases.h"
#include "core/query/query_impl.h"
#include "gmock/gmock.h"
#include "namespace_dataset_test_base.h"
#include "tools/serilize/wrserializer.h"
#include "tools/timetools.h"

namespace reindexer_tests {
using reindexer::Query;

using QueryResults = reindexer::QueryResults;
using Item = reindexer::Item;
using reindexer::IndexOpts;
using reindexer::Variant;
using reindexer::VariantArray;
using reindexer::HasExpression_True;

static reindexer::Error queryBuildError(const auto& build) {
	try {
		std::ignore = build();
	} catch (const reindexer::Error& err) {
		return err;
	}
	return {};
}

class [[nodiscard]] UpdateScalarExpressions : public NamespaceDatasetTestBase {};

TEST_F(UpdateScalarExpressions, TestUpdateFieldWithConsistentNowValues) {
	defineDefaultNamespace();
	fillDefaultNamespace();
	{
		auto qr = rt.ExecSQL("update test_namespace set timeField1 = NOW(nsec), timeField2 = NOW(msec);");
		ASSERT_GT(qr.Count(), 0);

		std::optional<Variant> prevTimeField1;
		for (auto& it : qr) {
			Item item(it.GetItem(false));
			Variant timeField1 = item["timeField1"];
			Variant timeField2 = item["timeField2"];
			ASSERT_EQ(reindexer::ConvertTime(timeField1.As<int64_t>(), reindexer::TimeUnit::nsec, reindexer::TimeUnit::msec),
					  timeField2.As<int64_t>());
			if (prevTimeField1.has_value()) {
				ASSERT_EQ(timeField1, prevTimeField1.value());
			}
			prevTimeField1 = timeField1;
		}
	}
	{
		int64_t updateTimeMsec =
			std::chrono::duration_cast<std::chrono::milliseconds>(reindexer::system_clock_w::now().time_since_epoch()).count();
		auto qr = rt.ExecSQL("update test_namespace set timeField1 = NOW(msec) where timeField1 < NOW(nsec);");
		ASSERT_GT(qr.Count(), 0);
		for (auto& it : qr) {
			Item item(it.GetItem(false));
			Variant timeFieldVal = item["timeField1"];
			ASSERT_GE(timeFieldVal.As<int64_t>(), updateTimeMsec);
		}
	}
}

TEST_F(UpdateScalarExpressions, TestUpdateFieldWithConsistentNowInWhereClause) {
	rt.OpenNamespace(default_namespace);
	DefineNamespaceDataset(default_namespace, {IndexDeclaration{idIdxName_, "hash", "int64", IndexOpts().PK(), 0},
											   IndexDeclaration{intField_, "hash", "int64", IndexOpts(), 0}});

	auto now = [] {
		return std::chrono::duration_cast<std::chrono::milliseconds>(reindexer::system_clock_w::now().time_since_epoch()).count();
	};
	int64_t updateTimeMsec = now();
	const int64_t delayMsec = 3'000;
	const int items = 6'000;
	const int64_t maxDiffMsec = items / 2 + delayMsec;

	for (int i = 0; i < items; ++i) {
		Item item = NewItem(default_namespace);
		item[idIdxName_] = i;
		item[intField_] = updateTimeMsec + (i / 2) + delayMsec;
		Upsert(default_namespace, item);
	}
	for (auto nowV = now(); nowV < updateTimeMsec + delayMsec; nowV = now()) {
		std::this_thread::sleep_for(std::chrono::milliseconds(10));
	}
	auto qr = rt.ExecSQL("update test_namespace set timeField = NOW(msec) WHERE int_field = NOW(msec);");
	if (now() - updateTimeMsec > maxDiffMsec) {
		GTEST_SKIP();
	}
	ASSERT_EQ(qr.Count(), 2);
	for (auto& it : qr) {
		auto item = it.GetItem(false);
		ASSERT_EQ(item["timeField"].As<int64_t>(), item["int_field"].As<int64_t>());
	}
}

TEST_F(UpdateScalarExpressions, UpdateExpressionNowIsSameForAllItems) {
	defineDefaultNamespace();
	fillDefaultNamespace();

	QueryResults qr;
	const auto err = rt.UpdateErr(Query{default_namespace}
									  .Set("extra", Variant{"now(nsec)"}, HasExpression_True)
									  .Set("nested.timeField", Variant{"now(usec)"}, HasExpression_True),
								  qr);
	ASSERT_TRUE(err.ok()) << err.what();
	ASSERT_GT(qr.Count(), 1);
	std::optional<int64_t> nowNsec;
	for (auto& it : qr) {
		Item item{it.GetItem(false)};
		const auto nsec = item["extra"].As<int64_t>();
		if (!nowNsec) {
			nowNsec = nsec;
		}
		ASSERT_EQ(nsec, *nowNsec);
		ASSERT_EQ(item["nested.timeField"].As<int64_t>(), nsec / 1000);
	}
}

TEST_F(UpdateScalarExpressions, TestUpdateFieldWithExpressions) {
	defineDefaultNamespace();
	fillDefaultNamespace();

	auto qr = rt.ExecSQL(
		"update test_namespace set int_field = ((7+8)*(4-3))/3, extra = (SERIAL() + 1)*3, nested.timeField = int_field - 1 where id >= "
		"0;");
	ASSERT_GT(qr.Count(), 0);

	int i = 1;
	for (auto& it : qr) {
		Item item(it.GetItem(false));
		Variant intFieldVal = item[intField_];
		Variant extraFieldVal = item["extra"];
		Variant timeFieldVal = item["nested.timeField"];
		ASSERT_EQ(intFieldVal.As<int>(), 5);
		ASSERT_EQ(extraFieldVal.As<int>(), (i + 1) * 3);
		ASSERT_EQ(timeFieldVal.As<int>(), 4);
		++i;
	}
}

TEST_F(UpdateScalarExpressions, TestUpdateExpressionWithoutWhere) {
	defineDefaultNamespace();
	fillDefaultNamespace();

	const auto parsed = Query::FromSQL("update test_namespace set int_field = int_field+1;");
	const auto parsedImpl = Impl(parsed);
	ASSERT_EQ(parsedImpl.UpdateFields().size(), 1);
	EXPECT_TRUE(parsedImpl.UpdateFields()[0].IsExpression());
	EXPECT_EQ(parsedImpl.UpdateFields()[0].Values().front().As<std::string>(), "int_field+1");
	EXPECT_EQ(parsedImpl.Entries().Size(), 0);

	auto qr = rt.ExecSQL("update test_namespace set int_field = int_field+1;");
	ASSERT_EQ(qr.Count(), 1000);
	int i = 0;
	for (auto& it : qr) {
		Item item(it.GetItem(false));
		ASSERT_EQ(item[intField_].As<int>(), i + 1) << i;
		++i;
	}
}

TEST_F(UpdateScalarExpressions, TestUpdateArithmeticExpressionPrecedence) {
	defineDefaultNamespace();
	fillDefaultNamespace();

	for (const auto& test : kArithmeticPrecedenceCases) {
		if (!test.updateSqlSafe) {
			continue;
		}
		const auto expression = ExpandArithmeticPrecedenceExpr(test.expr, "int_field");
		ASSERT_EQ(rt.ExecSQL("UPDATE test_namespace SET int_field = 8 WHERE id = 0;").Count(), 1) << expression;

		auto qr = rt.ExecSQL("UPDATE test_namespace SET int_field = " + expression + " WHERE id = 0;");
		ASSERT_EQ(qr.Count(), 1) << expression;
		Item item{qr.begin().GetItem(false)};
		ASSERT_EQ(item[intField_].As<int>(), static_cast<int>(test.expected)) << expression;
	}
}

TEST_F(UpdateScalarExpressions, TestUpdateDivisionByZero) {
	defineDefaultNamespace();
	fillDefaultNamespace();

	QueryResults qr;
	auto err = rt.UpdateErr(Query::FromSQL("UPDATE test_namespace SET int_field = int_field/0 WHERE id = 0"), qr);
	ASSERT_FALSE(err.ok());
	EXPECT_THAT(err.what(), ::testing::HasSubstr("Division by zero"));
}

TEST_F(UpdateScalarExpressions, TestUpdateIntegerOverflow) {
	defineDefaultNamespace();
	fillDefaultNamespace();

	for (const std::string_view expression : {"9223372036854775807+1", "9223372036854775807*1000", "-9223372036854775807-2",
											  "(-9223372036854775807-1)*-1", "-(-9223372036854775807-1)"}) {
		ASSERT_EQ(rt.ExecSQL("UPDATE test_namespace SET int_field = 42 WHERE id = 0;").Count(), 1);

		QueryResults qr;
		auto err = rt.UpdateErr(
			Query{default_namespace}.Where(idIdxName_, CondEq, 0).Set(intField_, Variant{std::string{expression}}, HasExpression_True), qr);
		ASSERT_EQ(err.code(), errLogic) << expression << ": " << err.what();
		EXPECT_THAT(err.what(), ::testing::HasSubstr("Integer overflow")) << expression;

		auto selected = rt.Select(Query{default_namespace}.Where(idIdxName_, CondEq, 0));
		auto item = selected.begin().GetItem(false);
		ASSERT_EQ(item[intField_].As<int>(), 42) << expression;
	}
}

TEST_F(UpdateScalarExpressions, TestUpdateExpressionFunctions) {
	defineDefaultNamespace();
	fillDefaultNamespace();

	auto qr = rt.ExecSQL(
		"UPDATE test_namespace SET int_field = flat_array_len(indexed_array_field)+1, "
		"extra = SERIAL()+1, nested.timeField = NOW(sec), string_field = serial() WHERE id = 0;");
	ASSERT_EQ(qr.Count(), 1);
	Item item{qr.begin().GetItem(false)};
	ASSERT_EQ(item[intField_].As<int>(), 11);
	ASSERT_EQ(item["extra"].As<int>(), 2);
	ASSERT_EQ(item[stringField_].As<std::string>(), "1");
	const auto nowDelta = reindexer::getTimeNow(reindexer::TimeUnit::sec) - item["nested.timeField"].As<int64_t>();
	EXPECT_GE(nowDelta, 0);
	EXPECT_LE(nowDelta, 1);

	const auto err = queryBuildError([&] {
		return Query{default_namespace}.Where(idIdxName_, CondEq, 0).Set(intField_, Variant{"serial(unused)"}, HasExpression_True);
	});
	EXPECT_EQ(err.code(), errParams) << err.what();
	EXPECT_THAT(err.what(), ::testing::HasSubstr("'serial' expects 0 arguments"));
}

TEST_F(UpdateScalarExpressions, TestUpdateExpressionNestedArrayIndex) {
	const auto run = [this](bool sparse) {
		const std::string ns = sparse ? "nested_expr_sparse" : "nested_expr";
		rt.OpenNamespace(ns);
		rt.AddIndex(ns, {"id", "hash", "int", IndexOpts().PK()});
		auto opts = IndexOpts().Array();
		if (sparse) {
			std::ignore = opts.Sparse();
		}
		rt.AddIndex(ns, {"nested_idx", reindexer::JsonPaths{"nested.field1"}, "hash", "int64", opts});
		rt.UpsertJSON(ns, R"({"id":0,"nested":[{"field1":10,"field2":1},{"field1":20,"field2":2},{"field1":30,"field2":3}]})");

		auto qr = rt.ExecSQL(fmt::format("UPDATE {} SET nested[0].field1 = nested[0].field1+5+nested[2].field2 WHERE id = 0", ns));
		ASSERT_EQ(qr.Count(), 1) << ns;
		EXPECT_EQ(qr.begin().GetItem(false)["nested[0].field1"].As<int64_t>(), 18) << ns;

		qr = rt.ExecSQL(fmt::format("UPDATE {} SET nested[1].field1 = nested[1].field1*10+nested[2].field2 WHERE id = 0", ns));
		ASSERT_EQ(qr.Count(), 1) << ns;
		EXPECT_EQ(qr.begin().GetItem(false)["nested[1].field1"].As<int64_t>(), 203) << ns;
	};
	run(false);
	run(true);
}

TEST_F(UpdateScalarExpressions, TestUpdateExpressionNestedArraySerial) {
	rt.OpenNamespace(default_namespace);
	rt.AddIndex(default_namespace, {"id", "hash", "int", IndexOpts().PK()});
	rt.AddIndex(default_namespace, {"nested_idx", reindexer::JsonPaths{"nested.field1"}, "hash", "string", IndexOpts().Array()});
	rt.UpsertJSON(default_namespace, R"({"id":0,"nested":[{"field1":"a"},{"field1":"b"},{"field1":"c"}]})");

	auto qr = rt.ExecSQL("UPDATE test_namespace SET nested[0].field1 = serial() WHERE id = 0");
	ASSERT_EQ(qr.Count(), 1);
	EXPECT_EQ(qr.begin().GetItem(false)["nested[0].field1"].As<std::string>(), "1");
}

TEST_F(UpdateScalarExpressions, TestUpdateExpressionKeywordFieldNames) {
	rt.OpenNamespace(default_namespace);
	DefineNamespaceDataset(
		default_namespace,
		{IndexDeclaration{idIdxName_, "hash", "int", IndexOpts().PK(), 0}, IndexDeclaration{"true", "hash", "int", IndexOpts(), 0},
		 IndexDeclaration{"false", "hash", "int", IndexOpts(), 0}, IndexDeclaration{"null", "hash", "int", IndexOpts(), 0},
		 IndexDeclaration{"array_remove", "hash", "int", IndexOpts(), 0}, IndexDeclaration{"result", "hash", "int", IndexOpts(), 0}});
	Item item = NewItem(default_namespace);
	item[idIdxName_] = 0;
	item["true"] = 1;
	item["false"] = 2;
	item["null"] = 3;
	item["array_remove"] = 4;
	item["result"] = 0;
	Upsert(default_namespace, item);

	auto qr = rt.ExecSQL(R"(UPDATE test_namespace SET result = "true"+"false"+"null"+array_remove WHERE id = 0;)");
	ASSERT_EQ(qr.Count(), 1);
	EXPECT_EQ(qr.begin().GetItem(false)["result"].As<int>(), 10);
}

class [[nodiscard]] UpdateExpressionValidation : public NamespaceDatasetTestBase {};

TEST_F(UpdateExpressionValidation, TestUpdateNullArithmeticRejected) {
	defineDefaultNamespace();
	fillDefaultNamespace();

	for (const std::string_view expression :
		 {"non_existing_field+1", R"("null"+1)", R"(-"null")", "-non_existing_field", R"(1-"null")", R"("null"-1)"}) {
		ASSERT_EQ(rt.ExecSQL("UPDATE test_namespace SET int_field = 42 WHERE id = 0;").Count(), 1);
		QueryResults qr;
		auto err = rt.UpdateErr(
			Query{default_namespace}.Where(idIdxName_, CondEq, 0).Set(intField_, Variant{std::string{expression}}, HasExpression_True), qr);
		ASSERT_EQ(err.code(), errParams) << expression << ": " << err.what();
		EXPECT_THAT(err.what(), ::testing::HasSubstr("Unable to use array and null values outside of the arrays concatenation"))
			<< expression;

		auto selected = rt.Select(Query{default_namespace}.Where(idIdxName_, CondEq, 0));
		auto item = selected.begin().GetItem(false);
		ASSERT_EQ(item[intField_].As<int>(), 42) << expression;
	}
}

TEST_F(UpdateExpressionValidation, TestUpdateEmptySparseArithmeticRejected) {
	defineDefaultNamespace();

	Item item = NewItem(default_namespace);
	item[idIdxName_] = 0;
	item[intField_] = 42;
	item[stringField_] = "0";
	item[boolField_] = false;
	item[doubleField_] = 0.0;
	item[indexedArrayField_] = RandIntVector(1, 0, 1);
	Upsert(default_namespace, item);

	QueryResults qr;
	const auto err = rt.UpdateErr(
		Query{default_namespace}.Where(idIdxName_, CondEq, 0).Set(intField_, Variant{sparseField_ + " * 2"}, HasExpression_True), qr);
	ASSERT_EQ(err.code(), errParams) << err.what();
	EXPECT_THAT(err.what(), ::testing::HasSubstr("Unable to use array and null values outside of the arrays concatenation"));

	auto selected = rt.Select(Query{default_namespace}.Where(idIdxName_, CondEq, 0));
	auto after = selected.begin().GetItem(false);
	ASSERT_EQ(after[intField_].As<int>(), 42);
}

TEST_F(UpdateExpressionValidation, TestUpdateEmptyJsonPathFieldsRejected) {
	rt.OpenNamespace(default_namespace);
	DefineNamespaceDataset(default_namespace, {IndexDeclaration{idIdxName_, "hash", "int", IndexOpts().PK(), 0},
											   IndexDeclaration{"sparse_idx", "hash", "int", IndexOpts().Sparse(), 0},
											   IndexDeclaration{"sparse_arr", "hash", "int", IndexOpts().Array().Sparse(), 0}});

	rt.UpsertJSON(default_namespace, R"j({"id":0,"sparse_idx":null,"sparse_arr":null,"plain":null,"plain_arr":null})j");
	rt.UpsertJSON(default_namespace, R"j({"id":1,"sparse_arr":[],"plain_arr":[]})j");
	rt.UpsertJSON(default_namespace, R"j({"id":2})j");

	const auto expectRejected = [this](int id, std::string_view expression, std::string_view message) {
		QueryResults qr;
		const auto err = rt.UpdateErr(
			Query{default_namespace}.Where(idIdxName_, CondEq, id).Set("field", Variant{std::string{expression}}, HasExpression_True), qr);
		ASSERT_EQ(err.code(), errParams) << "id=" << id << " " << expression << ": " << err.what();
		EXPECT_THAT(err.what(), ::testing::HasSubstr(message)) << "id=" << id << " " << expression;
		auto selected = rt.Select(Query{default_namespace}.Where(idIdxName_, CondEq, id));
		auto item = selected.begin().GetItem(false);
		EXPECT_THAT(item.GetJSON(), ::testing::Not(::testing::HasSubstr("\"field\""))) << "id=" << id << " " << expression;
	};

	for (const int id : {0, 2}) {
		expectRejected(id, "sparse_idx * 2", "Unable to use array and null values outside of the arrays concatenation");
		expectRejected(id, "plain * 2", "Unable to use array and null values outside of the arrays concatenation");
	}
	const auto expectEmptyArray = [this](int id, std::string_view expression) {
		QueryResults qr;
		const auto err = rt.UpdateErr(
			Query{default_namespace}.Where(idIdxName_, CondEq, id).Set("field", Variant{std::string{expression}}, HasExpression_True), qr);
		ASSERT_TRUE(err.ok()) << "id=" << id << " " << expression << ": " << err.what();
		auto selected = rt.Select(Query{default_namespace}.Where(idIdxName_, CondEq, id));
		auto item = selected.begin().GetItem(false);
		EXPECT_THAT(item.GetJSON(), ::testing::HasSubstr("\"field\":[]")) << "id=" << id << " " << expression;
	};
	for (const int id : {0, 1, 2}) {
		expectEmptyArray(id, "array_remove(sparse_arr, 1)");
		expectEmptyArray(id, "array_remove(plain_arr, 1)");
		expectEmptyArray(id, "array_remove(nonexist, 1)");
		expectEmptyArray(id, "array_remove_once(sparse_arr, 1)");
	}
}

TEST_F(UpdateExpressionValidation, TestUpdateNonexistFieldExpressions) {
	rt.OpenNamespace(default_namespace);
	rt.AddIndex(default_namespace, {"id", "hash", "int", IndexOpts().PK()});
	rt.AddIndex(default_namespace, {"arr", "hash", "int", IndexOpts().Array()});
	rt.UpsertJSON(default_namespace, R"({"id":10,"arr":[1,2,3]})");

	{
		QueryResults qr;
		const auto err = rt.UpdateErr(Query::FromSQL("UPDATE test_namespace SET id = nonexist-2"), qr);
		ASSERT_EQ(err.code(), errParams) << err.what();
		EXPECT_THAT(err.what(), ::testing::HasSubstr("Unable to use array and null values outside of the arrays concatenation"));
		auto selected = rt.Select(Query{default_namespace}.Where("id", CondEq, 10));
		auto item = selected.begin().GetItem(false);
		EXPECT_EQ(item["id"].As<int>(), 10);
	}
	{
		auto qr = rt.ExecSQL("UPDATE test_namespace SET arr = nonexist||arr");
		ASSERT_EQ(qr.Count(), 1);
		const VariantArray arr = qr.begin().GetItem(false)["arr"];
		ASSERT_EQ(arr.size(), 3);
		EXPECT_EQ(arr[0].As<int>(), 1);
		EXPECT_EQ(arr[1].As<int>(), 2);
		EXPECT_EQ(arr[2].As<int>(), 3);
	}
	{
		auto qr = rt.ExecSQL("UPDATE test_namespace SET arr = array_remove(nonexist, 1)");
		ASSERT_EQ(qr.Count(), 1);
		const VariantArray arr = qr.begin().GetItem(false)["arr"];
		EXPECT_TRUE(arr.empty());
		EXPECT_TRUE(arr.IsArrayValue());
	}
}

TEST_F(UpdateExpressionValidation, TestUpdateCompositeIndexExpressionRejected) {
	defineDefaultNamespace();
	fillDefaultNamespace();
	rt.AddIndex(default_namespace, reindexer::IndexDef{"comp_single", {intField_}, "hash", "composite", IndexOpts()});
	rt.AddIndex(default_namespace, reindexer::IndexDef{"comp_idx", {intField_, stringField_}, "hash", "composite", IndexOpts()});
	rt.AddIndex(default_namespace, reindexer::IndexDef{"comp_array", {idIdxName_, intField_}, "hash", "composite", IndexOpts().Array()});

	ASSERT_EQ(rt.ExecSQL("UPDATE test_namespace SET int_field = 42 WHERE id = 0;").Count(), 1);

	for (const std::string_view name : {"comp_single", "comp_idx", "comp_array"}) {
		for (const std::string_view expression :
			 {fmt::format("{} * 2", name), fmt::format("{} || {}", name, name), fmt::format("array_remove({}, 1)", name)}) {
			QueryResults qr;
			auto err = rt.UpdateErr(
				Query{default_namespace}.Where(idIdxName_, CondEq, 0).Set(intField_, Variant{expression}, HasExpression_True), qr);
			ASSERT_EQ(err.code(), errParams) << expression << ": " << err.what();
			EXPECT_THAT(err.what(), ::testing::HasSubstr("Composite indexes are not supported in UPDATE expressions")) << expression;

			auto selected = rt.Select(Query{default_namespace}.Where(idIdxName_, CondEq, 0));
			auto item = selected.begin().GetItem(false);
			ASSERT_EQ(item[intField_].As<int>(), 42) << expression;
		}
	}

	for (const std::string_view expression : {"comp_array || comp_array", "comp_idx || comp_array", "comp_array || [1]"}) {
		QueryResults qr;
		auto err = rt.UpdateErr(
			Query{default_namespace}.Where(idIdxName_, CondEq, 0).Set("field", Variant{std::string{expression}}, HasExpression_True), qr);
		ASSERT_EQ(err.code(), errParams) << expression << ": " << err.what();
		EXPECT_THAT(err.what(), ::testing::HasSubstr("Composite indexes are not supported in UPDATE expressions")) << expression;

		qr = QueryResults();
		err = rt.reindexer->ExecSQL(fmt::format("UPDATE test_namespace SET field = {} WHERE id = 0", expression), qr);
		ASSERT_EQ(err.code(), errParams) << "SQL " << expression << ": " << err.what();
		EXPECT_THAT(err.what(), ::testing::HasSubstr("Composite indexes are not supported in UPDATE expressions")) << "SQL " << expression;

		auto selected = rt.Select(Query{default_namespace}.Where(idIdxName_, CondEq, 0));
		auto item = selected.begin().GetItem(false);
		EXPECT_THAT(item.GetJSON(), ::testing::Not(::testing::HasSubstr("\"field\""))) << expression;
	}
}

TEST_F(UpdateExpressionValidation, TestUpdateExpressionSyntaxErrors) {
	defineDefaultNamespace();
	fillDefaultNamespace();

	const auto buildError = [&](std::string_view expression) {
		return queryBuildError([&] {
			return Query{default_namespace}
				.Where(idIdxName_, CondEq, 0)
				.Set(intField_, Variant{std::string{expression}}, HasExpression_True);
		});
	};

	for (const std::string_view expression : {"1)", "1 unexpected", "(1+2", "unknown_func()", "[foo]"}) {
		const auto err = buildError(expression);
		ASSERT_EQ(err.code(), errParams) << expression << ": " << err.what();
	}

	for (const auto& [expression, message] : std::initializer_list<std::pair<std::string_view, std::string_view>>{
			 {"indexed_array_field | [1]", "Unexpected token in expression: '|'"},
			 {"|| []", "Unexpected token in expression: '||'"},
			 {"indexed_array_field ||| []", "Unexpected token in expression: '|'"},
			 {"indexed_array_field || || []", "Unexpected token in expression: '||'"},
			 {"serialfail()", "Function 'serialfail' is not supported"},
		 }) {
		const auto err = buildError(expression);
		ASSERT_EQ(err.code(), errParams) << expression << ": " << err.what();
		EXPECT_THAT(err.what(), ::testing::HasSubstr(message)) << expression;
	}

	ASSERT_EQ(rt.ExecSQL("UPDATE test_namespace SET int_field = 42 WHERE id = 0;").Count(), 1);
	QueryResults qr;
	const auto err = rt.UpdateErr(Query{default_namespace}
									  .Where(idIdxName_, CondEq, 0)
									  .Set(intField_, Variant{"(indexed_array_field || [1]) * 2"}, HasExpression_True),
								  qr);
	ASSERT_EQ(err.code(), errParams) << err.what();
	EXPECT_THAT(err.what(), ::testing::HasSubstr("Unable to mix arrays concatenation and arithmetic operations. Got token: '*'"));
	auto selected = rt.Select(Query{default_namespace}.Where(idIdxName_, CondEq, 0));
	ASSERT_EQ(selected.begin().GetItem(false)[intField_].As<int>(), 42);
}

TEST_F(UpdateExpressionValidation, UpdateExpressionErrorsDoNotDependOnMatches) {
	defineDefaultNamespace();
	fillDefaultNamespace();

	for (const auto& [expressionText, messageText] : std::initializer_list<std::pair<std::string_view, std::string_view>>{
			 {"1 +* 2", "Unexpected token in expression: '*'"},
			 {"nosuchfunc(1)", "Function 'nosuchfunc' is not supported"},
			 {"skip_embedding() + 1", "Function 'skip_embedding' is not supported"},
		 }) {
		const std::string expression{expressionText};
		const std::string_view message{messageText};
		const auto checkError = [&](const reindexer::Error& err, std::string_view source) {
			EXPECT_EQ(err.code(), errParams) << source << ", " << expression << ": " << err.what();
			EXPECT_THAT(err.what(), ::testing::HasSubstr(message)) << source << ", " << expression;
		};

		checkError(
			queryBuildError([&] {
				return Query{default_namespace}.Where(idIdxName_, CondEq, -1).Set(intField_, Variant{expression}, HasExpression_True);
			}),
			"builder");

		const auto sql = fmt::format("UPDATE {} SET {} = {} WHERE {} = -1", default_namespace, intField_, expression, idIdxName_);
		checkError(queryBuildError([&] { return Query::FromSQL(sql); }), "sql");
		QueryResults qr;
		checkError(rt.reindexer->ExecSQL(sql, qr), "ExecSQL");

		const auto dsl = fmt::format(R"({{"namespace":"{}","type":"update","filters":[{{"op":"and","field":"{}","cond":"eq","value":-1}}],)"
									 R"("update_fields":[{{"name":"{}","type":"expression","values":["{}"]}}]}})",
									 default_namespace, idIdxName_, intField_, expression);
		checkError(queryBuildError([&] { return Query::FromJSON(dsl); }), "dsl");

		std::string placeholder(expression.size(), ' ');
		placeholder.front() = '1';
		reindexer::WrSerializer wser;
		Query{default_namespace}
			.Where(idIdxName_, CondEq, -1)
			.Set(intField_, Variant{placeholder}, HasExpression_True)
			.Serialize(wser, QueryFormatV2);
		std::string serialized{wser.Slice()};
		const auto pos = serialized.find(placeholder);
		ASSERT_NE(pos, std::string::npos);
		serialized.replace(pos, placeholder.size(), expression);
		checkError(queryBuildError([&] {
					   reindexer::Serializer ser{serialized};
					   return Query::Deserialize(ser, QueryFormatV2);
				   }),
				   "deserialize");
	}

	QueryResults qr;
	const auto err = rt.UpdateErr(
		Query{default_namespace}.Where(idIdxName_, CondEq, -1).Set(intField_, Variant{"skip_embedding()"}, HasExpression_True), qr);
	EXPECT_EQ(err.code(), errParams) << err.what();
	EXPECT_THAT(err.what(), ::testing::HasSubstr("Function 'skip_embedding' is not supported"));
}

TEST_F(UpdateExpressionValidation, TestUpdateExpressionTypeErrors) {
	defineDefaultNamespace();
	fillDefaultNamespace();

	for (const std::string& expression : {stringField_ + "+1", std::string{"'2'+1"}, emptyField_ + "+1"}) {
		ASSERT_EQ(rt.ExecSQL("UPDATE test_namespace SET int_field = 42 WHERE id = 0;").Count(), 1);

		QueryResults qr;
		auto err = rt.UpdateErr(
			Query{default_namespace}.Where(idIdxName_, CondEq, 0).Set(intField_, Variant{std::string{expression}}, HasExpression_True), qr);
		ASSERT_EQ(err.code(), errParams) << expression << ": " << err.what();

		auto selected = rt.Select(Query{default_namespace}.Where(idIdxName_, CondEq, 0));
		auto item = selected.begin().GetItem(false);
		ASSERT_EQ(item[intField_].As<int>(), 42) << expression;
	}
}

TEST_F(UpdateExpressionValidation, TestUpdateExpressionMixArrayAndScalar) {
	defineDefaultNamespace();
	fillDefaultNamespace();

	ASSERT_EQ(rt.ExecSQL("UPDATE test_namespace SET int_field = 42 WHERE id = 0;").Count(), 1);

	for (const auto& [field, expression] : std::initializer_list<std::pair<std::string_view, std::string_view>>{
			 {intField_, "indexed_array_field + 1"},
			 {indexedArrayField_, "indexed_array_field || 1"},
			 {indexedArrayField_, "2 + 3 || [4]"},
			 {indexedArrayField_, "[1] || [2] + 3"},
		 }) {
		auto beforeQr = rt.Select(Query{default_namespace}.Where(idIdxName_, CondEq, 0));
		const std::string before{beforeQr.begin().GetItem(false).GetJSON()};
		QueryResults qr;
		auto err = rt.UpdateErr(Query{default_namespace}
									.Where(idIdxName_, CondEq, 0)
									.Set(std::string{field}, Variant{std::string{expression}}, HasExpression_True),
								qr);
		ASSERT_FALSE(err.ok()) << expression << ": " << err.what();
		EXPECT_THAT(err.what(),
					::testing::AnyOf(::testing::HasSubstr("Unable to mix arrays concatenation and arithmetic operations"),
									 ::testing::HasSubstr("Unable to use scalar values in the arrays concatenation expressions"),
									 ::testing::HasSubstr("Unable to use array and null values outside of the arrays concatenation")))
			<< expression;

		auto afterQr = rt.Select(Query{default_namespace}.Where(idIdxName_, CondEq, 0));
		const std::string after{afterQr.begin().GetItem(false).GetJSON()};
		ASSERT_EQ(after, before) << expression;
	}
}

TEST_F(UpdateExpressionValidation, TestUpdateExpressionSingleElementArrayArithmeticRejected) {
	defineDefaultNamespace();
	fillDefaultNamespace();

	ASSERT_EQ(rt.ExecSQL("UPDATE test_namespace SET indexed_array_field = [41], array_field = [10] WHERE id = 0;").Count(), 1);
	for (const auto& expr : {"indexed_array_field+1", "1+indexed_array_field", "array_field+1", "1+array_field", "-indexed_array_field"}) {
		QueryResults qr;
		auto err = rt.UpdateErr(
			Query{default_namespace}.Where(idIdxName_, CondEq, 0).Set(intField_, Variant{std::string{expr}}, HasExpression_True), qr);
		ASSERT_EQ(err.code(), errParams) << expr << ": " << err.what();
		EXPECT_THAT(err.what(), ::testing::HasSubstr("Unable to use array and null values outside of the arrays concatenation")) << expr;
	}
}

}  // namespace reindexer_tests
