#include "update_test_helpers.h"

#include <gtest/gtest.h>
#include <iostream>
#include "core/item.h"
#include "core/query/query.h"
#include "tools/serilize/wrserializer.h"

namespace reindexer_tests {
using reindexer::Query;
using reindexer::Error;

using reindexer::Item;
using reindexer::QueryResults;
using reindexer::VariantArray;

void expectItemJsonValid(QueryResults::Iterator& it, bool print) {
	reindexer::WrSerializer wrser;
	Error err = it.GetJSON(wrser, false);
	ASSERT_TRUE(err.ok()) << err.what();
	if (err.ok() && print) {
		std::cout << wrser.Slice() << std::endl;
	}
}

void checkUpdatedArrayResults(ReindexerTestApi<reindexer::Reindexer>& rt, const Query& baseQuery, const Query& testQuery,
							  std::string_view ns, std::string_view pattern, std::string_view field, const VariantArray& expectedValues,
							  std::string_view description, int resCount) {
	SCOPED_TRACE(description);

	QueryResults qr;
	auto err = rt.UpdateErr(testQuery, qr);
	ASSERT_TRUE(err.ok()) << err.what();

	// Check initial result
	ASSERT_EQ(qr.Count(), resCount);
	std::vector<std::string> initialResults;
	initialResults.reserve(qr.Count());
	for (QueryResults::Iterator it : qr) {
		Item item = it.GetItem(false);
		expectItemJsonValid(it);
		const auto json = item.GetJSON();
		ASSERT_NE(json.find(pattern), std::string::npos) << "JSON: " << json << ";\npattern: " << pattern;
		initialResults.emplace_back(json);
		const VariantArray values = item[field];
		ASSERT_EQ(values.size(), expectedValues.size());
		ASSERT_EQ(values.IsArrayValue(), expectedValues.IsArrayValue());
		for (size_t i = 0; i < values.size(); ++i) {
			ASSERT_TRUE(values[i].Type().IsSame(expectedValues[i].Type()))
				<< values[i].Type().Name() << "!=" << expectedValues[i].Type().Name();
			if (values[i].Type().IsSame(reindexer::KeyValueType::Null())) {
				continue;
			}
			ASSERT_EQ(values[i], expectedValues[i]);
		}
	}
	// Check select results
	QueryResults qrSelect;
	const Query q = expectedValues.size() ? Query(ns).Where(field, CondAllSet, expectedValues) : baseQuery;
	err = rt.SelectErr(q, qrSelect);
	ASSERT_TRUE(err.ok()) << err.what();
	ASSERT_EQ(qrSelect.Count(), qr.Count());
	unsigned i = 0;
	for (QueryResults::Iterator it : qrSelect) {
		Item item = it.GetItem(false);
		expectItemJsonValid(it);
		const auto json = item.GetJSON();
		ASSERT_EQ(json, initialResults[i++]);
		const VariantArray values = item[field];
		ASSERT_EQ(values.size(), expectedValues.size());
		ASSERT_EQ(values.IsArrayValue(), expectedValues.IsArrayValue());
		for (size_t j = 0; j < values.size(); ++j) {
			ASSERT_TRUE(values[j].Type().IsSame(expectedValues[j].Type()))
				<< values[j].Type().Name() << "!=" << expectedValues[j].Type().Name();
			if (values[j].Type().IsSame(reindexer::KeyValueType::Null())) {
				continue;
			}
			ASSERT_EQ(values[j], expectedValues[j]);
		}
	}
}

}  // namespace reindexer_tests
