#pragma once

#include "core/queryresults/queryresults.h"
#include "reindexertestapi.h"

namespace reindexer_tests {

void expectItemJsonValid(reindexer::QueryResults::Iterator& it, bool print = false);
void checkUpdatedArrayResults(ReindexerTestApi<reindexer::Reindexer>& rt, const reindexer::Query& baseQuery,
							  const reindexer::Query& testQuery, std::string_view ns, std::string_view pattern, std::string_view field,
							  const reindexer::VariantArray& expectedValues, std::string_view description, int resCount = 5);

}  // namespace reindexer_tests
