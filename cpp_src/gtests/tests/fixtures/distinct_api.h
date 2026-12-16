#pragma once

#include "queries_verifier.h"
#include "reindexer_api.h"

namespace reindexer_tests {

class [[nodiscard]] DistinctApi : public ReindexerApi, public QueriesVerifier {
	void SetUp() override {
		using reindexer::IndexOpts;

		setPkFields(default_namespace, {"id"});
		rt.OpenNamespace(default_namespace);
		rt.AddIndex(default_namespace, {"id", "hash", "int", IndexOpts{}.PK()});
	}
};

}  // namespace reindexer_tests
