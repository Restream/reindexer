#if REINDEX_WITH_STRHOLDER_CHECKS
#include <gtest/gtest.h>
#include "core/cjson/tagsmatcher.h"
#include "core/dbconfig.h"
#include "core/definitions/indexdef.h"
#include "core/index/index.h"
#include "core/namespace/stringsholder.h"

namespace reindexer_tests {

using reindexer::IndexOpts;
using reindexer::Variant;

TEST(StringArrayIndex, RemovingRowReleasesAllOriginalStrings) {
	struct [[nodiscard]] StringCollector final : reindexer::Index::OwnedStringPtrCollector {
		size_t searchKeys{0};
		size_t originalStrings{0};
		void Add(const reindexer::key_string_impl*) override { ++originalStrings; }
		void Add(const reindexer::key_string_impl*, const void*, ContainsIdFn) override { ++searchKeys; }
	};
	for (const auto type : {"hash", "tree"}) {
		SCOPED_TRACE(type);

		const auto checkRemoval = [type](const char* scenario, CollateMode mode, const reindexer::VariantArray& tags,
										 size_t expectedOriginals) {
			SCOPED_TRACE(scenario);
			const reindexer::IndexDef indexDef{"tags", {"tags"}, type, "string", IndexOpts{}.Array().SetCollateMode(mode)};
			auto index{reindexer::Index::New(indexDef, reindexer::PayloadType{}, reindexer::FieldsSet{}, reindexer::TagsMatcher{},
											 reindexer::NamespaceCacheConfigData{}, 0)};

			bool clearCache = false;
			reindexer::VariantArray values;
			reindexer::StringsHolder holder;
			const auto rowId = reindexer::IdType::FromNumber(1);
			index->Upsert(values, {Variant{"unchanged"}}, reindexer::IdType::FromNumber(0), clearCache);
			index->Upsert(values, tags, rowId, clearCache);
			ASSERT_EQ(values.size(), 2);

			StringCollector before;
			index->CollectOwnedStringPtrs(before);
			ASSERT_EQ(before.searchKeys, 2);
			ASSERT_EQ(before.originalStrings, expectedOriginals);

			index->Delete(values, rowId, reindexer::MustExist_True, holder, clearCache);
			StringCollector after;
			index->CollectOwnedStringPtrs(after);
			EXPECT_EQ(after.searchKeys, 1);
			EXPECT_EQ(after.originalStrings, 1);

			index->Delete(Variant{"unchanged"}, reindexer::IdType::FromNumber(0), reindexer::MustExist_True, holder, clearCache);
			StringCollector empty;
			index->CollectOwnedStringPtrs(empty);
			EXPECT_EQ(empty.searchKeys, 0);
			EXPECT_EQ(empty.originalStrings, 0);
		};

		checkRemoval("DuplicateStrings", CollateNumeric, {Variant{"tag"}, Variant{"tag"}}, 2);
		checkRemoval("CollateEquivalentStrings", CollateASCII, {Variant{"Tag"}, Variant{"tag"}}, 3);
	}
}

}  // namespace reindexer_tests

#endif	// REINDEX_WITH_STRHOLDER_CHECKS
