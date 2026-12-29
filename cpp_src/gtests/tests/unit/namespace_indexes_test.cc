#include <optional>
#include "core/namespace/namespacestat.h"
#include "core/namespace/snapshot/snapshotrecord.h"
#include "gmock/gmock.h"
#include "gtests/tools.h"
#include "reindexer_api.h"
#include "tools/serilize/wrserializer.h"

namespace reindexer_tests {
using reindexer::Query;
using reindexer::Error;

using reindexer::IndexOpts;
using reindexer::Variant;
using reindexer::VariantArray;

class [[nodiscard]] NamespaceIndexes : public ReindexerApi {
protected:
	const std::string idIdxName_ = "id";
	const std::string intField_ = "int_field";
	const std::string stringField_ = "string_field";
};

TEST_F(NamespaceIndexes, TupleColumnSize) {
	// Check, that -tuple index does not have column subindex
	constexpr auto kNoColumnIdx = "no_column_idx";
	rt.OpenNamespace(default_namespace);
	DefineNamespaceDataset(default_namespace, {IndexDeclaration{idIdxName_, "hash", "int", IndexOpts().PK(), 0},
											   IndexDeclaration{"date", "-", "int64", IndexOpts(), 0},
											   IndexDeclaration{kNoColumnIdx, "-", "int64", IndexOpts().NoIndexColumn(), 0}});

	constexpr int kDataCount = 500;
	for (int i = 0; i < kDataCount; ++i) {
		rt.UpsertJSON(default_namespace, fmt::format(R"j({{"{}":{},"date":{},"{}":{}}})j", idIdxName_, i, rand(), kNoColumnIdx, rand()));
	}

	auto memstats = getMemStat(*rt.reindexer, default_namespace);
	const VariantArray sizes(memstats["indexes.column_size"]);
	const VariantArray names(memstats["indexes.name"]);
	[[maybe_unused]] constexpr int kMaxEmptyColumnSize = 32;  // Platform dependant
#ifndef REINDEX_DEBUG_CONTAINERS
	ASSERT_EQ(sizes.size(), 4);
	EXPECT_LE(sizes[0].As<int>(), kMaxEmptyColumnSize);
	EXPECT_LE(sizes[3].As<int>(), kMaxEmptyColumnSize);
	EXPECT_GT(sizes[1].As<int>(), kDataCount);
	EXPECT_GT(sizes[2].As<int>(), kDataCount);
#endif	// REINDEX_DEBUG_CONTAINERS
	ASSERT_EQ(names.size(), 4);
	EXPECT_EQ(names[0].As<std::string>(), "-tuple");
	EXPECT_EQ(names[1].As<std::string>(), idIdxName_);
	EXPECT_EQ(names[2].As<std::string>(), "date");
	EXPECT_EQ(names[3].As<std::string>(), kNoColumnIdx);
}

TEST_F(NamespaceIndexes, IndexDrop) {
	rt.OpenNamespace(default_namespace);
	DefineNamespaceDataset(
		default_namespace,
		{IndexDeclaration{idIdxName_, "hash", "int", IndexOpts().PK(), 0}, IndexDeclaration{"date", "", "int64", IndexOpts(), 0},
		 IndexDeclaration{"price", "", "int64", IndexOpts(), 0}, IndexDeclaration{"serialNumber", "", "int64", IndexOpts(), 0},
		 IndexDeclaration{"fileName", "", "string", IndexOpts(), 0}});
	DefineNamespaceDataset(default_namespace, {IndexDeclaration{"ft11", "text", "string", IndexOpts(), 0},
											   IndexDeclaration{"ft12", "text", "string", IndexOpts(), 0},
											   IndexDeclaration{"ft11+ft12=ft13", "text", "composite", IndexOpts(), 0}});
	DefineNamespaceDataset(default_namespace, {IndexDeclaration{"ft21", "text", "string", IndexOpts(), 0},
											   IndexDeclaration{"ft22", "text", "string", IndexOpts(), 0},
											   IndexDeclaration{"ft23", "text", "string", IndexOpts(), 0},
											   IndexDeclaration{"ft21+ft22+ft23=ft24", "text", "composite", IndexOpts(), 0}});

	for (int i = 0; i < 1000; ++i) {
		Item item = NewItem(default_namespace);
		item[idIdxName_] = i;
		item["date"] = rand();
		item["price"] = rand();
		item["serialNumber"] = i * 100;
		item["fileName"] = "File" + std::to_string(i);
		item["ft11"] = RandString();
		item["ft12"] = RandString();
		item["ft21"] = RandString();
		item["ft22"] = RandString();
		item["ft23"] = RandString();
		rt.Insert(default_namespace, item);
	}

	rt.DropIndex(default_namespace, "price");
}

TEST_F(NamespaceIndexes, CantDropTupleIndex) {
	// '-tuple' is a system index, always expected at position 0 - dropping it must be rejected, not silently corrupt the namespace
	rt.OpenNamespace(default_namespace);
	DefineNamespaceDataset(default_namespace, {IndexDeclaration{idIdxName_, "hash", "int", IndexOpts().PK(), 0}});

	auto err = rt.reindexer->DropIndex(default_namespace, reindexer::IndexDef{"-tuple"});
	EXPECT_EQ(err.code(), errParams);
	EXPECT_EQ(err.whatStr(), "Cannot remove index '-tuple': it's a system index");

	// The namespace must remain fully usable after the rejected drop
	Item item = NewItem(default_namespace);
	item[idIdxName_] = 1;
	rt.Insert(default_namespace, item);
	QueryResults qr;
	auto selectErr = rt.SelectErr(Query(default_namespace), qr);
	ASSERT_TRUE(selectErr.ok()) << selectErr.what();
	EXPECT_EQ(qr.Count(), 1);
}

TEST_F(NamespaceIndexes, AddTooManyIndexes) {
	constexpr size_t kHalfOfStartNotCompositeIndexesCount = 80;
	constexpr size_t kMaxCompositeIndexesCount = 100;
	static constexpr std::string_view ns = "too_many_indexes";
	rt.OpenNamespace(ns);

	size_t notCompositeIndexesCount = 0;
	size_t compositeIndexesCount = 0;
	while (notCompositeIndexesCount < kMaxIndexes - 1) {
		if (notCompositeIndexesCount < 2 * kHalfOfStartNotCompositeIndexesCount || rand() % 4 != 0 ||
			compositeIndexesCount >= kMaxCompositeIndexesCount) {
			const std::string indexName = "index_" + std::to_string(notCompositeIndexesCount);
			rt.AddIndex(ns, reindexer::IndexDef{indexName, {indexName}, "tree", "int", IndexOpts{}});
			++notCompositeIndexesCount;
		} else {
			const std::string firstSubIndex = "index_" + std::to_string(rand() % kHalfOfStartNotCompositeIndexesCount);
			const std::string secondSubIndex =
				"index_" + std::to_string(rand() % kHalfOfStartNotCompositeIndexesCount + kHalfOfStartNotCompositeIndexesCount);
			const std::string indexName = std::string(firstSubIndex).append("+").append(secondSubIndex);
			rt.AddIndex(ns, reindexer::IndexDef{indexName, {firstSubIndex, secondSubIndex}, "tree", "composite", IndexOpts{}});
			++compositeIndexesCount;
		}
	}
	// Add composite index
	std::string firstSubIndex = "index_" + std::to_string(rand() % kHalfOfStartNotCompositeIndexesCount);
	std::string secondSubIndex =
		"index_" + std::to_string(rand() % kHalfOfStartNotCompositeIndexesCount + kHalfOfStartNotCompositeIndexesCount);
	std::string indexName = std::string(firstSubIndex).append("+").append(secondSubIndex);
	rt.AddIndex(ns, reindexer::IndexDef{indexName, {firstSubIndex, secondSubIndex}, "tree", "composite", IndexOpts{}});

	// Add non-composite index
	indexName = "index_" + std::to_string(notCompositeIndexesCount);
	auto err = rt.reindexer->AddIndex(ns, reindexer::IndexDef{indexName, {indexName}, "tree", "int", IndexOpts{}});
	ASSERT_FALSE(err.ok());
	ASSERT_STREQ(
		err.what(),
		"Cannot add index 'too_many_indexes.index_255'. Too many non-composite indexes. 255 non-composite indexes are allowed only");

	// Add composite index
	firstSubIndex = "index_" + std::to_string(rand() % kHalfOfStartNotCompositeIndexesCount);
	secondSubIndex = "index_" + std::to_string(rand() % kHalfOfStartNotCompositeIndexesCount + kHalfOfStartNotCompositeIndexesCount);
	indexName = std::string(firstSubIndex).append("+").append(secondSubIndex);
	rt.AddIndex(ns, reindexer::IndexDef{indexName, {firstSubIndex, secondSubIndex}, "tree", "composite", IndexOpts{}});
}

TEST_F(NamespaceIndexes, UpdateIndex) try {
	rt.OpenNamespace(default_namespace);
	DefineNamespaceDataset(default_namespace, {IndexDeclaration{idIdxName_, "hash", "int", IndexOpts().PK(), 0}});

	[[maybe_unused]] reindexer::IndexDef wrongIndexDef("");
	EXPECT_THROW(wrongIndexDef = reindexer::IndexDef(idIdxName_, reindexer::JsonPaths{"wrongPath"}, "hash", "double", IndexOpts().PK()),
				 Error);
	try {
		std::ignore = reindexer::IndexDef(idIdxName_, reindexer::JsonPaths{"wrongPath"}, "hash", "double", IndexOpts().PK());
	} catch (const Error& err) {
		EXPECT_STREQ(err.what(), "Unsupported combination of field 'id' type 'double' and index type 'hash'");
	}

	auto newIdx = reindexer::IndexDef(idIdxName_, "tree", "int64", IndexOpts().PK().Dense());
	rt.UpdateIndex(default_namespace, newIdx);

	auto nsDefs = rt.EnumNamespaces(reindexer::EnumNamespacesOpts());
	auto nsDefIt =
		std::find_if(nsDefs.begin(), nsDefs.end(), [&](const reindexer::NamespaceDef& nsDef) { return nsDef.name == default_namespace; });

	ASSERT_TRUE(nsDefIt != nsDefs.end()) << "Namespace " + default_namespace + " is not found";

	auto& indexes = nsDefIt->indexes;
	auto receivedIdx =
		std::find_if(indexes.begin(), indexes.end(), [&](const reindexer::IndexDef& idx) { return idx.Name() == idIdxName_; });
	ASSERT_TRUE(receivedIdx != indexes.end()) << "Expect index was created, but it wasn't";

	reindexer::WrSerializer newIdxSer;
	newIdx.GetJSON(newIdxSer);

	reindexer::WrSerializer receivedIdxSer;
	receivedIdx->GetJSON(receivedIdxSer);

	auto newIdxJson = newIdxSer.Slice();
	auto receivedIdxJson = receivedIdxSer.Slice();

	ASSERT_EQ(newIdxJson, receivedIdxJson);
}
CATCH_AND_ASSERT

static std::optional<reindexer::IndexDef> findIndexDef(const std::vector<reindexer::NamespaceDef>& nsDefs, std::string_view nsName,
													   std::string_view indexName) {
	for (const auto& nsDef : nsDefs) {
		if (nsDef.name != nsName) {
			continue;
		}
		for (const auto& idx : nsDef.indexes) {
			if (idx.Name() == indexName) {
				return idx;
			}
		}
	}
	return std::nullopt;
}

static void expectIndexDefsEqual(const reindexer::IndexDef& expected, const reindexer::IndexDef& actual) {
	reindexer::WrSerializer expectedSer, actualSer;
	expected.GetJSON(expectedSer);
	actual.GetJSON(actualSer);
	EXPECT_EQ(expectedSer.Slice(), actualSer.Slice());
}

TEST_F(NamespaceIndexes, UpdateSparseIndexToCompositeText) {
	rt.OpenNamespace(default_namespace);
	rt.AddIndex(default_namespace, {idIdxName_, "hash", "int", IndexOpts().PK()});
	rt.AddIndex(default_namespace, reindexer::IndexDef{"idx", {"idx"}, "hash", "int64", IndexOpts().Sparse()});
	rt.UpsertJSON(default_namespace, R"({"id":1,"idx":10})");
	rt.UpsertJSON(default_namespace, R"({"id":2,"idx":20})");

	rt.UpdateIndex(default_namespace, reindexer::IndexDef{"idx", {"idx"}, "text", "composite", IndexOpts()});

	const auto stored = findIndexDef(rt.EnumNamespaces(reindexer::EnumNamespacesOpts()), default_namespace, "idx");
	if (stored.has_value()) {
		EXPECT_EQ(stored->IndexTypeStr(), "text");
		EXPECT_EQ(stored->FieldType(), "composite");
		EXPECT_EQ(stored->JsonPaths(), reindexer::JsonPaths{"idx"});
		EXPECT_FALSE(stored->Opts().IsSparse());
	} else {
		FAIL() << "Index 'idx' is missing";
	}

	rt.UpsertJSON(default_namespace, R"({"id":3,"idx":"hello world"})");
	EXPECT_EQ(rt.Select(Query(default_namespace).Where("idx", CondEq, "hello")).Count(), 1);
	EXPECT_EQ(rt.Select(Query(default_namespace).Where("id", CondEq, 1)).Count(), 1);
}

TEST_F(NamespaceIndexes, UpdateSparseIndexToCompositeHashIsRejected) {
	rt.OpenNamespace(default_namespace);
	rt.AddIndex(default_namespace, {idIdxName_, "hash", "int", IndexOpts().PK()});
	rt.AddIndex(default_namespace, reindexer::IndexDef{"idx", {"idx"}, "hash", "int64", IndexOpts().Sparse()});

	const auto err = rt.reindexer->UpdateIndex(default_namespace, reindexer::IndexDef{"idx", {"idx"}, "hash", "composite", IndexOpts()});
	ASSERT_FALSE(err.ok());
	EXPECT_EQ(err.code(), errParams);
	EXPECT_THAT(err.what(), testing::HasSubstr("Composite indexes over non-indexed field ('idx')"));

	const auto stored = findIndexDef(rt.EnumNamespaces(reindexer::EnumNamespacesOpts()), default_namespace, "idx");
	if (stored.has_value()) {
		EXPECT_EQ(stored->IndexTypeStr(), "hash");
		EXPECT_TRUE(stored->Opts().IsSparse());
	} else {
		FAIL() << "Index 'idx' is missing";
	}
}

TEST_F(NamespaceIndexes, AddIndexNameCaseConflicts) try {
	rt.OpenNamespace(default_namespace);
	const reindexer::IndexDef original{"Id", {"id"}, "hash", "int", IndexOpts().PK()};
	rt.AddIndex(default_namespace, original);
	rt.UpsertJSON(default_namespace, R"({"id":1})");

	for (const auto* name : {"ID", "id"}) {
		SCOPED_TRACE(name);
		const reindexer::IndexDef requested{name, {"id"}, "hash", "int", IndexOpts().PK()};
		const auto addErr = rt.reindexer->AddIndex(default_namespace, requested);
		EXPECT_EQ(addErr.code(), errConflict) << addErr.what();
		EXPECT_EQ(addErr.whatStr(), fmt::format("Index '{}.{}' already exists with different settings", default_namespace, name));

		const auto nsDefs = rt.EnumNamespaces(reindexer::EnumNamespacesOpts());
		const auto stored = findIndexDef(nsDefs, default_namespace, "Id");
		if (stored.has_value()) {
			expectIndexDefsEqual(original, stored.value());
		} else {
			FAIL() << "Index 'Id' is missing";
		}
		EXPECT_FALSE(findIndexDef(nsDefs, default_namespace, name).has_value());
		EXPECT_EQ(rt.Select(Query(default_namespace).Where(name, CondEq, 1)).Count(), 1);
	}

	rt.AddIndex(default_namespace, original);
}
CATCH_AND_ASSERT

TEST_F(NamespaceIndexes, UpdateIndexCaseInsensitiveLookup) try {
	rt.OpenNamespace(default_namespace);
	rt.AddIndex(default_namespace, {"Id", {"id"}, "hash", "int", IndexOpts().PK()});
	rt.UpsertJSON(default_namespace, R"({"id":1})");

	int value = 1;
	for (const auto& updated : {reindexer::IndexDef{"ID", {"id"}, "hash", "int", IndexOpts().PK()},
								reindexer::IndexDef{"id", {"id"}, "tree", "int", IndexOpts().PK()},
								reindexer::IndexDef{"Id", {"id"}, "hash", "int", IndexOpts().PK()},
								reindexer::IndexDef{"Id", {"id"}, "tree", "int", IndexOpts().PK()}}) {
		SCOPED_TRACE(updated.Name());
		rt.UpdateIndex(default_namespace, updated);
		const auto stored = findIndexDef(rt.EnumNamespaces(reindexer::EnumNamespacesOpts()), default_namespace, updated.Name());
		if (stored.has_value()) {
			expectIndexDefsEqual(updated, stored.value());
		} else {
			FAIL() << "Index '" << updated.Name() << "' is missing";
		}
		for (std::string_view name : {"Id", "ID", "id"}) {
			SCOPED_TRACE(name);
			EXPECT_EQ(rt.Select(Query(default_namespace).Where(name, CondEq, value)).Count(), 1);
			EXPECT_EQ(rt.Update(Query(default_namespace).Where(name, CondEq, value).Set(name, value + 1)), 1);
			++value;
			EXPECT_EQ(rt.Select(Query(default_namespace).Where("id", CondEq, value)).Count(), 1);
		}
	}
}
CATCH_AND_ASSERT

// Index update is performed as 'drop + add', so the index must be restored if the 'add' phase has failed
TEST_F(NamespaceIndexes, UpdateIndexRollbackOnInvalidUuidValues) try {
	constexpr std::string_view kIdxName = "str_idx";
	rt.OpenNamespace(default_namespace);
	DefineNamespaceDataset(default_namespace, {IndexDeclaration{idIdxName_, "hash", "int", IndexOpts().PK(), 0}});
	const reindexer::IndexDef strIdxDef{std::string(kIdxName), {std::string(kIdxName)}, "hash", "string", IndexOpts()};
	rt.AddIndex(default_namespace, strIdxDef);

	constexpr int kItemsCount = 10;
	for (int i = 0; i < kItemsCount; ++i) {
		rt.UpsertJSON(default_namespace, fmt::format(R"json({{"{}":{},"{}":"not_an_uuid_{}"}})json", idIdxName_, i, kIdxName, i));
	}

	const auto idxBefore = findIndexDef(rt.EnumNamespaces(reindexer::EnumNamespacesOpts()), default_namespace, kIdxName);
	ASSERT_TRUE(idxBefore.has_value());

	const auto err = rt.reindexer->UpdateIndex(
		default_namespace, reindexer::IndexDef{std::string(kIdxName), {std::string(kIdxName)}, "hash", "uuid", IndexOpts()});
	ASSERT_FALSE(err.ok()) << "Expecting UUID conversion error";
	EXPECT_THAT(err.what(), testing::HasSubstr("UUID"));

	const auto idxAfter = findIndexDef(rt.EnumNamespaces(reindexer::EnumNamespacesOpts()), default_namespace, kIdxName);
	ASSERT_TRUE(idxAfter.has_value()) << "Index '" << kIdxName << "' has disappeared after the failed update";
	// NOLINTNEXTLINE(bugprone-unchecked-optional-access) both are checked with ASSERT_TRUE(...has_value()) above
	expectIndexDefsEqual(*idxBefore, *idxAfter);

	ASSERT_EQ(rt.Select(Query(default_namespace).Where(std::string(kIdxName), CondEq, "not_an_uuid_0")).Count(), 1);
	ASSERT_EQ(rt.Select(Query(default_namespace)).Count(), kItemsCount);
}
CATCH_AND_ASSERT

// Each new JSON-path is registered in the tags matcher as a mandatory index field name and is never removed from it,
// so sooner or later the 'add' phase of the index update overflows the tags matcher. The index must survive this error
TEST_F(NamespaceIndexes, UpdateIndexRollbackOnTagsMatcherOverflow) try {
	constexpr std::string_view kIdxName = "str_idx";
	constexpr unsigned kMaxAttempts = 5000;
	rt.OpenNamespace(default_namespace);
	DefineNamespaceDataset(default_namespace, {IndexDeclaration{idIdxName_, "hash", "int", IndexOpts().PK(), 0}});

	auto indexDefWithJsonPath = [&](unsigned no) {
		return reindexer::IndexDef{std::string(kIdxName), {fmt::format("jp_{}", no)}, "hash", "string", IndexOpts()};
	};
	rt.AddIndex(default_namespace, indexDefWithJsonPath(0));

	Error err;
	unsigned lastSuccessfulAttempt = 0;
	for (unsigned attempt = 1; attempt < kMaxAttempts; ++attempt) {
		err = rt.reindexer->UpdateIndex(default_namespace, indexDefWithJsonPath(attempt));
		if (!err.ok()) {
			break;
		}
		lastSuccessfulAttempt = attempt;
	}
	ASSERT_FALSE(err.ok()) << "Expecting tags matcher overflow after " << kMaxAttempts << " JSON-paths updates";
	EXPECT_THAT(err.what(), testing::HasSubstr("Exceeded the maximum allowed number"));

	const auto idxAfter = findIndexDef(rt.EnumNamespaces(reindexer::EnumNamespacesOpts()), default_namespace, kIdxName);
	ASSERT_TRUE(idxAfter.has_value()) << "Index '" << kIdxName << "' has disappeared after the failed update";
	// NOLINTNEXTLINE(bugprone-unchecked-optional-access) checked with ASSERT_TRUE(...has_value()) above
	expectIndexDefsEqual(indexDefWithJsonPath(lastSuccessfulAttempt), *idxAfter);
}
CATCH_AND_ASSERT

static reindexer::SnapshotRecord MakeIndexSnapshotRecord(reindexer::WALRecType type, const reindexer::IndexDef& indexDef) {
	reindexer::WrSerializer json;
	indexDef.GetJSON(json);
	reindexer::PackedWALRecord packed;
	packed.Pack(reindexer::WALRecord(type, json.Slice()));
	return reindexer::SnapshotRecord{reindexer::lsn_t(), std::move(packed)};
}

// doAddIndex/doDropIndex/doUpdateIndex are the single entry point for both the direct client API and WAL/snapshot
// replay (see SnapshotHandler::applyRealRecord), so a failed index update replayed from a snapshot chunk must leave
// the namespace exactly as untouched as a failed direct UpdateIndex call does
TEST_F(NamespaceIndexes, ApplySnapshotChunkRollsBackFailedIndexUpdate) try {
	constexpr std::string_view kIdxName = "str_idx";
	rt.OpenNamespace(default_namespace);
	DefineNamespaceDataset(default_namespace, {IndexDeclaration{idIdxName_, "hash", "int", IndexOpts().PK(), 0}});
	const reindexer::IndexDef strIdxDef{std::string(kIdxName), {std::string(kIdxName)}, "hash", "string", IndexOpts()};
	rt.AddIndex(default_namespace, strIdxDef);

	constexpr int kItemsCount = 10;
	for (int i = 0; i < kItemsCount; ++i) {
		rt.UpsertJSON(default_namespace, fmt::format(R"json({{"{}":{},"{}":"not_an_uuid_{}"}})json", idIdxName_, i, kIdxName, i));
	}

	const auto idxBefore = findIndexDef(rt.EnumNamespaces(reindexer::EnumNamespacesOpts()), default_namespace, kIdxName);
	ASSERT_TRUE(idxBefore.has_value());

	reindexer::ReplicationStateV2 stateBefore;
	ASSERT_TRUE(rt.reindexer->GetReplState(default_namespace, stateBefore).ok());

	reindexer::SnapshotChunk chunk;
	chunk.MarkWAL();
	chunk.records.push_back(MakeIndexSnapshotRecord(
		reindexer::WalIndexUpdate, reindexer::IndexDef{std::string(kIdxName), {std::string(kIdxName)}, "hash", "uuid", IndexOpts()}));

	const auto err = rt.reindexer->ApplySnapshotChunk(default_namespace, chunk);
	ASSERT_FALSE(err.ok()) << "Expecting UUID conversion error";
	EXPECT_THAT(err.what(), testing::HasSubstr("UUID"));

	const auto idxAfter = findIndexDef(rt.EnumNamespaces(reindexer::EnumNamespacesOpts()), default_namespace, kIdxName);
	ASSERT_TRUE(idxAfter.has_value()) << "Index '" << kIdxName << "' has disappeared after the failed snapshot chunk";
	// NOLINTNEXTLINE(bugprone-unchecked-optional-access) both are checked with ASSERT_TRUE(...has_value()) above
	expectIndexDefsEqual(*idxBefore, *idxAfter);

	reindexer::ReplicationStateV2 stateAfter;
	ASSERT_TRUE(rt.reindexer->GetReplState(default_namespace, stateAfter).ok());
	EXPECT_EQ(stateAfter.dataCount, stateBefore.dataCount);
	EXPECT_EQ(stateAfter.checksum, stateBefore.checksum);
	EXPECT_EQ(stateAfter.lastLsn, stateBefore.lastLsn);
	EXPECT_EQ(stateAfter.nsVersion, stateBefore.nsVersion);

	ASSERT_EQ(rt.Select(Query(default_namespace).Where(std::string(kIdxName), CondEq, "not_an_uuid_0")).Count(), 1);
	ASSERT_EQ(rt.Select(Query(default_namespace)).Count(), kItemsCount);

	// The namespace must still be fully usable: a subsequent successful replay of the same kind of record must go through
	reindexer::SnapshotChunk okChunk;
	okChunk.MarkWAL();
	okChunk.records.push_back(MakeIndexSnapshotRecord(
		reindexer::WalIndexUpdate, reindexer::IndexDef{std::string(kIdxName), {std::string(kIdxName)}, "tree", "string", IndexOpts()}));
	ASSERT_TRUE(rt.reindexer->ApplySnapshotChunk(default_namespace, okChunk).ok());
	const auto idxAfterOk = findIndexDef(rt.EnumNamespaces(reindexer::EnumNamespacesOpts()), default_namespace, kIdxName);
	ASSERT_TRUE(idxAfterOk.has_value());
	// NOLINTNEXTLINE(bugprone-unchecked-optional-access) checked with ASSERT_TRUE(...has_value()) above
	EXPECT_EQ(idxAfterOk->IndexTypeStr(), "tree");
}
CATCH_AND_ASSERT

TEST_F(NamespaceIndexes, TestUpdateIndexToSparse) {
	rt.OpenNamespace(default_namespace);
	const std::string compIndexName = idIdxName_ + "+" + stringField_;

	DefineNamespaceDataset(default_namespace, {IndexDeclaration{idIdxName_, "hash", "int", IndexOpts().PK(), 0},
											   IndexDeclaration{intField_, "hash", "int", IndexOpts(), 0},
											   IndexDeclaration{stringField_, "hash", "string", IndexOpts(), 0},
											   IndexDeclaration{compIndexName, "hash", "composite", IndexOpts(), 0}});
	Item item(NewItem(default_namespace));
	const int i = rand() % 20;
	item[idIdxName_] = i * 2;
	item[intField_] = i;
	item[stringField_] = "str_" + std::to_string(i * 5);
	Upsert(default_namespace, item);

	auto qr = rt.Select(Query(default_namespace).Where(intField_, CondEq, i));
	ASSERT_EQ(qr.Count(), 1);

	qr = rt.Select(
		Query(default_namespace)
			.WhereComposite(compIndexName, CondEq, {reindexer::VariantArray{Variant{i * 2}, Variant{"str_" + std::to_string(i * 5)}}}));
	ASSERT_EQ(qr.Count(), 1);

	auto newIdx = reindexer::IndexDef(intField_, "hash", "int", IndexOpts().Sparse());
	rt.UpdateIndex(default_namespace, newIdx);

	qr = rt.Select(Query(default_namespace).Where(intField_, CondEq, i));
	ASSERT_EQ(qr.Count(), 1);

	qr = rt.Select(
		Query(default_namespace)
			.WhereComposite(compIndexName, CondEq, {reindexer::VariantArray{Variant{i * 2}, Variant{"str_" + std::to_string(i * 5)}}}));
	ASSERT_EQ(qr.Count(), 1);

	newIdx = reindexer::IndexDef(compIndexName, {idIdxName_, stringField_}, "hash", "composite", IndexOpts().Sparse());
	auto err = rt.reindexer->UpdateIndex(default_namespace, newIdx);
	ASSERT_EQ(err.code(), errParams) << err.what();
	ASSERT_STREQ(err.what(), "Composite index cannot be sparse. Use non-sparse composite instead");
	// Sparse composite do not have any purpose, so just make sure this index was not affected by updateIndex

	qr = rt.Select(Query(default_namespace).Where(intField_, CondEq, i));
	ASSERT_EQ(qr.Count(), 1);

	qr = rt.Select(
		Query(default_namespace)
			.WhereComposite(compIndexName, CondEq, {reindexer::VariantArray{Variant{i * 2}, Variant{"str_" + std::to_string(i * 5)}}}));
	ASSERT_EQ(qr.Count(), 1);

	newIdx = reindexer::IndexDef(intField_, "hash", "int", IndexOpts());
	rt.UpdateIndex(default_namespace, newIdx);

	qr = rt.Select(Query(default_namespace).Where(intField_, CondEq, i));
	ASSERT_EQ(qr.Count(), 1);

	qr = rt.Select(
		Query(default_namespace)
			.WhereComposite(compIndexName, CondEq, {reindexer::VariantArray{Variant{i * 2}, Variant{"str_" + std::to_string(i * 5)}}}));
	ASSERT_EQ(qr.Count(), 1);

	newIdx = reindexer::IndexDef(compIndexName, {idIdxName_, stringField_}, "hash", "composite", IndexOpts());
	rt.UpdateIndex(default_namespace, newIdx);

	qr = rt.Select(Query(default_namespace).Where(intField_, CondEq, i));
	ASSERT_EQ(qr.Count(), 1);

	qr = rt.Select(
		Query(default_namespace)
			.WhereComposite(compIndexName, CondEq, {reindexer::VariantArray{Variant{i * 2}, Variant{"str_" + std::to_string(i * 5)}}}));
	ASSERT_EQ(qr.Count(), 1);
}

}  // namespace reindexer_tests
