// Tests of the model container parser, the streaming unpacker and the metadata.json checks of Reindexer. The fixtures are the ones
// scripts/reindexer_embedding.py generates; nothing here builds a container.

#include "core/embedding/model_container.h"
#include <gtest/gtest.h>
#include <algorithm>
#include <cerrno>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <functional>
#include <limits>
#include <string>
#include <tuple>
#include <vector>
#include "core/embedding/model_metadata.h"
#include "gtests/tests/unit/embedder_fixtures.h"
#include "tools/errors.h"
#include "tools/fsops.h"
#include "vendor/hash/md5.h"

#include <system_error>
#ifndef _WIN32
#include <sys/stat.h>
#endif

namespace {

using reindexer::Error;
using reindexer::embedding::ContainerEntry;
using reindexer::embedding::ContainerParser;
using reindexer::embedding::ContainerStream;
using reindexer::embedding::ModelMetadata;

std::string fixturePath(std::string_view dir, std::string_view name) {
	return std::string(REINDEXER_TESTS_DATA_PATH) + "/embedders/" + std::string(dir) + "/" + std::string(name);
}

std::string readFixture(std::string_view dir, std::string_view name) {
	std::string content;
	const auto path = fixturePath(dir, name);
	if (reindexer::fs::ReadFile(path, content) < 0) {
		ADD_FAILURE() << "cannot read " << path;
	}
	return content;
}

struct [[nodiscard]] ParseResult {
	Error err;
	// True when Append refused the bytes, false when the body was accepted and Finish decided.
	bool refusedInAppend = false;
	uint64_t received = 0;
	std::vector<ContainerEntry> entries;
	uint64_t headerSize = 0;
	std::string checksum;
};

// Feeds the bytes in pieces of `chunk`, the way a network handler would, and reports the first refusal.
ParseResult parse(std::string_view bytes, uint64_t contentLength, size_t chunk) {
	ContainerParser parser(contentLength);
	ParseResult result;
	try {
		for (size_t pos = 0; pos < bytes.size(); pos += chunk) {
			const auto piece = bytes.substr(pos, chunk);
			parser.Append({piece.data(), piece.size()});
		}
	} catch (const Error& e) {
		result.err = e;
		result.refusedInAppend = true;
		result.received = parser.Received();
		return result;
	}
	try {
		parser.Finish();
	} catch (const Error& e) {
		result.err = e;
	}
	result.received = parser.Received();
	result.entries = parser.Entries();
	result.headerSize = parser.HeaderSize();
	if (parser.HeaderParsed()) {
		result.checksum = parser.ChecksumHex();
	}
	return result;
}

constexpr size_t kChunkSizes[] = {1, 7, 64, 144, 1000, 1 << 20};

std::string md5Hex(std::string_view data) {
	MD5 md5;
	md5.add(data.data(), data.size());
	return md5.getHash();
}

std::vector<std::string> names(const std::vector<ContainerEntry>& entries) {
	std::vector<std::string> out;
	out.reserve(entries.size());
	for (const auto& e : entries) {
		out.emplace_back(e.name);
	}
	return out;
}

// The valid fixtures pass every stage, external_data_mismatch included: the parser does not check the list of external data.
TEST(ModelContainer, ValidFixturesPassEveryStage) {
	const std::vector<std::pair<std::string, std::vector<std::string>>> fixtures = {
		{"minimal.container", {"metadata.json"}},
		{"typical.container", {"model.onnx", "tokenizer.json", "metadata.json"}},
		{"external_data.container", {"model.onnx", "model.onnx_data", "tokenizer.json", "metadata.json"}},
		{"external_data_mismatch.container", {"model.onnx", "model.onnx_data", "tokenizer.json", "metadata.json"}},
	};
	for (const auto& [file, expectedNames] : fixtures) {
		const std::string bytes = readFixture("containers", file);
		ASSERT_FALSE(bytes.empty()) << file;
		for (const size_t chunk : kChunkSizes) {
			SCOPED_TRACE(file + ", chunk " + std::to_string(chunk));
			const auto result = parse(bytes, bytes.size(), chunk);
			ASSERT_TRUE(result.err.ok()) << result.err.what();
			EXPECT_EQ(result.received, bytes.size());
			EXPECT_EQ(names(result.entries), expectedNames);
			EXPECT_EQ(result.headerSize, 64 + 144 * expectedNames.size());
			// The checksum covers everything from byte 64 on: the table of contents and the payload.
			EXPECT_EQ(result.checksum, md5Hex(std::string_view(bytes).substr(64)));
		}
	}
}

TEST(ModelContainer, BrokenFixturesAreRefusedAtTheirStage) {
	struct [[nodiscard]] Case {
		std::string file;
		std::string reason;
		// The stage that refuses: 'A' and 'B' before the payload, 'C' during it.
		char stage;
	};
	const std::vector<Case> cases = {
		{"bad_magic.container", "wrong magic", 'A'},
		{"bad_version.container", "unknown container format version 2", 'A'},
		{"bad_flags.container", "flags must be 0", 'A'},
		{"bad_name_slash.container", "contains a path separator", 'B'},
		{"bad_name_case.container", "differ only in case", 'B'},
		{"bad_offsets.container", "starts at payload offset", 'B'},
		{"empty_entry.container", "entry 'vocab.txt' is empty", 'B'},
		{"no_metadata.container", "has no 'metadata.json'", 'B'},
		// Stage C is where this reader checks the padding rule: the bytes are in the payload, which stage B does not see.
		{"bad_padding.container", "alignment byte at payload offset", 'C'},
		// Content-Length is the real size of the file, which no longer matches the header.
		{"truncated.container", "Content-Length is", 'A'},
	};
	for (const auto& c : cases) {
		const std::string bytes = readFixture("containers", c.file);
		ASSERT_FALSE(bytes.empty()) << c.file;
		for (const size_t chunk : kChunkSizes) {
			SCOPED_TRACE(c.file + ", chunk " + std::to_string(chunk));
			const auto result = parse(bytes, bytes.size(), chunk);
			ASSERT_FALSE(result.err.ok());
			EXPECT_EQ(result.err.code(), errParams);
			EXPECT_NE(result.err.whatStr().find(c.reason), std::string::npos) << result.err.what();
			switch (c.stage) {
				case 'A':
					EXPECT_TRUE(result.refusedInAppend);
					EXPECT_LE(result.received, 64u);
					break;
				case 'B':
					EXPECT_TRUE(result.refusedInAppend);
					EXPECT_LT(result.received, bytes.size());
					break;
				case 'C':
					EXPECT_TRUE(result.refusedInAppend);
					break;
				default:
					FAIL() << "unknown stage";
			}
		}
	}
}

// The connection dropped: the header promises more than arrived.
TEST(ModelContainer, BodyEndingEarlyIsRefusedAtTheEnd) {
	const std::string bytes = readFixture("containers", "truncated.container");
	ASSERT_GE(bytes.size(), 64u);
	uint32_t headerSize = 0;
	uint64_t payloadSize = 0;
	std::memcpy(&headerSize, bytes.data() + 12, sizeof(headerSize));
	std::memcpy(&payloadSize, bytes.data() + 24, sizeof(payloadSize));
	const auto result = parse(bytes, uint64_t(headerSize) + payloadSize, 100);
	ASSERT_FALSE(result.err.ok());
	EXPECT_FALSE(result.refusedInAppend);
	EXPECT_NE(result.err.whatStr().find("the body ended after"), std::string::npos) << result.err.what();

	const auto tiny = parse(std::string_view(bytes).substr(0, 10), 10, 4);
	ASSERT_FALSE(tiny.err.ok());
	EXPECT_NE(tiny.err.whatStr().find("before the end of the header"), std::string::npos) << tiny.err.what();
}

TEST(ModelContainer, BytesBeyondContentLengthAreRefused) {
	const std::string bytes = readFixture("containers", "typical.container");
	ContainerParser parser(bytes.size());
	parser.Append({bytes.data(), bytes.size()});
	try {
		parser.Append({"x", 1});
		FAIL() << "an extra byte was accepted";
	} catch (const Error& e) {
		EXPECT_NE(e.whatStr().find("longer than the declared"), std::string::npos) << e.what();
	}
}

// The sums are checked before they are computed, so a header crafted to wrap around 64 bits is refused.
TEST(ModelContainer, HeaderArithmeticDoesNotWrap) {
	std::string bytes = readFixture("containers", "minimal.container");
	const uint64_t huge = std::numeric_limits<uint64_t>::max() - 100;
	std::memcpy(bytes.data() + 24, &huge, sizeof(huge));
	const auto result = parse(bytes, bytes.size(), 64);
	ASSERT_FALSE(result.err.ok());
	EXPECT_NE(result.err.whatStr().find("does not fit into 64 bits"), std::string::npos) << result.err.what();

	for (const uint32_t tocCount : {0u, 65u}) {
		std::string patched = readFixture("containers", "minimal.container");
		std::memcpy(patched.data() + 16, &tocCount, sizeof(tocCount));
		const auto res = parse(patched, patched.size(), 64);
		ASSERT_FALSE(res.err.ok());
		EXPECT_NE(res.err.whatStr().find("toc_count " + std::to_string(tocCount) + " is out of the range"), std::string::npos)
			<< res.err.what();
	}
}

class [[nodiscard]] ModelUnpack : public ::testing::Test {
protected:
	void SetUp() override {
		root_ = reindexer::fs::JoinPath(reindexer::fs::GetTempDir(), "rx_model_unpack_test");
		std::ignore = reindexer::fs::RmDirAll(root_);
		ASSERT_EQ(reindexer::fs::MkDirAll(root_), 0);
		bytes_ = readFixture("containers", "typical.container");
		const auto result = parse(bytes_, bytes_.size(), 1 << 20);
		ASSERT_TRUE(result.err.ok()) << result.err.what();
		entries_ = result.entries;
		headerSize_ = result.headerSize;
		target_ = reindexer::fs::JoinPath(root_, "unpacked");
		ASSERT_NO_THROW(reindexer::embedding::CreateDirectory(target_));
	}
	void TearDown() override { std::ignore = reindexer::fs::RmDirAll(root_); }

	// The body in pieces of `chunk`, through the parser and then the unpacker, the way an upload session feeds them. `upTo` ends the body
	// early.
	Error unpack(size_t chunk = 1000, size_t upTo = std::string::npos) {
		try {
			ContainerStream stream(target_, bytes_.size());
			const std::string_view body = std::string_view(bytes_).substr(0, upTo);
			for (size_t pos = 0; pos < body.size(); pos += chunk) {
				const auto piece = body.substr(pos, chunk);
				stream.Append({piece.data(), piece.size()});
			}
			if (upTo == std::string::npos) {
				total_ = stream.Finish();
			}
			return {};
		} catch (const Error& e) {
			return e;
		}
	}

	std::string root_;
	std::string bytes_;
	std::string target_;
	std::vector<ContainerEntry> entries_;
	uint64_t headerSize_ = 0;
	uint64_t total_ = 0;
};

TEST_F(ModelUnpack, WritesEveryEntryAsARegularFile) {
	for (const size_t chunk : kChunkSizes) {
		SCOPED_TRACE("chunk " + std::to_string(chunk));
		std::ignore = reindexer::fs::RmDirAll(target_);
		ASSERT_NO_THROW(reindexer::embedding::CreateDirectory(target_));
		const auto err = unpack(chunk);
		ASSERT_TRUE(err.ok()) << err.what();
		uint64_t expected = 0;
		for (const auto& entry : entries_) {
			expected += entry.size;
			std::string content;
			const auto path = reindexer::fs::JoinPath(target_, entry.name);
			ASSERT_EQ(reindexer::fs::ReadFile(path, content), int(entry.size)) << path;
			EXPECT_EQ(content, bytes_.substr(size_t(headerSize_ + entry.offset), size_t(entry.size))) << entry.name;
			EXPECT_TRUE(std::filesystem::is_regular_file(std::filesystem::symlink_status(path))) << entry.name;
		}
		EXPECT_EQ(total_, expected);
	}
}

// Whether the filesystem of `dir` allocates in advance. fs::Preallocate returns EOPNOTSUPP where it cannot; another error fails the test.
bool filesystemAllocates(const std::string& dir) {
	const auto path = reindexer::fs::JoinPath(dir, "allocation_probe");
	const int fd = reindexer::fs::CreateExclusive(path);
	EXPECT_GE(fd, 0) << path;
	if (fd < 0) {
		return false;
	}
	const bool allocated = reindexer::fs::Preallocate(fd, 4096) == 0;
	const int errnum = errno;
	std::ignore = reindexer::fs::CloseFile(fd);
	std::error_code ec;
	std::ignore = std::filesystem::remove(path, ec);
	EXPECT_TRUE(allocated || errnum == EOPNOTSUPP) << std::strerror(errnum);
	return allocated;
}

// Stage D ends on the disk: the checksum is computed from the unpacked files.
TEST_F(ModelUnpack, ChecksumIsCheckedOnTheUnpackedFiles) {
	bytes_ = readFixture("containers", "bad_checksum.container");
	const Error err = unpack();
	EXPECT_EQ(err.code(), errParams) << err.what();
	EXPECT_NE(err.whatStr().find("checksum mismatch"), std::string::npos) << err.what();
}

// A file that changes on the disk after its last byte was written is refused as well.
TEST_F(ModelUnpack, ChecksumCoversTheWrittenFiles) {
	ContainerStream stream(target_, bytes_.size());
	ASSERT_NO_THROW(stream.Append({bytes_.data(), bytes_.size()}));
	{
		std::fstream file(reindexer::fs::JoinPath(target_, entries_.front().name), std::ios::in | std::ios::out | std::ios::binary);
		ASSERT_TRUE(file.is_open());
		const char byte = char(file.get());
		file.seekp(0);
		file.put(char(byte ^ 1));
	}
	try {
		std::ignore = stream.Finish();
		ADD_FAILURE() << "the changed file is accepted";
	} catch (const Error& e) {
		EXPECT_EQ(e.code(), errParams) << e.what();
		EXPECT_NE(e.whatStr().find("checksum mismatch"), std::string::npos) << e.what();
	}
}

// fs::Preallocate takes only an empty file: for another one it returns -1, sets errno to EINVAL and leaves the file as it was.
TEST_F(ModelUnpack, PreallocateRefusesANonEmptyFile) {
	const auto path = reindexer::fs::JoinPath(root_, "not_empty");
	const int fd = reindexer::fs::CreateExclusive(path);
	ASSERT_GE(fd, 0) << path;
	ASSERT_EQ(reindexer::fs::WriteAll(fd, "x"), 0);
	errno = 0;
	EXPECT_EQ(reindexer::fs::Preallocate(fd, 4096), -1);
	EXPECT_EQ(errno, EINVAL);
	EXPECT_EQ(reindexer::fs::CloseFile(fd), 0);
	std::error_code ec;
	EXPECT_EQ(std::filesystem::file_size(path, ec), 1u);
}

// Right after the table of contents every file has its declared size and its disk space, before any byte of the payload.
TEST_F(ModelUnpack, FilesGetTheirSpaceBeforeThePayload) {
	if (!filesystemAllocates(root_)) {
		GTEST_SKIP() << "the filesystem of " << root_ << " cannot allocate in advance";
	}
	ASSERT_TRUE(unpack(1000, size_t(headerSize_)).ok());
	for (const auto& entry : entries_) {
		SCOPED_TRACE(entry.name);
		const auto path = reindexer::fs::JoinPath(target_, entry.name);
		std::error_code ec;
		const auto size = std::filesystem::file_size(path, ec);
		ASSERT_FALSE(ec) << ec.message();
		EXPECT_EQ(uint64_t(size), entry.size);
#ifndef _WIN32
		struct stat st;
		ASSERT_EQ(::stat(path.c_str(), &st), 0);
		// Not a sparse file: the blocks are there.
		EXPECT_GE(uint64_t(st.st_blocks) * 512, entry.size);
#endif
	}
}

// A piece that crosses the end of the table of contents creates the files before stage C checks its payload. So a full filesystem and a
// bad alignment byte give the same refusal for every split of the body.
TEST_F(ModelUnpack, RefusalDoesNotDependOnThePieces) {
	bytes_ = readFixture("containers", "bad_padding.container");
	ASSERT_GE(bytes_.size(), 64u);
	uint32_t header = 0;
	std::memcpy(&header, bytes_.data() + 12, sizeof(header));
	ASSERT_LT(header, bytes_.size());

	// Feeds a first piece of `first` bytes, then pieces of `chunk` bytes.
	const auto refusal = [this](size_t first, size_t chunk, bool fullFilesystem) {
		std::ignore = reindexer::fs::RmDirAll(target_);
		EXPECT_NO_THROW(reindexer::embedding::CreateDirectory(target_));
		std::function<void()> beforeFiles;
		if (fullFilesystem) {
			beforeFiles = [] { throw Error(errSystem, "simulated full filesystem"); };
		}
		try {
			ContainerStream stream(target_, bytes_.size(), std::move(beforeFiles));
			const std::string_view body = bytes_;
			for (size_t pos = 0, size = first; pos < body.size(); pos += size, size = chunk) {
				const auto piece = body.substr(pos, size);
				stream.Append({piece.data(), piece.size()});
			}
			std::ignore = stream.Finish();
			return Error();
		} catch (const Error& e) {
			return e;
		}
	};

	// Pieces of a fixed size, the whole body in one piece, and two pieces split around the end of the table of contents.
	std::vector<std::pair<size_t, size_t>> splits;
	for (const size_t chunk : kChunkSizes) {
		splits.emplace_back(chunk, chunk);
	}
	splits.emplace_back(bytes_.size(), bytes_.size());
	for (const size_t first : {size_t(header) - 1, size_t(header), size_t(header) + 1}) {
		splits.emplace_back(first, bytes_.size());
	}
	for (const auto& [first, chunk] : splits) {
		SCOPED_TRACE("first piece " + std::to_string(first) + ", then pieces of " + std::to_string(chunk));
		const Error full = refusal(first, chunk, true);
		EXPECT_EQ(full.code(), errSystem) << full.what();
		const Error padding = refusal(first, chunk, false);
		EXPECT_EQ(padding.code(), errParams) << padding.what();
		EXPECT_NE(padding.whatStr().find("alignment byte at payload offset"), std::string::npos) << padding.what();
	}
}

TEST_F(ModelUnpack, RefusesAnEntryOutsideTheTableOfContents) {
	// A file planted in the directory; fs::ReadDir would not even list the name with a leading dot.
	for (const std::string extra : {"weights.bin", ".hidden"}) {
		SCOPED_TRACE(extra);
		std::ignore = reindexer::fs::RmDirAll(target_);
		ASSERT_NO_THROW(reindexer::embedding::CreateDirectory(target_));
		ASSERT_GE(reindexer::fs::WriteFile(reindexer::fs::JoinPath(target_, extra), "planted"), 0);
		const auto err = unpack();
		ASSERT_FALSE(err.ok());
		EXPECT_EQ(err.code(), errParams);
		EXPECT_NE(err.whatStr().find("not in the table of contents"), std::string::npos) << err.what();
	}
}

TEST_F(ModelUnpack, RefusesASymlinkPlantedUnderAnEntryName) {
	const auto outside = reindexer::fs::JoinPath(root_, "outside.txt");
	ASSERT_GE(reindexer::fs::WriteFile(outside, "secret"), 0);
	std::error_code ec;
	std::filesystem::create_symlink(outside, reindexer::fs::JoinPath(target_, "model.onnx"), ec);
#ifdef _WIN32
	if (ec) {
		// Creating a symlink on Windows may require extra privileges.
		GTEST_SKIP() << "a symlink cannot be created: " << ec.message();
	}
#endif
	ASSERT_FALSE(ec) << ec.message();
	const auto err = unpack();
	ASSERT_FALSE(err.ok());
	EXPECT_EQ(err.code(), errParams);
	EXPECT_NE(err.whatStr().find("already exists"), std::string::npos) << err.what();
	std::string content;
	ASSERT_GE(reindexer::fs::ReadFile(outside, content), 0);
	EXPECT_EQ(content, "secret") << "the file behind the symlink was written";
}

TEST_F(ModelUnpack, RefusesAHardLinkPlantedUnderAnEntryName) {
	const auto outside = reindexer::fs::JoinPath(root_, "outside.txt");
	ASSERT_GE(reindexer::fs::WriteFile(outside, "secret"), 0);
	std::error_code ec;
	std::filesystem::create_hard_link(outside, reindexer::fs::JoinPath(target_, "tokenizer.json"), ec);
	ASSERT_FALSE(ec) << ec.message();
	const auto err = unpack();
	ASSERT_FALSE(err.ok());
	EXPECT_EQ(err.code(), errParams);
	EXPECT_NE(err.whatStr().find("already exists"), std::string::npos) << err.what();
	std::string content;
	ASSERT_GE(reindexer::fs::ReadFile(outside, content), 0);
	EXPECT_EQ(content, "secret") << "the file behind the hard link was written";
}

// A hard link renamed over a file after CreateFiles() gets no byte of the payload: the unpacker writes through its own descriptors.
TEST_F(ModelUnpack, RefusesALinkRenamedOverACreatedFile) {
	const auto outside = reindexer::fs::JoinPath(root_, "outside.txt");
	ASSERT_GE(reindexer::fs::WriteFile(outside, "secret"), 0);
	const auto link = reindexer::fs::JoinPath(root_, "link.txt");
	std::error_code ec;
	std::filesystem::create_hard_link(outside, link, ec);
	ASSERT_FALSE(ec) << ec.message();

	ContainerStream stream(target_, bytes_.size());
	ASSERT_NO_THROW(stream.Append({bytes_.data(), size_t(headerSize_)}));
	ASSERT_TRUE(stream.Parser().HeaderParsed());
	std::filesystem::rename(link, reindexer::fs::JoinPath(target_, entries_.front().name), ec);
#ifdef _WIN32
	if (ec) {
		// Windows does not replace a file that is open.
		GTEST_SKIP() << "an open file cannot be replaced: " << ec.message();
	}
#endif
	ASSERT_FALSE(ec) << ec.message();
	const std::string_view payload = std::string_view(bytes_).substr(size_t(headerSize_));
	ASSERT_NO_THROW(stream.Append({payload.data(), payload.size()}));
	try {
		std::ignore = stream.Finish();
		ADD_FAILURE() << "the replaced file was accepted";
	} catch (const Error& e) {
		EXPECT_EQ(e.code(), errParams);
		EXPECT_NE(e.whatStr().find("hard links"), std::string::npos) << e.what();
	}
	std::string content;
	ASSERT_GE(reindexer::fs::ReadFile(outside, content), 0);
	EXPECT_EQ(content, "secret") << "the file behind the hard link was written";
}

std::vector<ContainerEntry> typicalToc() {
	return {{.name = "model.onnx", .offset = 0, .size = 512},
			{.name = "tokenizer.json", .offset = 512, .size = 256},
			{.name = "metadata.json", .offset = 768, .size = 256}};
}

Error parseMetadata(std::string_view json, const std::vector<ContainerEntry>& toc = typicalToc()) {
	try {
		std::ignore = ModelMetadata::Parse(json, toc);
		return {};
	} catch (const Error& e) {
		return e;
	}
}

std::string replaced(std::string text, std::string_view from, std::string_view to) {
	const auto pos = text.find(from);
	EXPECT_NE(pos, std::string::npos) << from;
	if (pos != std::string::npos) {
		text.replace(pos, from.size(), to);
	}
	return text;
}

TEST(ModelMetadata, ReadsTheFieldsOfAValidFile) {
	const std::string json = readFixture("models", "good/metadata.json");
	ModelMetadata md;
	ASSERT_NO_THROW(md = ModelMetadata::Parse(json, typicalToc()));
	EXPECT_EQ(md.dimension, 4u);
	EXPECT_EQ(md.maxLength, 512u);
	EXPECT_EQ(md.pooling, ModelMetadata::Pooling::Mean);
	EXPECT_TRUE(md.normalize);
	EXPECT_EQ(md.queryPrefix, "query: ");
	EXPECT_EQ(md.passagePrefix, "passage: ");
	EXPECT_EQ(md.modelName, "stub/good");
	EXPECT_EQ(md.modelSource, "");

	ModelMetadata withSource;
	ASSERT_NO_THROW(
		withSource = ModelMetadata::Parse(
			replaced(json, R"("name": "stub/good",)", R"("name": "stub/good", "source": "https://example.com/stub",)"), typicalToc()));
	EXPECT_EQ(withSource.modelName, "stub/good");
	EXPECT_EQ(withSource.modelSource, "https://example.com/stub");

	// Empty prefixes are a statement of the packer, not an omission.
	ModelMetadata noPrefixes;
	ASSERT_NO_THROW(noPrefixes = ModelMetadata::Parse(readFixture("models", "no_prefixes/metadata.json"), typicalToc()));
	EXPECT_EQ(noPrefixes.queryPrefix, "");
	EXPECT_EQ(noPrefixes.passagePrefix, "");
	EXPECT_EQ(noPrefixes.pooling, ModelMetadata::Pooling::Cls);
}

// Reindexer refuses the metadata.json that the module refuses, before the load.
TEST(ModelMetadata, RefusesTheMetadataTheModuleRefuses) {
	for (const auto& fixture : reindexer_tests::kRefusedMetadataFixtures) {
		SCOPED_TRACE(fixture.name);
		const auto err = parseMetadata(readFixture("models", std::string(fixture.name) + "/metadata.json"));
		ASSERT_FALSE(err.ok());
		EXPECT_EQ(err.code(), errParams);
		EXPECT_NE(err.whatStr().find(fixture.field), std::string::npos) << err.what();
	}
}

TEST(ModelMetadata, RulesOfTheWholeDocument) {
	const std::string good = readFixture("models", "good/metadata.json");
	struct [[nodiscard]] Case {
		std::string name;
		std::string json;
		std::string reason;
	};
	const std::vector<Case> cases = {
		{"byte order mark", "\xEF\xBB\xBF" + good, "without a byte order mark"},
		{"invalid UTF-8", replaced(good, "stub/good", "stub/\xFF"), "not valid UTF-8"},
		{"lone high surrogate escape", replaced(good, "stub/good", "\\ud800"), "surrogate without its pair"},
		{"lone low surrogate escape", replaced(good, "stub/good", "stub\\udE00good"), "surrogate without its pair"},
		{"high surrogate before another escape", replaced(good, "stub/good", "\\ud83d\\u0041"), "surrogate without its pair"},
		{"high surrogate at the end of a string", replaced(good, "stub/good", "stub\\ud83d"), "surrogate without its pair"},
		{"high surrogate in a key", replaced(good, "\"metadata_version\": 1,", "\"metadata_version\": 1, \"x\\ud83d\": 1,"),
		 "surrogate without its pair"},
		{"U+0000 in a string", replaced(good, "stub/good", "stub\\u0000good"), "contains U+0000"},
		{"duplicate key", replaced(good, "\"metadata_version\": 1,", "\"metadata_version\": 1, \"metadata_version\": 1,"),
		 "duplicate key 'metadata_version'"},
		{"version 0", replaced(good, "\"metadata_version\": 1", "\"metadata_version\": 0"), "metadata_version"},
		{"version 2", replaced(good, "\"metadata_version\": 1", "\"metadata_version\": 2"), "metadata_version"},
		{"fractional version", replaced(good, "\"metadata_version\": 1", "\"metadata_version\": 1.0"), "metadata_version"},
		{"negative version", replaced(good, "\"metadata_version\": 1", "\"metadata_version\": -1"), "metadata_version"},
		{"string version", replaced(good, "\"metadata_version\": 1", "\"metadata_version\": \"1\""), "metadata_version"},
		{"dimension 0", replaced(good, "\"dimension\": 4", "\"dimension\": 0"), "graph.dimension"},
		{"dimension too large", replaced(good, "\"dimension\": 4", "\"dimension\": 65536"), "graph.dimension"},
		{"fractional dimension", replaced(good, "\"dimension\": 4", "\"dimension\": 4.0"), "graph.dimension"},
		{"max_length 0", replaced(good, "\"max_length\": 512", "\"max_length\": 0"), "tokenizer.max_length"},
		{"max_length too large", replaced(good, "\"max_length\": 512", "\"max_length\": 65536"), "tokenizer.max_length"},
		// Each value would wrap around into the bounds if it were narrowed to 32 bits before the check.
		{"negative dimension", replaced(good, "\"dimension\": 4", "\"dimension\": -4294967288"), "graph.dimension"},
		{"dimension beyond 32 bits", replaced(good, "\"dimension\": 4", "\"dimension\": 4294967297"), "graph.dimension"},
		{"negative max_length", replaced(good, "\"max_length\": 512", "\"max_length\": -4294967295"), "tokenizer.max_length"},
		{"max_length beyond 32 bits", replaced(good, "\"max_length\": 512", "\"max_length\": 4294967808"), "tokenizer.max_length"},
		{"normalize as a string", replaced(good, "\"normalize\": true", "\"normalize\": \"true\""), "inference.normalize"},
		{"prefix too long", replaced(good, "\"query: \"", "\"" + std::string(1025, 'q') + "\""), "prefixes.query"},
		{"missing prefix", replaced(good, "\"passage\": \"passage: \"", "\"other\": \"\""), "prefixes.passage"},
		{"missing prefixes", replaced(good, "\"prefixes\"", "\"x_prefixes\""), "prefixes"},
		{"missing model", replaced(good, "\"model\"", "\"x_model\""), "model"},
		{"graph file not in the TOC", replaced(good, "\"file\": \"model.onnx\"", "\"file\": \"Model.onnx\""), "graph.file"},
		{"tokenizer file not in the TOC", replaced(good, "\"file\": \"tokenizer.json\"", "\"file\": \"vocab.txt\""), "tokenizer.file"},
		{"not an object", "[1, 2, 3]", "must hold a JSON object"},
		{"not JSON", "{\"metadata_version\": ", "not valid JSON"},
		{"too large", good.substr(0, good.size() - 2) + ", \"x_pad\": \"" + std::string(65 * 1024, 'p') + "\"}", "the limit is 65536"},
	};
	for (const auto& c : cases) {
		SCOPED_TRACE(c.name);
		const auto err = parseMetadata(c.json);
		ASSERT_FALSE(err.ok());
		EXPECT_EQ(err.code(), errParams);
		EXPECT_NE(err.whatStr().find(c.reason), std::string::npos) << err.what();
	}

	// Unknown keys are the compatible way to extend version 1, so they are ignored, x_stub included.
	EXPECT_TRUE(parseMetadata(replaced(good, "\"metadata_version\": 1,", "\"metadata_version\": 1, \"future_field\": {\"a\": [1]},")).ok());
}

TEST(ModelMetadata, ExternalDataIsCheckedAgainstTheTableOfContents) {
	const std::string bytes = readFixture("containers", "external_data.container");
	const auto parsed = parse(bytes, bytes.size(), 1 << 20);
	ASSERT_TRUE(parsed.err.ok()) << parsed.err.what();
	const auto& meta =
		*std::find_if(parsed.entries.begin(), parsed.entries.end(), [](const ContainerEntry& e) { return e.name == "metadata.json"; });
	const std::string json = bytes.substr(size_t(parsed.headerSize + meta.offset), size_t(meta.size));
	const auto valid = parseMetadata(json, parsed.entries);
	EXPECT_TRUE(valid.ok()) << valid.what();

	const std::string mismatchBytes = readFixture("containers", "external_data_mismatch.container");
	const auto mismatch = parse(mismatchBytes, mismatchBytes.size(), 1 << 20);
	ASSERT_TRUE(mismatch.err.ok()) << mismatch.err.what();
	const auto& mismatchMeta =
		*std::find_if(mismatch.entries.begin(), mismatch.entries.end(), [](const ContainerEntry& e) { return e.name == "metadata.json"; });
	const auto err =
		parseMetadata(mismatchBytes.substr(size_t(mismatch.headerSize + mismatchMeta.offset), size_t(mismatchMeta.size)), mismatch.entries);
	ASSERT_FALSE(err.ok());
	EXPECT_NE(err.whatStr().find("graph.external_data"), std::string::npos) << err.what();
	EXPECT_NE(err.whatStr().find("weights.bin"), std::string::npos) << err.what();
}

}  // namespace
