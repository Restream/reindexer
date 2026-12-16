// Tests of ModelRegistry against embedding_stub_registry, a copy of the test stub attached with RX_CUSTOM_EMBEDDING_LIB_NAME. Behaviour
// that is fixed once per process is tested in gtests/embedding_scenarios.

#include "core/embedding/model_registry.h"
#include <gtest/gtest.h>
#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <functional>
#include <future>
#include <latch>
#include <limits>
#include <map>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <tuple>
#include <vector>
#include "core/activity/activity_container.h"
#include "core/embedding/embedding_module.h"
#include "core/embedding/model_container.h"
#include "core/rdxcontext.h"
#include "core/reindexer.h"
#include "core/storage/idatastorage.h"
#include "core/storage/storagefactory.h"
#include "debug/allocdebug.h"
#include "server/config.h"
#include "server/dbmanager.h"
#include "tools/alloc_ext/tc_malloc_extension.h"
#include "tools/fsops.h"
#include "tools/scope_guard.h"

namespace {

using namespace std::chrono_literals;
using reindexer::EmbeddingRuntimeConfig;
using reindexer::Error;
using reindexer::RdxContext;
using reindexer::RdxDeadlineContext;
using reindexer::datastorage::StorageType;
using reindexer::embedding::ContainerParser;
using reindexer::embedding::FaultInjector;
using reindexer::embedding::InferenceLease;
using reindexer::embedding::InferencePurpose;
using reindexer::embedding::ModelMetadata;
using reindexer::embedding::ModelRecord;
using reindexer::embedding::ModelRegistry;
using reindexer::embedding::ModelState;
using reindexer::embedding::ModelStatus;
using reindexer::embedding::Module;
using reindexer::embedding::PutSession;
namespace fs = reindexer::fs;

constexpr uint64_t kGoodMemory = 123456789;
constexpr uint64_t kGoodV2Memory = 987654321;
constexpr auto kWaitLimit = 30s;

void attachStub() {
	static const bool attached = [] {
#ifdef _WIN32
		return _putenv_s(Module::kLibNameEnvVar, RX_EMBEDDING_REGISTRY_STUB_PATH) == 0;
#else
		return ::setenv(Module::kLibNameEnvVar, RX_EMBEDDING_REGISTRY_STUB_PATH, 1) == 0;
#endif
	}();
	ASSERT_TRUE(attached);
}

std::string stubContainer(std::string_view name) {
	return std::string(REINDEXER_TESTS_DATA_PATH) + "/embedders/stub_containers/" + std::string(name) + ".container";
}

std::string formatContainer(std::string_view name) {
	return std::string(REINDEXER_TESTS_DATA_PATH) + "/embedders/containers/" + std::string(name) + ".container";
}

std::string readFile(const std::string& path) {
	std::string content;
	EXPECT_GE(fs::ReadFile(path, content), 0) << path;
	return content;
}

bool pathExists(const std::string& path) {
	std::error_code ec;
	return std::filesystem::exists(path, ec);
}

std::vector<std::string> listDir(const std::string& path) {
	std::vector<std::string> names;
	std::error_code ec;
	for (const auto& entry : std::filesystem::directory_iterator(path, ec)) {
		names.emplace_back(entry.path().filename().string());
	}
	std::sort(names.begin(), names.end());
	return names;
}

// The size of the prefix and the table of contents of a container: the part of the body before the payload.
size_t headerSize(const std::string& bytes) {
	uint32_t size = 0;
	EXPECT_GE(bytes.size(), 64u);
	std::memcpy(&size, bytes.data() + 12, sizeof(size));
	return size;
}

// Stops or breaks a step of PUT, DELETE or the startup. The handler runs on the thread of the operation.
class [[nodiscard]] TestFaults final : public FaultInjector {
public:
	std::function<Error(Point)> handler;
	Error At(Point point) noexcept override { return handler ? handler(point) : Error(); }
};

// A request context that the test cancels by hand.
class [[nodiscard]] ManualCancel final : public reindexer::IRdxCancelContext {
public:
	std::atomic<bool> canceled = false;
	reindexer::CancelType GetCancelType() const noexcept override {
		return canceled.load() ? reindexer::CancelType::Explicit : reindexer::CancelType::None;
	}
	bool IsCancelable() const noexcept override { return true; }
	std::optional<std::chrono::milliseconds> GetRemainingTimeout() const noexcept override { return std::nullopt; }
};

// A hold point for a step that runs on another thread: the step waits at it until the test lets it go.
class [[nodiscard]] Hold {
public:
	void Wait() {
		std::unique_lock lck(mtx_);
		reached_ = true;
		cv_.notify_all();
		cv_.wait(lck, [this] { return released_; });
	}
	bool WaitReached() {
		std::unique_lock lck(mtx_);
		return cv_.wait_for(lck, kWaitLimit, [this] { return reached_; });
	}
	void Release() {
		{
			std::lock_guard lck(mtx_);
			released_ = true;
		}
		cv_.notify_all();
	}

private:
	std::mutex mtx_;
	std::condition_variable cv_;
	bool reached_ = false;
	bool released_ = false;
};

ModelRegistry::Dependencies withFreeDisk(uint64_t bytes) {
	ModelRegistry::Dependencies deps;
	deps.freeDiskSpace = [bytes](uint64_t& available) {
		available = bytes;
		return Error();
	};
	return deps;
}

ModelRegistry::Dependencies withFaults(FaultInjector* faults) {
	ModelRegistry::Dependencies deps;
	deps.faults = faults;
	return deps;
}

// The clock of the session deadlines. It moves only when the test moves it.
class [[nodiscard]] ManualClock {
public:
	reindexer::steady_clock_w::time_point Now() const noexcept { return start_ + std::chrono::nanoseconds(offset_.load()); }
	void Advance(std::chrono::nanoseconds by) noexcept { offset_ += by.count(); }

private:
	const reindexer::steady_clock_w::time_point start_ = reindexer::steady_clock_w::now();
	std::atomic<int64_t> offset_ = 0;
};

ModelRegistry::Dependencies withClock(const ManualClock& clock) {
	ModelRegistry::Dependencies deps;
	deps.now = [&clock] { return clock.Now(); };
	return deps;
}

class [[nodiscard]] ModelRegistryTest : public ::testing::Test {
protected:
	void SetUp() override {
		attachStub();
		const auto* info = ::testing::UnitTest::GetInstance()->current_test_info();
		root_ = fs::JoinPath(fs::GetTempDir(), "rx_model_registry_test", std::string(info->name()));
		std::ignore = fs::RmDirAll(root_);
		ASSERT_EQ(fs::MkDirAll(root_), 0);
	}
	void TearDown() override { std::ignore = fs::RmDirAll(root_); }

	std::string dbPath(std::string_view db = "db") const { return fs::JoinPath(root_, db); }
	std::string modelsDir(std::string_view db = "db") const { return fs::JoinPath(root_, db, "!embedders", "models"); }
	std::string tmpDir(std::string_view db = "db") const { return fs::JoinPath(modelsDir(db), ".tmp"); }

	// Opens the registry as Connect does; the models are loaded on return.
	std::shared_ptr<ModelRegistry> open(std::string_view db = "db", EmbeddingRuntimeConfig config = {},
										ModelRegistry::Dependencies deps = {}) const {
		auto registry = std::make_shared<ModelRegistry>(config, std::move(deps));
		const auto err = registry->EnableStorage(dbPath(db), StorageType::LevelDB);
		EXPECT_TRUE(err.ok()) << err.what();
		return registry;
	}

	static PutSession begin(ModelRegistry& registry, std::string_view name, const std::string& containerPath,
							const RdxContext& ctx = RdxContext()) {
		std::error_code ec;
		const auto size = std::filesystem::file_size(containerPath, ec);
		EXPECT_FALSE(ec) << containerPath;
		return registry.BeginPut(name, size, ctx);
	}

	static Error send(PutSession& session, const std::string& bytes, size_t chunk = 333) {
		for (size_t pos = 0; pos < bytes.size(); pos += chunk) {
			if (auto err = session.Append({bytes.data() + pos, std::min(chunk, bytes.size() - pos)}); !err.ok()) {
				return err;
			}
		}
		return {};
	}

	static Error put(ModelRegistry& registry, std::string_view name, const std::string& containerPath,
					 const RdxContext& ctx = RdxContext()) {
		PutSession session = begin(registry, name, containerPath, ctx);
		if (!session.Status().ok()) {
			return session.Status();
		}
		if (auto err = send(session, readFile(containerPath)); !err.ok()) {
			session.Abort();
			return err;
		}
		return session.Finish();
	}

	static std::vector<ModelStatus> list(const ModelRegistry& registry) {
		std::vector<ModelStatus> models;
		const auto err = registry.List(models);
		EXPECT_TRUE(err.ok()) << err.what();
		return models;
	}

	static bool has(const ModelRegistry& registry, std::string_view name) {
		const auto models = list(registry);
		return std::any_of(models.begin(), models.end(), [name](const ModelStatus& m) { return m.name == name; });
	}

	// Replaces `from` with `to` in the KV record of model `name`, while no registry has the database open.
	void editRecord(std::string_view db, std::string_view name, std::string_view from, std::string_view to) const {
		std::unique_ptr<reindexer::datastorage::IDataStorage> kv(reindexer::datastorage::StorageFactory::create(StorageType::LevelDB));
		ASSERT_TRUE(kv->Open(fs::JoinPath(modelsDir(db), "registry.leveldb"), StorageOpts()).ok());
		const std::string key = "model/" + std::string(name);
		std::string value;
		ASSERT_TRUE(kv->Read(StorageOpts(), key, value).ok());
		const auto pos = value.find(from);
		ASSERT_NE(pos, std::string::npos) << value;
		value.replace(pos, from.size(), to);
		ASSERT_TRUE(kv->Write(StorageOpts().Sync(), key, value).ok());
	}

	// Replaces file `file` of model `name` with `content` and updates the KV record to match, so that the next start loads the new
	// content. No registry may have the database open.
	void replaceModelFile(std::string_view name, std::string_view file, const std::string& content) const {
		std::unique_ptr<reindexer::datastorage::IDataStorage> kv(reindexer::datastorage::StorageFactory::create(StorageType::LevelDB));
		ASSERT_TRUE(kv->Open(fs::JoinPath(modelsDir(), "registry.leveldb"), StorageOpts()).ok());
		const std::string key = "model/" + std::string(name);
		std::string value;
		ASSERT_TRUE(kv->Read(StorageOpts(), key, value).ok());
		ModelRecord record = ModelRecord::FromJson(value);
		const std::string dir = fs::JoinPath(modelsDir(), std::string(name), "gen-" + std::to_string(record.generation));
		const std::string path = fs::JoinPath(dir, std::string(file));
		ASSERT_EQ(std::remove(path.c_str()), 0);
		ASSERT_GE(fs::WriteFile(path, content), 0);
		// The offsets of the entries are aligned to 8 bytes, so a new size moves the entries after the file.
		uint64_t offset = 0;
		for (auto& entry : record.files) {
			if (entry.name == file) {
				entry.size = content.size();
			}
			entry.offset = offset;
			offset = (offset + entry.size + 7) & ~uint64_t(7);
		}
		record.checksum = reindexer::embedding::UnpackedChecksumHex(dir, record.files);
		ASSERT_TRUE(kv->Write(StorageOpts().Sync(), key, record.ToJson()).ok());
	}

	// The status of one model. A missing model is a test failure and gives an empty status.
	static ModelStatus get(const ModelRegistry& registry, std::string_view name) {
		for (auto& model : list(registry)) {
			if (model.name == name) {
				return model;
			}
		}
		ADD_FAILURE() << "model '" << name << "' is not listed";
		return {};
	}

	// One inference through a lease.
	static Error encode(const InferenceLease& lease, std::string_view text = "some text") {
		std::vector<float> out(lease.Dimension());
		const std::string_view texts[] = {text};
		size_t written = 0;
		if (auto err = Module::Encode(lease.Handle(), texts, lease.DefaultPrefix(), out, written); !err.ok()) {
			return err;
		}
		return written == lease.Dimension() ? Error() : Error(errLogic, "wrote {} floats", written);
	}

	static Error encodeByName(const ModelRegistry& registry, std::string_view name) {
		InferenceLease lease;
		if (auto err = registry.Acquire(name, InferencePurpose::Query, lease); !err.ok()) {
			return err;
		}
		return encode(lease);
	}

	// A crash at this instant: the database directory as it is on disk, opened later by a fresh registry.
	void snapshot(std::string_view to) const {
		std::error_code ec;
		std::filesystem::copy(dbPath(), dbPath(to), std::filesystem::copy_options::recursive, ec);
		ASSERT_FALSE(ec) << ec.message();
	}

	std::string root_;
};

// ---------------------------------------------------------------- names

TEST_F(ModelRegistryTest, NamesAreCaseInsensitiveAndValidated) {
	auto registry = open();
	ASSERT_TRUE(put(*registry, "MyModel", stubContainer("good")).ok());
	EXPECT_TRUE(encodeByName(*registry, "mymodel").ok());
	EXPECT_TRUE(encodeByName(*registry, "MYMODEL").ok());
	const auto models = list(*registry);
	ASSERT_EQ(models.size(), 1u);
	EXPECT_EQ(models[0].name, "mymodel");
	EXPECT_TRUE(pathExists(fs::JoinPath(modelsDir(), "mymodel")));

	// A second upload under another spelling is a replacement of the same model.
	ASSERT_TRUE(put(*registry, "MYMODEL", stubContainer("good_v2")).ok());
	ASSERT_EQ(list(*registry).size(), 1u);
	const auto replaced = get(*registry, "mymodel");
	EXPECT_EQ(replaced.record.generation, 2u);
	EXPECT_EQ(replaced.record.dimension, 8u);

	// A refused name leaves no trace: neither in the list nor on disk.
	const auto modelDirs = listDir(modelsDir());
	const auto uploadDirs = listDir(fs::JoinPath(modelsDir(), ".tmp"));
	for (const std::string& name :
		 std::vector<std::string>{"", "a/b", "..", "a.b", "a b", "a@b", "!embedders", "имя", std::string(256, 'a')}) {
		SCOPED_TRACE(name);
		const PutSession session = registry->BeginPut(name, 100, RdxContext());
		EXPECT_EQ(session.Status().code(), errParams);
		EXPECT_FALSE(session.IsActive());
		EXPECT_EQ(list(*registry).size(), 1u);
		EXPECT_EQ(listDir(modelsDir()), modelDirs);
		EXPECT_EQ(listDir(fs::JoinPath(modelsDir(), ".tmp")), uploadDirs);
	}

	// validateObjectName() lets '#' through, and that is acceptable for a directory name.
	ASSERT_TRUE(put(*registry, "Model#1", stubContainer("good")).ok());
	const auto both = list(*registry);
	ASSERT_EQ(both.size(), 2u);
	EXPECT_EQ(both[0].name, "model#1");
	EXPECT_EQ(both[1].name, "mymodel");
}

// A name may be 255 bytes long, the limit of a file name, so no file of an upload may add anything to the name of the model.
TEST_F(ModelRegistryTest, NamesOfTheMaximumLengthCanBeUploaded) {
	auto registry = open();
	const std::string name(ModelRegistry::kMaxNameLength, 'n');
	const auto err = put(*registry, name, stubContainer("good"));
	ASSERT_TRUE(err.ok()) << err.what();
	EXPECT_EQ(get(*registry, name).state, ModelState::Loaded);
	ASSERT_TRUE(put(*registry, name, stubContainer("good_v2")).ok()) << "a replacement too";
	EXPECT_EQ(listDir(fs::JoinPath(modelsDir(), name)), std::vector<std::string>{"gen-2"});
	ASSERT_TRUE(registry->Delete(name, RdxContext()).ok());
	EXPECT_TRUE(list(*registry).empty());
}

// ---------------------------------------------------------------- PUT, generations, records

TEST_F(ModelRegistryTest, PutPublishesALoadedModelWithItsRecord) {
	const auto nowMs = [] {
		return int64_t(std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now().time_since_epoch()).count());
	};
	auto registry = open();
	const int64_t putStart = nowMs();
	ASSERT_TRUE(put(*registry, "m", stubContainer("good")).ok());
	const int64_t putEnd = nowMs();
	const auto model = get(*registry, "m");
	EXPECT_EQ(model.state, ModelState::Loaded);
	EXPECT_EQ(model.record.generation, 1u);
	EXPECT_EQ(model.record.dimension, 4u);
	EXPECT_EQ(model.record.pooling, ModelMetadata::Pooling::Mean);
	EXPECT_TRUE(model.record.normalize);
	EXPECT_EQ(model.record.maxLength, 512u);
	EXPECT_EQ(model.record.defaultQueryPrefix, "query: ");
	EXPECT_EQ(model.record.defaultPassagePrefix, "passage: ");
	const std::string bytes = readFile(stubContainer("good"));
	EXPECT_EQ(model.record.containerSize, bytes.size());
	EXPECT_EQ(model.record.unpackedSize, 512u + 256u + readFile(fs::JoinPath(modelsDir(), "m", "gen-1", "metadata.json")).size());
	EXPECT_EQ(model.record.checksum.size(), 32u);
	EXPECT_EQ(model.record.modelName, "stub/good");
	EXPECT_EQ(model.record.modelSource, "");
	EXPECT_GE(model.record.createdAt, putStart);
	EXPECT_LE(model.record.createdAt, putEnd);
	EXPECT_EQ(model.memoryUsageBytes, kGoodMemory);

	// The layout on disk: the generation holds the unpacked files, and the container itself is not kept.
	EXPECT_EQ(listDir(modelsDir()), (std::vector<std::string>{".tmp", "m", "registry.leveldb"}));
	EXPECT_EQ(listDir(fs::JoinPath(modelsDir(), "m")), std::vector<std::string>{"gen-1"});
	EXPECT_EQ(listDir(fs::JoinPath(modelsDir(), "m", "gen-1")),
			  (std::vector<std::string>{"metadata.json", "model.onnx", "tokenizer.json"}));
	EXPECT_TRUE(listDir(tmpDir()).empty());

	// The lease carries what the inference path needs: the default prefix of its purpose, the generation and the dimension.
	InferenceLease query;
	InferenceLease passage;
	ASSERT_TRUE(registry->Acquire("m", InferencePurpose::Query, query).ok());
	ASSERT_TRUE(registry->Acquire("m", InferencePurpose::Passage, passage).ok());
	EXPECT_EQ(query.DefaultPrefix(), "query: ");
	EXPECT_EQ(passage.DefaultPrefix(), "passage: ");
	EXPECT_EQ(query.Generation(), 1u);
	EXPECT_EQ(query.Dimension(), 4u);
	EXPECT_TRUE(encode(query).ok());
}

TEST_F(ModelRegistryTest, ReplacementSwitchesTheGenerationAndRemovesTheOldOne) {
	auto registry = open();
	ASSERT_TRUE(put(*registry, "m", stubContainer("good")).ok());
	ASSERT_TRUE(put(*registry, "m", stubContainer("good_v2")).ok());
	const auto model = get(*registry, "m");
	EXPECT_EQ(model.state, ModelState::Loaded);
	EXPECT_EQ(model.record.generation, 2u);
	EXPECT_EQ(model.record.dimension, 8u);
	EXPECT_EQ(model.record.modelName, "stub/good-v2");
	EXPECT_EQ(model.record.modelSource, "https://example.com/stub/good-v2");
	EXPECT_EQ(model.memoryUsageBytes, kGoodV2Memory);
	EXPECT_EQ(listDir(fs::JoinPath(modelsDir(), "m")), std::vector<std::string>{"gen-2"});
	InferenceLease lease;
	ASSERT_TRUE(registry->Acquire("m", InferencePurpose::Query, lease).ok());
	EXPECT_EQ(lease.Generation(), 2u);
	EXPECT_EQ(lease.Dimension(), 8u);
	EXPECT_TRUE(encode(lease).ok());

	// The record survives a restart unchanged.
	registry->Shutdown();
	registry = open();
	const auto reopened = get(*registry, "m");
	EXPECT_EQ(reopened.state, ModelState::Loaded);
	EXPECT_EQ(reopened.record.ToJson(), model.record.ToJson());
}

TEST_F(ModelRegistryTest, FailedReplacementLeavesTheOldModelUntouched) {
	auto registry = open();
	ASSERT_TRUE(put(*registry, "m", stubContainer("good")).ok());
	const auto before = get(*registry, "m");

	struct [[nodiscard]] Case {
		std::string container;
		ErrorCode code;
		std::string reason;
	};
	const std::vector<Case> cases = {
		// A lack of memory comes from the module at load time, and nothing has been committed yet.
		{stubContainer("fail_load_oom"), errSystem, "loading the model"},
		{stubContainer("fail_load_internal"), errLogic, "loading the model"},
		{stubContainer("fail_encode_inference"), errQueryExec, "encoding"},
		{stubContainer("wrong_dimension"), errParams, "probe inference produced a vector of 7 floats"},
		{formatContainer("bad_checksum"), errParams, "checksum mismatch"},
		{formatContainer("external_data_mismatch"), errParams, "graph.external_data"},
		// The metadata of the minimal container names files the container does not have.
		{formatContainer("minimal"), errParams, "graph.file"},
	};
	for (const auto& c : cases) {
		SCOPED_TRACE(c.container);
		const auto err = put(*registry, "m", c.container);
		ASSERT_FALSE(err.ok());
		EXPECT_EQ(err.code(), c.code) << err.what();
		EXPECT_NE(err.whatStr().find(c.reason), std::string::npos) << err.what();

		const auto after = get(*registry, "m");
		EXPECT_EQ(after.state, ModelState::Loaded);
		EXPECT_EQ(after.record.generation, before.record.generation);
		EXPECT_EQ(after.record.checksum, before.record.checksum);
		EXPECT_TRUE(encodeByName(*registry, "m").ok());
		EXPECT_EQ(listDir(fs::JoinPath(modelsDir(), "m")), std::vector<std::string>{"gen-1"});
		EXPECT_TRUE(listDir(tmpDir()).empty());
	}

	// And it is still the model in force after a restart.
	registry->Shutdown();
	registry = open();
	const auto reopened = get(*registry, "m");
	EXPECT_EQ(reopened.state, ModelState::Loaded);
	EXPECT_EQ(reopened.record.checksum, before.record.checksum);
}

TEST_F(ModelRegistryTest, FailedNewModelLeavesNoTrace) {
	auto registry = open();
	const auto err = put(*registry, "m", stubContainer("fail_load_oom"));
	ASSERT_FALSE(err.ok());
	EXPECT_EQ(err.code(), errSystem);
	EXPECT_TRUE(list(*registry).empty());
	EXPECT_FALSE(pathExists(fs::JoinPath(modelsDir(), "m")));
	EXPECT_TRUE(listDir(tmpDir()).empty());
	registry->Shutdown();
	registry = open();
	EXPECT_TRUE(list(*registry).empty());
}

// After DELETE and a new PUT the cache key of the old model cannot match, because generation numbers never repeat.
TEST_F(ModelRegistryTest, GenerationNumbersNeverRepeat) {
	auto registry = open();
	ASSERT_TRUE(put(*registry, "m", stubContainer("good")).ok());
	ASSERT_TRUE(registry->Delete("m", RdxContext()).ok());
	ASSERT_TRUE(put(*registry, "m", stubContainer("good")).ok());
	EXPECT_EQ(get(*registry, "m").record.generation, 2u);
	ASSERT_TRUE(put(*registry, "other", stubContainer("good")).ok());
	EXPECT_EQ(get(*registry, "other").record.generation, 3u);
	// A failed upload may spend a number; the counter only has to grow.
	EXPECT_FALSE(put(*registry, "other", stubContainer("fail_load_oom")).ok());

	registry->Shutdown();
	registry = open();
	ASSERT_TRUE(registry->Delete("m", RdxContext()).ok());
	ASSERT_TRUE(registry->Delete("other", RdxContext()).ok());
	ASSERT_TRUE(put(*registry, "m", stubContainer("good")).ok());
	EXPECT_GT(get(*registry, "m").record.generation, 4u);
}

TEST_F(ModelRegistryTest, BodyIsCheckedStageByStage) {
	auto registry = open();
	ASSERT_TRUE(put(*registry, "m", stubContainer("good")).ok());

	// Stages A and B refuse in Append, before the payload; the session then only takes Abort.
	PutSession session = begin(*registry, "m", formatContainer("bad_magic"));
	ASSERT_TRUE(session.Status().ok());
	const auto err = send(session, readFile(formatContainer("bad_magic")));
	ASSERT_FALSE(err.ok());
	EXPECT_EQ(err.code(), errParams);
	EXPECT_NE(err.whatStr().find("wrong magic"), std::string::npos);
	EXPECT_EQ(session.Append({"x", 1}).code(), errLogic);
	EXPECT_EQ(session.Finish().code(), errLogic);
	EXPECT_FALSE(session.IsActive());

	// Content-Length is the size of the body, so a body cut short by the client is refused by stage D.
	const std::string bytes = readFile(stubContainer("good"));
	PutSession truncated = registry->BeginPut("m", bytes.size(), RdxContext());
	ASSERT_TRUE(truncated.Status().ok());
	ASSERT_TRUE(send(truncated, bytes.substr(0, bytes.size() - 10)).ok());
	const auto finishErr = truncated.Finish();
	ASSERT_FALSE(finishErr.ok());
	EXPECT_NE(finishErr.whatStr().find("the body ended after"), std::string::npos) << finishErr.what();

	EXPECT_EQ(get(*registry, "m").record.generation, 1u);
	EXPECT_TRUE(listDir(tmpDir()).empty());
}

TEST_F(ModelRegistryTest, AbortAndDestructionCleanUp) {
	auto registry = open();
	const std::string bytes = readFile(stubContainer("good"));
	{
		PutSession session = registry->BeginPut("m", bytes.size(), RdxContext());
		ASSERT_TRUE(session.Status().ok());
		ASSERT_TRUE(send(session, bytes.substr(0, 500)).ok());
		EXPECT_EQ(listDir(tmpDir()).size(), 1u);
		session.Abort();
		EXPECT_FALSE(session.IsActive());
		EXPECT_TRUE(listDir(tmpDir()).empty());
		session.Abort();
	}
	{
		PutSession session = registry->BeginPut("m", bytes.size(), RdxContext());
		ASSERT_TRUE(session.Status().ok());
		ASSERT_TRUE(send(session, bytes.substr(0, 500)).ok());
	}
	EXPECT_TRUE(listDir(tmpDir()).empty());
	// The name is free again.
	EXPECT_TRUE(put(*registry, "m", stubContainer("good")).ok());
}

// A move assignment aborts the session that the target held and takes over the other one. A self-assignment keeps the session.
TEST_F(ModelRegistryTest, MoveAssignmentAbortsTheSessionOfTheTarget) {
	auto registry = open();
	const std::string bytes = readFile(stubContainer("good"));
	PutSession target = registry->BeginPut("old", bytes.size(), RdxContext());
	ASSERT_TRUE(target.Status().ok());
	ASSERT_TRUE(send(target, bytes.substr(0, 500)).ok());
	PutSession source = registry->BeginPut("new", bytes.size(), RdxContext());
	ASSERT_TRUE(source.Status().ok());
	EXPECT_EQ(listDir(tmpDir()).size(), 2u);

	target = std::move(source);
	EXPECT_EQ(listDir(tmpDir()).size(), 1u);
	PutSession probe = registry->BeginPut("old", bytes.size(), RdxContext());
	EXPECT_TRUE(probe.Status().ok()) << "the name of the aborted session is free";
	probe.Abort();
	probe = registry->BeginPut("new", bytes.size(), RdxContext());
	EXPECT_EQ(probe.Status().code(), errConflict);

	PutSession& alias = target;
	target = std::move(alias);
	ASSERT_TRUE(target.IsActive());
	ASSERT_TRUE(send(target, bytes).ok());
	ASSERT_TRUE(target.Finish().ok());
	EXPECT_FALSE(has(*registry, "old"));
	EXPECT_TRUE(encodeByName(*registry, "new").ok());
}

// Calls of one session do not overlap, but they may come from different threads: the network layer moves a connection between its
// threads.
TEST_F(ModelRegistryTest, SessionCallsMayComeFromDifferentThreads) {
	auto registry = open();
	const std::string bytes = readFile(stubContainer("good"));
	PutSession session = registry->BeginPut("m", bytes.size(), RdxContext());
	ASSERT_TRUE(session.Status().ok());
	const size_t half = bytes.size() / 2;
	std::thread([&] { EXPECT_TRUE(send(session, bytes.substr(0, half)).ok()); }).join();
	std::thread([&] { EXPECT_TRUE(send(session, bytes.substr(half)).ok()); }).join();
	Error finished;
	std::thread([&] { finished = session.Finish(); }).join();
	EXPECT_TRUE(finished.ok()) << finished.what();
	EXPECT_TRUE(encodeByName(*registry, "m").ok());
}

// ---------------------------------------------------------------- the name lock

TEST_F(ModelRegistryTest, SecondOperationOnTheSameNameIsRefusedAtOnce) {
	auto registry = open();
	ASSERT_TRUE(put(*registry, "m", stubContainer("good")).ok());
	PutSession first = begin(*registry, "m", stubContainer("good_v2"));
	ASSERT_TRUE(first.Status().ok());

	// The first session stays open, so a call that waited for the name would not return.
	auto refused = std::async(std::launch::async, [&registry] {
		const PutSession second = begin(*registry, "M", stubContainer("good_v2"));
		EXPECT_EQ(second.Status().code(), errConflict) << second.Status().what();
		EXPECT_FALSE(second.IsActive());
		EXPECT_EQ(registry->Delete("m", RdxContext()).code(), errConflict);
	});
	if (refused.wait_for(kWaitLimit) != std::future_status::ready) {
		first.Abort();
		FAIL() << "the second operation waits for the first one";
	}
	refused.get();

	// The first one goes on as if nothing happened.
	ASSERT_TRUE(send(first, readFile(stubContainer("good_v2"))).ok());
	ASSERT_TRUE(first.Finish().ok());
	EXPECT_EQ(get(*registry, "m").record.dimension, 8u);
}

// The name lock is a set of names, so unrelated names never collide.
TEST_F(ModelRegistryTest, ParallelUploadsOfDifferentNamesDoNotConflict) {
	auto registry = open();
	constexpr size_t kModels = 24;
	std::vector<std::thread> threads;
	threads.reserve(kModels);
	std::vector<Error> results(kModels);
	std::latch start{ptrdiff_t(kModels)};
	for (size_t i = 0; i < kModels; ++i) {
		threads.emplace_back([&, i] {
			start.arrive_and_wait();
			results[i] = put(*registry, "model_" + std::to_string(i), stubContainer("good"));
		});
	}
	for (auto& t : threads) {
		t.join();
	}
	for (size_t i = 0; i < kModels; ++i) {
		EXPECT_TRUE(results[i].ok()) << i << ": " << results[i].what();
	}
	EXPECT_EQ(list(*registry).size(), kModels);
}

// ---------------------------------------------------------------- size limit and disk

TEST_F(ModelRegistryTest, SizeLimit) {
	auto registry = open();
	const PutSession session = registry->BeginPut("m", ModelRegistry::kMaxContainerSize + 1, RdxContext());
	const auto err = session.Status();
	EXPECT_EQ(err.code(), errParams) << err.what();
	EXPECT_NE(err.whatStr().find(std::to_string(ModelRegistry::kMaxContainerSize)), std::string::npos) << err.what();
	EXPECT_FALSE(session.IsActive());
}

// An upload or a replacement needs Content-Length bytes of free disk space; the check comes before the body.
TEST_F(ModelRegistryTest, FreeSpaceIsCheckedBeforeTheBody) {
	const std::string bytes = readFile(stubContainer("good"));
	{
		auto registry = open("short", {}, withFreeDisk(bytes.size() - 1));
		const PutSession session = begin(*registry, "m", stubContainer("good"));
		const auto err = session.Status();
		EXPECT_EQ(err.code(), errSystem) << err.what();
		EXPECT_NE(err.whatStr().find("Not enough free disk space"), std::string::npos) << err.what();
		EXPECT_FALSE(session.IsActive());
		EXPECT_TRUE(listDir(tmpDir("short")).empty());
	}
	{
		auto registry = open("exact", {}, withFreeDisk(bytes.size()));
		ASSERT_TRUE(put(*registry, "m", stubContainer("good")).ok());
		const auto err = put(*registry, "m", stubContainer("good"));
		EXPECT_TRUE(err.ok()) << "a replacement needs no space for the generation in force: " << err.what();
		EXPECT_EQ(get(*registry, "m").record.generation, 2u);
	}
}

// The files of the upload are created right after the table of contents. A full filesystem refuses the upload there, and nothing of it is
// left.
TEST_F(ModelRegistryTest, FilesAreCreatedAtTheTableOfContents) {
	TestFaults faults;
	auto registry = open("db", {}, withFaults(&faults));
	ASSERT_TRUE(put(*registry, "m", stubContainer("good")).ok());
	const std::string bytes = readFile(stubContainer("good"));
	const size_t header = headerSize(bytes);
	ContainerParser parser(bytes.size());
	parser.Append({bytes.data(), header});
	ASSERT_TRUE(parser.HeaderParsed());

	PutSession session = registry->BeginPut("m", bytes.size(), RdxContext());
	ASSERT_TRUE(session.Status().ok());
	ASSERT_TRUE(session.Append({bytes.data(), header}).ok());
	const auto uploads = listDir(tmpDir());
	ASSERT_EQ(uploads.size(), 1u);
	const std::string uploadDir = fs::JoinPath(tmpDir(), uploads.front());
	ASSERT_EQ(listDir(uploadDir).size(), parser.Entries().size());
	ASSERT_TRUE(send(session, bytes.substr(header)).ok());
	ASSERT_TRUE(session.Finish().ok());
	EXPECT_EQ(get(*registry, "m").record.generation, 2u);
	EXPECT_TRUE(listDir(tmpDir()).empty());

	faults.handler = [](FaultInjector::Point point) {
		return point == FaultInjector::Point::PutCreateFiles ? Error(errSystem, "simulated full filesystem") : Error();
	};
	PutSession full = registry->BeginPut("m", bytes.size(), RdxContext());
	ASSERT_TRUE(full.Status().ok());
	const auto err = full.Append({bytes.data(), header});
	EXPECT_EQ(err.code(), errSystem) << err.what();
	EXPECT_NE(err.whatStr().find("simulated full filesystem"), std::string::npos) << err.what();
	EXPECT_EQ(full.Finish().code(), errLogic);
	EXPECT_TRUE(listDir(tmpDir()).empty());
	EXPECT_EQ(get(*registry, "m").record.generation, 2u);
	EXPECT_TRUE(encodeByName(*registry, "m").ok());
}

// ---------------------------------------------------------------- DELETE

TEST_F(ModelRegistryTest, DeleteRemovesTheModelEverywhere) {
	auto registry = open();
	ASSERT_TRUE(put(*registry, "m", stubContainer("good")).ok());
	EXPECT_EQ(registry->Delete("nothing", RdxContext()).code(), errNotFound);
	ASSERT_TRUE(registry->Delete("M", RdxContext()).ok());
	EXPECT_TRUE(list(*registry).empty());
	EXPECT_EQ(encodeByName(*registry, "m").code(), errNotFound);
	EXPECT_FALSE(pathExists(fs::JoinPath(modelsDir(), "m")));
	EXPECT_EQ(registry->Delete("m", RdxContext()).code(), errNotFound);
	registry->Shutdown();
	registry = open();
	EXPECT_TRUE(list(*registry).empty());
}

// DELETE removes the model from the registry and the disk at once; a lease taken before keeps the model working until its release.
TEST_F(ModelRegistryTest, DeleteDoesNotWaitForLeases) {
	auto registry = open();
	ASSERT_TRUE(put(*registry, "m", stubContainer("good")).ok());
	// The registry sees a running inference only as a held lease.
	InferenceLease lease;
	ASSERT_TRUE(registry->Acquire("m", InferencePurpose::Query, lease).ok());
	auto deleted = std::async(std::launch::async, [&registry] { return registry->Delete("m", RdxContext()); });
	if (deleted.wait_for(kWaitLimit) != std::future_status::ready) {
		lease.Release();
		FAIL() << "DELETE waits for the lease";
	}
	EXPECT_TRUE(deleted.get().ok());
	EXPECT_FALSE(has(*registry, "m"));
	EXPECT_EQ(encodeByName(*registry, "m").code(), errNotFound);
	EXPECT_FALSE(pathExists(fs::JoinPath(modelsDir(), "m")));
	// The lease still works after the DELETE, and its release destroys the handle.
	EXPECT_TRUE(encode(lease).ok());
	EXPECT_EQ(lease.Generation(), 1u);
	lease.Release();
	ASSERT_TRUE(put(*registry, "m", stubContainer("good")).ok()) << "the name is free";
}

// A request that is out of time or canceled before DELETE starts commits nothing.
TEST_F(ModelRegistryTest, CanceledDeleteChangesNothing) {
	auto registry = open();
	ASSERT_TRUE(put(*registry, "m", stubContainer("good")).ok());
	RdxDeadlineContext expired(RdxDeadlineContext::ClockT::now() - 1s);
	EXPECT_EQ(registry->Delete("m", RdxContext(reindexer::lsn_t(), &expired)).code(), errTimeout);
	ManualCancel cancel;
	cancel.canceled = true;
	EXPECT_EQ(registry->Delete("m", RdxContext(reindexer::lsn_t(), &cancel)).code(), errCanceled);
	EXPECT_TRUE(encodeByName(*registry, "m").ok());
	EXPECT_TRUE(pathExists(fs::JoinPath(modelsDir(), "m", "gen-1")));
	ASSERT_TRUE(registry->Delete("m", RdxContext()).ok()) << "the name is free";
}

// The deadline of the request context of BeginPut applies to the body: after it Append fails, only Abort is accepted, and the old model
// stays in force.
TEST_F(ModelRegistryTest, SessionDeadlineStopsTheBody) {
	ManualClock clock;
	auto registry = open("db", {}, withClock(clock));
	ASSERT_TRUE(put(*registry, "m", stubContainer("good")).ok());
	const std::string bytes = readFile(stubContainer("good_v2"));
	// Only the clock of the registry passes the deadline; the real time does not reach it.
	RdxDeadlineContext deadline(RdxDeadlineContext::ClockT::now() + 1h);
	PutSession session = registry->BeginPut("m", bytes.size(), RdxContext(reindexer::lsn_t(), &deadline));
	ASSERT_TRUE(session.Status().ok()) << session.Status().what();
	ASSERT_TRUE(session.Append({bytes.data(), 500}).ok());
	clock.Advance(2h);
	const Error err = session.Append({bytes.data() + 500, 500});
	EXPECT_EQ(err.code(), errTimeout) << err.what();
	EXPECT_NE(err.whatStr().find("while receiving the body"), std::string::npos) << err.what();
	EXPECT_EQ(session.Append({bytes.data() + 500, 500}).code(), errLogic) << "only Abort is accepted";
	session.Abort();
	EXPECT_EQ(get(*registry, "m").record.dimension, 4u);
	EXPECT_TRUE(listDir(tmpDir()).empty());
	ASSERT_TRUE(put(*registry, "m", stubContainer("good_v2")).ok()) << "the name is free";
}

// The deadline of the session applies to the body only: Finish after the deadline loads and commits the model.
TEST_F(ModelRegistryTest, SessionDeadlineDoesNotStopFinish) {
	ManualClock clock;
	auto registry = open("db", {}, withClock(clock));
	ASSERT_TRUE(put(*registry, "m", stubContainer("good")).ok());
	const std::string bytes = readFile(stubContainer("good_v2"));
	RdxDeadlineContext deadline(RdxDeadlineContext::ClockT::now() + 1h);
	PutSession session = registry->BeginPut("m", bytes.size(), RdxContext(reindexer::lsn_t(), &deadline));
	ASSERT_TRUE(session.Status().ok()) << session.Status().what();
	ASSERT_TRUE(send(session, bytes).ok());
	clock.Advance(2h);
	const Error err = session.Finish();
	EXPECT_TRUE(err.ok()) << err.what();
	const auto model = get(*registry, "m");
	EXPECT_EQ(model.record.dimension, 8u);
	EXPECT_EQ(listDir(fs::JoinPath(modelsDir(), "m")), std::vector<std::string>{"gen-" + std::to_string(model.record.generation)});
	EXPECT_TRUE(listDir(tmpDir()).empty());
}

// The session keeps the activity of its BeginPut call until it ends, Finish included.
TEST_F(ModelRegistryTest, SessionKeepsTheActivityOfBeginPut) {
	TestFaults faults;
	Hold hold;
	faults.handler = [&](FaultInjector::Point point) {
		if (point == FaultInjector::Point::PutBeforeCommit) {
			hold.Wait();
		}
		return Error();
	};
	auto registry = open("db", {}, withFaults(&faults));
	const std::string bytes = readFile(stubContainer("good"));
	const auto uploads = [&registry] {
		std::vector<reindexer::Activity> activities;
		registry->AppendUploadActivities(activities);
		return activities;
	};
	reindexer::ActivityContainer container;
	PutSession session;
	{
		reindexer::RdxActivityContext call("embedders_test", "", "PUT EMBEDDER m", container, -1);
		session = registry->BeginPut("m", bytes.size(), RdxContext(&call));
		ASSERT_TRUE(session.Status().ok()) << session.Status().what();
		auto activities = container.List(0);
		registry->AppendUploadActivities(activities);
		EXPECT_EQ(activities.size(), 1u) << "the session is added while its BeginPut call is still shown";
	}
	auto shown = uploads();
	ASSERT_EQ(shown.size(), 1u);
	EXPECT_EQ(shown[0].query, "PUT EMBEDDER m");
	EXPECT_EQ(shown[0].activityTracer, "embedders_test");
	ASSERT_TRUE(send(session, bytes).ok());
	auto finished = std::async(std::launch::async, [&session] { return session.Finish(); });
	EXPECT_TRUE(hold.WaitReached());
	EXPECT_EQ(uploads().size(), 1u) << "the activity is gone during Finish";
	hold.Release();
	EXPECT_TRUE(finished.get().ok());
	EXPECT_TRUE(uploads().empty());
}

// A replacement removes the old files at once. Leases taken before keep the old generation, and new leases get the new one.
TEST_F(ModelRegistryTest, ReplacementDoesNotWaitForLeases) {
	EmbeddingRuntimeConfig config;
	config.maxConcurrency = 1;
	auto registry = open("db", config);
	ASSERT_TRUE(put(*registry, "m", stubContainer("slow_encode")).ok());
	constexpr size_t kCalls = 3;
	std::vector<InferenceLease> leases(kCalls);
	for (auto& lease : leases) {
		ASSERT_TRUE(registry->Acquire("m", InferencePurpose::Query, lease).ok());
	}
	// With max_concurrency = 1 the calls queue inside the module.
	std::vector<Error> results(kCalls);
	std::vector<std::thread> threads;
	threads.reserve(kCalls);
	for (size_t i = 0; i < kCalls; ++i) {
		threads.emplace_back([&, i] { results[i] = encode(leases[i]); });
	}
	ASSERT_TRUE(put(*registry, "m", stubContainer("good_v2")).ok());
	EXPECT_EQ(listDir(fs::JoinPath(modelsDir(), "m")), std::vector<std::string>{"gen-2"});
	InferenceLease fresh;
	ASSERT_TRUE(registry->Acquire("m", InferencePurpose::Query, fresh).ok());
	EXPECT_EQ(fresh.Generation(), 2u);
	EXPECT_EQ(fresh.Dimension(), 8u);
	for (auto& t : threads) {
		t.join();
	}
	for (size_t i = 0; i < kCalls; ++i) {
		EXPECT_TRUE(results[i].ok()) << results[i].what();
		EXPECT_EQ(leases[i].Generation(), 1u);
		EXPECT_EQ(leases[i].Dimension(), 4u);
	}
	EXPECT_TRUE(encode(leases[0]).ok()) << "the old model still works for its lease";
}

TEST_F(ModelRegistryTest, DeleteOfAFailedModel) {
	auto registry = open();
	ASSERT_TRUE(put(*registry, "broken", stubContainer("good")).ok());
	registry->Shutdown();
	// Simulates a model that no longer fits into memory: the unpacked files now ask the stub to fail the load.
	replaceModelFile("broken", "metadata.json",
					 readFile(std::string(REINDEXER_TESTS_DATA_PATH) + "/embedders/models/fail_load_oom/metadata.json"));

	registry = open();
	const auto broken = get(*registry, "broken");
	EXPECT_EQ(broken.state, ModelState::Error);
	EXPECT_NE(broken.error.find("status 5"), std::string::npos) << "RX_EMBED_ERR_OUT_OF_MEMORY: " << broken.error;
	const auto err = encodeByName(*registry, "broken");
	EXPECT_EQ(err.code(), errNotValid);
	EXPECT_NE(err.whatStr().find("failed to load"), std::string::npos);
	ASSERT_TRUE(registry->Delete("broken", RdxContext()).ok());
	EXPECT_TRUE(list(*registry).empty());
}

// ---------------------------------------------------------------- startup

// The startup loads the models one by one; a model that fails to load does not stop the others.
TEST_F(ModelRegistryTest, StartupLoadsEveryModelAndKeepsGoingAfterErrors) {
	auto registry = open();
	// The startup reads the records in the order of the names, so 'missing' comes between the other two.
	for (const auto name : {"a", "x"}) {
		ASSERT_TRUE(put(*registry, name, stubContainer("good")).ok());
	}
	ASSERT_TRUE(put(*registry, "missing", stubContainer("good")).ok());
	registry->Shutdown();
	ASSERT_EQ(fs::RmDirAll(fs::JoinPath(modelsDir(), "missing", "gen-3")), 0);

	registry = open();
	for (const auto name : {"a", "x"}) {
		EXPECT_EQ(get(*registry, name).state, ModelState::Loaded) << name;
		EXPECT_TRUE(encodeByName(*registry, name).ok());
	}
	const auto missing = get(*registry, "missing");
	EXPECT_EQ(missing.state, ModelState::Error);
	EXPECT_NE(missing.error.find("missing"), std::string::npos) << missing.error;
	const Error loadErrors = registry->LoadErrors();
	EXPECT_EQ(loadErrors.code(), errLogic) << loadErrors.what();
	EXPECT_NE(loadErrors.whatStr().find("'missing': " + missing.error), std::string::npos) << loadErrors.what();
	EXPECT_TRUE(registry->Delete("missing", RdxContext()).ok());
	EXPECT_TRUE(registry->LoadErrors().ok()) << "the failed model is deleted";
}

// The startup computes the checksum of the container again from the files of the generation. A model with a changed, shortened or missing
// file, or with a record that lists no files, is in the Error state and can be deleted.
TEST_F(ModelRegistryTest, ChangedFilesPutTheModelIntoTheErrorState) {
	std::map<std::string, uint64_t> generations;
	{
		auto registry = open();
		for (const auto name : {"flipped", "shortened", "missing", "unlisted", "untouched"}) {
			ASSERT_TRUE(put(*registry, name, stubContainer("good")).ok()) << name;
			generations[name] = get(*registry, name).record.generation;
		}
	}
	const auto file = [&](const std::string& model, std::string_view name) {
		return fs::JoinPath(modelsDir(), model, "gen-" + std::to_string(generations[model]), std::string(name));
	};
	{
		// The stub does not read model.onnx, so only the check of the checksum notices this change.
		std::fstream onnx(file("flipped", "model.onnx"), std::ios::in | std::ios::out | std::ios::binary);
		ASSERT_TRUE(onnx.is_open());
		onnx.seekg(100);
		const char byte = char(onnx.get());
		onnx.seekp(100);
		onnx.put(char(byte ^ 1));
	}
	std::filesystem::resize_file(file("shortened", "tokenizer.json"), 255);
	ASSERT_TRUE(std::filesystem::remove(file("missing", "tokenizer.json")));
	editRecord("db", "unlisted", R"("files":[)", R"("filez":[)");

	auto registry = open();
	const std::vector<std::pair<std::string, std::string>> reasons = {
		{"flipped", "the files of generation " + std::to_string(generations["flipped"]) + " have changed"},
		{"shortened", "has 255 bytes, the table of contents declares 256"},
		{"missing", "Unable to read"},
		{"unlisted", "the field 'files' must be a non-empty array"},
	};
	for (const auto& [name, reason] : reasons) {
		const auto model = get(*registry, name);
		EXPECT_EQ(model.state, ModelState::Error) << name;
		EXPECT_NE(model.error.find(reason), std::string::npos) << model.error;
		EXPECT_TRUE(registry->Delete(name, RdxContext()).ok()) << name;
	}
	EXPECT_EQ(get(*registry, "untouched").state, ModelState::Loaded);
	EXPECT_TRUE(encodeByName(*registry, "untouched").ok());
}

TEST_F(ModelRegistryTest, GarbageIsCollectedAtStartup) {
	auto registry = open();
	ASSERT_TRUE(put(*registry, "m", stubContainer("good")).ok());
	registry->Shutdown();
	// What interrupted operations leave behind.
	ASSERT_EQ(fs::MkDirAll(fs::JoinPath(modelsDir(), "m", "gen-99")), 0);
	ASSERT_GE(fs::WriteFile(fs::JoinPath(modelsDir(), "m", "stray.file"), "x"), 0);
	ASSERT_EQ(fs::MkDirAll(fs::JoinPath(tmpDir(), "put-0123456789abcdef")), 0);
	ASSERT_GE(fs::WriteFile(fs::JoinPath(tmpDir(), "put-0123456789abcdef", "model.onnx"), "partial"), 0);
	ASSERT_EQ(fs::MkDirAll(fs::JoinPath(modelsDir(), "orphan", "gen-3")), 0);
	// Not created by the registry, so the registry keeps it.
	ASSERT_EQ(fs::MkDirAll(fs::JoinPath(modelsDir(), "Foreign.Dir")), 0);

	registry = open();
	EXPECT_EQ(listDir(fs::JoinPath(modelsDir(), "m")), std::vector<std::string>{"gen-1"});
	EXPECT_TRUE(listDir(tmpDir()).empty());
	EXPECT_FALSE(pathExists(fs::JoinPath(modelsDir(), "orphan")));
	EXPECT_TRUE(pathExists(fs::JoinPath(modelsDir(), "Foreign.Dir")));
	EXPECT_TRUE(encodeByName(*registry, "m").ok());
}

// The commit record of a PUT is the last record of the journal of the KV registry. The engine drops it when a byte in it is damaged or a
// crash cut it short: the startup goes on without the model, and garbage collection removes its directory.
TEST_F(ModelRegistryTest, DamagedJournalOfTheRegistryLosesTheModel) {
	for (const auto type : reindexer::datastorage::StorageFactory::getAvailableTypes()) {
		const std::string kind = type == StorageType::RocksDB ? "rocksdb" : "leveldb";
		for (const bool damaged : {true, false}) {
			const std::string db = kind + (damaged ? "-damaged" : "-cut");
			SCOPED_TRACE(db);
			{
				auto registry = std::make_shared<ModelRegistry>(EmbeddingRuntimeConfig{});
				ASSERT_TRUE(registry->EnableStorage(dbPath(db), type).ok());
				ASSERT_TRUE(put(*registry, "m", stubContainer("good")).ok());
			}
			std::string journal;
			for (const auto& entry : std::filesystem::directory_iterator(fs::JoinPath(modelsDir(db), "registry." + kind))) {
				if (entry.path().extension() == ".log" && entry.path().string() > journal) {
					journal = entry.path().string();
				}
			}
			ASSERT_FALSE(journal.empty());
			if (damaged) {
				std::fstream file(journal, std::ios::in | std::ios::out | std::ios::binary);
				file.seekg(-1, std::ios::end);
				const char last = char(file.get());
				file.seekp(-1, std::ios::end);
				file.put(char(~last));
				ASSERT_TRUE(file.good());
			} else {
				std::filesystem::resize_file(journal, std::filesystem::file_size(journal) - 5);
			}

			auto registry = std::make_shared<ModelRegistry>(EmbeddingRuntimeConfig{});
			const auto err = registry->EnableStorage(dbPath(db), type);
			EXPECT_TRUE(err.ok()) << err.what();
			EXPECT_FALSE(has(*registry, "m"));
			EXPECT_FALSE(pathExists(fs::JoinPath(modelsDir(db), "m")));
		}
	}
}

// A scan that ends early with no error in the status of the cursor: the models that it missed keep their files, and the startup fails.
TEST_F(ModelRegistryTest, IncompleteScanOfTheRegistryRemovesNothing) {
	{
		auto registry = open();
		ASSERT_TRUE(put(*registry, "a", stubContainer("good")).ok());
		ASSERT_TRUE(put(*registry, "b", stubContainer("good")).ok());
	}
	TestFaults faults;
	size_t records = 0;
	faults.handler = [&records](FaultInjector::Point point) {
		// The scan ends at the second record.
		if (point == FaultInjector::Point::RegistryScan && ++records > 1) {
			return Error(errLogic, "a read error of the storage");
		}
		return Error();
	};
	{
		auto registry = std::make_shared<ModelRegistry>(EmbeddingRuntimeConfig{}, withFaults(&faults));
		const auto err = registry->EnableStorage(dbPath(), StorageType::LevelDB);
		EXPECT_EQ(err.code(), errLogic) << err.what();
		EXPECT_NE(err.whatStr().find("model 'b' was not read"), std::string::npos) << err.what();
	}
	EXPECT_FALSE(listDir(fs::JoinPath(modelsDir(), "a")).empty());
	EXPECT_FALSE(listDir(fs::JoinPath(modelsDir(), "b")).empty());

	auto registry = open();
	EXPECT_TRUE(encodeByName(*registry, "a").ok());
	EXPECT_TRUE(encodeByName(*registry, "b").ok());
}

// A read error that the cursor reports only in its status: the startup fails before garbage collection, and every file stays.
TEST_F(ModelRegistryTest, ReadErrorInTheScanOfTheRegistryRemovesNothing) {
	{
		auto registry = open();
		ASSERT_TRUE(put(*registry, "m", stubContainer("good")).ok());
		ASSERT_TRUE(put(*registry, "m", stubContainer("good_v2")).ok());
	}
	const auto generations = listDir(fs::JoinPath(modelsDir(), "m"));
	ASSERT_NE(std::find(generations.begin(), generations.end(), "gen-2"), generations.end());
	const auto pendingUpload = fs::JoinPath(tmpDir(), "upload.container");
	ASSERT_GE(fs::WriteFile(pendingUpload, "partial"), 0);
	TestFaults faults;
	faults.handler = [](FaultInjector::Point point) {
		return point == FaultInjector::Point::RegistryScanStatus ? Error(errLogic, "a read error of the storage") : Error();
	};
	{
		auto registry = std::make_shared<ModelRegistry>(EmbeddingRuntimeConfig{}, withFaults(&faults));
		const auto err = registry->EnableStorage(dbPath(), StorageType::LevelDB);
		EXPECT_EQ(err.code(), errLogic) << err.what();
		EXPECT_NE(err.whatStr().find("a read error of the storage"), std::string::npos) << err.what();
	}
	EXPECT_EQ(listDir(fs::JoinPath(modelsDir(), "m")), generations);
	EXPECT_FALSE(listDir(fs::JoinPath(modelsDir(), "m", "gen-2")).empty());
	EXPECT_TRUE(pathExists(pendingUpload));

	auto registry = open();
	EXPECT_FALSE(pathExists(pendingUpload));
	EXPECT_EQ(get(*registry, "m").record.generation, 2u);
	EXPECT_TRUE(encodeByName(*registry, "m").ok());
}

// A record with a pooling that this Reindexer does not know cannot be loaded, but the model stays visible and deletable.
TEST_F(ModelRegistryTest, RecordWithAnUnknownPoolingLeavesTheModelDeletable) {
	{
		auto registry = open();
		ASSERT_TRUE(put(*registry, "m", stubContainer("good")).ok());
	}
	editRecord("db", "m", R"("pooling":"mean")", R"("pooling":"sum")");
	auto registry = open();
	const auto model = get(*registry, "m");
	EXPECT_EQ(model.state, ModelState::Error);
	EXPECT_NE(model.error.find("'pooling' has the unknown value 'sum'"), std::string::npos) << model.error;
	ASSERT_TRUE(registry->Delete("m", RdxContext()).ok());
	EXPECT_TRUE(list(*registry).empty());
	EXPECT_FALSE(pathExists(fs::JoinPath(modelsDir(), "m")));
}

// A PUT of the name of a model in the Error state replaces it with a loaded model. The generations of an unreadable record are unknown
// until then, so the old one stays on disk until the next start.
TEST_F(ModelRegistryTest, PutReplacesAModelInTheErrorState) {
	for (const bool unreadable : {true, false}) {
		const std::string db = unreadable ? "unreadable" : "missing";
		SCOPED_TRACE(db);
		{
			auto registry = open(db);
			ASSERT_TRUE(put(*registry, "m", stubContainer("good")).ok());
		}
		if (unreadable) {
			editRecord(db, "m", R"("pooling":"mean")", R"("pooling":"sum")");
		} else {
			ASSERT_EQ(fs::RmDirAll(fs::JoinPath(modelsDir(db), "m", "gen-1")), 0);
		}
		{
			auto registry = open(db);
			ASSERT_EQ(get(*registry, "m").state, ModelState::Error);
			ASSERT_TRUE(put(*registry, "m", stubContainer("good")).ok());
			const auto model = get(*registry, "m");
			EXPECT_EQ(model.state, ModelState::Loaded);
			EXPECT_EQ(model.record.generation, 2u);
			EXPECT_TRUE(encodeByName(*registry, "m").ok());
			EXPECT_EQ(listDir(fs::JoinPath(modelsDir(db), "m")),
					  unreadable ? (std::vector<std::string>{"gen-1", "gen-2"}) : std::vector<std::string>{"gen-2"});
		}
		auto registry = open(db);
		EXPECT_EQ(get(*registry, "m").state, ModelState::Loaded);
		EXPECT_EQ(listDir(fs::JoinPath(modelsDir(db), "m")), std::vector<std::string>{"gen-2"});
	}
}

// A KV registry of a newer version is not opened. Every call then reports the reason instead of an empty list or a missing model.
TEST_F(ModelRegistryTest, UnavailableRegistryReportsItsReason) {
	{
		auto registry = open();
		ASSERT_TRUE(put(*registry, "m", stubContainer("good")).ok());
	}
	{
		std::unique_ptr<reindexer::datastorage::IDataStorage> kv(reindexer::datastorage::StorageFactory::create(StorageType::LevelDB));
		ASSERT_TRUE(kv->Open(fs::JoinPath(modelsDir(), "registry.leveldb"), StorageOpts()).ok());
		ASSERT_TRUE(kv->Write(StorageOpts().Sync(), "version", "2").ok());
	}
	auto registry = std::make_shared<ModelRegistry>(EmbeddingRuntimeConfig{});
	const auto err = registry->EnableStorage(dbPath(), StorageType::LevelDB);
	ASSERT_FALSE(err.ok());
	EXPECT_NE(err.whatStr().find("version '2'"), std::string::npos) << err.what();
	std::vector<ModelStatus> models;
	EXPECT_EQ(registry->List(models).whatStr(), err.whatStr());
	InferenceLease lease;
	EXPECT_EQ(registry->Acquire("m", InferencePurpose::Query, lease).whatStr(), err.whatStr());
	EXPECT_EQ(registry->Delete("m", RdxContext()).whatStr(), err.whatStr());
	EXPECT_EQ(registry->BeginPut("m", 1000, RdxContext()).Status().whatStr(), err.whatStr());
	EXPECT_EQ(registry->LoadErrors().whatStr(), err.whatStr()) << "the database has a model";
	EXPECT_EQ(listDir(fs::JoinPath(modelsDir(), "m")), std::vector<std::string>{"gen-1"});
}

// ---------------------------------------------------------------- crashes, KV and disk failures

TEST_F(ModelRegistryTest, CrashBeforeAndAfterTheCommitOfPut) {
	TestFaults faults;
	faults.handler = [this](FaultInjector::Point point) {
		if (point == FaultInjector::Point::PutBeforeCommit) {
			snapshot("before");
		} else if (point == FaultInjector::Point::PutAfterCommit) {
			snapshot("after");
		}
		return Error();
	};
	auto registry = open("db", {}, withFaults(&faults));
	ASSERT_TRUE(put(*registry, "m", stubContainer("good")).ok());
	const auto oldChecksum = get(*registry, "m").record.checksum;
	std::ignore = fs::RmDirAll(dbPath("before"));
	std::ignore = fs::RmDirAll(dbPath("after"));
	ASSERT_TRUE(put(*registry, "m", stubContainer("good_v2")).ok());
	registry->Shutdown();

	// Before the commit the old generation is in force, and the new one is garbage.
	auto before = open("before");
	auto model = get(*before, "m");
	EXPECT_EQ(model.record.checksum, oldChecksum);
	EXPECT_EQ(model.state, ModelState::Loaded);
	EXPECT_EQ(listDir(fs::JoinPath(modelsDir("before"), "m")), std::vector<std::string>{"gen-1"});
	before->Shutdown();

	// After the commit the new one is, with no silent return to the old model.
	auto after = open("after");
	model = get(*after, "m");
	EXPECT_EQ(model.record.generation, 2u);
	EXPECT_EQ(model.state, ModelState::Loaded);
	EXPECT_EQ(listDir(fs::JoinPath(modelsDir("after"), "m")), std::vector<std::string>{"gen-2"});
}

TEST_F(ModelRegistryTest, CrashBetweenTheKeyAndTheDirectoryOfDelete) {
	TestFaults faults;
	faults.handler = [this](FaultInjector::Point point) {
		if (point == FaultInjector::Point::DeleteAfterCommit) {
			snapshot("crashed");
		}
		return Error();
	};
	auto registry = open("db", {}, withFaults(&faults));
	ASSERT_TRUE(put(*registry, "m", stubContainer("good")).ok());
	ASSERT_TRUE(registry->Delete("m", RdxContext()).ok());
	registry->Shutdown();

	ASSERT_TRUE(pathExists(fs::JoinPath(modelsDir("crashed"), "m", "gen-1"))) << "the snapshot was not taken";
	auto crashed = open("crashed");
	EXPECT_TRUE(list(*crashed).empty());
	EXPECT_FALSE(pathExists(fs::JoinPath(modelsDir("crashed"), "m")));
}

TEST_F(ModelRegistryTest, KvFailureInDeleteChangesNothing) {
	TestFaults faults;
	faults.handler = [](FaultInjector::Point point) {
		return point == FaultInjector::Point::DeleteCommit ? Error(errLogic, "simulated KV failure") : Error();
	};
	auto registry = open("db", {}, withFaults(&faults));
	ASSERT_TRUE(put(*registry, "m", stubContainer("good")).ok());
	const auto err = registry->Delete("m", RdxContext());
	ASSERT_FALSE(err.ok());
	EXPECT_NE(err.whatStr().find("simulated KV failure"), std::string::npos);
	EXPECT_EQ(get(*registry, "m").state, ModelState::Loaded);
	EXPECT_TRUE(encodeByName(*registry, "m").ok());
	faults.handler = nullptr;
	registry->Shutdown();
	registry = open();
	EXPECT_TRUE(encodeByName(*registry, "m").ok());
}

TEST_F(ModelRegistryTest, FailureBeforeTheCommitOfPutIsUndone) {
	TestFaults faults;
	auto registry = open("db", {}, withFaults(&faults));
	ASSERT_TRUE(put(*registry, "m", stubContainer("good")).ok());
	faults.handler = [](FaultInjector::Point point) {
		return point == FaultInjector::Point::PutPrepareNode ? Error(errSystem, "simulated failure") : Error();
	};
	const auto err = put(*registry, "m", stubContainer("good_v2"));
	ASSERT_FALSE(err.ok());
	EXPECT_NE(err.whatStr().find("simulated failure"), std::string::npos);
	EXPECT_EQ(get(*registry, "m").record.generation, 1u);
	EXPECT_TRUE(encodeByName(*registry, "m").ok());
	EXPECT_EQ(listDir(fs::JoinPath(modelsDir(), "m")), std::vector<std::string>{"gen-1"});
	EXPECT_TRUE(listDir(tmpDir()).empty());
	faults.handler = nullptr;
	registry->Shutdown();
	registry = open();
	EXPECT_EQ(get(*registry, "m").record.generation, 1u);
}

// A failed commit write may still be in the journal, so the new generation stays until the next start. That start keeps the generation
// that the KV registry names: the old one when the write was lost, the new one when the journal kept the record.
TEST_F(ModelRegistryTest, FailedCommitWriteOfAReplacementKeepsBothGenerations) {
	for (const auto failing : {FaultInjector::Point::PutCommit, FaultInjector::Point::PutCommitSync}) {
		const bool kept = failing == FaultInjector::Point::PutCommitSync;
		SCOPED_TRACE(kept ? "the journal kept the record" : "the write was lost");
		std::ignore = fs::RmDirAll(dbPath());
		TestFaults faults;
		auto registry = open("db", {}, withFaults(&faults));
		ASSERT_TRUE(put(*registry, "m", stubContainer("good")).ok());
		faults.handler = [failing](FaultInjector::Point point) {
			return point == failing ? Error(errSystem, "simulated failure") : Error();
		};
		const auto err = put(*registry, "m", stubContainer("good_v2"));
		ASSERT_FALSE(err.ok());
		EXPECT_NE(err.whatStr().find("simulated failure"), std::string::npos) << err.what();
		EXPECT_EQ(get(*registry, "m").record.generation, 1u) << "the old model works until the restart";
		EXPECT_TRUE(encodeByName(*registry, "m").ok());
		EXPECT_EQ(listDir(fs::JoinPath(modelsDir(), "m")), (std::vector<std::string>{"gen-1", "gen-2"}));
		EXPECT_TRUE(listDir(tmpDir()).empty());
		faults.handler = nullptr;
		registry->Shutdown();

		registry = open();
		const auto model = get(*registry, "m");
		EXPECT_EQ(model.state, ModelState::Loaded);
		EXPECT_EQ(model.record.generation, kept ? 2u : 1u);
		EXPECT_EQ(model.record.dimension, kept ? 8u : 4u);
		EXPECT_TRUE(encodeByName(*registry, "m").ok());
		EXPECT_EQ(listDir(fs::JoinPath(modelsDir(), "m")), std::vector<std::string>{kept ? "gen-2" : "gen-1"});
		registry->Shutdown();
	}
}

// A failed commit write keeps the directory of a new model. The next start loads the model if the KV registry has its record, and
// removes the directory otherwise.
TEST_F(ModelRegistryTest, FailedCommitWriteOfANewModelKeepsItsDirectory) {
	for (const auto failing : {FaultInjector::Point::PutCommit, FaultInjector::Point::PutCommitSync}) {
		const bool kept = failing == FaultInjector::Point::PutCommitSync;
		SCOPED_TRACE(kept ? "the journal kept the record" : "the write was lost");
		std::ignore = fs::RmDirAll(dbPath());
		TestFaults faults;
		faults.handler = [failing](FaultInjector::Point point) {
			return point == failing ? Error(errSystem, "simulated failure") : Error();
		};
		auto registry = open("db", {}, withFaults(&faults));
		ASSERT_FALSE(put(*registry, "m", stubContainer("good")).ok());
		EXPECT_TRUE(list(*registry).empty());
		EXPECT_EQ(listDir(fs::JoinPath(modelsDir(), "m")), std::vector<std::string>{"gen-1"});
		faults.handler = nullptr;
		registry->Shutdown();

		registry = open();
		EXPECT_EQ(has(*registry, "m"), kept);
		EXPECT_EQ(pathExists(fs::JoinPath(modelsDir(), "m")), kept);
		if (kept) {
			EXPECT_EQ(get(*registry, "m").state, ModelState::Loaded);
			EXPECT_TRUE(encodeByName(*registry, "m").ok());
		}
		registry->Shutdown();
	}
}

[[nodiscard]] bool allocationsAreTracked() {
#if REINDEX_WITH_GPERFTOOLS
	return reindexer::alloc_ext::TCMallocIsAvailable() && reindexer::alloc_ext::TCMallocHooksAreAvailable();
#else
	return false;
#endif
}

// After the commit nothing can fail, because the node is allocated in advance and the publication only moves pointers.
TEST_F(ModelRegistryTest, PublicationAfterTheCommitDoesNotAllocate) {
	if (!allocationsAreTracked()) {
		GTEST_SKIP() << "tcmalloc hooks are not available in this build, so the allocations cannot be counted";
	}
	allocdebug_init();
	size_t atBegin = 0;
	std::optional<size_t> allocated;
	TestFaults faults;
	faults.handler = [&](FaultInjector::Point point) {
		if (point == FaultInjector::Point::PutPublishBegin) {
			atBegin = get_alloc_cnt_total();
		} else if (point == FaultInjector::Point::PutPublishEnd) {
			allocated = get_alloc_cnt_total() - atBegin;
		}
		return Error();
	};
	auto registry = open("db", {}, withFaults(&faults));
	for (const auto container : {"good", "good_v2"}) {
		SCOPED_TRACE(container);
		allocated.reset();
		// The first upload inserts a node, the second swaps the entry of an existing one.
		ASSERT_TRUE(put(*registry, "m", stubContainer(container)).ok());
		ASSERT_TRUE(allocated.has_value()) << "the publication window was not reached";
		EXPECT_EQ(allocated.value_or(std::numeric_limits<size_t>::max()), 0u);
	}
}

TEST_F(ModelRegistryTest, DirectoryRemovalIsBestEffort) {
	TestFaults faults;
	faults.handler = [](FaultInjector::Point point) {
		return point == FaultInjector::Point::DeleteRemoveDirectory || point == FaultInjector::Point::PutRemoveOldGeneration
				   ? Error(errSystem, "simulated RmDirAll failure")
				   : Error();
	};
	auto registry = open("db", {}, withFaults(&faults));
	ASSERT_TRUE(put(*registry, "m", stubContainer("good")).ok());
	ASSERT_TRUE(put(*registry, "m", stubContainer("good_v2")).ok()) << "a replacement succeeds when the old generation cannot be removed";
	EXPECT_EQ(listDir(fs::JoinPath(modelsDir(), "m")), (std::vector<std::string>{"gen-1", "gen-2"}));
	ASSERT_TRUE(registry->Delete("m", RdxContext()).ok()) << "the commit is done, so the failure only goes to the log";
	EXPECT_TRUE(list(*registry).empty());
	EXPECT_TRUE(pathExists(fs::JoinPath(modelsDir(), "m")));
	faults.handler = nullptr;
	registry->Shutdown();
	registry = open();
	EXPECT_TRUE(list(*registry).empty());
	EXPECT_FALSE(pathExists(fs::JoinPath(modelsDir(), "m"))) << "the orphan is removed at the next start";
}

// ---------------------------------------------------------------- concurrency

// The rounds start when every reader has encoded once, so DELETE and the replacements race with the inference.
TEST_F(ModelRegistryTest, InferenceRacesWithDeleteAndReplacement) {
	auto registry = open();
	ASSERT_TRUE(put(*registry, "m", stubContainer("good")).ok());
	std::atomic<bool> stop = false;
	std::atomic<size_t> started = 0;
	constexpr size_t kReaders = 4;
	std::vector<std::thread> readers;
	readers.reserve(kReaders);
	auto joinReaders = reindexer::MakeScopeGuard([&] {
		stop = true;
		for (auto& t : readers) {
			t.join();
		}
	});
	for (size_t i = 0; i < kReaders; ++i) {
		readers.emplace_back([&] {
			bool first = true;
			while (!stop.load()) {
				InferenceLease lease;
				if (const auto err = registry->Acquire("m", InferencePurpose::Passage, lease); err.ok()) {
					EXPECT_TRUE(encode(lease).ok());
					if (first) {
						first = false;
						++started;
					}
				} else {
					EXPECT_EQ(err.code(), errNotFound) << err.what();
				}
				std::vector<ModelStatus> models;
				EXPECT_TRUE(registry->List(models).ok());
			}
		});
	}
	const auto limit = std::chrono::steady_clock::now() + kWaitLimit;
	while (started.load() < kReaders && std::chrono::steady_clock::now() < limit) {
		std::this_thread::sleep_for(1ms);
	}
	ASSERT_EQ(started.load(), kReaders) << "not every reader has encoded";
	for (int round = 0; round < 6; ++round) {
		ASSERT_TRUE(put(*registry, "m", stubContainer(round % 2 ? "good" : "good_v2")).ok());
		ASSERT_TRUE(registry->Delete("m", RdxContext()).ok());
		ASSERT_TRUE(put(*registry, "m", stubContainer("good")).ok());
	}
}

// An upload held right before its commit, after the model load, does not delay operations on other names.
TEST_F(ModelRegistryTest, OperationsOnDifferentNamesDoNotBlockEachOther) {
	Hold hold;
	std::atomic<bool> holding = true;
	TestFaults faults;
	faults.handler = [&](FaultInjector::Point point) {
		if (point == FaultInjector::Point::PutBeforeCommit && holding.exchange(false)) {
			hold.Wait();
		}
		return Error();
	};
	auto registry = open("db", {}, withFaults(&faults));
	auto slow = std::async(std::launch::async, [&] { return put(*registry, "slow", stubContainer("good")); });
	ASSERT_TRUE(hold.WaitReached()) << "the upload did not reach the commit";
	auto others = std::async(std::launch::async, [&] {
		EXPECT_TRUE(put(*registry, "fast", stubContainer("good")).ok());
		EXPECT_TRUE(encodeByName(*registry, "fast").ok());
		std::vector<ModelStatus> models;
		EXPECT_TRUE(registry->List(models).ok());
		EXPECT_TRUE(registry->Delete("fast", RdxContext()).ok());
	});
	const bool finished = others.wait_for(kWaitLimit) == std::future_status::ready;
	EXPECT_TRUE(finished) << "an operation on another name waited for the held upload";
	hold.Release();
	others.wait();
	EXPECT_TRUE(slow.get().ok());
	EXPECT_TRUE(encodeByName(*registry, "slow").ok());
}

// ---------------------------------------------------------------- memory accounting

TEST_F(ModelRegistryTest, MemoryUsageIsTheSumOfTheModels) {
	auto registry = open();
	ASSERT_TRUE(put(*registry, "a", stubContainer("good")).ok());
	ASSERT_TRUE(put(*registry, "b", stubContainer("good_v2")).ok());
	// A large number is accounted, never refused.
	EXPECT_EQ(registry->MemoryUsage(), kGoodMemory + kGoodV2Memory);
	EXPECT_EQ(get(*registry, "a").memoryUsageBytes, kGoodMemory);
	ASSERT_TRUE(registry->Delete("b", RdxContext()).ok());
	EXPECT_EQ(registry->MemoryUsage(), kGoodMemory);
}

// ---------------------------------------------------------------- shutdown and the lifetime of sessions and leases

// A session keeps the registry alive until it ends. A lease keeps its model working after Shutdown() and after the registry is destroyed.
TEST_F(ModelRegistryTest, SessionAndLeaseOutliveTheirDatabase) {
	auto registry = open();
	ASSERT_TRUE(put(*registry, "m", stubContainer("good")).ok());
	const std::string bytes = readFile(stubContainer("good_v2"));
	PutSession session = registry->BeginPut("m", bytes.size(), RdxContext());
	ASSERT_TRUE(session.Status().ok());
	ASSERT_TRUE(send(session, bytes.substr(0, 300)).ok());
	InferenceLease lease;
	ASSERT_TRUE(registry->Acquire("m", InferencePurpose::Query, lease).ok());
	registry->Shutdown();
	EXPECT_TRUE(encode(lease).ok()) << "the lease keeps the model after Shutdown";

	std::weak_ptr<ModelRegistry> weak = registry;
	registry.reset();
	EXPECT_FALSE(weak.expired()) << "the session keeps the registry";
	session.Abort();
	EXPECT_TRUE(weak.expired());
	EXPECT_TRUE(encode(lease).ok()) << "and after the registry is destroyed";
	EXPECT_EQ(lease.Generation(), 1u);
	lease.Release();
}

// After Shutdown() the operations that change the registry fail with errTerminated, List() gives nothing, and Acquire() finds nothing.
TEST_F(ModelRegistryTest, OperationsAfterShutdown) {
	auto registry = open();
	ASSERT_TRUE(put(*registry, "m", stubContainer("good")).ok());
	registry->Shutdown();
	EXPECT_EQ(begin(*registry, "n", stubContainer("good")).Status().code(), errTerminated);
	EXPECT_EQ(registry->Delete("m", RdxContext()).code(), errTerminated);
	InferenceLease lease;
	EXPECT_EQ(registry->Acquire("m", InferencePurpose::Query, lease).code(), errNotFound);
	EXPECT_TRUE(list(*registry).empty());
	EXPECT_EQ(registry->MemoryUsage(), 0u);
	registry->Shutdown();
}

// Shutdown() closes the gate before it waits, so a BeginPut() of the name that the running operation holds gets errConflict before that
// and errTerminated after it. A Shutdown() that does not wait for the operation then returns within 100 ms.
void expectShutdownWaits(ModelRegistry& registry, std::string_view name, const std::atomic<bool>& closed, std::string_view operation) {
	const auto deadline = std::chrono::steady_clock::now() + kWaitLimit;
	Error probe;
	for (;;) {
		probe = registry.BeginPut(name, 1024, RdxContext()).Status();
		if (probe.code() == errTerminated || std::chrono::steady_clock::now() >= deadline) {
			break;
		}
		std::this_thread::sleep_for(1ms);
	}
	EXPECT_EQ(probe.code(), errTerminated) << probe.what();
	const auto until = std::chrono::steady_clock::now() + 100ms;
	while (!closed.load() && std::chrono::steady_clock::now() < until) {
		std::this_thread::sleep_for(1ms);
	}
	EXPECT_FALSE(closed.load()) << "Shutdown returned while " << operation;
}

// A Finish() that runs when the database is closed ends before Shutdown() returns.
TEST_F(ModelRegistryTest, ShutdownWaitsForARunningFinish) {
	Hold hold;
	TestFaults faults;
	faults.handler = [&](FaultInjector::Point point) {
		if (point == FaultInjector::Point::PutBeforeCommit) {
			hold.Wait();
		}
		return Error();
	};
	auto registry = open("db", {}, withFaults(&faults));
	Error finishErr;
	std::thread uploader([&] { finishErr = put(*registry, "m", stubContainer("good")); });
	EXPECT_TRUE(hold.WaitReached()) << "the upload did not reach the commit";
	std::atomic<bool> closed = false;
	std::thread closer([&] {
		registry->Shutdown();
		closed = true;
	});
	expectShutdownWaits(*registry, "m", closed, "Finish was running");
	hold.Release();
	uploader.join();
	closer.join();
	EXPECT_EQ(finishErr.code(), errTerminated) << finishErr.what();
	EXPECT_FALSE(pathExists(fs::JoinPath(modelsDir(), "m"))) << "the upload is undone before Shutdown returns";
	EXPECT_TRUE(listDir(tmpDir()).empty());
}

// The same for DELETE: once its commit is done, Shutdown waits until it has removed the files of the model.
TEST_F(ModelRegistryTest, ShutdownWaitsForTheFilesOfADeletedModel) {
	TestFaults faults;
	auto registry = open("db", {}, withFaults(&faults));
	ASSERT_TRUE(put(*registry, "m", stubContainer("good")).ok());
	Hold hold;
	faults.handler = [&](FaultInjector::Point point) {
		if (point == FaultInjector::Point::DeleteRemoveDirectory) {
			hold.Wait();
		}
		return Error();
	};
	Error deleteErr;
	std::thread deleter([&] { deleteErr = registry->Delete("m", RdxContext()); });
	EXPECT_TRUE(hold.WaitReached()) << "the DELETE did not reach the removal";
	std::atomic<bool> closed = false;
	std::thread closer([&] {
		registry->Shutdown();
		closed = true;
	});
	expectShutdownWaits(*registry, "m", closed, "DELETE was removing the files");
	hold.Release();
	deleter.join();
	closer.join();
	EXPECT_TRUE(deleteErr.ok()) << deleteErr.what();
	EXPECT_FALSE(pathExists(fs::JoinPath(modelsDir(), "m")));
}

// Shutdown() does not wait for an idle session. The session then gets errTerminated, commits nothing even with the whole body, and leaves
// its upload directory to the next start.
TEST_F(ModelRegistryTest, ShutdownLeavesIdleSessionsToTheDatabase) {
	auto registry = open();
	const std::string bytes = readFile(stubContainer("good"));
	PutSession session = registry->BeginPut("m", bytes.size(), RdxContext());
	ASSERT_TRUE(session.Status().ok());
	ASSERT_TRUE(send(session, bytes).ok());
	const auto uploads = listDir(tmpDir());
	ASSERT_EQ(uploads.size(), 1u);

	registry->Shutdown();
	EXPECT_TRUE(session.IsActive());
	EXPECT_EQ(listDir(tmpDir()), uploads);
	EXPECT_EQ(session.Append({"x", 1}).code(), errTerminated);
	// The closed session is not a failed one: Finish gets the same answer as Append.
	EXPECT_EQ(session.Finish().code(), errTerminated);
	EXPECT_FALSE(session.IsActive());
	EXPECT_EQ(listDir(tmpDir()), uploads) << "the closed session removed a directory of the database";
	registry = open();
	EXPECT_TRUE(listDir(tmpDir()).empty());
	EXPECT_TRUE(list(*registry).empty());
	EXPECT_FALSE(pathExists(fs::JoinPath(modelsDir(), "m")));
}

// Shutdown() waits for a running BeginPut(), held here in the query of the free disk space.
TEST_F(ModelRegistryTest, ShutdownWaitsForABeginPutInProgress) {
	Hold hold;
	ModelRegistry::Dependencies deps;
	deps.freeDiskSpace = [&](uint64_t& available) {
		hold.Wait();
		available = uint64_t(1) << 30;
		return Error();
	};
	auto registry = open("db", {}, std::move(deps));
	const std::string bytes = readFile(stubContainer("good"));
	auto upload = std::async(std::launch::async, [&] {
		PutSession session = registry->BeginPut("m", bytes.size(), RdxContext());
		if (!session.Status().ok()) {
			return session.Status();
		}
		return send(session, bytes);
	});
	if (!hold.WaitReached()) {
		hold.Release();
		FAIL() << "BeginPut did not reach the query of the free space";
	}

	std::atomic<bool> closed = false;
	std::thread shutdown([&] {
		registry->Shutdown();
		closed = true;
	});
	expectShutdownWaits(*registry, "m", closed, "BeginPut was running");
	hold.Release();
	shutdown.join();
	EXPECT_EQ(upload.get().code(), errTerminated);
}

// ---------------------------------------------------------------- integration with Reindexer

class [[nodiscard]] ReindexerEmbeddersTest : public ModelRegistryTest {
protected:
	static Error put(reindexer::Reindexer& rx, std::string_view name, const std::string& containerPath) {
		const std::string bytes = readFile(containerPath);
		PutSession session = rx.BeginPutEmbedder(name, bytes.size());
		if (!session.Status().ok()) {
			return session.Status();
		}
		if (auto err = send(session, bytes); !err.ok()) {
			return err;
		}
		return session.Finish();
	}
	static std::vector<ModelStatus> list(reindexer::Reindexer& rx) {
		std::vector<ModelStatus> models;
		EXPECT_TRUE(rx.GetEmbedders(models).ok());
		return models;
	}
	// The rows of #activitystats as JSON.
	static std::vector<std::string> activities(reindexer::Reindexer& rx) {
		std::vector<std::string> rows;
		reindexer::QueryResults qr;
		const Error err = rx.ExecSQL("SELECT * FROM #activitystats", qr);
		EXPECT_TRUE(err.ok()) << err.what();
		for (auto& it : qr) {
			reindexer::WrSerializer ser;
			EXPECT_TRUE(it.GetJSON(ser, false).ok());
			rows.emplace_back(ser.Slice());
		}
		return rows;
	}
};

// From BeginPutEmbedder to the end of the session, #activitystats shows the upload with the client of the call that began it.
TEST_F(ReindexerEmbeddersTest, UploadIsVisibleInActivityStats) {
	reindexer::Reindexer rx;
	ASSERT_TRUE(rx.Connect("builtin://" + dbPath()).ok());
	const std::string bytes = readFile(stubContainer("good"));
	PutSession session = rx.WithActivityTracer("embedders_test", "").BeginPutEmbedder("m", bytes.size());
	ASSERT_TRUE(session.Status().ok()) << session.Status().what();
	ASSERT_TRUE(send(session, bytes.substr(0, 500)).ok());
	const auto rows = activities(rx);
	ASSERT_EQ(rows.size(), 1u);
	EXPECT_NE(rows[0].find(R"("query":"PUT EMBEDDER m")"), std::string::npos) << rows[0];
	EXPECT_NE(rows[0].find(R"("client":"embedders_test")"), std::string::npos) << rows[0];
	EXPECT_NE(rows[0].find(R"("state":"in_progress")"), std::string::npos) << rows[0];
	ASSERT_TRUE(send(session, bytes.substr(500)).ok());
	ASSERT_TRUE(session.Finish().ok());
	EXPECT_TRUE(activities(rx).empty()) << "a finished upload is shown";

	session = rx.WithActivityTracer("embedders_test", "").BeginPutEmbedder("n", bytes.size());
	ASSERT_TRUE(session.Status().ok()) << session.Status().what();
	EXPECT_EQ(activities(rx).size(), 1u);
	session.Abort();
	EXPECT_TRUE(activities(rx).empty()) << "an aborted upload is shown";

	// Like the calls of Reindexer, a session begun without an activity tracer is not shown.
	session = rx.BeginPutEmbedder("n", bytes.size());
	ASSERT_TRUE(session.Status().ok()) << session.Status().what();
	EXPECT_TRUE(activities(rx).empty());
	session.Abort();
}

// The timeout of BeginPutEmbedder applies to the body of the session, and a canceled request begins none.
TEST_F(ReindexerEmbeddersTest, SessionDeadlineThroughReindexer) {
	reindexer::Reindexer rx;
	ASSERT_TRUE(rx.Connect("builtin://" + dbPath()).ok());
	const std::string bytes = readFile(stubContainer("good"));
	PutSession session = rx.WithTimeout(1s).BeginPutEmbedder("m", bytes.size());
	ASSERT_TRUE(session.Status().ok()) << session.Status().what();
	// Nothing has to finish before the deadline: an empty piece is accepted until the deadline passes.
	Error err;
	for (const auto limit = std::chrono::steady_clock::now() + kWaitLimit; std::chrono::steady_clock::now() < limit;) {
		err = session.Append({});
		if (!err.ok()) {
			break;
		}
		std::this_thread::sleep_for(10ms);
	}
	EXPECT_EQ(err.code(), errTimeout) << err.what();
	session.Abort();
	EXPECT_TRUE(listDir(tmpDir()).empty());
	EXPECT_TRUE(list(rx).empty());

	ManualCancel cancel;
	cancel.canceled = true;
	EXPECT_EQ(rx.WithContext(&cancel).BeginPutEmbedder("m", bytes.size()).Status().code(), errCanceled);
	EXPECT_TRUE(put(rx, "m", stubContainer("good")).ok()) << "the name is free";
}

// By default a model that fails to load stops the database. With ConnectOpts::AllowEmbedderErrors() the database opens and the model
// is in the Error state, so it can be deleted.
TEST_F(ReindexerEmbeddersTest, EmbedderErrorsStopConnectByDefault) {
	{
		reindexer::Reindexer rx;
		ASSERT_TRUE(rx.Connect("builtin://" + dbPath()).ok()) << "no models yet";
		ASSERT_TRUE(put(rx, "good", stubContainer("good")).ok());
		ASSERT_TRUE(put(rx, "broken", stubContainer("good")).ok());
	}
	replaceModelFile("broken", "metadata.json",
					 readFile(std::string(REINDEXER_TESTS_DATA_PATH) + "/embedders/models/fail_load_oom/metadata.json"));
	{
		reindexer::Reindexer rx;
		const Error err = rx.Connect("builtin://" + dbPath());
		EXPECT_EQ(err.code(), errLogic) << err.what();
		EXPECT_NE(err.whatStr().find("'broken': "), std::string::npos) << err.what();
		EXPECT_EQ(err.whatStr().find("'good'"), std::string::npos) << err.what();
	}
	{
		reindexer::Reindexer rx;
		ASSERT_TRUE(rx.Connect("builtin://" + dbPath(), ConnectOpts().AllowEmbedderErrors()).ok());
		const auto models = list(rx);
		ASSERT_EQ(models.size(), 2u);
		EXPECT_EQ(models[0].name, "broken");
		EXPECT_EQ(models[0].state, ModelState::Error);
		EXPECT_EQ(models[1].state, ModelState::Loaded);
		ASSERT_TRUE(rx.DeleteEmbedder("broken").ok());
	}
	reindexer::Reindexer rx;
	EXPECT_TRUE(rx.Connect("builtin://" + dbPath()).ok());
	EXPECT_EQ(list(rx).size(), 1u);
}

// The server opens a database whose model fails to load only with startwitherrors. Without it, a client that may create the database
// gets the same refusal as the startup.
TEST_F(ReindexerEmbeddersTest, ServerOpensFailedModelsOnlyWithStartWithErrors) {
	{
		reindexer::Reindexer rx;
		ASSERT_TRUE(rx.Connect("builtin://" + dbPath()).ok());
		ASSERT_TRUE(put(rx, "broken", stubContainer("good")).ok());
	}
	replaceModelFile("broken", "metadata.json",
					 readFile(std::string(REINDEXER_TESTS_DATA_PATH) + "/embedders/models/fail_load_oom/metadata.json"));
	for (const bool startWithErrors : {false, true}) {
		SCOPED_TRACE(startWithErrors ? "startwitherrors" : "default");
		reindexer_server::ServerConfig config{false};
		config.StoragePath = root_;
		config.StartWithErrors = startWithErrors;
		reindexer_server::DBManager manager(config);
		ASSERT_TRUE(manager.Init().ok());
		reindexer_server::AuthContext auth;
		const Error err = manager.OpenDatabase("db", auth, true);
		if (!startWithErrors) {
			EXPECT_EQ(err.code(), errLogic) << err.what();
			EXPECT_NE(err.whatStr().find("'broken': "), std::string::npos) << err.what();
			EXPECT_TRUE(manager.EnumDatabases().empty());
			continue;
		}
		ASSERT_TRUE(err.ok()) << err.what();
		reindexer::Reindexer* db = nullptr;
		ASSERT_TRUE(auth.GetDB<reindexer_server::AuthContext::CalledFrom::Core>(reindexer_server::kRoleOwner, &db).ok());
		const auto models = list(*db);
		ASSERT_EQ(models.size(), 1u);
		EXPECT_EQ(models[0].state, ModelState::Error);
	}
}

// A failed registry stops Connect only in a database with models. Elsewhere the database opens, and the calls of the registry return
// the failure.
TEST_F(ReindexerEmbeddersTest, FailedRegistryStopsConnectOnlyWithModels) {
	const auto breakRegistry = [this](std::string_view db) {
		std::unique_ptr<reindexer::datastorage::IDataStorage> kv(reindexer::datastorage::StorageFactory::create(StorageType::LevelDB));
		ASSERT_TRUE(kv->Open(fs::JoinPath(modelsDir(db), "registry.leveldb"), StorageOpts()).ok());
		ASSERT_TRUE(kv->Write(StorageOpts().Sync(), "version", "2").ok());
	};
	{
		reindexer::Reindexer empty;
		ASSERT_TRUE(empty.Connect("builtin://" + dbPath("empty")).ok());
		reindexer::Reindexer withModel;
		ASSERT_TRUE(withModel.Connect("builtin://" + dbPath("with_model")).ok());
		ASSERT_TRUE(put(withModel, "m", stubContainer("good")).ok());
	}
	ASSERT_NO_FATAL_FAILURE(breakRegistry("empty"));
	ASSERT_NO_FATAL_FAILURE(breakRegistry("with_model"));

	reindexer::Reindexer empty;
	ASSERT_TRUE(empty.Connect("builtin://" + dbPath("empty")).ok());
	std::vector<ModelStatus> models;
	const Error err = empty.GetEmbedders(models);
	EXPECT_NE(err.whatStr().find("version '2'"), std::string::npos) << err.what();
	EXPECT_EQ(empty.BeginPutEmbedder("m", 1000).Status().whatStr(), err.whatStr());

	reindexer::Reindexer withModel;
	const Error connectErr = withModel.Connect("builtin://" + dbPath("with_model"));
	EXPECT_EQ(connectErr.code(), errLogic) << connectErr.what();
	EXPECT_NE(connectErr.whatStr().find("version '2'"), std::string::npos) << connectErr.what();
}

TEST_F(ReindexerEmbeddersTest, DatabaseWithoutStorageRefusesUploads) {
	reindexer::Reindexer rx;
	ASSERT_TRUE(rx.Connect("builtin://").ok());
	const PutSession session = rx.BeginPutEmbedder("m", 1000);
	const auto err = session.Status();
	EXPECT_EQ(err.code(), errParams);
	EXPECT_NE(err.whatStr().find("disk storage"), std::string::npos) << err.what();
	EXPECT_TRUE(list(rx).empty());
}

// The KV registry has the storage type of the database, also after a Connect without the type. Connect loads the models, and
// DeleteEmbedder removes them.
TEST_F(ReindexerEmbeddersTest, RegistryExtensionFollowsTheStorageType) {
	for (const auto type : reindexer::datastorage::StorageFactory::getAvailableTypes()) {
		const std::string name = reindexer::datastorage::StorageTypeToString(type);
		SCOPED_TRACE(name);
		const std::string path = dbPath(name);
		{
			reindexer::Reindexer rx;
			const auto opts = ConnectOpts().WithStorageType(type == StorageType::RocksDB ? kStorageTypeOptRocksDB : kStorageTypeOptLevelDB);
			ASSERT_TRUE(rx.Connect("builtin://" + path, opts).ok());
			ASSERT_TRUE(put(rx, "m", stubContainer("good")).ok());
		}
		EXPECT_TRUE(pathExists(fs::JoinPath(modelsDir(name), "registry." + name)));
		const std::string other = type == StorageType::RocksDB ? "registry.leveldb" : "registry.rocksdb";
		EXPECT_FALSE(pathExists(fs::JoinPath(modelsDir(name), other)));
		reindexer::Reindexer rx;
		ASSERT_TRUE(rx.Connect("builtin://" + path).ok());
		const auto models = list(rx);
		ASSERT_EQ(models.size(), 1u);
		EXPECT_EQ(models[0].state, ModelState::Loaded);
		EXPECT_TRUE(rx.DeleteEmbedder("m").ok());
		EXPECT_TRUE(list(rx).empty());
	}
}

// A second database opens at the path of a session that outlived the first one: its models load, and the old upload directory is
// removed. The old session gets errTerminated and does not touch the files of the second database.
TEST_F(ReindexerEmbeddersTest, SecondDatabaseOpensAtThePathOfALiveSession) {
	const std::string path = dbPath();
	const std::string bytes = readFile(stubContainer("good_v2"));
	const size_t header = headerSize(bytes);
	PutSession session;
	{
		reindexer::Reindexer rx;
		ASSERT_TRUE(rx.Connect("builtin://" + path).ok());
		ASSERT_TRUE(put(rx, "m", stubContainer("good")).ok());
		session = rx.BeginPutEmbedder("m", bytes.size());
		ASSERT_TRUE(session.Status().ok());
		// The table of contents creates the files of the upload.
		ASSERT_TRUE(session.Append({bytes.data(), header}).ok());
		EXPECT_EQ(listDir(tmpDir()).size(), 1u);
	}
	EXPECT_TRUE(session.IsActive());
	EXPECT_EQ(session.Append({bytes.data() + header, 100}).code(), errTerminated);

	reindexer::Reindexer rx;
	ASSERT_TRUE(rx.Connect("builtin://" + path).ok());
	const auto models = list(rx);
	ASSERT_EQ(models.size(), 1u);
	EXPECT_EQ(models[0].state, ModelState::Loaded) << models[0].error;
	EXPECT_EQ(models[0].record.generation, 1u);
	EXPECT_TRUE(listDir(tmpDir()).empty()) << "the garbage collection left the upload directory of the old session";

	// The name is free in the second database, and the end of the old session does not disturb an upload there.
	PutSession fresh = rx.BeginPutEmbedder("m", bytes.size());
	ASSERT_TRUE(fresh.Status().ok());
	const auto uploads = listDir(tmpDir());
	ASSERT_EQ(uploads.size(), 1u);
	EXPECT_EQ(session.Finish().code(), errTerminated);
	EXPECT_FALSE(session.IsActive());
	EXPECT_EQ(listDir(tmpDir()), uploads);
	ASSERT_TRUE(send(fresh, bytes).ok());
	ASSERT_TRUE(fresh.Finish().ok());
	EXPECT_EQ(list(rx).at(0).record.generation, 2u);
}

// DROP DATABASE and a new database at the same path under a session with the whole body. The new database uses gen-1 again, and the
// old session neither commits nor removes anything there.
TEST_F(ReindexerEmbeddersTest, DatabaseCreatedAgainUnderALiveSession) {
	const std::string path = dbPath();
	const std::string bytes = readFile(stubContainer("good_v2"));
	PutSession session;
	{
		reindexer::Reindexer rx;
		ASSERT_TRUE(rx.Connect("builtin://" + path).ok());
		session = rx.BeginPutEmbedder("m", bytes.size());
		ASSERT_TRUE(session.Status().ok());
		ASSERT_TRUE(send(session, bytes).ok());
	}
	// What DROP DATABASE does after the database is destroyed.
	ASSERT_EQ(fs::RmDirAll(path), 0);

	reindexer::Reindexer rx;
	ASSERT_TRUE(rx.Connect("builtin://" + path).ok());
	EXPECT_TRUE(list(rx).empty());
	ASSERT_TRUE(put(rx, "m", stubContainer("good")).ok());
	EXPECT_EQ(listDir(fs::JoinPath(modelsDir(), "m")), std::vector<std::string>{"gen-1"});

	EXPECT_EQ(session.Finish().code(), errTerminated);
	EXPECT_FALSE(session.IsActive());
	EXPECT_EQ(listDir(fs::JoinPath(modelsDir(), "m")), std::vector<std::string>{"gen-1"});
	const auto models = list(rx);
	ASSERT_EQ(models.size(), 1u);
	EXPECT_EQ(models[0].state, ModelState::Loaded);
	EXPECT_EQ(models[0].record.dimension, 4u) << "the model of the old session was committed";
	EXPECT_EQ(models[0].record.generation, 1u);
}

}  // namespace
