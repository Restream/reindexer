#include "model_registry.h"

#include <algorithm>
#include <chrono>
#include <cstring>
#include <filesystem>
#include <limits>
#include <optional>
#include <system_error>
#include <tuple>
#include "core/cjson/jsonbuilder.h"
#include "core/embedding/model_container.h"
#include "core/embedding/model_metadata.h"
#include "core/embedding/put_session.h"
#include "core/rdxcontext.h"
#include "core/storage/idatastorage.h"
#include "core/storage/storagefactory.h"
#include "core/storage/storagetype.h"
#include "core/system_ns_names.h"
#include "core/type_consts.h"
#include "estl/lock.h"
#include "tools/assertrx.h"
#include "tools/catch_and_return.h"
#include "tools/clock.h"
#include "tools/fsops.h"
#include "tools/jsontools.h"
#include "tools/logger.h"
#include "tools/randomgenerator.h"
#include "tools/stringstools.h"
#include "vendor/gason/gason.h"

namespace reindexer::embedding {

namespace {

using namespace std::string_view_literals;

constexpr std::string_view kTmpDirName = ".tmp";
constexpr std::string_view kRegistryDirPrefix = "registry.";
constexpr std::string_view kGenerationDirPrefix = "gen-";

constexpr std::string_view kVersionKey = "version";
constexpr std::string_view kCurrentVersion = "1";
// The last generation number handed out in this database. Numbers never repeat, so a cache key built from the name and the generation
// never refers to the vectors of a deleted model.
constexpr std::string_view kGenerationCounterKey = "generation_counter";
constexpr std::string_view kModelKeyPrefix = "model/";

[[nodiscard]] std::string modelKey(std::string_view name) { return std::string(kModelKeyPrefix).append(name); }

[[nodiscard]] bool addChecked(uint64_t a, uint64_t b, uint64_t& out) noexcept {
	if (a > std::numeric_limits<uint64_t>::max() - b) {
		return false;
	}
	out = a + b;
	return true;
}

void syncDir(const std::string& path) {
	if (fs::SyncDir(path) < 0) {
		throw Error(errSystem, "Unable to flush directory '{}': {}", path, strerror(errno));
	}
}

// Removes a directory tree or a single file. A path that does not exist is not an error. The error text is the reason only.
[[nodiscard]] Error removeTree(const std::string& path) noexcept {
	try {
		std::error_code ec;
		std::ignore = std::filesystem::remove_all(path, ec);
		if (ec) {
			return Error(errSystem, "{}", ec.message());
		}
		return {};
	} CATCH_AND_RETURN
}

[[nodiscard]] Error availableDiskSpace(const std::string& path, uint64_t& bytes) {
	std::error_code ec;
	const auto space = std::filesystem::space(path, ec);
	if (ec) {
		return Error(errSystem, "Unable to read the free space of the filesystem holding '{}': {}", path, ec.message());
	}
	bytes = uint64_t(space.available);
	return {};
}

[[nodiscard]] Error refuseCanceled(const RdxContext& ctx, std::string_view request) {
	const CancelType cancel = ctx.CheckCancel();
	if (cancel == CancelType::None) {
		return {};
	}
	return Error(cancel == CancelType::Timeout ? errTimeout : errCanceled, "The {} request was canceled before it started", request);
}

// The extension follows the storage type of the database, like the per-tag caches do.
[[nodiscard]] std::string registryDirName(datastorage::StorageType type) {
	return std::string(kRegistryDirPrefix).append(datastorage::StorageTypeToString(type));
}

[[nodiscard]] bool isModelEntry(std::string_view name) noexcept { return name != kTmpDirName && !name.starts_with(kRegistryDirPrefix); }

// Whether `modelsDir` holds something besides the KV registries and .tmp. A missing directory holds nothing.
[[nodiscard]] bool hasModelEntries(const std::filesystem::path& modelsDir) {
	std::error_code ec;
	// status() reports a missing path as an error too, so the type is checked first.
	if (std::filesystem::status(modelsDir, ec).type() == std::filesystem::file_type::not_found) {
		return false;
	}
	if (ec) {
		throw Error(errSystem, "Unable to read '{}': {}", modelsDir.string(), ec.message());
	}
	const std::vector<DirectoryEntry> entries = ListDirectory(modelsDir.string());
	return std::any_of(entries.begin(), entries.end(), [](const DirectoryEntry& entry) { return isModelEntry(entry.name); });
}

// An unknown or unreadable directory counts as one with models.
[[nodiscard]] bool mayHoldModels(const std::string& modelsDir) noexcept {
	try {
		return modelsDir.empty() || hasModelEntries(modelsDir);
	} catch (...) {
		return true;
	}
}

// Creates `to` with the content of `from`: directories with the permissions of the original, files as hard links, or as copies when a
// link cannot be made. Anything else, such as a symlink, is an error.
void linkTree(const std::filesystem::path& from, const std::filesystem::path& to) {
	std::error_code ec;
	const auto status = std::filesystem::symlink_status(from, ec);
	if (ec) {
		throw Error(errSystem, "Unable to read '{}': {}", from.string(), ec.message());
	}
	if (std::filesystem::is_directory(status)) {
		if (!std::filesystem::create_directory(to, from, ec)) {
			throw Error(errSystem, "Unable to create directory '{}': {}", to.string(),
						ec ? ec.message() : std::string("it already exists"));
		}
		for (const auto& entry : ListDirectory(from.string())) {
			linkTree(from / entry.name, to / entry.name);
		}
		return;
	}
	if (!std::filesystem::is_regular_file(status)) {
		throw Error(errLogic, "'{}' is neither a file nor a directory", from.string());
	}
	std::error_code linkEc;
	std::filesystem::create_hard_link(from, to, linkEc);
	if (!linkEc) {
		return;
	}
	if (!std::filesystem::copy_file(from, to, std::filesystem::copy_options::none, ec)) {
		throw Error(errSystem, "Unable to copy '{}' to '{}' after the hard link failed ({}): {}", from.string(), to.string(),
					linkEc.message(), ec.message());
	}
}

// Copies every key of the KV registry `fromPath` into the new registry `toPath` in one synced batch; a read error of the cursor fails the
// copy. The version, the generation counter and the records of `modelDirs` are also read directly.
void copyRegistry(const std::string& fromPath, datastorage::StorageType fromType, const std::string& toPath,
				  datastorage::StorageType toType, const std::vector<std::string>& modelDirs) {
	const std::unique_ptr<datastorage::IDataStorage> from(datastorage::StorageFactory::create(fromType));
	const std::unique_ptr<datastorage::IDataStorage> to(datastorage::StorageFactory::create(toType));
	if (auto err = from->Open(fromPath, StorageOpts()); !err.ok()) {
		throw Error(err.code(), "Unable to open the model registry '{}': {}", fromPath, err.what());
	}
	StorageOpts createOpts;
	createOpts.CreateIfMissing();
	if (auto err = to->Open(toPath, createOpts); !err.ok()) {
		throw Error(err.code(), "Unable to create the model registry '{}': {}", toPath, err.what());
	}
	const std::unique_ptr<datastorage::UpdatesCollection> batch(to->GetUpdatesCollection());
	StorageOpts readOpts;
	readOpts.VerifyChecksums();
	{
		const std::unique_ptr<datastorage::Cursor> cursor(from->GetCursor(readOpts));
		for (cursor->SeekToFirst(); cursor->Valid(); cursor->Next()) {
			batch->Put(cursor->Key(), cursor->Value());
		}
		if (Error err = cursor->Status(); !err.ok()) {
			throw Error(err.code(), "Unable to read the model registry '{}': {}", fromPath, err.what());
		}
	}
	std::vector<std::string> keys{std::string(kVersionKey), std::string(kGenerationCounterKey)};
	for (const auto& name : modelDirs) {
		keys.push_back(modelKey(name));
	}
	std::string value;
	for (const auto& key : keys) {
		if (auto err = from->Read(readOpts, key, value); err.ok()) {
			batch->Put(key, value);
		} else if (err.code() != errNotFound) {
			throw Error(err.code(), "Unable to read '{}' from the model registry '{}': {}", key, fromPath, err.what());
		}
	}
	if (auto err = to->Write(StorageOpts().Sync(), *batch); !err.ok()) {
		throw Error(err.code(), "Unable to write the model registry '{}': {}", toPath, err.what());
	}
}

// The size was checked against the limit when the table of contents arrived.
[[nodiscard]] std::string readMetadataFile(const std::string& path, uint64_t declaredSize) {
	std::string content;
	const int read = fs::ReadFile(path, content);
	if (read < 0 || uint64_t(read) != declaredSize) {
		throw Error(errSystem, "Unable to read '{}'", path);
	}
	return content;
}

}  // namespace

namespace detail {

// A model of the registry, immutable after creation. Leases and List() can keep its handle alive after removal from the registry.
struct [[nodiscard]] ModelEntry {
	ModelEntry(std::string n, ModelRecord r, Module::ModelHandle h, std::string e) noexcept
		: name(std::move(n)), record(std::move(r)), handle(std::move(h)), error(std::move(e)) {}

	ModelState State() const noexcept { return handle.IsValid() ? ModelState::Loaded : ModelState::Error; }

	const std::string name;
	// Generation 0 when the record could not be read.
	const ModelRecord record;
	// Valid exactly when the model is loaded.
	const Module::ModelHandle handle;
	// The reason of the Error state.
	const std::string error;
};

struct [[nodiscard]] PutState {
	// First, so that it is destroyed last: the name lock is released through the registry.
	std::shared_ptr<ModelRegistry> registry;
	ModelRegistry::NameLock nameLock;
	// The deadline of the body, from the request context of BeginPut().
	const std::optional<steady_clock_w::time_point> deadline;
	// Set while the activity of the session is in the list of the uploads of the registry.
	std::optional<unsigned> activityId;
	// The upload directory in .tmp; set once it exists, cleared once Finish() has renamed it to the new generation.
	std::string uploadDir;
	ContainerStream stream;
	bool failed = false;

	PutState(std::shared_ptr<ModelRegistry> r, std::optional<steady_clock_w::time_point> d, std::string dir, uint64_t contentLength)
		: registry(std::move(r)), deadline(d), stream(std::move(dir), contentLength, [this] {
			  // The table of contents gives the size of metadata.json, so a file over the limit is refused before the files exist.
			  if (const uint64_t size = stream.Parser().MetadataEntry().size; size > ModelMetadata::kMaxFileSize) {
				  throw Error(errParams, "metadata.json is {} bytes, the limit is {}", size, ModelMetadata::kMaxFileSize);
			  }
			  if (auto err = registry->fault(FaultInjector::Point::PutCreateFiles); !err.ok()) {
				  throw err;
			  }
		  }) {}
	~PutState() {
		if (activityId) {
			registry->unlistUpload(*activityId);
		}
		removeUpload();
	}
	PutState(const PutState&) = delete;
	PutState& operator=(const PutState&) = delete;

	const std::string& name() const noexcept { return nameLock.Name(); }
	bool outOfTime() const noexcept { return deadline && registry->now() > *deadline; }

private:
	// Only while the registry is open: after Shutdown() the directory belongs to the database.
	void removeUpload() noexcept {
		stream.Close();
		if (uploadDir.empty()) {
			return;
		}
		if (const auto pass = registry->gate_.Enter()) {
			if (auto err = removeTree(uploadDir); !err.ok()) {
				// Whatever stays in .tmp is removed at the next start.
				logFmt(LogWarning, "Embedders: unable to remove the upload directory '{}': {}", uploadDir, err.what());
			}
		}
	}
};

}  // namespace detail

// A record of the KV registry as read at startup; an unreadable record has generation 0 and the reason in `error`.
struct [[nodiscard]] ModelRegistry::StoredModel {
	std::string name;
	ModelRecord record;
	std::string error;
};

std::string ModelRecord::ToJson() const {
	WrSerializer ser;
	{
		JsonBuilder json(ser);
		json.Put("generation", generation);
		json.Put("checksum", checksum);
		json.Put("model_name", modelName);
		json.Put("model_source", modelSource);
		json.Put("dimension", dimension);
		json.Put("pooling", ModelMetadata::PoolingName(pooling));
		json.Put("normalize", normalize);
		json.Put("max_length", maxLength);
		json.Put("default_query_prefix", defaultQueryPrefix);
		json.Put("default_passage_prefix", defaultPassagePrefix);
		json.Put("container_size", containerSize);
		json.Put("unpacked_size", unpackedSize);
		json.Put("created_at", createdAt);
		auto array = json.Array("files");
		for (const auto& file : files) {
			auto object = array.Object();
			object.Put("name", file.name);
			object.Put("offset", file.offset);
			object.Put("size", file.size);
		}
	}
	return std::string(ser.Slice());
}

ModelRecord ModelRecord::FromJson(std::string_view json) {
	try {
		gason::JsonParser parser;
		const auto root = parser.Parse(json);
		ModelRecord record;
		std::string pooling;
		std::string errors;
		const auto read = [&root, &errors](std::string_view key, auto& value, auto... bounds) {
			std::ignore = tryReadRequiredJsonValue(&errors, root, key, value, bounds...);
		};
		read("generation", record.generation, uint64_t(1), std::numeric_limits<uint64_t>::max());
		read("checksum", record.checksum);
		read("model_name", record.modelName);
		read("model_source", record.modelSource);
		read("dimension", record.dimension);
		read("pooling", pooling);
		read("normalize", record.normalize);
		read("max_length", record.maxLength);
		read("default_query_prefix", record.defaultQueryPrefix);
		read("default_passage_prefix", record.defaultPassagePrefix);
		read("container_size", record.containerSize);
		read("unpacked_size", record.unpackedSize);
		read("created_at", record.createdAt);
		if (const auto& files = root["files"]; files.isArray()) {
			for (const auto& node : files) {
				ContainerEntry& file = record.files.emplace_back();
				std::ignore = tryReadRequiredJsonValue(&errors, node, "name", file.name);
				std::ignore = tryReadRequiredJsonValue(&errors, node, "offset", file.offset);
				std::ignore = tryReadRequiredJsonValue(&errors, node, "size", file.size);
			}
		}
		if (!errors.empty()) {
			throw Error(errParseJson, "{}", errors);
		}
		if (record.files.empty()) {
			throw Error(errParseJson, "the field 'files' must be a non-empty array");
		}
		if (!ModelMetadata::ParsePooling(pooling, record.pooling)) {
			throw Error(errParseJson, "the field 'pooling' has the unknown value '{}'", pooling);
		}
		return record;
	} catch (const std::exception& e) {
		throw Error(errParseJson, "Invalid model registry record: {}", e.what());
	}
}

void ModelStatus::GetJSON(JsonBuilder& builder) const {
	builder.Put("name", name);
	builder.Put("state", state == ModelState::Loaded ? "loaded"sv : "error"sv);
	if (state == ModelState::Error) {
		builder.Put("error", error);
	}
	// A record of the registry that could not be read has generation 0 and no fields to report.
	if (record.generation == 0) {
		return;
	}
	builder.Put("model_name", record.modelName);
	builder.Put("model_source", record.modelSource);
	builder.Put("generation", record.generation);
	builder.Put("checksum", record.checksum);
	builder.Put("dimension", record.dimension);
	builder.Put("pooling", ModelMetadata::PoolingName(record.pooling));
	builder.Put("normalize", record.normalize);
	builder.Put("max_length", record.maxLength);
	builder.Put("default_query_prefix", record.defaultQueryPrefix);
	builder.Put("default_passage_prefix", record.defaultPassagePrefix);
	builder.Put("container_size", record.containerSize);
	builder.Put("unpacked_size", record.unpackedSize);
	if (memoryUsageBytes) {
		builder.Put("memory_usage_bytes", *memoryUsageBytes);
	}
	builder.Put("created_at", record.createdAt);
}

const Module::ModelHandle& InferenceLease::Handle() const noexcept {
	assertrx_dbg(entry_);
	return entry_->handle;
}

uint64_t InferenceLease::Generation() const noexcept { return entry_ ? entry_->record.generation : 0; }

uint32_t InferenceLease::Dimension() const noexcept { return entry_ ? entry_->record.dimension : 0; }

std::string_view InferenceLease::DefaultPrefix() const noexcept {
	if (!entry_) {
		return {};
	}
	return purpose_ == InferencePurpose::Query ? std::string_view(entry_->record.defaultQueryPrefix)
											   : std::string_view(entry_->record.defaultPassagePrefix);
}

ModelRegistry::NameLock& ModelRegistry::NameLock::operator=(NameLock&& other) noexcept {
	if (this != &other) {
		Release();
		owner_ = other.owner_;
		name_ = std::move(other.name_);
		other.owner_ = nullptr;
	}
	return *this;
}

void ModelRegistry::NameLock::Release() noexcept {
	if (owner_) {
		owner_->unlockName(name_);
		owner_ = nullptr;
	}
}

ModelRegistry::OperationGate::Pass ModelRegistry::OperationGate::Enter() noexcept {
	lock_guard lck(mtx_);
	if (closing_.load(std::memory_order_relaxed)) {
		return Pass(nullptr);
	}
	++admitted_;
	return Pass(this);
}

void ModelRegistry::OperationGate::leave() noexcept {
	lock_guard lck(mtx_);
	if (--admitted_ == 0) {
		cv_.notify_all();
	}
}

bool ModelRegistry::OperationGate::Close() noexcept {
	unique_lock lck(mtx_);
	if (closing_.load(std::memory_order_relaxed)) {
		return false;
	}
	closing_.store(true, std::memory_order_release);
	while (admitted_ != 0) {
		cv_.wait(lck);
	}
	return true;
}

PutSession::PutSession() noexcept = default;
PutSession::~PutSession() = default;
PutSession::PutSession(PutSession&& other) noexcept = default;
PutSession& PutSession::operator=(PutSession&& other) noexcept = default;
PutSession::PutSession(std::unique_ptr<detail::PutState>&& state) noexcept : state_(std::move(state)) {}
PutSession::PutSession(Error status) noexcept : status_(std::move(status)) {}

Error PutSession::Append(std::span<const char> data) noexcept {
	if (!state_) {
		return Error(errLogic, "The upload session is not active");
	}
	if (state_->failed) {
		return Error(errLogic, "The upload session has failed and only accepts Abort");
	}
	// Not marked as failed: every later call of a closed session gets errTerminated as well.
	const auto pass = state_->registry->gate_.Enter();
	if (!pass) {
		return Error(errTerminated, "The database of the upload has been closed");
	}
	try {
		if (state_->outOfTime()) {
			throw Error(errTimeout, "The upload of the embedder '{}' is out of time while receiving the body", state_->name());
		}
		state_->stream.Append(data);
		return {};
	} catch (std::exception& e) {
		state_->failed = true;
		return Error(std::move(e));
	} catch (...) {
		state_->failed = true;
		return Error(errAssert, "Unexpected exception while receiving the model container");
	}
}

Error PutSession::Finish() noexcept {
	if (!state_) {
		return Error(errLogic, "The upload session is not active");
	}
	Error result;
	ModelRegistry& registry = *state_->registry;
	if (state_->failed) {
		result = Error(errLogic, "The upload session has failed and only accepts Abort");
	} else if (const auto pass = registry.gate_.Enter(); !pass) {
		result = Error(errTerminated, "The database of the upload has been closed");
	} else {
		// A failure before the commit is undone inside the call, so Shutdown waits for that too.
		try {
			registry.finishPut(*state_);
		} catch (std::exception& e) {
			result = Error(std::move(e));
		} catch (...) {
			result = Error(errAssert, "Unexpected exception while finishing the model upload");
		}
	}
	Abort();
	return result;
}

void PutSession::Abort() noexcept { state_.reset(); }

ModelRegistry::ModelRegistry(EmbeddingRuntimeConfig config) : ModelRegistry(config, Dependencies{}) {}

ModelRegistry::ModelRegistry(EmbeddingRuntimeConfig config, Dependencies deps) : config_(config), deps_(std::move(deps)) {}

ModelRegistry::~ModelRegistry() { Shutdown(); }

Error ModelRegistry::normalizeName(std::string_view name, std::string& out) noexcept {
	try {
		if (name.empty()) {
			return Error(errParams, "The embedder name must not be empty");
		}
		if (name.size() > kMaxNameLength) {
			return Error(errParams, "The embedder name is {} bytes long, the limit is {}", name.size(), kMaxNameLength);
		}
		// validateObjectName() relies on std::isalnum, which is undefined for negative char values, so other bytes are refused first.
		const bool ascii = std::all_of(name.begin(), name.end(), [](char c) { return c > 0; });
		if (!ascii || !validateObjectName(name, false)) {
			return Error(errParams,
						 "The embedder name '{}' contains invalid characters. Only letters, digits, '_', '-' and '#' are allowed",
						 ascii ? std::string(name) : std::string("<not ASCII>"));
		}
		out.assign(name);
		std::transform(out.begin(), out.end(), out.begin(), reindexer::tolower);
		return {};
	} CATCH_AND_RETURN
}

std::string ModelRegistry::modelDir(std::string_view name) const { return fs::JoinPath(modelsDir_, name); }

std::string ModelRegistry::generationDir(std::string_view name, uint64_t generation) const {
	return fs::JoinPath(modelsDir_, name, std::string(kGenerationDirPrefix).append(std::to_string(generation)));
}

Error ModelRegistry::fault(FaultInjector::Point point) const noexcept { return deps_.faults ? deps_.faults->At(point) : Error(); }

steady_clock_w::time_point ModelRegistry::now() const noexcept { return deps_.now ? deps_.now() : steady_clock_w::now(); }

void ModelRegistry::throwIfClosing() const {
	if (gate_.Closing().load(std::memory_order_acquire)) {
		throw Error(errTerminated, "The database of the upload has been closed");
	}
}

Error ModelRegistry::EnableStorage(const std::string& dbStoragePath, datastorage::StorageType type) noexcept {
	if (storageReady_.load(std::memory_order_acquire) || !modelsDir_.empty()) {
		return Error(errParams, "The model registry storage is already enabled");
	}
	// A failure closes the KV registry, and later calls return its reason.
	const auto fail = [this](std::string_view reason) {
		{
			lock_guard storageLck(registryStorageMtx_);
			registryStorage_.reset();
		}
		storageError_ = Error(errLogic, "Embedders are unavailable in this database: {}", reason);
		return storageError_;
	};
	try {
		modelsDir_ = fs::JoinPath(dbStoragePath, kEmbeddersPseudoNamespace, kModelsDirName);
		tmpDir_ = fs::JoinPath(modelsDir_, kTmpDirName);
		if (fs::MkDirAll(modelsDir_) < 0) {
			throw Error(errSystem, "Unable to create '{}': {}", modelsDir_, strerror(errno));
		}
		// MkDirAll may have created the models directory and its parent; their entries must reach the device before a commit.
		syncDir(fs::JoinPath(dbStoragePath, kEmbeddersPseudoNamespace));
		syncDir(dbStoragePath);
		std::vector<StoredModel> stored;
		{
			lock_guard storageLck(registryStorageMtx_);
			// Separate from the caches, so a change of the cache configuration keeps the models.
			const std::string storagePath = fs::JoinPath(modelsDir_, registryDirName(type));
			std::unique_ptr<datastorage::IDataStorage> storage;
			try {
				storage.reset(datastorage::StorageFactory::create(type));
			} catch (const std::exception& e) {
				throw Error(errLogic, "Unable to create the model registry '{}': {}", storagePath, e.what());
			}
			StorageOpts opts;
			opts.CreateIfMissing();
			if (auto err = storage->Open(storagePath, opts); !err.ok()) {
				throw Error(err.code(), "Unable to open the model registry '{}': {}", storagePath, err.what());
			}
			registryStorage_ = std::move(storage);
			stored = readRegistry();
		}
		collectGarbage(stored);
		ModelsMap models = loadModels(std::move(stored));
		{
			unique_lock lck(modelsMtx_);
			models_ = std::move(models);
		}
		storageReady_.store(true, std::memory_order_release);
		return {};
	} catch (const std::exception& e) {
		return fail(e.what());
	} catch (...) {
		return fail("unknown exception");
	}
}

std::vector<ModelRegistry::StoredModel> ModelRegistry::readRegistry() {
	StorageOpts opts;
	opts.VerifyChecksums();
	std::string value;
	if (auto err = registryStorage_->Read(opts, kVersionKey, value); err.ok()) {
		if (value != kCurrentVersion) {
			throw Error(errLogic, "the model registry has version '{}', this Reindexer supports '{}'", value, kCurrentVersion);
		}
	} else if (err.code() == errNotFound) {
		if (auto werr = registryStorage_->Write(StorageOpts().Sync(), kVersionKey, kCurrentVersion); !werr.ok()) {
			throw werr;
		}
	} else {
		throw err;
	}

	if (auto err = registryStorage_->Read(opts, kGenerationCounterKey, value); err.ok()) {
		lastGeneration_ = std::stoull(value);
	} else if (err.code() != errNotFound) {
		throw err;
	}

	std::vector<StoredModel> stored;
	std::unique_ptr<datastorage::Cursor> cursor(registryStorage_->GetCursor(opts));
	// On a read error the cursor may skip a record or return an older version of it; it reports the error only in its status, which is
	// checked after the scan. Garbage collection also reads a record directly before it removes a model directory.
	for (cursor->Seek(kModelKeyPrefix); cursor->Valid(); cursor->Next()) {
		// A test ends the scan here without an error in the status, so that the direct read of garbage collection is checked.
		if (!fault(FaultInjector::Point::RegistryScan).ok()) {
			break;
		}
		const std::string_view key = cursor->Key();
		if (!key.starts_with(kModelKeyPrefix)) {
			break;
		}
		const std::string_view name = key.substr(kModelKeyPrefix.size());
		std::string normalized;
		if (auto err = normalizeName(name, normalized); !err.ok() || normalized != name) {
			// Only a name that breaks the rules is skipped. Another error, such as a lack of memory, stops the startup instead.
			if (!err.ok() && err.code() != errParams) {
				throw err;
			}
			logFmt(LogWarning, "Embedders: the model registry has a record with an invalid name '{}'; it is ignored", name);
			continue;
		}
		StoredModel& model = stored.emplace_back();
		model.name = std::move(normalized);
		try {
			model.record = ModelRecord::FromJson(cursor->Value());
			lastGeneration_ = std::max(lastGeneration_, model.record.generation);
		} catch (const Error& e) {
			// The model cannot be loaded, but it must stay visible and deletable.
			logFmt(LogError, "Embedders: model '{}': {}", model.name, e.what());
			model.error = e.what();
		}
	}
	Error scanStatus = cursor->Status();
	if (Error injected = fault(FaultInjector::Point::RegistryScanStatus); !injected.ok()) {
		scanStatus = std::move(injected);
	}
	if (!scanStatus.ok()) {
		throw Error(scanStatus.code(), "the scan of the model registry met a read error: {}", scanStatus.what());
	}
	return stored;
}

// Whether the KV registry has the record of a model. A read error throws, so that the caller removes nothing it is not sure about.
bool ModelRegistry::recordExists(std::string_view name) {
	lock_guard storageLck(registryStorageMtx_);
	assertrx_dbg(registryStorage_);
	std::string value;
	const Error err = registryStorage_->Read(StorageOpts().VerifyChecksums(), modelKey(name), value);
	if (err.ok()) {
		return true;
	}
	if (err.code() == errNotFound) {
		return false;
	}
	throw Error(err.code(), "Unable to read the record of model '{}': {}", name, err.what());
}

// Reset .tmp and clean up directories with valid, normalized model names. Remove directories with no KV record.
// For readable records, keep only the active generation.
void ModelRegistry::collectGarbage(const std::vector<StoredModel>& stored) {
	if (auto err = removeTree(tmpDir_); !err.ok()) {
		logFmt(LogWarning, "Embedders: unable to remove '{}': {}", tmpDir_, err.what());
	}
	if (fs::MkDirAll(tmpDir_) < 0) {
		throw Error(errSystem, "Unable to create '{}': {}", tmpDir_, strerror(errno));
	}

	// The directory of the generation in force of each model; empty for an unreadable record, whose generations all stay.
	std::map<std::string, std::string, std::less<>> keep;
	for (const auto& model : stored) {
		keep.emplace(model.name, model.error.empty() ? std::string(kGenerationDirPrefix).append(std::to_string(model.record.generation))
													 : std::string());
	}
	// The listing is taken before anything is removed, so that the removal does not run under an open iteration.
	for (const auto& dir : ListDirectory(modelsDir_)) {
		if (!dir.isDirectory || dir.name == kTmpDirName || std::string_view(dir.name).starts_with(kRegistryDirPrefix)) {
			continue;
		}
		std::string normalized;
		if (!normalizeName(dir.name, normalized).ok() || normalized != dir.name) {
			logFmt(LogWarning, "Embedders: '{}' in '{}' is not a model directory; it is left as is", dir.name, modelsDir_);
			continue;
		}
		const std::string path = modelDir(dir.name);
		const auto it = keep.find(dir.name);
		if (it == keep.end()) {
			// A record that the scan has missed means that the registry in memory is not complete, so the startup fails.
			if (recordExists(dir.name)) {
				throw Error(errLogic, "the record of model '{}' was not read at startup, so the model registry is not complete", dir.name);
			}
			logFmt(LogWarning, "Embedders: removing '{}': the model registry has no valid record of it", path);
			if (auto err = removeTree(path); !err.ok()) {
				logFmt(LogWarning, "Embedders: unable to remove '{}': {}", path, err.what());
			}
			continue;
		}
		if (it->second.empty()) {
			continue;
		}
		std::vector<DirectoryEntry> children;
		try {
			children = ListDirectory(path);
		} catch (const Error& e) {
			logFmt(LogWarning, "Embedders: {}", e.what());
			continue;
		}
		for (const auto& child : children) {
			if (child.name != it->second) {
				const std::string childPath = fs::JoinPath(path, child.name);
				logFmt(LogInfo, "Embedders: removing '{}', which is not the generation in force", childPath);
				if (auto err = removeTree(childPath); !err.ok()) {
					logFmt(LogWarning, "Embedders: unable to remove '{}': {}", childPath, err.what());
				}
			}
		}
	}
}

// Loads the models one by one; a model that fails to load gets the Error state. Once the library itself fails, the rest get its reason
// without a load.
ModelRegistry::ModelsMap ModelRegistry::loadModels(std::vector<StoredModel>&& stored) const {
	ModelsMap models;
	Error libraryError;
	for (auto& model : stored) {
		Module::ModelHandle handle;
		std::string error = std::move(model.error);
		if (error.empty() && !libraryError.ok()) {
			error = libraryError.whatStr();
		} else if (error.empty()) {
			try {
				const std::string dir = generationDir(model.name, model.record.generation);
				std::error_code ec;
				if (!std::filesystem::is_directory(dir, ec)) {
					throw Error(errNotFound, "the files of generation {} are missing ('{}' does not exist)", model.record.generation, dir);
				}
				if (const std::string actual = UnpackedChecksumHex(dir, model.record.files); actual != model.record.checksum) {
					throw Error(errChecksumMismatch,
								"the files of generation {} have changed: the checksum of the container is {}, the files give {}",
								model.record.generation, model.record.checksum, actual);
				}
				// The prefix only feeds the probe; which of the two it is does not matter.
				handle = loadModel(dir, model.record.dimension, model.record.defaultPassagePrefix);
				logFmt(LogInfo, "Embedders: model '{}' (generation {}) has been loaded", model.name, model.record.generation);
			} catch (const std::exception& e) {
				error = e.what();
				logFmt(LogError, "Embedders: unable to load model '{}': {}", model.name, error);
				if (auto status = Module::Status(); !status.ok()) {
					libraryError = std::move(status);
				}
			}
		}
		auto entry =
			std::make_shared<detail::ModelEntry>(std::move(model.name), std::move(model.record), std::move(handle), std::move(error));
		models.emplace(entry->name, entry);
	}
	return models;
}

Error ModelRegistry::HasModels(const std::string& dbPath, bool& has) noexcept {
	has = false;
	try {
		has = hasModelEntries(std::filesystem::path(dbPath) / kEmbeddersPseudoNamespace / kModelsDirName);
		return {};
	} CATCH_AND_RETURN
}

Error ModelRegistry::ConvertStorage(const std::string& fromDbPath, datastorage::StorageType fromType, const std::string& toDbPath,
									datastorage::StorageType toType) noexcept {
	try {
		const std::filesystem::path fromModels = std::filesystem::path(fromDbPath) / kEmbeddersPseudoNamespace / kModelsDirName;
		const std::filesystem::path toModels = std::filesystem::path(toDbPath) / kEmbeddersPseudoNamespace / kModelsDirName;
		const std::filesystem::path fromRegistry = fromModels / registryDirName(fromType);
		std::error_code ec;
		// status() reports a missing path as an error too, so the type is checked first.
		if (std::filesystem::status(fromRegistry, ec).type() == std::filesystem::file_type::not_found) {
			return {};
		}
		if (ec) {
			throw Error(errSystem, "Unable to read '{}': {}", fromRegistry.string(), ec.message());
		}
		if (std::filesystem::exists(toModels, ec) || ec) {
			throw Error(errParams, "Unable to create the models in '{}': {}", toModels.string(), ec ? ec.message() : "it already exists");
		}
		if (!std::filesystem::create_directories(toModels, ec)) {
			throw Error(errSystem, "Unable to create directory '{}': {}", toModels.string(), ec.message());
		}

		const std::vector<DirectoryEntry> entries = ListDirectory(fromModels.string());
		std::vector<std::string> modelDirs;
		for (const auto& entry : entries) {
			if (isModelEntry(entry.name) && entry.isDirectory) {
				modelDirs.push_back(entry.name);
			}
		}
		copyRegistry(fromRegistry.string(), fromType, (toModels / registryDirName(toType)).string(), toType, modelDirs);
		for (const auto& entry : entries) {
			if (isModelEntry(entry.name)) {
				linkTree(fromModels / entry.name, toModels / entry.name);
			}
		}
		return {};
	} CATCH_AND_RETURN
}

// The load, then two checks: the dimension that model_info reports, and a probe inference on a fixed text.
Module::ModelHandle ModelRegistry::loadModel(const std::string& dir, uint32_t dimension, std::string_view probePrefix) const {
	Module::ModelHandle handle;
	if (auto err = Module::LoadModel(dir, config_, handle); !err.ok()) {
		throw err;
	}
	Module::ModelInfo info;
	if (auto err = Module::GetModelInfo(handle, info); !err.ok()) {
		throw err;
	}
	if (info.dimension != dimension) {
		throw Error(errParams, "The model reports dimension {} after loading, metadata.json declares {}", info.dimension, dimension);
	}
	// Room for the largest dimension the format allows: a vector of a wrong length then comes back as a count, not as a buffer error.
	std::vector<float> out(Module::kMaxDimension);
	const std::string_view texts[] = {kProbeText};
	size_t written = 0;
	if (auto err = Module::Encode(handle, texts, probePrefix, out, written); !err.ok()) {
		throw err;
	}
	if (written != dimension) {
		throw Error(errParams, "The probe inference produced a vector of {} floats, the declared dimension is {}", written, dimension);
	}
	return handle;
}

Error ModelRegistry::checkStorage() const noexcept {
	if (storageReady_.load(std::memory_order_acquire)) {
		return {};
	}
	if (!storageError_.ok()) {
		return storageError_;
	}
	// Without a disk storage there is no place for the generations and nothing to load at startup.
	return Error(errParams, "Embedders can be uploaded only to a database with a disk storage, and this database has none");
}

Error ModelRegistry::tryLockName(const std::string& name, NameLock& out) noexcept {
	try {
		// Copied before the insertion, so that nothing can fail between taking the name and handing it over to the lock.
		std::string lockedName = name;
		{
			unique_lock lck(modelsMtx_);
			if (!busyNames_.insert(name).second) {
				return Error(errConflict, "Another operation on the embedder '{}' is in progress, retry later", name);
			}
		}
		out = NameLock(*this, std::move(lockedName));
		return {};
	} CATCH_AND_RETURN
}

void ModelRegistry::unlockName(const std::string& name) noexcept {
	unique_lock lck(modelsMtx_);
	busyNames_.erase(name);
}

PutSession ModelRegistry::BeginPut(std::string_view name, uint64_t contentLength, const RdxContext& ctx) noexcept {
	PutSession session;
	if (auto err = beginPut(name, contentLength, ctx, session); !err.ok()) {
		return PutSession(std::move(err));
	}
	return session;
}

Error ModelRegistry::beginPut(std::string_view name, uint64_t contentLength, const RdxContext& ctx, PutSession& out) noexcept {
	try {
		if (auto err = refuseCanceled(ctx, "upload"); !err.ok()) {
			return err;
		}
		std::string normalized;
		if (auto err = normalizeName(name, normalized); !err.ok()) {
			return err;
		}
		if (contentLength > kMaxContainerSize) {
			return Error(errParams, "The model container is {} bytes, the limit is {}", contentLength, kMaxContainerSize);
		}
		if (auto err = checkStorage(); !err.ok()) {
			return err;
		}
		if (auto status = Module::Status(); !status.ok()) {
			return status;
		}

		// The pass outlives the state, so a failed BeginPut is undone before Shutdown() can return.
		const auto pass = gate_.Enter();
		if (!pass) {
			return Error(errTerminated, "The database is being closed");
		}
		std::string uploadDir = fs::JoinPath(tmpDir_, fmt::format("put-{:016x}", tools::RandomGenerator::getu64()));
		std::optional<steady_clock_w::time_point> deadline;
		if (const auto remaining = ctx.GetRemainingTimeout()) {
			deadline = now() + *remaining;
		}
		auto state = std::make_unique<detail::PutState>(shared_from_this(), deadline, uploadDir, contentLength);
		if (auto err = tryLockName(normalized, state->nameLock); !err.ok()) {
			return err;
		}

		// The unpacked files need at most Content-Length bytes. Their space is preallocated where the filesystem supports it.
		uint64_t available = 0;
		if (auto err = deps_.freeDiskSpace ? deps_.freeDiskSpace(available) : availableDiskSpace(modelsDir_, available); !err.ok()) {
			return err;
		}
		if (contentLength > available) {
			return Error(errSystem, "Not enough free disk space: {} bytes are required, the filesystem has {} bytes free", contentLength,
						 available);
		}

		CreateDirectory(uploadDir);
		state->uploadDir = std::move(uploadDir);
		if (const RdxActivityContext* callActivity = ctx.Activity()) {
			Activity activity = *callActivity;
			activity.state = Activity::InProgress;
			activity.description = {};
			const unsigned activityId = activity.id;
			listUpload(std::move(activity));
			state->activityId = activityId;
		}
		out = PutSession(std::move(state));
		return {};
	} CATCH_AND_RETURN
}

void ModelRegistry::listUpload(Activity&& activity) {
	lock_guard lck(uploadsMtx_);
	uploads_.emplace_back(std::move(activity));
}

void ModelRegistry::unlistUpload(unsigned activityId) noexcept {
	lock_guard lck(uploadsMtx_);
	std::erase_if(uploads_, [activityId](const Activity& activity) { return activity.id == activityId; });
}

void ModelRegistry::AppendUploadActivities(std::vector<Activity>& out) const {
	lock_guard lck(uploadsMtx_);
	for (const Activity& upload : uploads_) {
		if (std::none_of(out.begin(), out.end(), [&upload](const Activity& activity) { return activity.id == upload.id; })) {
			out.push_back(upload);
		}
	}
}

uint64_t ModelRegistry::allocateGeneration() {
	lock_guard storageLck(registryStorageMtx_);
	assertrx_dbg(registryStorage_);
	const uint64_t generation = lastGeneration_ + 1;
	// Written before the commit, so a number lost by a crash is never reused.
	if (auto err = registryStorage_->Write(StorageOpts().Sync(), kGenerationCounterKey, std::to_string(generation)); !err.ok()) {
		throw Error(err.code(), "Unable to update the generation counter of the model registry: {}", err.what());
	}
	lastGeneration_ = generation;
	return generation;
}

// Runs inside a pass of the gate. Steps before the commit are undone on failure, a failed commit write keeps the new files, and steps
// after the commit cannot fail; Shutdown() stops the upload at the start or right before the commit.
void ModelRegistry::finishPut(detail::PutState& st) {
	const std::string& name = st.name();
	throwIfClosing();
	const uint64_t unpackedSize = st.stream.Finish();

	const uint64_t generation = allocateGeneration();
	const std::string modelPath = modelDir(name);
	const std::string genPath = generationDir(name, generation);
	EntryPtr old;
	bool commitAttempted = false;
	bool committed = false;
	bool createdModelDir = false;
	try {
		std::error_code ec;
		if (!std::filesystem::is_directory(modelPath, ec)) {
			CreateDirectory(modelPath);
			createdModelDir = true;
		}
		std::filesystem::rename(st.uploadDir, genPath, ec);
		if (ec) {
			throw Error(errSystem, "Unable to move '{}' to '{}': {}", st.uploadDir, genPath, ec.message());
		}
		st.uploadDir.clear();
		syncDir(tmpDir_);
		syncDir(modelPath);
		// The entry of the model directory must be on the device before the commit names it, also when an earlier upload created it.
		syncDir(modelsDir_);

		const std::string json =
			readMetadataFile(fs::JoinPath(genPath, ContainerParser::kMetadataName), st.stream.Parser().MetadataEntry().size);
		const ModelMetadata md = ModelMetadata::Parse(json, st.stream.Parser().Entries());
		// No memory check before the load: a lack of memory comes back from the module as an error.
		Module::ModelHandle handle = loadModel(genPath, md.dimension, md.passagePrefix);

		ModelRecord record{
			.generation = generation,
			.checksum = st.stream.Parser().ChecksumHex(),
			.modelName = md.modelName,
			.modelSource = md.modelSource,
			.dimension = md.dimension,
			.pooling = md.pooling,
			.normalize = md.normalize,
			.maxLength = md.maxLength,
			.defaultQueryPrefix = md.queryPrefix,
			.defaultPassagePrefix = md.passagePrefix,
			.containerSize = st.stream.Parser().Received(),
			.unpackedSize = unpackedSize,
			.createdAt = int64_t(std::chrono::duration_cast<std::chrono::milliseconds>(system_clock_w::now().time_since_epoch()).count()),
			.files = st.stream.Parser().Entries(),
		};
		const std::string recordJson = record.ToJson();
		const std::string key = modelKey(name);

		// The node of the map is allocated before the commit, so that the publication after it cannot fail.
		if (auto err = fault(FaultInjector::Point::PutPrepareNode); !err.ok()) {
			throw err;
		}
		ModelsMap staging;
		staging.emplace(name, std::make_shared<detail::ModelEntry>(name, std::move(record), std::move(handle), std::string()));
		auto node = staging.extract(staging.begin());

		if (auto err = fault(FaultInjector::Point::PutBeforeCommit); !err.ok()) {
			throw err;
		}
		throwIfClosing();
		{
			lock_guard storageLck(registryStorageMtx_);
			// WARNING: A failed KV write may take effect after restart. Keep the new generation on disk.
			commitAttempted = true;
			Error err = fault(FaultInjector::Point::PutCommit);
			if (err.ok()) {
				err = registryStorage_->Write(StorageOpts().Sync(), key, recordJson);
			}
			if (err.ok()) {
				err = fault(FaultInjector::Point::PutCommitSync);
			}
			if (!err.ok()) {
				throw Error(err.code(), "Unable to commit the embedder '{}' to the model registry: {}", name, err.what());
			}
		}
		committed = true;

		// Nothing below may fail or allocate: the node exists, and the swap or the insertion only moves pointers.
		{
			unique_lock lck(modelsMtx_);
			if (const auto it = models_.find(name); it != models_.end()) {
				old = std::exchange(it->second, node.mapped());
			} else {
				std::ignore = models_.insert(std::move(node));
			}
		}
	} catch (...) {
		const std::string& newFiles = createdModelDir ? modelPath : genPath;
		if (commitAttempted && !committed) {
			// The next start keeps what the KV registry names and removes the rest.
			logFmt(LogWarning, "Embedders: the commit of '{}' failed, so '{}' stays until the next start", name, newFiles);
		} else if (!committed) {
			// Undoes the steps before the commit; the model directory goes only if this upload created it. Files still in .tmp go with the
			// session.
			if (auto err = removeTree(newFiles); !err.ok()) {
				logFmt(LogWarning, "Embedders: unable to remove '{}' after a failed upload: {}. It is removed at the next start", newFiles,
					   err.what());
			}
		}
		throw;
	}

	std::ignore = fault(FaultInjector::Point::PutAfterCommit);
	if (old) {
		const uint64_t oldGeneration = old->record.generation;
		old.reset();
		removeAfterCommit(name, oldGeneration, FaultInjector::Point::PutRemoveOldGeneration);
	}
	logFmt(LogInfo, "Embedders: model '{}' (generation {}) has been uploaded", name, generation);
}

// Best effort: a failure goes to the log, and the next start removes what is left. Generation 0 has no directory, so nothing is removed.
void ModelRegistry::removeAfterCommit(std::string_view name, std::optional<uint64_t> generation,
									  FaultInjector::Point point) const noexcept {
	try {
		const std::string path = generation ? generationDir(name, *generation) : modelDir(name);
		Error err = fault(point);
		if (err.ok()) {
			err = removeTree(path);
		}
		if (!err.ok()) {
			logFmt(LogWarning, "Embedders: unable to remove '{}' of model '{}': {}. It is removed at the next start", path, name,
				   err.what());
		}
	} catch (...) {
		logFmt(LogWarning, "Embedders: unable to remove the files of model '{}'. They are removed at the next start", name);
	}
}

Error ModelRegistry::Delete(std::string_view name, const RdxContext& ctx) noexcept {
	try {
		if (!storageError_.ok()) {
			return storageError_;
		}
		if (auto err = refuseCanceled(ctx, "delete"); !err.ok()) {
			return err;
		}
		std::string normalized;
		if (auto err = normalizeName(name, normalized); !err.ok()) {
			return err;
		}
		const auto pass = gate_.Enter();
		if (!pass) {
			return Error(errTerminated, "The database is being closed");
		}
		NameLock nameLock;
		if (auto err = tryLockName(normalized, nameLock); !err.ok()) {
			return err;
		}
		EntryPtr entry;
		{
			shared_lock lck(modelsMtx_);
			if (const auto it = models_.find(normalized); it != models_.end()) {
				entry = it->second;
			}
		}
		if (!entry) {
			return Error(errNotFound, "Embedder '{}' does not exist", normalized);
		}
		const std::string key = modelKey(normalized);
		{
			lock_guard storageLck(registryStorageMtx_);
			// WARNING: A failed KV delete may take effect after restart.
			Error err = fault(FaultInjector::Point::DeleteCommit);
			if (err.ok()) {
				err = registryStorage_->Delete(StorageOpts().Sync(), key);
			}
			if (!err.ok()) {
				return Error(err.code(), "Embedder '{}' was not deleted: unable to update the model registry: {}", normalized, err.what());
			}
		}
		// New leases fail from here on; leases taken before keep the model.
		{
			unique_lock lck(modelsMtx_);
			models_.erase(normalized);
		}
		std::ignore = fault(FaultInjector::Point::DeleteAfterCommit);
		entry.reset();
		removeAfterCommit(normalized, std::nullopt, FaultInjector::Point::DeleteRemoveDirectory);
		logFmt(LogInfo, "Embedders: model '{}' has been deleted", normalized);
		return {};
	} CATCH_AND_RETURN
}

Error ModelRegistry::Acquire(std::string_view name, InferencePurpose purpose, InferenceLease& out) const noexcept {
	try {
		out.Release();
		if (!storageError_.ok()) {
			return storageError_;
		}
		std::string normalized;
		if (auto err = normalizeName(name, normalized); !err.ok()) {
			return err;
		}
		EntryPtr entry;
		{
			// Copied under the lock, so the entry stays alive when DELETE or a replacement removes it from the map.
			shared_lock lck(modelsMtx_);
			if (const auto it = models_.find(normalized); it != models_.end()) {
				entry = it->second;
			}
		}
		if (!entry) {
			return Error(errNotFound, "Embedder '{}' does not exist", normalized);
		}
		if (entry->State() != ModelState::Loaded) {
			return Error(errNotValid, "Embedder '{}' failed to load: {}", normalized, entry->error);
		}
		out.entry_ = std::move(entry);
		out.purpose_ = purpose;
		return {};
	} CATCH_AND_RETURN
}

Error ModelRegistry::LoadErrors() const noexcept {
	try {
		if (!storageError_.ok()) {
			return mayHoldModels(modelsDir_) ? storageError_ : Error();
		}
		std::string reasons;
		{
			shared_lock lck(modelsMtx_);
			for (const auto& [name, entry] : models_) {
				if (entry->State() == ModelState::Error) {
					reasons.append(reasons.empty() ? "" : "; ").append(fmt::format("'{}': {}", name, entry->error));
				}
			}
		}
		if (reasons.empty()) {
			return {};
		}
		return Error(errLogic, "Embedder models failed to load: {}", reasons);
	} CATCH_AND_RETURN
}

Error ModelRegistry::List(std::vector<ModelStatus>& out) const noexcept {
	try {
		if (!storageError_.ok()) {
			return storageError_;
		}
		std::vector<EntryPtr> entries;
		{
			shared_lock lck(modelsMtx_);
			entries.reserve(models_.size());
			for (const auto& [name, entry] : models_) {
				entries.push_back(entry);
			}
		}
		std::vector<ModelStatus> models;
		models.reserve(entries.size());
		for (const auto& entry : entries) {
			// The copy of the entry keeps the handle alive while model_info runs without the lock.
			Module::ModelInfo info;
			const bool hasInfo = entry->handle.IsValid() && Module::GetModelInfo(entry->handle, info).ok();
			models.push_back(ModelStatus{.name = entry->name,
										 .state = entry->State(),
										 .error = entry->error,
										 .record = entry->record,
										 .memoryUsageBytes = hasInfo ? std::optional(info.memoryUsageBytes) : std::nullopt});
		}
		out = std::move(models);
		return {};
	} CATCH_AND_RETURN
}

uint64_t ModelRegistry::MemoryUsage() const noexcept {
	std::vector<ModelStatus> models;
	if (!List(models).ok()) {
		return 0;
	}
	uint64_t total = 0;
	for (const auto& model : models) {
		if (model.memoryUsageBytes && !addChecked(total, *model.memoryUsageBytes, total)) {
			return std::numeric_limits<uint64_t>::max();
		}
	}
	return total;
}

void ModelRegistry::Shutdown() noexcept {
	// A running Finish() stops at its next check, but a model load cannot be interrupted, so this may wait for one.
	if (!gate_.Close()) {
		return;
	}
	ModelsMap models;
	{
		unique_lock lck(modelsMtx_);
		models.swap(models_);
	}
	// Release the registry's references outside the lock.
	models.clear();
	lock_guard storageLck(registryStorageMtx_);
	registryStorage_.reset();
}

}  // namespace reindexer::embedding
