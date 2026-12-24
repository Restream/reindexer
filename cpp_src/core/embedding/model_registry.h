#pragma once

#include <atomic>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>
#include "core/activity/activity.h"
#include "core/embedding/embedding_module.h"
#include "core/embedding/model_metadata.h"
#include "core/embedding/put_session.h"
#include "core/reindexerconfig.h"
#include "core/storage/storagetype.h"
#include "estl/condition_variable.h"
#include "estl/fast_hash_set.h"
#include "estl/mutex.h"
#include "estl/shared_mutex.h"
#include "tools/clock.h"
#include "tools/errors.h"

namespace reindexer {

class RdxContext;

namespace builders {
class JsonBuilder;
}  // namespace builders
using builders::JsonBuilder;

namespace datastorage {
class IDataStorage;
}  // namespace datastorage

namespace embedding {

class ModelRegistry;

namespace detail {
struct ModelEntry;
}  // namespace detail

/// Loaded: ready for inference. Error: the model failed to load when the database opened, or its record is unreadable; it can be deleted.
enum class [[nodiscard]] ModelState : uint8_t { Loaded, Error };

/// Which default prefix of the model an inference uses: the query one for query_embedder, the passage one for upsert_embedder.
enum class [[nodiscard]] InferencePurpose : uint8_t { Query, Passage };

/// The value of the KV record model/<name>. Writing the record is the commit of an upload: the generation it names is the one in force.
struct [[nodiscard]] ModelRecord {
	uint64_t generation = 0;
	/// MD5 of the container without its 64-byte prefix, that is, of the table of contents and the payload. It is declared in the prefix
	/// and verified on upload; 32 lower case hex digits.
	std::string checksum;
	/// model.name and model.source of metadata.json. The source is empty when the container has none.
	std::string modelName;
	std::string modelSource;
	uint32_t dimension = 0;
	/// Stored in JSON under the name that metadata.json uses.
	ModelMetadata::Pooling pooling = ModelMetadata::Pooling::Mean;
	bool normalize = false;
	uint32_t maxLength = 0;
	std::string defaultQueryPrefix;
	std::string defaultPassagePrefix;
	uint64_t containerSize = 0;
	uint64_t unpackedSize = 0;
	/// Time of the commit, milliseconds since the Unix epoch.
	int64_t createdAt = 0;
	/// The table of contents of the container. The startup computes the checksum again from the files of the generation.
	std::vector<ContainerEntry> files;

	/// @return The JSON text of the KV record.
	std::string ToJson() const;
	/// Throws Error(errParseJson) for invalid JSON, missing or mistyped fields, unknown pooling or an empty file list.
	/// @param json - The value of the KV record.
	/// @return The parsed record.
	static ModelRecord FromJson(std::string_view json);
};

/// What List() reports about one model.
struct [[nodiscard]] ModelStatus {
	void GetJSON(JsonBuilder& builder) const;

	std::string name;
	ModelState state = ModelState::Error;
	/// The reason of the Error state, empty otherwise.
	std::string error;
	ModelRecord record;
	/// The bytes of the private arena of the inference session, as model_info reports them during List(); not the whole memory of the
	/// model. Empty when the model is not loaded or model_info fails.
	std::optional<uint64_t> memoryUsageBytes;
};

/// Test hooks in PUT, DELETE and the startup: a step can fail, wait, or copy the database directory to simulate a crash. Production code
/// sets no injector.
class [[nodiscard]] FaultInjector {
public:
	enum class [[nodiscard]] Point : uint8_t {
		PutCreateFiles,			 ///< After the table of contents, before the files are created; an error stands for a full filesystem.
		PutPrepareNode,			 ///< Before the map node is allocated; an error stands for the allocation failure.
		PutBeforeCommit,		 ///< The new generation is complete on disk and loaded, KV still names the old one.
		PutCommit,				 ///< Instead of the KV write; an error stands for a write that did not reach the journal.
		PutCommitSync,			 ///< After the KV write, instead of its result; an error stands for a failed sync that leaves the record.
		PutAfterCommit,			 ///< The new model is published, the old generation is still on disk; an error is ignored.
		PutRemoveOldGeneration,	 ///< Instead of removing the old generation; an error stands for a failed removal.
		DeleteCommit,			 ///< Instead of the KV delete; an error stands for the write failure.
		DeleteAfterCommit,		 ///< The key is gone, the directory is still on disk; an error is ignored.
		DeleteRemoveDirectory,	 ///< Instead of removing the model directory; an error stands for a failed removal.
		RegistryScan,			 ///< Before the startup scan reads a record; an error ends the scan, and the cursor reports no error.
		RegistryScanStatus,		 ///< Instead of the status of the cursor after the startup scan; an error stands for a read error.
	};

	virtual ~FaultInjector() = default;
	/// PutAfterCommit and DeleteAfterCommit ignore the result.
	/// @param point - The current fault injection point.
	/// @return errOK to continue or an error to simulate a failure.
	virtual Error At(Point point) noexcept = 0;
};

/// The right to run inference on a loaded model. The lease keeps the model and its handle alive, also after DELETE, a replacement or
/// Shutdown() has removed the model from the registry; it holds no lock.
class [[nodiscard]] InferenceLease {
public:
	InferenceLease() noexcept = default;
	InferenceLease(InferenceLease&&) noexcept = default;
	InferenceLease& operator=(InferenceLease&&) noexcept = default;
	InferenceLease(const InferenceLease&) = delete;
	InferenceLease& operator=(const InferenceLease&) = delete;

	/// The handle of the model. Valid while the lease is.
	const Module::ModelHandle& Handle() const noexcept;
	uint64_t Generation() const noexcept;
	uint32_t Dimension() const noexcept;
	/// The default prefix of the purpose the lease was taken for. Valid while the lease is.
	std::string_view DefaultPrefix() const noexcept;
	void Release() noexcept { entry_.reset(); }

private:
	friend class ModelRegistry;

	std::shared_ptr<const detail::ModelEntry> entry_;
	InferencePurpose purpose_ = InferencePurpose::Query;
};

/// Owns the models of one database. The public methods are thread-safe, except EnableStorage(), which runs before them, and Shutdown(),
/// which must not run in parallel with itself.
/// PUT and DELETE reserve the name before changing the registry.
/// Acquire() copies the shared pointer to the entry under modelsMtx_. Inference waits for a module slot after the lock is released.
class [[nodiscard]] ModelRegistry : public std::enable_shared_from_this<ModelRegistry> {
public:
	/// Replaceable parts, for tests. Production code uses the defaults.
	struct [[nodiscard]] Dependencies {
		/// Free disk space for the check before the body. Null means std::filesystem::space() of the models directory.
		std::function<Error(uint64_t& bytes)> freeDiskSpace;
		/// The clock of the session deadlines; must not throw. Null means steady_clock_w::now().
		std::function<steady_clock_w::time_point()> now;
		FaultInjector* faults = nullptr;
	};

	static constexpr size_t kMaxNameLength = 255;
	/// The largest Content-Length of one model container: 10 GiB.
	static constexpr uint64_t kMaxContainerSize = 10ULL << 30;
	/// Fixed input of the probe inference.
	static constexpr std::string_view kProbeText = "Reindexer embedding probe";
	/// Under `!embedders/models/`, `registry.<leveldb|rocksdb>/` holds the KV registry, `.tmp/` holds uploads
	/// and `<name>/gen-N/` holds model files.
	static constexpr std::string_view kModelsDirName = "models";

	/// The configuration belongs to the database that owns the registry; every model load gets it unchanged.
	explicit ModelRegistry(EmbeddingRuntimeConfig config);
	ModelRegistry(EmbeddingRuntimeConfig config, Dependencies deps);
	~ModelRegistry();
	ModelRegistry(const ModelRegistry&) = delete;
	ModelRegistry& operator=(const ModelRegistry&) = delete;

	/// Whether the database at `dbPath` has models: its models directory holds something besides the KV registries and .tmp.
	/// @param dbPath - The directory of the database.
	/// @param has - Receives the answer.
	/// @return errOK, or the error of the filesystem.
	static Error HasModels(const std::string& dbPath, bool& has) noexcept;

	/// Creates the models of the database at `fromDbPath` in its copy at `toDbPath`: copies the KV registry into one of the type `toType`
	/// and hard links the model files, or copies them. Neither database may be open, and the copy must not have a models directory.
	/// TODO #2601: Not called and not tested. reindexer_tool refuses to convert databases with models.
	/// @param fromDbPath - The directory of the source database.
	/// @param fromType - The storage type of the source database.
	/// @param toDbPath - The directory of the copy.
	/// @param toType - The storage type of the copy.
	/// @return errOK, or the error of the storage or of the filesystem.
	static Error ConvertStorage(const std::string& fromDbPath, datastorage::StorageType fromType, const std::string& toDbPath,
								datastorage::StorageType toType) noexcept;

	/// Opens the KV registry, removes the garbage and loads the models one by one. Before the load the files of a model are checked
	/// against the checksum of its container. A model with changed files or a failed load gets the Error state. A failure of the registry
	/// itself is returned, and later BeginPut(), Delete(), List() and Acquire() return it too.
	/// @param dbStoragePath - The directory of the database.
	/// @param type - The storage type of the database; the KV registry uses the same type.
	/// @return errOK, or the failure of the registry.
	Error EnableStorage(const std::string& dbStoragePath, datastorage::StorageType type) noexcept
		RX_EXCLUDES(registryStorageMtx_, modelsMtx_);
	/// Waits for the running calls that touch the files of the database, then drops the models and closes the KV registry. Must not run
	/// inside a call of the registry, such as in a log writer.
	void Shutdown() noexcept RX_EXCLUDES(modelsMtx_, registryStorageMtx_);

	/// The checks before the body: the name, the size, the storage, a library that has already failed, then the name lock and the free
	/// disk space. A canceled or timed out request is refused.
	/// @param name - Name of the model; the case is ignored.
	/// @param contentLength - Size of the whole container, in bytes.
	/// @param ctx - Request context. Its deadline also limits Append(). AppendUploadActivities() lists only sessions with an activity.
	/// @return The session. Its Status() holds the reason when the upload cannot start: errConflict when the name is busy.
	PutSession BeginPut(std::string_view name, uint64_t contentLength, const RdxContext& ctx) noexcept RX_EXCLUDES(modelsMtx_, uploadsMtx_);
	/// Removes the KV record and the in-memory entry. Existing leases remain valid. File cleanup is best effort.
	/// Rejects canceled or expired requests.
	/// @param name - Name of the model; the case is ignored.
	/// @param ctx - Context of the request.
	/// @return errOK; errNotFound when there is no such model; errConflict when the name is busy; the error of the storage.
	Error Delete(std::string_view name, const RdxContext& ctx) noexcept RX_EXCLUDES(modelsMtx_, registryStorageMtx_);
	/// All models, in name order.
	/// @param out - Receives the models.
	/// @return errOK, or the failure of the registry.
	Error List(std::vector<ModelStatus>& out) const noexcept RX_EXCLUDES(modelsMtx_);
	/// The models in the Error state as one error. The failure of the registry is returned instead when the models directory holds models
	/// or cannot be read.
	/// @return errOK when no model failed; otherwise the failure of the registry, or an error that names each failed model and its reason.
	Error LoadErrors() const noexcept RX_EXCLUDES(modelsMtx_);
	/// The only entry point of inference.
	/// @param name - Name of the model; the case is ignored.
	/// @param purpose - Which default prefix the lease gives.
	/// @param out - Receives the lease. Any previous lease is released even on error.
	/// @return errOK; an error when the model does not exist or is not loaded.
	Error Acquire(std::string_view name, InferencePurpose purpose, InferenceLease& out) const noexcept RX_EXCLUDES(modelsMtx_);
	/// @return The sum of the known ModelStatus::memoryUsageBytes over the models in the registry.
	uint64_t MemoryUsage() const noexcept RX_EXCLUDES(modelsMtx_);
	/// Adds the active upload sessions to the activities for #activitystats. A session has the activity of its BeginPut() call and is not
	/// added while that call is still in `out`. A session begun without an activity is not shown.
	/// @param out - The activities of the running calls; receives the sessions.
	void AppendUploadActivities(std::vector<Activity>& out) const RX_EXCLUDES(uploadsMtx_);

private:
	friend class PutSession;
	friend struct detail::PutState;
	using EntryPtr = std::shared_ptr<detail::ModelEntry>;
	using ModelsMap = std::map<std::string, EntryPtr, std::less<>>;

	// An entry of busyNames_, released by the destructor. The name stays readable after the release.
	class [[nodiscard]] NameLock {
	public:
		NameLock() noexcept = default;
		NameLock(ModelRegistry& owner, std::string name) noexcept : owner_(&owner), name_(std::move(name)) {}
		~NameLock() { Release(); }
		NameLock(NameLock&& other) noexcept : owner_(other.owner_), name_(std::move(other.name_)) { other.owner_ = nullptr; }
		NameLock& operator=(NameLock&& other) noexcept;
		NameLock(const NameLock&) = delete;
		NameLock& operator=(const NameLock&) = delete;

		const std::string& Name() const& noexcept { return name_; }
		auto Name() const&& = delete;
		void Release() noexcept;

	private:
		ModelRegistry* owner_ = nullptr;
		std::string name_;
	};

	// Counts the running calls that touch the files of the database, so that Shutdown() can wait for them. A closed gate admits none.
	class [[nodiscard]] OperationGate {
	public:
		// The admission of one call, ended by the destructor. Empty when the gate is closed.
		class [[nodiscard]] Pass {
		public:
			~Pass() {
				if (gate_) {
					gate_->leave();
				}
			}
			Pass(const Pass&) = delete;
			Pass& operator=(const Pass&) = delete;
			explicit operator bool() const noexcept { return gate_ != nullptr; }

		private:
			friend class OperationGate;
			explicit Pass(OperationGate* gate) noexcept : gate_(gate) {}

			OperationGate* const gate_;
		};

		Pass Enter() noexcept RX_EXCLUDES(mtx_);
		// Admits nothing more and waits until every admitted call has ended. Returns false when the gate was closed before.
		bool Close() noexcept RX_EXCLUDES(mtx_);
		// Set when the closing starts. A long call checks it between its steps to stop early.
		const std::atomic<bool>& Closing() const noexcept { return closing_; }

	private:
		void leave() noexcept RX_EXCLUDES(mtx_);

		mutex mtx_;
		condition_variable cv_;
		size_t admitted_ RX_GUARDED_BY(mtx_) = 0;
		std::atomic<bool> closing_{false};
	};

	struct [[nodiscard]] StoredModel;

	// Lower case and checked name: the characters validateObjectName() allows without special ones, at most 255 bytes.
	static Error normalizeName(std::string_view name, std::string& out) noexcept;
	Error checkStorage() const noexcept;
	Error beginPut(std::string_view name, uint64_t contentLength, const RdxContext& ctx, PutSession& out) noexcept
		RX_EXCLUDES(modelsMtx_, uploadsMtx_);
	Error tryLockName(const std::string& name, NameLock& out) noexcept RX_EXCLUDES(modelsMtx_);
	void unlockName(const std::string& name) noexcept RX_EXCLUDES(modelsMtx_);
	void listUpload(Activity&& activity) RX_EXCLUDES(uploadsMtx_);
	void unlistUpload(unsigned activityId) noexcept RX_EXCLUDES(uploadsMtx_);
	Error fault(FaultInjector::Point point) const noexcept;
	steady_clock_w::time_point now() const noexcept;
	void throwIfClosing() const;

	std::vector<StoredModel> readRegistry() RX_REQUIRES(registryStorageMtx_);
	bool recordExists(std::string_view name) RX_EXCLUDES(registryStorageMtx_);
	void collectGarbage(const std::vector<StoredModel>& stored) RX_EXCLUDES(registryStorageMtx_);
	ModelsMap loadModels(std::vector<StoredModel>&& stored) const;
	Module::ModelHandle loadModel(const std::string& dir, uint32_t dimension, std::string_view probePrefix) const;
	uint64_t allocateGeneration() RX_EXCLUDES(registryStorageMtx_);
	void finishPut(detail::PutState& state) RX_EXCLUDES(registryStorageMtx_, modelsMtx_);
	void removeAfterCommit(std::string_view name, std::optional<uint64_t> generation, FaultInjector::Point point) const noexcept;

	std::string modelDir(std::string_view name) const;
	std::string generationDir(std::string_view name, uint64_t generation) const;

	const EmbeddingRuntimeConfig config_;
	const Dependencies deps_;

	// EnableStorage() sets the paths before concurrent use.
	std::string modelsDir_;
	std::string tmpDir_;
	std::atomic<bool> storageReady_{false};
	Error storageError_;

	OperationGate gate_;

	// The locks are never nested, and none is held during encode or a model load.
	mutable shared_mutex modelsMtx_;
	ModelsMap models_ RX_GUARDED_BY(modelsMtx_);
	fast_hash_set<std::string> busyNames_ RX_GUARDED_BY(modelsMtx_);

	mutex registryStorageMtx_;
	std::unique_ptr<datastorage::IDataStorage> registryStorage_ RX_GUARDED_BY(registryStorageMtx_);
	uint64_t lastGeneration_ RX_GUARDED_BY(registryStorageMtx_) = 0;

	// The activities of the active upload sessions, for #activitystats.
	mutable mutex uploadsMtx_;
	std::vector<Activity> uploads_ RX_GUARDED_BY(uploadsMtx_);
};

}  // namespace embedding
}  // namespace reindexer
