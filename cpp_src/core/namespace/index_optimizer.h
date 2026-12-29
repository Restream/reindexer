#pragma once

#include <atomic>
#include <chrono>
#include <cstdint>
#include <memory>
#include <span>
#include "core/index/index.h"
#include "core/payload/payloadvalue.h"
#include "core/type_consts.h"
#include "estl/contexted_cond_var.h"
#include "estl/mutex.h"

namespace reindexer {

class Index;
class RdxContext;
class WasCanceled;

namespace index {
class ICancelable;
}

struct NamespaceConfigData;

class [[nodiscard]] IndexOptimizer {
public:
	using IndexesSpan = std::span<const std::unique_ptr<Index>>;

	struct [[nodiscard]] Context {
		std::string_view nsName;
		bool enablePerfCounters{false};
		bool skipTimeCheck{false};
		std::chrono::milliseconds lastUpdateTime{0};
		IndexesSpan indexes;
		std::span<const PayloadValue> items;
	};

	struct [[nodiscard]] Config {
		std::chrono::milliseconds optimizationTimeout{800};
		int optimizationSortWorkers{4};
	};

	IndexOptimizer() = default;
	IndexOptimizer(const IndexOptimizer& other)
		: optimizationState_{OptimizationState::None}, updateSortedContextMemory_{0}, cfg_{other.cfg_} {}

	bool IsOptimizationAvailable() const noexcept;
	bool IsOptimizationCompleted() const noexcept { return State() == OptimizationState::Completed; }
	void AwaitIdle(const RdxContext& ctx) const;
	int64_t UpdateSortedContextMemory() const noexcept { return updateSortedContextMemory_.load(std::memory_order_relaxed); }
	void ScheduleOptimization(IndexOptimization requestedOptimization) noexcept;
	void UpdateSortedIdxCount(IndexesSpan indexes, std::string_view nsName) noexcept;
	void TryOptimize(const Context& optCtx, const index::ICancelable& cancelable) noexcept;
	void SetConfig(std::string_view nsName, IndexesSpan indexes, const Config& newCfg);
	OptimizationState State() const noexcept { return optimizationState_.load(std::memory_order_acquire); }
	const std::atomic<OptimizationState>& StateRef() const noexcept { return optimizationState_; }

private:
	class UpdateSortedContext;

	unsigned getSortedIdxCount(IndexesSpan indexes) const noexcept;
	void tryOptimize(const Context& ctx, const index::ICancelable& cancelable);
	WasCanceled commitIndexes(size_t threadsCount, const Context& ctx, const index::ICancelable& cancelable);
	WasCanceled updateSortedIDs(size_t threadsCount, const Context& ctx, OptimizationState optState, const index::ICancelable& cancelable);

	std::atomic<OptimizationState> optimizationState_{OptimizationState::None};
	std::atomic_bool sortedIdsCorrupted_{false};
	std::atomic_int64_t updateSortedContextMemory_{0};
	mutable std::atomic_uint32_t running_{0};
	mutable mutex idleMtx_;
	mutable contexted_mutex_cond_var idleCond_;
	Config cfg_;
};

}  // namespace reindexer
