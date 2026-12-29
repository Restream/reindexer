#include "tx_concurrent_inserter.h"
#include "core/index/float_vector/float_vector_index.h"
#include "core/transaction/localtransaction.h"
#include "namespaceimpl.h"
#include "tools/logger.h"

namespace reindexer {

TransactionContext::TransactionContext(const NamespaceImpl& ns, const LocalTransaction& tx) {
	const size_t expectedRows = tx.GetSteps().size();
	for (size_t field = 1, total = ns.indexes().firstCompositePos(); field < total; ++field) {
		Index& idx = *ns.indexes()[field];
		if (idx.IsSupportMultithreadTransactions()) {
			indexesData_.emplace_back(field, expectedRows, FloatVectorDimension(idx.Opts().FloatVector().Dimension()));
		}
	}
}

void TransactionConcurrentInserter::operator()(const TransactionContext& ctx) noexcept {
	std::vector<std::thread> threads;
	threads.reserve(threads_);

	std::atomic<size_t> nextId{0};
	for (size_t i = 0; i < threads_; ++i) {
		threads.emplace_back([this](std::atomic<size_t>& nextId, const TransactionContext& ctx) noexcept { threadFn(nextId, ctx); },
							 std::reference_wrapper(nextId), std::reference_wrapper(ctx));
	}

	for (auto& th : threads) {
		th.join();
	}
}

#define kThreadErrorFormat "[{}] Unable to concurrently index item: '{}'"

void TransactionConcurrentInserter::threadFn(std::atomic<size_t>& nextId, const TransactionContext& ctx) noexcept {
	const PayloadType pt(ns_.payloadType());

	for (size_t i = nextId.fetch_add(1, std::memory_order_relaxed); i < ctx.Buckets(); i = nextId.fetch_add(1, std::memory_order_relaxed)) {
		if (auto [field, vec] = ctx[i]; vec->IsValid()) {
			try {
				assertrx_dbg(field > 0);
				assertrx_dbg(field < size_t(ns_.indexes().firstCompositePos()));
				assertrx_dbg(dynamic_cast<FloatVectorIndex*>(ns_.indexes()[field].get()));
				const auto id = vec->id;
				Payload pl(pt, ns_.items_[id.RowId()]);
				if (pl.GetFieldLen(field) <= id.ArrayIndex()) {
					// if in intermediate transaction step the array is longer than in the result version, then skip its tail
					continue;
				}
				auto& idx = *static_cast<FloatVectorIndex*>(ns_.indexes()[field].get());
				bool needClearCache{false};
				auto value = idx.UpsertConcurrent(Variant{ConstFloatVectorView{vec->vec}, Variant::noHold}, id, needClearCache);
				assertrx(ns_.items_.exists(id.RowId()));
				pl.Set(field, id.ArrayIndex(), value);
			} catch (std::exception& e) {
				// TODO: Probably this error handling should be improved. Currently assuming that it's better to crash, than loss data
				// Possible solution is to set an empty vector view and throw exception, but we do not support empty vector view currently
				// (those views will crash on assertion at any call)
				assertf(false, kThreadErrorFormat, ns_.name_, e.what());
				logFmt(LogError, kThreadErrorFormat, ns_.name_, e.what());
				std::terminate();
			} catch (...) {
				assertf(false, kThreadErrorFormat, ns_.name_, "<unknown exception>");
				logFmt(LogError, kThreadErrorFormat, ns_.name_, "<unknown exception>");
				std::terminate();
			}
		}
	}
}

}  // namespace reindexer
