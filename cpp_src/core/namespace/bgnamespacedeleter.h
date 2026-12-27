#pragma once

#include <algorithm>
#include "namespaceimpl.h"
#include "tools/logger.h"

namespace reindexer {

class [[nodiscard]] BackgroundNamespaceDeleter {
public:
	void Add(NamespaceImpl::Ptr ns) noexcept {
		try {
			lock_guard lck(mtx_);
			// Duplicate owners in the queue would prevent unique() from ever succeeding.
			if (std::find(namespaces_.begin(), namespaces_.end(), ns) == namespaces_.end()) {
				namespaces_.emplace_back(std::move(ns));
			}
		} catch (std::exception& e) {
			logFmt(LogError, "Unable to queue a namespace for background deletion: '{}'. Remaining owners will destroy it synchronously",
				   e.what());
		}
	}
	void DeleteUnique() noexcept {
		unique_lock lck(mtx_);
		for (auto it = namespaces_.begin(); it != namespaces_.end();) {
			if (it->unique()) {
				auto ns = std::move(*it);
				it = namespaces_.erase(it);
				lck.unlock();
				ns.reset();
				lck.lock();
			} else {
				++it;
			}
		}
	}

private:
	mutex mtx_;
	elist<NamespaceImpl::Ptr> namespaces_;
};

}  // namespace reindexer
