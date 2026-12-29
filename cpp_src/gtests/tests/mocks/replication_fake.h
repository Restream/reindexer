#pragma once

#include <functional>
#include <string_view>
#include <utility>
#include <vector>
#include "cluster/idatareplicator.h"
#include "core/namespace/namespacename.h"
#include "core/rdxcontext.h"
#include "tools/catch_and_return.h"
#include "tools/errors.h"
#include "tools/lsn.h"
#include "updates/updaterecord.h"

namespace reindexer_tests {

class [[nodiscard]] ReplicationFake final : public reindexer::cluster::IDataReplicator, public reindexer::cluster::IDataSyncer {
public:
	reindexer::Error Replicate(reindexer::UpdatesContainer&& records, const std::function<void()>& beforeWait,
							   const reindexer::RdxContext&) noexcept override {
		using reindexer::Error;
		try {
			if (beforeBegin && records.size() == 1 && records.front().Type() == reindexer::updates::URType::BeginTx) {
				beforeBegin();
			}
			const bool isCommit = records.size() == 1 && records.front().Type() == reindexer::updates::URType::CommitTx;
			if (isCommit && beforeCommit) {
				beforeCommit();
			}
			for (const auto& record : records) {
				updates.push_back(record.Type());
			}
			if (isCommit && afterCommit) {
				if (beforeWait) {
					beforeWait();
				}
				afterCommit(records.front().ExtLSN().LSN());
			}
			return Error();
		} CATCH_AND_RETURN
	}
	reindexer::Error ReplicateAsync(reindexer::UpdatesContainer&& records, const reindexer::RdxContext& ctx) noexcept override {
		return Replicate(std::move(records), {}, ctx);
	}
	void AwaitInitialSync(const reindexer::NamespaceName& name, const reindexer::RdxContext&) const override {
		if (!initialSyncDone) {
			onAwaitInitialSync(name);
		}
	}
	void AwaitInitialSync(const reindexer::RdxContext& ctx) const override { AwaitInitialSync({}, ctx); }
	bool IsInitialSyncDone(const reindexer::NamespaceName&) const override { return initialSyncDone; }
	bool IsInitialSyncDone() const override { return initialSyncDone; }
	bool IsClusterNamespace(std::string_view) const override { return false; }
	bool initialSyncDone = true;
	std::function<void(const reindexer::NamespaceName&)> onAwaitInitialSync;
	std::vector<reindexer::updates::URType> updates;
	std::function<void()> beforeBegin;
	std::function<void()> beforeCommit;
	std::function<void(reindexer::lsn_t)> afterCommit;
};

}  // namespace reindexer_tests
