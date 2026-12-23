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
#include "updates/updaterecord.h"

namespace reindexer_tests {

class [[nodiscard]] StorageTestReplication final : public reindexer::cluster::IDataReplicator, public reindexer::cluster::IDataSyncer {
public:
	reindexer::Error Replicate(reindexer::UpdatesContainer&& records, const std::function<void()>&,
							   const reindexer::RdxContext&) noexcept override {
		using reindexer::Error;
		try {
			for (const auto& record : records) {
				updates.push_back(record.Type());
			}
			return Error();
		} CATCH_AND_RETURN
	}
	reindexer::Error ReplicateAsync(reindexer::UpdatesContainer&& records, const reindexer::RdxContext& ctx) noexcept override {
		return Replicate(std::move(records), {}, ctx);
	}
	void AwaitInitialSync(const reindexer::NamespaceName&, const reindexer::RdxContext&) const override {}
	void AwaitInitialSync(const reindexer::RdxContext&) const override {}
	bool IsInitialSyncDone(const reindexer::NamespaceName&) const override { return true; }
	bool IsInitialSyncDone() const override { return true; }
	bool IsClusterNamespace(std::string_view) const override { return false; }
	std::vector<reindexer::updates::URType> updates;
};

}  // namespace reindexer_tests
