#include <array>
#include <chrono>
#include <future>
#include <optional>
#include <utility>
#include "core/cancelcontextpool.h"
#include "core/embedding/connectorpool.h"
#include "core/rdxcontext.h"
#include "gtest/gtest.h"

namespace reindexer_tests {
namespace {

using namespace reindexer;
using namespace std::chrono_literals;

constexpr auto kPoolTimeout = 5s;
constexpr auto kEndpoint = "http://127.0.0.1:1";

class [[nodiscard]] CheckoutContext final : public IRdxCancelContext {
public:
	std::future<void> Waiting() { return waiting_.get_future(); }
	bool IsCancelable() const noexcept override {
		if (!std::exchange(entered_, true)) {
			waiting_.set_value();
		}
		return true;
	}
	CancelType GetCancelType() const noexcept override { return deadline_.GetCancelType(); }
	std::optional<milliseconds> GetRemainingTimeout() const noexcept override { return deadline_.GetRemainingTimeout(); }

private:
	RdxDeadlineContext deadline_{kPoolTimeout};
	mutable std::promise<void> waiting_;
	mutable bool entered_ = false;
};

TEST(ConnectorPool, FailedCheckoutReturnsSlot) {
	ConnectorPool pool(PoolConfig{.connections = 1, .endpointUrl = "ftp://127.0.0.1:1"});
	for (int attempt = 0; attempt < 2; ++attempt) {
		const RdxDeadlineContext deadline(kPoolTimeout);
		const auto result = pool.GetConnector(RdxContext(lsn_t{}, &deadline));
		ASSERT_EQ(result.first.code(), errNetwork) << result.first.what();
		EXPECT_EQ(pool.ConnectionInUse(), 0u);
	}
}

TEST(ConnectorPool, ConcurrentWaitersCanAcquireBothReturnedSlots) {
	ConnectorPool pool(PoolConfig{.connections = 2, .endpointUrl = kEndpoint});
	std::array<CheckoutContext, 2> contexts;
	std::array<std::future<std::pair<Error, ConnectorPool::ConnectorProxy>>, 2> waiters;
	{
		const RdxDeadlineContext deadline(kPoolTimeout);
		const RdxContext ctx(lsn_t{}, &deadline);
		auto [firstErr, first] = pool.GetConnector(ctx);
		ASSERT_TRUE(firstErr.ok()) << firstErr.what();
		auto [secondErr, second] = pool.GetConnector(ctx);
		ASSERT_TRUE(secondErr.ok()) << secondErr.what();

		for (size_t i = 0; i < waiters.size(); ++i) {
			auto waiting = contexts[i].Waiting();
			waiters[i] = std::async(std::launch::async, [&, i] { return pool.GetConnector(RdxContext(lsn_t{}, &contexts[i])); });
			ASSERT_EQ(waiting.wait_for(kPoolTimeout), std::future_status::ready);
		}
	}
	{
		auto [firstErr, first] = waiters[0].get();
		auto [secondErr, second] = waiters[1].get();
		ASSERT_TRUE(firstErr.ok()) << firstErr.what();
		ASSERT_TRUE(secondErr.ok()) << secondErr.what();
		EXPECT_NE(&*first, &*second);
		EXPECT_EQ(pool.ConnectionInUse(), 2u);
	}
	EXPECT_EQ(pool.ConnectionInUse(), 0u);
}

TEST(ConnectorPool, ExhaustedPoolHonorsCancellationAndDeadline) {
	ConnectorPool pool(PoolConfig{.connections = 1, .endpointUrl = kEndpoint});
	const auto reserved = pool.GetConnector(RdxContext{});
	ASSERT_TRUE(reserved.first.ok()) << reserved.first.what();

	const auto expectError = [&](const IRdxCancelContext& ctx, ErrorCode code) {
		const auto result = pool.GetConnector(RdxContext(lsn_t{}, &ctx));
		EXPECT_EQ(result.first.code(), code);
		EXPECT_EQ(pool.ConnectionInUse(), 1u);
	};
	CancelContextImpl canceled;
	canceled.Cancel();
	expectError(canceled, errCanceled);
	expectError(RdxDeadlineContext(1ms), errTimeout);
}

}  // namespace
}  // namespace reindexer_tests
