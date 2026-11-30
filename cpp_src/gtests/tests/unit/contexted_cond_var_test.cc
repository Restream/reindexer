#include "estl/contexted_cond_var.h"
#include <chrono>
#include <future>
#include "core/cancelcontextpool.h"
#include "core/rdxcontext.h"
#include "estl/lock.h"
#include "estl/mutex.h"
#include "estl/shared_mutex.h"
#include "gtest/gtest.h"
#include "tools/scope_guard.h"

namespace reindexer_tests {
namespace {

using namespace reindexer;
using namespace std::chrono_literals;

constexpr auto kWaitTimeout = 5s;

template <typename CondVar, typename Mutex, typename WaitLock>
struct [[nodiscard]] WaitTestState {
	explicit WaitTestState(milliseconds interval = 5ms) : cond(interval) {}

	void Publish() {
		{
			lock_guard lock(mtx);
			ready = true;
		}
		cond.notify_all();
	}

	template <typename Action>
	void ExpectWait(const RdxContext& ctx, ErrorCode expected, Action duringWait) {
		std::promise<void> entered, rechecked;
		auto waiter = std::async(std::launch::async, [&] {
			WaitLock lock(mtx);
			int checks = 0;
			try {
				cond.wait(
					lock,
					[&] {
						++checks;
						if (checks == 1) {
							entered.set_value();
						} else if (checks == 2) {
							rechecked.set_value();
						}
						return ready;
					},
					ctx);
				EXPECT_TRUE(ready);
			} catch (const Error& err) {
				EXPECT_TRUE(lock.owns_lock());
				return err.code();
			}
			EXPECT_TRUE(lock.owns_lock());
			return errOK;
		});
		auto cleanup = MakeScopeGuard([this]() noexcept { Publish(); });
		ASSERT_EQ(entered.get_future().wait_for(kWaitTimeout), std::future_status::ready);
		duringWait(rechecked.get_future(), waiter);
		ASSERT_EQ(waiter.wait_for(kWaitTimeout), std::future_status::ready);
		EXPECT_EQ(waiter.get(), expected);
		cleanup.Disable();
	}

	CondVar cond;
	Mutex mtx;
	bool ready = false;
};

using MutexWait = WaitTestState<contexted_mutex_cond_var, mutex, unique_lock<mutex>>;
using SharedWait = WaitTestState<contexted_cond_var, shared_timed_mutex, shared_lock<shared_timed_mutex>>;

template <typename Test>
void testBothLocks(Test test) {
	{
		SCOPED_TRACE("mutex");
		MutexWait state;
		test(state);
	}
	{
		SCOPED_TRACE("shared lock");
		SharedWait state;
		test(state);
	}
}

TEST(ContextedCondVar, ReadyPredicateWinsOnEntry) {
	CancelContextImpl canceled;
	canceled.Cancel();
	testBothLocks([&](auto& state) {
		state.ready = true;
		state.ExpectWait(RdxContext(lsn_t{}, &canceled), errOK, [](auto&&, auto&) {});
	});
}

TEST(ContextedCondVar, NonCancelableWaitIgnoresFalseNotification) {
	testBothLocks([](auto& state) {
		state.ExpectWait(RdxContext{}, errOK, [&](auto rechecked, auto& waiter) {
			{
				lock_guard lock(state.mtx);
				state.cond.notify_one();
			}
			ASSERT_EQ(rechecked.wait_for(kWaitTimeout), std::future_status::ready);
			EXPECT_EQ(waiter.wait_for(0ms), std::future_status::timeout);
			state.Publish();
		});
	});
}

TEST(ContextedCondVar, ReportsCancellationAndDeadlineWithoutNotification) {
	testBothLocks([](auto& state) {
		CancelContextImpl ctx;
		state.ExpectWait(RdxContext(lsn_t{}, &ctx), errCanceled, [&](auto rechecked, auto&) {
			ASSERT_EQ(rechecked.wait_for(kWaitTimeout), std::future_status::ready);
			ctx.Cancel();
		});
		const RdxDeadlineContext expired(RdxDeadlineContext::ClockT::now_coarse() - 1ms);
		state.ExpectWait(RdxContext(lsn_t{}, &expired), errTimeout, [](auto&&, auto&) {});
	});
}

TEST(ContextedCondVar, PredicatePublishedBeforeTimedRecheckWins) {
	testBothLocks([](auto& state) {
		CancelContextImpl ctx;
		state.ExpectWait(RdxContext(lsn_t{}, &ctx), errOK, [&](auto rechecked, auto&) {
			ASSERT_EQ(rechecked.wait_for(kWaitTimeout), std::future_status::ready);
			lock_guard lock(state.mtx);
			state.ready = true;
			ctx.Cancel();
		});
	});
}

TEST(ContextedCondVar, ZeroIntervalWaitsForPublicationAfterCancellation) {
	MutexWait state(0ms);
	CancelContextImpl ctx;
	state.ExpectWait(RdxContext(lsn_t{}, &ctx), errOK, [&](auto, auto& waiter) {
		ctx.Cancel();
		EXPECT_EQ(waiter.wait_for(2 * kDefaultCondChkTime), std::future_status::timeout);
		state.Publish();
	});
}

}  // namespace
}  // namespace reindexer_tests
