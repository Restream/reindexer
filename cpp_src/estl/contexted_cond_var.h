#pragma once

#include <condition_variable>
#include <string_view>
#include <utility>
#include "condition_variable.h"
#include "contexted_locks.h"

namespace reindexer {
namespace details {

template <typename cond_var>
class [[nodiscard]] contexted_cond_var_impl {
public:
	using cond_var_t = cond_var;

	explicit contexted_cond_var_impl(milliseconds check_interval = kDefaultCondChkTime) : _M_check_interval(check_interval) {}
	contexted_cond_var_impl(const contexted_cond_var_impl&) = delete;
	contexted_cond_var_impl(contexted_cond_var_impl&&) = delete;
	contexted_cond_var_impl& operator=(const contexted_cond_var_impl&) = delete;
	contexted_cond_var_impl& operator=(contexted_cond_var_impl&&) = delete;

	template <typename Lock, typename Predicate, typename Context>
	void wait(Lock& lock, Predicate predicate, const Context& context) {
		using namespace std::string_view_literals;
		if (_M_check_interval.count() > 0 && context.IsCancelable()) {
			while (!_M_cond_var.wait_for(lock, _M_check_interval, predicate)) {
				ThrowOnCancel(context, "Context was canceled or timed out (condition variable)"sv);
			}
		} else {
			_M_cond_var.wait(lock, std::move(predicate));
		}
	}

	void notify_all() noexcept { _M_cond_var.notify_all(); }
	void notify_one() noexcept { _M_cond_var.notify_one(); }

private:
	cond_var_t _M_cond_var;
	milliseconds _M_check_interval;
};

}  // namespace details

using contexted_cond_var = details::contexted_cond_var_impl<std::condition_variable_any>;
using contexted_mutex_cond_var = details::contexted_cond_var_impl<condition_variable>;

}  // namespace reindexer
