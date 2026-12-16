#pragma once

#include <memory>
#include <span>
#include "tools/errors.h"

namespace reindexer {

class Reindexer;

namespace embedding {

class ModelRegistry;

namespace detail {
struct PutState;
}  // namespace detail

/// One streaming upload of a model container, from BeginPut() to Finish() or Abort(). Calls must not overlap but may come from different
/// threads. The session keeps the registry alive, may outlive the database, and limits its body with the deadline of BeginPut().
class [[nodiscard]] PutSession {
public:
	PutSession() noexcept;
	~PutSession();
	PutSession(PutSession&& other) noexcept;
	PutSession& operator=(PutSession&& other) noexcept;
	PutSession(const PutSession&) = delete;
	PutSession& operator=(const PutSession&) = delete;

	/// @return errOK when the upload has started, otherwise the reason why BeginPut() refused it.
	Error Status() const noexcept { return status_; }
	/// @return True from a successful BeginPut() until Finish() or Abort().
	bool IsActive() const noexcept { return bool(state_); }
	/// Takes the next piece of the body. Bytes that break a rule of the container are never written. After an error only Abort() is
	/// accepted.
	/// @param data - The next non-empty piece of the container.
	/// @return errOK; the error of the container or of the disk; errTimeout after the deadline of the session; errTerminated after
	/// Shutdown() of the registry.
	Error Append(std::span<const char> data) noexcept;
	/// Checks the checksum, loads the model, runs the probe inference and commits. May take as long as the model load. The session ends
	/// whatever the result. The deadline of BeginPut() does not stop it.
	/// @return errOK; the error of the container, of the model or of the disk; errTerminated after Shutdown() of the registry.
	Error Finish() noexcept;
	/// Removes the upload directory and releases the name lock. After Shutdown() of the registry the directory is left to the database.
	void Abort() noexcept;

private:
	friend class ModelRegistry;
	friend class reindexer::Reindexer;
	explicit PutSession(Error status) noexcept;
	explicit PutSession(std::unique_ptr<detail::PutState>&& state) noexcept;

	std::unique_ptr<detail::PutState> state_;
	Error status_;
};

}  // namespace embedding
}  // namespace reindexer
