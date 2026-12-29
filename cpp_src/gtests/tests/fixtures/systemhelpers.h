#pragma once
#include <sys/types.h>
#include <string>
#include <vector>

namespace reindexer {
class Error;
}  // namespace reindexer

namespace reindexer_tests {

std::string GetExeFileName();
pid_t StartProcess(const std::string& program, const std::vector<std::string>& params);
reindexer::Error EndProcess(pid_t PID);
reindexer::Error WaitEndProcess(pid_t PID);
// Kills the process without the graceful shutdown and awaits its end
reindexer::Error KillProcess(pid_t PID) noexcept;

}  // namespace reindexer_tests
