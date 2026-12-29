#pragma once

#include <atomic>
#include <memory>
#include <string>
#include "config.h"
#include "loggerregistry.h"
#include "loggerwrapper.h"
#include "net/ev/ev.h"

#ifndef _WIN32
#include "pidfile.h"
#endif

namespace reindexer_server {
using namespace reindexer::net;

class HTTPServer;
class RPCServer;
class ClusterManagementServer;
class DBManager;
struct IDBManagerStatsCollector;
struct IRPCServerStatsCollector;

class [[nodiscard]] ServerImpl {
public:
	ServerImpl(ServerMode mode);
	~ServerImpl();

	reindexer::Error InitFromCLI(int argc, char* argv[]);
	reindexer::Error InitFromYAML(const std::string& yaml);
	reindexer::Error InitFromFile(const char* filepath);
	int Start();
	void Stop() noexcept;
	void EnableHandleSignals(bool enable = true) noexcept { enableHandleSignals_ = enable; }
	DBManager& GetDBManager() noexcept { return *dbMgr_; }
	bool IsReady() const noexcept { return storageLoaded_.load(); }
	bool IsRunning() const noexcept { return running_.load(); }
	void ReopenLogFiles();
	std::string GetCoreLogPath() const;

protected:
	int run();
	reindexer::Error init();

private:
	reindexer::Error daemonize();

private:
	ServerConfig config_;
	LoggerRegistry loggerRegistry_;
	LoggerWrapper logger_;

#ifndef _WIN32
	PidFile pid_;
#endif
	std::unique_ptr<DBManager> dbMgr_;

private:
	std::atomic_bool storageLoaded_;
	std::atomic_bool running_;
	bool enableHandleSignals_ = false;
	ev::async async_;
	ev::dynamic_loop loop_;
	ServerMode mode_ = ServerMode::Builtin;
};
}  // namespace reindexer_server
