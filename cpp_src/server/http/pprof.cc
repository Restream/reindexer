#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <memory>
#include <string>
#include <string_view>
#include "apifactory.h"
#include "debug/resolver.h"
#include "net/http/router.h"
#include "tools/serilize/wrserializer.h"
#include "tools/stringstools.h"

#if REINDEX_WITH_GPERFTOOLS || REINDEX_WITH_JEMALLOC
#include <tuple>
#include "tools/fsops.h"
#endif
#if REINDEX_WITH_GPERFTOOLS
#include <chrono>
#include <thread>
#include "server/pprof/gperf_profiler.h"
#include "tools/alloc_ext/tc_malloc_extension.h"
#elif REINDEX_WITH_JEMALLOC
#include "tools/alloc_ext/je_malloc_extension.h"
#endif

namespace reindexer_server::http_api {
namespace {

class [[nodiscard]] Pprof final : public IHTTPApi {
public:
	void Attach(http::Router& router) override {
		router.GET<Pprof, &Pprof::profile>("/debug/pprof/profile", this);
		router.GET<Pprof, &Pprof::profile>("/pprof/profile", this);
		router.GET<Pprof, &Pprof::profileHeap>("/debug/pprof/heap", this);
		router.GET<Pprof, &Pprof::profileHeap>("/pprof/heap", this);
		router.GET<Pprof, &Pprof::growth>("/debug/pprof/growth", this);
		router.GET<Pprof, &Pprof::growth>("/pprof/growth", this);
		router.GET<Pprof, &Pprof::cmdLine>("/debug/pprof/cmdline", this);
		router.GET<Pprof, &Pprof::cmdLine>("/pprof/cmdline", this);
		router.GET<Pprof, &Pprof::symbol>("/debug/pprof/symbol", this);
		router.POST<Pprof, &Pprof::symbol>("/debug/pprof/symbol", this);
		router.GET<Pprof, &Pprof::symbol>("/pprof/symbol", this);
		router.POST<Pprof, &Pprof::symbol>("/pprof/symbol", this);
		router.POST<Pprof, &Pprof::symbol>("/symbolz", this);
	}

private:
	int profile(http::Context& ctx);
	int profileHeap(http::Context& ctx);
	int growth(http::Context& ctx);
	int cmdLine(http::Context& ctx);
	int symbol(http::Context& ctx);

	static void resolveSymbol(std::uintptr_t ptr, reindexer::WrSerializer& out);
};

int Pprof::profile(http::Context& ctx) {
#if REINDEX_WITH_GPERFTOOLS
	long long seconds = 30;
	std::string_view secondsParam;
	const auto filePath = reindexer::fs::JoinPath(reindexer::fs::GetTempDir(), "reindexer_server.profile");

	for (auto p : ctx.request->params) {
		if (p.name == "seconds") {
			secondsParam = p.val;
		}
	}

	if (secondsParam.length()) {
		seconds = reindexer::stoi(secondsParam);
	}
	if (seconds < 1) {
		seconds = 30;
	}

	if (reindexer::alloc_ext::TCMallocIsAvailable()) {
		if (std::getenv("HEAPPROFILE")) {
			return ctx.String(http::StatusForbidden,
							  "Environment variable HEAPPROFILE is set. Unable to use CPU profiling, when heap profiling is enabled - "
							  "TCMalloc may deadlock");
		}
		if (std::getenv("TCMALLOC_SAMPLE_PARAMETER")) {
			return ctx.String(http::StatusForbidden,
							  "Environment variable TCMALLOC_SAMPLE_PARAMETER is set. Unable to use CPU profiling, when heap profiling is "
							  "enabled - TCMalloc may deadlock");
		}

		std::ignore = pprof::ProfilerStart(filePath.c_str());
	}
	std::this_thread::sleep_for(std::chrono::seconds(seconds));
	if (reindexer::alloc_ext::TCMallocIsAvailable()) {
		pprof::ProfilerStop();
	}
	std::string content;
	if (reindexer::fs::ReadFile(filePath, content) < 0) {
		return ctx.String(http::StatusNotFound, "Profile file not found");
	}
	return ctx.String(http::StatusOK, content);
#else
	return ctx.String(http::StatusInternalServerError, "Reindexer was compiled without gperftools. CPU profiling is not available");
#endif
}

int Pprof::profileHeap(http::Context& ctx) {
#if REINDEX_WITH_GPERFTOOLS
	if (pprof::GperfProfilerIsAvailable()) {
		if (std::getenv("HEAPPROFILE")) {
			char* profile = pprof::GetHeapProfile();
			int res = ctx.String(http::StatusOK, profile);
			std::free(profile);
			return res;
		}
		std::string profile;
		reindexer::alloc_ext::instance()->GetHeapSample(&profile);
		return ctx.String(http::StatusOK, profile);
	} else {
		return ctx.String(http::StatusInternalServerError, "Reindexer was compiled with gperftools, but was not able to link it properly");
	}
#elif REINDEX_WITH_JEMALLOC
	std::string content;
	const auto filePath = reindexer::fs::JoinPath(reindexer::fs::GetTempDir(), "reindexer_server.heapprofile");
	const char* path = filePath.c_str();

	std::ignore = reindexer::alloc_ext::mallctl("prof.dump", nullptr, nullptr, static_cast<void*>(&path), sizeof(path));
	if (reindexer::fs::ReadFile(filePath, content) < 0) {
		return ctx.String(http::StatusNotFound, "Profile file not found");
	}
	return ctx.String(http::StatusOK, content);

#else
	return ctx.String(http::StatusInternalServerError, "Reindexer was compiled without gperftools or jemalloc. Profiling is not available");
#endif
}

int Pprof::growth(http::Context& ctx) {
#if REINDEX_WITH_GPERFTOOLS
	if (reindexer::alloc_ext::TCMallocIsAvailable()) {
		std::string output;
		reindexer::alloc_ext::instance()->GetHeapGrowthStacks(&output);
		return ctx.String(http::StatusOK, output);
	} else {
		return ctx.String(http::StatusInternalServerError, "Reindexer was compiled with gperftools, but was not able to link it properly");
	}
#else
	return ctx.String(http::StatusInternalServerError, "Reindexer was compiled without gperftools. Profiling is not available");
#endif
}

int Pprof::cmdLine(http::Context& ctx) { return ctx.String(http::StatusOK, "reindexer_server"); }

int Pprof::symbol(http::Context& ctx) {
	using namespace std::string_view_literals;
	reindexer::WrSerializer ser;

	std::string req;
	if (ctx.request->method == "POST") {
		req = ctx.body->Read(ctx.body->Pending());
		if (!req.length()) {
			req = reindexer::urldecode2(ctx.request->params[0].name);
		}
	} else if (ctx.request->params.size()) {
		req = reindexer::urldecode2(ctx.request->params[0].name);
	} else {
		ser << "num_symbols: 1\n"sv;
		return ctx.String(http::StatusOK, ser.DetachChunk());
	}

	char* endp;
	for (std::size_t pos = 0; pos != std::string::npos; pos = req.find_first_of(" +", pos)) {
		pos = req.find_first_not_of(" +", pos);
		if (pos == std::string::npos) {
			break;
		}
		std::uintptr_t addr = std::strtoull(&req[pos], &endp, 16);
		ser << std::string_view(&req[pos], endp - &req[pos]) << '\t';
		resolveSymbol(addr, ser);
		ser << '\n';
	}

	return ctx.String(http::StatusOK, ser.DetachChunk());
}

void Pprof::resolveSymbol(std::uintptr_t ptr, reindexer::WrSerializer& out) {
	auto te = reindexer::debug::TraceEntry(ptr);
	std::string_view symbol = te.FuncName();

	if (symbol.length() > 20 && symbol.substr(0, 3) == "_ZN") {
		out << symbol.substr(0, 20) << "...";
		return;
	}

	int tmpl = 0;
	for (unsigned p = 0; p < symbol.length();) {
		// strip out std:: and std::__1
		if (symbol.substr(p, 10) == "std::__1::") {
			p += 10;
		} else if (symbol.substr(p, 5) == "std::") {
			p += 5;
		} else {
			// strip out c++ templates args
			switch (symbol[p]) {
				case '<':
					tmpl++;
					break;
				case '>':
					tmpl--;
					break;
				default:
					if (tmpl == 0) {
						out << symbol[p];
					}
			}
			p++;
		}
	}
}

}  // namespace

ApiPtr MakePprofApi() { return std::make_unique<Pprof>(); }

}  // namespace reindexer_server::http_api
