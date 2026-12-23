#include <memory>
#include <string>
#include <string_view>
#include "apifactory.h"
#include "net/http/router.h"
#include "responsewriter.h"
#include "server/resources_wrapper.h"
#include "tools/errors.h"
#include "tools/fsops.h"
#include "tools/stringstools.h"

namespace reindexer_server::http_api {
namespace {
using namespace std::string_view_literals;

class [[nodiscard]] Web final : public IHTTPApi {
public:
	Web(const std::string& webRoot, ResponseWriter& response) : webRoot_(reindexer::fs::JoinPath(webRoot, "")), response_(response) {}

	void Attach(http::Router& router) override {
		router.NotFound<Web, &Web::notFoundHandler>(this);
		router.GET<Web, &Web::docHandler>("/", this);
		router.GET<Web, &Web::docHandler>("/swagger", this);
		router.GET<Web, &Web::docHandler>("/swagger/*", this);
		router.GET<Web, &Web::docHandler>("/face", this);
		router.GET<Web, &Web::docHandler>("/face/*", this);
		router.GET<Web, &Web::docHandler>("/facestaging", this);
		router.GET<Web, &Web::docHandler>("/facestaging/*", this);
	}

private:
	int notFoundHandler(http::Context& ctx);
	int docHandler(http::Context& ctx);

	const std::string webRoot_;
	ResponseWriter& response_;
};

int Web::notFoundHandler(http::Context& ctx) { return response_.Status(ctx, http::HttpStatus(http::StatusNotFound, "Not found")); }

int Web::docHandler(http::Context& ctx) {
	std::string path(ctx.request->path.substr(1));

	const bool endsWithSlash = (!path.empty() && path.back() == '/');
	if (endsWithSlash) {
		path.pop_back();
	}

	if (path.empty() || path == "/") {
		return ctx.Redirect("face/");
	}

	reindexer_server::web resources(webRoot_);

	const auto stat = resources.stat(path);
	switch (stat.fstatus) {
		case reindexer::fs::StatFile:
			return resources.file(ctx, http::StatusOK, path, stat.isGzip, reindexer::checkIfStartsWith("face/"sv, path));
		case reindexer::fs::StatDir:
			if (!endsWithSlash) {
				return ctx.Redirect(path + "/");
			}
			break;
		case reindexer::fs::StatError:
			return ctx.String(http::StatusForbidden, "The access to the file is forbidden");
		case reindexer::fs::StatNotFound:
			break;
		default:
			throw reindexer::Error(errLogic, "Unexpected file status '{}' for path {}", int(stat.fstatus), path);
	}

	while (!path.empty()) {
		const std::string file = reindexer::fs::JoinPath(path, "index.html");
		const auto pathStatus = resources.stat(file);
		if (pathStatus.fstatus == reindexer::fs::StatFile) {
			return resources.file(ctx, http::StatusOK, file, pathStatus.isGzip, false);
		}

		const auto pos = path.find_last_of('/');
		if (pos == std::string::npos) {
			break;
		}

		path.erase(pos);
	}

	return notFoundHandler(ctx);
}

}  // namespace

ApiPtr MakeWebApi(const std::string& webRoot, ResponseWriter& response) { return std::make_unique<Web>(webRoot, response); }

}  // namespace reindexer_server::http_api
