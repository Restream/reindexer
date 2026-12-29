#pragma once

#include <memory>
#include <vector>

namespace reindexer::net {
namespace http {
class Router;
}
namespace ev {
class dynamic_loop;
}
}  // namespace reindexer::net

namespace reindexer_server::http_api {

namespace http = reindexer::net::http;
namespace ev = reindexer::net::ev;

struct [[nodiscard]] IHTTPApi {
	virtual ~IHTTPApi() = default;
	virtual void Attach(http::Router&) = 0;
};

using ApiPtr = std::unique_ptr<IHTTPApi>;
using ApiList = std::vector<ApiPtr>;

}  // namespace reindexer_server::http_api
