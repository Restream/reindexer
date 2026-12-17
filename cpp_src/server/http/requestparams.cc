#include "requestparams.h"

#include <algorithm>
#include <string>
#include <string_view>
#include <vector>
#include "core/type_consts.h"
#include "gason/gason.h"
#include "net/http/router.h"
#include "tools/errors.h"
#include "tools/stringstools.h"

namespace reindexer_server::http_api {

namespace {
unsigned parsePaginationParam(std::string_view value, int defaultValue) {
	return value.empty() ? unsigned(defaultValue) : unsigned(std::max(0, reindexer::stoi(value)));
}
}  // namespace

unsigned PrepareLimit(std::string_view limitParam, int limitDefault) { return parsePaginationParam(limitParam, limitDefault); }

unsigned PrepareOffset(std::string_view offsetParam, int offsetDefault) { return parsePaginationParam(offsetParam, offsetDefault); }

bool IsParameterSetOn(std::string_view val) noexcept {
	return reindexer::iequals(val, "on") || reindexer::iequals(val, "true") || reindexer::iequals(val, "1");
}

std::vector<std::string> GetPrecepts(const reindexer::net::http::Context& ctx) {
	std::vector<std::string> precepts;
	for (const auto& param : ctx.request->params) {
		if (param.name == "precepts") {
			precepts.emplace_back(reindexer::urldecode2(param.val));
		}
	}
	return precepts;
}

std::string GetNameFromJson(std::string_view json) {
	try {
		gason::JsonParser parser;
		auto root = parser.Parse(json);
		return root["name"].As<std::string>();
	} catch (const gason::Exception& ex) {
		throw reindexer::Error(errParseJson, "getNameFromJson: {}", ex.what());
	}
}

}  // namespace reindexer_server::http_api
