#pragma once

#include <limits>
#include <string>
#include <string_view>
#include <vector>

namespace reindexer::net::http {
struct Context;
}  // namespace reindexer::net::http

namespace reindexer_server::http_api {

inline constexpr int kDefaultLimit = std::numeric_limits<int>::max();
inline constexpr int kDefaultOffset = 0;

unsigned PrepareLimit(std::string_view, int limitDefault = kDefaultLimit);
unsigned PrepareOffset(std::string_view, int offsetDefault = kDefaultOffset);
bool IsParameterSetOn(std::string_view) noexcept;
std::vector<std::string> GetPrecepts(const reindexer::net::http::Context&);
std::string GetNameFromJson(std::string_view);

}  // namespace reindexer_server::http_api
