#pragma once

#include <string>

namespace reindexer {

class ConstQueryImpl;

namespace dsl {

std::string toDsl(ConstQueryImpl query);

}  // namespace dsl
}  // namespace reindexer
