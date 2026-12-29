#pragma once

#include <functional>
#include <string>
#include <vector>
#include "tools/terminalutils.h"

namespace reindexer::table_view {
class TableViewBuilder;
}

namespace rx_tv = reindexer::table_view;

namespace reindexer_tool {

class Output;

class [[nodiscard]] TableViewScroller {
public:
	TableViewScroller(rx_tv::TableViewBuilder& tableBuilder, reindexer::TerminalSize terminalSize);
	void Scroll(Output& o, std::vector<std::string>&& jsonData, const std::function<bool(void)>& isCanceled, int columnsOpts);

private:
	rx_tv::TableViewBuilder& tableBuilder_;
	reindexer::TerminalSize terminalSize_;
};

void WaitEnterToContinue(std::ostream& o, int terminalWidth, const std::function<bool(void)>& isCanceled);
}  // namespace reindexer_tool
