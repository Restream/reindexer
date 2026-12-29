#pragma once

#include <string_view>

namespace reindexer {

struct [[nodiscard]] TerminalSize {
	int width = 0;
	int height = 0;
};
TerminalSize getTerminalSize() noexcept;
int getStringTerminalWidth(std::string_view str);
bool isStdoutRedirected();
bool isStdinRedirected();
bool isStdoutAnsiSupported();
bool isStderrRedirected();
bool isStderrAnsiSupported();
}  // namespace reindexer
