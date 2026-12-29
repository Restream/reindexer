#include "terminalutils.h"

#include <stdio.h>
#include <cerrno>
#include <cstdlib>
#include <cstring>
#include <exception>
#include "tools/oscompat.h"
#include "utf8cpp/utf8.h"
#include "vendor/wcwidth/wcwidth.h"

namespace reindexer {

namespace {

bool isStddevRedirected(int fileNo) { return (!isatty(fileNo)); }

bool isStddevAnsiSupported(int fileNo) {
	if (isStddevRedirected(fileNo)) {
		return false;
	}

#ifdef _WIN32
#ifndef ENABLE_VIRTUAL_TERMINAL_PROCESSING
#define ENABLE_VIRTUAL_TERMINAL_PROCESSING 0x0004
#endif
	DWORD dev = STD_OUTPUT_HANDLE;
	if (fileNo != fileno(stdout)) {
		if (fileNo == fileno(stderr)) {
			dev = STD_ERROR_HANDLE;
		} else if (fileNo == fileno(stdin)) {
			dev = STD_INPUT_HANDLE;
		}
	}

	const HANDLE hOut = GetStdHandle(dev);
	if (hOut == INVALID_HANDLE_VALUE || hOut == nullptr) {
		return false;
	}
	DWORD mode = 0;
	if (!GetConsoleMode(hOut, &mode)) {
		// Not a native Windows console (e.g. Git Bash / MSYS pseudo-TTY).
		const char* term = std::getenv("TERM");
		return term == nullptr || std::strcmp(term, "dumb") != 0;
	}
	if (mode & ENABLE_VIRTUAL_TERMINAL_PROCESSING) {
		return true;
	}
	const DWORD modeWithVt = mode | ENABLE_VIRTUAL_TERMINAL_PROCESSING;
	return SetConsoleMode(hOut, modeWithVt) != 0;
#else
	const char* term = std::getenv("TERM");
	return term == nullptr || std::strcmp(term, "dumb") != 0;
#endif
}

}  // namespace

bool isStdoutRedirected() { return isStddevRedirected(fileno(stdout)); }
bool isStdinRedirected() { return isStddevRedirected(fileno(stdin)); }
bool isStderrRedirected() { return isStddevRedirected(fileno(stderr)); }
bool isStdoutAnsiSupported() { return isStddevAnsiSupported(fileno(stdout)); }
bool isStderrAnsiSupported() { return isStddevAnsiSupported(fileno(stderr)); }

TerminalSize getTerminalSize() noexcept {
#ifdef _WIN32
	constexpr DWORD handles[] = {STD_OUTPUT_HANDLE, STD_ERROR_HANDLE};
	for (const DWORD id : handles) {
		const HANDLE handle = GetStdHandle(id);
		if (!handle || handle == INVALID_HANDLE_VALUE || GetFileType(handle) != FILE_TYPE_CHAR) {
			continue;
		}
		CONSOLE_SCREEN_BUFFER_INFO info;
		if (GetConsoleScreenBufferInfo(handle, &info)) {
			const int width = info.srWindow.Right - info.srWindow.Left + 1;
			const int height = info.srWindow.Bottom - info.srWindow.Top + 1;
			if (width > 0 && height > 0) {
				return {.width = width, .height = height};
			}
		}
	}
#elif defined(TIOCGSIZE) || defined(TIOCGWINSZ)
	constexpr int fds[] = {STDIN_FILENO, STDOUT_FILENO, STDERR_FILENO};
	for (const int fd : fds) {
#ifdef TIOCGSIZE
		struct ttysize size;
		constexpr auto request = TIOCGSIZE;
#else
		struct winsize size;
		constexpr auto request = TIOCGWINSZ;
#endif
		int result;
		do {
			result = ioctl(fd, request, &size);
		} while (result == -1 && errno == EINTR);
		if (result != 0) {
			continue;
		}
#ifdef TIOCGSIZE
		const int width = size.ts_cols;
		const int height = size.ts_lines;
#else
		const int width = size.ws_col;
		const int height = size.ws_row;
#endif
		if (width > 0 && height > 0) {
			return {.width = width, .height = height};
		}
	}
#endif
	return {.width = 80, .height = 24};
}

int getStringTerminalWidth(std::string_view str) {
	int width = 0;
	try {
		for (auto it = str.begin(); it != str.end() && utf8::internal::sequence_length(it) > 0;) {
			width += mk_wcwidth(utf8::next(it, str.end()));
		}
	} catch (const std::exception&) {
		return str.length();
	}
	return width;
}

}  // namespace reindexer
