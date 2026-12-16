#pragma once

#include <cstdint>
#include <string>
#include <vector>

#include "errors.h"
#include "estl/concepts.h"

namespace reindexer {
namespace fs {

struct [[nodiscard]] DirEntry {
	std::string name;
	bool isDir;
	unsigned internalFilesCount;
};

enum [[nodiscard]] FileStatus {
	StatError = -1,
	StatFile = 1,
	StatDir = 2,
	StatNotFound = 3,
};

struct [[nodiscard]] TimeStats {
	int64_t atime;
	int64_t ctime;
	int64_t mtime;
};

int MkDirAll(const std::string& path) noexcept;
int RmDirAll(const std::string& path) noexcept;
int ReadFile(const std::string& path, std::string& content) noexcept;
int64_t WriteFile(const std::string& path, std::string_view content) noexcept;
/// Creates a file that must not exist yet and opens it for writing, with mode 0644 before the umask. Returns the descriptor (a CRT one
/// on Windows), or -1 and sets errno; EEXIST when something, a symlink included, is already at the path.
int CreateExclusive(const std::string& path) noexcept;
/// Allocates `size` bytes of disk space for an empty file and sets its size to `size`. Returns -1 and sets errno on failure:
/// EOPNOTSUPP when the filesystem or the platform cannot allocate in advance, EINVAL for a file that is not empty.
int Preallocate(int fd, uint64_t size) noexcept;
/// Writes the whole `data`, repeating short and interrupted writes. Returns -1 and sets errno on failure.
int WriteAll(int fd, std::string_view data) noexcept;
/// Closes a descriptor of CreateExclusive. Returns -1 and sets errno, which may report a delayed write error.
int CloseFile(int fd) noexcept;
/// Flushes the data of the file to the storage device: F_FULLFSYNC on macOS where the filesystem supports it, FlushFileBuffers on
/// Windows. Returns -1 and sets errno on failure.
int SyncFile(int fd) noexcept;
/// Flushes the list of entries of a directory, so that files created or renamed in it survive a power loss. Windows has no such call,
/// so there it does nothing and succeeds. Returns -1 and sets errno on failure.
int SyncDir(const std::string& path) noexcept;
int ReadDir(const std::string& path, std::vector<DirEntry>& content) noexcept;
bool DirectoryExists(const std::string& directory) noexcept;
FileStatus Stat(const std::string& path);
TimeStats StatTime(const std::string& path);
std::string GetCwd();
std::string GetDirPath(const std::string& path);
std::string GetTempDir();
void SetTempDir(std::string&& dir) noexcept;
std::string GetHomeDir();
std::string GetRelativePath(const std::string& path, unsigned maxUp = 1024);
inline int Rename(const std::string& from, const std::string& to) { return rename(from.c_str(), to.c_str()); }

Error TryCreateDirectory(const std::string& dir);
Error ChangeUser(const char* userName);
Error ChownDir(const std::string& path, const std::string& user);

inline std::string JoinPath(std::string base, concepts::ConvertibleToString auto&& name) {
	return base.append((!base.empty() && base.back() != '/') ? "/" : "").append(name);
}

template <concepts::ConvertibleToString... Str>
inline std::string JoinPath(const std::string& base, concepts::ConvertibleToString auto&& name, Str&&... names) {
	return JoinPath(JoinPath(base, name), names...);
}

}  // namespace fs
}  // namespace reindexer
