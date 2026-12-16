#pragma once

#include <array>
#include <cstdint>
#include <functional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

namespace reindexer::embedding {

/// One payload file of a model container: its name, its offset from the start of the payload area and its size.
struct [[nodiscard]] ContainerEntry {
	std::string name;
	uint64_t offset = 0;
	uint64_t size = 0;
};

/// Streaming reader of a model container of format version 1: checks the prefix (stage A), the table of contents (B), the alignment bytes
/// (C) and the end of the body (D). Throws Error(errParams) that names the broken rule, and after a failure takes no more input.
class [[nodiscard]] ContainerParser {
public:
	static constexpr size_t kPrefixSize = 64;
	static constexpr size_t kTocEntrySize = 144;
	static constexpr size_t kTocNameSize = 128;
	static constexpr uint32_t kMaxTocCount = 64;
	static constexpr uint32_t kFormatVersion = 1;
	static constexpr std::string_view kMetadataName = "metadata.json";
	static constexpr size_t kChecksumSize = 16;

	/// contentLength is the size of the whole container as the request declares it. Stage A requires header_size + payload_size to be
	/// equal to it.
	explicit ContainerParser(uint64_t contentLength) noexcept : contentLength_(contentLength) {}

	/// Consumes the next piece of the container. Throws Error(errParams) on the first rule the bytes break, and also for bytes beyond
	/// contentLength.
	void Append(std::span<const char> data);
	/// Stage D, after the last byte. Throws Error(errParams) when the body ended early.
	void Finish();

	uint64_t Received() const noexcept { return received_; }
	/// True after stage B, so Entries() and MetadataEntry() are valid.
	bool HeaderParsed() const noexcept { return headerParsed_; }
	/// Size of the prefix and the table of contents; valid after stage A.
	uint64_t HeaderSize() const noexcept { return headerSize_; }
	/// The table of contents in container order; valid after stage B.
	const std::vector<ContainerEntry>& Entries() const& noexcept { return entries_; }
	auto Entries() const&& = delete;
	/// The entry of metadata.json, which stage B requires in every table of contents; valid after stage B.
	const ContainerEntry& MetadataEntry() const& noexcept;
	auto MetadataEntry() const&& = delete;
	/// The checksum declared in the prefix, as 32 lower case hex digits; valid after stage A.
	std::string ChecksumHex() const;

private:
	// A run of alignment bytes inside the payload area, [begin, end) relative to the start of the payload.
	struct [[nodiscard]] PaddingRange {
		uint64_t begin = 0;
		uint64_t end = 0;
	};

	void parsePrefix();
	void parseToc();
	void checkPadding(uint64_t payloadPos, std::span<const char> data);
	[[noreturn]] void fail(std::string&& message);

	const uint64_t contentLength_;
	uint64_t received_ = 0;
	bool failed_ = false;
	bool headerParsed_ = false;
	bool finished_ = false;

	std::array<char, kPrefixSize> prefix_{};
	std::string toc_;
	uint32_t tocCount_ = 0;
	uint64_t headerSize_ = 0;
	uint64_t payloadSize_ = 0;
	std::array<unsigned char, kChecksumSize> declaredChecksum_{};

	std::vector<ContainerEntry> entries_;
	size_t metadataIndex_ = 0;
	std::vector<PaddingRange> padding_;
	size_t nextPadding_ = 0;
};

/// Computes the checksum of a container again from the files it was unpacked into. The table of contents is built from `entries`, and each
/// file is followed by its zero alignment bytes. Throws Error(errParams) for a name that breaks the rules of the table of contents,
/// Error(errSystem) when a file cannot be read and Error(errChecksumMismatch) when its size differs from its entry.
/// @param dir - The directory of the unpacked files.
/// @param entries - The table of contents of the container, in container order.
/// @return 32 lower case hex digits, as ContainerParser::ChecksumHex() gives them.
std::string UnpackedChecksumHex(const std::string& dir, std::span<const ContainerEntry> entries);

/// A file created for writing that must not exist before: O_CREAT | O_EXCL, plus O_NOFOLLOW where the platform has it, with mode 0644
/// before the umask. The destructor closes it. Errors throw Error(errSystem).
class [[nodiscard]] ExclusiveFile {
public:
	explicit ExclusiveFile(const std::string& path);
	~ExclusiveFile();
	ExclusiveFile(ExclusiveFile&& other) noexcept;
	ExclusiveFile& operator=(ExclusiveFile&& other) = delete;
	ExclusiveFile(const ExclusiveFile&) = delete;
	ExclusiveFile& operator=(const ExclusiveFile&) = delete;

	const std::string& Path() const& noexcept { return path_; }
	auto Path() const&& = delete;

	/// Allocates `size` bytes of disk space for the file and sets its size to `size`; see fs::Preallocate(). Does nothing where the
	/// filesystem or the platform cannot allocate in advance.
	void Preallocate(uint64_t size);
	void Write(std::span<const char> data);
	/// Flushes the data to the device: fsync on POSIX, FlushFileBuffers on Windows.
	void Sync();
	/// Closes the descriptor and reports an error of close itself, which may be a delayed write error.
	void Close();

private:
	void closeNoThrow() noexcept;

	int fd_ = -1;
	std::string path_;
};

/// An entry of a directory. A symlink is never reported as a directory, whatever it points to.
struct [[nodiscard]] DirectoryEntry {
	std::string name;
	bool isDirectory = false;
};

/// Every entry of a directory except "." and "..", the names that start with a dot included. Throws Error(errSystem).
std::vector<DirectoryEntry> ListDirectory(const std::string& path);

/// Creates a directory with the default mode before the umask. Throws Error(errSystem) on failure, an existing path included.
void CreateDirectory(const std::string& path);

/// Unpacks the entries of a container into files <dir>/<name> while the body arrives. Throws Error(errParams) when a file exists already
/// and Error(errSystem) on I/O errors.
class [[nodiscard]] ContainerUnpacker {
public:
	/// Creates every file exclusively and allocates its disk space. Each file stays open until its last byte is written. `dir` must exist
	/// and be empty.
	void CreateFiles(const std::string& dir, std::span<const ContainerEntry> entries);
	/// Writes the bytes of the payload from offset `payloadPos` on, in the order they arrive. A complete file is synced and closed.
	void Write(uint64_t payloadPos, std::span<const char> data);
	/// After the last byte: checks that the directory holds exactly the entries of the table of contents, each a regular file with one
	/// link and the declared size, flushes the directory and returns the sum of the sizes.
	uint64_t Finish();
	/// Closes the files that are still open, so that the directory can be removed.
	void Close() noexcept { files_.clear(); }

private:
	// An entry and its file; a complete file is closed.
	struct [[nodiscard]] File {
		ContainerEntry entry;
		ExclusiveFile file;
	};

	std::string dir_;
	std::vector<File> files_;
	// The file that the next byte of an entry belongs to.
	size_t next_ = 0;
};

/// A container that is unpacked into `dir` while its body arrives. Each piece passes the parser before the unpacker, so bytes that break
/// a rule are never written, and the files get their disk space right after the table of contents.
class [[nodiscard]] ContainerStream {
public:
	/// `dir` must exist and be empty when the table of contents is complete. Then `beforeFiles` runs, right before the files are
	/// created; it may throw.
	ContainerStream(std::string dir, uint64_t contentLength, std::function<void()> beforeFiles = {});

	/// Stages A to C for the next piece of the body. Throws the errors of ContainerParser and ContainerUnpacker.
	void Append(std::span<const char> data);
	/// Stage D after the last byte, then the check of the unpacked files and of the checksum computed from them. Returns the sum of their
	/// sizes.
	uint64_t Finish();
	/// Closes the files that are still open, so that the directory can be removed.
	void Close() noexcept { unpacker_.Close(); }

	const ContainerParser& Parser() const& noexcept { return parser_; }
	auto Parser() const&& = delete;

private:
	std::string dir_;
	ContainerParser parser_;
	ContainerUnpacker unpacker_;
	std::function<void()> beforeFiles_;
};

}  // namespace reindexer::embedding
