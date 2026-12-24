#include "model_container.h"

#include <algorithm>
#include <cerrno>
#include <cstdio>
#include <cstring>
#include <filesystem>
#include <limits>
#include <memory>
#include <system_error>
#include <tuple>
#include "fmt/ranges.h"
#include "tools/assertrx.h"
#include "tools/fsops.h"
#include "tools/stringstools.h"
#include "vendor/hash/md5.h"

namespace reindexer::embedding {

namespace {

constexpr char kMagic[8] = {'R', 'X', 'E', 'M', 'B', 'E', 'D', '\0'};
constexpr uint64_t kMaxUint64 = std::numeric_limits<uint64_t>::max();

[[nodiscard]] uint32_t readLE32(const char* p) noexcept {
	const auto* u = reinterpret_cast<const unsigned char*>(p);
	return uint32_t(u[0]) | (uint32_t(u[1]) << 8) | (uint32_t(u[2]) << 16) | (uint32_t(u[3]) << 24);
}

[[nodiscard]] uint64_t readLE64(const char* p) noexcept { return uint64_t(readLE32(p)) | (uint64_t(readLE32(p + 4)) << 32); }

void writeLE64(char* p, uint64_t value) noexcept {
	for (size_t i = 0; i < 8; ++i) {
		p[i] = char((value >> (8 * i)) & 0xFF);
	}
}

[[nodiscard]] bool isNameChar(char c) noexcept {
	return (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '.' || c == '_' || c == '-';
}

// A name for a message. It comes from an untrusted container, so anything outside printable ASCII is replaced.
[[nodiscard]] std::string printable(std::string_view name) {
	std::string out(name);
	for (auto& c : out) {
		if (c < 0x20 || c > 0x7E) {
			c = '?';
		}
	}
	return out;
}

[[nodiscard]] std::string toHex(std::span<const unsigned char> data) { return fmt::format("{:02x}", fmt::join(data, "")); }

[[nodiscard]] std::string systemError(int errnum) { return std::generic_category().message(errnum); }

// An unpacked file must be a regular file with a single link and the declared size.
void checkUnpackedFile(const std::string& path, std::string_view name, uint64_t expectedSize) {
	std::error_code ec;
	const auto status = std::filesystem::symlink_status(path, ec);
	if (ec) {
		throw Error(errSystem, "Unable to inspect the unpacked file '{}': {}", path, ec.message());
	}
	if (std::filesystem::is_symlink(status)) {
		throw Error(errParams, "The unpacked entry '{}' is a symbolic link", printable(name));
	}
	if (!std::filesystem::is_regular_file(status)) {
		throw Error(errParams, "The unpacked entry '{}' is not a regular file", printable(name));
	}
	const auto links = std::filesystem::hard_link_count(path, ec);
	if (ec) {
		throw Error(errSystem, "Unable to inspect the unpacked file '{}': {}", path, ec.message());
	}
	if (links != 1) {
		throw Error(errParams, "The unpacked file '{}' has {} hard links, expected 1", printable(name), uint64_t(links));
	}
	const auto size = std::filesystem::file_size(path, ec);
	if (ec) {
		throw Error(errSystem, "Unable to inspect the unpacked file '{}': {}", path, ec.message());
	}
	if (uint64_t(size) != expectedSize) {
		throw Error(errParams, "The unpacked file '{}' has {} bytes, the table of contents declares {}", printable(name), uint64_t(size),
					expectedSize);
	}
}

}  // namespace

void ContainerParser::fail(std::string&& message) {
	failed_ = true;
	throw Error(errParams, "Invalid model container: {}", message);
}

void ContainerParser::Append(std::span<const char> data) {
	if (failed_ || finished_) {
		throw Error(errLogic, "The model container parser does not accept more data");
	}
	if (data.size() > contentLength_ - received_) {
		fail(fmt::format("the body is longer than the declared {} bytes", contentLength_));
	}
	while (!data.empty()) {
		if (received_ < kPrefixSize) {
			const size_t n = std::min(data.size(), size_t(kPrefixSize - received_));
			std::memcpy(prefix_.data() + received_, data.data(), n);
			received_ += n;
			data = data.subspan(n);
			if (received_ == kPrefixSize) {
				parsePrefix();
			}
		} else if (received_ < headerSize_) {
			const size_t n = size_t(std::min(uint64_t(data.size()), headerSize_ - received_));
			toc_.append(data.data(), n);
			received_ += n;
			data = data.subspan(n);
			if (received_ == headerSize_) {
				parseToc();
			}
		} else {
			// Stage C: the alignment bytes of the payload.
			checkPadding(received_ - headerSize_, data);
			received_ += data.size();
			data = {};
		}
	}
}

// Stage A: the 64-byte prefix.
void ContainerParser::parsePrefix() {
	if (std::memcmp(prefix_.data(), kMagic, sizeof(kMagic)) != 0) {
		fail("wrong magic, the body is not a model container");
	}
	const uint32_t version = readLE32(prefix_.data() + 8);
	if (version != kFormatVersion) {
		fail(fmt::format("unknown container format version {}, this reader supports only {}", version, kFormatVersion));
	}
	const uint32_t headerSize = readLE32(prefix_.data() + 12);
	tocCount_ = readLE32(prefix_.data() + 16);
	const uint32_t flags = readLE32(prefix_.data() + 20);
	payloadSize_ = readLE64(prefix_.data() + 24);
	std::memcpy(declaredChecksum_.data(), prefix_.data() + 32, kChecksumSize);

	if (flags != 0) {
		fail(fmt::format("flags must be 0 in format version {}, got {}", kFormatVersion, flags));
	}
	if (std::any_of(prefix_.begin() + 48, prefix_.end(), [](char c) { return c != '\0'; })) {
		fail("the reserved bytes of the prefix must be zero");
	}
	if (tocCount_ < 1 || tocCount_ > kMaxTocCount) {
		fail(fmt::format("toc_count {} is out of the range 1..{}", tocCount_, kMaxTocCount));
	}
	const uint64_t expectedHeaderSize = kPrefixSize + uint64_t(tocCount_) * kTocEntrySize;
	if (headerSize != expectedHeaderSize) {
		fail(fmt::format("header_size {} does not match toc_count {}, expected {}", headerSize, tocCount_, expectedHeaderSize));
	}
	headerSize_ = headerSize;
	// The sum is checked before it is computed: a wrapped value must not pass as equal to Content-Length.
	if (payloadSize_ > kMaxUint64 - headerSize_) {
		fail(fmt::format("header_size {} plus payload_size {} does not fit into 64 bits", headerSize_, payloadSize_));
	}
	if (headerSize_ + payloadSize_ != contentLength_) {
		fail(fmt::format("the container declares {} bytes (header_size {} plus payload_size {}), Content-Length is {}",
						 headerSize_ + payloadSize_, headerSize_, payloadSize_, contentLength_));
	}
	toc_.reserve(size_t(headerSize_ - kPrefixSize));
}

// Stage B: the table of contents, before the first byte of the payload.
void ContainerParser::parseToc() {
	entries_.reserve(tocCount_);
	std::vector<std::string> lowered;
	lowered.reserve(tocCount_);
	uint64_t expectedOffset = 0;
	bool hasMetadata = false;
	for (uint32_t i = 0; i < tocCount_; ++i) {
		const char* const record = toc_.data() + size_t(i) * kTocEntrySize;
		const size_t length = std::find(record, record + kTocNameSize, '\0') - record;
		if (length == kTocNameSize) {
			fail(fmt::format("the name of entry {} is not terminated within {} bytes", i, kTocNameSize));
		}
		if (length == 0) {
			fail(fmt::format("the name of entry {} is empty", i));
		}
		if (std::any_of(record + length, record + kTocNameSize, [](char c) { return c != '\0'; })) {
			fail(fmt::format("the name of entry {} has non-zero bytes after its terminator", i));
		}
		const std::string_view name(record, length);
		if (name.find_first_of("/\\:") != std::string_view::npos) {
			fail(fmt::format("the name '{}' of entry {} contains a path separator", printable(name), i));
		}
		if (!std::all_of(name.begin(), name.end(), isNameChar)) {
			fail(fmt::format("the name '{}' of entry {} contains a character other than A-Z, a-z, 0-9, '.', '_' and '-'", printable(name),
							 i));
		}
		if (name.front() == '.') {
			fail(fmt::format("the name '{}' of entry {} starts with a dot", name, i));
		}
		std::string lower(name);
		std::transform(lower.begin(), lower.end(), lower.begin(), reindexer::tolower);
		if (const auto it = std::find(lowered.begin(), lowered.end(), lower); it != lowered.end()) {
			fail(fmt::format("the names '{}' and '{}' differ only in case", entries_[size_t(it - lowered.begin())].name, name));
		}

		const uint64_t offset = readLE64(record + kTocNameSize);
		const uint64_t size = readLE64(record + kTocNameSize + 8);
		if (size == 0) {
			fail(fmt::format("entry '{}' is empty", name));
		}
		if (offset != expectedOffset) {
			fail(fmt::format("entry '{}' starts at payload offset {}, expected {}", name, offset, expectedOffset));
		}
		// Check size first to avoid underflow in payloadSize_ - size.
		if (size > payloadSize_ || offset > payloadSize_ - size) {
			fail(fmt::format("entry '{}' of {} bytes at offset {} ends beyond the payload of {} bytes", name, size, offset, payloadSize_));
		}
		const uint64_t end = offset + size;
		if (end > kMaxUint64 - 7) {
			fail(fmt::format("the end of entry '{}' cannot be aligned to 8 bytes in 64 bits", name));
		}
		expectedOffset = (end + 7) & ~uint64_t(7);
		if (expectedOffset != end) {
			padding_.push_back(PaddingRange{.begin = end, .end = expectedOffset});
		}
		if (name == kMetadataName) {
			hasMetadata = true;
			metadataIndex_ = i;
		}
		lowered.emplace_back(std::move(lower));
		entries_.push_back(ContainerEntry{.name = std::string(name), .offset = offset, .size = size});
	}
	if (payloadSize_ != expectedOffset) {
		fail(fmt::format("payload_size {} does not match the aligned end of the last entry, expected {}", payloadSize_, expectedOffset));
	}
	if (!hasMetadata) {
		fail(fmt::format("the table of contents has no '{}'", kMetadataName));
	}
	headerParsed_ = true;
}

// Stage C checks that all padding bytes are zero, including those after the last file.
void ContainerParser::checkPadding(uint64_t payloadPos, std::span<const char> data) {
	const uint64_t dataEnd = payloadPos + data.size();
	while (nextPadding_ < padding_.size()) {
		const PaddingRange& range = padding_[nextPadding_];
		if (range.begin >= dataEnd) {
			return;
		}
		const uint64_t from = std::max(range.begin, payloadPos);
		const uint64_t to = std::min(range.end, dataEnd);
		for (uint64_t pos = from; pos < to; ++pos) {
			if (data[size_t(pos - payloadPos)] != '\0') {
				fail(fmt::format("the alignment byte at payload offset {} is not zero", pos));
			}
		}
		if (range.end > dataEnd) {
			return;
		}
		++nextPadding_;
	}
}

// Stage D: the last byte has arrived.
void ContainerParser::Finish() {
	if (failed_ || finished_) {
		throw Error(errLogic, "The model container parser does not accept more data");
	}
	if (!headerParsed_) {
		fail(fmt::format("the body ended after {} bytes, before the end of the header", received_));
	}
	if (received_ != contentLength_) {
		fail(fmt::format("the body ended after {} of {} bytes", received_, contentLength_));
	}
	finished_ = true;
}

std::string ContainerParser::ChecksumHex() const { return toHex(declaredChecksum_); }

std::string UnpackedChecksumHex(const std::string& dir, std::span<const ContainerEntry> entries) {
	MD5 md5;
	std::array<char, ContainerParser::kTocEntrySize> record{};
	for (const auto& entry : entries) {
		// The rules of stage B, so that a name cannot lead out of the directory.
		if (entry.name.empty() || entry.name.size() >= ContainerParser::kTocNameSize || entry.name.front() == '.' ||
			!std::all_of(entry.name.begin(), entry.name.end(), isNameChar)) {
			throw Error(errParams, "'{}' is not a valid name of a container entry", printable(entry.name));
		}
		record.fill('\0');
		std::memcpy(record.data(), entry.name.data(), entry.name.size());
		writeLE64(record.data() + ContainerParser::kTocNameSize, entry.offset);
		writeLE64(record.data() + ContainerParser::kTocNameSize + 8, entry.size);
		md5.add(record.data(), record.size());
	}
	struct [[nodiscard]] FileCloser {
		void operator()(std::FILE* file) const noexcept { std::fclose(file); }
	};
	constexpr char kZeros[8] = {};
	std::vector<char> buffer(size_t(1) << 20);
	for (const auto& entry : entries) {
		const std::string path = fs::JoinPath(dir, entry.name);
		std::error_code ec;
		const auto size = std::filesystem::file_size(path, ec);
		if (ec) {
			throw Error(errSystem, "Unable to read '{}': {}", path, ec.message());
		}
		if (uint64_t(size) != entry.size) {
			throw Error(errChecksumMismatch, "The file '{}' has {} bytes, the table of contents declares {}", path, uint64_t(size),
						entry.size);
		}
		const std::unique_ptr<std::FILE, FileCloser> file(std::fopen(path.c_str(), "rb"));
		if (!file) {
			throw Error(errSystem, "Unable to open '{}': {}", path, systemError(errno));
		}
		for (uint64_t left = entry.size; left > 0;) {
			const size_t want = size_t(std::min(left, uint64_t(buffer.size())));
			// fread returns less only at the end of the file or on an error.
			if (std::fread(buffer.data(), 1, want, file.get()) != want) {
				throw Error(errSystem, "Unable to read '{}': {}", path,
							std::ferror(file.get()) ? systemError(errno) : "the file is shorter");
			}
			md5.add(buffer.data(), want);
			left -= want;
		}
		// Every offset is a multiple of 8, so the alignment depends on the size alone.
		const uint64_t alignedSize = (entry.size + 7) & ~uint64_t(7);
		md5.add(kZeros, size_t(alignedSize - entry.size));
	}
	std::array<unsigned char, ContainerParser::kChecksumSize> digest{};
	md5.getHash(digest.data());
	return toHex(digest);
}

const ContainerEntry& ContainerParser::MetadataEntry() const& noexcept {
	assertrx_dbg(headerParsed_);
	return entries_[metadataIndex_];
}

ExclusiveFile::ExclusiveFile(const std::string& path) : path_(path) {
	fd_ = fs::CreateExclusive(path);
	if (fd_ < 0) {
		const int errnum = errno;
		if (errnum == EEXIST) {
			// Nothing in the unpacked directory exists before the unpacker creates it, so this is somebody else's file.
			throw Error(errParams, "'{}' already exists", path);
		}
		throw Error(errSystem, "Unable to create '{}': {}", path, systemError(errnum));
	}
}

ExclusiveFile::~ExclusiveFile() { closeNoThrow(); }

ExclusiveFile::ExclusiveFile(ExclusiveFile&& other) noexcept : fd_(other.fd_), path_(std::move(other.path_)) { other.fd_ = -1; }

void ExclusiveFile::Preallocate(uint64_t size) {
	if (fs::Preallocate(fd_, size) < 0) {
		const int errnum = errno;
		// The writes then grow the file, and a lack of space shows as ENOSPC during them.
		if (errnum == EOPNOTSUPP) {
			return;
		}
		throw Error(errSystem, "Unable to allocate {} bytes for '{}': {}", size, path_, systemError(errnum));
	}
}

void ExclusiveFile::Write(std::span<const char> data) {
	if (fs::WriteAll(fd_, std::string_view(data.data(), data.size())) < 0) {
		const int errnum = errno;
		throw Error(errSystem, "Unable to write '{}': {}", path_, systemError(errnum));
	}
}

void ExclusiveFile::Sync() {
	if (fs::SyncFile(fd_) < 0) {
		const int errnum = errno;
		throw Error(errSystem, "Unable to flush '{}': {}", path_, systemError(errnum));
	}
}

void ExclusiveFile::Close() {
	if (fd_ < 0) {
		return;
	}
	const int res = fs::CloseFile(fd_);
	fd_ = -1;
	if (res < 0) {
		const int errnum = errno;
		throw Error(errSystem, "Unable to close '{}': {}", path_, systemError(errnum));
	}
}

void ExclusiveFile::closeNoThrow() noexcept {
	if (fd_ >= 0) {
		std::ignore = fs::CloseFile(fd_);
		fd_ = -1;
	}
}

std::vector<DirectoryEntry> ListDirectory(const std::string& path) {
	std::vector<DirectoryEntry> entries;
	std::error_code ec;
	for (std::filesystem::directory_iterator it(path, ec), end; !ec && it != end; it.increment(ec)) {
		const bool isDirectory = std::filesystem::is_directory(it->symlink_status(ec));
		if (ec) {
			break;
		}
		entries.push_back(DirectoryEntry{.name = it->path().filename().string(), .isDirectory = isDirectory});
	}
	if (ec) {
		throw Error(errSystem, "Unable to list '{}': {}", path, ec.message());
	}
	return entries;
}

void CreateDirectory(const std::string& path) {
	const std::filesystem::path directory(path);
	std::error_code ec;
	if (!std::filesystem::create_directory(directory, ec)) {
		throw Error(errSystem, "Unable to create directory '{}': {}", path, ec ? ec.message() : std::string("it already exists"));
	}
}

void ContainerUnpacker::CreateFiles(const std::string& dir, std::span<const ContainerEntry> entries) {
	dir_ = dir;
	files_.reserve(entries.size());
	for (const auto& entry : entries) {
		File& f = files_.emplace_back(File{.entry = entry, .file = ExclusiveFile(fs::JoinPath(dir_, entry.name))});
		f.file.Preallocate(entry.size);
	}
}

void ContainerUnpacker::Write(uint64_t payloadPos, std::span<const char> data) {
	while (!data.empty() && next_ < files_.size()) {
		auto& [entry, file] = files_[next_];
		if (payloadPos < entry.offset) {
			// The alignment bytes before the entry.
			const size_t skip = size_t(std::min(entry.offset - payloadPos, uint64_t(data.size())));
			payloadPos += skip;
			data = data.subspan(skip);
			continue;
		}
		// The sum fits: stage B checked that every entry ends inside the payload.
		const uint64_t end = entry.offset + entry.size;
		const size_t n = size_t(std::min(end - payloadPos, uint64_t(data.size())));
		file.Write(data.first(n));
		payloadPos += n;
		data = data.subspan(n);
		if (payloadPos == end) {
			file.Sync();
			file.Close();
			++next_;
		}
	}
}

uint64_t ContainerUnpacker::Finish() {
	// The parser has checked that every byte has arrived, so every file is complete and closed.
	assertrx_dbg(next_ == files_.size());
	for (const auto& found : ListDirectory(dir_)) {
		if (std::none_of(files_.begin(), files_.end(), [&found](const File& f) { return f.entry.name == found.name; })) {
			throw Error(errParams, "The unpacked directory holds '{}', which is not in the table of contents", printable(found.name));
		}
	}
	uint64_t total = 0;
	for (const auto& [entry, file] : files_) {
		checkUnpackedFile(file.Path(), entry.name, entry.size);
		total += entry.size;
	}
	if (fs::SyncDir(dir_) < 0) {
		throw Error(errSystem, "Unable to flush directory '{}': {}", dir_, systemError(errno));
	}
	return total;
}

ContainerStream::ContainerStream(std::string dir, uint64_t contentLength, std::function<void()> beforeFiles)
	: dir_(std::move(dir)), parser_(contentLength), beforeFiles_(std::move(beforeFiles)) {}

void ContainerStream::Append(std::span<const char> data) {
	// Stages A and B get only the bytes of the header. So the files exist before stage C checks the payload of the same piece.
	while (!parser_.HeaderParsed() && !data.empty()) {
		const uint64_t received = parser_.Received();
		const uint64_t stageEnd = received < ContainerParser::kPrefixSize ? ContainerParser::kPrefixSize : parser_.HeaderSize();
		const auto stageBytes = data.first(size_t(std::min<uint64_t>(data.size(), stageEnd - received)));
		parser_.Append(stageBytes);
		data = data.subspan(stageBytes.size());
		if (parser_.HeaderParsed()) {
			if (beforeFiles_) {
				beforeFiles_();
			}
			unpacker_.CreateFiles(dir_, parser_.Entries());
		}
	}
	if (!data.empty()) {
		const uint64_t payloadPos = parser_.Received() - parser_.HeaderSize();
		parser_.Append(data);
		unpacker_.Write(payloadPos, data);
	}
}

uint64_t ContainerStream::Finish() {
	parser_.Finish();
	const uint64_t total = unpacker_.Finish();
	// The checksum is computed from the files on the disk, so it also covers the unpacking.
	if (const std::string actual = UnpackedChecksumHex(dir_, parser_.Entries()); actual != parser_.ChecksumHex()) {
		throw Error(errParams, "Invalid model container: checksum mismatch: the container declares {}, the unpacked files give {}",
					parser_.ChecksumHex(), actual);
	}
	return total;
}

}  // namespace reindexer::embedding
