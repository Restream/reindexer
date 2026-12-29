#include "gtest/gtest.h"
#include "server/config.h"
#include "tools/errors.h"
#include "tools/fsops.h"

#include <filesystem>
#include <limits>
#include <string>
#include <string_view>
#include <vector>

namespace reindexer_tests {

namespace {

reindexer::Error parseCmd(std::vector<std::string> args, reindexer_server::ServerConfig& config) {
	args.insert(args.begin(), "reindexer_server");
	std::vector<char*> argv;
	argv.reserve(args.size());
	for (auto& arg : args) {
		argv.push_back(arg.data());
	}
	return config.ParseCmd(int(argv.size()), argv.data());
}

}  // namespace

TEST(ServerConfig, ParseFileRejectsDirectory) {
	const auto configDir{reindexer::fs::JoinPath(reindexer::fs::GetTempDir(), "reindexer_server_config_parse_file_test")};
	std::error_code ec;
	std::filesystem::remove_all(configDir, ec);
	ec.clear();

	ASSERT_TRUE(std::filesystem::create_directories(configDir, ec)) << ec.message();

	reindexer_server::ServerConfig config{false};
	const auto err = config.ParseFile(configDir);

	EXPECT_EQ(err.code(), errParams) << err.what();
	EXPECT_NE(std::string_view{err.what()}.find("not a regular file"), std::string_view::npos) << err.what();

	ec.clear();
	std::filesystem::remove_all(configDir, ec);
}

// The server mirrors every field of the core embedding configuration, with the same defaults.
TEST(ServerConfig, EmbeddersDefaultsMatchTheCore) {
	reindexer_server::ServerConfig config{false};
	const reindexer::EmbeddingRuntimeConfig core;
	EXPECT_EQ(config.Embedders.intraOpNumThreads, core.intraOpNumThreads);
	EXPECT_EQ(config.Embedders.maxConcurrency, core.maxConcurrency);
}

TEST(ServerConfig, EmbeddersFromYaml) {
	reindexer_server::ServerConfig config{false};
	auto err = config.ParseYaml(
		"embedders:\n"
		"  intra_op_num_threads: 65535\n"
		"  max_concurrency: 2\n");
	ASSERT_TRUE(err.ok()) << err.what();
	EXPECT_EQ(config.Embedders.intraOpNumThreads, 65535);
	EXPECT_EQ(config.Embedders.maxConcurrency, 2);

	// A type or range error stops the parsing; nothing is replaced by a default.
	const std::vector<std::string> broken = {
		"intra_op_num_threads: -1", "intra_op_num_threads: 65536", "intra_op_num_threads: abc",
		"max_concurrency: -1",		"max_concurrency: 65536",	   "max_concurrency: 1.5",
	};
	for (const auto& line : broken) {
		SCOPED_TRACE(line);
		reindexer_server::ServerConfig cfg{false};
		err = cfg.ParseYaml("embedders:\n  " + line + "\n");
		EXPECT_EQ(err.code(), errParseYAML) << err.what();
	}
	reindexer_server::ServerConfig cfg{false};
	EXPECT_EQ(cfg.ParseYaml("embedders: [1, 2]\n").code(), errParseYAML);
	EXPECT_TRUE(cfg.ParseYaml("embedders:\n").ok());
}

TEST(ServerConfig, EmbeddersFromCommandLine) {
	reindexer_server::ServerConfig config{false};
	auto err = parseCmd({"--embedders-intra-op-threads=3", "--embedders-max-concurrency=4"}, config);
	ASSERT_TRUE(err.ok()) << err.what();
	EXPECT_EQ(config.Embedders.intraOpNumThreads, 3);
	EXPECT_EQ(config.Embedders.maxConcurrency, 4);

	const std::vector<std::string> broken = {
		"--embedders-intra-op-threads=-1",	"--embedders-intra-op-threads=65536", "--embedders-intra-op-threads=1.5",
		"--embedders-intra-op-threads=abc", "--embedders-max-concurrency=65536",
	};
	for (const auto& arg : broken) {
		SCOPED_TRACE(arg);
		reindexer_server::ServerConfig cfg{false};
		err = parseCmd({arg}, cfg);
		EXPECT_EQ(err.code(), errParams) << err.what();
	}
}

// Every unsigned option takes an integer that fits into its field, with an optional '+': decimal digits on the command line, and in
// YAML also 0x for hexadecimal and a leading 0 for octal.
TEST(ServerConfig, UnsignedOptionsTakeOnlyNumbersThatFit) {
	reindexer_server::ServerConfig config{false};
	auto err =
		parseCmd({"--max-http-req=0", "--max-http-rsp=18446744073709551615", "--updatessize=+1024", "--background-threads=010"}, config);
	ASSERT_TRUE(err.ok()) << err.what();
	EXPECT_EQ(config.MaxHttpReqSize, 0u);
	EXPECT_EQ(config.MaxHttpRspSize, std::numeric_limits<size_t>::max());
	EXPECT_EQ(config.MaxUpdatesSize, 1024u);
	EXPECT_EQ(config.BackgroundThreads, 10u) << "the command line takes decimal digits only";

	std::vector<std::string> wrongArgs;
	for (const std::string flag : {"--max-http-req=", "--max-http-rsp=", "--updatessize=", "--background-threads="}) {
		for (const std::string value : {"-1", "18446744073709551616", "1.5", "abc", "0x10", "+", ""}) {
			wrongArgs.emplace_back(flag).append(value);
		}
	}
	for (const auto& arg : wrongArgs) {
		SCOPED_TRACE(arg);
		reindexer_server::ServerConfig cfg{false};
		err = parseCmd({arg}, cfg);
		EXPECT_EQ(err.code(), errParams) << err.what();
	}

	err = config.ParseYaml(
		"net:\n"
		"  max_updates_size: 0x800\n"
		"  max_http_rsp_size: +0\n"
		"  max_http_req_size: 18446744073709551615\n"
		"system:\n"
		"  background_threads: 010\n");
	ASSERT_TRUE(err.ok()) << err.what();
	EXPECT_EQ(config.MaxUpdatesSize, 2048u);
	EXPECT_EQ(config.MaxHttpRspSize, 0u);
	EXPECT_EQ(config.MaxHttpReqSize, std::numeric_limits<size_t>::max());
	EXPECT_EQ(config.BackgroundThreads, 8u) << "YAML takes a leading 0 as an octal number";
	std::vector<std::string> wrongYaml;
	for (const std::string key : {"net:\n  max_updates_size: ", "net:\n  maxupdatessize: ", "net:\n  max_http_rsp_size: ",
								  "net:\n  max_http_req_size: ", "net:\n  max_http_body_size: ", "system:\n  background_threads: "}) {
		for (const std::string value : {"-1", "18446744073709551616", "0x10000000000000000", "1.5", "abc", "08", "0x", "[1]"}) {
			wrongYaml.emplace_back(key).append(value).append("\n");
		}
	}
	for (const auto& yaml : wrongYaml) {
		SCOPED_TRACE(yaml);
		reindexer_server::ServerConfig cfg{false};
		err = cfg.ParseYaml(yaml);
		EXPECT_EQ(err.code(), errParseYAML) << err.what();
	}
}

}  // namespace reindexer_tests
