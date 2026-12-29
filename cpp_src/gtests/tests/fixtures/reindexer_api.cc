#include "reindexer_api.h"
#include "core/cjson/jsonbuilder.h"
#include "core/system_ns_names.h"
#include "tools/serilize/wrserializer.h"

namespace reindexer_tests {

using namespace reindexer;

void ReindexerApi::TurnOnJoinCache(std::string_view nsName, std::string_view mode) {
	WrSerializer ser;
	JsonBuilder jb(ser);

	jb.Put("type", "namespaces");
	auto nsArray = jb.Array("namespaces");
	auto ns = nsArray.Object();
	ns.Put("namespace", nsName);
	ns.Put("log_level", "none");
	ns.Put("join_cache_mode", mode);
	ns.Put("start_copy_policy_tx_size", 10000);
	ns.End();
	nsArray.End();
	jb.End();

	rt.UpsertJSON(kConfigNamespace, ser.Slice());
}

void ReindexerApi::initializeDefaultNs() {
	rt.OpenNamespace(default_namespace, StorageOpts().Enabled());
	rt.AddIndex(default_namespace, {"id", "hash", "int", IndexOpts().PK()});
	rt.AddIndex(default_namespace, {"value", "text", "string", IndexOpts()});
}

Item ReindexerApi::getMemStat(Reindexer& rx, std::string_view ns) {
	QueryResults qr;
	auto err = rx.Select(Query(kMemStatsNamespace).Where("name", CondEq, ns), qr);
	EXPECT_TRUE(err.ok()) << err.what();
	EXPECT_EQ(qr.Count(), 1);
	return qr.begin().GetItem(false);
}

}  // namespace reindexer_tests
