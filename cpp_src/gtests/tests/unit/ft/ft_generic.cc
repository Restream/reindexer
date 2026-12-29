#include <gtest/gtest-param-test.h>
#include <algorithm>
#include <chrono>
#include <cmath>
#include <fstream>
#include <limits>
#include <ranges>
#include <thread>
#include <tuple>
#include <unordered_map>
#include <unordered_set>
#include "core/cjson/cjsonbuilder.h"
#include "core/cjson/jsonbuilder.h"
#include "core/cjson/tagsmatcher.h"
#include "core/dbconfig.h"
#include "core/ft/ft_fast/frisosplitter.h"
#include "core/ft/limits.h"
#include "core/index/indextext/indextext.h"
#include "core/query/query.h"
#include "core/transaction/transaction.h"
#include "estl/gift_str.h"
#include "ft_api.h"
#include "gtests/tests/tests_data.h"
#include "json_helpers.h"
#include "tools/fsops.h"
#include "tools/stringstools.h"
#include "vendor/fmt/ranges.h"
#include "vendor/gason/gason.h"
#include "yaml-cpp/yaml.h"

namespace reindexer_tests {

using namespace std::string_view_literals;
using reindexer::fast_hash_map;
using reindexer::Query;
using reindexer::IndexOpts;

class [[nodiscard]] FTGenericApi : public FTApi {
protected:
	std::string_view GetDefaultNamespace() noexcept override { return "ft_generic_default_namespace"; }

	YAML::Node GetFTIndexMemStats(std::string_view nsName, std::string_view indexName) {
		auto qr = rt.Select(Query("#memstats").Where("name", CondEq, nsName));
		EXPECT_EQ(qr.Count(), 1u);
		if (qr.Count() != 1) {
			return {};
		}
		const auto ns = YAML::Load(std::string{qr.begin().GetItem().GetJSON()});
		for (const auto& index : ns["indexes"]) {
			if (index["name"].as<std::string>() == indexName) {
				return index;
			}
		}
		ADD_FAILURE() << "Fulltext index not found in #memstats: " << indexName;
		return {};
	}

	size_t GetFTMemorySize(const char* field, std::string_view nsName = "nm1", std::string_view indexName = "ft3") {
		return GetFTIndexMemStats(nsName, indexName)["indexing_struct_details"][field].as<size_t>();
	}

	void CreateAndFillSimpleNs(const std::string& ns, int from, int to, fast_hash_map<int, std::string>* outItems) {
		assertrx(from <= to);
		std::vector<std::string> items;
		items.reserve(to - from);
		rt.OpenNamespace(ns);
		rt.DefineNamespaceDataset(
			ns, {IndexDeclaration{"id", "hash", "int", IndexOpts().PK(), 0}, IndexDeclaration{"data", "hash", "string", IndexOpts(), 0}});
		reindexer::WrSerializer ser;
		for (int i = from; i < to; ++i) {
			ser.Reset();
			reindexer::JsonBuilder jb(ser);
			jb.Put("id", i);
			jb.Put("data", rt.RandString());
			jb.End();
			auto item = rt.NewItem(ns);
			if (outItems) {
				(*outItems)[i] = ser.Slice();
			}
			auto err = item.FromJSON(ser.Slice());
			ASSERT_TRUE(err.ok()) << err.what();
			rt.Upsert(ns, item);
		}
	}
	template <typename T>
	std::string PrintArray(const T& data, const std::string& name) {
		std::stringstream stream;
		stream << name << " :";
		for (const auto& v : data) {
			stream << v << ", ";
		}
		stream << std::endl;
		return stream.str();
	}
};

TEST_P(FTGenericApi, CompositeSelect) {
	Init(GetDefaultConfig(), NS1 | NS2);
	Add("An entity is something|"sv, "| that in exists entity as itself"sv, NS1 | NS2);
	Add("In law, a legal entity is|"sv, "|an entity that is capable of something bearing legal rights"sv, NS1 | NS2);
	Add("In politics, entity is used as|"sv, "| term for entity territorial divisions of some countries"sv, NS1 | NS2);

	for (const auto& query : CreateAllPermutatedQueries("", {"*entity", "somethin*"}, "")) {
		auto res = SimpleCompositeSelect(query);
		std::unordered_set<std::string_view> data{"An <b>entity</b> is <b>something</b>|"sv,
												  "| that in exists <b>entity</b> as itself"sv,
												  "An <b>entity</b> is <b>something</b>|d"sv,
												  "| that in exists entity as itself"sv,
												  "In law, a legal <b>entity</b> is|"sv,
												  "|an <b>entity</b> that is capable of <b>something</b> bearing legal rights"sv,
												  "al <b>entity</b> id"sv,
												  "|an entity that is capable of something bearing legal rights"sv,
												  "In politics, <b>entity</b> is used as|"sv,
												  "| term for <b>entity</b> territorial divisions of some countries"sv,
												  "s, <b>entity</b> id"sv,
												  "| term for entity territorial divisions of some countries"sv};

		rt.PrintQueryResults("nm1", res);
		for (auto it : res) {
			auto ritem(it.GetItem(false));
			for (auto idx = 1; idx < ritem.NumFields(); idx++) {
				auto field = ritem[idx].Name();
				if (field == "id") {
					continue;
				}
				auto it = data.find(ritem[field].As<std::string>());
				ASSERT_TRUE(it != data.end()) << ritem[field].As<std::string>();
				data.erase(it);
			}
		}
		EXPECT_TRUE(data.empty());
	}
}

TEST_P(FTGenericApi, CompositeSelectWithFields) {
	Init(GetDefaultConfig(), NS1 | NS2);
	AddInBothFields("An entity is something|"sv, "| that in exists entity as itself"sv, NS1 | NS2);
	AddInBothFields("In law, a legal entity is|"sv, "|an entity that is capable of something bearing legal rights"sv, NS1 | NS2);
	AddInBothFields("In politics, entity is used as|"sv, "| term for entity territorial divisions of some countries"sv, NS1 | NS2);

	for (const auto& query : CreateAllPermutatedQueries("", {"*entity", "somethin*"}, "")) {
		for (const char* field : {"ft1", "ft2"}) {
			auto res = CompositeSelectField(field, query);
			std::unordered_set<std::string_view> data{"An <b>entity</b> is <b>something</b>|"sv,
													  "An <b>entity</b> is <b>something</b>|d"sv,
													  "| that in exists <b>entity</b> as itself"sv,
													  "In law, a legal <b>entity</b> is|"sv,
													  "|an <b>entity</b> that is capable of <b>something</b> bearing legal rights"sv,
													  "an <b>entity</b> tdof <b>something</b> bd"sv,
													  "al <b>entity</b> id"sv,
													  "In politics, <b>entity</b> is used as|"sv,
													  "| term for <b>entity</b> territorial divisions of some countries"sv,
													  "ts <b>entity</b> ad"sv,
													  "s, <b>entity</b> id"sv,
													  "or <b>entity</b> td"sv};

			rt.PrintQueryResults("nm1", res);
			for (auto it : res) {
				auto ritem(it.GetItem(false));
				for (auto idx = 1; idx < ritem.NumFields(); idx++) {
					auto curField = ritem[idx].Name();
					if (curField != field) {
						continue;
					}
					auto it = data.find(ritem[curField].As<std::string>());
					ASSERT_TRUE(it != data.end());
					data.erase(it);
				}
			}
			EXPECT_TRUE(data.empty());
		}
	}
}

TEST_P(FTGenericApi, MergeWithSameNSAndSelectFunctions) {
	Init(GetDefaultConfig());
	AddInBothFields("An entity is something|"sv, "| that in exists entity as itself"sv);
	AddInBothFields("In law, a legal entity is|"sv, "|an entity that is capable of something bearing legal rights"sv);
	AddInBothFields("In politics, entity is used as|"sv, "| term for entity territorial divisions of some countries"sv);

	for (const auto& query : CreateAllPermutatedQueries("", {"*entity", "somethin*"}, "")) {
		for (const auto& field : {std::string("ft1"), std::string("ft2")}) {
			auto dsl = fmt::format("@{} {}", field, query);
			auto qr{reindexer::Query("nm1").Where("ft3", CondEq, dsl)};
			auto mqr{reindexer::Query("nm1").Where("ft3", CondEq, std::move(dsl))};
			mqr.AddFunction(field + " = snippet(<xxx>,\"\"</xf>,3,2,,d)");

			qr.Merge(std::move(mqr));
			qr.AddFunction(field + " = highlight(<b>,</b>)");
			auto res = rt.Select(qr);

			// Same namespace and the same item ids: one copy stays, the one that sorts earlier.
			// Equal fulltext ranks keep the smaller nsid, so the main query (highlight) stays.
			std::unordered_set<std::string_view> data{
				"An <b>entity</b> is <b>something</b>|"sv,	"| that in exists <b>entity</b> as itself"sv,
				"In law, a legal <b>entity</b> is|"sv,		"|an <b>entity</b> that is capable of <b>something</b> bearing legal rights"sv,
				"In politics, <b>entity</b> is used as|"sv, "| term for <b>entity</b> territorial divisions of some countries"sv};

			rt.PrintQueryResults("nm1", res);
			for (auto it : res) {
				auto ritem(it.GetItem(false));
				for (auto idx = 1; idx < ritem.NumFields(); idx++) {
					auto curField = ritem[idx].Name();
					if (curField != field) {
						continue;
					}
					auto found = data.find(ritem[curField].As<std::string>());
					ASSERT_TRUE(found != data.end()) << ritem[curField].As<std::string>();
					data.erase(found);
				}
			}
			EXPECT_TRUE(data.empty());
		}
	}
}

TEST_P(FTGenericApi, MergeOffsetDoesNotRepeatEqualRanks) {
	Init(GetDefaultConfig(), NS1 | NS2);
	for (int i = 0; i < 60; ++i) {
		Add("nm1"sv, fmt::format("rx some {} word", i), "rx some word"sv);
	}
	std::unordered_set<int> seen;
	for (const unsigned offset : {0u, 20u, 40u}) {
		auto qr = reindexer::Query("nm1")
					  .Where("ft3", CondEq, "rx")
					  .Merge(reindexer::Query("nm2").Where("ft3", CondEq, "word"))
					  .Offset(offset)
					  .Limit(20);
		auto res = rt.Select(qr);
		ASSERT_EQ(res.Count(), 20);
		for (auto it : res) {
			const int id = it.GetItem(false)["id"].As<int>();
			ASSERT_TRUE(seen.insert(id).second) << id;
		}
	}
}

TEST_P(FTGenericApi, SelectWithPlus) {
	Init(GetDefaultConfig());

	Add("added three words"sv);
	Add("added something else"sv);

	CheckAllPermutations("", {"+added"}, "", {{"!added! something else", ""}, {"!added! three words", ""}});
}

TEST_P(FTGenericApi, SelectWithPlusWithSingleAlternative) {
	auto cfg = GetDefaultConfig();
	cfg.kbLayoutMode = reindexer::FTConfig::KbLayoutMode::Disable;
	cfg.enableTranslit = false;
	Init(cfg);

	Add("мониторы"sv);

	// FT search by single mandatory word with single alternative
	CheckAllPermutations("", {"+монитор*"}, "", {{"!мониторы!", ""}});
}

TEST_P(FTGenericApi, SingleAffixQuerySubtermsLimit) {
	auto cfg = GetDefaultConfig();
	cfg.mergeLimit = 2;
	Init(cfg);

	Add("яблоко один"sv);
	Add("яблоня два"sv);
	Add("яблочный три"sv);
	Add("яблочник четыре"sv);
	Add("яблочная пятерка"sv);

	CheckResults("ябл*", {{"!яблоко! один", ""}, {"!яблоня! два", ""}}, true);
	CheckResults("*ябл*", {{"!яблоко! один", ""}, {"!яблоня! два", ""}}, true);

	Init(cfg);
	Add("аблоко один"sv);
	Add("бблоко два"sv);
	Add("вблоко три"sv);
	Add("гблоко четыре"sv);
	Add("дблоко пятерка"sv);

	CheckResults("*блоко", {{"!бблоко! два", ""}, {"!дблоко! пятерка", ""}}, true);
}

TEST_P(FTGenericApi, DisableTranslitKbLayout) {
	Init(GetDefaultConfig());
	Add("монитор"sv);
	Add("vjybnjh"sv);
	Add("monitor"sv);

	CheckAllPermutations("", {"монитор"}, "", {{"!монитор!", ""}, {"!vjybnjh!", ""}, {"!monitor!", ""}});

	auto cfg = GetDefaultConfig();
	cfg.kbLayoutMode = reindexer::FTConfig::KbLayoutMode::Disable;
	auto err = SetFTConfig(cfg, "nm1", "ft3", {"ft1", "ft2"});
	ASSERT_TRUE(err.ok()) << err.what();

	CheckAllPermutations("", {"монитор"}, "", {{"!монитор!", ""}, {"!monitor!", ""}});

	cfg.enableTranslit = false;
	err = SetFTConfig(cfg, "nm1", "ft3", {"ft1", "ft2"});
	ASSERT_TRUE(err.ok()) << err.what();

	CheckAllPermutations("", {"монитор"}, "", {{"!монитор!", ""}});
}

TEST_P(FTGenericApi, SkipTranslitAfterKbLayout) {
	auto cfg = GetDefaultConfig();
	cfg.stemmers.clear();
	Init(cfg);

	Add("монитор"sv);
	Add("monitor"sv);
	Add("vjybnjh"sv);
	Add("блок"sv);
	Add("blok"sv);
	Add("кот дом"sv);
	Add("kot дом"sv);
	Add("кот dom"sv);

	constexpr bool kWithOrder = false;
	CheckResults("vjybnjh", {{"!vjybnjh!", ""}, {"!монитор!", ""}}, kWithOrder);
	CheckResults("<kjr", {{"!блок!", ""}}, kWithOrder);
	CheckResults("vjybnj~", {{"!vjybnjh!", ""}, {"!монитор!", ""}}, kWithOrder);
	CheckResults("monito~", {{"!монитор!", ""}, {"!monitor!", ""}}, kWithOrder);
	CheckResults("rjnljv", {{"!кот дом!", ""}}, kWithOrder);

	Add("a12s"sv);
	Add("а12с"sv);
	// Both a12ы and its layout correction ф12s reach a12s by a typo. The first path allows transliteration.
	CheckResults("a12ы~", {{"!a12s!", ""}, {"!а12с!", ""}}, kWithOrder);
}

TEST_P(FTGenericApi, KbLayoutCorrectionHeuristic) {
	auto cfg = GetDefaultConfig();
	cfg.enableTranslit = false;
	Init(cfg);

	Add("монитор один"sv);
	Add("монитор два"sv);
	Add("монитор три"sv);
	Add("vjybnjh"sv);

	// Without '*': kbLayout is always applied
	CheckResults("монитор", {{"!монитор! один", ""}, {"!монитор! два", ""}, {"!монитор! три", ""}, {"!vjybnjh!", ""}}, false);
	CheckResults("vjybnjh", {{"!vjybnjh!", ""}, {"!монитор! один", ""}, {"!монитор! два", ""}, {"!монитор! три", ""}}, false);

	// Prefix with few dictionary words: kbLayout is still applied for non-short affix queries
	CheckResults("мони*", {{"!монитор! один", ""}, {"!монитор! два", ""}, {"!монитор! три", ""}, {"!vjybnjh!", ""}}, false);
}

TEST_P(FTGenericApi, KbLayoutShiftedSymbols) {
	auto cfg = GetDefaultConfig();
	cfg.enableTranslit = false;
	Init(cfg);

	Add("хата"sv);
	Add("ъезд"sv);
	Add("ждать"sv);
	Add("блок"sv);
	Add("юла"sv);
	Add("фисювуа"sv);
	Add("фис"sv);

	CheckResults("{fnf", {{"!хата!", ""}}, false);
	CheckResults("}tpl", {{"!ъезд!", ""}}, false);
	CheckResults(":lfnm", {{"!ждать!", ""}}, false);
	CheckResults("<kjr", {{"!блок!", ""}}, false);
	CheckResults(">kf", {{"!юла!", ""}}, false);
	CheckResults("=abc.def", {}, false);
	CheckResults("\"=abc\"", {}, false);
}

TEST_P(FTGenericApi, KbLayoutCorrectionHeuristicPrefixManyWords) {
	auto cfg = GetDefaultConfig();
	cfg.enableTranslit = false;
	cfg.enableNumbersSearch = false;
	Init(cfg);

	// >= 10 distinct words matching "мони*" → heuristic disables kbLayout
	Add("монитор0"sv);
	Add("монитор1"sv);
	Add("монитор2"sv);
	Add("монитор3"sv);
	Add("монитор4"sv);
	Add("монитор5"sv);
	Add("монитор6"sv);
	Add("монитор7"sv);
	Add("монитор8"sv);
	Add("монитор9"sv);
	Add("vjybnjh"sv);

	CheckResults("мони*",
				 {{"!монитор0!", ""},
				  {"!монитор1!", ""},
				  {"!монитор2!", ""},
				  {"!монитор3!", ""},
				  {"!монитор4!", ""},
				  {"!монитор5!", ""},
				  {"!монитор6!", ""},
				  {"!монитор7!", ""},
				  {"!монитор8!", ""},
				  {"!монитор9!", ""}},
				 false);
}

TEST_P(FTGenericApi, WrongKbLayoutPatternIgnoresHeuristic) {
	auto cfg = GetDefaultConfig();
	cfg.enableTranslit = false;
	cfg.enableNumbersSearch = false;
	Init(cfg);

	for (int i = 0; i < 10; ++i) {
		Add(std::to_string(i) + "vjyb");
	}
	Add("монибтор"sv);
	Add("префиксмонибтор"sv);

	// Heuristic disables kbLayout correction for "*vjyb", but the complete alternative sequence is always corrected with the leading
	// wildcard applied to the whole pattern.
	const auto qr = SimpleSelect("*vjyb,njh", false);
	EXPECT_EQ(qr.Count(), 12);
	bool correctedWrongKbLayoutPatternFound = false;
	bool correctedWrongKbLayoutPatternWithPrefixFound = false;
	for (auto it : qr) {
		correctedWrongKbLayoutPatternFound = correctedWrongKbLayoutPatternFound || it.GetItem(false)["ft1"].As<std::string>() == "монибтор";
		correctedWrongKbLayoutPatternWithPrefixFound =
			correctedWrongKbLayoutPatternWithPrefixFound || it.GetItem(false)["ft1"].As<std::string>() == "префиксмонибтор";
	}
	EXPECT_TRUE(correctedWrongKbLayoutPatternFound);
	EXPECT_TRUE(correctedWrongKbLayoutPatternWithPrefixFound);
}

TEST_P(FTGenericApi, WrongKbLayoutPatternWildcards) {
	auto cfg = GetDefaultConfig();
	cfg.enableTranslit = false;
	cfg.stemmers.clear();
	Init(cfg);

	Add("монибтор"sv);
	Add("префиксмонибтор"sv);
	Add("монибторсуффикс"sv);
	Add("префиксмонибторсуффикс"sv);
	Add("монитор"sv);
	Add("префиксмонитор"sv);
	Add("мониторсуффикс"sv);
	Add("префиксмониторсуффикс"sv);

	CheckResults("vjyb,njh", {{"!монибтор!", ""}, {"!монитор!", ""}}, false);
	CheckResults("*vjyb,njh", {{"!монибтор!", ""}, {"!префиксмонибтор!", ""}, {"!монитор!", ""}, {"!префиксмонитор!", ""}}, false);
	CheckResults("vjyb,njh*", {{"!монибтор!", ""}, {"!монибторсуффикс!", ""}, {"!монитор!", ""}, {"!мониторсуффикс!", ""}}, false);
	CheckResults("*vjyb,njh*",
				 {{"!монибтор!", ""},
				  {"!префиксмонибтор!", ""},
				  {"!монибторсуффикс!", ""},
				  {"!префиксмонибторсуффикс!", ""},
				  {"!монитор!", ""},
				  {"!префиксмонитор!", ""},
				  {"!мониторсуффикс!", ""},
				  {"!префиксмониторсуффикс!", ""}},
				 false);
}

TEST_P(FTGenericApi, WrongKbLayoutPatternLeadingWildcardBeforeSpecialSymbol) {
	auto cfg = GetDefaultConfig();
	cfg.enableTranslit = false;
	cfg.stemmers.clear();
	Init(cfg);

	Add("хлебопечка"sv);
	Add("префиксхлебопечка"sv);
	Add("хлебопечкасуффикс"sv);

	CheckResults("*[kt,jgtxrf", {{"!хлебопечка!", ""}, {"!префиксхлебопечка!", ""}}, false);
}

TEST_P(FTGenericApi, WrongKbLayoutPatternWithoutRegularTerm) {
	auto cfg = GetDefaultConfig();
	cfg.enableTranslit = false;
	cfg.stemmers.clear();
	Init(cfg);

	Add(";.,"sv);
	Add("жюб"sv);
	Add("ЖЮБ"sv);

	CheckResults(";.,", {{"!жюб!", ""}, {"!ЖЮБ!", ""}}, false);
}

TEST_P(FTGenericApi, WrongKbLayoutPatternTypos) {
	auto cfg = GetDefaultConfig();
	cfg.enableTranslit = false;
	cfg.stemmers.clear();
	Init(cfg);

	Add("блужоф"sv);
	Add("блужок"sv);
	Add("блужо"sv);

	const auto qr = SimpleSelect(",ke;ja~", false);
	EXPECT_EQ(qr.Count(), 3);
}

TEST_P(FTGenericApi, WrongKbLayoutPatternDisabled) {
	auto cfg = GetDefaultConfig();
	cfg.enableTranslit = false;
	cfg.kbLayoutMode = reindexer::FTConfig::KbLayoutMode::Disable;
	Init(cfg);
	Add("монибтор"sv);
	CheckResults("vjyb,njh", {}, false);
}

TEST_P(FTGenericApi, KbLayoutCorrectionHeuristicPrefixManyDocs) {
	auto cfg = GetDefaultConfig();
	cfg.enableTranslit = false;
	cfg.enableNumbersSearch = false;
	cfg.mergeLimit = 400;  // docs limit for heuristic = max(mergeLimit, 400) / 4 = 100
	Init(cfg);

	for (int i = 0; i < 101; ++i) {
		Add(std::string("монитор") + std::to_string(i));
	}
	Add("vjybnjh"sv);

	// Same dictionary word prefix, but docs exceed max(mergeLimit, 400)/4 → kbLayout disabled
	const auto qr = SimpleSelect("мони*", false);
	EXPECT_EQ(qr.Count(), 101);
	for (auto it : qr) {
		EXPECT_NE(it.GetItem(false)["ft1"].As<std::string>(), "vjybnjh");
	}
}

TEST_P(FTGenericApi, EnableKbLayoutConfigParse) {
	const reindexer::RHashMap<std::string, reindexer::FtIndexFieldPros> fields;
	reindexer::FTConfig cfg(1);

	cfg.parse(R"json({"enable_kb_layout":false})json", fields);
	EXPECT_EQ(cfg.kbLayoutMode, reindexer::FTConfig::KbLayoutMode::Disable);

	cfg.parse(R"json({"enable_kb_layout":true})json", fields);
	EXPECT_EQ(cfg.kbLayoutMode, reindexer::FTConfig::KbLayoutMode::Heuristic);

	cfg.parse(R"json({"enable_kb_layout":"disable"})json", fields);
	EXPECT_EQ(cfg.kbLayoutMode, reindexer::FTConfig::KbLayoutMode::Disable);

	cfg.parse(R"json({"enable_kb_layout":"enable"})json", fields);
	EXPECT_EQ(cfg.kbLayoutMode, reindexer::FTConfig::KbLayoutMode::Enable);

	cfg.parse(R"json({"enable_kb_layout":"HeUriStIc"})json", fields);
	EXPECT_EQ(cfg.kbLayoutMode, reindexer::FTConfig::KbLayoutMode::Heuristic);

	EXPECT_THROW(cfg.parse(R"json({"enable_kb_layout":"unknown"})json", fields), reindexer::Error);
	EXPECT_THROW(cfg.parse(R"json({"enable_kb_layout":1})json", fields), reindexer::Error);

	cfg.kbLayoutMode = reindexer::FTConfig::KbLayoutMode::Enable;
	EXPECT_NE(cfg.GetJSON({}).find(R"("enable_kb_layout":"enable")"), std::string::npos);

	cfg.kbLayoutMode = reindexer::FTConfig::KbLayoutMode::Disable;
	EXPECT_NE(cfg.GetJSON({}).find(R"("enable_kb_layout":"disable")"), std::string::npos);

	cfg.kbLayoutMode = reindexer::FTConfig::KbLayoutMode::Heuristic;
	EXPECT_NE(cfg.GetJSON({}).find(R"("enable_kb_layout":"heuristic")"), std::string::npos);
}

TEST_P(FTGenericApi, SelectWithMinus) {
	Init(GetDefaultConfig());

	Add("including me, excluding you"sv);
	Add("including all of them"sv);

	CheckAllPermutations("", {"+including", "-excluding"}, "", {{"!including! all of them", ""}});
	CheckAllPermutations("", {"including", "-excluding"}, "", {{"!including! all of them", ""}});
}

TEST_P(FTGenericApi, SelectWithFieldsList) {
	Init(GetDefaultConfig());

	Add("nm1"sv, "Never watch their games"sv, "Because nothing can be worse than Spartak Moscow"sv);
	Add("nm1"sv, "Spartak Moscow is the worst team right now"sv, "Yes, for sure"sv);

	CheckAllPermutations("@ft1 ", {"Spartak", "Moscow"}, "", {{"!Spartak Moscow! is the worst team right now", "Yes, for sure"}});
}

TEST_P(FTGenericApi, SelectWithRelevanceBoost) {
	Init(GetDefaultConfig());

	Add("She was a very bad girl"sv);
	Add("All the naughty kids go to hell, not to heaven"sv);
	Add("I've never seen a man as cruel as him"sv);

	CheckAllPermutations("@ft1 ", {"girl^2", "kids", "cruel^3"}, "",
						 {{"I've never seen a man as !cruel! as him", ""},
						  {"She was a very bad !girl!", ""},
						  {"All the naughty !kids! go to hell, not to heaven", ""}},
						 true);
}

TEST_P(FTGenericApi, SelectWithDistance) {
	Init(GetDefaultConfig());

	Add("Her nose was very very long"sv);
	Add("Her nose was exceptionally long"sv);
	Add("Her nose was long"sv);

	CheckResults("'nose long'~3", {{"Her !nose was long!", ""}, {"Her !nose was exceptionally long!", ""}}, true);
}

TEST_P(FTGenericApi, AreasOnSuffix) {
	auto ftCfg = GetDefaultConfig();
	ftCfg.optimization = reindexer::FTConfig::Optimization::CPU;
	Init(ftCfg);

	Add("the nos1 the nos2 the nosmn the nose"sv);
	Add("the ssmask the nnmask the mask the "sv);
	Add("the sslevel1 the nnlevel2 the kklevel the level"sv);
	Add("the nos1 the mmask stop nos2 table"sv);
	Add("Маша ела кашу. Каша кушалась сама. Маша кашляла."sv);

	CheckResults("каш*", {{"Маша ела !кашу. Каша! кушалась сама. Маша !кашляла!.", ""}}, false);
	CheckResults("nos*", {{"the !nos1! the !nos2! the !nosmn! the !nose!", ""}, {"the !nos1! the mmask stop !nos2! table", ""}}, false);
	CheckResults("*mask", {{"the !ssmask! the !nnmask! the !mask! the ", ""}, {"the nos1 the !mmask! stop nos2 table", ""}}, false);
	CheckResults("*level*", {{"the !sslevel1! the !nnlevel2! the !kklevel! the !level!", ""}}, false);
	CheckResults("+nos* +*mask ", {{"the !nos1! the !mmask! stop !nos2! table", ""}}, false);
}

TEST_P(FTGenericApi, DebugInfo) {
	auto ftCfg = GetDefaultConfig();
	Init(ftCfg);

	Add("Маша ела кашу. Каша кушалась сама. Машу ругали."sv);
	Add("Коля, Сеня гуляли."sv);
	Add("слово простая фраза что то еще."sv);
	Add("слово начало простая фраза конец что то еще простая фраза слово слово."sv);
	Add("жил пил гулял"sv);

	auto removeLineEnd = [](std::vector<std::string>& dataCompare) {
		for (auto& s : dataCompare) {
			s.erase(std::remove(s.begin(), s.end(), '\n'), s.end());
		}
	};

	{
		const auto q = reindexer::Query("nm1").Where("ft3", CondEq, "маша").AddFunction("ft3 = debug_rank()").Select("ft1");
		auto res = rt.Select(q);
		ASSERT_EQ(res.Count(), 1);
		auto it = res.begin();
		reindexer::WrSerializer wrSer;
		auto err = it.GetJSON(wrSer, false);
		ASSERT_TRUE(err.ok()) << err.what();
		// clang-format off
        std::vector<std::string> dataCompare={R"({"ft1":
"{term_rank:97.9844, term:маша, pattern:маша, bm25_norm:0.979844, term_len_boost:1, position_rank:1, norm_dist:0, proc:100, full_match_boost:0} Маша ела кашу. Каша кушалась сама.
 {term_rank:77.91719, term:маша, pattern:машу, bm25_norm:0.979844, term_len_boost:1, position_rank:0.994, norm_dist:0, proc:80, full_match_boost:0} Машу ругали."})"};
		// clang-format on
		removeLineEnd(dataCompare);
		ASSERT_EQ(wrSer.Slice(), dataCompare[0]);
	}

	{
		const auto q = reindexer::Query("nm1").Where("ft3", CondEq, "коля сеня").AddFunction("ft3 = debug_rank()").Select("ft1");
		auto res = rt.Select(q);
		ASSERT_EQ(res.Count(), 1);
		auto it = res.begin();
		reindexer::WrSerializer wrSer;
		auto err = it.GetJSON(wrSer, false);
		ASSERT_TRUE(err.ok()) << err.what();
		// clang-format off
		std::vector<std::string> dataCompare={R"({"ft1":
"{term_rank:102.23141, term:коля, pattern:коля, bm25_norm:1.0223141, term_len_boost:1, position_rank:1, norm_dist:0, proc:100, full_match_boost:0} Коля,
 {term_rank:102.12917, term:сеня, pattern:сеня, bm25_norm:1.0223141, term_len_boost:1, position_rank:0.999, norm_dist:0, proc:100, full_match_boost:0} Сеня гуляли."})"};
		// clang-format on
		removeLineEnd(dataCompare);
		ASSERT_EQ(wrSer.Slice(), dataCompare[0]);
	}

	{
		const auto q = reindexer::Query("nm1")
						   .Where("ft3", CondEq, "'начало простая фраза конец' 'простая фраза'")
						   .AddFunction("ft3 = debug_rank()")
						   .Select("ft1")
						   .Sort("id", SortOrder::Asc)
						   .WithRank();
		// clang-format off
        std::vector<std::string> dataCompare={
R"###({"ft1":"слово
 <!>{term_rank:93.89933, term:простая, pattern:простая, bm25_norm:0.9399332, term_len_boost:1, position_rank:0.999, norm_dist:0, proc:100, full_match_boost:0} простая
 {term_rank:85.76488, term:фраза, pattern:фраза, bm25_norm:0.9399332, term_len_boost:0.9142857, position_rank:0.998, norm_dist:0, proc:100, full_match_boost:0} фраза<!!>
 что то еще.","rank()":84.0})###",
R"##({"ft1":"слово
 <!>{term_rank:92.031586, term:начало, pattern:начало, bm25_norm:0.96248657, term_len_boost:0.95714283, position_rank:0.999, norm_dist:0, proc:100, full_match_boost:0} начало
 {term_rank:94.18042, term:простая, pattern:простая, bm25_norm:0.9436916, term_len_boost:1, position_rank:0.998, norm_dist:0, proc:100, full_match_boost:0}
 <!>{term_rank:94.18042, term:простая, pattern:простая, bm25_norm:0.9436916, term_len_boost:1, position_rank:0.998, norm_dist:0, proc:100, full_match_boost:0} простая
 {term_rank:86.02153, term:фраза, pattern:фраза, bm25_norm:0.9436916, term_len_boost:0.9142857, position_rank:0.997, norm_dist:0, proc:100, full_match_boost:0}
 {term_rank:86.02153, term:фраза, pattern:фраза, bm25_norm:0.9436916, term_len_boost:0.9142857, position_rank:0.997, norm_dist:0, proc:100, full_match_boost:0} фраза<!!>
 {term_rank:87.646774, term:конец, pattern:конец, bm25_norm:0.96248657, term_len_boost:0.9142857, position_rank:0.996, norm_dist:0, proc:100, full_match_boost:0} конец<!!>
 что то еще
 <!>{term_rank:94.18042, term:простая, pattern:простая, bm25_norm:0.9436916, term_len_boost:1, position_rank:0.998, norm_dist:0, proc:100, full_match_boost:0} простая
 {term_rank:86.02153, term:фраза, pattern:фраза, bm25_norm:0.9436916, term_len_boost:0.9142857, position_rank:0.997, norm_dist:0, proc:100, full_match_boost:0} фраза<!!>
 слово слово.","rank()":255.0})##"
            };
		// clang-format on
		removeLineEnd(dataCompare);
		auto res = rt.Select(q);
		ASSERT_EQ(res.Count(), 2);

		size_t i = 0;
		for (auto it : res) {
			reindexer::WrSerializer wrSer;
			auto err = it.GetJSON(wrSer, false);
			ASSERT_TRUE(err.ok()) << err.what();
			ASSERT_EQ(dataCompare[i], wrSer.Slice());
			i++;
		}
	}

	{
		const auto q = reindexer::Query("nm1")
						   .Where("ft3", CondEq, "'простыми фразами'")
						   .AddFunction("ft3 = debug_rank()")
						   .Select("ft1")
						   .Sort("id", SortOrder::Asc);
		// clang-format off
        std::vector<std::string> dataCompare={
R"###({"ft1":"слово
 <!>{term_rank:74.180466, term:простыми, pattern:простая, bm25_norm:0.9399332, term_len_boost:1, position_rank:0.999, norm_dist:0, proc:79, full_match_boost:0} простая
 {term_rank:73.3587, term:фразами, pattern:фраза, bm25_norm:0.9399332, term_len_boost:0.9625, position_rank:0.998, norm_dist:0, proc:81.25, full_match_boost:0} фраза<!!>
 что то еще."})###",
R"###({"ft1":"слово начало
 <!>{term_rank:74.402534, term:простыми, pattern:простая, bm25_norm:0.9436916, term_len_boost:1, position_rank:0.998, norm_dist:0, proc:79, full_match_boost:0} простая
 {term_rank:73.57823, term:фразами, pattern:фраза, bm25_norm:0.9436916, term_len_boost:0.9625, position_rank:0.997, norm_dist:0, proc:81.25, full_match_boost:0} фраза<!!>
 конец что то еще
 <!>{term_rank:74.402534, term:простыми, pattern:простая, bm25_norm:0.9436916, term_len_boost:1, position_rank:0.998, norm_dist:0, proc:79, full_match_boost:0} простая
 {term_rank:73.57823, term:фразами, pattern:фраза, bm25_norm:0.9436916, term_len_boost:0.9625, position_rank:0.997, norm_dist:0, proc:81.25, full_match_boost:0} фраза<!!>
 слово слово."})###"
            };
		// clang-format on
		removeLineEnd(dataCompare);

		auto res = rt.Select(q);
		ASSERT_EQ(res.Count(), 2);
		size_t i = 0;
		for (auto it : res) {
			reindexer::WrSerializer wrSer;
			auto err = it.GetJSON(wrSer, false);
			EXPECT_TRUE(err.ok()) << err.what();
			ASSERT_EQ(dataCompare[i], wrSer.Slice());
			i++;
		}
	}

	{
		const auto q = reindexer::Query("nm1").Where("ft3", CondEq, "жил~ пил").Select("ft1").AddFunction("ft3 = debug_rank()");
		auto res = rt.Select(q);
		ASSERT_EQ(res.Count(), 1);
		auto it = res.begin();
		reindexer::WrSerializer wrSer;
		auto err = it.GetJSON(wrSer, false);
		ASSERT_TRUE(err.ok()) << err.what();
		//clang-format off
		std::vector<std::string> dataCompare = {
			R"({"ft1":"{term_rank:102.23141, term:жил, pattern:жил, bm25_norm:1.0223141, term_len_boost:1, position_rank:1, norm_dist:0, proc:100, full_match_boost:0} жил
 {term_rank:71.489555, term:жил, pattern:пил, bm25_norm:1.0223141, term_len_boost:1, position_rank:0.999, norm_dist:0, proc:69.99915, full_match_boost:0}
 {term_rank:102.12917, term:пил, pattern:пил, bm25_norm:1.0223141, term_len_boost:1, position_rank:0.999, norm_dist:0, proc:100, full_match_boost:0} пил гулял"})"};
		//clang-format on
		removeLineEnd(dataCompare);
		ASSERT_EQ(wrSer.Slice(), dataCompare[0]);
	}
}

TEST_P(FTGenericApi, AreasMaxRank) {
	auto ftCfg = GetDefaultConfig();
	ftCfg.maxAreasInDoc = 3;
	Init(ftCfg);
	// the longer the word, the greater its rank
	Add("empty bb empty ccc empty dddd empty eeeee empty ffffff empty gggggggg empty hhhhhhhhh empty iiiiiiiiii empty jjjjjjjjjjj empty kkkkkkkkkkkk empty lllllllllllll"sv);
	Add("empty lllllllllllll empty ccc empty dddd empty eeeee empty ffffff empty gggggggg empty hhhhhhhhh empty iiiiiiiiii empty jjjjjjjjjjj empty kkkkkkkkkkkk empty bb"sv);
	// clang-format off
	CheckResults("bb ccc dddd eeeee ffffff gggggggg hhhhhhhhh iiiiiiiiii jjjjjjjjjjj kkkkkkkkkkkk lllllllllllll",
				{
					{"empty bb empty ccc empty dddd empty eeeee empty ffffff empty gggggggg empty hhhhhhhhh empty iiiiiiiiii empty !jjjjjjjjjjj! empty !kkkkkkkkkkkk! empty !lllllllllllll!", ""},
					{"empty !lllllllllllll! empty ccc empty dddd empty eeeee empty ffffff empty gggggggg empty hhhhhhhhh empty iiiiiiiiii empty !jjjjjjjjjjj! empty !kkkkkkkkkkkk! empty bb", ""}
				},
				 false);
	CheckResults("lllllllllllll bb ccc dddd eeeee ffffff gggggggg hhhhhhhhh iiiiiiiiii jjjjjjjjjjj kkkkkkkkkkkk",
			{
				{"empty !bb! empty !ccc! empty dddd empty eeeee empty ffffff empty gggggggg empty hhhhhhhhh empty iiiiiiiiii empty jjjjjjjjjjj empty kkkkkkkkkkkk empty !lllllllllllll!", ""},
				{"empty !lllllllllllll! empty !ccc! empty dddd empty eeeee empty ffffff empty gggggggg empty hhhhhhhhh empty iiiiiiiiii empty jjjjjjjjjjj empty kkkkkkkkkkkk empty !bb!", ""}
			},
			 false);
	CheckResults("bb ccc lllllllllllll dddd eeeee ffffff gggggggg  hhhhhhhhh iiiiiiiiii jjjjjjjjjjj kkkkkkkkkkkk",
		{
			{"empty !bb! empty !ccc! empty dddd empty eeeee empty ffffff empty gggggggg empty hhhhhhhhh empty iiiiiiiiii empty jjjjjjjjjjj empty kkkkkkkkkkkk empty !lllllllllllll!", ""},
			{"empty !lllllllllllll! empty !ccc! empty dddd empty eeeee empty ffffff empty gggggggg empty hhhhhhhhh empty iiiiiiiiii empty jjjjjjjjjjj empty kkkkkkkkkkkk empty !bb!", ""}
		},
		 false);
	CheckResults("lllllllllllll jjjjjjjjjjj kkkkkkkkkkkk bb ccc dddd eeeee ffffff gggggggg  hhhhhhhhh iiiiiiiiii",
		{
			{"empty bb empty ccc empty dddd empty eeeee empty ffffff empty gggggggg empty hhhhhhhhh empty iiiiiiiiii empty !jjjjjjjjjjj! empty !kkkkkkkkkkkk! empty !lllllllllllll!", ""},
			{"empty !lllllllllllll! empty ccc empty dddd empty eeeee empty ffffff empty gggggggg empty hhhhhhhhh empty iiiiiiiiii empty !jjjjjjjjjjj! empty !kkkkkkkkkkkk! empty bb", ""}
		},
	 	false);

	// clang-format on
}

TEST_P(FTGenericApi, SelectWithDistance2) {
	auto check = [&](bool withHighlight) {
		{
			std::vector<std::tuple<std::string, std::string>> expectedResultsH = {
				{"!one two!", ""}, {"!one ецщ!", ""}, {"empty !one two!", ""}, {"empty !one two! word", ""}};
			CheckResults(R"s("one two")s", withHighlight ? expectedResultsH : DelHighlightSign(expectedResultsH), false, withHighlight);
		}
		{
			std::vector<std::tuple<std::string, std::string>> expectedResultsH = {
				{"!one two!", ""}, {"!one ецщ!", ""}, {"empty !one two!", ""}, {"empty !one two! word", ""}};
			CheckResults(R"s("one two"~1)s", withHighlight ? expectedResultsH : DelHighlightSign(expectedResultsH), false, withHighlight);
		}
		{
			std::vector<std::tuple<std::string, std::string>> expectedResultsH = {{"!one two!", ""},
																				  {"!one ецщ!", ""},
																				  {"empty !one two!", ""},
																				  {"!one empty two!", ""},
																				  {"empty !one two! word", ""},
																				  {"word !one empty two!", ""},
																				  {"word !one empty empty two! word", ""}};
			CheckResults(R"s(+"one two"~3)s", withHighlight ? expectedResultsH : DelHighlightSign(expectedResultsH), false, withHighlight);
		}
		{
			std::vector<std::tuple<std::string, std::string>> expectedResultsH = {{"!one two!", ""},
																				  {"!one ецщ!", ""},
																				  {"empty !one two!", ""},
																				  {"!one empty two!", ""},
																				  {"empty !one two! word", ""},
																				  {"word !one empty two!", ""},
																				  {"word !one empty empty two! word", ""}};
			CheckResults(R"s("one two"~3)s", withHighlight ? expectedResultsH : DelHighlightSign(expectedResultsH), false, withHighlight);
		}
		{
			std::vector<std::tuple<std::string, std::string>> expectedResultsH = {
				{"!one two!", ""}, {"!one ецщ!", ""}, {"!empty one two!", ""}, {"!empty one two! word", ""}};
			CheckAllPermutations("", {"empty", R"s(+"one two")s"}, "",
								 withHighlight ? expectedResultsH : DelHighlightSign(expectedResultsH), false, " ", withHighlight);
		}
		{
			std::vector<std::tuple<std::string, std::string>> expectedResultsH = {{"!empty one two!", ""}, {"!empty one two! word", ""}};
			CheckAllPermutations("", {"+empty", R"s(+"one two")s"}, "",
								 withHighlight ? expectedResultsH : DelHighlightSign(expectedResultsH), false, " ", withHighlight);
		}
		{
			std::vector<std::tuple<std::string, std::string>> expectedResultsH = {{"!empty!", ""},
																				  {"!one two!", ""},
																				  {"!one ецщ!", ""},
																				  {"!empty one two!", ""},
																				  {"!empty one two! word", ""},
																				  {"one !empty! two", ""},
																				  {"word one !empty empty! two word", ""},
																				  {"word one !empty empty empty! two word", ""},
																				  {"word one !empty! two", ""},
																				  {"word one !empty empty empty! two two word", ""},
																				  {"word one one !empty empty empty! two word", ""}};
			CheckAllPermutations("", {"empty", R"s("one two")s"}, "", withHighlight ? expectedResultsH : DelHighlightSign(expectedResultsH),
								 false, " ", withHighlight);
		}
		{
			std::vector<std::tuple<std::string, std::string>> expectedResultsH = {{"!empty!", ""},
																				  {"one !empty! two", ""},
																				  {"word one !empty! two", ""},
																				  {"word one !empty empty! two word", ""},
																				  {"word one !empty empty empty! two word", ""},
																				  {"word one !empty empty empty! two two word", ""},
																				  {"word one one !empty empty empty! two word", ""}};
			CheckAllPermutations("", {"empty", R"s(-"one two")s"}, "",
								 withHighlight ? expectedResultsH : DelHighlightSign(expectedResultsH), false, " ", withHighlight);
		}
		{
			std::vector<std::tuple<std::string, std::string>> expectedResultsH = {{"!empty!", ""},
																				  {"one !empty! two", ""},
																				  {"word one !empty! two", ""},
																				  {"word one !empty empty! two word", ""},
																				  {"word one !empty empty empty! two word", ""},
																				  {"word one !empty empty empty! two two word", ""},
																				  {"word one one !empty empty empty! two word", ""}};
			CheckAllPermutations("", {R"s(-"one two")s", "+empty"}, "",
								 withHighlight ? expectedResultsH : DelHighlightSign(expectedResultsH), false, " ", withHighlight);
		}
		{
			std::vector<std::tuple<std::string, std::string>> expectedResultsH = {{"!one!", ""},
																				  {"!two!", ""},
																				  {"!one two!", ""},
																				  {"empty !one two!", ""},
																				  {"empty !one two! word", ""},
																				  {"!one! empty !two!", ""},
																				  {"word !one! empty !two!", ""},
																				  {"word !one! empty empty !two! word", ""},
																				  {"word !one! empty empty empty !two! word", ""},
																				  {"!one ецщ!", ""},
																				  {"word !one! empty empty empty !two two! word", ""},
																				  {"word !one one! empty empty empty !two! word", ""}};
			CheckAllPermutations("", {R"s("one")s", R"s("two")s"}, "",
								 withHighlight ? expectedResultsH : DelHighlightSign(expectedResultsH), false, " ", withHighlight);
		}
		{
			std::vector<std::tuple<std::string, std::string>> expectedResultsH = {{"!one!", ""},
																				  {"!two!", ""},
																				  {"!one two!", ""},
																				  {"empty !one two!", ""},
																				  {"empty !one two! word", ""},
																				  {"!one! empty !two!", ""},
																				  {"word !one! empty !two!", ""},
																				  {"word !one! empty empty !two! word", ""},
																				  {"word !one! empty empty empty !two! word", ""},
																				  {"!one ецщ!", ""},
																				  {"word !one! empty empty empty !two two! word", ""},
																				  {"word !one one! empty empty empty !two! word", ""}};
			CheckAllPermutations("", {R"s("one")s", R"s("")s", R"s("two")s"}, "",
								 withHighlight ? expectedResultsH : DelHighlightSign(expectedResultsH), false, " ", withHighlight);
		}
		{
			std::vector<std::tuple<std::string, std::string>> expectedResultsH = {{"!one!", ""},
																				  {"!two!", ""},
																				  {"!one two!", ""},
																				  {"empty !one two!", ""},
																				  {"empty !one two! word", ""},
																				  {"!one! empty !two!", ""},
																				  {"word !one! empty !two!", ""},
																				  {"word !one! empty empty !two! word", ""},
																				  {"word !one! empty empty empty !two! word", ""},
																				  {"!one ецщ!", ""},
																				  {"word !one! empty empty empty !two two! word", ""},
																				  {"word !one one! empty empty empty !two! word", ""}};
			CheckAllPermutations("", {R"s("one"~3)s", R"s(""~4)s", R"s("two"~5)s"}, "",
								 withHighlight ? expectedResultsH : DelHighlightSign(expectedResultsH), false, " ", withHighlight);
		}
		{
			std::vector<std::tuple<std::string, std::string>> expectedResultsH = {{"!one!", ""},
																				  {"!two!", ""},
																				  {"!empty!", ""},
																				  {"!one two!", ""},
																				  {"!empty one two!", ""},
																				  {"!empty one two! word", ""},
																				  {"!one empty two!", ""},
																				  {"word !one empty two!", ""},
																				  {"word !one empty empty two! word", ""},
																				  {"word !one empty empty empty two! word", ""},
																				  {"!one ецщ!", ""},
																				  {"word !one empty empty empty two two! word", ""},
																				  {"word !one one empty empty empty two! word", ""}};
			CheckAllPermutations("", {R"s("one")s", R"s("two")s", R"s("empty")s"}, "",
								 withHighlight ? expectedResultsH : DelHighlightSign(expectedResultsH), false, " ", withHighlight);
		}
		{
			std::vector<std::tuple<std::string, std::string>> expectedResultsH = {{"!one!", ""},
																				  {"!two!", ""},
																				  {"!empty!", ""},
																				  {"!one two!", ""},
																				  {"!empty one two!", ""},
																				  {"!empty one two! word", ""},
																				  {"!one empty two!", ""},
																				  {"word !one empty two!", ""},
																				  {"word !one empty empty two! word", ""},
																				  {"word !one empty empty empty two! word", ""},
																				  {"!one ецщ!", ""},
																				  {"word !one empty empty empty two two! word", ""},
																				  {"word !one one empty empty empty two! word", ""}};
			CheckAllPermutations("", {R"s("one")s", R"s("two")s", "empty"}, "",
								 withHighlight ? expectedResultsH : DelHighlightSign(expectedResultsH), false, " ", withHighlight);
		}
		{
			std::vector<std::tuple<std::string, std::string>> expectedResultsH = {{"!one!", ""},
																				  {"!two!", ""},
																				  {"!empty!", ""},
																				  {"!one two!", ""},
																				  {"!empty one two!", ""},
																				  {"!empty one two! word", ""},
																				  {"!one empty two!", ""},
																				  {"word !one empty two!", ""},
																				  {"word !one empty empty two! word", ""},
																				  {"word !one empty empty empty two! word", ""},
																				  {"!one ецщ!", ""},
																				  {"word !one empty empty empty two two! word", ""},
																				  {"word !one one empty empty empty two! word", ""}};
			CheckAllPermutations("", {R"s("one")s", R"s("")s", R"s("two")s", "empty"}, "",
								 withHighlight ? expectedResultsH : DelHighlightSign(expectedResultsH), false, " ", withHighlight);
		}
		{
			std::vector<std::tuple<std::string, std::string>> expectedResultsH = {{"!one!", ""},
																				  {"!two!", ""},
																				  {"!empty!", ""},
																				  {"!one two!", ""},
																				  {"!empty one two!", ""},
																				  {"!empty one two! word", ""},
																				  {"!one empty two!", ""},
																				  {"word !one empty two!", ""},
																				  {"word !one empty empty two! word", ""},
																				  {"word !one empty empty empty two! word", ""},
																				  {"!one ецщ!", ""},
																				  {"word !one empty empty empty two two! word", ""},
																				  {"word !one one empty empty empty two! word", ""}};
			CheckAllPermutations("", {R"s("one"~2)s", R"s("two"~3)s", "empty"}, "",
								 withHighlight ? expectedResultsH : DelHighlightSign(expectedResultsH), false, " ", withHighlight);
		}
		{
			std::vector<std::tuple<std::string, std::string>> expectedResultsH = {{"!empty!", ""},
																				  {"!one two!", ""},
																				  {"!one ецщ!", ""},
																				  {"!empty one two!", ""},
																				  {"!empty one two! word", ""},
																				  {"one !empty! two", ""},
																				  {"word one !empty empty! two word", ""},
																				  {"word one !empty empty empty! two word", ""},
																				  {"word one !empty! two", ""},
																				  {"word one !empty empty empty! two two word", ""},
																				  {"word one one !empty empty empty! two word", ""}};
			CheckAllPermutations("", {R"s("empty")s", R"s("one two")s"}, "",
								 withHighlight ? expectedResultsH : DelHighlightSign(expectedResultsH), false, " ", withHighlight);
		}
	};

	Init(GetDefaultConfig());

	Add("one"sv);
	Add("two"sv);
	Add("empty"sv);
	Add("one two"sv);
	Add("empty one two"sv);
	Add("empty one two word"sv);
	Add("one empty two"sv);
	Add("word one empty two"sv);
	Add("word one empty empty two word"sv);
	Add("word one empty empty empty two word"sv);
	Add("one ецщ"sv);
	Add("word one empty empty empty two two word"sv);
	Add("word one one empty empty empty two word"sv);

	check(true);
	check(false);
}

TEST_P(FTGenericApi, SelectWithDistance3) {
	Init(GetDefaultConfig());

	Add("one"sv);
	Add("two"sv);
	Add("three"sv);
	Add("empty"sv);
	Add("one two three"sv);
	Add("empty one two three"sv);
	Add("empty one two three word"sv);
	Add("one empty two three"sv);
	Add("word one empty two three"sv);
	Add("word one empty empty two word three"sv);
	Add("word one empty empty empty two word three"sv);
	Add("one ецщ three"sv);
	Add("one two empty two three"sv);
	Add("one two empty two empty empty three"sv);
	auto check = [&](bool withHighlight) {
		{
			std::vector<std::tuple<std::string, std::string>> expectedResultsH = {
				{"!one two three!", ""}, {"!one ецщ three!", ""}, {"empty !one two three!", ""}, {"empty !one two three! word", ""}};
			CheckResults(R"s("one two three")s", withHighlight ? expectedResultsH : DelHighlightSign(expectedResultsH), false,
						 withHighlight);
		}
		{
			std::vector<std::tuple<std::string, std::string>> expectedResultsH = {
				{"!one two three!", ""}, {"!one ецщ three!", ""}, {"empty !one two three!", ""}, {"empty !one two three! word", ""}};
			CheckResults(R"s("one two three"~1)s", withHighlight ? expectedResultsH : DelHighlightSign(expectedResultsH), false,
						 withHighlight);
		}
		{
			std::vector<std::tuple<std::string, std::string>> expectedResultsH = {{"!one two three!", ""},
																				  {"!one ецщ three!", ""},
																				  {"empty !one two three!", ""},
																				  {"!one empty two three!", ""},
																				  {"empty !one two three! word", ""},
																				  {"word !one empty two three!", ""},
																				  {"word !one empty empty two word three!", ""},
																				  {"!one two empty two three!", ""},
																				  {"!one two empty two empty empty three!", ""}};
			CheckResults(R"s("one two three"~3)s", withHighlight ? expectedResultsH : DelHighlightSign(expectedResultsH), false,
						 withHighlight);
		}
		{
			std::vector<std::tuple<std::string, std::string>> expectedResultsH = {{"!one two three!", ""},
																				  {"!one ецщ three!", ""},
																				  {"empty !one two three!", ""},
																				  {"!one empty two three!", ""},
																				  {"empty !one two three! word", ""},
																				  {"word !one empty two three!", ""}};
			CheckResults(R"s("one two three"~2)s", withHighlight ? expectedResultsH : DelHighlightSign(expectedResultsH), false,
						 withHighlight);
		}
		{
			std::vector<std::tuple<std::string, std::string>> expectedResultsH = {
				{"!one two three!", ""}, {"!one ецщ three!", ""}, {"!empty one two three!", ""}, {"!empty one two three! word", ""}};
			CheckAllPermutations("", {"empty", R"s(+"one two three")s"}, "",
								 withHighlight ? expectedResultsH : DelHighlightSign(expectedResultsH), false, " ", withHighlight);
		}

		{
			std::vector<std::tuple<std::string, std::string>> expectedResultsH = {{"!empty one two three!", ""},
																				  {"!empty one two three! word", ""}};
			CheckAllPermutations("", {"+empty", R"s(+"one two three")s"}, "",
								 withHighlight ? expectedResultsH : DelHighlightSign(expectedResultsH), false, " ", withHighlight);
		}

		{
			std::vector<std::tuple<std::string, std::string>> expectedResultsH = {{"!empty!", ""},
																				  {"!one two three!", ""},
																				  {"!one ецщ three!", ""},
																				  {"!empty one two three!", ""},
																				  {"one two !empty! two three", ""},
																				  {"!empty one two three! word", ""},
																				  {"one !empty! two three", ""},
																				  {"word one !empty empty! two word three", ""},
																				  {"word one !empty empty empty! two word three", ""},
																				  {"word one !empty! two three", ""},
																				  {"one two !empty! two !empty empty! three", ""}};
			CheckAllPermutations("", {"empty", R"s("one two three")s"}, "",
								 withHighlight ? expectedResultsH : DelHighlightSign(expectedResultsH), false, " ", withHighlight);
		}
		{
			std::vector<std::tuple<std::string, std::string>> expectedResultsH = {{"!empty!", ""},
																				  {"one !empty! two three", ""},
																				  {"word one !empty! two three", ""},
																				  {"word one !empty empty! two word three", ""},
																				  {"word one !empty empty empty! two word three", ""},
																				  {"one two !empty! two three", ""},
																				  {"one two !empty! two !empty empty! three", ""}};
			CheckAllPermutations("", {"empty", R"s(-"one two three")s"}, "",
								 withHighlight ? expectedResultsH : DelHighlightSign(expectedResultsH), false, " ", withHighlight);
		}
		{
			std::vector<std::tuple<std::string, std::string>> expectedResultsH = {{"!empty!", ""},
																				  {"one !empty! two three", ""},
																				  {"word one !empty! two three", ""},
																				  {"word one !empty empty! two word three", ""},
																				  {"word one !empty empty empty! two word three", ""},
																				  {"one two !empty! two three", ""},
																				  {"one two !empty! two !empty empty! three", ""}};
			CheckAllPermutations("", {R"s(-"one two three")s", "+empty"}, "",
								 withHighlight ? expectedResultsH : DelHighlightSign(expectedResultsH), false, " ", withHighlight);
		}
	};
	check(true);
	check(false);
}

TEST_P(FTGenericApi, SelectWithDistanceSubTerm) {
	Init(GetDefaultConfig());
	Add("one two empty щту two empty one ецщ"sv);
	CheckResults(R"s("one two")s", {{"!one two! empty !щту two! empty !one ецщ!", ""}}, false, true);
	CheckResults(R"s("one two")s", {{"one two empty щту two empty one ецщ", ""}}, false, false);
}

TEST_P(FTGenericApi, SelectWithDistance2Field) {
	Init(GetDefaultConfig());
	Add("empty two empty two one"sv, "two"sv);
	// 24 bits - the number of words in the field
	CheckResults("'one two'~" + std::to_string((1 << 24) + 100), {}, false);
}

TEST_P(FTGenericApi, SelectWithSeveralGroup) {
	Init(GetDefaultConfig());

	Add("one empty two word three four"sv);
	Add("word one empty two word three four word"sv);
	Add("one three two four"sv);
	Add("word three one two four word"sv);
	CheckAllPermutations("", {R"s(+"one two"~2)s", R"s(+"three four"~3)s"}, "",
						 {{"!one empty two! word !three four!", ""},
						  {"word !one empty two! word !three four! word", ""},
						  {"!one three two four!", ""},
						  {"word !three one two four! word", ""}},
						 false);
}

TEST_P(FTGenericApi, SelectWithGroupAndTyposInComposite) {
	Init(GetDefaultConfig());

	Add("nm1", "Слово пацана", "Слава Никитин");
	Add("nm1", "Слава Ильин", "Слово пацана 2");
	Add("nm1", "Слова пацана", "На асфальте");
	Add("nm1", "Слово реального пацана", "Слово Славы");
	Add("nm1", "Слава труду слова", "Слово слава пацану");
	Add("nm1", "Слово слава пацану", "Слава труду слова");

	CheckAllPermutations("", {"'=слова~ пацана~'"}, "",
						 {{"!Слово пацана!", "Слава Никитин"},
						  {"Слава Ильин", "!Слово пацана! 2"},
						  {"!Слова пацана!", "На асфальте"},
						  {"Слава труду слова", "Слово !слава пацану!"},
						  {"Слово !слава пацану!", "Слава труду слова"}});
}

TEST_P(FTGenericApi, NumberToWordsSelect) {
	Init(GetDefaultConfig());
	auto row1 = Add("оценка 52 майкл джордан 23 пятьдесят"sv);
	auto row2 = Add("8"sv);
	auto row3 = Add("41 цифра и еще цифра 241"sv);
	auto row4 = Add("начало 120 цифра и еще цифра 9120 конец"sv);
	auto row5 = Add("слово один пять два 5 семь 7 ещё пять слово"sv);
	auto row6 = Add("слово один 5 два пять семь 7 ещё 5 слово"sv);
	auto row7 = Add("1000000000000 1000000000 50000000055 1000000"sv);
	auto row8 = Add("70 1 7 77 377 70 7"sv);

	auto select = [this](int id, const std::string& ftQuery, const std::string& result) {
		auto q{reindexer::Query("nm1").Where("ft3", CondEq, ftQuery).And().Where("id", CondEq, id).WithRank()};
		q.AddFunction("ft3 = highlight(!,!)");
		auto res = rt.Select(q);
		ASSERT_EQ(res.Count(), 1);
		auto item = res.begin().GetItem();
		std::string val = item["ft1"].As<std::string>();
		ASSERT_EQ(val, result);
	};
	select(row1.second, "52 +двадцать +три", "оценка !52! майкл джордан !23! пятьдесят");
	select(row2.second, "восемь", "!8!");
	select(row3.second, "сорок", "!41! цифра и еще цифра !241!");
	select(row3.second, "один", "!41! цифра и еще цифра !241!");
	select(row4.second, "сто конец", "начало !120! цифра и еще цифра !9120 конец!");
	select(row4.second, "тысяч", "начало 120 цифра и еще цифра !9120! конец");
	select(row5.second, "пять", "слово один !пять! два !5! семь 7 ещё !пять! слово");
	select(row6.second, "пять", "слово один !5! два !пять! семь 7 ещё !5! слово");
	select(row7.second, "миллиардов", "1000000000000 !1000000000 50000000055! 1000000");
	select(row8.second, "\"=семьдесят =семь\"", "70 1 7 !77 377 70 7!");
}

TEST_P(FTGenericApi, NumberToWordsArraysSelect) {
	auto cfg = GetDefaultConfig();
	cfg.enableNumbersSearch = true;
	Init(cfg, 0);
	const auto configJson = cfg.GetJSON(fast_hash_map<std::string, int>());

	// Create namespace and index
	constexpr std::string_view kNsName = "NumberToWordsArraysSelect";
	reindexer::IndexDef ftIndexDef("ft", {"arr_int", "arr_string", "arr_int_noidx", "arr_string_noidx"}, IndexType::IndexCompositeFastFT,
								   IndexOpts().SetConfig(IndexFastFT, configJson));
	rt.OpenNamespace(kNsName);
	rt.DefineNamespaceDataset(kNsName, {IndexDeclaration{"id", "hash", "int", IndexOpts().PK(), 0},
										IndexDeclaration{"arr_int", "hash", "int", IndexOpts().Array(), 0},
										IndexDeclaration{"arr_string", "tree", "string", IndexOpts().Array(), 0}});
	rt.AddIndex(kNsName, ftIndexDef);

	// Fill data
	for (int i = 0; i < 4; ++i) {
		reindexer::Item item = rt.NewItem(kNsName);
		item["id"] = i;

		auto createArray = [mult = i + 1](bool isString) {
			constexpr unsigned kArraySize = 90;
			reindexer::VariantArray ret;
			ret.reserve(kArraySize);
			for (unsigned j = 0; j < kArraySize; ++j) {
				int val = mult * 100 + j;
				ret.emplace_back(isString ? reindexer::Variant(std::to_string(val)) : reindexer::Variant(val));
			}
			return ret;
		};

		switch (i) {
			case 0: {
				bool isString = false;
				item["arr_int"] = createArray(isString);
			} break;
			case 1: {
				bool isString = true;
				item["arr_string"] = createArray(isString);
			} break;
			case 2: {
				bool isString = false;
				item["arr_int_noidx"] = createArray(isString);
			} break;
			case 3: {
				bool isString = true;
				item["arr_string_noidx"] = createArray(isString);
			} break;
			default:
				assertrx(false);
		}
		rt.Upsert(kNsName, item);
	}

	// Check selections
	auto selectAndCheck = [this, kNsName](std::string_view ftQuery, int expectedId) {
		SCOPED_TRACE(ftQuery);
		auto q = reindexer::Query(kNsName).Where("ft", CondEq, ftQuery);
		auto res = rt.Select(q);
		ASSERT_EQ(res.Count(), 1);
		auto item = res.begin().GetItem();
		EXPECT_EQ(item["id"].As<int>(), expectedId);
	};

	selectAndCheck("=сто", 0);
	selectAndCheck("=двести", 1);
	selectAndCheck("=триста", 2);
	selectAndCheck("=четыреста", 3);

	// Update index to dense
	ftIndexDef.SetOpts(IndexOpts().Dense().SetConfig(IndexFastFT, configJson));
	rt.UpdateIndex(kNsName, ftIndexDef);

	// Check the same selections
	selectAndCheck("=сто", 0);
	selectAndCheck("=двести", 1);
	selectAndCheck("=триста", 2);
	selectAndCheck("=четыреста", 3);
}

// Make sure FT seeks by a huge number set by string in DSL
TEST_P(FTGenericApi, HugeNumberToWordsSelect) {
	// Initialize namespace
	Init(GetDefaultConfig());
	// Add a record with a big number
	Add("много 7343121521906522180408440 денег"sv, ""sv);
	// Execute FT query, where search words are set as strings
	auto qr = SimpleSelect(
		"+семь +септиллионов +триста +сорок +три +секстиллиона +сто +двадцать +один +квинтиллион +пятьсот +двадцать +один +квадриллион "
		"+девятьсот +шесть +триллионов +пятьсот +двадцать +два +миллиарда +сто +восемьдесят +миллионов +четыреста +восемь +тысяч "
		"+четыреста +сорок");
	// Make sure it found this only string
	ASSERT_TRUE(qr.Count() == 1);
	auto item = qr.begin().GetItem();
	std::string json = item["ft1"].As<std::string>();
	ASSERT_EQ(json, "много !7343121521906522180408440! денег");
}

// Make sure way too huge numbers are ignored in FT
TEST_P(FTGenericApi, HugeNumberToWordsSelect2) {
	// Initialize namespace
	Init(GetDefaultConfig());
	// Add a record with a huge number
	Add("1127343121521906522180408440"sv, ""sv);
	// Execute FT query, where search words are set as strings
	const std::string_view searchWord =
		"+один +октиллион +сто +двадцать +семь +септиллионов +триста +сорок +три +секстиллиона +сто +двадцать +один +квинтиллион "
		"+пятьсот "
		"+двадцать +один +квадриллион +девятьсот +шесть +триллионов +пятьсот +двадцать +два +миллиарда +сто +восемьдесят +миллионов "
		"+четыреста +восемь +тысяч +четыреста +сорок";
	auto q{reindexer::Query("nm1").Where("ft3", CondEq, searchWord)};
	auto qr = rt.Select(q);
	// Make sure it has found absolutely nothing
	ASSERT_EQ(qr.Count(), 0);
}

TEST_P(FTGenericApi, DeleteTest) {
	Init(GetDefaultConfig());

	std::unordered_map<std::string, int> data;
	for (int i = 0; i < 10000; ++i) {
		data.insert(Add(rt.RuRandString()));
	}
	auto res = SimpleSelect("entity");
	for (int i = 0; i < 10000; ++i) {
		data.insert(Add(rt.RuRandString()));
	}
	res = SimpleSelect("entity");

	data.insert(Add("An entity is something that exists as itself"sv));
	data.insert(Add("In law, a legal entity is an entity that is capable of bearing legal rights"sv));
	data.insert(Add("In politics, entity is used as term for territorial divisions of some countries"sv));
	data.insert(Add("Юридическое лицо — организация, которая имеет обособленное имущество"sv));
	data.insert(Add("Aftermath - the consequences or aftereffects of a significant unpleasant event"sv));
	data.insert(Add("Food prices soared in the aftermath of the drought"sv));
	data.insert(Add("In the aftermath of the war ..."sv));

	Delete(data.find("In law, a legal entity is an entity that is capable of bearing legal rights")->second);
	res = SimpleSelect("entity");

	// TODO: add validation
}

TEST_P(FTGenericApi, MemoryStatsBreakdown) {
	auto cfg = GetDefaultConfig();
	cfg.stopWords.clear();
	Init(cfg);

	enum class [[nodiscard]] Built { No, Yes };
	enum [[nodiscard]] Highlight { WithoutHighlight, WithHighlight };
	const auto checkStats = [this](size_t wordsCount, Built built) {
		auto qr = rt.Select(Query("#memstats").Where("name", CondEq, "nm1"));
		ASSERT_EQ(qr.Count(), 1);
		const auto ns = YAML::Load(std::string{qr.begin().GetItem().GetJSON()});
		YAML::Node ft;
		for (const auto& index : ns["indexes"]) {
			if (index["name"].as<std::string>() == "ft3") {
				ft.reset(index);
			} else if (index["name"].as<std::string>() == "id") {
				EXPECT_FALSE(index["text_index_stats"].IsDefined());
				EXPECT_FALSE(index["indexing_struct_details"].IsDefined());
			}
		}
		ASSERT_TRUE(ft.IsMap());
		EXPECT_EQ(ft["is_built"].as<bool>(), built == Built::Yes);
		const auto stats = ft["text_index_stats"];
		EXPECT_EQ(stats["words_count"].as<size_t>(), wordsCount);
		const auto typoGroups = stats["typos_groups_count"].as<size_t>();
		const auto typoKeys = stats["typos_keys_count"].as<size_t>();
		EXPECT_LE(typoGroups, typoKeys);
		if (wordsCount == 0) {
			EXPECT_EQ(typoGroups, 0u);
			EXPECT_EQ(typoKeys, 0u);
		}
		EXPECT_FALSE(stats["memory"].IsDefined());
		const auto mem = ft["indexing_struct_details"];
		ASSERT_TRUE(mem.IsMap());
		size_t total = 0;
		for (const auto* field :
			 {"words_size", "words_map_size", "word_ids_size", "suffixes_size", "typos_size", "postings_size", "vdocs_size",
			  "vdoc_merge_info_size", "vdoc_id_map_size", "free_vdoc_ids_size", "pending_vdocs_size", "vdoc_set_size", "auxiliary_size"}) {
			ASSERT_TRUE(mem[field].IsDefined()) << field;
			total += mem[field].as<size_t>();
		}
		EXPECT_EQ(total, ft["indexing_struct_size"].as<size_t>());
		const size_t capacity = mem["postings_capacity_size"].as<size_t>();
		EXPECT_LE(capacity, mem["postings_size"].as<size_t>());
		if (wordsCount == 0) {
			EXPECT_EQ(capacity, 0);
		} else {
			EXPECT_GT(capacity, 0);
			EXPECT_GT(mem["words_size"].as<size_t>(), 0);
			EXPECT_GT(mem["words_map_size"].as<size_t>(), 0);
			EXPECT_GT(mem["word_ids_size"].as<size_t>(), 0);
		}
		if (GetParam() == reindexer::FTConfig::Optimization::Memory) {
			ASSERT_TRUE(mem["packed_data_size"].IsDefined());
			const size_t packed = mem["packed_data_size"].as<size_t>();
			EXPECT_LE(packed, capacity);
			if (wordsCount == 0) {
				EXPECT_EQ(packed, 0);
			} else {
				EXPECT_GT(packed, 0);
			}
		} else {
			EXPECT_FALSE(mem["packed_data_size"].IsDefined());
		}
	};

	checkStats(0, Built::No);
	Add("alpha alpha beta"sv);
	Add("alpha alpha beta"sv);
	Add("gamma"sv);
	checkStats(0, Built::No);  // Pending texts are not dictionary entries yet.
	ASSERT_EQ(SimpleSelect("alpha", WithoutHighlight).Count(), 2);
	checkStats(3, Built::Yes);	// Count unique words, not occurrences or documents.

	const auto dataSize = [this] { return GetFTIndexMemStats("nm1", "ft1")["data_size"].as<size_t>(0); };
	const size_t beforeDelta = dataSize();
	const int deltaId = Add("delta"sv).second;
	ASSERT_GT(dataSize(), beforeDelta);
	checkStats(3, Built::No);
	ASSERT_EQ(SimpleSelect("delta", WithoutHighlight).Count(), 1);
	checkStats(4, Built::Yes);

	Delete(deltaId);
	EXPECT_EQ(dataSize(), beforeDelta);
	ASSERT_EQ(SimpleSelect("delta", WithoutHighlight).Count(), 0);
	checkStats(4, Built::Yes);	// Cleanup does not remove dictionary entries.

	cfg.maxTypos = 0;  // Changing this option clears the inverted index.
	SetFTConfig(cfg);
	checkStats(0, Built::No);
	ASSERT_EQ(SimpleSelect("alpha", WithoutHighlight).Count(), 2);
	checkStats(3, Built::Yes);	// Full rebuild drops the deleted word.
}

TEST_P(FTGenericApi, DebugRankCacheLimits) {
	auto cfg = GetDefaultConfig();
	Init(cfg);
	std::string text;
	for (int i = 0; i < 256; ++i) {
		text += "target filler ";
	}
	Add(text);

	const auto plain = Query("nm1").Where("ft3", CondEq, "target").WithRank();
	const auto debug = Query(plain).AddFunction("ft3=debug_rank()");
	const auto selectText = [&](const Query& query) {
		const auto res = rt.Select(query);
		EXPECT_EQ(res.Count(), 1u);
		return res.Count() ? res.begin().GetItem()["ft1"].As<std::string>() : std::string{};
	};
	const auto cacheSize = [&] { return GetFTIndexMemStats("nm1", "ft3")["idset_cache"]["total_size"].as<size_t>(); };
	const auto setCacheLimit = [&](size_t bytes) {
		rt.UpsertJSON(
			"#config",
			fmt::format(
				R"({{"type":"namespaces","namespaces":[{{"namespace":"nm1","cache":{{"ft_index_hits_to_cache":1,"ft_index_cache_size":{}}}}}]}})",
				bytes));
	};

	setCacheLimit(1024 * 1024);
	const auto annotated = selectText(debug);
	ASSERT_NE(annotated.find("term:target, pattern:target"), std::string::npos);
	ASSERT_GT(annotated.size(), text.size() + 8192);
	const size_t debugBytes = cacheSize();
	ASSERT_GE(debugBytes, annotated.size() - text.size());

	setCacheLimit(debugBytes);
	ASSERT_EQ(selectText(plain), text);
	ASSERT_LT(cacheSize(), debugBytes);
	EXPECT_EQ(selectText(debug), annotated);
	EXPECT_EQ(cacheSize(), debugBytes);

	const auto checkRankEntryPreserved = [&] {
		ASSERT_EQ(selectText(plain), text);
		const size_t rankBytes = cacheSize();
		ASSERT_GT(rankBytes, 0u);
		EXPECT_EQ(selectText(debug), annotated);
		EXPECT_EQ(cacheSize(), rankBytes);
	};
	setCacheLimit(debugBytes - 1);
	checkRankEntryPreserved();

	setCacheLimit(1024 * 1024);
	cfg.maxTotalAreasToCache = 0;
	SetFTConfig(cfg);
	checkRankEntryPreserved();
}

TEST_P(FTGenericApi, SynonymsMemoryStats) {
	auto cfg = GetDefaultConfig();
	cfg.stopWords.clear();
	cfg.maxTypos = 0;
	Init(cfg);
	Add("alpha"sv);
	ASSERT_EQ(rt.Select(Query("nm1").Where("ft3", CondEq, "alpha")).Count(), 1u);
	const size_t withoutSynonyms = GetFTMemorySize("auxiliary_size");

	cfg.synonyms = {{.tokens = {"firstalias"}, .alternatives = {"alpha"}}};
	SetFTConfig(cfg);
	const size_t withSynonyms = GetFTMemorySize("auxiliary_size");
	ASSERT_GT(withSynonyms, 0u);
	ASSERT_GT(withSynonyms, withoutSynonyms);
	ASSERT_EQ(rt.Select(Query("nm1").Where("ft3", CondEq, "firstalias")).Count(), 1u);

	for (int i = 0; i < 64; ++i) {
		cfg.synonyms.push_back({.tokens = {fmt::format("additionalalias{}", i)}, .alternatives = {"alpha", "several alternative words"}});
	}
	SetFTConfig(cfg);
	const size_t expanded = GetFTMemorySize("auxiliary_size");
	EXPECT_GT(expanded, withSynonyms);
	ASSERT_EQ(rt.Select(Query("nm1").Where("ft3", CondEq, "additionalalias63")).Count(), 1u);

	SetFTConfig(cfg);
	EXPECT_EQ(GetFTMemorySize("auxiliary_size"), expanded) << "Reapplying the same synonyms must not accumulate memory";
	cfg.synonyms.clear();
	SetFTConfig(cfg);
	EXPECT_EQ(GetFTMemorySize("auxiliary_size"), withoutSynonyms);
	EXPECT_EQ(rt.Select(Query("nm1").Where("ft3", CondEq, "firstalias")).Count(), 0u);
}

TEST_P(FTGenericApi, PendingVdocsMemoryReusedAfterTransactions) {
	constexpr std::string_view kNs = "pending_vdocs_memory_stats";
	auto cfg = GetDefaultConfig(1);
	cfg.stopWords.clear();
	cfg.maxTypos = 0;
	cfg.enableNumbersSearch = false;
	Init(cfg, 0);
	rt.OpenNamespace(kNs);
	rt.DefineNamespaceDataset(kNs, {IndexDeclaration{"id", "hash", "int", IndexOpts().PK(), 0}});
	rt.AddIndex(kNs, reindexer::IndexDef("ft", {"ft"}, IndexFastFT, IndexOpts().SetConfig(IndexFastFT, GetFTConfigJSON(cfg, {"ft"}))));

	constexpr int kTransactions = 1000;
	size_t reserved = 0;
	for (int i = 0; i < kTransactions; ++i) {
		SCOPED_TRACE(i);
		const auto word = fmt::format("document{}", i);
		auto tx = rt.NewTransaction(kNs);
		auto item = tx.NewItem();
		auto err = item.FromJSON(fmt::format(R"({{"id":{},"ft":"common {}"}})", i, word));
		ASSERT_TRUE(err.ok()) << err.what();
		err = tx.Upsert(std::move(item));
		ASSERT_TRUE(err.ok()) << err.what();
		std::ignore = rt.CommitTransaction(tx);

		const size_t pending = GetFTMemorySize("pending_vdocs_size", kNs, "ft");
		if (i == 0) {
			reserved = pending;
			ASSERT_GT(reserved, 0u);
		}
		ASSERT_LE(pending, reserved);
		// Transaction commit queues documents; the FT select guarantees that indexing has finished.
		ASSERT_EQ(rt.Select(Query(kNs).Where("ft", CondEq, word)).Count(), 1u);
		ASSERT_LE(GetFTMemorySize("pending_vdocs_size", kNs, "ft"), reserved);
	}
	EXPECT_EQ(rt.Select(Query(kNs).Where("ft", CondEq, "common")).Count(), size_t(kTransactions));
}

TEST_P(FTGenericApi, VdocMergeInfoMemoryStats) {
	constexpr std::string_view kNs = "vdoc_merge_info_memory_stats";
	const std::vector<std::string> fields{"ft1", "ft2", "ft3", "ft4"};
	auto cfg = GetDefaultConfig(fields.size());
	cfg.stopWords.clear();
	cfg.maxTypos = 2;
	Init(cfg, 0);
	rt.OpenNamespace(kNs);
	rt.DefineNamespaceDataset(kNs, {IndexDeclaration{"id", "hash", "int", IndexOpts().PK(), 0}});
	rt.AddIndex(kNs,
				reindexer::IndexDef("ft", fields, IndexCompositeFastFT, IndexOpts().SetConfig(IndexFastFT, GetFTConfigJSON(cfg, fields))));
	const auto memorySize = [this, &kNs]() -> size_t {
		auto qr = rt.Select(Query("#memstats").Where("name", CondEq, kNs));
		EXPECT_EQ(qr.Count(), 1u);
		if (qr.Count() != 1) {
			return 0;
		}
		const auto ns = YAML::Load(std::string{qr.begin().GetItem().GetJSON()});
		for (const auto& index : ns["indexes"]) {
			if (index["name"].as<std::string>() == "ft") {
				return index["indexing_struct_details"]["vdoc_merge_info_size"].as<size_t>();
			}
		}
		ADD_FAILURE() << "Fulltext index not found in #memstats";
		return 0;
	};
	const auto upsert = [this, &kNs](int id, std::string_view word) {
		rt.UpsertJSON(kNs, fmt::format(R"({{"id":{},"ft1":"common","ft2":"{}","ft3":"beta","ft4":"gamma"}})", id, word));
	};
	const auto erase = [this, &kNs](int id) {
		reindexer::QueryResults qr;
		rt.Delete(Query(kNs).Where("id", CondEq, id), qr);
	};

	// Four fields force wordCounts_ out of its inline storage. Identical rows share one vdoc.
	upsert(1, "alpha");
	upsert(2, "alpha");
	const size_t pendingSize = memorySize();
	ASSERT_EQ(rt.Select(Query(kNs).Where("ft", CondEq, "common")).Count(), 2u);
	const size_t builtSize = memorySize();
	ASSERT_GT(builtSize, pendingSize);
	const size_t perDocHeap = builtSize - pendingSize;
	erase(1);
	EXPECT_EQ(memorySize(), builtSize);
	erase(2);
	EXPECT_EQ(memorySize(), pendingSize);

	upsert(3, "delta");
	const size_t reusedSize = memorySize();
	ASSERT_EQ(rt.Select(Query(kNs).Where("ft", CondEq, "common")).Count(), 1u);
	EXPECT_EQ(memorySize(), reusedSize + perDocHeap);
	cfg.maxTypos = 0;
	rt.UpdateIndex(
		kNs, reindexer::IndexDef("ft", fields, IndexCompositeFastFT, IndexOpts().SetConfig(IndexFastFT, GetFTConfigJSON(cfg, fields))));
	EXPECT_EQ(memorySize(), reusedSize + perDocHeap);
	ASSERT_EQ(rt.Select(Query(kNs).Where("ft", CondEq, "common")).Count(), 1u);
	EXPECT_EQ(memorySize(), reusedSize + perDocHeap);
	erase(3);
	EXPECT_EQ(memorySize(), reusedSize);

	// Grow the metadata array, then account only for the newly built per-field buffers.
	constexpr int kDocs = 32;
	for (int i = 0; i < kDocs; ++i) {
		upsert(i, fmt::format("word{}", i));
	}
	const size_t grownSize = memorySize();
	ASSERT_EQ(rt.Select(Query(kNs).Where("ft", CondEq, "common")).Count(), size_t(kDocs));
	EXPECT_EQ(memorySize(), grownSize + kDocs * perDocHeap);
	for (int i = 0; i < kDocs; ++i) {
		erase(i);
	}
	EXPECT_EQ(memorySize(), grownSize);
}

TEST_P(FTGenericApi, VdocSlotReuse) {
	Init(GetDefaultConfig());

	auto ftStat = [this](std::string_view indexName, const char* field) -> size_t {
		auto qr = rt.Select(reindexer::Query("#memstats").Where("name", CondEq, "nm1"));
		EXPECT_EQ(qr.Count(), 1);
		if (qr.Count() != 1) {
			return 0;
		}
		const auto memstats = YAML::Load(std::string{qr.begin().GetItem(false).GetJSON()});
		for (const auto& index : memstats["indexes"]) {
			if (index["name"].as<std::string>() == indexName) {
				return index["text_index_stats"][field].as<size_t>(0);
			}
		}
		ADD_FAILURE() << indexName << " index not found in #memstats";
		return 0;
	};

	constexpr int kDocs = 20;
	constexpr int kReplace = 7;
	std::vector<int> ids;
	std::vector<std::string> words;
	ids.reserve(kDocs);
	words.reserve(kDocs);
	for (int i = 0; i < kDocs; ++i) {
		words.push_back(fmt::format("vdocreuseword{}", i));
		ids.push_back(Add(words.back()).second);
	}

	ASSERT_EQ(SimpleSelect(words.front(), false).Count(), 1);
	EXPECT_EQ(ftStat("ft1", "total_vdocs"), kDocs);
	EXPECT_EQ(ftStat("ft1", "removed_vdocs"), 0);
	EXPECT_EQ(ftStat("ft1", "dead_vdocs"), 0);

	// In-place upsert of unique texts retires old vdoc slots and must take them back from the free list.
	std::vector<std::string> reusedWords;
	reusedWords.reserve(kReplace);
	for (int i = 0; i < kReplace; ++i) {
		reusedWords.push_back(fmt::format("vdocreusenew{}", i));
		auto item = rt.NewItem("nm1");
		item["id"] = ids[i];
		item["ft1"] = reusedWords.back();
		rt.Upsert("nm1", item);
	}

	EXPECT_EQ(ftStat("ft1", "total_vdocs"), kDocs);
	EXPECT_EQ(ftStat("ft1", "removed_vdocs"), 0) << "expected replaced vdoc slots to be reused immediately";
	EXPECT_EQ(ftStat("ft1", "dead_vdocs"), 0);
	EXPECT_EQ(SimpleSelect(words.front(), false).Count(), 0);
	EXPECT_EQ(SimpleSelect(reusedWords.front(), false).Count(), 1);
	EXPECT_EQ(SimpleSelect(words[kReplace], false).Count(), 1);

	// Delete retires slots onto the free list; removed_vdocs must become non-zero before reuse.
	constexpr int kDelete = 5;
	for (int i = 0; i < kDelete; ++i) {
		Delete(ids[kReplace + i]);
	}
	EXPECT_EQ(ftStat("ft1", "total_vdocs"), kDocs - kDelete);
	EXPECT_EQ(ftStat("ft1", "removed_vdocs"), kDelete);
	EXPECT_EQ(ftStat("ft1", "dead_vdocs"), 0);
	EXPECT_EQ(SimpleSelect(words[kReplace], false).Count(), 0);

	// Insert must consume the free list instead of growing allocated vdocs.
	std::vector<std::string> insertedWords;
	insertedWords.reserve(kDelete);
	for (int i = 0; i < kDelete; ++i) {
		insertedWords.push_back(fmt::format("vdocreuseins{}", i));
		Add(insertedWords.back());
	}
	EXPECT_EQ(ftStat("ft1", "total_vdocs"), kDocs);
	EXPECT_EQ(ftStat("ft1", "removed_vdocs"), 0) << "expected deleted vdoc slots to be reused on insert";
	EXPECT_EQ(ftStat("ft1", "dead_vdocs"), 0);
	EXPECT_EQ(SimpleSelect(insertedWords.front(), false).Count(), 1);
}

TEST_P(FTGenericApi, SummationOfRanksInSeveralFields) {
	auto ftCfg = GetDefaultConfig(3);
	ftCfg.summationRanksByFieldsRatio = 0.0f;
	Init(ftCfg, NS3);

	Add("nm3"sv, "word"sv, "word"sv, "word"sv);
	Add("nm3"sv, "word"sv, "test"sv, "test"sv);
	Add("nm3"sv, "test"sv, "word"sv, "test"sv);
	Add("nm3"sv, "test"sv, "test"sv, "word"sv);
	auto rank = reindexer::RankT{}.Value();
	// Do not sum ranks by fields, as it is not asked in request and sum ratio in config is zero
	const auto queries = CreateAllPermutatedQueries("@", {"ft1", "ft2", "ft3"}, " word", ",");
	for (size_t i = 0; i < queries.size(); ++i) {
		const auto& q = queries[i];
		const auto qr = SimpleSelect3(q);
		CheckResults(q, qr,
					 {{"!word!", "!word!", "!word!"}, {"!word!", "test", "test"}, {"test", "!word!", "test"}, {"test", "test", "!word!"}},
					 false);
		assert(qr.IsLocal());
		auto& lqr = qr.ToLocalQr();
		auto it = lqr.begin();
		if (i == 0) {
			rank = it.GetItemRefRanked().Rank().Value();
		}
		for (const auto end = lqr.end(); it != end; ++it) {
			EXPECT_EQ(rank, it.GetItemRefRanked().Rank().Value()) << q;
		}
	}

	// Do not sum ranks by fields, inspite of it is asked in request, as sum ratio in config is zero
	for (const auto& q : CreateAllPermutatedQueries("@", {"+ft1", "+ft2", "+ft3"}, " word", ",")) {
		const auto qr = SimpleSelect3(q);
		CheckResults(q, qr,
					 {{"!word!", "!word!", "!word!"}, {"!word!", "test", "test"}, {"test", "!word!", "test"}, {"test", "test", "!word!"}},
					 false);
		assert(qr.IsLocal());
		for (const auto& it : qr.ToLocalQr()) {
			EXPECT_EQ(rank, it.GetItemRefRanked().Rank().Value()) << q;
		}
	}

	// Do not sum ranks by fields, inspite of it is asked in request, as sum ratio in config is zero
	for (const auto& q : CreateAllPermutatedQueries("@", {"+*"}, " word", ",")) {
		const auto qr = SimpleSelect3(q);
		CheckResults(q, qr,
					 {{"!word!", "!word!", "!word!"}, {"!word!", "test", "test"}, {"test", "!word!", "test"}, {"test", "test", "!word!"}},
					 false);
		assert(qr.IsLocal());
		for (const auto& it : qr.ToLocalQr()) {
			EXPECT_EQ(rank, it.GetItemRefRanked().Rank().Value()) << q;
		}
	}

	ftCfg.summationRanksByFieldsRatio = 1.0f;
	auto err = SetFTConfig(ftCfg, "nm3", "ft", {"ft1", "ft2", "ft3"});
	ASSERT_TRUE(err.ok()) << err.what();
	Add("nm3"sv, "test"sv, "test"sv, "test"sv);
	// Do not sum ranks by fields, inspite of sum ratio in config is not zero, as it is not asked in request
	for (const auto& q : CreateAllPermutatedQueries("@", {"ft1", "ft2", "ft3"}, " word", ",")) {
		const auto qr = SimpleSelect3(q);
		CheckResults(q, qr,
					 {{"!word!", "!word!", "!word!"}, {"!word!", "test", "test"}, {"test", "!word!", "test"}, {"test", "test", "!word!"}},
					 false);
		assert(qr.IsLocal());
		for (const auto& it : qr.ToLocalQr()) {
			EXPECT_EQ(rank, it.GetItemRefRanked().Rank().Value()) << q;
		}
	}

	// Do sum ranks by fields, as it is asked in request and sum ratio in config is not zero
	for (const auto& q : CreateAllPermutatedQueries("@", {"+ft1", "+ft2", "+ft3"}, " word", ",")) {
		const auto qr = SimpleSelect3(q);
		CheckResults(q, qr,
					 {{"!word!", "!word!", "!word!"}, {"!word!", "test", "test"}, {"test", "!word!", "test"}, {"test", "test", "!word!"}},
					 false);
		assert(qr.IsLocal());
		auto it = qr.ToLocalQr().begin();
		rank = it.GetItemRefRanked().Rank().Value() / 3;
		++it;
		for (const auto end = qr.ToLocalQr().end(); it != end; ++it) {
			EXPECT_LE(it.GetItemRefRanked().Rank().Value(), rank + 1) << q;
			EXPECT_GE(it.GetItemRefRanked().Rank().Value(), rank - 1) << q;
		}
	}

	// Do sum ranks by fields, as it is asked in request and sum ratio in config is not zero
	for (const auto& q : CreateAllPermutatedQueries("@", {"+*"}, " word", ",")) {
		const auto qr = SimpleSelect3(q);
		CheckResults(q, qr,
					 {{"!word!", "!word!", "!word!"}, {"!word!", "test", "test"}, {"test", "!word!", "test"}, {"test", "test", "!word!"}},
					 false);
		assert(qr.IsLocal());
		auto it = qr.ToLocalQr().begin();
		rank = it.GetItemRefRanked().Rank().Value() / 3;
		++it;
		for (const auto end = qr.ToLocalQr().end(); it != end; ++it) {
			EXPECT_LE(it.GetItemRefRanked().Rank().Value(), rank + 1) << q;
			EXPECT_GE(it.GetItemRefRanked().Rank().Value(), rank - 1) << q;
		}
	}

	// ft2 is skipped as is not marked with +
	for (const auto& q : CreateAllPermutatedQueries("@", {"+ft1", "ft2", "+ft3"}, " word", ",")) {
		const auto qr = SimpleSelect3(q);
		CheckResults(q, qr,
					 {{"!word!", "!word!", "!word!"}, {"!word!", "test", "test"}, {"test", "!word!", "test"}, {"test", "test", "!word!"}},
					 false);
		assert(qr.IsLocal());
		auto it = qr.ToLocalQr().begin();
		rank = it.GetItemRefRanked().Rank().Value() / 2;
		++it;
		for (const auto end = qr.ToLocalQr().end(); it != end; ++it) {
			EXPECT_LE(it.GetItemRefRanked().Rank().Value(), rank + 1) << q;
			EXPECT_GE(it.GetItemRefRanked().Rank().Value(), rank - 1) << q;
		}
	}

	// ft2 is not skipped as it has max rank
	for (const auto& q : CreateAllPermutatedQueries("@", {"+ft1", "ft2^2", "+ft3"}, " word", ",")) {
		const auto qr = SimpleSelect3(q);
		CheckResults(q, qr,
					 {{"!word!", "!word!", "!word!"}, {"!word!", "test", "test"}, {"test", "!word!", "test"}, {"test", "test", "!word!"}},
					 false);
		assert(qr.IsLocal());
		auto it = qr.ToLocalQr().begin();
		rank = it.GetItemRefRanked().Rank().Value() / 4;
		++it;
		EXPECT_LE(it.GetItemRefRanked().Rank().Value(), (rank + 1) * 2) << q;
		EXPECT_GE(it.GetItemRefRanked().Rank().Value(), (rank - 1) * 2) << q;
		++it;
		for (const auto end = qr.ToLocalQr().end(); it != end; ++it) {
			EXPECT_LE(it.GetItemRefRanked().Rank().Value(), rank + 1) << q;
			EXPECT_GE(it.GetItemRefRanked().Rank().Value(), rank - 1) << q;
		}
	}

	// Ranks summated with ratio 0.5
	ftCfg.summationRanksByFieldsRatio = 0.5f;
	err = SetFTConfig(ftCfg, "nm3", "ft", {"ft1", "ft2", "ft3"});
	ASSERT_TRUE(err.ok()) << err.what();
	Add("nm3"sv, "test"sv, "test"sv, "test"sv);
	for (const auto& q : CreateAllPermutatedQueries("@", {"+ft1", "+ft2", "+ft3"}, " word", ",")) {
		const auto qr = SimpleSelect3(q);
		CheckResults(q, qr,
					 {{"!word!", "!word!", "!word!"}, {"!word!", "test", "test"}, {"test", "!word!", "test"}, {"test", "test", "!word!"}},
					 false);
		assert(qr.IsLocal());
		auto it = qr.ToLocalQr().begin();
		rank = it.GetItemRefRanked().Rank().Value() / (1.0 + 0.5 + 0.5 * 0.5);
		++it;
		for (const auto end = qr.ToLocalQr().end(); it != end; ++it) {
			EXPECT_LE(it.GetItemRefRanked().Rank().Value(), rank + 1) << q;
			EXPECT_GE(it.GetItemRefRanked().Rank().Value(), rank - 1) << q;
		}
	}

	// Ranks summated with ratio 0.5
	for (const auto& q : CreateAllPermutatedQueries("@", {"+ft1^1.5", "+ft2^1.3", "+ft3"}, " word", ",")) {
		const auto qr = SimpleSelect3(q);
		CheckResults(q, qr,
					 {{"!word!", "!word!", "!word!"}, {"!word!", "test", "test"}, {"test", "!word!", "test"}, {"test", "test", "!word!"}},
					 true);
		assert(qr.IsLocal());
		auto it = qr.ToLocalQr().begin();
		rank = it.GetItemRefRanked().Rank().Value() / (1.5 + 0.5 * 1.3 + 0.5 * 0.5);
		++it;
		EXPECT_LE(it.GetItemRefRanked().Rank().Value(), (rank + 5) * 1.5) << q;
		EXPECT_GE(it.GetItemRefRanked().Rank().Value(), (rank - 5) * 1.5) << q;
		++it;
		EXPECT_LE(it.GetItemRefRanked().Rank().Value(), (rank + 5) * 1.3) << q;
		EXPECT_GE(it.GetItemRefRanked().Rank().Value(), (rank - 5) * 1.3) << q;
		++it;
		EXPECT_LE(it.GetItemRefRanked().Rank().Value(), rank + 5) << q;
		EXPECT_GE(it.GetItemRefRanked().Rank().Value(), rank - 5) << q;
	}
}

TEST_P(FTGenericApi, SelectTranslitWithComma) {
	auto ftCfg = GetDefaultConfig();
	ftCfg.logLevel = 5;
	Init(ftCfg);

	Add("nm1"sv, "хлебопечка"sv, ""sv);
	Add("nm1"sv, "электрон"sv, ""sv);
	Add("nm1"sv, "матэ"sv, ""sv);

	auto qr = SimpleSelect("@ft1 [kt,jgtxrf");
	EXPECT_EQ(qr.Count(), 1);
	auto item = qr.begin().GetItem(false);
	EXPECT_EQ(item["ft1"].As<std::string>(), "!хлебопечка!");

	qr = SimpleSelect("@ft1 \\'ktrnhjy");
	EXPECT_EQ(qr.Count(), 1);
	item = qr.begin().GetItem(false);
	EXPECT_EQ(item["ft1"].As<std::string>(), "!электрон!");

	qr = SimpleSelect("@ft1 vfn\\'");
	EXPECT_EQ(qr.Count(), 1);
	item = qr.begin().GetItem(false);
	EXPECT_EQ(item["ft1"].As<std::string>(), "!матэ!");
}

TEST_P(FTGenericApi, RankWithPosition) {
	auto ftCfg = GetDefaultConfig();
	ftCfg.fieldsCfg[0].positionWeight = 1.0;
	Init(ftCfg);

	Add("nm1"sv, "one two three word"sv, ""sv);
	Add("nm1"sv, "one two three four five six word"sv, ""sv);
	Add("nm1"sv, "one two three four word"sv, ""sv);
	Add("nm1"sv, "one word"sv, ""sv);
	Add("nm1"sv, "one two three four five word"sv, ""sv);
	Add("nm1"sv, "word"sv, ""sv);
	Add("nm1"sv, "one two word"sv, ""sv);

	CheckAllPermutations("", {"word"}, "",
						 {{"!word!", ""},
						  {"one !word!", ""},
						  {"one two !word!", ""},
						  {"one two three !word!", ""},
						  {"one two three four !word!", ""},
						  {"one two three four five !word!", ""},
						  {"one two three four five six !word!", ""}},
						 true);
}

TEST_P(FTGenericApi, DifferentFieldRankPosition) {
	auto ftCfg = GetDefaultConfig();
	ftCfg.fieldsCfg[0].positionWeight = 1.0;
	ftCfg.fieldsCfg[0].positionBoost = 10.0;
	Init(ftCfg);

	Add("nm1"sv, "one two three word"sv, "one word"sv);
	Add("nm1"sv, "one two three four five six word"sv, "one two word"sv);
	Add("nm1"sv, "one two three four word"sv, "one two three four five word"sv);
	Add("nm1"sv, "one word"sv, "one two three four five six word"sv);
	Add("nm1"sv, "one two three four five word"sv, "one two three word"sv);
	Add("nm1"sv, "word"sv, "one two three four word"sv);
	Add("nm1"sv, "one two word"sv, "word"sv);

	CheckAllPermutations("", {"word"}, "",
						 {{"!word!", "one two three four !word!"},
						  {"one !word!", "one two three four five six !word!"},
						  {"one two !word!", "!word!"},
						  {"one two three !word!", "one !word!"},
						  {"one two three four !word!", "one two three four five !word!"},
						  {"one two three four five !word!", "one two three !word!"},
						  {"one two three four five six !word!", "one two !word!"}},
						 true);

	ftCfg.fieldsCfg[0].positionWeight = 0.1;
	ftCfg.fieldsCfg[0].positionBoost = 1.0;
	ftCfg.fieldsCfg[1].positionWeight = 1.0;
	ftCfg.fieldsCfg[1].positionBoost = 10.0;
	SetFTConfig(ftCfg);

	CheckAllPermutations("", {"word"}, "",
						 {{"one two !word!", "!word!"},
						  {"one two three !word!", "one !word!"},
						  {"one two three four five six !word!", "one two !word!"},
						  {"one two three four five !word!", "one two three !word!"},
						  {"!word!", "one two three four !word!"},
						  {"one two three four !word!", "one two three four five !word!"},
						  {"one !word!", "one two three four five six !word!"}},
						 true);
}

TEST_P(FTGenericApi, PartialMatchRank) {
	auto ftCfg = GetDefaultConfig();
	ftCfg.partialMatchDecrease = 0;
	Init(ftCfg);

	Add("nm1"sv, "ТНТ4"sv, ""sv);
	Add("nm1"sv, ""sv, "ТНТ"sv);

	CheckAllPermutations("@", {"ft1^1.1", "ft2^1"}, " ТНТ*", {{"!ТНТ4!", ""}, {"", "!ТНТ!"}}, true, ", ");

	ftCfg.partialMatchDecrease = 100;
	SetFTConfig(ftCfg);

	CheckAllPermutations("@", {"ft1^1.1", "ft2^1"}, " ТНТ*", {{"", "!ТНТ!"}, {"!ТНТ4!", ""}}, true, ", ");
}

TEST_P(FTGenericApi, PrefixLongUtf8Word) {
	auto ftCfg = GetDefaultConfig();
	ftCfg.stopWords.clear();
	Init(ftCfg);

	// Build the longest UTF-8 word that is still indexed (multi-byte Cyrillic chars).
	std::string longWord = "на";
	while (longWord.size() + std::string_view("а").size() <= reindexer::kMaxFtWordLen) {
		longWord += "а";
	}
	ASSERT_EQ(longWord.size(), reindexer::kMaxFtWordLen);

	Add(longWord);
	CheckResults("на*", std::vector<std::tuple<std::string, std::string>>{{longWord, ""}}, false, false);
}

TEST_P(FTGenericApi, TooLongWordIsNotIndexed) {
	Init(GetDefaultConfig());

	const std::string tooLongWord(reindexer::kMaxFtWordLen + 1, 'a');
	Add("survivor"sv);
	Add(tooLongWord);

	auto tooLongQr = SimpleSelect(tooLongWord, false);
	EXPECT_EQ(tooLongQr.Count(), 0);
	CheckResults("survivor", std::vector<std::tuple<std::string, std::string>>{{"survivor", ""}}, false, false);
}

TEST_P(FTGenericApi, TooLongNumericWordDoesNotCreateVirtualWords) {
	auto ftCfg = GetDefaultConfig();
	ftCfg.enableNumbersSearch = true;
	Init(ftCfg);

	const std::string tooLongNumber(reindexer::kMaxFtWordLen + 1, '0');
	Add("survivor"sv);
	Add(tooLongNumber);

	auto virtualQr = SimpleSelect("ноль"sv, false);
	EXPECT_EQ(virtualQr.Count(), 0);
	CheckResults("survivor", std::vector<std::tuple<std::string, std::string>>{{"survivor", ""}}, false, false);
}

TEST_P(FTGenericApi, SelectFullMatch) {
	auto ftCfg = GetDefaultConfig();
	ftCfg.fullMatchBoost = 0.9;
	Init(ftCfg);

	Add("nm1"sv, "test"sv, "love"sv);
	Add("nm1"sv, "test"sv, "love second"sv);

	CheckAllPermutations("", {"love"}, "", {{"test", "!love! second"}, {"test", "!love!"}}, true);

	ftCfg.fullMatchBoost = 1.1;
	SetFTConfig(ftCfg);
	CheckAllPermutations("", {"love"}, "", {{"test", "!love!"}, {"test", "!love! second"}}, true);
}

TEST_P(FTGenericApi, SetFtFieldsCfgErrors) {
	auto cfg = GetDefaultConfig(2);
	Init(cfg);
	cfg.fieldsCfg[0].positionWeight = 0.1;
	cfg.fieldsCfg[1].positionWeight = 0.2;
	// Attempt to set field config for 'ft' field. 'ft' doesn't exist in 'ft3'
	auto err = SetFTConfig(cfg, "nm1", "ft3", {"ft", "ft2"});
	EXPECT_FALSE(err.ok());
	EXPECT_STREQ(err.what(), "Field 'ft' is not included to full text index");

	rt.OpenNamespace("nm3");
	rt.DefineNamespaceDataset(
		"nm3", {IndexDeclaration{"id", "hash", "int", IndexOpts().PK(), 0}, IndexDeclaration{"ft", "text", "string", IndexOpts(), 0}});
	// Attempt to set field config for 'ft' field, which is the only field in the fulltext composite
	err = SetFTConfig(cfg, "nm3", "ft", {"ft"});
	EXPECT_FALSE(err.ok());
	EXPECT_STREQ(err.what(), "Configuration for single field fulltext index can't contain field specifications");

	// maxTypos < 0
	cfg.maxTypos = -1;
	err = SetFTConfig(cfg, "nm1", "ft3", {"ft1", "ft2"});
	EXPECT_FALSE(err.ok());
	EXPECT_STREQ(err.what(), "FTConfig: Value of 'max_typos' - -1 is out of bounds: [0,4]");

	// maxTypos > 4
	cfg.maxTypos = 5;
	err = SetFTConfig(cfg, "nm1", "ft3", {"ft1", "ft2"});
	EXPECT_FALSE(err.ok());
	EXPECT_STREQ(err.what(), "FTConfig: Value of 'max_typos' - 5 is out of bounds: [0,4]");
}

TEST_P(FTGenericApi, IndexUpdateWithFieldsConfigs) {
	Init(GetDefaultConfig(), NS1);
	const std::string_view kNs = "nm1";
	const std::string kIdx = "test_ft_idx";
	auto cfg = GetDefaultConfig(2);
	cfg.fieldsCfg[1].bm25Boost -= 0.1;
	cfg.fieldsCfg[1].bm25Weight += 0.1;
	const auto opts = IndexOpts().SetConfig(IndexCompositeFastFT, GetFTConfigJSON(cfg, {"ft1", "ft2"}));
	rt.AddIndex(kNs, reindexer::IndexDef(kIdx, {"ft1", "ft2"}, IndexCompositeFastFT, opts));

	auto validateJsonPaths = [this, &kIdx, &kNs](const reindexer::JsonPaths& expected) {
		SCOPED_TRACE(fmt::format("Expected jsonpaths: [{}]", fmt::join(expected, ", ")));
		auto nss = rt.EnumNamespaces(reindexer::EnumNamespacesOpts().HideSystem());
		ASSERT_EQ(nss.size(), 1);
		EXPECT_EQ(nss[0].name, kNs);
		ASSERT_EQ(nss[0].indexes.size(), 6);
		EXPECT_EQ(nss[0].indexes[5].Name(), kIdx);
		EXPECT_EQ(nss[0].indexes[5].JsonPaths(), expected);
	};

	// Try to add new indexed field into the index
	rt.AddIndex(kNs, reindexer::IndexDef("str", {"str"}, "hash", "string", IndexOpts()));
	reindexer::JsonPaths paths{"ft1", "ft2", "str"};
	rt.UpdateIndex(kNs, reindexer::IndexDef(kIdx, paths, IndexCompositeFastFT, opts));
	validateJsonPaths(paths);

	// Try to add new non-indexed field into the index
	paths.emplace_back("non-idx-str");
	rt.UpdateIndex(kNs, reindexer::IndexDef(kIdx, paths, IndexCompositeFastFT, opts));
	validateJsonPaths(paths);
}

TEST_P(FTGenericApi, MergeLimitConstraints) {
	auto cfg = GetDefaultConfig();
	Init(cfg);
	cfg.mergeLimit = reindexer::kMinMergeLimitValue - 1;
	reindexer::Error err = SetFTConfig(cfg, "nm1", "ft3", {"ft1", "ft2"});
	ASSERT_EQ(err.code(), errParseJson);
	cfg.mergeLimit = reindexer::kMaxMergeLimitValue + 1;
	err = SetFTConfig(cfg, "nm1", "ft3", {"ft1", "ft2"});
	ASSERT_EQ(err.code(), errParseJson);
	cfg.mergeLimit = reindexer::kMinMergeLimitValue;
	err = SetFTConfig(cfg, "nm1", "ft3", {"ft1", "ft2"});
	ASSERT_TRUE(err.ok()) << err.what();
	cfg.mergeLimit = reindexer::kMaxMergeLimitValue;
	err = SetFTConfig(cfg, "nm1", "ft3", {"ft1", "ft2"});
	ASSERT_TRUE(err.ok()) << err.what();
}

TEST_P(FTGenericApi, MaxAreasInDocConstraints) {
	constexpr std::string_view kNs = "max_areas_in_doc";
	const auto storage = reindexer::fs::JoinPath(reindexer::fs::GetTempDir(), "FTGenericApi",
												 ::testing::UnitTest::GetInstance()->current_test_info()->name());
	std::ignore = reindexer::fs::RmDirAll(storage);
	Init(GetDefaultConfig(), 0, storage);
	rt.OpenNamespace(kNs);
	rt.DefineNamespaceDataset(kNs, {IndexDeclaration{"id", "hash", "int", IndexOpts().PK(), 0}});
	const auto index = [this](int maxAreas) {
		auto cfg = GetDefaultConfig(1);
		cfg.maxAreasInDoc = maxAreas;
		return reindexer::IndexDef("text", {"text"}, IndexFastFT, IndexOpts().SetConfig(IndexFastFT, GetFTConfigJSON(cfg, {"text"})));
	};

	rt.AddIndex(kNs, index(-2));

	rt.UpsertJSON(kNs, R"({"id":1,"text":"alpha beta gap alpha beta gap alpha beta gap alpha beta gap alpha beta gap alpha beta"})");
	const auto query = Query(kNs).Where("text", CondEq, "'alpha beta'").WithRank();
	const auto checkAreas = [&](int expected) {
		const auto plain = rt.Select(query);
		ASSERT_EQ(plain.Count(), 1u);
		const auto qr = rt.Select(Query(query).AddFunction("text = highlight(!,!)"));
		ASSERT_EQ(qr.Count(), 1u);
		EXPECT_EQ(qr.begin().GetItemRefRanked().Rank(), plain.begin().GetItemRefRanked().Rank());
		EXPECT_EQ(std::ranges::count(qr.begin().GetItem()["text"].As<std::string>(), '!'), 2 * expected);
	};
	checkAreas(6);
	rt.UpdateIndex(kNs, index(1));
	checkAreas(1);

	for (int limit : {-1, -2, std::numeric_limits<int>::min(), 0}) {
		SCOPED_TRACE(limit);
		rt.UpdateIndex(kNs, index(limit));
		rt.CloseNamespace(kNs);
		rt.OpenNamespace(kNs, StorageOpts().Enabled());
		const auto defs = rt.EnumNamespaces(reindexer::EnumNamespacesOpts().WithFilter(kNs));
		ASSERT_EQ(defs.size(), 1u);
		ASSERT_EQ(defs.front().indexes.size(), 2u);
		const auto& text = defs.front().indexes.back();
		ASSERT_EQ(text.Name(), "text");
		gason::JsonParser parser;
		EXPECT_EQ(parser.Parse(std::string_view(text.Opts().Config()))["max_areas_in_doc"].As<int>(), limit);
		checkAreas(limit == 0 ? 0 : 6);
	}
}

TEST_P(FTGenericApi, IncorrectFieldBoost) {
	Init(GetDefaultConfig());

	{
		reindexer::QueryResults qr;
		const auto q = reindexer::Query("nm1").Where("ft3", CondEq, "@ft1^2,ft2^2,ft3^2 тест");
		auto err = rt.reindexer->Select(q, qr);
		EXPECT_EQ(err.code(), errLogic) << err.what();
		EXPECT_EQ(err.whatStr(), "Field 'ft3' is not included into fulltext index");
	}
	{
		reindexer::QueryResults qr;
		const auto q = reindexer::Query("nm1").Where("ft3", CondEq, "@ft1^2,ololo^2,ft3^2 тест");
		auto err = rt.reindexer->Select(q, qr);
		EXPECT_EQ(err.code(), errLogic) << err.what();
		EXPECT_EQ(err.whatStr(), "Field 'ololo' is not included into fulltext index");
	}
	{
		reindexer::QueryResults qr;
		const auto q = reindexer::Query("nm1").Where("ft3", CondEq, "@bad_field^0.1,ft1^2 тест");
		auto err = rt.reindexer->Select(q, qr);
		EXPECT_EQ(err.code(), errLogic) << err.what();
		EXPECT_EQ(err.whatStr(), "Field 'bad_field' is not included into fulltext index");
	}
}

TEST_P(FTGenericApi, StrictMode) {
	constexpr std::string_view kNs = "nm1";

	Init(GetDefaultConfig());
	rt.DefineNamespaceDataset(kNs, {IndexDeclaration{"ft1+ft2+non_idx=ft4", "text", "composite", IndexOpts(), 0}});

	const auto newQuery = [&](StrictMode strictMode, std::string_view dsl) {
		return reindexer::Query(kNs).Strict(strictMode).Where("ft4", CondEq, dsl);
	};

	/// Permissive strict modes
	for (auto strictMode : {StrictModeNotSet, StrictModeNone, StrictModeNames}) {
		SCOPED_TRACE(reindexer::strictModeToString(strictMode));
		// Non-indexed field
		std::ignore = rt.Select(newQuery(strictMode, "@ft1^2,non_idx^2 тест"));
		// Indexed explicit fields only
		std::ignore = rt.Select(newQuery(strictMode, "@ft1^2,ft2^2 тест"));
		// No explicit fields
		std::ignore = rt.Select(newQuery(strictMode, "тест"));
	}

	/// Strict mode 'indexes'
	// Non-indexed field
	reindexer::QueryResults qr;
	auto err = rt.reindexer->Select(newQuery(StrictModeIndexes, "@ft1^2,non_idx^2 тест"), qr);
	EXPECT_EQ(err.code(), errStrictMode) << err.what();
	// Indexed explicit fields only
	std::ignore = rt.Select(newQuery(StrictModeIndexes, "@ft1^2,ft2^2 тест"));
	// No explicit fields
	std::ignore = rt.Select(newQuery(StrictModeIndexes, "тест"));
}

TEST_P(FTGenericApi, ConfigBm25Coefficients) {
	reindexer::FTConfig cfgDef = GetDefaultConfig();
	cfgDef.maxAreasInDoc = 100;
	reindexer::FTConfig cfg = cfgDef;
	cfg.bm25Config.bm25b = 0.0;
	cfg.bm25Config.bm25Type = reindexer::FTConfig::Bm25Config::Bm25Type::rx;

	Init(cfg);
	Add("nm1"sv, "слово пусто слова пусто словами"sv, ""sv);
	Add("nm1"sv, "слово пусто слово"sv, ""sv);
	Add("nm1"sv, "otherword targetword"sv, ""sv);
	Add("nm1"sv, "otherword targetword otherword targetword"sv, ""sv);
	Add("nm1"sv, "otherword targetword otherword targetword targetword"sv, ""sv);
	Add("nm1"sv,
		"otherword targetword otherword otherword otherword targetword otherword targetword otherword targetword otherword otherword otherword otherword otherword otherword otherword otherword targetword"sv,
		""sv);

	CheckResults("targetword",
				 {{"otherword !targetword! otherword otherword otherword !targetword! otherword !targetword! otherword !targetword! "
				   "otherword otherword otherword otherword otherword otherword otherword otherword !targetword!",
				   ""},
				  {"otherword !targetword! otherword !targetword targetword!", ""},
				  {"otherword !targetword! otherword !targetword!", ""},
				  {"otherword !targetword!", ""}},
				 true);

	cfg = cfgDef;
	cfg.bm25Config.bm25b = 0.75;
	reindexer::Error err = SetFTConfig(cfg, "nm1", "ft3", {"ft1", "ft2"});
	ASSERT_TRUE(err.ok()) << err.what();

	CheckResults("targetword",
				 {{"otherword !targetword! otherword !targetword!", ""},
				  {"otherword !targetword! otherword !targetword targetword!", ""},
				  {"otherword !targetword!", ""},
				  {"otherword !targetword! otherword otherword otherword !targetword! otherword !targetword! otherword !targetword! "
				   "otherword otherword otherword otherword otherword otherword otherword otherword !targetword!",
				   ""}},
				 true);
	cfg = cfgDef;
	cfg.bm25Config.bm25Type = reindexer::FTConfig::Bm25Config::Bm25Type::wordCount;
	cfg.fieldsCfg[0].positionWeight = 0.0;
	cfg.fullMatchBoost = 1.0;

	err = SetFTConfig(cfg, "nm1", "ft3", {"ft1", "ft2"});
	ASSERT_TRUE(err.ok()) << err.what();

	CheckResults("targetword",
				 {
					 {"otherword !targetword! otherword otherword otherword !targetword! otherword !targetword! otherword !targetword! "
					  "otherword otherword otherword otherword otherword otherword otherword otherword !targetword!",
					  ""},
					 {"otherword !targetword! otherword !targetword targetword!", ""},
					 {"otherword !targetword! otherword !targetword!", ""},
					 {"otherword !targetword!", ""},

				 },
				 true);

	CheckResults("словах", {{"!слово! пусто !слово!", ""}, {"!слово! пусто !слова! пусто !словами!", ""}}, true);
}

TEST_P(FTGenericApi, ConfigFtProc) {
	reindexer::FTConfig cfgDef = GetDefaultConfig();
	cfgDef.synonyms = {{{"тестов"}, {"задача"}}};
	reindexer::FTConfig cfg = cfgDef;

	cfg.rankingConfig.SetFullMatch(100);
	cfg.rankingConfig.SetStemmerPenalty(1);	 // for idf/tf boost
	cfg.rankingConfig.SetTranslit(30);
	cfg.rankingConfig.SetKblayout(50);
	cfg.rankingConfig.SetSynonyms(40);
	Init(cfg);
	Add("nm1"sv, "маленький тест"sv, "");
	Add("nm1"sv, "один тестов очень очень тестов тестов тестов"sv, "");
	Add("nm1"sv, "два тестов очень очень тестов тестов тестов"sv, "");
	Add("nm1"sv, "testov"sv, "");
	Add("nm1"sv, "ntcnjd"sv, "");
	Add("nm1"sv, "задача"sv, "");
	Add("nm1"sv, "Местов"sv, "");
	Add("nm1"sv, "МестоД"sv, "");

	CheckResults("тестов",
				 {{"маленький !тест!", ""},
				  {"один !тестов! очень очень !тестов тестов тестов!", ""},
				  {"два !тестов! очень очень !тестов тестов тестов!", ""},
				  {"!ntcnjd!", ""},
				  {"!задача!", ""},
				  {"!testov!", ""}},
				 true);

	cfg.rankingConfig.SetTranslit(50);
	cfg.rankingConfig.SetKblayout(40);
	cfg.rankingConfig.SetSynonyms(30);
	reindexer::Error err = SetFTConfig(cfg, "nm1", "ft3", {"ft1", "ft2"});
	ASSERT_TRUE(err.ok()) << err.what();
	CheckResults("тестов",
				 {{"маленький !тест!", ""},
				  {"один !тестов! очень очень !тестов тестов тестов!", ""},
				  {"два !тестов! очень очень !тестов тестов тестов!", ""},
				  {"!testov!", ""},
				  {"!ntcnjd!", ""},
				  {"!задача!", ""}},
				 true);

	cfg = cfgDef;
	err = SetFTConfig(cfg, "nm1", "ft3", {"ft1", "ft2"});
	ASSERT_TRUE(err.ok()) << err.what();
	CheckResults("тестов",
				 {{"!задача!", ""},
				  {"!ntcnjd!", ""},
				  {"!testov!", ""},
				  {"один !тестов! очень очень !тестов тестов тестов!", ""},
				  {"два !тестов! очень очень !тестов тестов тестов!", ""},
				  {"маленький !тест!", ""}},
				 true);

	cfg = cfgDef;
	cfg.rankingConfig.SetStemmerPenalty(500);
	err = SetFTConfig(cfg, "nm1", "ft3", {"ft1", "ft2"});
	ASSERT_TRUE(err.ok()) << err.what();
	CheckResults("тестов",
				 {{"!задача!", ""},
				  {"!ntcnjd!", ""},
				  {"!testov!", ""},
				  {"один !тестов! очень очень !тестов тестов тестов!", ""},
				  {"два !тестов! очень очень !тестов тестов тестов!", ""}},
				 true);

	cfg = cfgDef;
	cfg.rankingConfig.SetStemmerPenalty(-1);
	err = SetFTConfig(cfg, "nm1", "ft3", {"ft1", "ft2"});
	ASSERT_EQ(err.code(), errParseJson);
	EXPECT_STREQ(err.what(), "FTConfig: Value of 'stemmer_proc_penalty' - -1 is out of bounds: [0,500]");

	cfg = cfgDef;
	cfg.rankingConfig.SetSynonyms(100);
	err = SetFTConfig(cfg, "nm1", "ft3", {"ft1", "ft2"});
	ASSERT_TRUE(err.ok()) << err.what();
	CheckResults("тестов",
				 {{"!задача!", ""},
				  {"!ntcnjd!", ""},
				  {"!testov!", ""},
				  {"один !тестов! очень очень !тестов тестов тестов!", ""},
				  {"два !тестов! очень очень !тестов тестов тестов!", ""},
				  {"маленький !тест!", ""}},
				 true);

	cfg = cfgDef;
	cfg.rankingConfig.SetSynonyms(501);
	err = SetFTConfig(cfg, "nm1", "ft3", {"ft1", "ft2"});
	ASSERT_EQ(err.code(), errParseJson);
	EXPECT_STREQ(err.what(), "FTConfig: Value of 'synonyms_proc' - 501 is out of bounds: [0,500]");

	cfg = cfgDef;
	cfg.rankingConfig.SetTranslit(100);
	err = SetFTConfig(cfg, "nm1", "ft3", {"ft1", "ft2"});
	ASSERT_TRUE(err.ok()) << err.what();
	CheckResults("тестов",
				 {{"!testov!", ""},
				  {"!задача!", ""},
				  {"!ntcnjd!", ""},
				  {"один !тестов! очень очень !тестов тестов тестов!", ""},
				  {"два !тестов! очень очень !тестов тестов тестов!", ""},
				  {"маленький !тест!", ""}},
				 true);

	cfg = cfgDef;
	cfg.rankingConfig.SetTypo(100);
	cfg.rankingConfig.SetTranslit(99);
	cfg.maxTypos = 4;
	err = SetFTConfig(cfg, "nm1", "ft3", {"ft1", "ft2"});
	ASSERT_TRUE(err.ok()) << err.what();
	CheckResults("тестов~",
				 {{"!testov!", ""},
				  {"!задача!", ""},
				  {"!Местов!", ""},
				  {"!ntcnjd!", ""},
				  {"один !тестов! очень очень !тестов тестов тестов!", ""},
				  {"два !тестов! очень очень !тестов тестов тестов!", ""},
				  {"!МестоД!", ""},
				  {"маленький !тест!", ""}},
				 true);

	cfg = cfgDef;
	cfg.rankingConfig.SetTypo(100);
	cfg.rankingConfig.SetTypoPenalty(20);
	cfg.rankingConfig.SetTranslit(99);
	cfg.maxTypos = 4;
	err = SetFTConfig(cfg, "nm1", "ft3", {"ft1", "ft2"});
	ASSERT_TRUE(err.ok()) << err.what();
	CheckResults("тестов~",
				 {{"!testov!", ""},
				  {"!задача!", ""},
				  {"!ntcnjd!", ""},
				  {"!Местов!", ""},
				  {"один !тестов! очень очень !тестов тестов тестов!", ""},
				  {"два !тестов! очень очень !тестов тестов тестов!", ""},
				  {"маленький !тест!", ""},
				  {"!МестоД!", ""}},
				 true);

	cfg = cfgDef;
	cfg.rankingConfig.SetTypo(100);
	cfg.rankingConfig.SetTypoPenalty(100);
	cfg.rankingConfig.SetTranslit(100);
	cfg.maxTypos = 4;
	err = SetFTConfig(cfg, "nm1", "ft3", {"ft1", "ft2"});
	ASSERT_TRUE(err.ok()) << err.what();
	CheckResults("тестов~",
				 {{"!testov!", ""},
				  {"!задача!", ""},
				  {"!ntcnjd!", ""},
				  {"один !тестов! очень очень !тестов тестов тестов!", ""},
				  {"два !тестов! очень очень !тестов тестов тестов!", ""},
				  {"маленький !тест!", ""},
				  {"!Местов!", ""},
				  {"!МестоД!", ""}},
				 true);
}

TEST_P(FTGenericApi, BoostingTerms) {
	reindexer::FTConfig cfgDef = GetDefaultConfig();
	cfgDef.synonyms = {{{"тест"}, {"задача"}}};
	reindexer::FTConfig cfg = cfgDef;

	cfg.rankingConfig.SetFullMatch(100);
	cfg.rankingConfig.SetStemmerPenalty(1);	 // for idf/tf boost
	cfg.rankingConfig.SetTranslit(50);
	cfg.rankingConfig.SetKblayout(40);
	cfg.rankingConfig.SetSynonyms(80);
	cfg.termsBoost["Задачи"] = 5.0;
	cfg.termsBoost["задание"] = 3.0;
	Init(cfg);

	Add("nm1"sv, "некоторый тест тест"sv, "");
	Add("nm1"sv, "некоторое задание"sv, "");
	Add("nm1"sv, "задача"sv, "");
	Add("nm1"sv, "произвольный текст"sv, "");

	reindexer::Error err;
	CheckResults("тест задание", {{"!задача!", ""}, {"некоторое !задание!", ""}, {"некоторый !тест тест!", ""}}, true);
}

TEST_P(FTGenericApi, InvalidDSLErrors) {
	auto cfg = GetDefaultConfig();
	cfg.stopWords.clear();
	cfg.stopWords.emplace("teststopword");
	Init(cfg);
	constexpr std::string_view kExpectedErrorMessage = "Fulltext query can not contain only 'NOT' terms (i.e. terms with minus)";

	{
		auto q = Query("nm1").Where("ft3", CondEq, "-word");
		reindexer::QueryResults qr;
		auto err = rt.reindexer->Select(q, qr);
		EXPECT_EQ(err.code(), errParams) << err.what();
		EXPECT_EQ(err.whatStr(), kExpectedErrorMessage);

		qr.Clear();
		q = Query("nm1").Where("ft3", CondEq, "-word1 -word2 -word3");
		err = rt.reindexer->Select(q, qr);
		EXPECT_EQ(err.code(), errParams) << err.what();
		EXPECT_EQ(err.whatStr(), kExpectedErrorMessage);

		qr.Clear();
		q = Query("nm1").Where("ft3", CondEq, "-\"word1 word2\"");
		err = rt.reindexer->Select(q, qr);
		EXPECT_EQ(err.code(), errParams) << err.what();
		EXPECT_EQ(err.whatStr(), kExpectedErrorMessage);

		qr.Clear();
		q = Query("nm1").Where("ft3", CondEq, "-'word1 word2'");
		err = rt.reindexer->Select(q, qr);
		EXPECT_EQ(err.code(), errParams) << err.what();
		EXPECT_EQ(err.whatStr(), kExpectedErrorMessage);

		qr.Clear();
		q = Query("nm1").Where("ft3", CondEq, "-word0 -'word1 word2' -word7");
		err = rt.reindexer->Select(q, qr);
		EXPECT_EQ(err.code(), errParams) << err.what();
		EXPECT_EQ(err.whatStr(), kExpectedErrorMessage);

		// Empty DSL is allowed
		qr.Clear();
		q = Query("nm1").Where("ft3", CondEq, "");
		rt.Select(q, qr);
		EXPECT_EQ(qr.Count(), 0);

		// Stop-word + 'minus' have to return empty response, to avoid random errors for user
		qr.Clear();
		q = Query("nm1").Where("ft3", CondEq, "-word1 teststopword -word2");
		rt.Select(q, qr);
		EXPECT_EQ(qr.Count(), 0);
	}
}

TEST_P(FTGenericApi, RankedConditionForbiddenInJoinedSubquery) {
	using reindexer::Query;
	using reindexer::QueryResults;

	Init(GetDefaultConfig());
	const std::string kMainNs = "nm1";
	Add("word1 word2"sv);

	QueryResults qr;
	const auto err = rt.reindexer->Select(Query(kMainNs).InnerJoin(Query(kMainNs).Where("ft3", CondEq, "word2"), "id", CondEq, "id"), qr);
	EXPECT_FALSE(err.ok());
	EXPECT_EQ(err.whatStr(), "Ranked search (fulltext, KNN, hybrid) cannot be in joined subquery");
}

// Check ft preselect logic with joins. Joined results have to be return even after multiple queries (issue #1437)
TEST_P(FTGenericApi, JoinsWithFtPreselect) {
	using reindexer::Query;
	using reindexer::QueryResults;

	auto cfg = GetDefaultConfig();
	cfg.enablePreselectBeforeFt = true;
	Init(cfg);
	const int firstId = counter_;
	Add("word1 word2 word3"sv);
	Add("word3 word4"sv);
	Add("word2 word5 word7"sv);

	fast_hash_map<int, std::string> joinedNsItems;
	const std::string kJoinedNs = "ns_for_joins";
	const std::string kMainNs = "nm1";
	constexpr unsigned kQueryRepetitions = 6;
	CreateAndFillSimpleNs(kJoinedNs, 0, 10, &joinedNsItems);

	const Query q =
		Query(kMainNs).Where("ft3", CondEq, "word2").InnerJoin(Query(kJoinedNs).Where("id", CondLt, firstId + 1), "id", CondEq, "id");
	const auto expectedJoinedJSON = fmt::format(R"json("joined_{}":[{}])json", kJoinedNs, joinedNsItems[firstId]);
	for (unsigned i = 0; i < kQueryRepetitions; ++i) {
		auto qr = rt.Select(q);
		ASSERT_EQ(qr.Count(), 1);
		auto item = qr.begin().GetItem();
		ASSERT_EQ(item["id"].As<int>(), firstId);
		reindexer::WrSerializer wser;
		auto err = qr.begin().GetJSON(wser, false);
		ASSERT_TRUE(err.ok()) << err.what();
		EXPECT_TRUE(wser.Slice().find(expectedJoinedJSON) != std::string_view::npos)
			<< "Expecting substring '" << expectedJoinedJSON << "', but json was: '" << wser.Slice() << "'. Iteration: " << i;
	}
}

// Check that explain with ft preselect contains all the expected entries (issue #1437)
TEST_P(FTGenericApi, ExplainWithFtPreselect) {
	using reindexer::Query;
	using reindexer::QueryResults;

	auto cfg = GetDefaultConfig();
	cfg.enablePreselectBeforeFt = true;
	Init(cfg);
	const int firstId = counter_;
	Add("word1 word2 word3"sv);
	Add("word3 word4"sv);
	Add("word2 word5 word7"sv);
	const int lastId = counter_;

	const std::string kJoinedNs = "ns_for_joins";
	const std::string kMainNs = "nm1";
	CreateAndFillSimpleNs(kJoinedNs, 0, 10, nullptr);

	{
		const Query q = Query(kMainNs)
							.Where("ft3", CondEq, "word2")
							.OpenBracket()
							.InnerJoin(Query(kJoinedNs).Where("id", CondLt, firstId + 1), "id", CondEq, "id")
							.Or()
							.Where("id", CondEq, lastId - 1)
							.CloseBracket()
							.Explain();
		auto qr = rt.Select(q);
		EXPECT_EQ(qr.Count(), 2);
		// Check explain's content
		YAML::Node root = YAML::Load(qr.GetExplainResults());
		auto selectors = root["selectors"];
		ASSERT_TRUE(selectors.IsSequence()) << qr.GetExplainResults();
		ASSERT_EQ(selectors.size(), 2) << qr.GetExplainResults();
		EXPECT_EQ(selectors[0]["field"].as<std::string>(), "(-scan and (id and inner_join ns_for_joins) or id)") << qr.GetExplainResults();
		EXPECT_EQ(selectors[1]["field"].as<std::string>(), "ft3") << qr.GetExplainResults();
	}
	{
		// Check the same query with extra brackets over ft condition. Make sure, that ft-index was still move to the end of the query
		const Query q = Query(kMainNs)
							.OpenBracket()
							.Where("ft3", CondEq, "word2")
							.CloseBracket()
							.OpenBracket()
							.InnerJoin(Query(kJoinedNs).Where("id", CondLt, firstId + 1), "id", CondEq, "id")
							.Or()
							.Where("id", CondEq, lastId - 1)
							.CloseBracket()
							.Explain();
		auto qr = rt.Select(q);
		EXPECT_EQ(qr.Count(), 2);
		// Check explain's content
		YAML::Node root = YAML::Load(qr.GetExplainResults());
		auto selectors = root["selectors"];
		ASSERT_TRUE(selectors.IsSequence()) << qr.GetExplainResults();
		ASSERT_EQ(selectors.size(), 2) << qr.GetExplainResults();
		EXPECT_EQ(selectors[0]["field"].as<std::string>(), "(-scan and (id and inner_join ns_for_joins) or id)") << qr.GetExplainResults();
		EXPECT_EQ(selectors[1]["field"].as<std::string>(), "ft3") << qr.GetExplainResults();
	}
}

TEST_P(FTGenericApi, TotalCountWithFtPreselect) {
	using reindexer::Query;
	using reindexer::QueryResults;
	using reindexer::Variant;

	auto cfg = GetDefaultConfig();
	auto preselectIsEnabled = true;
	cfg.enablePreselectBeforeFt = preselectIsEnabled;
	Init(cfg);
	const int firstId = counter_;
	Add("word5"sv);
	Add("word1 word2 word3"sv);
	Add("word3 word4"sv);
	Add("word2 word5 word7"sv);
	const int lastId = counter_;

	const std::string kJoinedNs = "ns_for_joins";
	const std::string kMainNs = "nm1";
	CreateAndFillSimpleNs(kJoinedNs, 0, 10, nullptr);

	for (auto preselect : {true, false}) {
		if (preselectIsEnabled != preselect) {
			auto cfg = GetDefaultConfig();
			preselectIsEnabled = preselect;
			cfg.enablePreselectBeforeFt = preselectIsEnabled;
			SetFTConfig(cfg);
		}
		std::string_view kPreselectStr = preselect ? " (with ft preselect) " : " (no ft preselect) ";
		SCOPED_TRACE(kPreselectStr);

		struct [[nodiscard]] Case {
			Query query;
			int limit;
			int expectedTotalCount;
		};
		std::vector<Case> cases = {{.query = Query(kMainNs).Where("ft3", CondEq, "word2 word4"), .limit = 2, .expectedTotalCount = 3},
								   {.query = Query(kMainNs).Where("ft3", CondEq, "word2").Where("id", CondEq, {Variant{lastId - 3}}),
									.limit = 0,
									.expectedTotalCount = 1},
								   {.query = Query(kMainNs)
												 .Where("ft3", CondEq, "word2")
												 .InnerJoin(Query(kJoinedNs).Where("id", CondLt, firstId + 2).Limit(0), "id", CondEq, "id"),
									.limit = 0,
									.expectedTotalCount = 1},
								   {.query = Query(kMainNs)
												 .Where("ft3", CondEq, "word2 word3")
												 .OpenBracket()
												 .InnerJoin(Query(kJoinedNs).Where("id", CondLt, firstId + 2).Limit(0), "id", CondEq, "id")
												 .Or()
												 .Where("id", CondSet, {Variant{lastId - 1}, Variant{lastId - 2}})
												 .CloseBracket(),
									.limit = 1,
									.expectedTotalCount = 3},
								   {.query = Query(kMainNs)
												 .Where("ft3", CondEq, "word2 word3")
												 .InnerJoin(Query(kJoinedNs).Where("id", CondLt, lastId).Limit(0), "id", CondEq, "id")
												 .Where("id", CondSet, {Variant{lastId - 1}, Variant{lastId - 2}}),
									.limit = 1,
									.expectedTotalCount = 2},
								   {.query = Query(kMainNs)
												 .OpenBracket()
												 .Where("ft3", CondEq, "word2")
												 .CloseBracket()
												 .OpenBracket()
												 .InnerJoin(Query(kJoinedNs).Where("id", CondLt, firstId + 2), "id", CondEq, "id")
												 .Or()
												 .Where("id", CondEq, lastId - 1)
												 .CloseBracket(),
									.limit = 0,
									.expectedTotalCount = 2}};

		for (auto& c : cases) {
			c.query.ReqTotal();
			SCOPED_TRACE(c.query.GetSQL());
			// Execute initial query
			{
				auto qr = rt.Select(c.query);
				EXPECT_EQ(qr.Count(), c.expectedTotalCount);
				EXPECT_EQ(qr.TotalCount(), c.expectedTotalCount);
			}

			// Execute query with limit
			const Query q = Query(c.query).Limit(c.limit);
			{
				auto qr = rt.Select(q);
				EXPECT_EQ(qr.Count(), c.limit);
				EXPECT_EQ(qr.TotalCount(), c.expectedTotalCount);
			}
		}
	}
}

TEST_P(FTGenericApi, StopWordsWithMorphemes) {
	reindexer::FTConfig cfg = GetDefaultConfig();

	Init(cfg);
	Add("Шахматы из слоновой кости"sv);
	Add("Мат в эфире "sv);
	Add("Известняк"sv);
	Add("Известия"sv);
	Add("Изверг"sv);

	Add("Подобрал подосиновики, положил в лубочек"sv);
	Add("Подопытный кролик"sv);
	Add("Шла Саша по шоссе"sv);

	Add("Зайка серенький под елочкой скакал"sv);
	Add("За Альянс! (с)"sv);
	Add("Заноза в пальце"sv);

	Add("На западном фронте без перемен"sv);
	Add("Наливные яблочки"sv);
	Add("Нарком СССР"sv);

	CheckResults("*из*", {{"!Известняк!", ""}, {"!Известия!", ""}, {"!Изверг!", ""}}, false);
	CheckResults("из", {}, false);

	CheckResults("*под*", {{"!Подобрал подосиновики!, положил в лубочек", ""}, {"!Подопытный! кролик", ""}}, false);
	CheckResults("под", {}, false);

	CheckResults(
		"*за*", {{"!Зайка! серенький под елочкой скакал", ""}, {"!Заноза! в пальце", ""}, {"На !западном! фронте без перемен", ""}}, false);
	CheckResults("за", {}, false);

	CheckResults("*на*",
				 {
					 {"!Наливные! яблочки", ""},
					 {"!Нарком! СССР", ""},
				 },
				 false);
	CheckResults("на", {}, false);

	cfg.stopWords.clear();

	cfg.stopWords.insert({"на"});
	cfg.stopWords.insert({"мат", reindexer::StopWord::Type::Morpheme});

	SetFTConfig(cfg);

	CheckResults("*из*", {{"Шахматы !из! слоновой кости", ""}, {"!Известняк!", ""}, {"!Известия!", ""}, {"!Изверг!", ""}}, false);
	CheckResults("из", {{"Шахматы !из! слоновой кости", ""}}, false);

	CheckResults(
		"*под*",
		{{"!Подобрал подосиновики!, положил в лубочек", ""}, {"!Подопытный! кролик", ""}, {"Зайка серенький !под! елочкой скакал", ""}},
		false);
	CheckResults("под", {{"Зайка серенький !под! елочкой скакал", ""}}, false);

	CheckResults("*по*",
				 {{"Шла Саша !по! шоссе", ""},
				  {"!Подобрал подосиновики, положил! в лубочек", ""},
				  {"!Подопытный! кролик", ""},
				  {"Зайка серенький !под! елочкой скакал", ""}},
				 false);
	CheckResults("по~", {{"Шла Саша !по! шоссе", ""}, {"Зайка серенький !под! елочкой скакал", ""}}, false);
	CheckResults("по", {{"Шла Саша !по! шоссе", ""}}, false);

	CheckResults("*мат*", {{"!Шахматы! из слоновой кости", ""}}, false);
	CheckResults("мат", {}, false);

	CheckResults("*за*",
				 {{"!Зайка! серенький под елочкой скакал", ""},
				  {"!Заноза! в пальце", ""},
				  {"!За! Альянс! (с)", ""},
				  {"На !западном! фронте без перемен", ""}},
				 false);
	CheckResults("за", {{"!За! Альянс! (с)", ""}}, false);

	CheckResults("*на*", {}, false);
	CheckResults("на~", {}, false);
	CheckResults("на", {}, false);
}

TEST_P(FTGenericApi, FrisoTest) {
	auto splitter = reindexer::make_intrusive<reindexer::FrisoTextSplitter>();
	gason::JsonParser parser;
	auto frisoCorpusPath = reindexer::fs::JoinPath(std::string(kTestsDataPath), "friso/friso_corpus.json");
	std::ifstream t(frisoCorpusPath);
	ASSERT_TRUE(t.is_open());
	std::string json((std::istreambuf_iterator<char>(t)), std::istreambuf_iterator<char>());
	auto root = parser.Parse(reindexer::giftStr(json));
	auto task = splitter->CreateTask();
	for (auto& elem : root["result"]) {
		int id = elem["id"].As<int>();
		std::string str = elem["str"].As<std::string>();
		std::vector<std::string> res;
		for (auto& word : elem["words"]) {
			res.push_back(word.As<std::string>());
		}
		task->SetText(str);
		const std::vector<reindexer::WordWithPos>& occurences = task->GetResults();
		auto words = occurences | std::views::transform([](const auto& e) { return e.word; });

		ASSERT_EQ(words.size(), res.size()) << "id=" << id << " " << PrintArray(words, "words ") << " " << PrintArray(res, "res ");
		for (size_t j = 0; j < words.size(); j++) {
			ASSERT_EQ(words[j], res[j]) << "id=" << id << " j=" << j << " splitWords[j]=" << words[j] << " res[j]=" << res[j];
		}
	}
}

TEST_P(FTGenericApi, FrisoTestSelect) {
	reindexer::FTConfig cfg = GetDefaultConfig();
	cfg.stopWords = {};
	cfg.splitterType = reindexer::FTConfig::Splitter::MMSegCN;
	Init(cfg);

	std::unordered_map<std::string, std::set<int>> index;
	std::vector<std::string> key;
	gason::JsonParser parser;
	auto frisoCorpusPath = reindexer::fs::JoinPath(std::string(kTestsDataPath), "friso/friso_corpus.json");
	std::ifstream t(frisoCorpusPath);
	ASSERT_TRUE(t.is_open());
	std::string json((std::istreambuf_iterator<char>(t)), std::istreambuf_iterator<char>());
	auto root = parser.Parse(reindexer::giftStr(json));
	for (auto& elem : root["result"]) {
		int id = elem["id"].As<int>();
		std::string str = elem["str"].As<std::string>();
		Add(str);
		std::vector<std::string> res;
		for (auto& word : elem["words"]) {
			std::string w = word.As<std::string>();
			index[w].insert(id);
		}
	}
	key.reserve(index.size());
	for (const auto& v : index) {
		key.emplace_back(v.first);
	}
	std::vector<std::string> testData = {
		"各方", "硫胺素", "求精", "花腔",	  "下去", "插花", "推演", "怎",	  "野",		 "6折",	 "象征",	   "work",	 "说明",
		"sv",	"詳",	  "u91",  "悬壶济世", "均有", "鬱",	  "探究", "含磷", "束手",	 "櫃",	 "中央社",	   "吸力",	 "oxy",
		"接受", "富豪",	  "療",	  "820",	  "授奖", "姻",	  "潛",	  "tei",  "限值",	 "西部", "pagination", "paiwan", "咖啡因",
		"俊逸", "假的",	  "pnh",  "245mm",	  "哭著", "谷底", "汆",	  "意表", "liuchiu", "殆",	 "mhw5500fw"};

	for (unsigned int i = 0; i < testData.size(); i++) {
		const std::string& findWord = testData[i];
		if (findWord == "~" || findWord == "*" || findWord == "-" || findWord == "<" || findWord == ">" || findWord == "," ||
			findWord == "」") {
			continue;
		}

		reindexer::QueryResults res = SimpleSelect("=" + findWord, false);
		std::set<int> ids;
		for (auto r : res) {
			auto item = r.GetItem();
			int val = item["id"].As<int>();
			ids.insert(val);
		}
		std::set<int>& wordDocs = index[findWord];
		std::vector<int> diff;
		std::set_symmetric_difference(ids.begin(), ids.end(), wordDocs.begin(), wordDocs.end(), std::back_inserter(diff));
		ASSERT_TRUE(diff.empty()) << "i=" << i << "findWord=" << findWord << "" << PrintArray(ids, "find ") << " "
								  << PrintArray(wordDocs, "reference ");
	}
}

TEST_P(FTGenericApi, FrisoTextPostprocess) {
	reindexer::FTConfig cfg = GetDefaultConfig();
	cfg.splitterType = reindexer::FTConfig::Splitter::MMSegCN;
	cfg.stopWords = {};
	cfg.maxAreasInDoc = 10;
	Init(cfg);
	Add("以下為聯絡我們訊息，歡迎大家瀏覽查閱。");
	// words of sentence
	//{"以下", "為", "聯", "絡", "我", "們", "訊", "息", "，",	"歡", "迎", "大家", "瀏", "覽", "查", "閱", "。"};

	{
		reindexer::QueryResults res = SimpleSelect("為", true);
		ASSERT_EQ(res.Count(), 1);
		auto item = res.begin().GetItem();
		std::string json = item["ft1"].As<std::string>();
		ASSERT_EQ(json, "以下!為!聯絡我們訊息，歡迎大家瀏覽查閱。");
	}
	{
		reindexer::QueryResults res = SimpleSelect("大家", true);
		ASSERT_EQ(res.Count(), 1);
		auto item = res.begin().GetItem();
		std::string json = item["ft1"].As<std::string>();
		ASSERT_EQ(json, "以下為聯絡我們訊息，歡迎!大家!瀏覽查閱。");
	}

	{
		reindexer::QueryResults res = SimpleSelect("大家 瀏", true);
		ASSERT_EQ(res.Count(), 1);
		auto item = res.begin().GetItem();
		std::string json = item["ft1"].As<std::string>();
		ASSERT_EQ(json, "以下為聯絡我們訊息，歡迎!大家瀏!覽查閱。");
	}

	{
		auto q{reindexer::Query("nm1").Where("ft3", CondEq, "大家").WithRank()};
		q.AddFunction("ft3 = snippet(<,>,2,2,'#','#')");
		auto res = rt.Select(q);
		ASSERT_EQ(res.Count(), 1);
		auto item = res.begin().GetItem();
		std::string json = item["ft1"].As<std::string>();
		ASSERT_EQ(json, "#歡迎<大家>瀏覽#");
	}

	{
		std::vector<std::pair<std::string, std::string>> tests = {{"為", "{[2,3]<b>為</b>!"}, {"大家", "{[12,14]<b>大家</b>!"}};
		for (const auto& t : tests) {
			auto q{reindexer::Query("nm1").Where("ft3", CondEq, t.first).WithRank()};
			q.AddFunction("ft3 = snippet_n('<b>','</b>',0,0,pre_delim='{',post_delim='!', with_area=1, left_bound='|',right_bound='|')");
			auto res = rt.Select(q);
			ASSERT_EQ(res.Count(), 1);
			auto item = res.begin().GetItem();
			std::string json = item["ft1"].As<std::string>();
			ASSERT_EQ(json, t.second);
		}
	}
	{
		auto q{reindexer::Query("nm1").Where("ft3", CondEq, "大家 查").WithRank()};
		q.AddFunction("ft3 = debug_rank()");
		auto res = rt.Select(q);
		ASSERT_EQ(res.Count(), 1);
		auto item = res.begin().GetItem();
		std::string json = item["ft1"].As<std::string>();
		ASSERT_EQ(
			json,
			"以下為聯絡我們訊息，歡迎{term_rank:90.9788, term:大家, pattern:大家, bm25_norm:0.92, term_len_boost:1, position_rank:0.9889, "
			"norm_dist:0, proc:100, full_match_boost:0} 大家瀏覽{term_rank:77.30853, term:查, pattern:查, bm25_norm:0.92, "
			"term_len_boost:0.85, position_rank:0.9886, norm_dist:0, proc:100, full_match_boost:0} 查閱。");
	}
}

TEST_F(FTGenericApi, BetweenFieldsIsNotSupported) {
	// Fulltext index can not be used as a part of 'between fields' condition

	Init(reindexer::FTConfig(2), NS1);
	rt.AddIndex("nm1", reindexer::IndexDef{"str_idx", {"str_idx"}, "hash", "string", IndexOpts()});
	rt.UpsertJSON("nm1", R"j({"id":0, "ft1":"ft1_str", "ft2": "ft2_str", "str_idx": "str_idx_value", "non_idx": "non_idx_value"})j");

	auto& rx = *rt.reindexer;
	reindexer::QueryResults qr;
	auto err = rx.Select(Query("nm1").WhereBetweenFields("ft2", CondEq, "ft1"), qr);
	EXPECT_EQ(err.code(), errQueryExec) << err.whatStr();
	EXPECT_STREQ(err.what(), "Can't use fulltext field 'ft2' in between fields condition");
	qr.Clear();

	constexpr char kExpctedErrText[] = "Can't use fulltext field 'ft1' in between fields condition";
	err = rx.Select(Query("nm1").WhereBetweenFields("str_idx", CondEq, "ft1"), qr);
	EXPECT_EQ(err.code(), errQueryExec) << err.whatStr();
	EXPECT_STREQ(err.what(), kExpctedErrText);
	qr.Clear();
	err = rx.Select(Query("nm1").WhereBetweenFields("ft1", CondEq, "str_idx"), qr);
	EXPECT_EQ(err.code(), errQueryExec) << err.whatStr();
	EXPECT_STREQ(err.what(), kExpctedErrText);
	qr.Clear();
	err = rx.Select(Query("nm1").WhereBetweenFields("ft1", CondEq, "non_idx"), qr);
	EXPECT_EQ(err.code(), errQueryExec) << err.whatStr();
	EXPECT_STREQ(err.what(), kExpctedErrText);
	qr.Clear();
	err = rx.Select(Query("nm1").WhereBetweenFields("non_idx", CondEq, "ft1"), qr);
	EXPECT_EQ(err.code(), errQueryExec) << err.whatStr();
	EXPECT_STREQ(err.what(), kExpctedErrText);
}

TEST_P(FTGenericApi, DistinctSingleField) {
	Init(GetDefaultConfig());
	Add("word0");
	Add("word0");
	Add("word1");
	Add("word1");

	for (auto preselect : {false, true}) {
		SCOPED_TRACE(preselect ? "with preselect before fulltext" : "without preselect before fulltext");
		auto cfg = GetDefaultConfig();
		cfg.enablePreselectBeforeFt = preselect;
		auto err = SetFTConfig(cfg, "nm1", "ft1", {"ft1"});
		ASSERT_TRUE(err.ok()) << err.what();

		const std::string dsl = "word*";
		const auto q = Query("nm1").Distinct("ft1").Where("ft1", CondEq, dsl).Explain();
		auto qr = rt.Select(q);
		CheckResults(dsl, qr, {{"word0", ""}, {"word1", ""}}, true);
		auto& aggs = qr.GetAggregationResults();
		ASSERT_EQ(aggs.size(), 1);
		auto& agg = aggs[0];
		EXPECT_EQ(agg.GetType(), AggDistinct);
		EXPECT_EQ(agg.GetDistinctRowCount(), 2);
		ASSERT_EQ(agg.GetDistinctRow(0).size(), 1);
		EXPECT_EQ(agg.GetDistinctRow(0)[0].As<std::string>(), "word0");
		ASSERT_EQ(agg.GetDistinctRow(1).size(), 1);
		EXPECT_EQ(agg.GetDistinctRow(1)[0].As<std::string>(), "word1");

		const auto explain = qr.GetExplainResults();
		SCOPED_TRACE(explain);

		if (preselect) {
			ASSERT_NO_FATAL_FAILURE(json_helpers::AssertJsonFieldEqualTo(explain, "field", {"-scan", "ft1", "(-scan", "ft1"}));
			ASSERT_NO_FATAL_FAILURE(json_helpers::AssertJsonFieldEqualTo(explain, "type", {"SingleRange", "Comparator", "Unsorted"}));
			ASSERT_NO_FATAL_FAILURE(json_helpers::AssertJsonFieldEqualTo(explain, "method", {"scan", "scan", "index"}));
		} else {
			ASSERT_NO_FATAL_FAILURE(json_helpers::AssertJsonFieldEqualTo(explain, "field", {"ft1", "ft1"}));
			ASSERT_NO_FATAL_FAILURE(json_helpers::AssertJsonFieldEqualTo(explain, "type", {"Unsorted", "Comparator"}));
			ASSERT_NO_FATAL_FAILURE(json_helpers::AssertJsonFieldEqualTo(explain, "method", {"index", "scan"}));
		}
	}
}

TEST_F(FTGenericApi, DistinctFtOrderByTreeIdxTest) {
	const std::string kNsName = "ns";
	const std::string kTreeIdxName = "tree_idx";
	const std::string kFtIdxName = "ft";
	rt.OpenNamespace(kNsName);
	rt.DefineNamespaceDataset(kNsName, {IndexDeclaration{"id", "hash", "int", IndexOpts{}.PK(), 0},
										IndexDeclaration{kFtIdxName, "text", "string", IndexOpts(), 0},
										IndexDeclaration{kTreeIdxName, "tree", "int", IndexOpts{}, 0}});

	const reindexer::Desc desc(rand() % 2);
	using namespace std::string_view_literals;
	const std::vector<std::string_view> jsons = {R"({"id":0,"ft":"f0","tree_idx":0})"sv, R"({"id":1,"ft":"f0","tree_idx":1})"sv,
												 R"({"id":2,"ft":"f2","tree_idx":2})"sv, R"({"id":3,"ft":"f3","tree_idx":4})"sv,
												 R"({"id":4,"ft":"f4","tree_idx":3})"sv};
	std::vector<reindexer::Item> items;
	for (auto& json : jsons) {
		auto item = rt.NewItem(kNsName);
		auto err = item.FromJSON(json);
		ASSERT_TRUE(err.ok()) << err.what();
		rt.Upsert(kNsName, item);
		items.emplace_back(std::move(item));
	}
	std::ranges::sort(items, [&](const auto& lhs, const auto& rhs) {
		return desc ? (rhs[kTreeIdxName].template As<int>() < lhs[kTreeIdxName].template As<int>())
					: (lhs[kTreeIdxName].template As<int>() < rhs[kTreeIdxName].template As<int>());
	});
	auto urange = std::ranges::unique(items, [&](const auto& lhs, const auto& rhs) {
		return lhs[kFtIdxName].template As<std::string>() == rhs[kFtIdxName].template As<std::string>();
	});
	items.erase(urange.begin(), urange.end());
	std::set<std::string> expectedDistincts;
	for (auto& it : items) {
		expectedDistincts.emplace(it[kFtIdxName].template As<std::string>());
	}

	rt.AwaitIndexOptimization(kNsName);

	const auto q = Query(kNsName).Distinct(kFtIdxName).Sort(kTreeIdxName, desc ? SortOrder::Desc : SortOrder::Asc);
	SCOPED_TRACE(q.GetSQL());
	auto qr = rt.Select(q);
	auto& aggs = qr.GetAggregationResults();
	ASSERT_EQ(aggs.size(), 1);
	auto& agg = aggs[0];
	EXPECT_EQ(agg.GetType(), AggDistinct);
	std::set<std::string> actualDistincts;
	for (unsigned i = 0; i < agg.GetDistinctRowCount(); ++i) {
		ASSERT_EQ(agg.GetDistinctRow(i).size(), 1);
		actualDistincts.emplace(agg.GetDistinctRow(i)[0].As<std::string>());
	}
	EXPECT_EQ(expectedDistincts, actualDistincts);

	ASSERT_EQ(qr.Count(), items.size());
	unsigned i = 0;
	for (auto& it : qr) {
		EXPECT_EQ(it.GetJSON().value(), items[i++].GetJSON());
	}
}

TEST_P(FTGenericApi, DistinctComposite) {
	Init(GetDefaultConfig());
	Add("word0");
	Add("word0");
	Add("word1");
	Add("word1");

	const auto q = Query("nm1").Distinct("ft3").Where("ft3", CondEq, "word*");
	reindexer::QueryResults qr;
	auto err = rt.reindexer->Select(q, qr);
	EXPECT_EQ(err.code(), errParams) << err.what();
	EXPECT_EQ(err.whatStr(), "Composite full text index (ft3) does not support DISTINCT");
}

TEST_P(FTGenericApi, SelectRepeatingItemsFromArray) {
	Init(GetDefaultConfig(), NS1 | NS4);
	AddNs4("privet 1", {"privet 2", "privet 3"}, {"privet 4", "privet 5"});
	AddNs4("privet 1", {"privet 2", "privet 3"}, {"privet 4", "privet 5"});
	AddNs4("privet 1", {"privet 6", "privet 7"}, {"privet 4", "privet 5"});

	{
		const auto q = Query("nm4").Where("ft", CondEq, "privet");
		reindexer::QueryResults qr;
		auto res = rt.Select(q);
		ASSERT_EQ(res.Count(), 3);
	}

	{
		const auto q = Query("nm4").Where("ft3", CondEq, "privet");
		reindexer::QueryResults qr;
		auto res = rt.Select(q);
		ASSERT_EQ(res.Count(), 3);
	}
}

TEST_P(FTGenericApi, SearchAfterUpdates) {
	using Bm25Type = reindexer::FTConfig::Bm25Config::Bm25Type;
	constexpr std::string_view kNsName = "search_after_updates";
	const std::set<int> expectedIds{0, 1, 2, 3};
	for (const auto bm25Type : {Bm25Type::rx, Bm25Type::classic}) {
		SCOPED_TRACE(bm25Type == Bm25Type::rx ? "rx_bm25" : "bm25");
		auto cfg = GetDefaultConfig(3);
		cfg.bm25Config.bm25Type = bm25Type;
		Init(cfg, 0);
		// Keep stale postings until cleanup is explicitly enabled; always recalculate ranks instead of caching them.
		rt.UpsertJSON(
			"#config",
			R"({"type":"namespaces","namespaces":[{"namespace":"*","ft_cleanup_timeout_ms":0,"cache":{"ft_index_cache_size":0}}]})");
		const auto createNamespace = [&] {
			rt.OpenNamespace(kNsName);
			rt.DefineNamespaceDataset(
				kNsName,
				{IndexDeclaration{"id", "hash", "int", IndexOpts().PK(), 0}, IndexDeclaration{"name", "hash", "string", IndexOpts(), 0},
				 IndexDeclaration{"path", "hash", "string", IndexOpts(), 0}, IndexDeclaration{"content", "hash", "string", IndexOpts(), 0},
				 IndexDeclaration{"name+path+content=ft", "text", "composite",
								  IndexOpts().SetConfig(IndexCompositeFastFT, GetFTConfigJSON(cfg, {"name", "path", "content"})), 0}});
		};
		createNamespace();

		std::map<std::string_view, std::map<int, float>> initialPhraseRanks;
		std::map<std::string_view, std::map<int, float>> initialTermRanks;
		const std::map<std::string_view, std::set<int>> termCases{{"@content synthetic", {0, 1, 2, 3, 5}},
																  {"@content synth*", {0, 1, 2, 3, 5}},
																  {"@content +snapshotneedle +synthetic", expectedIds},
																  {"@content +snapshotneedle -synthetic", {4}}};
		unsigned generation = 0;
		for (const std::string_view pathPrefix : {"elsewhere", "synthetic", "snapshotneedle/synthetic"}) {
			SCOPED_TRACE(pathPrefix);
			++generation;
			for (int id = 0; id < 6; ++id) {
				auto item = rt.NewItem(kNsName);
				item["id"] = id;
				item["name"] = "sample.txt";
				if (expectedIds.contains(id)) {
					item["path"] = fmt::format("/{}/ex0/{}/sample.txt", pathPrefix, id);
					item["content"] = "snapshotneedle synthetic corpus";
				} else {
					item["path"] = fmt::format("/control/{}/{}/sample.txt", generation, id);
					item["content"] = id == 4 ? "snapshotneedle corpus" : "synthetic corpus";
				}
				rt.Upsert(kNsName, item);
			}

			for (const auto& [dsl, ids] : termCases) {
				SCOPED_TRACE(dsl);
				auto results = rt.Select(Query(kNsName).Where("ft", CondEq, dsl).WithRank());
				EXPECT_EQ(results.Count(), ids.size());
				std::set<int> actualIds;
				std::map<int, float> actualRanks;
				for (auto it : results.ToLocalQr()) {
					const int id = it.GetItem()["id"].As<int>();
					const float rank = it.GetItemRefRanked().Rank().Value();
					EXPECT_TRUE(std::isfinite(rank));
					EXPECT_GT(rank, 0.0f);
					actualIds.insert(id);
					actualRanks.emplace(id, rank);
				}
				EXPECT_EQ(actualIds, ids);
				if (pathPrefix == "elsewhere") {
					initialTermRanks.emplace(dsl, actualRanks);
				} else {
					EXPECT_EQ(actualRanks, initialTermRanks.at(dsl));
				}
			}

			for (const std::string_view dsl : {R"(@content "snapshotneedle synthetic")", R"("snapshotneedle synthetic")",
											   R"(@content "snapshotneedle synthetic"~2)", R"("snapshotneedle synthetic"~2)"}) {
				SCOPED_TRACE(dsl);
				for (const std::string_view function : {"", "ft = highlight(<b>,</b>)"}) {
					SCOPED_TRACE(function);
					auto query = Query(kNsName).Where("ft", CondEq, dsl).WithRank();
					if (!function.empty()) {
						query.AddFunction(std::string(function));
					}
					auto results = rt.Select(query);
					EXPECT_EQ(results.Count(), expectedIds.size());
					std::set<int> actualIds;
					std::map<int, float> actualRanks;
					for (auto it : results.ToLocalQr()) {
						auto item = it.GetItem();
						const int id = item["id"].As<int>();
						actualIds.insert(id);
						actualRanks.emplace(id, it.GetItemRefRanked().Rank().Value());
						EXPECT_EQ(item["content"].As<std::string>(),
								  function.empty() ? "snapshotneedle synthetic corpus" : "<b>snapshotneedle synthetic</b> corpus");
					}
					EXPECT_EQ(actualIds, expectedIds);
					if (dsl.starts_with("@content")) {
						if (pathPrefix == "elsewhere" && function.empty()) {
							initialPhraseRanks.emplace(dsl, actualRanks);
						} else {
							EXPECT_EQ(actualRanks, initialPhraseRanks.at(dsl));
						}
					}
				}
			}
		}

		EXPECT_EQ(rt.Delete(Query(kNsName)), 6);
		rt.UpsertJSON(kNsName, R"({"id":0,"name":"sample.txt","path":"/elsewhere/sample.txt","content":"unrelated text"})");
		EXPECT_EQ(rt.Select(Query(kNsName).Where("ft", CondEq, R"(@content "snapshotneedle synthetic")")).Count(), 0);
		EXPECT_EQ(rt.Select(Query(kNsName).Where("ft", CondEq, "@content synthetic")).Count(), 0);
		auto singleDoc = rt.Select(Query(kNsName).Where("ft", CondEq, "@content unrelated").WithRank());
		ASSERT_EQ(singleDoc.Count(), 1);
		for (const auto& it : singleDoc.ToLocalQr()) {
			const float rank = it.GetItemRefRanked().Rank().Value();
			EXPECT_TRUE(std::isfinite(rank));
			EXPECT_GT(rank, 0.0f);
		}
		EXPECT_EQ(rt.Delete(Query(kNsName)), 1);
		EXPECT_EQ(rt.Select(Query(kNsName).Where("ft", CondEq, "@content unrelated")).Count(), 0);

		// Start with clean postings and keep BM25 scores below 255 so scaling cannot hide IDF changes.
		rt.DropNamespace(kNsName);
		cfg.fieldsCfg[2].bm25Weight = 1.0;
		cfg.fieldsCfg[2].bm25Boost = 0.5;
		cfg.fullMatchBoost = 1.0;
		createNamespace();
		rt.EnablePerfStats(*rt.reindexer);

		const auto addDocs = [&](int from, int to, std::string_view content) {
			for (int id = from; id < to; ++id) {
				auto item = rt.NewItem(kNsName);
				item["id"] = id;
				item["name"] = "sample.txt";
				// Distinct composite values prevent documents from sharing a VDoc.
				item["path"] = fmt::format("/frequency/{}/sample.txt", id);
				item["content"] = std::string(content);
				rt.Upsert(kNsName, item);
			}
		};
		const auto selectRanks = [&] {
			auto results = rt.Select(Query(kNsName).Where("ft", CondEq, "@content synthetic").WithRank());
			std::map<int, float> ranks;
			for (auto it : results.ToLocalQr()) {
				const int id = it.GetItem()["id"].As<int>();
				const float rank = it.GetItemRefRanked().Rank().Value();
				EXPECT_TRUE(std::isfinite(rank));
				EXPECT_GT(rank, 0.0f);
				EXPECT_LT(rank, 255.0f);
				ranks.emplace(id, rank);
			}
			return ranks;
		};
		const auto cleanCount = [&]() -> size_t {
			auto qr = rt.Select(Query("#perfstats").Where("name", CondEq, kNsName));
			EXPECT_EQ(qr.Count(), 1);
			if (qr.Count() != 1) {
				return 0;
			}
			const auto stats = YAML::Load(std::string{qr.begin().GetItem().GetJSON()});
			for (const auto& index : stats["indexes"]) {
				if (index["name"].as<std::string>() == "ft") {
					return index["cleans"]["total_queries_count"].as<size_t>();
				}
			}
			ADD_FAILURE() << "ft index not found in #perfstats";
			return 0;
		};

		// Equal content lengths keep average document length unchanged as the word becomes more common.
		addDocs(0, 4, "synthetic corpus");
		addDocs(4, 104, "background corpus");
		const auto rareRanks = selectRanks();
		ASSERT_EQ(rareRanks.size(), expectedIds.size());
		for (const int id : expectedIds) {
			ASSERT_TRUE(rareRanks.contains(id));
		}

		addDocs(104, 204, "synthetic corpus");
		const auto frequentRanks = selectRanks();
		ASSERT_EQ(frequentRanks.size(), 104);
		for (const auto& [id, rank] : rareRanks) {
			ASSERT_TRUE(frequentRanks.contains(id));
			EXPECT_LT(frequentRanks.at(id), rank);
		}

		EXPECT_EQ(rt.Delete(Query(kNsName).Where("id", CondGe, 104)), 100);
		const auto beforeCleanupRanks = selectRanks();
		ASSERT_EQ(beforeCleanupRanks.size(), rareRanks.size());
		for (const int id : expectedIds) {
			EXPECT_TRUE(beforeCleanupRanks.contains(id));
		}
		ASSERT_EQ(cleanCount(), 0);
		rt.UpsertJSON(
			"#config",
			R"({"type":"namespaces","namespaces":[{"namespace":"*","ft_cleanup_timeout_ms":1,"cache":{"ft_index_cache_size":0}}]})");
		const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
		while (cleanCount() == 0) {
			ASSERT_LT(std::chrono::steady_clock::now(), deadline) << "Timed out waiting for fulltext cleanup";
			std::this_thread::sleep_for(std::chrono::milliseconds(10));
		}
		EXPECT_EQ(selectRanks(), rareRanks);
	}
}

TEST_P(FTGenericApi, EmptyPhraseWithBooleanOperatorsAndRanks) {
	auto cfg = GetDefaultConfig();
	cfg.fullMatchBoost = 2.0;
	cfg.synonyms = {{{"asteroid"}, {"meteor"}}};
	Init(cfg);
	Add("quartz");
	Add("quartz nebula");
	Add("orbit meteor");
	Add("galaxy");

	const auto selectRanks = [this](std::string_view dsl) {
		auto results = rt.Select(Query("nm1").Where("ft3", CondEq, dsl).WithRank());
		std::map<std::string, float> ranks;
		for (auto it : results.ToLocalQr()) {
			ranks.emplace(it.GetItem()["ft1"].As<std::string>(), it.GetItemRefRanked().Rank().Value());
		}
		return ranks;
	};
	const auto optionalRanks = selectRanks("zzyxwv quartz");
	const auto excludedRanks = selectRanks("quartz -zzyxwv");
	ASSERT_EQ(optionalRanks.size(), 2u);
	ASSERT_EQ(excludedRanks.size(), 2u);
	const auto matchingPhrase = selectRanks(R"("orbit asteroid")");
	ASSERT_EQ(matchingPhrase.size(), 1u);
	EXPECT_TRUE(matchingPhrase.contains("orbit meteor"));

	for (const std::string_view phrase : {R"("orbit zzyxwv")", R"("orbit galaxy")", R"("meteor orbit")"}) {
		SCOPED_TRACE(phrase);
		EXPECT_TRUE(selectRanks(phrase).empty());
		EXPECT_TRUE(selectRanks(fmt::format("quartz +{}", phrase)).empty());
		EXPECT_EQ(selectRanks(fmt::format("{} quartz", phrase)), optionalRanks);
		EXPECT_EQ(selectRanks(fmt::format("quartz -{}", phrase)), excludedRanks);
		const auto ranks = selectRanks(fmt::format(R"({} "orbit asteroid")", phrase));
		ASSERT_EQ(ranks.size(), 1u);
		EXPECT_TRUE(ranks.contains("orbit meteor"));
	}
}

TEST_P(FTGenericApi, PhraseSearchInLargeArray) {
	const auto cfg = GetDefaultConfig(1);
	Init(cfg, 0);
	constexpr std::string_view kNsName = "phrase_search_in_large_array";
	rt.OpenNamespace(kNsName);
	rt.DefineNamespaceDataset(
		kNsName, {IndexDeclaration{"id", "hash", "string", IndexOpts().PK(), 0},
				  IndexDeclaration{"w", "text", "string", IndexOpts().Array().SetConfig(IndexFastFT, GetFTConfigJSON(cfg, {"w"})), 0}});

	auto upsert = [this, kNsName](const std::string& id, const std::vector<std::string>& words) {
		auto item = rt.NewItem(kNsName);
		item["id"] = id;
		item["w"] = words;
		rt.Upsert(kNsName, item);
	};

	std::set<std::string> expectedIds;
	fast_hash_map<std::string, std::vector<std::string>> expectedWords;
	for (const size_t arraySize : {16, 17, 32, 33}) {
		std::vector<std::string> words(arraySize);
		for (size_t i = 1; i + 1 < arraySize; ++i) {
			words[i] = fmt::format("filler{}", i);
		}
		words.back() = "golf hotel";
		const auto id = fmt::format("n{}", arraySize);
		words.front() = "hotel";
		upsert(id, words);
		expectedIds.insert(id);
		expectedWords.emplace(id, words);
		words.front() = "xyz";
		upsert(id + "_noprior", words);
		expectedIds.insert(id + "_noprior");
		expectedWords.emplace(id + "_noprior", words);

		words.front() = "hotel";
		words.back() = "golf";
		upsert(id + "_separate", words);
		words.front() = "golf";
		words.back() = "xyz hotel";
		upsert(id + "_cross_element", words);
		words.front() = "xyz";
		words.back() = "hotel golf";
		upsert(id + "_reversed", words);
	}

	for (const std::string_view function : {"", "w = highlight(<b>,</b>)"}) {
		SCOPED_TRACE(function);
		auto query = Query(kNsName).Where("w", CondEq, R"("golf hotel")");
		if (!function.empty()) {
			query.AddFunction(std::string(function));
		}
		auto results = rt.Select(query);
		ASSERT_EQ(results.Count(), expectedIds.size());
		std::set<std::string> actualIds;
		for (auto it : results) {
			auto item = it.GetItem();
			const auto id = item["id"].As<std::string>();
			SCOPED_TRACE(id);
			actualIds.insert(id);
			const auto expectedIt = expectedWords.find(id);
			ASSERT_NE(expectedIt, expectedWords.end());
			auto expected = expectedIt->second;
			if (!function.empty()) {
				expected.back() = "<b>golf hotel</b>";
			}
			const reindexer::VariantArray actual = item["w"];
			ASSERT_EQ(actual.size(), expected.size());
			for (size_t i = 0; i < expected.size(); ++i) {
				EXPECT_EQ(actual[i].As<std::string>(), expected[i]) << "array index: " << i;
			}
		}
		EXPECT_EQ(actualIds, expectedIds);
	}
}

TEST_P(FTGenericApi, JoiningQueryTerms) {
	auto ftCfg = GetDefaultConfig();
	ftCfg.optimization = reindexer::FTConfig::Optimization::CPU;
	ftCfg.maxTypos = 3;
	ftCfg.stemmers = {};
	Init(ftCfg);
	Add("Леонардо ДиКаприо снимался в Выжившем"sv);
	Add("леонардо ди каприо снимался в выжившем"sv);
	Add("Леонардо ДеКаприо снимался в Выжившем"sv);
	Add("Леонардо Де каприо снимался в Выжившем"sv);
	Add("леонардодикаприо снимался в выжившем"sv);
	Add("леонардо дикаприоснимался в выжившем"sv);
	Add("Маша ела кашу. Каша кушалась сама. Маша кашляла."sv);

	CheckResults("ди каприо",
				 {{"леонардо !ди каприо! снимался в выжившем", ""},
				  {"Леонардо Де !каприо! снимался в Выжившем", ""},
				  {"Леонардо !ДиКаприо! снимался в Выжившем", ""}},
				 true);

	CheckResults("ди каприо*",
				 {{"леонардо !ди каприо! снимался в выжившем", ""},
				  {"Леонардо Де !каприо! снимался в Выжившем", ""},
				  {"Леонардо !ДиКаприо! снимался в Выжившем", ""},
				  {"леонардо !дикаприоснимался! в выжившем", ""}},
				 true);

	CheckResults("*ди каприо",
				 {{"леонардо !ди каприо! снимался в выжившем", ""},
				  {"Леонардо Де !каприо! снимался в Выжившем", ""},
				  {"Леонардо !ДиКаприо! снимался в Выжившем", ""},
				  {"!леонардодикаприо! снимался в выжившем", ""}},
				 true);

	CheckResults("ди каприо~",
				 {{"леонардо !ди каприо! снимался в выжившем", ""},
				  {"Леонардо Де !каприо! снимался в Выжившем", ""},
				  {"Леонардо !ДиКаприо! снимался в Выжившем", ""},
				  {"Леонардо !ДеКаприо! снимался в Выжившем", ""}},
				 true);
}

TEST_P(FTGenericApi, SplittingQueryTerms) {
	auto ftCfg = GetDefaultConfig();
	ftCfg.optimization = reindexer::FTConfig::Optimization::CPU;
	ftCfg.maxTypos = 3;
	ftCfg.stemmers = {};
	Init(ftCfg);
	Add("ди каприо"sv);
	Add("Леонардо ДиКаприо снимался в Выжившем"sv);
	Add("леонардо дикаприо снимался в выжившем"sv);
	Add("Леонардо ДеКаприо снимался в Выжившем"sv);
	Add("Леонардо Ди каприоснимался в Выжившем"sv);
	Add("леонардодикаприо снимался в выжившем"sv);
	Add("леонардо дикаприоснимался в выжившем"sv);
	Add("dikaprio snimalsya"sv);
	Add("Маша ела кашу. Каша кушалась сама. Маша кашляла."sv);

	CheckResults("дикаприо",
				 {{"Леонардо !ДиКаприо! снимался в Выжившем", ""},
				  {"леонардо !дикаприо! снимался в выжившем", ""},
				  {"!dikaprio! snimalsya", ""},
				  {"!ди каприо!", ""}},
				 true);

	CheckResults("дикаприоснимался",
				 {{"леонардо !дикаприоснимался! в выжившем", ""},
				  {"Леонардо !Ди каприоснимался! в Выжившем", ""},
				  {"Леонардо !ДиКаприо снимался! в Выжившем", ""},
				  {"леонардо !дикаприо снимался! в выжившем", ""},
				  {"!dikaprio snimalsya!", ""}},
				 true);

	CheckResults("дикаприоснялся", {}, true);
}

TEST_P(FTGenericApi, WordWithDot) {
	Init(GetDefaultConfig());
	Add("Sentence that contains a word with dot. in it.");

	CheckResults("dot.", {{"Sentence that contains a word with !dot!. in it.", ""}}, true);
}

TEST_P(FTGenericApi, OperatorsInExtraWordSymbols) {
	auto ftCfg = GetDefaultConfig();
	ftCfg.splitOptions.SetSymbols("-/+_`'=*", "");
	Init(ftCfg);
	Add("слово"sv);
	Add("=слово*"sv);
	Add("=слово"sv);

	CheckResults("\\=слово\\*", {{"!=слово*!", ""}}, true);
}

TEST_P(FTGenericApi, TermsSplitWithSingleDigit) {
	auto ftCfg = GetDefaultConfig();
	ftCfg.enableTermsSplit = true;
	Init(ftCfg);

	Add("это первый сезон шоу"sv);
	Add("это 1 сезон шоу"sv);
	Add("это сезон 2 шоу"sv);
	Add("только сезон"sv);

	CheckResults("первыйсезон", {{"это первый сезон шоу", ""}}, false, false);
	CheckResults("1сезон", {{"это 1 сезон шоу", ""}}, false, false);
	CheckResults("сезон2", {{"это сезон 2 шоу", ""}}, false, false);
	// Two leading digits are not a single-digit exception; "1 сезон" must not match
	CheckResults("12сезон", {}, false, false);
}

TEST(FTCompositeRefreshKey, KeepsBuiltIndexAndReleasesOldPayloadForNaN) {
	using namespace reindexer;
	PayloadType pt{"ft_nan"};
	pt.Add(PayloadFieldType{KeyValueType::String{}, "-tuple", {}, IsArray_False});
	pt.Add(PayloadFieldType{KeyValueType::Int{}, "extra", {"extra"}, IsArray_False});
	TagsMatcher tm;
	const auto scoreTag = tm.name2tag("score", CanAddField_True);
	FieldsSet fields;
	fields.PushBack(TagsPath{scoreTag});
	const IndexDef def{"search", {"score"}, IndexCompositeFastFT, IndexOpts{}};
	const auto id = IdType::FromNumber(0);

	for (const Variant& nan : {Variant{std::numeric_limits<float>::quiet_NaN()}, Variant{std::numeric_limits<double>::quiet_NaN()}}) {
		SCOPED_TRACE(nan.Type().Name());
		WrSerializer ser;
		{
			CJsonBuilder object{ser};
			object.Put(scoreTag, nan);
		}
		const Variant tuple{ser.Slice()};
		PayloadValue oldPayload{pt.TotalSize()};
		Payload{pt, oldPayload}.Set(0, tuple);
		auto newPayload = oldPayload;
		newPayload.Clone();
		Payload{pt, newPayload}.Set(1, Variant{1});

		IndexText<PayloadValue> index{def, PayloadType{pt}, FieldsSet{fields}, tm, NamespaceCacheConfigData{}};
		bool clearCache = false;
		std::ignore = index.Upsert(Variant{oldPayload}, id, clearCache);
		index.CommitFulltext();
		ASSERT_TRUE(index.IsBuilt());

		ASSERT_TRUE(index.RefreshCompositeKey(Variant{newPayload}, id));
		EXPECT_TRUE(index.IsBuilt());
		// Clone preserves the address only when the payload buffer has a single owner.
		const auto* oldBuffer = oldPayload.get();
		oldPayload.Clone();
		EXPECT_EQ(oldPayload.get(), oldBuffer);
		const auto* newBuffer = newPayload.get();
		newPayload.Clone();
		EXPECT_NE(newPayload.get(), newBuffer);

		std::ignore = index.Upsert(Variant{newPayload}, IdType::FromNumber(1), clearCache);
		EXPECT_EQ(index.NumLiveDocs(), 1u);
	}
}

INSTANTIATE_TEST_SUITE_P(, FTGenericApi, ::testing::Values(kRxFtTestTypes), [](const auto& info) {
	switch (info.param) {
		case reindexer::FTConfig::Optimization::Memory:
			return "OptimizationByMemory";
		case reindexer::FTConfig::Optimization::CPU:
			return "OptimizationByCPU";
		default:
			assert(false);
			std::abort();
	}
});

}  // namespace reindexer_tests
