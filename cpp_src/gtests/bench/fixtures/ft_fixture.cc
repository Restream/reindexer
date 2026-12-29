#include "ft_fixture.h"
#include <benchmark/benchmark.h>
#include "core/item.h"

#include <algorithm>
#include <array>
#include <cstdlib>
#include <string_view>
#include <thread>

#include "allocs_tracker.h"
#include "core/cjson/jsonbuilder.h"
#include "core/ft/config/ftconfig.h"
#include "core/namespace/check_string_refs.h"
#include "core/system_ns_names.h"
#include "tools/errors.h"
#include "tools/scope_guard.h"

namespace reindexer_benchmarks {

using benchmark::State;

using reindexer::Query;
using reindexer::QueryResults;
using reindexer::IndexOpts;

static uint8_t printFlags = AllocsTracker::kPrintAllocs | AllocsTracker::kPrintHold;
constexpr int kShortSuffixPreselectItems = 20'000;
constexpr int kIndexingConditionItems = 10'000;
constexpr std::string_view kShortSuffixPreselectTerm1 = "*на";
constexpr std::string_view kShortSuffixPreselectTerm2 = "*ка";

std::string MakeShortSuffixPreselectToken(int value, std::string_view suffix) {
	static constexpr std::array<std::string_view, 16> kSyllables = {"ба", "ве", "го", "ду", "же", "зи", "ко", "лу",
																	"мы", "пе", "ра", "си", "то", "фу", "ха", "че"};
	std::string token = "т";
	++value;
	do {
		const std::string_view syllable = kSyllables[value % kSyllables.size()];
		token.append(syllable.data(), syllable.size());
		value /= kSyllables.size();
	} while (value != 0);
	token.append(suffix.data(), suffix.size());
	return token;
}

FullText::FullText(Reindexer* db, const std::string& name, size_t maxItems)
	: BaseFixture(db, name, maxItems, 1, false),
	  ftLowDiversityCfg_(1),
	  lowWordsDiversityNsDef_("LowWordsDiversityNs"),
	  shortSuffixPreselectNsDef_("ShortSuffixPreselectNs"),
	  suffixCleanupNsDef_("FtSuffixUpdatesAndCleanup") {
#ifdef REINDEX_FT_EXTRA_DEBUG
	std::cout << "!!!REINDEXER WITH FT_EXTRA_DEBUG FLAG!!!!!" << std::endl;
#endif
	static reindexer::FTConfig ftFastCfg(1);
	ftFastCfg.optimization = reindexer::FTConfig::Optimization::Memory;
	static reindexer::FTConfig ftShortSuffixPreselectCfg(1);
	ftShortSuffixPreselectCfg.optimization = reindexer::FTConfig::Optimization::Memory;
	ftShortSuffixPreselectCfg.enablePreselectBeforeFt = true;
	ftShortSuffixPreselectCfg.stopWords.clear();

	// for benching merge_limit break #2244
	ftLowDiversityCfg_.mergeLimit = 4000;
	ftLowDiversityCfg_.optimization = reindexer::FTConfig::Optimization::Memory;

	IndexOpts ftFastIndexOpts = IndexOpts().SetConfig(IndexCompositeFastFT, ftFastCfg.GetJSON({})).Dense();
	IndexOpts ftShortSuffixPreselectIndexOpts = IndexOpts().SetConfig(IndexFastFT, ftShortSuffixPreselectCfg.GetJSON({})).Dense();
	IndexOpts ftLowDiversityIndexOpts = IndexOpts().SetConfig(IndexCompositeFastFT, ftLowDiversityCfg_.GetJSON({})).Dense();

	nsdef_.AddIndex("id", "hash", "int", IndexOpts().PK())
		.AddIndex("description", "-", "string", IndexOpts())
		.AddIndex("year", "tree", "int", IndexOpts())
		.AddIndex("countries", "tree", "string", IndexOpts().Array())
		.AddIndex(kIndexTextName_, {"countries", "description"}, "text", "composite", std::move(ftFastIndexOpts));
	lowWordsDiversityNsDef_.AddIndex("id", "hash", "int", IndexOpts().PK())
		.AddIndex("description1", "-", "string", IndexOpts())
		.AddIndex("description2", "-", "string", IndexOpts())
		.AddIndex(kLowDiversityIndexName_, {"description1", "description2"}, "text", "composite", std::move(ftLowDiversityIndexOpts));
	shortSuffixPreselectNsDef_.AddIndex("id", "hash", "int", IndexOpts().PK())
		.AddIndex("year", "tree", "int", IndexOpts())
		.AddIndex(kIndexTextPreselectName_, "text", "string", std::move(ftShortSuffixPreselectIndexOpts));
	suffixCleanupNsDef_.AddIndex("id", "hash", "int", IndexOpts().PK())
		.AddIndex("description", "-", "string", IndexOpts())
		.AddIndex("year", "tree", "int", IndexOpts())
		.AddIndex("countries", "tree", "string", IndexOpts().Array())
		.AddIndex(kIndexTextName_, {"countries", "description"}, "text", "composite", IndexOpts().Dense());
}
template <reindexer::FTConfig::Optimization opt>
void FullText::UpdateIndex(State& state) {
	AllocsTracker allocsTracker(state, printFlags);

	for (auto _ : state) {	// NOLINT(*deadcode.DeadStores)
		reindexer::FTConfig ftCfg(1);
		ftCfg.optimization = opt;
		setIndexConfig(nsdef_, kIndexTextName_, ftCfg);
	}

	// Warm up the index
	const auto q = Query(nsdef_.name).Where(kIndexTextName_, CondEq, "lskfj");
	QueryResults qres;
	auto err = db_->Select(q, qres);
	if (!err.ok()) {
		state.SkipWithError(err.what());
	}
}

reindexer::Error FullText::Initialize() {
	auto err = BaseFixture::Initialize();
	if (!err.ok()) {
		return err;
	}

	err = FullTextBase::Initialize();
	if (!err.ok()) {
		return err;
	}

	words2_ = {"стол", "столом", "столы", "cnjk",	"stol",		  "бежит",	"бегут", "бежали",	 ",tu",	  "beg",
			   "дом",  "доме",	 "ljv",	  "ракета", "ракетой",	  "ракеты", "hfrtn", "raketa",	 "летит", "летает",
			   "цель", "цели",	 "взрыв", "vzryv",	"взорвалось", "мир",	"танк",	 "танковый", "танки", "tayr"};

	// clang-format off
	countries_ = {
		"Afghanistan", "Albania", "Algeria", "Andorra", "Angola", "Antigua & Deps",  "Argentina", "Armenia",
		"Australia", "Austria", "Azerbaijan", "Bahamas", "Bahrain", "Bangladesh", "Barbados", "Belarus",
		"Belgium", "Belize", "Benin", "Bhutan", "Bolivia", "Bosnia Herzegovina", "Botswana", "Brazil",
		"Brunei", "Bulgaria", "Burkina", "Burundi", "Cambodia", "Cameroon", "Canada", "Cape Verde",
		"Central African Rep", "Chad", "Chile", "China", "Colombia", "Comoros", "Congo", "Congo {Democratic Rep}",
		"Costa Rica", "Croatia", "Cuba", "Cyprus", "Czech Republic", "Denmark", "Djibouti", "Dominica",
		"Dominican Republic", "East Timor", "Ecuador", "Egypt", "El Salvador", "Equatorial Guinea", "Eritrea", "Estonia",
		"Ethiopia", "Fiji", "Finland", "France", "Gabon", "Gambia", "Georgia", "Germany",
		"Ghana", "Greece", "Grenada", "Guatemala", "Guinea", "Guinea-Bissau", "Guyana", "Haiti",
		"Honduras", "Hungary", "Iceland", "India", "Indonesia", "Iran", "Iraq", "Ireland {Republic}",
		"Israel", "Italy", "Ivory Coast", "Jamaica", "Japan", "Jordan", "Kazakhstan", "Kenya",
		"Kiribati", "Korea North", "Korea South", "Kosovo", "Kuwait", "Kyrgyzstan", "Laos", "Latvia",
		"Lebanon", "Lesotho", "Liberia", "Libya", "Liechtenstein", "Lithuania", "Luxembourg", "Macedonia",
		"Madagascar", "Malawi", "Malaysia", "Maldives", "Mali", "Malta", "Marshall Islands", "Mauritania",
		"Mauritius", "Mexico", "Micronesia", "Moldova", "Monaco", "Mongolia", "Montenegro", "Morocco",
		"Mozambique", "Myanmar, {Burma}", "Namibia", "Nauru", "Nepal", "Netherlands", "New Zealand",
		"Nicaragua", "Niger", "Nigeria", "Norway", "Oman", "Pakistan", "Palau", "Panama",
		"Papua New Guinea", "Paraguay", "Peru", "Philippines", "Poland", "Portugal", "Qatar", "Romania",
		"Russian Federation", "Rwanda", "St Kitts & Nevis", "St Lucia", "Saint Vincent & the Grenadines", "Samoa", "San Marino", "Sao Tome & Principe",
		"Saudi Arabia", "Senegal", "Serbia", "Seychelles", "Sierra Leone", "Singapore", "Slovakia", "Slovenia",
		"Solomon Islands", "Somalia", "South Africa", "South Sudan", "Spain", "Sri Lanka", "Sudan", "Suriname",
		"Swaziland", "Sweden", "Switzerland", "Syria", "Taiwan", "Tajikistan", "Tanzania", "Thailand",
		"Togo", "Tonga", "Trinidad & Tobago", "Tunisia", "Turkey", "Turkmenistan", "Tuvalu", "Uganda",
		"Ukraine", "United Arab Emirates", "United Kingdom", "United States", "Uruguay", "Uzbekistan", "Vanuatu", "Vatican City",
		"Venezuela", "Vietnam", "Yemen", "Zambia", "Zimbabwe"
	};
	// clang-format on
	err = db_->AddNamespace(lowWordsDiversityNsDef_);
	if (!err.ok()) {
		return err;
	}
	err = db_->AddNamespace(shortSuffixPreselectNsDef_);
	if (!err.ok()) {
		return err;
	}
	for (int id = 0; id < kShortSuffixPreselectItems; ++id) {
		auto item = MakeShortSuffixPreselectItem(id);
		if (!item.Status().ok()) {
			return item.Status();
		}
		err = db_->Insert(shortSuffixPreselectNsDef_.name, item);
		if (!err.ok()) {
			return err;
		}
	}

	return {};
}

void FullText::TurnOnSynonyms() {
	for (size_t i = 0; i < words2_.size(); i++) {
		const std::string& word = words2_[i];
		const std::string& synWord = words2_[(i + 5) % words2_.size()];
		const std::string& nextWord1 = words2_[(i + 10) % words2_.size()];
		const std::string& nextWord2 = words2_[(i + 15) % words2_.size()];

		std::string multiSynWord = std::string(nextWord1).append(" ").append(nextWord2);
		ftLowDiversityCfg_.synonyms.emplace_back(std::vector<std::string>({word}), std::vector<std::string>({synWord, multiSynWord}));
	}

	for (size_t i = 0; i < words2_.size(); i++) {
		const std::string& word1 = words2_[i];
		const std::string& nextWord1 = words2_[(i + 5) % words2_.size()];
		for (size_t j = i + 1; j < words2_.size(); j++) {
			const std::string& word2 = words2_[j];
			const std::string& nextWord2 = words2_[(j + 5) % words2_.size()];

			ftLowDiversityCfg_.synonyms.emplace_back(std::vector<std::string>({std::string(word1).append(" ").append(word2)}),
													 std::vector<std::string>({std::string(nextWord1).append(" ").append(nextWord2)}));
		}
	}

	setIndexConfig(lowWordsDiversityNsDef_, kLowDiversityIndexName_, ftLowDiversityCfg_);
}

void FullText::TurnOffSynonyms() {
	ftLowDiversityCfg_.synonyms.clear();
	setIndexConfig(lowWordsDiversityNsDef_, kLowDiversityIndexName_, ftLowDiversityCfg_);
}

void FullText::RegisterAllCases(std::optional<size_t> fastIterationCount, std::optional<size_t> slowIterationCount,
								std::optional<size_t> verySlowIterationCount) {
	constexpr static auto Mem = reindexer::FTConfig::Optimization::Memory;
	constexpr static auto CPU = reindexer::FTConfig::Optimization::CPU;

	RegisterWrapper wrapSlow(slowIterationCount);  // std::numeric_limits<size_t>::max() test limit - default time
	RegisterWrapper wrapVerySlow(verySlowIterationCount);
	RegisterWrapper wrapFast(fastIterationCount);
	// NOLINTBEGIN(*cplusplus.NewDeleteLeaks)
	const auto conditionItems = std::min(id_seq_->Count(), kIndexingConditionItems);
	const auto insertWithCondition = [this](State& state, std::string_view condition) { InsertWithIndexingCondition(state, condition); };
	RegisterF("InsertIndexingCondition.NoCondition", insertWithCondition, "")->Iterations(conditionItems)->Unit(benchmark::kMicrosecond);
	RegisterF("InsertIndexingCondition.AllMatch", insertWithCondition, "bucket < 100")
		->Iterations(conditionItems)
		->Unit(benchmark::kMicrosecond);
	RegisterF("InsertIndexingCondition.HalfMatch", insertWithCondition, "bucket < 50")
		->Iterations(conditionItems)
		->Unit(benchmark::kMicrosecond);

	Register("BuildAndInsertNs2", &FullText::BuildInsertLowDiversityNs, this)->Iterations(25000)->Unit(benchmark::kMicrosecond);
	wrapVerySlow.SetOptions(Register("Fast3PhraseLowDiversity", &FullText::Fast3PhraseLowDiversity, this));
	wrapVerySlow.SetOptions(Register("Fast3WordsLowDiversity", &FullText::Fast3WordsLowDiversity, this));

	wrapVerySlow.SetOptions(Register("Fast3WordsWithAreasLowDiversity", &FullText::Fast3WordsWithAreasLowDiversity, this));
	wrapVerySlow.SetOptions(Register("Fast3PhraseWithAreasLowDiversity", &FullText::Fast3PhraseWithAreasLowDiversity, this));

	wrapVerySlow.SetOptions(Register("Fast3WordsSynonymsLowDiversity", &FullText::Fast3WordsSynonymsLowDiversity, this));

	wrapFast.SetOptions(Register("Fast2PhraseLowDiversity", &FullText::Fast2PhraseLowDiversity, this));
	wrapFast.SetOptions(Register("Fast2AndWordLowDiversity", &FullText::Fast2AndWordLowDiversity, this));

	Register("Insert", &FullText::Insert, this)->Iterations(id_seq_->Count())->Unit(benchmark::kMicrosecond);

	Register("BuildFastTextIndex", &FullText::BuildFastTextIndex, this)->Iterations(1)->Unit(benchmark::kMicrosecond);

	wrapFast.SetOptions(Register("Fast1WordMatch.OptByMem", &FullText::Fast1WordMatch, this));
	wrapFast.SetOptions(Register("Fast2WordsMatch.OptByMem", &FullText::Fast2WordsMatch, this));
	wrapSlow.SetOptions(Register("Fast1PrefixMatch.OptByMem", &FullText::Fast1PrefixMatch, this));
	wrapSlow.SetOptions(Register("Fast2PrefixMatch.OptByMem", &FullText::Fast2PrefixMatch, this));
	wrapSlow.SetOptions(Register("Fast1SuffixMatch.OptByMem", &FullText::Fast1SuffixMatch, this));
	wrapSlow.SetOptions(Register("Fast2SuffixMatch.OptByMem", &FullText::Fast2SuffixMatch, this));
	wrapFast.SetOptions(Register("Fast1TypoWordMatch.OptByMem", &FullText::Fast1TypoWordMatch, this));
	wrapFast.SetOptions(Register("Fast2TypoWordMatch.OptByMem", &FullText::Fast2TypoWordMatch, this));
	wrapFast.SetOptions(Register("Fast1WordWithAreaHighDiversity.OptByMem", &FullText::Fast1WordWithAreaHighDiversity, this));
	auto shortSuffixPreselect = [this](benchmark::State& state, unsigned terms, ShortSuffixPreselectProfile profile) {
		ShortSuffixPreselect(state, terms, profile);
	};
	static constexpr std::array shortSuffixPreselectProfiles{
		std::pair{"Zero", ShortSuffixPreselectProfile::Zero},	std::pair{"Tiny", ShortSuffixPreselectProfile::Tiny},
		std::pair{"Small", ShortSuffixPreselectProfile::Small}, std::pair{"Medium", ShortSuffixPreselectProfile::Medium},
		std::pair{"Half", ShortSuffixPreselectProfile::Half},	std::pair{"Full", ShortSuffixPreselectProfile::Full}};
	for (const auto& [name, profile] : shortSuffixPreselectProfiles) {
		wrapSlow.SetOptions(RegisterF(std::string("Fast1ShortSuffixPreselect") + name, shortSuffixPreselect, 1u, profile));
		wrapSlow.SetOptions(RegisterF(std::string("Fast2ShortSuffixPreselect") + name, shortSuffixPreselect, 2u, profile));
	}

	Register("SetOptimizationByCPU", &FullText::UpdateIndex<CPU>, this)->Iterations(1)->Unit(benchmark::kMicrosecond);

	wrapFast.SetOptions(Register("Fast1WordMatch.OptByCPU", &FullText::Fast1WordMatch, this));
	wrapFast.SetOptions(Register("Fast2WordsMatch.OptByCPU", &FullText::Fast2WordsMatch, this));
	wrapSlow.SetOptions(Register("Fast1PrefixMatch.OptByCPU", &FullText::Fast1PrefixMatch, this));
	wrapSlow.SetOptions(Register("Fast2PrefixMatch.OptByCPU", &FullText::Fast2PrefixMatch, this));
	wrapSlow.SetOptions(Register("Fast1SuffixMatch.OptByCPU", &FullText::Fast1SuffixMatch, this));
	wrapSlow.SetOptions(Register("Fast2SuffixMatch.OptByCPU", &FullText::Fast2SuffixMatch, this));
	wrapFast.SetOptions(Register("Fast1TypoWordMatch.OptByCPU", &FullText::Fast1TypoWordMatch, this));
	wrapFast.SetOptions(Register("Fast2TypoWordMatch.OptByCPU", &FullText::Fast2TypoWordMatch, this));
	wrapFast.SetOptions(Register("Fast1WordWithAreaHighDiversity.OptByCPU", &FullText::Fast1WordWithAreaHighDiversity, this));

	Register("BuildInsert.Incremental", &FullText::BuildInsertIncremental, this)
		->Iterations(id_seq_->Count())
		->Unit(benchmark::kMicrosecond);
	wrapFast.SetOptions(Register("Fast1WordMatch.Incremental", &FullText::Fast1WordMatch, this));
	wrapFast.SetOptions(Register("Fast2WordsMatch.Incremental", &FullText::Fast2WordsMatch, this));
	wrapSlow.SetOptions(Register("Fast1PrefixMatch.Incremental", &FullText::Fast1PrefixMatch, this));
	wrapSlow.SetOptions(Register("Fast2PrefixMatch.Incremental", &FullText::Fast2PrefixMatch, this));
	wrapSlow.SetOptions(Register("Fast1SuffixMatch.Incremental", &FullText::Fast1SuffixMatch, this));
	wrapSlow.SetOptions(Register("Fast2SuffixMatch.Incremental", &FullText::Fast2SuffixMatch, this));
	wrapFast.SetOptions(Register("Fast1TypoWordMatch.Incremental", &FullText::Fast1TypoWordMatch, this));
	wrapFast.SetOptions(Register("Fast2TypoWordMatch.Incremental", &FullText::Fast2TypoWordMatch, this));
	wrapFast.SetOptions(Register("Fast1WordWithAreaHighDiversity.Incremental", &FullText::Fast1WordWithAreaHighDiversity, this));

	// Heavy: rebuilds NS + background cleanup. Opt-in only:
	//   REINDEXER_FT_SUFFIX_CLEANUP_BENCH=1 ./ft_benchmarking --benchmark_filter='.*WithUpdatesAndCleanup.*'
	if (std::getenv("REINDEXER_FT_SUFFIX_CLEANUP_BENCH")) {
		Register("InitForSuffixUpdatesAndCleanup.OptByMem", &FullText::InitForSuffixUpdatesAndCleanup<Mem>, this)
			->Iterations(1)
			->Unit(benchmark::kMicrosecond);
		wrapSlow.SetOptions(
			Register("Fast2SuffixMatchWithUpdatesAndCleanup.OptByMem", &FullText::Fast2SuffixMatchWithUpdatesAndCleanup, this));
		Register("InitForSuffixUpdatesAndCleanup.OptByCPU", &FullText::InitForSuffixUpdatesAndCleanup<CPU>, this)
			->Iterations(1)
			->Unit(benchmark::kMicrosecond);
		wrapSlow.SetOptions(
			Register("Fast2SuffixMatchWithUpdatesAndCleanup.OptByCPU", &FullText::Fast2SuffixMatchWithUpdatesAndCleanup, this));
	}

	Register("InitForAlternatingUpdatesAndSelects.OptByMem", &FullText::InitForAlternatingUpdatesAndSelects<Mem>, this)
		->Iterations(1)
		->Unit(benchmark::kMicrosecond);
	wrapFast.SetOptions(Register("AlternatingUpdatesAndSelects.OptByMem", &FullText::AlternatingUpdatesAndSelects, this));
	wrapFast.SetOptions(
		Register("AlternatingUpdatesAndSelectsByComposite.OptByMem", &FullText::AlternatingUpdatesAndSelectsByComposite, this));
	wrapFast.SetOptions(Register("AlternatingUpdatesAndSelectsByCompositeByNotIndexFields.OptByMem",
								 &FullText::AlternatingUpdatesAndSelectsByCompositeByNotIndexFields, this));
	Register("InitForAlternatingUpdatesAndSelects.OptByCPU", &FullText::InitForAlternatingUpdatesAndSelects<CPU>, this)
		->Iterations(1)
		->Unit(benchmark::kMicrosecond);
	wrapFast.SetOptions(Register("AlternatingUpdatesAndSelects.OptByCPU", &FullText::AlternatingUpdatesAndSelects, this));
	wrapFast.SetOptions(
		Register("AlternatingUpdatesAndSelectsByComposite.OptByCPU", &FullText::AlternatingUpdatesAndSelectsByComposite, this));
	wrapFast.SetOptions(Register("AlternatingUpdatesAndSelectsByCompositeByNotIndexFields.OptByCPU",
								 &FullText::AlternatingUpdatesAndSelectsByCompositeByNotIndexFields, this));
	// NOLINTEND(*cplusplus.NewDeleteLeaks)
}

reindexer::Item FullText::MakeLowDiversityItem(int id) {
	auto createText = [this]() {
		const size_t wordCnt = RndInt(10, 25);
		reindexer::WrSerializer r;
		r.Reserve(wordCnt * 30);

		for (size_t i = 0; i < wordCnt; i++) {
			r << RndFrom(words2_);
			if (i < wordCnt - 1) {
				r << ' ';
			}
		}
		return std::string(r.Slice());
	};

	auto item = db_->NewItem(lowWordsDiversityNsDef_.name);
	item["id"] = id;
	item["description1"] = createText();
	item["description2"] = createText();
	return item;
}

reindexer::Item FullText::MakeShortSuffixPreselectItem(int id) {
	auto item = db_->NewItem(shortSuffixPreselectNsDef_.name);
	std::ignore = item.Unsafe(false);

	item["id"] = id;
	item["year"] = 2000 + (id % 50);
	item[kIndexTextPreselectName_] = MakeShortSuffixPreselectText(id);
	return item;
}

std::string FullText::MakeShortSuffixPreselectText(int id) {
	const int tokenId = id % 500;
	std::string text = MakeShortSuffixPreselectToken(tokenId, "на");
	text += ' ';
	text += MakeShortSuffixPreselectToken(tokenId, "ка");
	text += " общий текст";
	return text;
}

reindexer::Item FullText::MakeItem(benchmark::State&) {
	auto item = db_->NewItem(nsdef_.name);
	std::ignore = item.Unsafe(false);

	auto phrase = CreatePhrase();
	auto countries = GetRandomCountries();
	raw_data_sz_ += phrase.size();
	for (auto& c : countries) {
		raw_data_sz_ += c.size();
	}

	item["id"] = id_seq_->Next();
	item["description"] = phrase;
	item["year"] = RndInt(2000, 2049);
	item["countries"] = toArray<std::string>(countries);

	return item;
}

constexpr unsigned kMaxIterStepsMultiplier = 10;

void FullText::BuildInsertIncremental(State& state) {
	AllocsTracker allocsTracker(state, printFlags);
	size_t i = 0, mem = 0;

	dropNamespace(nsdef_.name, state);
	id_seq_->Reset();
	raw_data_sz_ = 0;

	auto err = BaseFixture::Initialize();
	if (!err.ok()) {
		state.SkipWithError(err.what());
		assertf(err.ok(), "{}", err.what());
	}

	constexpr int kMaxStepsCount = 50;
	const auto totalItems = state.max_iterations / kMaxIterStepsMultiplier;
	const auto itemsPerStep = totalItems / kMaxStepsCount + 1;
	assertrx(itemsPerStep > 2);

	auto execQuery = [&] {
		const auto q = Query(nsdef_.name).Where(kIndexTextName_, CondEq, RndWord1()).Limit(20);

		QueryResults qres;
		size_t memory = get_alloc_size();
		err = db_->Select(q, qres);
		if (!err.ok()) {
			state.SkipWithError(err.what());
			return;
		}
		mem += get_alloc_size() - memory;
	};

	assertrx(Words1Count());
	const auto itemsWithoutRebuild = size_t((state.max_iterations - state.max_iterations / kMaxIterStepsMultiplier));
	for (auto _ : state) {	// NOLINT(*deadcode.DeadStores)
		auto item = MakeItem(state);
		if (!item.Status().ok()) {
			state.SkipWithError(item.Status().what());
			assertf(item.Status().ok(), "{}", item.Status().what());
		}
		err = db_->Insert(nsdef_.name, item);
		if (!err.ok()) {
			state.SkipWithError(err.what());
			assertf(err.ok(), "{}", err.what());
		}

		if ((++i) >= itemsWithoutRebuild && i % itemsPerStep == 0) {
			execQuery();
		}
	}
	execQuery();
	double ratio = mem / double(raw_data_sz_);
	state.SetLabel("Commit ratio: " + std::to_string(ratio));
}

void FullText::Insert(State& state) {
	AllocsTracker allocsTracker(state, printFlags);
	for (auto _ : state) {	// NOLINT(*deadcode.DeadStores)
		auto item = MakeItem(state);
		if (!item.Status().ok()) {
			state.SkipWithError(item.Status().what());
			continue;
		}

		auto err = db_->Insert(nsdef_.name, item);
		if (!err.ok()) {
			state.SkipWithError(err.what());
		}
	}
}

void FullText::InsertWithIndexingCondition(State& state, std::string_view condition) {
	static constexpr std::string_view kNs = "FtIndexingConditionInsert";
	NamespaceDef nsDef{kNs, StorageOpts{}};
	nsDef.AddIndex("id", "hash", "int", IndexOpts{}.PK())
		.AddIndex("bucket", "hash", "int")
		.AddIndex(reindexer::IndexDef{"title", {"title"}, "text", "string", IndexOpts{}, 0, std::string{condition}});
	if (const auto err = db_->AddNamespace(nsDef); !err.ok()) {
		state.SkipWithError(err.what());
		return;
	}
	const auto nsGuard = reindexer::MakeScopeGuard([this, &state] { dropNamespace(kNs, state); });

	// Each case uses the same documents. Prepare them before timing starts at the benchmark loop.
	const int itemsCount = std::min(id_seq_->Count(), kIndexingConditionItems);
	std::vector<reindexer::Item> items;
	items.reserve(static_cast<size_t>(itemsCount));
	for (int id = 0; id < itemsCount; ++id) {
		auto item = db_->NewItem(kNs);
		if (!item.Status().ok()) {
			state.SkipWithError(item.Status().what());
			return;
		}
		item["id"] = id;
		item["bucket"] = id % 100;
		item["title"] = "document about full text search and conditional indexing number " + std::to_string(id);
		items.emplace_back(std::move(item));
	}

	// Measure Insert only; the deferred FT build on the first search is not included.
	AllocsTracker allocsTracker(state, printFlags);
	size_t nextItem = 0;
	for (auto _ : state) {	// NOLINT(*deadcode.DeadStores)
		if (const auto err = db_->Insert(kNs, items[nextItem++]); !err.ok()) {
			state.SkipWithError(err.what());
			break;
		}
	}
	state.SetItemsProcessed(state.iterations());
}

void FullText::BuildCommonIndexes(benchmark::State& state) {
	using namespace std::string_view_literals;
	AllocsTracker allocsTracker(state, printFlags);
	for (auto _ : state) {	// NOLINT(*deadcode.DeadStores)
		const auto q = Query(nsdef_.name).Where("year"sv, CondRange, {2010, 2016}).Limit(20).Sort("year"sv, SortOrder::Asc);
		std::this_thread::sleep_for(std::chrono::milliseconds(2000));

		QueryResults qres;
		auto err = db_->Select(q, qres);
		if (!err.ok()) {
			state.SkipWithError(err.what());
		}
	}
}

void FullText::BuildInsertLowDiversityNs(State& state) {
	AllocsTracker allocsTracker(state, printFlags);

	int idCounter = 0;
	for (auto _ : state) {	// NOLINT(*deadcode.DeadStores)
		auto item = MakeLowDiversityItem(idCounter);
		if (!item.Status().ok()) {
			state.SkipWithError(item.Status().what());
			continue;
		}

		auto err = db_->Insert(lowWordsDiversityNsDef_.name, item);
		if (!err.ok()) {
			state.SkipWithError(err.what());
		}
		idCounter++;
	}

	const auto q = Query(lowWordsDiversityNsDef_.name).Where(kLowDiversityIndexName_, CondEq, words2_.at(0)).Limit(1);
	QueryResults qres;
	auto err = db_->Select(q, qres);
	if (!err.ok()) {
		state.SkipWithError(err.what());
	}
}

void FullText::Fast3PhraseLowDiversity(State& state) {
	AllocsTracker allocsTracker(state, printFlags);
	size_t cnt = 0;
	for (auto _ : state) {	// NOLINT(*deadcode.DeadStores)
		Query q(lowWordsDiversityNsDef_.name);
		const std::string& w1 = RndFrom(words2_);
		const std::string& w2 = RndFrom(words2_);
		const std::string& w3 = RndFrom(words2_);
		std::string ftQuery;
		ftQuery.reserve(w1.size() + w2.size() + w3.size() + 32);
		ftQuery.append("'").append(w1).append(" ").append(w2).append("' ").append(w3);
		q.Where(kLowDiversityIndexName_, CondEq, std::move(ftQuery));
		QueryResults qres;

		auto err = db_->Select(q, qres);

		if (!err.ok()) {
			state.SkipWithError(err.what());
		}
		cnt += qres.Count();
	}

	state.SetLabel(FormatString("RPR: %.1f", cnt / double(state.iterations())));
}

void FullText::Fast3WordsLowDiversity(State& state) {
	AllocsTracker allocsTracker(state, printFlags);
	size_t cnt = 0;
	for (auto _ : state) {	// NOLINT(*deadcode.DeadStores)
		Query q(lowWordsDiversityNsDef_.name);
		const std::string& w1 = RndFrom(words2_);
		const std::string& w2 = RndFrom(words2_);
		const std::string& w3 = RndFrom(words2_);
		std::string ftQuery;
		ftQuery.reserve(w1.size() + w2.size() + w3.size() + 32);
		ftQuery.append("+").append(w1).append(" +").append(w2).append(" +").append(w3);
		q.Where(kLowDiversityIndexName_, CondEq, std::move(ftQuery));
		QueryResults qres;

		auto err = db_->Select(q, qres);

		if (!err.ok()) {
			state.SkipWithError(err.what());
		}
		cnt += qres.Count();
	}

	state.SetLabel(FormatString("RPR: %.1f", cnt / double(state.iterations())));
}

void FullText::Fast3WordsSynonymsLowDiversity(State& state) {
	AllocsTracker allocsTracker(state, printFlags);
	TurnOnSynonyms();
	size_t cnt = 0;
	for (auto _ : state) {	// NOLINT(*deadcode.DeadStores)
		Query q(lowWordsDiversityNsDef_.name);
		const std::string& w1 = RndFrom(words2_);
		const std::string& w2 = RndFrom(words2_);
		const std::string& w3 = RndFrom(words2_);
		std::string ftQuery;
		ftQuery.reserve(w1.size() + w2.size() + w3.size() + 32);
		ftQuery.append(w1).append(" +").append(w2).append(" ").append(w3);
		q.Where(kLowDiversityIndexName_, CondEq, std::move(ftQuery));
		QueryResults qres;

		auto err = db_->Select(q, qres);

		if (!err.ok()) {
			state.SkipWithError(err.what());
		}
		cnt += qres.Count();
	}

	TurnOffSynonyms();
	state.SetLabel(FormatString("RPR: %.1f", cnt / double(state.iterations())));
}

void FullText::Fast2PhraseLowDiversity(State& state) {
	AllocsTracker allocsTracker(state, printFlags);
	size_t cnt = 0;
	for (auto _ : state) {	// NOLINT(*deadcode.DeadStores)
		Query q(lowWordsDiversityNsDef_.name);
		const std::string& w1 = RndFrom(words2_);
		const std::string& w2 = RndFrom(words2_);
		std::string ftQuery;
		ftQuery.reserve(w1.size() + w2.size() + 32);
		ftQuery.append("'").append(w1).append(" ").append(w2).append("'~50");
		q.Where(kLowDiversityIndexName_, CondEq, std::move(ftQuery));
		QueryResults qres;

		auto err = db_->Select(q, qres);

		if (!err.ok()) {
			state.SkipWithError(err.what());
		}
		cnt += qres.Count();
	}

	state.SetLabel(FormatString("RPR: %.1f", cnt / double(state.iterations())));
}

void FullText::Fast2AndWordLowDiversity(State& state) {
	AllocsTracker allocsTracker(state, printFlags);
	size_t cnt = 0;
	for (auto _ : state) {	// NOLINT(*deadcode.DeadStores)
		Query q(lowWordsDiversityNsDef_.name);
		const std::string& w1 = RndFrom(words2_);
		const std::string& w2 = RndFrom(words2_);
		std::string ftQuery;
		ftQuery.reserve(w1.size() + w2.size() + 32);
		ftQuery.append("+").append(w1).append(" +").append(w2);
		q.Where(kLowDiversityIndexName_, CondEq, std::move(ftQuery));
		QueryResults qres;

		auto err = db_->Select(q, qres);

		if (!err.ok()) {
			state.SkipWithError(err.what());
		}
		cnt += qres.Count();
	}

	state.SetLabel(FormatString("RPR: %.1f", cnt / double(state.iterations())));
}

void FullText::Fast3PhraseWithAreasLowDiversity(State& state) {
	const auto hilightStr = fmt::format("{} = highlight(!,!)", kLowDiversityIndexName_);

	AllocsTracker allocsTracker(state, printFlags);
	size_t cnt = 0;
	for (auto _ : state) {	// NOLINT(*deadcode.DeadStores)
		Query q(lowWordsDiversityNsDef_.name);
		const std::string& w1 = RndFrom(words2_);
		const std::string& w2 = RndFrom(words2_);
		const std::string& w3 = RndFrom(words2_);
		std::string ftQuery;
		ftQuery.reserve(w1.size() + w2.size() + w3.size() + 32);
		ftQuery.append("'").append(w1).append(" ").append(w2).append("' ").append(w3);
		q.Where(kLowDiversityIndexName_, CondEq, std::move(ftQuery));
		q.AddFunction(hilightStr);
		QueryResults qres;
		auto err = db_->Select(q, qres);
		if (!err.ok()) {
			state.SkipWithError(err.what());
		}
		cnt += qres.Count();
	}

	state.SetLabel(FormatString("RPR: %.1f", cnt / double(state.iterations())));
}
void FullText::Fast1WordWithAreaHighDiversity(State& state) {
	const auto hilightStr = fmt::format("{} = highlight(!,!)", kIndexTextName_);

	AllocsTracker allocsTracker(state, printFlags);
	size_t cnt = 0;
	for (auto _ : state) {	// NOLINT(*deadcode.DeadStores)
		Query q(nsdef_.name);
		const std::string& word = RndWord1();
		q.Where(kIndexTextName_, CondEq, word);
		q.AddFunction(hilightStr);
		QueryResults qres;
		auto err = db_->Select(q, qres);
		if (!err.ok()) {
			state.SkipWithError(err.what());
		}
		cnt += qres.Count();
	}

	state.SetLabel(FormatString("RPR: %.1f", cnt / double(state.iterations())));
}
void FullText::Fast3WordsWithAreasLowDiversity(State& state) {
	const auto hilightStr = fmt::format("{} = highlight(!,!)", kLowDiversityIndexName_);

	AllocsTracker allocsTracker(state, printFlags);
	size_t cnt = 0;
	for (auto _ : state) {	// NOLINT(*deadcode.DeadStores)
		Query q(lowWordsDiversityNsDef_.name);
		const std::string& w1 = RndFrom(words2_);
		const std::string& w2 = RndFrom(words2_);
		const std::string& w3 = RndFrom(words2_);
		std::string ftQuery;
		ftQuery.reserve(w1.size() + w2.size() + w3.size() + 32);
		ftQuery.append(w1).append(" ").append(w2).append(" ").append(w3);
		q.Where(kLowDiversityIndexName_, CondEq, std::move(ftQuery));
		q.AddFunction(hilightStr);
		QueryResults qres;
		auto err = db_->Select(q, qres);
		if (!err.ok()) {
			state.SkipWithError(err.what());
		}
		cnt += qres.Count();
	}

	state.SetLabel(FormatString("RPR: %.1f", cnt / double(state.iterations())));
}

void FullText::BuildFastTextIndex(benchmark::State& state) {
	AllocsTracker allocsTracker(state, printFlags);
	size_t mem = 0;
	for (auto _ : state) {	// NOLINT(*deadcode.DeadStores)
		const auto q = Query(nsdef_.name).Where(kIndexTextName_, CondEq, RndWord1()).Limit(20);

		QueryResults qres;

		mem = get_alloc_size();
		auto err = db_->Select(q, qres);
		mem = get_alloc_size() - mem;

		if (!err.ok()) {
			state.SkipWithError(err.what());
		}
	}
	double ratio = mem / double(raw_data_sz_);
	state.SetLabel("Commit ratio: " + std::to_string(ratio));
}

void FullText::Fast1WordMatch(benchmark::State& state) {
	AllocsTracker allocsTracker(state, printFlags);
	TIMETRACKER("Fast1WordMatch.gist");
	size_t cnt = 0;
	for (auto _ : state) {	// NOLINT(*deadcode.DeadStores)

		TIMEMEASURE();
		const auto q = Query(nsdef_.name).Where(kIndexTextName_, CondEq, RndWord1());

		QueryResults qres;

		auto err = db_->Select(q, qres);
		if (!err.ok()) {
			state.SkipWithError(err.what());
		}
		cnt += qres.Count();
	}
	state.SetLabel(FormatString("RPR: %.1f", cnt / double(state.iterations())));
}

void FullText::Fast2WordsMatch(benchmark::State& state) {
	AllocsTracker allocsTracker(state, printFlags);
	TIMETRACKER("Fast2WordsMatch.gist");
	size_t cnt = 0;
	for (auto _ : state) {	// NOLINT(*deadcode.DeadStores)
		TIMEMEASURE();
		auto q = Query(nsdef_.name).Where(kIndexTextName_, CondEq, RndWord1() + ' ' + RndWord1());
		QueryResults qres;
		auto err = db_->Select(q, qres);
		if (!err.ok()) {
			state.SkipWithError(err.what());
		}
		cnt += qres.Count();
	}

	state.SetLabel(FormatString("RPR: %.1f", cnt / double(state.iterations())));
}

void FullText::Fast1PrefixMatch(benchmark::State& state) {
	AllocsTracker allocsTracker(state, printFlags);
	TIMETRACKER("Fast1PrefixMatch.gist");
	size_t cnt = 0;
	for (auto _ : state) {	// NOLINT(*deadcode.DeadStores)
		TIMEMEASURE();
		const auto q = Query(nsdef_.name).Where(kIndexTextName_, CondEq, MakePrefixWord());

		QueryResults qres;
		auto err = db_->Select(q, qres);
		if (!err.ok()) {
			state.SkipWithError(err.what());
		}
		cnt += qres.Count();
	}
	state.SetLabel(FormatString("RPR: %.1f", cnt / double(state.iterations())));
}

void FullText::Fast2PrefixMatch(benchmark::State& state) {
	AllocsTracker allocsTracker(state, printFlags);
	TIMETRACKER("Fast2PrefixMatch.gist");
	size_t cnt = 0;
	for (auto _ : state) {	// NOLINT(*deadcode.DeadStores)
		TIMEMEASURE();
		const auto q = Query(nsdef_.name).Where(kIndexTextName_, CondEq, MakePrefixWord().append(" ").append(MakePrefixWord()));

		QueryResults qres;
		auto err = db_->Select(q, qres);
		if (!err.ok()) {
			state.SkipWithError(err.what());
		}
		cnt += qres.Count();
	}
	state.SetLabel(FormatString("RPR: %.1f", cnt / double(state.iterations())));
}

void FullText::Fast1SuffixMatch(benchmark::State& state) {
	AllocsTracker allocsTracker(state, printFlags);
	TIMETRACKER("Fast1SuffixMatch.gist");
	size_t cnt = 0;
	for (auto _ : state) {	// NOLINT(*deadcode.DeadStores)
		TIMEMEASURE();
		const auto q = Query(nsdef_.name).Where(kIndexTextName_, CondEq, MakeSuffixWord());
		QueryResults qres;
		auto err = db_->Select(q, qres);
		if (!err.ok()) {
			state.SkipWithError(err.what());
		}
		cnt += qres.Count();
	}
	state.SetLabel(FormatString("RPR: %.1f", cnt / double(state.iterations())));
}

void FullText::Fast2SuffixMatch(benchmark::State& state) {
	AllocsTracker allocsTracker(state, printFlags);
	TIMETRACKER("Fast2SuffixMatch.gist");
	size_t cnt = 0;
	for (auto _ : state) {	// NOLINT(*deadcode.DeadStores)
		TIMEMEASURE();
		const auto q = Query(nsdef_.name).Where(kIndexTextName_, CondEq, MakeSuffixWord().append(" ").append(MakeSuffixWord()));

		QueryResults qres;
		auto err = db_->Select(q, qres);
		if (!err.ok()) {
			state.SkipWithError(err.what());
		}
		cnt += qres.Count();
	}
	state.SetLabel(FormatString("RPR: %.1f", cnt / double(state.iterations())));
}

template <reindexer::FTConfig::Optimization opt>
void FullText::InitForSuffixUpdatesAndCleanup(State& state) {
	dropNamespace(suffixCleanupNs_, state);

	reindexer::FTConfig ftCfg(1);
	ftCfg.optimization = opt;
	ftCfg.deletedDocsOptimizationThreshold = 0.0;
	const auto it = std::find_if(suffixCleanupNsDef_.indexes.begin(), suffixCleanupNsDef_.indexes.end(),
								 [this](const auto& idx) { return idx.Name() == kIndexTextName_; });
	assertrx(it != suffixCleanupNsDef_.indexes.end());
	auto opts = it->Opts();
	std::ignore = opts.SetConfig(IndexCompositeFastFT, ftCfg.GetJSON({}));
	it->SetOpts(std::move(opts));

	auto err = db_->AddNamespace(suffixCleanupNsDef_);
	if (!err.ok()) {
		state.SkipWithError(err.what());
		return;
	}

	const size_t docsCount = static_cast<size_t>(id_seq_->Count());
	for (size_t i = 0; i < docsCount; ++i) {
		auto item = db_->NewItem(suffixCleanupNs_);
		if (!item.Status().ok()) {
			state.SkipWithError(item.Status().what());
			return;
		}
		std::ignore = item.Unsafe(false);
		item["id"] = static_cast<int>(i + 1);
		item["description"] = CreatePhrase();
		item["year"] = RndInt(2000, 2049);
		item["countries"] = toArray<std::string>(GetRandomCountries());
		err = db_->Insert(suffixCleanupNs_, item);
		if (!err.ok()) {
			state.SkipWithError(err.what());
			return;
		}
	}

	Query warmup(suffixCleanupNs_);
	warmup.Where(kIndexTextName_, CondEq, MakeSuffixWord().append(" ").append(MakeSuffixWord()));
	QueryResults qres;
	err = db_->Select(warmup, qres);
	if (!err.ok()) {
		state.SkipWithError(err.what());
		return;
	}

	setNamespaceOptimizationConfig(suffixCleanupNs_, 1, 4, state);
}

void FullText::Fast2SuffixMatchWithUpdatesAndCleanup(benchmark::State& state) {
	AllocsTracker allocsTracker(state, printFlags);
	TIMETRACKER("Fast2SuffixMatchWithUpdatesAndCleanup.gist");
	size_t cnt = 0;
	const size_t updatesPerIteration = std::max<size_t>(1, id_seq_->Count() / 100);
	for (auto _ : state) {	// NOLINT(*deadcode.DeadStores)
		state.PauseTiming();
		reindexer::Error err;
		for (size_t i = 0; i < updatesPerIteration; ++i) {
			auto item = db_->NewItem(suffixCleanupNs_);
			std::ignore = item.Unsafe(false);
			if (!item.Status().ok()) {
				state.SkipWithError(item.Status().what());
				return;
			}
			item["id"] = RndInt(1, static_cast<int>(id_seq_->Count()));
			item["description"] = CreatePhrase();
			item["year"] = RndInt(2000, 2049);
			item["countries"] = toArray<std::string>(GetRandomCountries());
			err = db_->Update(suffixCleanupNs_, item);
			if (!err.ok()) {
				state.SkipWithError(err.what());
				return;
			}
		}
		std::this_thread::sleep_for(std::chrono::milliseconds(2));
		state.ResumeTiming();

		TIMEMEASURE();
		Query q(suffixCleanupNs_);
		q.Where(kIndexTextName_, CondEq, MakeSuffixWord().append(" ").append(MakeSuffixWord()));
		QueryResults qres;
		err = db_->Select(q, qres);
		if (!err.ok()) {
			state.SkipWithError(err.what());
			return;
		}
		cnt += qres.Count();
	}
	state.SetLabel(FormatString("RPR: %.1f", cnt / double(state.iterations())));
}

void FullText::ApplyShortSuffixPreselectFilter(Query& q, ShortSuffixPreselectProfile profile) const {
	switch (profile) {
		case ShortSuffixPreselectProfile::Zero:
			q.Where("year", CondEq, 1999);
			break;
		case ShortSuffixPreselectProfile::Tiny:
			q.Where("year", CondEq, 2000);
			break;
		case ShortSuffixPreselectProfile::Small:
			q.Where("year", CondRange, {2000, 2004});
			break;
		case ShortSuffixPreselectProfile::Medium:
			q.Where("year", CondRange, {2000, 2011});
			break;
		case ShortSuffixPreselectProfile::Half:
			q.Where("year", CondRange, {2000, 2024});
			break;
		case ShortSuffixPreselectProfile::Full:
			q.Where("year", CondRange, {2000, 2049});
			break;
	}
}

void FullText::ShortSuffixPreselect(benchmark::State& state, unsigned terms, ShortSuffixPreselectProfile profile) {
	const std::string dsl = terms == 1 ? std::string(kShortSuffixPreselectTerm1)
									   : std::string(kShortSuffixPreselectTerm1).append(" ").append(kShortSuffixPreselectTerm2);
	auto makeQuery = [&] {
		Query q(shortSuffixPreselectNsDef_.name);
		ApplyShortSuffixPreselectFilter(q, profile);
		q.Where(kIndexTextPreselectName_, CondEq, dsl).Limit(20);
		return q;
	};
	{
		QueryResults qres;
		auto err = db_->Select(makeQuery(), qres);
		if (!err.ok()) {
			state.SkipWithError(err.what());
			return;
		}
		if (profile == ShortSuffixPreselectProfile::Zero) {
			if (qres.Count() != 0) {
				state.SkipWithError("zero preselect benchmark unexpectedly returned results");
				return;
			}
		} else if (qres.Count() == 0) {
			state.SkipWithError("short suffix preselect benchmark returned no results");
			return;
		}
	}
	AllocsTracker allocsTracker(state, printFlags);
	TIMETRACKER("ShortSuffixPreselect.gist");
	size_t cnt = 0;
	for (auto _ : state) {	// NOLINT(*deadcode.DeadStores)
		TIMEMEASURE();
		QueryResults qres;
		auto err = db_->Select(makeQuery(), qres);
		if (!err.ok()) {
			state.SkipWithError(err.what());
		}
		cnt += qres.Count();
	}
	state.SetLabel(FormatString("RPR: %.1f", cnt / double(state.iterations())));
}

void FullText::Fast1TypoWordMatch(benchmark::State& state) {
	AllocsTracker allocsTracker(state, printFlags);
	TIMETRACKER("Fast1TypoWordMatch.gist");
	size_t cnt = 0;
	for (auto _ : state) {	// NOLINT(*deadcode.DeadStores)
		TIMEMEASURE();
		const auto q = Query(nsdef_.name).Where(kIndexTextName_, CondEq, MakeTypoWord());

		QueryResults qres;
		auto err = db_->Select(q, qres);
		if (!err.ok()) {
			state.SkipWithError(err.what());
		}
		cnt += qres.Count();
	}
	state.SetLabel(FormatString("RPR: %.1f", cnt / double(state.iterations())));
}

void FullText::Fast2TypoWordMatch(benchmark::State& state) {
	AllocsTracker allocsTracker(state, printFlags);
	TIMETRACKER("Fast2TypoWordMatch.gist");
	size_t cnt = 0;
	for (auto _ : state) {	// NOLINT(*deadcode.DeadStores)
		TIMEMEASURE();
		const auto q = Query(nsdef_.name).Where(kIndexTextName_, CondEq, MakeTypoWord().append(" ").append(MakeTypoWord()));

		QueryResults qres;
		auto err = db_->Select(q, qres);
		if (!err.ok()) {
			state.SkipWithError(err.what());
		}
		cnt += qres.Count();
	}
	state.SetLabel(FormatString("RPR: %.1f", cnt / double(state.iterations())));
}

std::vector<std::string> FullText::GetRandomCountries(size_t cnt) {
	std::vector<std::string> result;
	result.reserve(cnt);
	for (auto i = cnt; i > 0; --i) {
		result.emplace_back(RndFrom(countries_));
	}
	return result;
}

template <reindexer::FTConfig::Optimization opt>
void FullText::InitForAlternatingUpdatesAndSelects(State& state) {
#ifdef REINDEX_WITH_TSAN
	constexpr int kNsSize = 10'000;
#else
	constexpr int kNsSize = 100'000;
#endif
	static reindexer::FTConfig ftCfg(1);
	ftCfg.optimization = opt;
	const auto ftIndexOpts = IndexOpts().SetConfig(IndexFastFT, ftCfg.GetJSON({}));
	AllocsTracker allocsTracker(state, printFlags);

	dropNamespace(alternatingNs_, state);
	for (auto _ : state) {	// NOLINT(*deadcode.DeadStores)
		NamespaceDef nsDef{alternatingNs_};
		nsDef.AddIndex("id", "hash", "int", IndexOpts().PK())
			.AddIndex("search1", "text", "string", ftIndexOpts)
			.AddIndex("search2", "text", "string", ftIndexOpts)
			.AddIndex("rand", "hash", "int", IndexOpts())
			.AddIndex("search_comp", {"search1", "search2"}, "text", "composite", ftIndexOpts)
			.AddIndex("search_comp_not_index_fields", {"field1", "field2"}, "text", "composite", ftIndexOpts);
		auto err = db_->AddNamespace(nsDef);
		if (!err.ok()) {
			state.SkipWithError(err.what());
			assertf(err.ok(), "{}", err.what());
		}
		values_.clear();
		values_.reserve(kNsSize);
		reindexer::WrSerializer ser;
		for (int i = 0; i < kNsSize; ++i) {
			values_.emplace_back(RandString(), RandString(), RandString(), RandString());
			ser.Reset();
			reindexer::JsonBuilder bld(ser);
			bld.Put("id", i);
			bld.Put("search1", values_.back().search1);
			bld.Put("search2", values_.back().search2);
			bld.Put("field1", values_.back().field1);
			bld.Put("field2", values_.back().field2);
			bld.Put("rand", rand());
			bld.End();
			auto item = db_->NewItem(alternatingNs_);
			if (!item.Status().ok()) {
				state.SkipWithError(item.Status().what());
				continue;
			}
			err = item.FromJSON(ser.Slice());
			if (!err.ok()) {
				state.SkipWithError(err.what());
				continue;
			}
			err = db_->Insert(alternatingNs_, item);
			if (!err.ok()) {
				state.SkipWithError(err.what());
			}
		}
	}

	// Init index build
	assert(!values_.empty());
	const Query q1 = Query(alternatingNs_).Where("search1", CondEq, RndFrom(values_).search1);
	QueryResults qres;
	auto err = db_->Select(q1, qres);
	if (!err.ok()) {
		state.SkipWithError(err.what());
	}

	const auto& rndValue1 = RndFrom(values_);
	const Query q2 = Query(alternatingNs_).Where("search_comp", CondEq, rndValue1.search1 + ' ' + rndValue1.search2);
	qres.Clear();
	err = db_->Select(q2, qres);
	if (!err.ok()) {
		state.SkipWithError(err.what());
	}

	const auto& rndValue2 = RndFrom(values_);
	const Query q3 = Query(alternatingNs_).Where("search_comp_not_index_fields", CondEq, rndValue2.field1 + ' ' + rndValue2.field2);
	qres.Clear();
	err = db_->Select(q3, qres);
	if (!err.ok()) {
		state.SkipWithError(err.what());
	}
}

void FullText::updateAlternatingNs(reindexer::WrSerializer& ser, benchmark::State& state) {
	using namespace std::string_literals;
	assert(!values_.empty());
	// Query UPDATE rewrites -tuple; full string-ref audit over 100k items dominates this fixture under ASAN/stdlib_debug.
	const auto disableStringRefsChecksGrd = reindexer::debug::DisableStringRefsChecks();
	const int i = RndIndexOf(values_);
	ser.Reset();
	reindexer::JsonBuilder bld(ser);
	bld.Put("id", i);
	bld.Put("search1", values_[i].search1);
	bld.Put("search2", values_[i].search2);
	bld.Put("field1", values_[i].field1);
	bld.Put("field2", values_[i].field2);
	bld.Put("rand", rand());
	bld.End();
	auto item = db_->NewItem(alternatingNs_);
	std::ignore = item.Unsafe(false);
	if (!item.Status().ok()) {
		state.SkipWithError(item.Status().what());
		return;
	}
	auto err = item.FromJSON(ser.Slice());
	if (!err.ok()) {
		state.SkipWithError(err.what());
		return;
	}
	err = db_->Update(alternatingNs_, item);
	if (!err.ok()) {
		state.SkipWithError(err.what());
	}

	const std::string sql = fmt::format("UPDATE {} SET rand = {} WHERE id = {}", alternatingNs_, rand(), RndIndexOf(values_));
	QueryResults qres;
	err = db_->ExecSQL(sql, qres);
	if (!err.ok()) {
		state.SkipWithError(err.what());
	}
}

void FullText::AlternatingUpdatesAndSelects(benchmark::State& state) {
	assert(!values_.empty());
	reindexer::WrSerializer ser;
	AllocsTracker allocsTracker(state, printFlags);
	for (auto _ : state) {	// NOLINT(*deadcode.DeadStores)
		state.PauseTiming();
		updateAlternatingNs(ser, state);
		const Query q = Query(alternatingNs_).Where("search1", CondEq, RndFrom(values_).search1);
		QueryResults qres;
		state.ResumeTiming();
		const auto err = db_->Select(q, qres);
		if (!err.ok()) {
			state.SkipWithError(err.what());
		}
	}
}

void FullText::AlternatingUpdatesAndSelectsByComposite(benchmark::State& state) {
	assert(!values_.empty());
	reindexer::WrSerializer ser;
	AllocsTracker allocsTracker(state, printFlags);
	for (auto _ : state) {	// NOLINT(*deadcode.DeadStores)
		state.PauseTiming();
		updateAlternatingNs(ser, state);
		const auto& rndValue = RndFrom(values_);
		const Query q = Query(alternatingNs_).Where("search_comp", CondEq, rndValue.search1 + ' ' + rndValue.search2);
		QueryResults qres;
		state.ResumeTiming();
		const auto err = db_->Select(q, qres);
		if (!err.ok()) {
			state.SkipWithError(err.what());
		}
	}
}

void FullText::AlternatingUpdatesAndSelectsByCompositeByNotIndexFields(benchmark::State& state) {
	assert(!values_.empty());
	reindexer::WrSerializer ser;
	AllocsTracker allocsTracker(state, printFlags);
	for (auto _ : state) {	// NOLINT(*deadcode.DeadStores)
		state.PauseTiming();
		updateAlternatingNs(ser, state);
		const auto& rndValue = RndFrom(values_);
		Query q = Query(alternatingNs_).Where("search_comp_not_index_fields", CondEq, rndValue.field1 + ' ' + rndValue.field2);
		QueryResults qres;
		state.ResumeTiming();
		const auto err = db_->Select(q, qres);
		if (!err.ok()) {
			state.SkipWithError(err.what());
		}
	}
}

void FullText::setIndexConfig(NamespaceDef& nsDef, std::string_view indexName, const reindexer::FTConfig& ftCfg) {
	const auto it =
		std::find_if(nsDef.indexes.begin(), nsDef.indexes.end(), [indexName](const auto& idx) { return idx.Name() == indexName; });
	assertrx(it != nsDef.indexes.end());
	auto opts = it->Opts();
	std::ignore = opts.SetConfig(IndexFastFT, ftCfg.GetJSON({}));
	it->SetOpts(std::move(opts));
	const auto err = db_->UpdateIndex(nsDef.name, *it);
	(void)err;
	assertf(err.ok(), "err: {}", err.what());
}

void FullText::setNamespaceOptimizationConfig(std::string_view nsName, int optimizationTimeoutMs, int optimizationSortWorkers,
											  benchmark::State& state) {
	reindexer::WrSerializer ser;
	reindexer::JsonBuilder jb(ser);

	jb.Put("type", "namespaces");
	auto nsArray = jb.Array("namespaces");
	auto ns = nsArray.Object();
	ns.Put("namespace", nsName);
	ns.Put("optimization_timeout_ms", optimizationTimeoutMs);
	ns.Put("optimization_sort_workers", optimizationSortWorkers);
	ns.End();
	nsArray.End();
	jb.End();

	auto item = db_->NewItem(reindexer::kConfigNamespace);
	if (!item.Status().ok()) {
		state.SkipWithError(item.Status().what());
		return;
	}
	auto err = item.FromJSON(ser.Slice());
	if (!err.ok()) {
		state.SkipWithError(err.what());
		return;
	}
	err = db_->Upsert(reindexer::kConfigNamespace, item);
	if (!err.ok()) {
		state.SkipWithError(err.what());
	}
}

void FullText::dropNamespace(std::string_view name, benchmark::State& state) {
	auto err = db_->DropNamespace(name);
	if (!err.ok() && err.code() != errNotFound) {
		state.SkipWithError(err.what());
		assertf(err.ok(), "{}", err.what());
	}
}

}  // namespace reindexer_benchmarks
