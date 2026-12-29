#pragma once

#include <algorithm>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include "core/ft/config/ftconfig.h"
#include "estl/h_vector.h"
#include "tools/rhashset.h"
#include "tools/stringstools.h"

namespace reindexer {

constexpr static uint64_t kMaxSynonymSize = 64;

class [[nodiscard]] GroupOfSynonyms {
public:
	std::vector<std::vector<std::u16string>> queryWords;
	std::vector<std::vector<std::u16string>> alternatives;
	size_t maxWordParts = 0;

	void Parse(const FTConfig::Synonym& synonym, const SplitOptions& splitOptions) {
		std::u16string buf;
		std::vector<std::u16string> parts;

		for (const auto& tok : synonym.tokens) {
			split(tok, buf, parts, splitOptions);
			assertrx(parts.size() <= kMaxSynonymSize);
			maxWordParts = std::max(maxWordParts, parts.size());
			queryWords.emplace_back(std::move(parts));
		}

		for (const auto& alt : synonym.alternatives) {
			split(alt, buf, parts, splitOptions);
			alternatives.emplace_back(std::move(parts));
		}
	}
};

class [[nodiscard]] Synonyms {
public:
	using Ptr = std::unique_ptr<Synonyms>;

	Synonyms() = default;

	void FindOne2OneSubstitutions(const std::u16string& word, h_vector<std::u16string, 5>& wordSubstitutions) {
		wordSubstitutions.resize(0);
		size_t groupsProcessed = 0;
		if (auto it = index_.find(word); it != index_.end()) {
			for (WordInfo& info : it->second) {
				if (info.groupIdx < groupsProcessed) {
					continue;
				}

				const auto& group = groups_[info.groupIdx];
				if (group.queryWords[info.groupQueryWordIdx].size() != 1) {
					continue;
				}

				for (const auto& alt : group.alternatives) {
					if (alt.size() == 1 && alt[0] != word) {
						wordSubstitutions.push_back(alt[0]);
					}
				}

				groupsProcessed = info.groupIdx + 1;
			}
		}
	}

	struct [[nodiscard]] Substitution {
		std::vector<std::u16string> substitutionWords;
		std::vector<size_t> positionsSubstituted;
		float proc = 0.0;

		Substitution() = default;
		Substitution(const std::vector<std::u16string>& words, const std::vector<size_t>& positions, float p)
			: substitutionWords(words), positionsSubstituted(positions), proc(p) {}

		void TransformPositions(const std::vector<size_t>& positionsMapping) {
			for (size_t& pos : positionsSubstituted) {
				pos = positionsMapping[pos];
			}
		}
	};

	template <typename VariantsType>
	void FindComplexSubstitutions(const std::vector<VariantsType>& queryWords, std::vector<Substitution>& substitutionsFound) {
		if (groups_.empty() || queryWords.empty()) {
			return;
		}
		std::vector<std::pair<size_t, size_t>> substData;
		std::vector<bool> groupsFound;

		for (size_t wIdx = 0; wIdx < queryWords.size(); ++wIdx) {
			for (size_t vIdx = 0; vIdx < queryWords[wIdx].size(); ++vIdx) {
				const std::u16string& variantPattern = queryWords[wIdx][vIdx].pattern;
				const float variantProc = queryWords[wIdx][vIdx].proc;

				if (!queryWords[wIdx][vIdx].synonyms) {
					continue;
				}

				if (auto it = index_.find(variantPattern); it != index_.end()) {
					if (groupsFound.empty()) {
						substData.resize(groups_.size() * maxGroupSize);
						groupsFound.resize(groups_.size());
					}
					for (const WordInfo& wi : it->second) {
						const GroupOfSynonyms& group = groups_[wi.groupIdx];
						groupsFound[wi.groupIdx] = true;
						auto& data =
							substData[wi.groupIdx * maxGroupSize + wi.groupQueryWordIdx * group.maxWordParts + wi.groupQueryWordPos];
						if (data.first == 0 || variantProc >= queryWords[data.first - 1][data.second - 1].proc) {
							data = {wIdx + 1, vIdx + 1};
						}
					}
				}
			}
		}

		std::optional<RSet<std::u16string_view>> uniqueQueryWords;
		const auto atLeastOneNewWord = [&](const std::vector<std::u16string>& words) {
			if (!uniqueQueryWords) {
				auto& uniqueWords = uniqueQueryWords.emplace();
				for (const auto& variants : queryWords) {
					for (const auto& variant : variants) {
						uniqueWords.insert(variant.pattern);
					}
				}
			}
			return std::any_of(words.begin(), words.end(), [&](const auto& word) { return !uniqueQueryWords->count(word); });
		};
		for (size_t gIdx = 0; gIdx < groupsFound.size(); ++gIdx) {
			if (!groupsFound[gIdx]) {
				continue;
			}

			const GroupOfSynonyms& group = groups_[gIdx];
			float groupQueryProc = 0.0f;
			std::vector<size_t> groupQueryPositions;
			std::vector<size_t> positionsTmp;

			for (size_t wIdx = 0; wIdx < group.queryWords.size(); ++wIdx) {
				// NOLINTNEXTLINE(bugprone-use-after-move)
				positionsTmp.resize(0);
				float sumProc = 0.0f;

				for (size_t pos = 0; pos < group.queryWords[wIdx].size(); ++pos) {
					auto& data = substData[gIdx * maxGroupSize + wIdx * group.maxWordParts + pos];
					if (data.first > 0) {
						positionsTmp.emplace_back(data.first - 1);
						sumProc += queryWords[data.first - 1][data.second - 1].proc;
					} else {
						break;
					}
				}

				if (positionsTmp.size() == group.queryWords[wIdx].size() && sumProc > groupQueryProc) {
					groupQueryPositions = std::move(positionsTmp);
					groupQueryProc = sumProc;
				}
			}

			if (!groupQueryPositions.empty()) {
				for (const auto& alt : group.alternatives) {
					if ((groupQueryPositions.size() > 1 || alt.size() > 1) && atLeastOneNewWord(alt)) {
						substitutionsFound.emplace_back(alt, groupQueryPositions, groupQueryProc);
					}
				}
			}
		}
	}

	void SetConfig(FTConfig* cfg) {
		groups_.resize(0);
		index_.clear();
		maxGroupSize = 0;

		if (cfg->synonyms.empty()) {
			std::vector<GroupOfSynonyms>{}.swap(groups_);
			return;
		}

		groups_.reserve(cfg->synonyms.size());
		for (const auto& synonym : cfg->synonyms) {
			groups_.emplace_back();
			groups_.back().Parse(synonym, cfg->splitOptions);
		}

		indexateSubstitutions();
	}

	size_t heap_size() const noexcept {
		size_t res = groups_.capacity() * sizeof(GroupOfSynonyms);
		for (const auto& group : groups_) {
			res += group.queryWords.capacity() * sizeof(decltype(group.queryWords)::value_type);
			for (const auto& queryWord : group.queryWords) {
				res += queryWord.capacity() * sizeof(char16_t);
			}
			res += group.alternatives.capacity() * sizeof(decltype(group.alternatives)::value_type);
			for (const auto& alternative : group.alternatives) {
				res += alternative.capacity() * sizeof(char16_t);
			}
		}
		for (const auto& [word, infos] : index_) {
			res += HeapStringSize(word);
			res += infos.capacity() * sizeof(WordInfo);
		}
		return res;
	}

private:
	struct [[nodiscard]] WordInfo {
		size_t groupIdx = 0;
		size_t groupQueryWordIdx = 0;
		size_t groupQueryWordPos = 0;
	};

	std::vector<GroupOfSynonyms> groups_;
	RHashMap<std::u16string, std::vector<WordInfo>> index_;
	size_t maxGroupSize = 0;

	void indexateSubstitutions() {
		index_.clear();
		for (size_t gIdx = 0; gIdx < groups_.size(); ++gIdx) {
			const GroupOfSynonyms& group = groups_[gIdx];
			maxGroupSize = std::max(maxGroupSize, group.queryWords.size() * group.maxWordParts);
			for (size_t wIdx = 0; wIdx < group.queryWords.size(); ++wIdx) {
				const std::vector<std::u16string>& queryWords = group.queryWords[wIdx];
				for (size_t pos = 0; pos < queryWords.size(); ++pos) {
					index_[queryWords[pos]].emplace_back(WordInfo{.groupIdx = gIdx, .groupQueryWordIdx = wIdx, .groupQueryWordPos = pos});
				}
			}
		}
	}
};

}  // namespace reindexer
