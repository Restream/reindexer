#pragma once

#include <gtest/gtest.h>
#include <optional>
#include "core/id_type.h"
#include "core/item.h"
#include "core/keyvalue/condition_comparison.h"
#include "core/query/query_impl.h"

#if defined(__GNUC__) && !defined(__clang__) && (__GNUC__ >= 12) && defined(REINDEX_WITH_ASAN)
// regex header is broken in GCC 12+ with ASAN
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wmaybe-uninitialized"
#include <regex>
#pragma GCC diagnostic pop
#else  // REINDEX_WITH_ASAN
#include <regex>
#endif	// REINDEX_WITH_ASAN

#include "core/function/expression_ast.h"
#include "core/nsselecter/distincthelpers.h"
#include "core/nsselecter/joins/item_context.h"
#include "core/nsselecter/joins/items_processor_mock.h"
#include "core/nsselecter/joins/iterators.h"
#include "core/nsselecter/joins/results.h"
#include "core/query/expression/arithmetic_expression.h"
#include "core/queryresults/queryresults.h"
#include "core/reindexer.h"
#include "core/sorting/sortexpression.h"
#include "estl/fast_hash_set.h"
#include "gtests/tools.h"
#include "test_helpers.h"
#include "tools/float_comparison.h"
#include "tools/overflow.h"
#include "tools/timetools.h"

namespace reindexer_tests {

using Query = reindexer::Query;
using reindexer::Query;
using QueryImpl = reindexer::QueryImpl;

class [[nodiscard]] QueriesVerifier : public virtual ::testing::Test {
	struct [[nodiscard]] PkHash {
		size_t operator()(const std::vector<reindexer::VariantArray>& pk) const noexcept {
			size_t ret = pk.size();
			for (const auto& k : pk) {
				ret = ((ret * 127) ^ (ret >> 3)) ^ k.Hash();
			}
			return ret;
		}
	};

protected:
	struct [[nodiscard]] FieldData {
		std::string name;
		reindexer::KeyValueType type;
	};
	using IndexesData = reindexer::fast_hash_map<std::string, std::vector<FieldData>>;

	void Verify(const reindexer::QueryResults& qr, Query&& q, reindexer::Reindexer& rx) { Verify(qr.ToLocalQr(), std::move(q), rx); }
	void Verify(const reindexer::QueryResults& qr, Query& q, reindexer::Reindexer& rx) { Verify(qr.ToLocalQr(), Query(q), rx); }

	struct [[nodiscard]] DistinctData {
		DistinctData(std::vector<std::string> fn) : values(), fieldNames(std::move(fn)) {}
		reindexer::fast_hash_set<reindexer::DistinctHelpers::FieldsValue,
								 reindexer::DistinctHelpers::DistinctHasher<reindexer::DistinctHelpers::IsCompositeSupported::No>,
								 reindexer::DistinctHelpers::CompareVariantVector<reindexer::DistinctHelpers::IsCompositeSupported::No>,
								 reindexer::DistinctHelpers::LessDistinctVector<reindexer::DistinctHelpers::IsCompositeSupported::No>>
			values;
		std::vector<std::string> fieldNames;
	};
	struct [[nodiscard]] VectorLess {
		[[nodiscard]] bool operator()(const std::vector<reindexer::VariantArray>& lhs,
									  const std::vector<reindexer::VariantArray>& rhs) const {
			for (size_t i = 0, outterS = std::min(lhs.size(), rhs.size()); i < outterS; ++i) {
				for (size_t j = 0, innerS = std::min(lhs[i].size(), rhs[i].size()); j < innerS; ++j) {
					if (lhs[i][j] != rhs[i][j]) {
						return lhs[i][j] < rhs[i][j];
					}
				}
				if (lhs[i].size() != rhs[i].size()) {
					return lhs[i].size() < rhs[i].size();
				}
			}
			return lhs.size() < rhs.size();
		}
	};

	void ExecuteAndVerify(reindexer::ConstQueryImpl subQuery, reindexer::Reindexer& rx, reindexer::VariantArray& values) {
		reindexer::QueryResults qr;
		const auto err = rx.Select(*subQuery, qr);
		ASSERT_TRUE(err.ok()) << err.what();
		if (qr.GetAggregationResults().empty()) {
			ASSERT_FALSE(subQuery.SelectFilters().Fields().empty());
			const auto& indexesFields = indexesFields_[subQuery.NsName()];
			if (isIndexComposite(subQuery.SelectFilters().Fields()[0], indexesFields)) {
				const auto fields = getCompositeFields(subQuery.SelectFilters().Fields()[0], indexesFields);
				for (auto it : qr) {
					ASSERT_TRUE(it.Status().ok()) << it.Status().what();
					values.emplace_back(getValues(it.GetItem(), fields));
				}
			} else {
				for (auto it : qr) {
					ASSERT_TRUE(it.Status().ok()) << it.Status().what();
					values.emplace_back(it.GetItem()[subQuery.SelectFilters().Fields()[0]]);
				}
			}
		} else {
			auto v = qr.GetAggregationResults()[0].GetValue();
			ASSERT_TRUE(v.has_value());
			if (v) {
				values.emplace_back(*v);
			}
		}
	}

	void Verify(const reindexer::LocalQueryResults& qr, Query&& q, reindexer::Reindexer& rx) {
#if defined(REINDEX_WITH_ASAN) || defined(REINDEX_WITH_TSAN) || defined(RX_WITH_STDLIB_DEBUG)
		(void)qr;
		(void)q;
		(void)rx;
		return;
#else
		auto query = std::move(q);
		QueryImpl queryImpl = Impl(query);
		reindexer::fast_hash_set<std::vector<reindexer::VariantArray>, PkHash, std::equal_to<std::vector<reindexer::VariantArray>>,
								 VectorLess>
			pks;
		std::vector<DistinctData> distincts;
		distincts.reserve(queryImpl.Aggregations().size());
		for (unsigned int i = 0; i < queryImpl.Aggregations().size(); i++) {
			const reindexer::AggregateEntry& a = queryImpl.Aggregations()[i];
			if (a.Type() != AggDistinct) {
				continue;
			}
			distincts.emplace_back(std::move(getFieldsName(a.Fields(), indexesFields_[queryImpl.NsName()]).second));
		}
		QueryWatcher watcher{query};

		reindexer::VariantArray lastSortedColumnValues;
		lastSortedColumnValues.resize(queryImpl.GetSortingEntries().size());

		const auto applyConditionOnSubqueryRows = [&](size_t i, const reindexer::SubQueryEntry& sqe) {
			auto subQuery = queryImpl.SubQueries()[sqe.QueryIndex()];
			QueryImpl subQueryImpl = Impl(subQuery);
			if (sqe.Condition() == CondAny || sqe.Condition() == CondEmpty) {
				subQuery.Limit(1);
			}
			reindexer::QueryResults qr;
			const auto err = rx.Select(subQuery, qr);
			ASSERT_TRUE(err.ok()) << err.what();
			bool res = false;
			if (sqe.Condition() == CondAny || sqe.Condition() == CondEmpty) {
				res = ((qr.Count() != 0) == (sqe.Condition() == CondAny));
			} else if (qr.GetAggregationResults().empty() && sqe.Condition() == CondAllSet && sqe.Values().size() > 1) {
				assert(!subQueryImpl.SelectFilters().AllRegularFields());
				const auto& field = subQueryImpl.SelectFilters().Fields()[0];
				const auto& indexesFields = indexesFields_[subQueryImpl.NsName()];
				res = std::ranges::all_of(sqe.Values(), [&](const reindexer::Variant& v) {
					const reindexer::QueryEntry qe{field, CondEq, reindexer::VariantArray{v}};
					for (auto it : qr) {
						if (checkCondition(it.GetItem(), qe, indexesFields)) {
							return true;
						}
					}
					return false;
				});
			} else if (qr.GetAggregationResults().empty()) {
				assert(!subQueryImpl.SelectFilters().AllRegularFields());
				reindexer::QueryEntry qe{subQueryImpl.SelectFilters().Fields()[0], sqe.Condition(), reindexer::VariantArray(sqe.Values())};
				const auto& indexesFields = indexesFields_[subQueryImpl.NsName()];
				for (auto it : qr) {
					ASSERT_TRUE(it.Status().ok()) << it.Status().what();
					if (checkCondition(it.GetItem(), qe, indexesFields)) {
						res = true;
						break;
					}
				}
			} else {
				const auto aggRes = qr.GetAggregationResults()[0].GetValue();
				if (aggRes) {
					res = compareValue<BetweenFields::No>(reindexer::Variant(*aggRes), sqe.Condition(), sqe.Values(),
														  reindexer::CollateOpts(), reindexer::KeyValueType::Double{});
				}
			}
			if (res) {
				std::ignore = queryImpl.ReplaceQueryEntry<reindexer::AlwaysTrue>(i);
			} else {
				std::ignore = queryImpl.ReplaceQueryEntry<reindexer::AlwaysFalse>(i);
			}
		};
		for (size_t i = 0; i < queryImpl.Entries().Size(); ++i) {
			queryImpl.Entries().Visit(
				i,
				reindexer::Skip<reindexer::QueryEntry, reindexer::QueryEntriesBracket, reindexer::BetweenFieldsQueryEntry,
								reindexer::JoinQueryEntry, reindexer::AlwaysTrue, reindexer::AlwaysFalse, reindexer::KnnQueryEntry,
								reindexer::MultiDistinctQueryEntry, reindexer::QueryFunctionEntry, reindexer::QueryArithmeticEntry>{},
				[&](const reindexer::SubQueryEntry& sqe) {
					if (sqe.GetSubqueryType() == reindexer::SubQueryEntry::SubQueryType::Right) {
						reindexer::VariantArray values;
						ExecuteAndVerify(Impl(queryImpl.SubQueries()[sqe.QueryIndex()]), rx, values);
						expectSubqueryValuesCount(sqe.Condition(), values);
						if (!values.empty() && reindexer::QueryEntries::CheckIfSatisfyCondition(sqe.Values(), sqe.Condition(), values)) {
							std::ignore = queryImpl.ReplaceQueryEntry<reindexer::AlwaysTrue>(i);
						} else {
							std::ignore = queryImpl.ReplaceQueryEntry<reindexer::AlwaysFalse>(i);
						}
						return;
					}
					applyConditionOnSubqueryRows(i, sqe);
				},
				[&](const reindexer::SubQueryFieldEntry& sqe) {
					reindexer::VariantArray values;
					ExecuteAndVerify(Impl(queryImpl.SubQueries()[sqe.QueryIndex()]), rx, values);
					if (sqe.GetSubqueryType() == reindexer::SubQueryFieldEntry::SubQueryType::Left) {
						if (sqe.Condition() != CondRange) {
							expectSubqueryValuesCount(sqe.Condition(), values);
						}
						std::ignore = queryImpl.ReplaceQueryEntry<reindexer::QueryArithmeticEntry>(i, std::move(values), sqe.Condition(),
																								   std::string{sqe.FieldName()});
					} else {
						std::ignore =
							queryImpl.ReplaceQueryEntry<reindexer::QueryEntry>(i, sqe.FieldName(), sqe.Condition(), std::move(values));
					}
				},
				[&](const reindexer::SubQueryFunctionEntry& sqe) {
					if (const auto* now = std::get_if<reindexer::functions::Now>(&sqe.FunctionVariant())) {
						const auto nowNsec = reindexer::getTimeNow(reindexer::TimeUnit::nsec);
						reindexer::VariantArray nowValue{
							reindexer::Variant{reindexer::ConvertTime(nowNsec, reindexer::TimeUnit::nsec, now->Unit())}};
						if (sqe.GetSubqueryType() == reindexer::SubQueryFunctionEntry::SubQueryType::Left) {
							applyConditionOnSubqueryRows(i,
														 reindexer::SubQueryEntry{sqe.Condition(), sqe.QueryIndex(), std::move(nowValue)});
							return;
						}
						const CondType cond = sqe.Condition();
						if (cond != CondAllSet && cond != CondRange) {
							applyConditionOnSubqueryRows(
								i, reindexer::SubQueryEntry{mirroredCondition(cond), sqe.QueryIndex(), std::move(nowValue)});
							return;
						}
						reindexer::VariantArray values;
						ExecuteAndVerify(Impl(queryImpl.SubQueries()[sqe.QueryIndex()]), rx, values);
						expectSubqueryValuesCount(cond, values);
						if (!values.empty() && reindexer::QueryEntries::CheckIfSatisfyCondition(nowValue, cond, values)) {
							std::ignore = queryImpl.ReplaceQueryEntry<reindexer::AlwaysTrue>(i);
						} else {
							std::ignore = queryImpl.ReplaceQueryEntry<reindexer::AlwaysFalse>(i);
						}
						return;
					}
					reindexer::VariantArray values;
					ExecuteAndVerify(Impl(queryImpl.SubQueries()[sqe.QueryIndex()]), rx, values);
					expectSubqueryValuesCount(sqe.Condition(), values);
					std::ignore = queryImpl.ReplaceQueryEntry<reindexer::QueryFunctionEntry>(i, sqe.FunctionVariant(), sqe.Condition(),
																							 std::move(values));
				},
				[&](const reindexer::SubQueryArithmeticEntry& sqe) {
					CondType condition = sqe.Condition();
					if (sqe.GetSubqueryType() == reindexer::SubQueryArithmeticEntry::SubQueryType::Left) {
						condition = condition == CondAllSet ? CondSet : mirroredCondition(condition);
					}
					reindexer::VariantArray values;
					ExecuteAndVerify(Impl(queryImpl.SubQueries()[sqe.QueryIndex()]), rx, values);
					expectSubqueryValuesCount(condition, values);
					std::ignore = queryImpl.ReplaceQueryEntry<reindexer::QueryArithmeticEntry>(
						i, reindexer::expressions::ArithmeticExpression{sqe.Expression()}, condition, std::move(values));
				});
		}
		auto joinItemsProcessors = getJoinItemsProcessors(Impl(query));
		for (auto& js : joinItemsProcessors) {
			const reindexer::Error err = rx.Select(*js.JoinQuery(), js.QueryResults());
			ASSERT_TRUE(err.ok()) << err.what();
			Verify(js.QueryResults().ToLocalQr(), Query(static_cast<const Query&>(*js.JoinQuery())), rx);
		}
		const auto& indexesFields = indexesFields_[queryImpl.NsName()];
		// now() contract vs the engine:
		// The engine snapshots nsec once when building iterators and converts units from that value.
		// This verifier snapshots again here — after Select (and after re-selecting joins) — so the
		// two instants differ by SELECT duration (verifier is later, unless the clock jumps back).
		//
		// Safe to ExecuteAndVerify:
		//   - now() against now() in the same query (same snapshot on each side independently);
		//   - identities of that one snapshot (now(nsec)-now(nsec)==0, now(msec)-now(sec)*1000);
		//   - inequalities with slack >> SELECT time (now() > age, now() > 0).
		//
		// Will fail here while the engine was correct:
		//   - CondEq / tight CondRange against a literal or a stored wall-clock timestamp;
		//   - now() vs a field that holds "current" unix time.
		// Do not put those into CheckArithmeticQueries / ExecuteAndVerify.
		const int64_t nowNsec = reindexer::getTimeNow(reindexer::TimeUnit::nsec);
		for (size_t i = 0; i < qr.Count(); ++i) {
			reindexer::Item itemr(qr[i].GetItem(false));

			auto pk = getPk(itemr, queryImpl.NsName());
			EXPECT_TRUE(pks.insert(pk).second) << "Duplicated primary key: " + getPkString(pk);

			InsertedItemsByPk& insertedItemsByPk = insertedItems_[queryImpl.NsName()];
			auto itInsertedItem = insertedItemsByPk.find(pk);
			EXPECT_NE(itInsertedItem, insertedItemsByPk.end()) << "Item with such PK has not been inserted yet: " + getPkString(pk);
			if (itInsertedItem != insertedItemsByPk.end()) {
				reindexer::Item& insertedItem = itInsertedItem->second;
				if (queryImpl.SelectFilters().AllRegularFields()) {
					EXPECT_EQ(insertedItem.GetJSON(), itemr.GetJSON()) << "Items' jsons are different! pk: " << getPkString(pk) << std::endl
																	   << "expect json: " << insertedItem.GetJSON() << std::endl
																	   << "got json: " << itemr.GetJSON() << std::endl
																	   << "expect fields: " << PrintItem(insertedItem) << std::endl
																	   << "got fields: " << PrintItem(itemr) << std::endl
																	   << "explain: " << qr.GetExplainResults();
				}
			}

			auto joinedCtx = qr[i].GetJoinedContext();
			auto& joinedIt = joinedCtx.iterator;
			bool conditionsSatisfied = false;
			try {
				conditionsSatisfied = checkConditions(itemr, &joinedCtx, queryImpl.Entries().cbegin(), queryImpl.Entries().cend(),
													  joinItemsProcessors, indexesFields, nowNsec);
			} catch (const reindexer::Error& err) {
				EXPECT_TRUE(false) << "Item was selected, but condition evaluation failed: " << err.what() << std::endl
								   << itemr.GetJSON() << std::endl
								   << "query:" << query.GetSQL() << std::endl
								   << "explain: " << qr.GetExplainResults();
			}
			if (!conditionsSatisfied) {
				std::stringstream ss;
				ss << "Item doesn't match conditions: " << itemr.GetJSON() << std::endl;
				const auto joinedItemsCount{joinedIt.GetItemsCount()};
				if (joinedItemsCount > 0) {
					ss << "Joined:" << std::endl;
					for (auto fieldIt = joinedIt.Begin(); fieldIt != joinedIt.End(); ++fieldIt) {
						for (auto it : fieldIt.ToQueryResults(joinedCtx)) {
							ss << it.GetItem().GetJSON() << std::endl;
						}
					}
				}
				ss << "explain: " << qr.GetExplainResults();
				EXPECT_TRUE(conditionsSatisfied) << ss.str();
				TEST_COUT << query.GetSQL() << std::endl;
				printFailedQueryEntries(queryImpl.Entries(), joinItemsProcessors, queryImpl.SubQueries());
			}
			EXPECT_FALSE(checkDistincts(itemr, Impl(query), distincts, reindexer::Invert_False)) << "Distinction check failed";

			std::vector<reindexer::ComparationResult> cmpRes(queryImpl.GetSortingEntries().size());
			std::fill(cmpRes.begin(), cmpRes.end(), reindexer::ComparationResult::Lt);

			for (size_t j = 0; j < queryImpl.GetSortingEntries().size(); ++j) {
				const reindexer::SortingEntry& sortingEntry(queryImpl.GetSortingEntries()[j]);
				const auto sortExpr = reindexer::SortExpression::Parse(
					sortingEntry.expression, std::span<JoinItemsProcessorMock>{joinItemsProcessors.data(), joinItemsProcessors.size()});

				reindexer::Variant sortedValue;
				reindexer::CollateOpts collate;
				if (sortExpr.ByField()) {
					sortedValue = itemr[sortingEntry.expression];
					collate = indexesCollates[sortingEntry.expression];
				} else if (sortExpr.ByJoinedField()) {
					auto jItemItCtx = (qr.begin() + i).GetJoinedContext();
					auto& jItemIt = jItemItCtx.iterator;
					EXPECT_EQ(jItemIt.GetFieldsCount(), 1);
					const auto joinedItemsCount{jItemIt.GetItemsCount()};
					EXPECT_EQ(joinedItemsCount, 1);
					auto joinItem = jItemIt.Begin().ToQueryResults(jItemItCtx)[0].GetItem();
					const auto& joinedIndex = sortExpr.Get<reindexer::SortExprFuncs::JoinedIndex>(0);
					sortedValue = joinItem[joinedIndex.column];
				} else {
					sortedValue = reindexer::Variant{calculateSortExpression(sortExpr.cbegin(), sortExpr.cend(), itemr, qr)};
				}
				if (!lastSortedColumnValues[j].Type().Is<reindexer::KeyValueType::Null>()) {
					bool needToVerify = true;
					for (int k = j - 1; k >= 0; --k) {
						if (cmpRes[k] != reindexer::ComparationResult::Eq) {
							needToVerify = false;
							break;
						}
					}
					if (needToVerify) {
						if (j == 0 && !queryImpl.ForcedSortOrder().empty()) {
							const auto currValIt =
								std::find(queryImpl.ForcedSortOrder().cbegin(), queryImpl.ForcedSortOrder().cend(), sortedValue);
							const auto lastValIt = std::find(queryImpl.ForcedSortOrder().cbegin(), queryImpl.ForcedSortOrder().cend(),
															 lastSortedColumnValues[0]);
							if (lastValIt < currValIt) {
								cmpRes[0] = reindexer::ComparationResult::Lt;
							} else if (lastValIt > currValIt) {
								cmpRes[0] = reindexer::ComparationResult::Gt;
							} else if (lastValIt == queryImpl.ForcedSortOrder().cend()) {
								cmpRes[0] = lastSortedColumnValues[0]
												.RelaxCompare<reindexer::WithString::Yes, reindexer::NotComparable::Return,
															  reindexer::kDefaultNullsHandling>(sortedValue, collate);
							} else {
								cmpRes[0] = reindexer::ComparationResult::Eq;
							}
						} else {
							cmpRes[j] = lastSortedColumnValues[j]
											.RelaxCompare<reindexer::WithString::Yes, reindexer::NotComparable::Return,
														  reindexer::kDefaultNullsHandling>(sortedValue, collate);
						}
						bool sortOrderSatisfied = (sortingEntry.desc && (cmpRes[j] & reindexer::ComparationResult::Ge)) ||
												  (!sortingEntry.desc && (cmpRes[j] & reindexer::ComparationResult::Le)) ||
												  (cmpRes[j] == reindexer::ComparationResult::Eq);
						if (!sortOrderSatisfied) {
							EXPECT_TRUE(sortOrderSatisfied) << "\nSort order is incorrect for column: " << sortingEntry.expression;
							TEST_COUT << query.GetSQL() << std::endl;
							printFailedSortOrder(Impl(query), qr, i);
						}
					}
				}
				lastSortedColumnValues[j] = sortedValue;
			}
		}

		// Without LIMIT or aggregations, only OFFSET can exclude matching rows from the result.
		const bool hasAggregations = !queryImpl.Aggregations().empty();
		if (queryImpl.HasLimit() || (queryImpl.HasOffset() && hasAggregations)) {
			return;
		}

		size_t matches = qr.Count();
		for (auto& insertedItem : insertedItems_[queryImpl.NsName()]) {
			if (pks.find(insertedItem.first) != pks.end()) {
				continue;
			}
			bool conditionsSatisfied = false;
			try {
				conditionsSatisfied = checkConditions(insertedItem.second, nullptr, queryImpl.Entries().cbegin(),
													  queryImpl.Entries().cend(), joinItemsProcessors, indexesFields, nowNsec);
			} catch (const reindexer::Error& err) {
				// Engine does not treat eval errors as non-match: they abort SELECT.
				// After a successful Select, a throw here is a verifier/engine mismatch.
				EXPECT_TRUE(false) << "Condition evaluation failed for an item that was not selected: " << err.what() << std::endl
								   << insertedItem.second.GetJSON() << std::endl
								   << "query:" << query.GetSQL() << std::endl
								   << "explain: " << qr.GetExplainResults();
			}

			if (conditionsSatisfied) {
				if (!hasAggregations) {
					++matches;
					continue;
				}
				bool hasErr = checkDistincts(insertedItem.second, Impl(query), distincts, reindexer::Invert_True);
				EXPECT_FALSE(hasErr) << "Item match conditions (found " << qr.Count()
									 << " items), but not found: " << insertedItem.second.GetJSON() << std::endl
									 << "query:" << query.GetSQL() << std::endl
									 << "explain: " << qr.GetExplainResults() << std::endl;
			}
		}

		if (!hasAggregations) {
			const auto expectedCount = matches - std::min<size_t>(matches, queryImpl.Offset());
			EXPECT_EQ(qr.Count(), expectedCount) << query.GetSQL();
		}

		auto aggResults = qr.GetAggregationResults();
		if (queryImpl.HasCalcTotal()) {
			// calcTotal from version 3.0.2  also return total count in aggregations, so we have remove it from here for
			// clean compare aggresults with aggregations
			aggResults.pop_back();
		}

		EXPECT_EQ(aggResults.size(), queryImpl.Aggregations().size());

		if (aggResults.size() == queryImpl.Aggregations().size()) {
			for (size_t i = 0; i < aggResults.size(); ++i) {
				EXPECT_EQ(aggResults[i].GetType(), queryImpl.Aggregations()[i].Type()) << "i = " << i;
				EXPECT_EQ(aggResults[i].GetFields().size(), queryImpl.Aggregations()[i].Fields().size()) << "i = " << i;
				const auto& fields = aggResults[i].GetFields();
				if (fields.size() == queryImpl.Aggregations()[i].Fields().size()) {
					for (size_t j = 0; j < fields.size(); ++j) {
						EXPECT_EQ(fields[j], queryImpl.Aggregations()[i].Fields()[j]) << "i = " << i << ", j = " << j;
					}
				}
				EXPECT_LE(aggResults[i].GetFacets().size(), queryImpl.Aggregations()[i].Limit()) << "i = " << i;
			}
		}
#endif
	}

private:
	using InsertedItemsByPk = reindexer::fast_hash_map<std::vector<reindexer::VariantArray>, reindexer::Item, PkHash>;

protected:
	void saveItem(reindexer::Item&& item, const std::string& ns) {
		auto pk = getPk(item, ns);
		auto& ii = insertedItems_[ns];
		const auto it = ii.find(pk);
		if (it == ii.end()) {
			for (auto& p : pk) {
				p.EnsureHold();
			}
			[[maybe_unused]] const auto res = ii.emplace(std::move(pk), std::move(item));
			assertrx(res.second);
		} else {
			it->second = std::move(item);
		}
	}
	void deleteItem(reindexer::Item& item, const std::string& ns) {
		const auto pk = getPk(item, ns);
		auto& ii = insertedItems_[ns];
		const auto it = ii.find(pk);
		if (it != ii.end()) {
			ii.erase(it);
		}
	}

	void setPkFields(std::string ns, std::vector<std::string> fields) {
		[[maybe_unused]] const auto res = ns2pk_.emplace(std::move(ns), std::move(fields));
		assertrx(res.second);
	}

	void setPkFields(std::string ns, const std::vector<FieldData>& fields) {
		[[maybe_unused]] const auto res = ns2pk_.emplace(std::move(ns), std::vector<std::string>{});
		assertrx(res.second);
		for (const auto& f : fields) {
			res.first->second.push_back(f.name);
		}
	}

	void addIndexFields(const std::string& ns, const std::string& indexName, std::vector<FieldData> fields) {
		const bool success = indexesFields_[ns].emplace(indexName, std::move(fields)).second;
		ASSERT_TRUE(success) << ns << ' ' << indexName;
	}

	reindexer::fast_hash_map<std::string, reindexer::CollateOpts> indexesCollates;
	reindexer::fast_hash_map<std::string, InsertedItemsByPk> insertedItems_;

private:
	bool checkConditions(const reindexer::Item& item, reindexer::joins::JoinedItemContext* joined,
						 reindexer::QueryEntries::const_iterator it, reindexer::QueryEntries::const_iterator to,
						 std::span<const JoinItemsProcessorMock> joinItemsProcessors, const IndexesData& indexesFields, int64_t nowNsec) {
		bool result = true;
		for (; it != to; ++it) {
			OpType op = it->operation;
			if (op != OpOr && !result) {
				return false;
			}
			bool skip = false;
			bool iterationResult = it->Visit(
				[](const reindexer::concepts::OneOf<reindexer::SubQueryEntry, reindexer::SubQueryFieldEntry,
													reindexer::SubQueryFunctionEntry, reindexer::SubQueryArithmeticEntry,
													reindexer::KnnQueryEntry> auto&) -> bool { throw_as_assert; },
				[&](const reindexer::QueryEntriesBracket&) {
					if (op == OpOr && result && !containsJoins(it.cbegin(), it.cend())) {
						skip = true;
						return false;
					}
					return checkConditions(item, joined, it.cbegin(), it.cend(), joinItemsProcessors, indexesFields, nowNsec);
				},
				[&](const reindexer::QueryEntry& qe) {
					if ((op == OpOr && result) || qe.Distinct()) {
						skip = true;
						return false;
					}
					return checkCondition(item, qe, indexesFields);
				},
				[&](const reindexer::QueryFunctionEntry& qe) {
					if ((op == OpOr && result)) {
						skip = true;
						return false;
					}
					return checkCondition(item, qe, indexesFields, nowNsec);
				},
				[&](const reindexer::QueryArithmeticEntry& qe) {
					if (op == OpOr && result) {
						skip = true;
						return false;
					}
					return checkCondition(item, qe, indexesFields, nowNsec);
				},
				[&](const reindexer::JoinQueryEntry& jqe) {
					assertrx(jqe.joinIndex < joinItemsProcessors.size());
					if (joinItemsProcessors[jqe.joinIndex].Type() == OrInnerJoin) {
						assertrx(op != OpNot);
						op = OpOr;
					}
					const auto& js = joinItemsProcessors[jqe.joinIndex];
					const auto& rightIndexesFields = indexesFields_[js.RightNsName()];
					std::optional<reindexer::LocalQueryResults> joinedQR;
					if (joined) {
						joinedQR = joined->iterator.At(jqe.joinIndex).ToQueryResults(*joined);
					}
					return checkCondition(item, joinedQR, js, indexesFields, rightIndexesFields);
				},
				[&](const reindexer::BetweenFieldsQueryEntry& qe) {
					if (op == OpOr && result) {
						skip = true;
						return false;
					}
					return checkCondition(item, qe, indexesFields);
				},
				[](const reindexer::AlwaysFalse&) noexcept { return false; }, [](const reindexer::AlwaysTrue&) noexcept { return true; },
				[](const reindexer::MultiDistinctQueryEntry&) -> bool {
					assertrx(false);
					std::abort();
				});
			if (skip) {
				continue;
			}
			switch (op) {
				case OpNot:
					result = !iterationResult;
					break;
				case OpAnd:
					result = iterationResult;
					break;
				case OpOr:
					result = iterationResult || result;
					break;
			}
		}
		return result;
	}

	static std::pair<std::string, std::vector<std::string>> getFieldsName(const reindexer::h_vector<std::string, 1>& indexNames,
																		  const IndexesData& indexesFields) {
		std::pair<std::string, std::vector<std::string>> ret;
		for (const auto& indexName : indexNames) {
			if (const auto it = indexesFields.find(indexName); it == indexesFields.end()) {
				if (!ret.first.empty()) {
					ret.first += '+';
				}
				ret.first += indexName;
				ret.second.emplace_back(indexName);
			} else {
				EXPECT_FALSE(it->second.empty());
				assertrx(!it->second.empty());
				for (const auto& n : it->second) {
					if (!ret.first.empty()) {
						ret.first += '+';
					}
					ret.first += n.name;
					ret.second.emplace_back(n.name);
				}
			}
		}
		return ret;
	}

	static bool checkDistincts(reindexer::Item& item, reindexer::ConstQueryImpl query, std::vector<DistinctData>& distincts,
							   reindexer::Invert invert) {
		bool hasErr = false;
		std::vector<reindexer::DistinctHelpers::DataType> fieldValues;
		reindexer::DistinctHelpers::FieldsValue value;
		for (unsigned int i = 0; i < query.Aggregations().size(); i++) {
			const reindexer::AggregateEntry& a = query.Aggregations()[i];
			if (a.Type() != AggDistinct) {
				continue;
			}
			auto& values = distincts[i].values;
			fieldValues.clear();
			value.clear();
			size_t maxIndex = 0;
			for (const auto& v : distincts[i].fieldNames) {
				reindexer::VariantArray fieldValue = item[v];
				maxIndex = std::max(maxIndex, size_t(fieldValue.size()));
				fieldValues.emplace_back(fieldValue, reindexer::IsArray(fieldValue.IsArrayValue()));
			}
			if (maxIndex == 0) {
				return false;
			}
			bool isOneDistinct = false;
			bool isOneNotDistinct = false;
			for (unsigned int j = 0; j < maxIndex; j++) {
				value.clear();
				[[maybe_unused]] auto _ = reindexer::DistinctHelpers::GetMultiFieldValue(fieldValues, j, fieldValues.size(), value);
				const auto it = values.find(value);
				if (it == values.end()) {
					if (!invert) {
						values.insert(value);
						isOneDistinct = true;
					} else {
						isOneNotDistinct = true;
					}
				}
			}
			if (invert) {
				if (isOneNotDistinct) {
					EXPECT_TRUE(false) << "Distinct value";
					hasErr = true;
				}
			} else {
				if (!isOneDistinct) {
					EXPECT_TRUE(false) << "Not Distinct";
					hasErr = true;
				}
			}
		}
		return hasErr;
	}

	bool checkSingleJoinedItem(const reindexer::Item& leftItem, const reindexer::Item& rightItem,
							   const JoinItemsProcessorMock& joinItemsProcessor, const IndexesData& leftIndexesFields,
							   const IndexesData& rightIndexesFields) {
		bool result = true;
		const auto& joinQuery{joinItemsProcessor.JoinQuery()};
		const auto& joinEntries{joinQuery.JoinEntries()};
		assertrx(!joinEntries.empty());
		assertrx(joinEntries[0].Operation() != OpOr);
		for (const auto& je : joinEntries) {
			if (je.Operation() == OpOr) {
				if (result) {
					continue;
				}
			} else if (!result) {
				break;
			}
			const bool curResult = checkOnCondition(leftItem, rightItem, je.LeftFieldName(), je.RightFieldName(), je.Condition(),
													leftIndexesFields, rightIndexesFields);
			switch (je.Operation()) {
				case OpAnd:
					result = curResult;
					break;
				case OpNot:
					result = !curResult;
					break;
				case OpOr:
					result = result || curResult;
					break;
				default:
					assertrx(0);
			}
		}
		return result;
	}

	bool checkCondition(const reindexer::Item& item, const std::optional<reindexer::LocalQueryResults>& actuallyJoinedQr,
						const JoinItemsProcessorMock& joinItemsProcessor, const IndexesData& leftIndexesFields,
						const IndexesData& rightIndexesFields) {
		unsigned curOffset = 0;
		unsigned expectedJoinedCount = 0;
		bool matched = false;

		for (auto& it : joinItemsProcessor.QueryResults()) {
			const reindexer::Item rightItem = it.GetItem(false);
			if (checkSingleJoinedItem(item, rightItem, joinItemsProcessor, leftIndexesFields, rightIndexesFields)) {
				matched = true;
				++curOffset;
				if (!actuallyJoinedQr.has_value()) {
					break;
				}
				if (curOffset < joinItemsProcessor.Offset()) {
					break;
				}
				if (joinItemsProcessor.Limit() == 0) {
					break;
				}
				++expectedJoinedCount;
				if (expectedJoinedCount > actuallyJoinedQr->Count()) {
					EXPECT_LE(expectedJoinedCount, actuallyJoinedQr->Count()) << "Too few joined items";
					continue;
				}
				thread_local reindexer::WrSerializer expWser, actWser;
				expWser.Reset();
				actWser.Reset();
				auto err = (*actuallyJoinedQr)[expectedJoinedCount - 1].GetJSON(actWser, false);
				EXPECT_TRUE(err.ok()) << err.what();
				err = it.GetJSON(expWser, false);
				EXPECT_TRUE(err.ok()) << err.what();
				EXPECT_EQ(actWser.Slice(), expWser.Slice()) << "Actual joined content does not correspond to the expected item";
				if (expectedJoinedCount == joinItemsProcessor.Limit()) {
					break;
				}
			}
		}
		if (actuallyJoinedQr.has_value() && (expectedJoinedCount != actuallyJoinedQr->Count())) {
			EXPECT_EQ(expectedJoinedCount, actuallyJoinedQr->Count())
				<< "Unexpected joined items count for " << joinItemsProcessor.JoinQuery().RightNsName();
			return false;
		}
		return matched;
	}

	bool checkOnCondition(const reindexer::Item& leftItem, const reindexer::Item& rightItem, const std::string& leftIndexName,
						  const std::string& rightIndexName, CondType cond, const IndexesData& leftIndexesFields,
						  const IndexesData& rightIndexesFields) {
		const reindexer::CollateOpts& collate = indexesCollates[leftIndexName];
		// TODO Composite
		const std::string leftFieldName = getFieldsName({leftIndexName}, leftIndexesFields).second[0];
		const std::string rightFieldName = getFieldsName({rightIndexName}, rightIndexesFields).second[0];
		const reindexer::VariantArray lFieldValues = leftItem[leftFieldName];
		const reindexer::VariantArray rFieldValues = rightItem[rightFieldName];
		for (const reindexer::Variant& lFieldValue : lFieldValues) {
			if (compareValue<BetweenFields::Yes>(lFieldValue, cond, rFieldValues, collate, reindexer::KeyValueType::Undefined{})) {
				return true;
			}
		}
		return false;
	}

	bool checkCondition(const reindexer::Item& item, const reindexer::QueryEntry& qentry, const IndexesData& indexesFields) {
		EXPECT_GT(item.NumFields(), 0);
		if (isGeomConditions(qentry.Condition())) {
			return checkGeomConditions(item, qentry, indexesFields);
		}
		const reindexer::CollateOpts& collate = indexesCollates[qentry.FieldName()];

		if (isIndexComposite(qentry.FieldName(), indexesFields)) {
			return checkCompositeCondition(item, qentry, collate, indexesFields);
		} else {
			std::string fieldName;
			reindexer::KeyValueType fieldType = reindexer::KeyValueType::Undefined{};
			if (const auto it = indexesFields.find(qentry.FieldName()); it == indexesFields.end()) {
				fieldName = qentry.FieldName();
			} else {
				EXPECT_EQ(it->second.size(), 1);
				assertrx(!it->second.empty());
				fieldName = it->second[0].name;
				fieldType = it->second[0].type;
			}
			reindexer::VariantArray fieldValues = item[fieldName];
			switch (qentry.Condition()) {
				case CondEmpty:
					return fieldValues.size() == 0;
				case CondAny:
					return fieldValues.size() > 0;
				case CondAllSet:
					return checkAllSet<BetweenFields::No>(fieldValues, qentry.Values(), collate, fieldType);
				case CondEq:
				case CondLt:
				case CondLe:
				case CondGt:
				case CondGe:
				case CondRange:
				case CondSet:
				case CondLike:
				case CondDWithin:
					for (const reindexer::Variant& fieldValue : fieldValues) {
						if (compareValue<BetweenFields::No>(fieldValue, qentry.Condition(), qentry.Values(), collate, fieldType)) {
							return true;
						}
					}
					break;
				case CondKnn:
					assertrx(0);
			}
		}

		return false;
	}

	bool checkCondition(const reindexer::Item& item, const reindexer::QueryFunctionEntry& qentry, const IndexesData& indexesFields,
						int64_t nowNsec) {
		EXPECT_GT(item.NumFields(), 0);
		const auto type{qentry.Function().Type()};
		if (type == FunctionNow) {
			const auto& nowFn = std::get<reindexer::functions::Now>(qentry.FunctionVariant());
			const reindexer::VariantArray nowValues{
				reindexer::Variant{reindexer::ConvertTime(nowNsec, reindexer::TimeUnit::nsec, nowFn.Unit())}};
			if (qentry.HasComparisonField()) {
				return checkCondition(item, reindexer::QueryEntry{qentry.ComparisonField().FieldName(), qentry.Condition(), nowValues},
									  indexesFields);
			}
			return reindexer::QueryEntries::CheckIfSatisfyCondition(nowValues, qentry.Condition(), qentry.Values());
		}
		assertrx(0);
		abort();
		return false;
	}

	bool checkCondition(const reindexer::Item& item, const reindexer::QueryArithmeticEntry& qentry, const IndexesData& indexesFields,
						int64_t nowNsec) {
		reindexer::VariantArray left;
		switch (qentry.GetLeftKind()) {
			case reindexer::QueryArithmeticEntry::LeftKind::Field:
				left = evalArithmeticFieldValues(item, qentry.LeftField().FieldName(), indexesFields);
				break;
			case reindexer::QueryArithmeticEntry::LeftKind::Arithmetic:
				left = evalArithmeticExpr(qentry.LeftExpr(), item, indexesFields, nowNsec);
				break;
			case reindexer::QueryArithmeticEntry::LeftKind::Values:
				left = qentry.LeftValues();
				break;
		}
		if (qentry.GetRightKind() == reindexer::QueryArithmeticEntry::RightKind::Values) {
			if (left.empty()) {
				return false;
			}
			return reindexer::QueryEntries::CheckIfSatisfyCondition(left, qentry.Condition(), qentry.Values());
		}
		const reindexer::VariantArray right = (qentry.GetRightKind() == reindexer::QueryArithmeticEntry::RightKind::Field)
												  ? evalArithmeticFieldValues(item, qentry.RightField().FieldName(), indexesFields)
												  : evalArithmeticExpr(qentry.RightExpr(), item, indexesFields, nowNsec);
		if (left.empty() || right.empty()) {
			return false;
		}
		if (qentry.GetLeftKind() == reindexer::QueryArithmeticEntry::LeftKind::Values &&
			qentry.GetRightKind() == reindexer::QueryArithmeticEntry::RightKind::Field) {
			return reindexer::QueryEntries::CheckIfSatisfyCondition(left, qentry.Condition(), right,
																	indexesCollates[qentry.RightField().FieldName()]);
		}
		return reindexer::QueryEntries::CheckIfSatisfyCondition(left, qentry.Condition(), right);
	}

	static CondType mirroredCondition(CondType cond) {
		switch (cond) {
			case CondGt:
				return CondLt;
			case CondGe:
				return CondLe;
			case CondLt:
				return CondGt;
			case CondLe:
				return CondGe;
			case CondEq:
			case CondSet:
				return cond;
			case CondAllSet:
			case CondRange:
			case CondAny:
			case CondEmpty:
			case CondLike:
			case CondDWithin:
			case CondKnn:
				break;
		}
		ADD_FAILURE() << "Condition " << reindexer::CondTypeToStrShort(cond) << " can't be mirrored";
		return cond;
	}

	static void expectSubqueryValuesCount(CondType cond, const reindexer::VariantArray& values) {
		size_t expected = 0;
		switch (cond) {
			case CondGt:
			case CondGe:
			case CondLt:
			case CondLe:
				expected = 1;
				break;
			case CondRange:
				expected = 2;
				break;
			case CondEq:
			case CondSet:
			case CondAllSet:
			case CondAny:
			case CondEmpty:
			case CondLike:
			case CondDWithin:
			case CondKnn:
				return;
		}
		EXPECT_EQ(values.size(), expected) << reindexer::CondTypeToStrShort(cond);
		for (const auto& value : values) {
			EXPECT_FALSE(value.IsNullValue()) << reindexer::CondTypeToStrShort(cond);
		}
	}

	static bool isNumericVariant(const reindexer::Variant& v) noexcept {
		return v.Type()
			.IsOneOf<reindexer::KeyValueType::Int, reindexer::KeyValueType::Int64, reindexer::KeyValueType::Double,
					 reindexer::KeyValueType::Float>();
	}

	static bool isIntegerVariant(const reindexer::Variant& v) noexcept {
		return v.Type().IsOneOf<reindexer::KeyValueType::Int, reindexer::KeyValueType::Int64>();
	}

	static std::string resolveIndexedFieldName(std::string_view name, const IndexesData& indexesFields) {
		if (const auto it = indexesFields.find(std::string{name}); it != indexesFields.end()) {
			if (it->second.size() != 1) {
				throw reindexer::Error(errQueryExec, "Array, composite or tuple field in WHERE arithmetic expression: {}", name);
			}
			return it->second[0].name;
		}
		return std::string{name};
	}

	static reindexer::VariantArray evalArithmeticFieldValues(const reindexer::Item& item, std::string_view name,
															 const IndexesData& indexesFields) {
		const std::string fieldName = resolveIndexedFieldName(name, indexesFields);
		reindexer::VariantArray values = item[fieldName];
		if (values.IsNullValue()) {
			return {};
		}
		if (!values.empty() &&
			(values[0].Type().Is<reindexer::KeyValueType::Composite>() || values[0].Type().Is<reindexer::KeyValueType::Tuple>())) {
			throw reindexer::Error(errQueryExec, "Composite or tuple field in WHERE arithmetic expression: {}", name);
		}
		return values;
	}

	static reindexer::VariantArray evalArithmeticField(const reindexer::Item& item, std::string_view name,
													   const IndexesData& indexesFields) {
		const std::string fieldName = resolveIndexedFieldName(name, indexesFields);
		const reindexer::VariantArray values = item[fieldName];
		if (values.empty() || values.IsNullValue()) {
			return {};
		}
		if (values.IsArrayValue() || values.size() != 1 || values[0].Type().Is<reindexer::KeyValueType::Composite>() ||
			values[0].Type().Is<reindexer::KeyValueType::Tuple>() || !isNumericVariant(values[0])) {
			throw reindexer::Error(errParams, "Only integral type non-array fields are supported in arithmetical expressions: {}", name);
		}
		return reindexer::VariantArray{values[0]};
	}

	static reindexer::VariantArray evalArithmeticNode(const reindexer::ExprNode* node, const reindexer::Item& item,
													  const IndexesData& indexesFields, int64_t nowNsec) {
		assertrx(node);
		switch (node->Type()) {
			case reindexer::ExprNodeType::Number:
				return reindexer::VariantArray{static_cast<const reindexer::ExprNumber*>(node)->value};
			case reindexer::ExprNodeType::Field:
				return evalArithmeticField(item, static_cast<const reindexer::ExprField*>(node)->name, indexesFields);
			case reindexer::ExprNodeType::UnaryMinus: {
				const auto& unary = *static_cast<const reindexer::ExprUnaryMinus*>(node);
				auto value = evalArithmeticNode(unary.child.get(), item, indexesFields, nowNsec);
				if (value.empty() && !value.IsArrayValue()) {
					return {};
				}
				if (value.size() != 1 || !isNumericVariant(value.front())) {
					throw reindexer::Error(errParams, "Only integral type non-array fields are supported in arithmetical expressions: {}",
										   "unary minus");
				}
				if (isIntegerVariant(value.front())) {
					int64_t result = 0;
					if (reindexer::SubOverflow(int64_t{0}, value.front().As<int64_t>(), result)) {
						throw reindexer::Error(errLogic, "Integer overflow in arithmetic expression");
					}
					return reindexer::VariantArray{reindexer::Variant{result}};
				}
				return reindexer::VariantArray{reindexer::Variant{-value.front().As<double>()}};
			}
			case reindexer::ExprNodeType::Binary: {
				const auto& binary = *static_cast<const reindexer::ExprBinary*>(node);
				auto lhs = evalArithmeticNode(binary.left.get(), item, indexesFields, nowNsec);
				auto rhs = evalArithmeticNode(binary.right.get(), item, indexesFields, nowNsec);
				if ((lhs.empty() || rhs.empty()) && !lhs.IsArrayValue() && !rhs.IsArrayValue()) {
					return {};
				}
				if (lhs.size() != 1 || rhs.size() != 1 || !isNumericVariant(lhs.front()) || !isNumericVariant(rhs.front())) {
					throw reindexer::Error(errParams, "Unable to mix arrays concatenation and arithmetic operations");
				}
				if (binary.op != reindexer::ExprBinOp::Div && isIntegerVariant(lhs.front()) && isIntegerVariant(rhs.front())) {
					const int64_t l = lhs.front().As<int64_t>();
					const int64_t r = rhs.front().As<int64_t>();
					int64_t result = 0;
					bool overflow = false;
					switch (binary.op) {
						case reindexer::ExprBinOp::Add:
							overflow = reindexer::AddOverflow(l, r, result);
							break;
						case reindexer::ExprBinOp::Sub:
							overflow = reindexer::SubOverflow(l, r, result);
							break;
						case reindexer::ExprBinOp::Mul:
							overflow = reindexer::MulOverflow(l, r, result);
							break;
						case reindexer::ExprBinOp::Div:
						case reindexer::ExprBinOp::Concat:
							assertrx_throw(false);
					}
					if (overflow) {
						throw reindexer::Error(errLogic, "Integer overflow in arithmetic expression");
					}
					return reindexer::VariantArray{reindexer::Variant{result}};
				}
				const double l = lhs.front().As<double>();
				const double r = rhs.front().As<double>();
				switch (binary.op) {
					case reindexer::ExprBinOp::Add:
						return reindexer::VariantArray{reindexer::Variant{l + r}};
					case reindexer::ExprBinOp::Sub:
						return reindexer::VariantArray{reindexer::Variant{l - r}};
					case reindexer::ExprBinOp::Mul:
						return reindexer::VariantArray{reindexer::Variant{l * r}};
					case reindexer::ExprBinOp::Div:
						if (reindexer::fp::IsZero(r)) {
							throw reindexer::Error(errLogic, "Division by zero!");
						}
						return reindexer::VariantArray{reindexer::Variant{l / r}};
					case reindexer::ExprBinOp::Concat:
						break;
				}
				throw reindexer::Error(errParams, "Unsupported construct in WHERE arithmetic expression");
			}
			case reindexer::ExprNodeType::Function: {
				const auto& function = *static_cast<const reindexer::ExprFunction*>(node);
				switch (function.kind) {
					case reindexer::ExprFunction::Kind::Now: {
						return reindexer::VariantArray{
							reindexer::Variant{reindexer::ConvertTime(nowNsec, reindexer::TimeUnit::nsec, function.timeUnit)}};
					}
					case reindexer::ExprFunction::Kind::FlatArrayLen: {
						if (function.stringArgs.size() != 1) {
							throw reindexer::Error(errParams, "flat_array_len() expects 1 argument");
						}
						const std::string fieldName = resolveIndexedFieldName(function.stringArgs.front().value, indexesFields);
						return reindexer::VariantArray{reindexer::Variant{static_cast<int>(item.GetFieldSize(fieldName))}};
					}
					case reindexer::ExprFunction::Kind::Serial:
						throw reindexer::Error(errParams, "Unsupported construct in WHERE arithmetic expression: 'serial'");
					case reindexer::ExprFunction::Kind::ArrayRemove:
					case reindexer::ExprFunction::Kind::ArrayRemoveOnce:
						break;
				}
				break;
			}
			case reindexer::ExprNodeType::ArrayLiteral:
				break;
		}
		throw reindexer::Error(errParams, "Unsupported construct in WHERE arithmetic expression");
	}

	static reindexer::VariantArray evalArithmeticExpr(const reindexer::expressions::ArithmeticExpression& expr, const reindexer::Item& item,
													  const IndexesData& indexesFields, int64_t nowNsec) {
		auto result = evalArithmeticNode(expr.Ast().Root(), item, indexesFields, nowNsec);
		if (result.IsArrayValue()) {
			throw reindexer::Error(errParams, "Array result is not allowed in WHERE arithmetic expression");
		}
		return result;
	}

	static bool isGeomConditions(CondType cond) noexcept { return cond == CondType::CondDWithin; }

	static bool checkGeomConditions(const reindexer::Item& item, const reindexer::QueryEntry& qentry, const IndexesData& indexesFields) {
		assertrx(qentry.Values().size() == 2);
		auto fn = getFieldsName({qentry.FieldName()}, indexesFields);
		EXPECT_EQ(fn.second.size(), 1);
		const reindexer::VariantArray coordinates = item[fn.second[0]];
		if (coordinates.empty()) {
			return false;
		}
		assertrx(coordinates.size() == 2);
		const double x = coordinates[0].As<double>();
		const double y = coordinates[1].As<double>();
		if (qentry.Condition() == CondDWithin) {
			return DWithin(reindexer::Point{x, y}, qentry.Values()[0].As<reindexer::Point>(), qentry.Values()[1].As<double>());
		} else {
			assertrx(0);
			abort();
		}
	}

	static reindexer::VariantArray getValues(const reindexer::Item& item, const std::vector<FieldData>& fields) {
		reindexer::VariantArray kvalues;
		for (const auto& field : fields) {
			kvalues.push_back(item[field.name].operator reindexer::Variant());
		}
		return kvalues;
	}

	static const std::vector<FieldData>& getCompositeFields(const std::string& indexName, const IndexesData& indexesFields) {
		const auto it = indexesFields.find(indexName);
		assert(it != indexesFields.end());
		return it->second;
	}

	static auto compareCompositeValues(const reindexer::VariantArray& indexesValues, const reindexer::Variant& keyValue,
									   const reindexer::CollateOpts& opts) {
		reindexer::VariantArray compositeValues = keyValue.getCompositeValues();
		EXPECT_EQ(indexesValues.size(), compositeValues.size());
		auto cmpRes = reindexer::ComparationResult::Eq;
		for (size_t i = 0; i < indexesValues.size() && (cmpRes == reindexer::ComparationResult::Eq); ++i) {
			std::ignore = compositeValues[i].convert(indexesValues[i].Type());
			cmpRes = reindexer::CompareForCondition<reindexer::WithString::Yes, reindexer::NotComparable::Return,
													reindexer::NullsHandling::NotComparable>(indexesValues[i], compositeValues[i], opts);
		}
		return cmpRes;
	}

	static bool checkCompositeCondition(const reindexer::Item& item, const reindexer::QueryEntry& qentry,
										const reindexer::CollateOpts& opts, const IndexesData& indexesFields) {
		const auto fields = getCompositeFields(qentry.FieldName(), indexesFields);

		const reindexer::VariantArray& indexesValues = getValues(item, fields);
		const reindexer::VariantArray& keyValues = qentry.Values();

		switch (qentry.Condition()) {
			case CondEmpty:
				return indexesValues.empty();
			case CondAny:
				return !indexesValues.empty();
			case CondGe:
				assert(!keyValues.empty());
				return compareCompositeValues(indexesValues, keyValues[0], opts) & reindexer::ComparationResult::Ge;
			case CondGt:
				assert(!keyValues.empty());
				return compareCompositeValues(indexesValues, keyValues[0], opts) == reindexer::ComparationResult::Gt;
			case CondLt:
				assert(!keyValues.empty());
				return compareCompositeValues(indexesValues, keyValues[0], opts) == reindexer::ComparationResult::Lt;
			case CondLe:
				assert(!keyValues.empty());
				return compareCompositeValues(indexesValues, keyValues[0], opts) & reindexer::ComparationResult::Le;
			case CondRange:
				assert(keyValues.size() > 1);
				return (compareCompositeValues(indexesValues, keyValues[0], opts) & reindexer::ComparationResult::Ge) &&
					   (compareCompositeValues(indexesValues, keyValues[1], opts) & reindexer::ComparationResult::Le);
			case CondEq:
			case CondSet:
				for (const reindexer::Variant& kv : keyValues) {
					if (compareCompositeValues(indexesValues, kv, opts) == reindexer::ComparationResult::Eq) {
						return true;
					}
				}
				return false;
			case CondAllSet:
				for (const reindexer::Variant& kv : keyValues) {
					if (compareCompositeValues(indexesValues, kv, opts) != reindexer::ComparationResult::Eq) {
						return false;
					}
				}
				return !keyValues.empty();
			case CondLike:
			case CondDWithin:
			case CondKnn:
			default:
				std::abort();
		}
	}

	enum class [[nodiscard]] BetweenFields : bool { Yes = true, No = false };

	template <BetweenFields betweenFields>
	static auto compare(const reindexer::Variant& v, const reindexer::Variant& k, const reindexer::CollateOpts& opts,
						reindexer::KeyValueType fieldType) {
		if constexpr (betweenFields == BetweenFields::Yes) {
			return reindexer::CompareForCondition<reindexer::WithString::Yes, reindexer::NotComparable::Return,
												  reindexer::NullsHandling::NotComparable>(v, k, opts);
		} else {
			return fieldType.Is<reindexer::KeyValueType::Undefined>()
					   ? reindexer::CompareForCondition<reindexer::WithString::Yes, reindexer::NotComparable::Return,
														reindexer::NullsHandling::NotComparable>(v, k, opts)
					   : reindexer::CompareForCondition<reindexer::WithString::Yes, reindexer::NotComparable::Return,
														reindexer::NullsHandling::NotComparable>(v, k.convert(fieldType), opts);
		}
	}

	template <BetweenFields betweenFields>
	static bool checkAllSet(const reindexer::VariantArray& values, const reindexer::VariantArray& keys, const reindexer::CollateOpts& opts,
							reindexer::KeyValueType fieldType) {
		try {
			for (const auto& k : keys) {
				bool found = false;
				for (const auto& v : values) {
					if (compare<betweenFields>(v, k, opts, fieldType) == reindexer::ComparationResult::Eq) {
						found = true;
						break;
					}
				}
				if (!found) {
					return false;
				}
			}
			return !keys.empty();
		} catch (const reindexer::Error& err) {
			if (err.code() == errParams && reindexer::checkIfStartsWith("Can't convert ", err.what())) {
				return false;
			} else {
				throw;
			}
		}
	}

	template <BetweenFields betweenFields>
	static bool compareValue(const reindexer::Variant& value, CondType condition, const reindexer::VariantArray& keys,
							 const reindexer::CollateOpts& opts, reindexer::KeyValueType fieldType) {
		try {
			switch (condition) {
				case CondGe:
				case CondGt:
				case CondLt:
				case CondLe: {
					const size_t size = betweenFields == BetweenFields::Yes ? keys.size() : 1;
					assert(keys.size() >= size);
					for (size_t i = 0; i < size; ++i) {
						const auto cmp = compare<betweenFields>(value, keys[i], opts, fieldType);
						switch (condition) {
							case CondGe:
								if (cmp & reindexer::ComparationResult::Ge) {
									return true;
								} else {
									break;
								}
							case CondGt:
								if (cmp == reindexer::ComparationResult::Gt) {
									return true;
								} else {
									break;
								}
							case CondLt:
								if (cmp == reindexer::ComparationResult::Lt) {
									return true;
								} else {
									break;
								}
							case CondLe:
								if (cmp & reindexer::ComparationResult::Le) {
									return true;
								} else {
									break;
								}
							case CondAny:
							case CondEmpty:
							case CondDWithin:
							case CondEq:
							case CondSet:
							case CondLike:
							case CondRange:
							case CondAllSet:
							case CondKnn:
								assert(0);
						}
					}
					return false;
				}
				case CondRange:
					if (keys.size() != 2 || keys[0].IsNullValue() || keys[1].IsNullValue()) {
						return false;
					}
					return (compare<betweenFields>(value, keys[0], opts, fieldType) & reindexer::ComparationResult::Ge) &&
						   (compare<betweenFields>(value, keys[1], opts, fieldType) & reindexer::ComparationResult::Le);
				case CondEq:
				case CondSet:
					for (const reindexer::Variant& kv : keys) {
						if (compare<betweenFields>(value, kv, opts, fieldType) == reindexer::ComparationResult::Eq) {
							return true;
						}
					}
					return false;
				case CondLike:
					if (!value.Type().Is<reindexer::KeyValueType::String>()) {
						return false;
					}
					assert(!keys.empty());
					return isLikeSqlPattern(value.As<std::string>(), keys[0].convert(reindexer::KeyValueType::String{}).As<std::string>());
				case CondAny:
				case CondAllSet:
				case CondEmpty:
				case CondDWithin:
				case CondKnn:
				default:
					std::abort();
			}
		} catch (const reindexer::Error& err) {
			if (err.code() == errParams && reindexer::checkIfStartsWith("Can't convert ", err.what())) {
				return false;
			} else {
				throw;
			}
		}
	}

	static bool isLikeSqlPattern(const std::string& str, std::string pattern) {
		return std::regex_match(str, std::regex{reindexer_tests_tools::sqlLikePattern2ECMAScript(std::move(pattern))});
	}

	bool checkCompositeCondition(const reindexer::Item& item, const reindexer::BetweenFieldsQueryEntry& qentry,
								 const IndexesData& indexesFields) {
		const auto& firstFields = getCompositeFields(qentry.LeftFieldName(), indexesFields);
		const auto& secondFields = getCompositeFields(qentry.RightFieldName(), indexesFields);
		assertrx(firstFields.size() == secondFields.size());

		for (size_t i = 0; i < firstFields.size(); ++i) {
			if (!checkCondition(item,
								reindexer::BetweenFieldsQueryEntry{std::string{firstFields[i].name}, qentry.Condition(),
																   std::string{secondFields[i].name}},
								indexesFields)) {
				return false;
			}
		}
		return !firstFields.empty();
	}

	static bool isIndexComposite(const std::string& indexName, const IndexesData& indexesFields) {
		const auto it = indexesFields.find(indexName);
		return it != indexesFields.end() && it->second.size() > 1;
	}

	static bool isIndexComposite(const reindexer::BetweenFieldsQueryEntry& qe, const IndexesData& indexesFields) {
		return isIndexComposite(qe.LeftFieldName(), indexesFields) || isIndexComposite(qe.RightFieldName(), indexesFields);
	}

	bool checkCondition(const reindexer::Item& item, const reindexer::BetweenFieldsQueryEntry& qentry, const IndexesData& indexesFields) {
		EXPECT_GT(item.NumFields(), 0);
		assertrx(!isGeomConditions(qentry.Condition()));

		const reindexer::CollateOpts& collate = indexesCollates[qentry.LeftFieldName()];

		if (isIndexComposite(qentry, indexesFields)) {
			return checkCompositeCondition(item, qentry, indexesFields);
		}

		const std::string firstField = getFieldsName({qentry.LeftFieldName()}, indexesFields).second[0];
		const std::string secondField = getFieldsName({qentry.RightFieldName()}, indexesFields).second[0];
		reindexer::VariantArray lValues = item[firstField];
		reindexer::VariantArray rValues = item[secondField];
		switch (qentry.Condition()) {
			case CondAllSet:
				return checkAllSet<BetweenFields::Yes>(lValues, rValues, collate, reindexer::KeyValueType::Undefined{});
			case CondRange:
			case CondLike:
			case CondAny:
			case CondEq:
			case CondLt:
			case CondLe:
			case CondGt:
			case CondGe:
			case CondSet:
			case CondEmpty:
			case CondDWithin:
				for (const reindexer::Variant& lv : lValues) {
					if (compareValue<BetweenFields::Yes>(lv, qentry.Condition(), rValues, collate, reindexer::KeyValueType::Undefined{})) {
						return true;
					}
				}
				return false;
			case CondKnn:
			default:
				abort();
		}
	}

	static inline double distance(reindexer::Point p1, reindexer::Point p2) noexcept {
		return std::sqrt((p1.X() - p2.X()) * (p1.X() - p2.X()) + (p1.Y() - p2.Y()) * (p1.Y() - p2.Y()));
	}

	static reindexer::VariantArray getJoinedField(reindexer::IdType id, const reindexer::LocalQueryResults& qr, size_t nsIdx, int index,
												  std::string_view column) noexcept {
		const reindexer::joins::ItemIterator itemIt{&qr.Joined()[0], id};
		const auto joinedIt = itemIt.At(nsIdx);
		assertrx(joinedIt.ItemsCount() == 1);
		auto joinedItem = joinedIt.GetItem(0, qr.getPayloadType(nsIdx + 1), qr.getTagsMatcher(nsIdx + 1));
		reindexer::VariantArray values;
		if (index == IndexValueType::SetByJsonPath || index == IndexValueType::NotSet) {
			values = joinedItem.GetValueByJSONPath(column);
		} else {
			joinedItem.GetField(index, values);
		}
		return values;
	}

	static double calculateSortExpression(reindexer::SortExpression::const_iterator begin, reindexer::SortExpression::const_iterator end,
										  reindexer::Item& item, const reindexer::LocalQueryResults& qr) {
		using namespace reindexer;
		using namespace SortExprFuncs;
		double totalResult = 0.0;
		double multResult = 0.0;
		assertrx(begin != end);
		assertrx(begin->operation.op == OpPlus);
		for (auto it = begin; it != end; ++it) {
			double value = it->Visit(
				[&it, &item, &qr](const SortExpressionBracket&) { return calculateSortExpression(it.cbegin(), it.cend(), item, qr); },
				[](const Value& v) { return v.value; }, [&item](const SortExprFuncs::Index& i) { return item[i.column].As<double>(); },
				[&item, &qr](const JoinedIndex& i) {
					const auto values = getJoinedField(item.GetID(), qr, i.nsIdx, i.index, i.column);
					assertrx(values.size() == 1);
					return values[0].As<double>();
				},
				[](const concepts::OneOf<Rank, RankNamed, Rrf, SortHash> auto&) -> double { abort(); },
				[](const MergedQueryId& id) { return double(id.Id()); },
				[&item](const DistanceFromPoint& i) {
					return distance(static_cast<Point>(static_cast<VariantArray>(item[i.column])), i.point);
				},
				[&item, &qr](const DistanceJoinedIndexFromPoint& i) {
					const auto values = getJoinedField(item.GetID(), qr, i.nsIdx, i.index, i.column);
					return distance(static_cast<Point>(values), i.point);
				},
				[&item](const DistanceBetweenIndexes& i) {
					return distance(static_cast<Point>(static_cast<VariantArray>(item[i.column1])),
									static_cast<Point>(static_cast<VariantArray>(item[i.column2])));
				},
				[&item, &qr](const DistanceBetweenIndexAndJoinedIndex& i) {
					const auto jValues = getJoinedField(item.GetID(), qr, i.jNsIdx, i.jIndex, i.jColumn);
					return distance(static_cast<Point>(static_cast<VariantArray>(item[i.column])), static_cast<Point>(jValues));
				},
				[&item, &qr](const DistanceBetweenJoinedIndexes& i) {
					const auto values1 = getJoinedField(item.GetID(), qr, i.nsIdx1, i.index1, i.column1);
					const auto values2 = getJoinedField(item.GetID(), qr, i.nsIdx2, i.index2, i.column2);
					return distance(static_cast<Point>(values1), static_cast<Point>(values2));
				},
				[&item, &qr](const DistanceBetweenJoinedIndexesSameNs& i) {
					const auto values1 = getJoinedField(item.GetID(), qr, i.nsIdx, i.index1, i.column1);
					const auto values2 = getJoinedField(item.GetID(), qr, i.nsIdx, i.index2, i.column2);
					return distance(static_cast<Point>(values1), static_cast<Point>(values2));
				});
			if (it->operation.negative) {
				value = -value;
			}
			switch (it->operation.op) {
				case OpPlus:
					totalResult += multResult;
					multResult = value;
					break;
				case OpMinus:
					totalResult += multResult;
					multResult = -value;
					break;
				case OpMult:
					multResult *= value;
					break;
				case OpDiv:
					assertrx(!fp::IsZero(value));
					multResult /= value;
					break;
			}
		}
		return totalResult + multResult;
	}

	static bool containsJoins(reindexer::QueryEntries::const_iterator it, reindexer::QueryEntries::const_iterator end) noexcept {
		for (; it != end; ++it) {
			if (it->Visit(
					[&it] RX_PRE_LMBD_ALWAYS_INLINE(const reindexer::QueryEntriesBracket&) RX_POST_LMBD_ALWAYS_INLINE {
						return containsJoins(it.cbegin(), it.cend());
					},
					[] RX_PRE_LMBD_ALWAYS_INLINE(const reindexer::JoinQueryEntry&) RX_POST_LMBD_ALWAYS_INLINE noexcept { return true; },
					[] RX_PRE_LMBD_ALWAYS_INLINE(
						const reindexer::concepts::OneOf<reindexer::QueryEntry, reindexer::BetweenFieldsQueryEntry, reindexer::AlwaysFalse,
														 reindexer::AlwaysTrue, reindexer::SubQueryEntry, reindexer::SubQueryFieldEntry,
														 reindexer::SubQueryFunctionEntry, reindexer::SubQueryArithmeticEntry,
														 reindexer::KnnQueryEntry, reindexer::MultiDistinctQueryEntry,
														 reindexer::QueryFunctionEntry, reindexer::QueryArithmeticEntry> auto&)
						RX_POST_LMBD_ALWAYS_INLINE noexcept { return false; })) {
				return true;
			}
		}
		return false;
	}

	static std::vector<JoinItemsProcessorMock> getJoinItemsProcessors(reindexer::ConstQueryImpl query) {
		std::vector<JoinItemsProcessorMock> result;
		result.reserve(query.JoinQueries().size());
		for (auto jq : query.JoinQueries()) {
			auto limit = Impl(jq).Limit();
			auto offset = Impl(jq).Offset();
			jq.Limit(reindexer::QueryEntry::kDefaultLimit);
			jq.Offset(reindexer::QueryEntry::kDefaultOffset);
			result.emplace_back(InnerJoin, std::move(jq), limit, offset);
		}
		return result;
	}

	std::vector<reindexer::VariantArray> getPk(reindexer::Item& item, const std::string& ns) const {
		std::vector<reindexer::VariantArray> ret;
		const std::vector<std::string>& pkFields(getNsPks(ns));
		ret.reserve(pkFields.size());

		for (const std::string& field : pkFields) {
			ret.push_back(item[field].operator reindexer::VariantArray());
		}
		return ret;
	}

	static std::string getPkString(const std::vector<reindexer::VariantArray>& data) {
		std::string ret;
		for (const auto& values : data) {
			if (values.size() == 1) {
				ret += values[0].template As<std::string>();
			} else {
				ret += '[';
				for (size_t i = 0, s = values.size(); i < s; ++i) {
					if (i != 0) {
						ret += ',';
					}
					ret += values[i].template As<std::string>();
				}
				ret += ']';
			}
			ret += '#';
		}
		return ret;
	}

	const std::vector<std::string>& getNsPks(const std::string& ns) const {
		const auto it = ns2pk_.find(ns);
		assertrx(it != ns2pk_.end());
		return it->second;
	}

	static void printFailedQueryEntries(const reindexer::QueryEntries& failedEntries, std::span<const JoinItemsProcessorMock> js,
										const std::vector<Query>& subQueries) {
		TestCout() << "Failed entries: ";
		printQueryEntries(failedEntries.cbegin(), failedEntries.cend(), js, subQueries);
		TestCout() << std::endl << std::endl;
	}

	static void printQueryEntries(reindexer::QueryEntries::const_iterator it, reindexer::QueryEntries::const_iterator to,
								  std::span<const JoinItemsProcessorMock> js, const std::vector<Query>& subQueries) {
		TestCout() << "(";
		for (; it != to; ++it) {
			TestCout() << (it->operation == OpAnd ? "AND" : (it->operation == OpOr ? "OR" : "NOT"));
			it->Visit([&](const reindexer::QueryEntriesBracket&) { printQueryEntries(it.cbegin(), it.cend(), js, subQueries); },
					  [](const reindexer::QueryEntry& qe) { TestCout() << qe.Dump(); },
					  [](const reindexer::QueryFunctionEntry& qe) { TestCout() << qe.Dump(); },
					  [](const reindexer::QueryArithmeticEntry& qe) { TestCout() << qe.Dump(); },
					  [&js](const reindexer::JoinQueryEntry& jqe) { TestCout() << jqe.Dump(js); },
					  [](const reindexer::BetweenFieldsQueryEntry& qe) { TestCout() << qe.Dump(); },
					  [&subQueries](const reindexer::SubQueryEntry& sqe) {
						  TestCout() << '(' << subQueries.at(sqe.QueryIndex()).GetSQL() << ") " << sqe.Condition();
					  },
					  [&subQueries](const reindexer::SubQueryFieldEntry& sqe) {
						  TestCout() << sqe.FieldName() << ' ' << sqe.Condition() << " (" << subQueries.at(sqe.QueryIndex()).GetSQL()
									 << ')';
					  },
					  [&subQueries](const reindexer::SubQueryFunctionEntry& sqe) { TestCout() << sqe.Dump(subQueries); },
					  [&subQueries](const reindexer::SubQueryArithmeticEntry& sqe) { TestCout() << sqe.Dump(subQueries); },
					  [](const reindexer::AlwaysFalse&) { TestCout() << "Always False"; },
					  [](const reindexer::AlwaysTrue&) { TestCout() << "Always True"; },
					  [](const reindexer::MultiDistinctQueryEntry& qe) { TestCout() << qe.Dump(); },
					  [](const reindexer::KnnQueryEntry& qe) { TestCout() << qe.Dump(); });
		}
		TestCout() << ")";
	}

	static void printFailedSortOrder(reindexer::ConstQueryImpl query, const reindexer::LocalQueryResults& qr, int itemIndex,
									 int itemsToShow = 10) {
		if (qr.Count() == 0) {
			return;
		}

		TestCout() << "Sort order or last items:" << std::endl;
		reindexer::Item rdummy(qr[0].GetItem(false));
		TestCout().BoldOn();
		for (size_t idx = 0; idx < query.GetSortingEntries().size(); idx++) {
			TestCout() << rdummy[query.GetSortingEntries()[idx].expression].Name() << " ";
		}
		TestCout().Endl().Endl();
		TestCout().BoldOff();

		int firstItem = itemIndex - itemsToShow;
		if (firstItem < 0) {
			firstItem = 0;
		}
		for (int i = firstItem; i <= itemIndex; ++i) {
			reindexer::Item item(qr[i].GetItem(false));
			if (i == itemIndex) {
				TestCout().BoldOn();
			}
			for (size_t j = 0; j < query.GetSortingEntries().size(); ++j) {
				TestCout() << item[query.GetSortingEntries()[j].expression].As<std::string>() << " ";
			}
			if (i == itemIndex) {
				TestCout().BoldOff();
			}
			TestCout().Endl();
		}

		firstItem = itemIndex + 1;
		int lastItem = firstItem + itemsToShow;
		const int count = static_cast<int>(qr.Count());
		if (firstItem >= count) {
			firstItem = count - 1;
		}
		if (lastItem > count) {
			lastItem = count;
		}
		for (int i = firstItem; i < lastItem; ++i) {
			reindexer::Item item(qr[i].GetItem(false));
			for (size_t j = 0; j < query.GetSortingEntries().size(); ++j) {
				TestCout() << item[query.GetSortingEntries()[j].expression].As<std::string>() << " ";
			}
			TestCout().Endl();
		}
		TestCout().Endl().Endl();
	}

	reindexer::fast_hash_map<std::string, std::vector<std::string>> ns2pk_;
	reindexer::fast_hash_map<std::string, IndexesData> indexesFields_;
};

}  // namespace reindexer_tests
