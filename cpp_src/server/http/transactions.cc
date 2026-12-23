#include <chrono>
#include <cstddef>
#include <memory>
#include <string>
#include <string_view>
#include <tuple>
#include <utility>
#include <vector>
#include "apifactory.h"
#include "core/cjson/jsonbuilder.h"
#include "core/cjson/msgpackbuilder.h"
#include "core/cjson/protobufbuilder.h"
#include "core/enums.h"
#include "core/item.h"
#include "core/query/query.h"
#include "core/query/query_impl.h"
#include "core/query/sql/sql_helpers.h"
#include "core/queryresults/queryresults.h"
#include "core/reindexer.h"
#include "core/transaction/transaction.h"
#include "core/type_consts.h"
#include "dbaccess.h"
#include "estl/fast_hash_map.h"
#include "estl/lock.h"
#include "estl/mutex.h"
#include "net/ev/ev.h"
#include "net/http/router.h"
#include "queryresultswriter.h"
#include "requestparams.h"
#include "responsewriter.h"
#include "server/config.h"
#include "server/dbmanager.h"
#include "server/loggerwrapper.h"
#include "server/outputparameters.h"
#include "tools/clock.h"
#include "tools/errors.h"
#include "tools/serilize/wrserializer.h"
#include "tools/stringstools.h"

namespace reindexer_server::http_api {
namespace {
using namespace std::string_view_literals;

class [[nodiscard]] Transactions final : public IHTTPApi {
public:
	Transactions(DBManager& dbMgr, DBAccess& dbAccess, ResponseWriter& response, QueryResultsWriter& results, LoggerWrapper& logger,
				 const ServerConfig& config, ev::dynamic_loop& loop);

	void Attach(http::Router& router) override {
		router.POST<Transactions, &Transactions::beginTx>("/api/v1/db/:db/namespaces/:ns/transactions/begin", this);
		router.POST<Transactions, &Transactions::commitTx>("/api/v1/db/:db/transactions/:tx/commit", this);
		router.POST<Transactions, &Transactions::rollbackTx>("/api/v1/db/:db/transactions/:tx/rollback", this);
		router.PUT<Transactions, &Transactions::putItemsTx>("/api/v1/db/:db/transactions/:tx/items", this);
		router.POST<Transactions, &Transactions::postItemsTx>("/api/v1/db/:db/transactions/:tx/items", this);
		router.PATCH<Transactions, &Transactions::patchItemsTx>("/api/v1/db/:db/transactions/:tx/items", this);
		router.DELETE<Transactions, &Transactions::deleteItemsTx>("/api/v1/db/:db/transactions/:tx/items", this);
		router.GET<Transactions, &Transactions::getSQLQueryTx>("/api/v1/db/:db/transactions/:tx/query", this);
		router.DELETE<Transactions, &Transactions::deleteQueryTx>("/api/v1/db/:db/transactions/:tx/query", this);

		startDeadlineChecker();
	}

private:
	using TxDeadlineClock = reindexer::steady_clock_w;
	struct [[nodiscard]] TxInfo {
		std::shared_ptr<reindexer::Transaction> tx;
		TxDeadlineClock::time_point txDeadline;
		std::string dbName;
	};

	int beginTx(http::Context& ctx);
	int commitTx(http::Context& ctx);
	int rollbackTx(http::Context& ctx);
	int putItemsTx(http::Context& ctx);
	int postItemsTx(http::Context& ctx);
	int patchItemsTx(http::Context& ctx);
	int deleteItemsTx(http::Context& ctx);
	int getSQLQueryTx(http::Context& ctx);
	int deleteQueryTx(http::Context& ctx);

	int modifyItemsTx(http::Context& ctx, ItemModifyMode mode);
	int modifyItemsTxJSON(http::Context& ctx, reindexer::Transaction& tx, std::vector<std::string>&& precepts, ItemModifyMode mode);
	int modifyItemsTxMsgPack(http::Context& ctx, reindexer::Transaction& tx, std::vector<std::string>&& precepts, ItemModifyMode mode);
	int modifyItemsTxProtobuf(http::Context& ctx, reindexer::Transaction& tx, std::vector<std::string>&& precepts, ItemModifyMode mode);
	int modifyQueryTxImpl(http::Context& ctx, const std::string& dbName, std::string_view txId, reindexer::Query&& query);
	std::shared_ptr<reindexer::Transaction> getTx(const std::string& dbName, std::string_view txId);
	std::string addTx(std::string dbName, reindexer::Transaction&& tx);
	void removeTx(const std::string& dbName, std::string_view txId);
	void removeExpiredTx();
	void startDeadlineChecker();
	void deadlineTimerCb(ev::periodic&, int) { removeExpiredTx(); }

	static constexpr std::size_t kTxIdLen = 20;
	static constexpr auto kTxDeadlineCheckPeriod = std::chrono::seconds(1);

	DBManager& dbMgr_;
	DBAccess& dbAccess_;
	ResponseWriter& response_;
	QueryResultsWriter& results_;
	LoggerWrapper& logger_;
	const ServerConfig& config_;
	ev::dynamic_loop& loop_;

	reindexer::fast_hash_map<std::string, TxInfo, reindexer::nocase_hash_str, reindexer::nocase_equal_str, reindexer::nocase_less_str>
		txMap_;
	reindexer::mutex txMtx_;
	ev::timer deadlineChecker_;
};

Transactions::Transactions(DBManager& dbMgr, DBAccess& dbAccess, ResponseWriter& response, QueryResultsWriter& results,
						   LoggerWrapper& logger, const ServerConfig& config, ev::dynamic_loop& loop)
	: dbMgr_(dbMgr), dbAccess_(dbAccess), response_(response), results_(results), logger_(logger), config_(config), loop_(loop) {}

int Transactions::beginTx(http::Context& ctx) {
	const std::string nsName = reindexer::urldecode2(ctx.request->urlParams[1]);
	if (nsName.empty()) {
		return response_.Status(ctx, http::HttpStatus(http::StatusBadRequest, "Namespace is not specified"));
	}

	std::string dbName;
	auto tx = dbAccess_.GetDB<kRoleDataWrite>(ctx, &dbName).NewTransaction(nsName);
	if (!tx.Status().ok()) {
		return response_.Status(ctx, http::HttpStatus(tx.Status()));
	}
	const auto txId = addTx(std::move(dbName), std::move(tx));

	auto ser = response_.MakeRestrictedWrSerializer(ctx);

	switch (response_.GetDataFormat(ctx)) {
		case DataFormat::JSON: {
			reindexer::JsonBuilder builder(ser);
			builder.Put(reindexer::kTxId, txId);
			builder.End();
			break;
		}
		case DataFormat::MsgPack: {
			reindexer::MsgPackBuilder builder(ser, reindexer::ObjType::TypeObject, 1);
			builder.Put(reindexer::kTxId, txId);
			builder.End();
			break;
		}
		case DataFormat::Protobuf: {
			reindexer::ProtobufBuilder builder(ser);
			builder.Put(reindexer::kProtoBeginTxResultsFields.at(reindexer::kTxId), txId);
			builder.End();
			break;
		}
		case DataFormat::CSVFile:
		default:
			response_.ThrowUnsupportedOpFormat(ctx);
	}
	return response_.StatusOK(ctx, ser.DetachChunk());
}

int Transactions::commitTx(http::Context& ctx) {
	const std::string txId = reindexer::urldecode2(ctx.request->urlParams[1]);
	if (txId.empty()) {
		return response_.Status(ctx, http::HttpStatus(http::StatusBadRequest, "Tx ID is not specified"));
	}

	std::string dbName;
	auto db = dbAccess_.GetDB<kRoleDataWrite>(ctx, &dbName);
	auto tx = getTx(dbName, txId);
	reindexer::QueryResults qr;
	const auto err = db.CommitTransaction(*tx, qr);
	if (!err.ok()) {
		return response_.Status(ctx, http::HttpStatus(err));
	}
	removeTx(dbName, txId);
	return results_.WriteCommit(ctx, qr);
}

int Transactions::rollbackTx(http::Context& ctx) {
	const std::string txId = reindexer::urldecode2(ctx.request->urlParams[1]);
	if (txId.empty()) {
		return response_.Status(ctx, http::HttpStatus(http::StatusBadRequest, "Tx ID is not specified"));
	}

	std::string dbName;
	auto db = dbAccess_.GetDB<kRoleDataWrite>(ctx, &dbName);
	auto tx = getTx(dbName, txId);
	const auto err = db.RollBackTransaction(*tx);
	removeTx(dbName, txId);
	return response_.Status(ctx, http::HttpStatus(err));
}

int Transactions::putItemsTx(http::Context& ctx) { return modifyItemsTx(ctx, ModeUpdate); }

int Transactions::postItemsTx(http::Context& ctx) { return modifyItemsTx(ctx, ModeInsert); }

int Transactions::patchItemsTx(http::Context& ctx) { return modifyItemsTx(ctx, ModeUpsert); }

int Transactions::deleteItemsTx(http::Context& ctx) { return modifyItemsTx(ctx, ModeDelete); }

int Transactions::getSQLQueryTx(http::Context& ctx) {
	std::string dbName;
	[[maybe_unused]] const auto db = dbAccess_.GetDB<kRoleDataRead>(ctx, &dbName);
	const std::string txId = reindexer::urldecode2(ctx.request->urlParams[1]);
	if (txId.empty()) {
		return response_.Status(ctx, http::HttpStatus(http::StatusBadRequest, "Tx ID is not specified"));
	}
	const std::string sqlQuery = reindexer::urldecode2(ctx.request->params.Get("q"sv));
	if (sqlQuery.empty()) {
		return response_.Status(ctx, http::HttpStatus(http::StatusBadRequest, "Missing `q` parameter"));
	}

	try {
		auto q = reindexer::Query::FromSQL(sqlQuery);
		reindexer::ApplySqlModifyDefaults(q);
		reindexer::QueryImpl queryImpl = reindexer::Impl(q);
		switch (queryImpl.Type()) {
			case QueryDelete:
			case QueryUpdate:
				return modifyQueryTxImpl(ctx, dbName, txId, std::move(q));
			case QuerySelect:
			case QueryTruncate:
				return response_.Status(
					ctx, http::HttpStatus(http::StatusInternalServerError, "Transactions support update/delete queries only"));
		}
		return response_.Status(ctx, http::HttpStatus(reindexer::Error(errLogic, "Unexpected query type: {}", int(queryImpl.Type()))));
	} catch (const reindexer::Error& e) {
		return response_.Status(ctx, http::HttpStatus(e));
	}
}

int Transactions::deleteQueryTx(http::Context& ctx) {
	std::string dbName;
	[[maybe_unused]] const auto db = dbAccess_.GetDB<kRoleDataWrite>(ctx, &dbName);
	const std::string dsl = ctx.body->Read();

	reindexer::Query q;
	try {
		q = reindexer::Query::FromJSON(dsl);
	} catch (reindexer::Error& err) {
		return response_.Status(ctx, http::HttpStatus(err));
	}
	const std::string txId = reindexer::urldecode2(ctx.request->urlParams[1]);
	if (txId.empty()) {
		return response_.Status(ctx, http::HttpStatus(http::StatusBadRequest, "Tx ID is not specified"));
	}

	reindexer::Impl(q).Type(QueryDelete);
	return modifyQueryTxImpl(ctx, dbName, txId, std::move(q));
}

int Transactions::modifyItemsTx(http::Context& ctx, ItemModifyMode mode) {
	std::string dbName;
	[[maybe_unused]] const auto db = dbAccess_.GetDB<kRoleDataWrite>(ctx, &dbName);
	const std::string txId = reindexer::urldecode2(ctx.request->urlParams[1]);
	if (txId.empty()) {
		return response_.Status(ctx, http::HttpStatus(http::StatusBadRequest, "Tx ID is not specified"));
	}

	auto precepts = GetPrecepts(ctx);

	auto tx = getTx(dbName, txId);
	switch (response_.GetDataFormat(ctx)) {
		case DataFormat::JSON:
			return modifyItemsTxJSON(ctx, *tx, std::move(precepts), mode);
		case DataFormat::MsgPack:
			return modifyItemsTxMsgPack(ctx, *tx, std::move(precepts), mode);
		case DataFormat::Protobuf:
			return modifyItemsTxProtobuf(ctx, *tx, std::move(precepts), mode);
		case DataFormat::CSVFile:
		default:
			response_.ThrowUnsupportedOpFormat(ctx);
	}
}

int Transactions::modifyItemsTxJSON(http::Context& ctx, reindexer::Transaction& tx, std::vector<std::string>&& precepts,
									ItemModifyMode mode) {
	std::string itemJson = ctx.body->Read();

	if (!itemJson.empty()) {
		char* jsonPtr = &itemJson[0];
		std::size_t jsonLeft = itemJson.size();
		while (jsonPtr && *jsonPtr) {
			reindexer::Item item = tx.NewItem();
			if (!item.Status().ok()) {
				http::HttpStatus httpStatus(item.Status());
				return response_.JsonStatus(ctx, httpStatus);
			}
			char* prevPtr = jsonPtr;
			const auto str = std::string_view(jsonPtr, jsonLeft);
			if (jsonPtr != &itemJson[0] && reindexer::isBlank(str)) {
				break;
			}
			auto err = item.FromJSON(str, &jsonPtr, false);
			jsonLeft -= (jsonPtr - prevPtr);
			if (!err.ok()) {
				http::HttpStatus httpStatus(err);
				return response_.JsonStatus(ctx, httpStatus);
			}
			item.SetPrecepts(precepts);
			err = tx.Modify(std::move(item), mode);
			if (!err.ok()) {
				return response_.JsonStatus(ctx, http::HttpStatus(err));
			}
		}
	}

	return response_.JsonStatus(ctx);
}

int Transactions::modifyItemsTxMsgPack(http::Context& ctx, reindexer::Transaction& tx, std::vector<std::string>&& precepts,
									   ItemModifyMode mode) {
	const std::string sbuffer = ctx.body->Read();
	const std::size_t length = sbuffer.size();
	std::size_t offset = 0;

	while (offset < length) {
		reindexer::Item item = tx.NewItem();
		if (!item.Status().ok()) {
			return response_.MsgpackStatus(ctx, http::HttpStatus(item.Status()));
		}

		auto err = item.FromMsgPack(sbuffer, offset);
		if (!err.ok()) {
			return response_.MsgpackStatus(ctx, http::HttpStatus(err));
		}

		item.SetPrecepts(precepts);
		err = tx.Modify(std::move(item), mode);
		if (!err.ok()) {
			return response_.MsgpackStatus(ctx, http::HttpStatus(err));
		}
	}

	return response_.MsgpackStatus(ctx);
}

int Transactions::modifyItemsTxProtobuf(http::Context& ctx, reindexer::Transaction& tx, std::vector<std::string>&& precepts,
										ItemModifyMode mode) {
	const std::string sbuffer = ctx.body->Read();

	reindexer::Item item = tx.NewItem();
	if (!item.Status().ok()) {
		return response_.ProtobufStatus(ctx, http::HttpStatus(item.Status()));
	}

	auto err = item.FromProtobuf(sbuffer);
	if (!err.ok()) {
		return response_.ProtobufStatus(ctx, http::HttpStatus(err));
	}

	item.SetPrecepts(precepts);
	err = tx.Modify(std::move(item), mode);
	if (!err.ok()) {
		return response_.ProtobufStatus(ctx, http::HttpStatus(err));
	}

	return response_.ProtobufStatus(ctx);
}

int Transactions::modifyQueryTxImpl(http::Context& ctx, const std::string& dbName, std::string_view txId, reindexer::Query&& query) {
	auto tx = getTx(dbName, txId);
	const auto q = reindexer::Impl(query);
	if (!q.MergeQueries().empty()) {
		return response_.Status(ctx, http::HttpStatus(http::StatusBadRequest, "Merged sub-queries are not allowed inside TX"));
	}
	if (!q.JoinQueries().empty()) {
		return response_.Status(ctx, http::HttpStatus(http::StatusBadRequest, "Joined sub-queries are not allowed inside TX"));
	}
	auto err = tx->Modify(std::move(query));
	return response_.Status(ctx, http::HttpStatus(err));
}

std::shared_ptr<reindexer::Transaction> Transactions::getTx(const std::string& dbName, std::string_view txId) {
	reindexer::lock_guard lck(txMtx_);
	auto found = txMap_.find(txId);
	if (found == txMap_.end()) {
		throw http::HttpStatus(reindexer::Error(errNotFound, "Invalid tx id"sv));
	}
	if (!reindexer::iequals(found.value().dbName, dbName)) {
		throw http::HttpStatus(reindexer::Error(errLogic, "Unexpected database name for this tx"sv));
	}
	found.value().txDeadline = TxDeadlineClock::now_coarse() + config_.TxIdleTimeout;
	return found.value().tx;
}

std::string Transactions::addTx(std::string dbName, reindexer::Transaction&& tx) {
	const auto now = TxDeadlineClock::now_coarse();
	const auto ts = std::chrono::duration_cast<std::chrono::microseconds>(now.time_since_epoch());
	std::string txId = reindexer::randStringAlph(kTxIdLen) + "_" + std::to_string(ts.count());
	TxInfo txInfo;
	txInfo.tx = std::make_shared<reindexer::Transaction>(std::move(tx));
	txInfo.dbName = std::move(dbName);
	txInfo.txDeadline = now + config_.TxIdleTimeout;

	reindexer::lock_guard lck(txMtx_);
	auto result = txMap_.try_emplace(txId, std::move(txInfo));
	if (!result.second) {
		throw reindexer::Error(errLogic, "Tx id conflict");
	}
	return txId;
}

void Transactions::removeTx(const std::string& dbName, std::string_view txId) {
	reindexer::lock_guard lck(txMtx_);
	const auto found = txMap_.find(txId);
	if (found == txMap_.end() || !reindexer::iequals(found.value().dbName, dbName)) {
		throw reindexer::Error(errNotFound, "Invalid tx id");
	}
	txMap_.erase(found);
}

void Transactions::removeExpiredTx() {
	const auto now = TxDeadlineClock::now_coarse();

	reindexer::lock_guard lck(txMtx_);
	for (auto it = txMap_.begin(); it != txMap_.end();) {
		if (it->second.txDeadline <= now) {
			auto ctx = MakeSystemAuthContext();
			auto err = dbMgr_.OpenDatabase(it->second.dbName, ctx, false);
			if (err.ok()) {
				reindexer::Reindexer* db = nullptr;
				err = ctx.GetDB<AuthContext::CalledFrom::HTTPServer>(kRoleSystem, &db);
				if (db && err.ok()) {
					logger_.info("Rollback tx {} on idle deadline", it->first);
					std::ignore = db->RollBackTransaction(*it->second.tx);
				}
			}
			it = txMap_.erase(it);
		} else {
			++it;
		}
	}
}

void Transactions::startDeadlineChecker() {
	deadlineChecker_.set<Transactions, &Transactions::deadlineTimerCb>(this);
	deadlineChecker_.set(loop_);
	const auto period = kTxDeadlineCheckPeriod.count();
	deadlineChecker_.start(period, period);
}

}  // namespace

ApiPtr MakeTransactionsApi(DBManager& dbMgr, DBAccess& dbAccess, ResponseWriter& response, QueryResultsWriter& results,
						   LoggerWrapper& logger, const ServerConfig& config, ev::dynamic_loop& loop) {
	return std::make_unique<Transactions>(dbMgr, dbAccess, response, results, logger, config, loop);
}

}  // namespace reindexer_server::http_api
