# Reindexer REST API

<!-- toc -->

- [Overview](#overview)
- [Path Table](#path-table)
- [Reference Table](#reference-table)
- [Path Details](#path-details)
  * [List available databases](#list-available-databases)
  * [Create new database](#create-new-database)
  * [Drop database](#drop-database)
  * [List available namespaces](#list-available-namespaces)
  * [Create namespace](#create-namespace)
  * [Get namespace description](#get-namespace-description)
  * [Drop namespace](#drop-namespace)
  * [Truncate namespace](#truncate-namespace)
  * [Rename namespace](#rename-namespace)
  * [Get list of namespace's meta info](#get-list-of-namespaces-meta-info)
  * [Get namespace's meta info by key](#get-namespaces-meta-info-by-key)
  * [Remove namespace's meta info for key](#remove-namespaces-meta-info-for-key)
  * [Put namespace's meta info with specified key and value](#put-namespaces-meta-info-with-specified-key-and-value)
  * [Get documents from namespace](#get-documents-from-namespace)
  * [Update documents in namespace](#update-documents-in-namespace)
  * [Insert documents to namespace](#insert-documents-to-namespace)
  * [Delete documents from namespace](#delete-documents-from-namespace)
  * [Upsert documents in namespace](#upsert-documents-in-namespace)
  * [List available indexes](#list-available-indexes)
  * [Update index in namespace](#update-index-in-namespace)
  * [Add new index to namespace](#add-new-index-to-namespace)
  * [Drop index from namespace](#drop-index-from-namespace)
  * [Get namespace schema](#get-namespace-schema)
  * [Set namespace schema](#set-namespace-schema)
  * [Get protobuf communication parameters schema](#get-protobuf-communication-parameters-schema)
  * [Convert SQL query](#convert-sql-query)
  * [Convert DSL query](#convert-dsl-query)
  * [Query documents from namespace](#query-documents-from-namespace)
  * [Update documents in namespace](#update-documents-in-namespace-1)
  * [Query documents from namespace](#query-documents-from-namespace-1)
  * [Delete documents from namespace](#delete-documents-from-namespace-1)
  * [Begin transaction to namespace](#begin-transaction-to-namespace)
  * [Commit transaction](#commit-transaction)
  * [Rollback transaction](#rollback-transaction)
  * [Update documents in namespace via transaction](#update-documents-in-namespace-via-transaction)
  * [Insert documents to namespace via transaction](#insert-documents-to-namespace-via-transaction)
  * [Delete documents from namespace via transaction](#delete-documents-from-namespace-via-transaction)
  * [Upsert documents in namespace via transaction](#upsert-documents-in-namespace-via-transaction)
  * [Delete/update queries for transactions](#deleteupdate-queries-for-transactions)
  * [Delete documents from namespace (transactions)](#delete-documents-from-namespace-transactions)
  * [Suggest for autocompletion of SQL query](#suggest-for-autocompletion-of-sql-query)
  * [Query documents from namespace](#query-documents-from-namespace-2)
  * [Get logger configuration](#get-logger-configuration)
  * [Update logger configuration](#update-logger-configuration)
  * [Get system information](#get-system-information)
  * [Try to release free memory back to the operating system for reuse by other applications.](#try-to-release-free-memory-back-to-the-operating-system-for-reuse-by-other-applications)
  * [Get memory usage information](#get-memory-usage-information)
  * [Get user role](#get-user-role)
  * [Get activity stats information](#get-activity-stats-information)
  * [Get client connection information](#get-client-connection-information)
  * [Get replication statistics](#get-replication-statistics)
  * [Get memory stats information](#get-memory-stats-information)
  * [Get performance stats information](#get-performance-stats-information)
  * [Get SELECT queries performance stats information](#get-select-queries-performance-stats-information)
  * [Get system configs](#get-system-configs)
  * [Update system config](#update-system-config)
  * [Get default system configs](#get-default-system-configs)
- [References](#references)
  * [LoggerConfig](#loggerconfig)
  * [LoggerLevelConfig](#loggerlevelconfig)
  * [SysInfo](#sysinfo)
  * [ActivityStats](#activitystats)
  * [ClientsStats](#clientsstats)
  * [ReplicationSyncStat](#replicationsyncstat)
  * [ReplicationError](#replicationerror)
  * [GlobalReplicationStats](#globalreplicationstats)
  * [Databases](#databases)
  * [Database](#database)
  * [Namespaces](#namespaces)
  * [Namespace](#namespace)
  * [Index](#index)
  * [JsonObjectDef](#jsonobjectdef)
  * [SchemaDef](#schemadef)
  * [UpdateField](#updatefield)
  * [Query](#query)
  * [SubQuery](#subquery)
  * [EqualPositionDef](#equalpositiondef)
  * [FilterDef](#filterdef)
  * [KnnSearchParamsDef](#knnsearchparamsdef)
  * [SortDef](#sortdef)
  * [JoinedDef](#joineddef)
  * [OnDef](#ondef)
  * [AggregationsDef](#aggregationsdef)
  * [SubQueryAggregationsDef](#subqueryaggregationsdef)
  * [AggregationsSortDef](#aggregationssortdef)
  * [FtStopWordObject](#ftstopwordobject)
  * [FloatVectorConfig](#floatvectorconfig)
  * [FulltextConfig](#fulltextconfig)
  * [FulltextFieldConfig](#fulltextfieldconfig)
  * [FulltextSynonym](#fulltextsynonym)
  * [FulltextTermsBoost](#fulltexttermsboost)
  * [MetaInfo](#metainfo)
  * [MetaListResponse](#metalistresponse)
  * [MetaByKeyResponse](#metabykeyresponse)
  * [Items](#items)
  * [SuggestItems](#suggestitems)
  * [QueryConversionResponse](#queryconversionresponse)
  * [QueryItems](#queryitems)
  * [Indexes](#indexes)
  * [ExplainDef](#explaindef)
  * [SingleQueryExplainDef](#singlequeryexplaindef)
  * [MergedQueryExplainDef](#mergedqueryexplaindef)
  * [AggregationResDef](#aggregationresdef)
  * [DistincOneItemDef](#distinconeitemdef)
  * [DistinctMultiItemDef](#distinctmultiitemdef)
  * [QueryColumnDef](#querycolumndef)
  * [StatusResponse](#statusresponse)
  * [SqlStatusResponse](#sqlstatusresponse)
  * [ItemsUpdateResponse](#itemsupdateresponse)
  * [UpdateResponse](#updateresponse)
  * [DatabaseMemStats](#databasememstats)
  * [NamespaceMemStats](#namespacememstats)
  * [IndexMemStat](#indexmemstat)
  * [TextIndexStats](#textindexstats)
  * [TextIndexMemoryStats](#textindexmemorystats)
  * [EmbedderStatus](#embedderstatus)
  * [EmbedderLastError](#embedderlasterror)
  * [EmbeddersCacheMemStat](#embedderscachememstat)
  * [JoinCacheMemStats](#joincachememstats)
  * [QueryCacheMemStats](#querycachememstats)
  * [IndexCacheMemStats](#indexcachememstats)
  * [CacheMemStats](#cachememstats)
  * [ReplicationStats](#replicationstats)
  * [DatabasePerfStats](#databaseperfstats)
  * [NamespacePerfStats](#namespaceperfstats)
  * [FlushPerfStats](#flushperfstats)
  * [CommonPerfStats](#commonperfstats)
  * [UpdatePerfStats](#updateperfstats)
  * [SelectPerfStats](#selectperfstats)
  * [TransactionsPerfStats](#transactionsperfstats)
  * [QueriesPerfStats](#queriesperfstats)
  * [QueryPerfStats](#queryperfstats)
  * [LRUCachePerfStats](#lrucacheperfstats)
  * [EmbedderCachePerfStat](#embeddercacheperfstat)
  * [EmbedderPerfStat](#embedderperfstat)
  * [SystemConfigItems](#systemconfigitems)
  * [SystemConfigItem](#systemconfigitem)
  * [ProfilingConfig](#profilingconfig)
  * [LongQueriesLogging](#longquerieslogging)
  * [SelectLogging](#selectlogging)
  * [UpdateDeleteLogging](#updatedeletelogging)
  * [TransactionLogging](#transactionlogging)
  * [NamespacesConfig](#namespacesconfig)
  * [ReplicationConfig](#replicationconfig)
  * [AsyncReplicationConfig](#asyncreplicationconfig)
  * [EmbeddersConfig](#embeddersconfig)
  * [ActionCommand](#actioncommand)
  * [RestartReplicationAction](#restartreplicationaction)
  * [ResetReplicationRoleAction](#resetreplicationroleaction)
  * [SynchronizeReplicationRolesAction](#synchronizereplicationrolesaction)
  * [ApplyAsyncReplicationConfigAction](#applyasyncreplicationconfigaction)
  * [SetLeaderNodeAction](#setleadernodeaction)
  * [SetLogLevelAction](#setloglevelaction)
  * [ApplyShardingConfigAction](#applyshardingconfigaction)
  * [DropAnnStorageCacheAction](#dropannstoragecacheaction)
  * [RebuildIvfIndexAction](#rebuildivfindexaction)
  * [CreateEmbeddingsAction](#createembeddingsaction)
  * [ClearEmbeddersCacheAction](#clearembedderscacheaction)
  * [ShardingConfig](#shardingconfig)
  * [ShardingNamespaceConfig](#shardingnamespaceconfig)
  * [ShardingKeyValue](#shardingkeyvalue)
  * [BeginTransactionResponse](#begintransactionresponse)
  * [UserRoleResponse](#userroleresponse)
  * [OK](#ok)
  * [BadRequest](#badrequest)
  * [RequestTimeout](#requesttimeout)
  * [Forbidden](#forbidden)
  * [NotFound](#notfound)
  * [UnexpectedError](#unexpectederror)

<!-- tocstop -->

> Version 5.19.0

## Overview

***

**Reindexer** is an embeddable, in-memory, document-oriented database with a high-level Query builder interface.
Reindexer's goal is to provide fast search with complex queries.
Reindexer is compact, fast and it does not have heavy dependencies.


## Path Table

| Method | Path | Description |
| --- | --- | --- |
| GET | [/db](#getdb) | List available databases |
| POST | [/db](#postdb) | Create new database |
| DELETE | [/db/{database}](#deletedbdatabase) | Drop database |
| GET | [/db/{database}/namespaces](#getdbdatabasenamespaces) | List available namespaces |
| POST | [/db/{database}/namespaces](#postdbdatabasenamespaces) | Create namespace |
| GET | [/db/{database}/namespaces/{name}](#getdbdatabasenamespacesname) | Get namespace description |
| DELETE | [/db/{database}/namespaces/{name}](#deletedbdatabasenamespacesname) | Drop namespace |
| DELETE | [/db/{database}/namespaces/{name}/truncate](#deletedbdatabasenamespacesnametruncate) | Truncate namespace |
| GET | [/db/{database}/namespaces/{name}/rename/{newname}](#getdbdatabasenamespacesnamerenamenewname) | Rename namespace |
| GET | [/db/{database}/namespaces/{name}/metalist](#getdbdatabasenamespacesnamemetalist) | Get list of namespace's meta info |
| GET | [/db/{database}/namespaces/{name}/metabykey/{key}](#getdbdatabasenamespacesnamemetabykeykey) | Get namespace's meta info by key |
| DELETE | [/db/{database}/namespaces/{name}/metabykey/{key}](#deletedbdatabasenamespacesnamemetabykeykey) | Remove namespace's meta info for key |
| PUT | [/db/{database}/namespaces/{name}/metabykey](#putdbdatabasenamespacesnamemetabykey) | Put namespace's meta info with specified key and value |
| GET | [/db/{database}/namespaces/{name}/items](#getdbdatabasenamespacesnameitems) | Get documents from namespace |
| PUT | [/db/{database}/namespaces/{name}/items](#putdbdatabasenamespacesnameitems) | Update documents in namespace |
| POST | [/db/{database}/namespaces/{name}/items](#postdbdatabasenamespacesnameitems) | Insert documents to namespace |
| DELETE | [/db/{database}/namespaces/{name}/items](#deletedbdatabasenamespacesnameitems) | Delete documents from namespace |
| PATCH | [/db/{database}/namespaces/{name}/items](#patchdbdatabasenamespacesnameitems) | Upsert documents in namespace |
| GET | [/db/{database}/namespaces/{name}/indexes](#getdbdatabasenamespacesnameindexes) | List available indexes |
| PUT | [/db/{database}/namespaces/{name}/indexes](#putdbdatabasenamespacesnameindexes) | Update index in namespace |
| POST | [/db/{database}/namespaces/{name}/indexes](#postdbdatabasenamespacesnameindexes) | Add new index to namespace |
| DELETE | [/db/{database}/namespaces/{name}/indexes/{indexname}](#deletedbdatabasenamespacesnameindexesindexname) | Drop index from namespace |
| GET | [/db/{database}/namespaces/{name}/schema](#getdbdatabasenamespacesnameschema) | Get namespace schema |
| PUT | [/db/{database}/namespaces/{name}/schema](#putdbdatabasenamespacesnameschema) | Set namespace schema |
| GET | [/db/{database}/protobuf_schema](#getdbdatabaseprotobuf_schema) | Get protobuf communication parameters schema |
| POST | [/query/convert/sql](#postqueryconvertsql) | Convert SQL query |
| POST | [/query/convert/dsl](#postqueryconvertdsl) | Convert DSL query |
| GET | [/db/{database}/query](#getdbdatabasequery) | Query documents from namespace |
| PUT | [/db/{database}/query](#putdbdatabasequery) | Update documents in namespace |
| POST | [/db/{database}/query](#postdbdatabasequery) | Query documents from namespace |
| DELETE | [/db/{database}/query](#deletedbdatabasequery) | Delete documents from namespace |
| POST | [/db/{database}/namespaces/{name}/transactions/begin](#postdbdatabasenamespacesnametransactionsbegin) | Begin transaction to namespace |
| POST | [/db/{database}/transactions/{tx_id}/commit](#postdbdatabasetransactionstx_idcommit) | Commit transaction |
| POST | [/db/{database}/transactions/{tx_id}/rollback](#postdbdatabasetransactionstx_idrollback) | Rollback transaction |
| PUT | [/db/{database}/transactions/{tx_id}/items](#putdbdatabasetransactionstx_iditems) | Update documents in namespace via transaction |
| POST | [/db/{database}/transactions/{tx_id}/items](#postdbdatabasetransactionstx_iditems) | Insert documents to namespace via transaction |
| DELETE | [/db/{database}/transactions/{tx_id}/items](#deletedbdatabasetransactionstx_iditems) | Delete documents from namespace via transaction |
| PATCH | [/db/{database}/transactions/{tx_id}/items](#patchdbdatabasetransactionstx_iditems) | Upsert documents in namespace via transaction |
| GET | [/db/{database}/transactions/{tx_id}/query](#getdbdatabasetransactionstx_idquery) | Delete/update queries for transactions |
| DELETE | [/db/{database}/transactions/{tx_id}/query](#deletedbdatabasetransactionstx_idquery) | Delete documents from namespace (transactions) |
| GET | [/db/{database}/suggest](#getdbdatabasesuggest) | Suggest for autocompletion of SQL query |
| POST | [/db/{database}/sqlquery](#postdbdatabasesqlquery) | Query documents from namespace |
| GET | [/logging/{component}/config](#getloggingcomponentconfig) | Get logger configuration |
| PUT | [/logging/{component}/config](#putloggingcomponentconfig) | Update logger configuration |
| GET | [/check](#getcheck) | Get system information |
| POST | [/allocator/drop_cache](#postallocatordrop_cache) | Try to release free memory back to the operating system for reuse by other applications. |
| GET | [/allocator/info](#getallocatorinfo) | Get memory usage information |
| GET | [/user/role](#getuserrole) | Get user role |
| GET | [/db/{database}/namespaces/%23activitystats/items](#getdbdatabasenamespaces23activitystatsitems) | Get activity stats information |
| GET | [/db/{database}/namespaces/%23clientsstats/items](#getdbdatabasenamespaces23clientsstatsitems) | Get client connection information |
| GET | [/db/{database}/namespaces/%23replicationstats/items](#getdbdatabasenamespaces23replicationstatsitems) | Get replication statistics |
| GET | [/db/{database}/namespaces/%23memstats/items](#getdbdatabasenamespaces23memstatsitems) | Get memory stats information |
| GET | [/db/{database}/namespaces/%23perfstats/items](#getdbdatabasenamespaces23perfstatsitems) | Get performance stats information |
| GET | [/db/{database}/namespaces/%23queriesperfstats/items](#getdbdatabasenamespaces23queriesperfstatsitems) | Get SELECT queries performance stats information |
| GET | [/db/{database}/namespaces/%23config/items](#getdbdatabasenamespaces23configitems) | Get system configs |
| PUT | [/db/{database}/namespaces/%23config/items](#putdbdatabasenamespaces23configitems) | Update system config |
| GET | [/db/default_configs](#getdbdefault_configs) | Get default system configs |

## Reference Table

| Name | Path | Description |
| --- | --- | --- |
| LoggerConfig | [LoggerConfig](#loggerconfig) |  |
| LoggerLevelConfig | [LoggerLevelConfig](#loggerlevelconfig) |  |
| SysInfo | [SysInfo](#sysinfo) |  |
| ActivityStats | [ActivityStats](#activitystats) |  |
| ClientsStats | [ClientsStats](#clientsstats) |  |
| ReplicationSyncStat | [ReplicationSyncStat](#replicationsyncstat) |  |
| ReplicationError | [ReplicationError](#replicationerror) |  |
| GlobalReplicationStats | [GlobalReplicationStats](#globalreplicationstats) |  |
| Databases | [Databases](#databases) |  |
| Database | [Database](#database) |  |
| Namespaces | [Namespaces](#namespaces) |  |
| Namespace | [Namespace](#namespace) |  |
| Index | [Index](#index) |  |
| JsonObjectDef | [JsonObjectDef](#jsonobjectdef) |  |
| SchemaDef | [SchemaDef](#schemadef) |  |
| UpdateField | [UpdateField](#updatefield) |  |
| Query | [Query](#query) |  |
| SubQuery | [SubQuery](#subquery) | Subquery object. It must contain either 'select_filters' for the single field, single aggregation or must be matched against 'is null'/'is not null conditions' |
| EqualPositionDef | [EqualPositionDef](#equalpositiondef) | Array fields to be searched with equal array indexes |
| FilterDef | [FilterDef](#filterdef) | If contains 'filters' then cannot contain 'cond', 'field' and 'value'. If not contains 'filters' then 'field' and 'cond' are required |
| KnnSearchParamsDef | [KnnSearchParamsDef](#knnsearchparamsdef) | Parameters for KNN search. Bruteforce and IVF require k and/or radius. HNSW streaming omits both and uses query limit/offset instead |
| SortDef | [SortDef](#sortdef) | Specifies results sorting order |
| JoinedDef | [JoinedDef](#joineddef) |  |
| OnDef | [OnDef](#ondef) |  |
| AggregationsDef | [AggregationsDef](#aggregationsdef) |  |
| SubQueryAggregationsDef | [SubQueryAggregationsDef](#subqueryaggregationsdef) |  |
| AggregationsSortDef | [AggregationsSortDef](#aggregationssortdef) | Specifies facet aggregations results sorting order |
| FtStopWordObject | [FtStopWordObject](#ftstopwordobject) |  |
| FloatVectorConfig | [FloatVectorConfig](#floatvectorconfig) | Float Vector Index configuration |
| FulltextConfig | [FulltextConfig](#fulltextconfig) | Fulltext Index configuration |
| FulltextFieldConfig | [FulltextFieldConfig](#fulltextfieldconfig) | Configuration for certain field if it differ from whole index configuration |
| FulltextSynonym | [FulltextSynonym](#fulltextsynonym) | Fulltext synonym definition |
| FulltextTermsBoost | [FulltextTermsBoost](#fulltexttermsboost) | Fulltext terms boost definition |
| MetaInfo | [MetaInfo](#metainfo) | Meta info to be set |
| MetaListResponse | [MetaListResponse](#metalistresponse) | List of meta info of the specified namespace |
| MetaByKeyResponse | [MetaByKeyResponse](#metabykeyresponse) | Meta info of the specified namespace |
| Items | [Items](#items) |  |
| SuggestItems | [SuggestItems](#suggestitems) |  |
| QueryConversionResponse | [QueryConversionResponse](#queryconversionresponse) |  |
| QueryItems | [QueryItems](#queryitems) |  |
| Indexes | [Indexes](#indexes) |  |
| ExplainDef | [ExplainDef](#explaindef) |  |
| SingleQueryExplainDef | [SingleQueryExplainDef](#singlequeryexplaindef) | Explanations of query execution |
| MergedQueryExplainDef | [MergedQueryExplainDef](#mergedqueryexplaindef) |  |
| AggregationResDef | [AggregationResDef](#aggregationresdef) |  |
| DistincOneItemDef | [DistincOneItemDef](#distinconeitemdef) |  |
| DistinctMultiItemDef | [DistinctMultiItemDef](#distinctmultiitemdef) | Distinct fields values |
| QueryColumnDef | [QueryColumnDef](#querycolumndef) | Query columns for table outputs |
| StatusResponse | [StatusResponse](#statusresponse) |  |
| SqlStatusResponse | [SqlStatusResponse](#sqlstatusresponse) |  |
| ItemsUpdateResponse | [ItemsUpdateResponse](#itemsupdateresponse) |  |
| UpdateResponse | [UpdateResponse](#updateresponse) |  |
| DatabaseMemStats | [DatabaseMemStats](#databasememstats) |  |
| NamespaceMemStats | [NamespaceMemStats](#namespacememstats) |  |
| IndexMemStat | [IndexMemStat](#indexmemstat) |  |
| TextIndexStats | [TextIndexStats](#textindexstats) |  |
| TextIndexMemoryStats | [TextIndexMemoryStats](#textindexmemorystats) | Memory estimates in bytes. All fields except postings_capacity_size and packed_data_size add up to indexing_struct_size. Source strings and query cache are reported separately. Allocator overhead and old posting lists temporarily retained by concurrent readers are excluded |
| EmbedderStatus | [EmbedderStatus](#embedderstatus) |  |
| EmbedderLastError | [EmbedderLastError](#embedderlasterror) |  |
| EmbeddersCacheMemStat | [EmbeddersCacheMemStat](#embedderscachememstat) |  |
| JoinCacheMemStats | [JoinCacheMemStats](#joincachememstats) | Join cache stats. Stores results of selects to right table by ON condition |
| QueryCacheMemStats | [QueryCacheMemStats](#querycachememstats) by Where conditions |
| IndexCacheMemStats | [IndexCacheMemStats](#indexcachememstats) keys |
| CacheMemStats | [CacheMemStats](#cachememstats) |  |
| ReplicationStats | [ReplicationStats](#replicationstats) | State of namespace replication |
| DatabasePerfStats | [DatabasePerfStats](#databaseperfstats) |  |
| NamespacePerfStats | [NamespacePerfStats](#namespaceperfstats) |  |
| FlushPerfStats | [FlushPerfStats](#flushperfstats) | Performance of asynchronous storage flushes. A flush can write multiple batches. |
| CommonPerfStats | [CommonPerfStats](#commonperfstats) |  |
| UpdatePerfStats | [UpdatePerfStats](#updateperfstats) | Performance statistics for update operations |
| SelectPerfStats | [SelectPerfStats](#selectperfstats) | Performance statistics for select operations |
| TransactionsPerfStats | [TransactionsPerfStats](#transactionsperfstats) | Performance statistics for transactions |
| QueriesPerfStats | [QueriesPerfStats](#queriesperfstats) |  |
| QueryPerfStats | [QueryPerfStats](#queryperfstats) | Performance statistics per each query |
| LRUCachePerfStats | [LRUCachePerfStats](#lrucacheperfstats) | Performance statistics for specific LRU-cache instance |
| EmbedderCachePerfStat | [EmbedderCachePerfStat](#embeddercacheperfstat) | Performance statistics for specific Embedder LRU-cache instance |
| EmbedderPerfStat | [EmbedderPerfStat](#embedderperfstat) |  |
| SystemConfigItems | [SystemConfigItems](#systemconfigitems) |  |
| SystemConfigItem | [SystemConfigItem](#systemconfigitem) |  |
| ProfilingConfig | [ProfilingConfig](#profilingconfig) |  |
| LongQueriesLogging | [LongQueriesLogging](#longquerieslogging) | Parameters for logging long queries and transactions |
| SelectLogging | [SelectLogging](#selectlogging) |  |
| UpdateDeleteLogging | [UpdateDeleteLogging](#updatedeletelogging) |  |
| TransactionLogging | [TransactionLogging](#transactionlogging) |  |
| NamespacesConfig | [NamespacesConfig](#namespacesconfig) |  |
| ReplicationConfig | [ReplicationConfig](#replicationconfig) |  |
| AsyncReplicationConfig | [AsyncReplicationConfig](#asyncreplicationconfig) | Outgoing async replication settings. In a multi-node RAFT cluster the elected leader distributes all settings except the local `role`. |
| EmbeddersConfig | [EmbeddersConfig](#embeddersconfig) |  |
| ActionCommand | [ActionCommand](#actioncommand) | To run a command, upsert a `#config` item with `type` set to `action`. Put the command name and its parameters in the `action` object. |
| RestartReplicationAction | [RestartReplicationAction](#restartreplicationaction) | Restarts outgoing asynchronous replication on this node using its current settings. |
| ResetReplicationRoleAction | [ResetReplicationRoleAction](#resetreplicationroleaction) | Clears the follower role of asynchronously replicated namespaces so clients can write to them again. |
| SynchronizeReplicationRolesAction | [SynchronizeReplicationRolesAction](#synchronizereplicationrolesaction) | Run this command on the async replication leader. It clears the `simple_replica` role on a configured follower when the namespace still belongs to this leader but is outside that follower's replication list. To release namespaces replicated into a secondary RAFT cluster, run `reset_replication_role` on its leader. |
| ApplyAsyncReplicationConfigAction | [ApplyAsyncReplicationConfigAction](#applyasyncreplicationconfigaction) | Replaces the shared async replication settings. Omitted settings revert to their defaults. Each node keeps its own `role`. A standalone node applies the change locally. In a RAFT cluster, followers forward the request to the leader. The request succeeds when a majority of members, including the member you contacted, have applied the change. Offline members receive the settings when they reconnect. |
| SetLeaderNodeAction | [SetLeaderNodeAction](#setleadernodeaction) | Requests that the specified cluster member become the next RAFT leader. |
| SetLogLevelAction | [SetLogLevelAction](#setloglevelaction) | Changes the replication log level on this node at runtime. |
| ApplyShardingConfigAction | [ApplyShardingConfigAction](#applyshardingconfigaction) | Applies the sharding configuration across the shards by default. To disable sharding on this node only, set `locally` to `true` and omit `config`. |
| DropAnnStorageCacheAction | [DropAnnStorageCacheAction](#dropannstoragecacheaction) | Removes the on-disk cache used to load approximate nearest neighbor indexes at startup. |
| RebuildIvfIndexAction | [RebuildIvfIndexAction](#rebuildivfindexaction) | Retrains the centroids of the selected IVF vector indexes using their current vectors. |
| CreateEmbeddingsAction | [CreateEmbeddingsAction](#createembeddingsaction) | Creates or updates embeddings in existing documents on this node. Each field's upsert embedder and embedding strategy determine which vectors are updated. |
| ClearEmbeddersCacheAction | [ClearEmbeddersCacheAction](#clearembedderscacheaction) | Clears cached embeddings for the specified cache tag. |
| ShardingConfig | [ShardingConfig](#shardingconfig) | Defines the shards and how documents are routed between them. |
| ShardingNamespaceConfig | [ShardingNamespaceConfig](#shardingnamespaceconfig) | Routes a namespace's documents by the value of its sharding index. |
| ShardingKeyValue | [ShardingKeyValue](#shardingkeyvalue) | A single sharding key value used on its own or as the endpoint of an inclusive range. |
| BeginTransactionResponse | [BeginTransactionResponse](#begintransactionresponse) |  |
| UserRoleResponse | [UserRoleResponse](#userroleresponse) |  |
| OK | [OK](#ok) | Successful operation |
| BadRequest | [BadRequest](#badrequest) | Invalid arguments supplied |
| RequestTimeout | [RequestTimeout](#requesttimeout) | Context timeout |
| Forbidden | [Forbidden](#forbidden) | Forbidden |
| NotFound | [NotFound](#notfound) | Entry not found |
| UnexpectedError | [UnexpectedError](#unexpectederror) | Unexpected internal error |

## Path Details

***

### List available databases

```
[GET]/db
```


This operation will return list of all available databases.  


#### Parameters(Query)

```ts
sort_order?: enum[asc, desc]
```

#### Responses

- 200 successful operation

`application/json`

```ts
{
  // Total count of databases
  total_items?: integer
  // Name of database
  items?: string[]
}
```

- 400 Invalid arguments supplied

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 403 Forbidden

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 404 Entry not found

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 408 Context timeout

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 500 Unexpected internal error

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

***

### Create new database

```
[POST]/db
```


This operation will create new database. If database already exists, then error will be returned.  


#### RequestBody

- */*

```ts
{
  // Name of database
  name?: string
}
```

#### Responses

- 200 Successful operation

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 400 Invalid arguments supplied

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 403 Forbidden

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 404 Entry not found

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 408 Context timeout

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 500 Unexpected internal error

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

***

### Drop database

```
[DELETE]/db/{database}
```


This operation will remove entire database from memory and disk. All data, including namespaces, their documents and indexes will be erased. Can not be undone. USE WITH CAUTION.

#### Responses

- 200 Successful operation

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 400 Invalid arguments supplied

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 403 Forbidden

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 404 Entry not found

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 408 Context timeout

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 500 Unexpected internal error

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

***

### List available namespaces

```
[GET]/db/{database}/namespaces
```


This operation will list all available namespaces in specified database.  
If database does not exist, then error will be returned.  


#### Parameters(Query)

```ts
sort_order?: enum[asc, desc]
```

#### Responses

- 200 successful operation

`application/json`

```ts
{
  items: {
    // Name of namespace
    name?: string
  }[]
  // Total count of namespaces
  total_items?: integer
}
```

- 400 Invalid arguments supplied

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 403 Forbidden

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 404 Entry not found

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 408 Context timeout

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 500 Unexpected internal error

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

***

### Create namespace

```
[POST]/db/{database}/namespaces
```


Creates a new namespace in the specified database.  
Returns HTTP 400 if a namespace with the same name is already open  
or has existing storage on disk, including after it was closed.  


#### RequestBody

- */*

```ts
{
  // Name of namespace
  name?: string
  storage: {
    // If true, then documents will be stored to disc storage, else all data will be lost on server shutdown
    enabled?: boolean
  }
  indexes: {
    // Name of index, can contains letters, digits and underscores
    name: string //default: id
    json_paths?: string //default: id[]
    // Field data type
    field_type: enum[int, int64, double, string, bool, composite, point]
    // Index structure type
    index_type: enum[hash, tree, text, rtree, ttl, -] //default: hash
    // Specify, time to live for ttl index, in seconds
    expire_after?: integer
    // Specifies, that index is primary key. The update operations will checks, that PK field is unique. The namespace MUST have only 1 PK index
    is_pk?: boolean
    // Specifies, that index is array. Array indexes can work with array fields, or work with multiple fields
    is_array?: boolean
    // Reduces the index size. For hash and tree it will save ~8 bytes per unique key value. Useful for indexes with high selectivity, but for tree and hash indexes with low selectivity can seriously decrease update performance;
    is_dense?: boolean
    // Reduces the index size. Allows to save ~(`stored_type_size` * `namespace_items_count`) bytes, where `stored_type_size` is the size of the type stored in the index, and `namespace_items_count` is the number of items in the namespace. May reduce performance;
    is_no_column?: boolean
    // Value of index may not present in the document, and therefore, reduce data size but decreases speed operations on index
    is_sparse?: boolean
    // Algorithm to construct RTree index
    rtree_type?: enum[linear, quadratic, greene, rstar] //default: rstar
    // Use simple tag instead of actual index, which will notice rx about possible field name for strict policies
    is_simple_tag?: boolean
    // String collate mode
    collate_mode?: enum[none, ascii, utf8, numeric] //default: none
    // Sort order letters
    sort_order_letters?: string
    config?: FulltextConfig | FloatVectorConfig
    // Optional SQL WHERE expression without the WHERE keyword. Supported only
    // for fulltext indexes, including sparse and composite fulltext indexes.
    // Only documents matching the condition are included in the index.
    // The condition cannot reference fulltext, geospatial, or float vector indexes.
    // Empty or whitespace-only strings are rejected. Omit this property to create
    // an unconditional index or to remove a condition via UpdateIndex.
    // AddIndex without this property preserves the condition of an existing
    // compatible index. An explicitly specified condition must match the existing
    // one; use UpdateIndex to change it.
    // 
    indexing_condition?: string
  }[]
}
```

#### Responses

- 200 Successful operation

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 400 Invalid arguments supplied

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 403 Forbidden

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 404 Entry not found

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 408 Context timeout

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 500 Unexpected internal error

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

***

### Get namespace description

```
[GET]/db/{database}/namespaces/{name}
```


This operation will return specified namespace description, including options of namespace, and available indexes  


#### Responses

- 200 successful operation

`application/json`

```ts
{
  // Name of namespace
  name?: string
  storage: {
    // If true, then documents will be stored to disc storage, else all data will be lost on server shutdown
    enabled?: boolean
  }
  indexes: {
    // Name of index, can contains letters, digits and underscores
    name: string //default: id
    json_paths?: string //default: id[]
    // Field data type
    field_type: enum[int, int64, double, string, bool, composite, point]
    // Index structure type
    index_type: enum[hash, tree, text, rtree, ttl, -] //default: hash
    // Specify, time to live for ttl index, in seconds
    expire_after?: integer
    // Specifies, that index is primary key. The update operations will checks, that PK field is unique. The namespace MUST have only 1 PK index
    is_pk?: boolean
    // Specifies, that index is array. Array indexes can work with array fields, or work with multiple fields
    is_array?: boolean
    // Reduces the index size. For hash and tree it will save ~8 bytes per unique key value. Useful for indexes with high selectivity, but for tree and hash indexes with low selectivity can seriously decrease update performance;
    is_dense?: boolean
    // Reduces the index size. Allows to save ~(`stored_type_size` * `namespace_items_count`) bytes, where `stored_type_size` is the size of the type stored in the index, and `namespace_items_count` is the number of items in the namespace. May reduce performance;
    is_no_column?: boolean
    // Value of index may not present in the document, and therefore, reduce data size but decreases speed operations on index
    is_sparse?: boolean
    // Algorithm to construct RTree index
    rtree_type?: enum[linear, quadratic, greene, rstar] //default: rstar
    // Use simple tag instead of actual index, which will notice rx about possible field name for strict policies
    is_simple_tag?: boolean
    // String collate mode
    collate_mode?: enum[none, ascii, utf8, numeric] //default: none
    // Sort order letters
    sort_order_letters?: string
    config?: FulltextConfig | FloatVectorConfig
    // Optional SQL WHERE expression without the WHERE keyword. Supported only
    // for fulltext indexes, including sparse and composite fulltext indexes.
    // Only documents matching the condition are included in the index.
    // The condition cannot reference fulltext, geospatial, or float vector indexes.
    // Empty or whitespace-only strings are rejected. Omit this property to create
    // an unconditional index or to remove a condition via UpdateIndex.
    // AddIndex without this property preserves the condition of an existing
    // compatible index. An explicitly specified condition must match the existing
    // one; use UpdateIndex to change it.
    // 
    indexing_condition?: string
  }[]
}
```

- 400 Invalid arguments supplied

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 403 Forbidden

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 404 Entry not found

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 408 Context timeout

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 500 Unexpected internal error

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

***

### Drop namespace

```
[DELETE]/db/{database}/namespaces/{name}
```


This operation will delete namespace completely from memory and disk.  
All documents, indexes and metadata from namespace will be removed.  
Can not be undone. USE WITH CAUTION.  


#### Responses

- 200 Successful operation

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 400 Invalid arguments supplied

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 403 Forbidden

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 404 Entry not found

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 408 Context timeout

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 500 Unexpected internal error

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

***

### Truncate namespace

```
[DELETE]/db/{database}/namespaces/{name}/truncate
```


This operation will delete all items from namespace.  


#### Responses

- 200 Successful operation

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 400 Invalid arguments supplied

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 403 Forbidden

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 404 Entry not found

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 408 Context timeout

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 500 Unexpected internal error

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

***

### Rename namespace

```
[GET]/db/{database}/namespaces/{name}/rename/{newname}
```


This operation will rename namespace.  


#### Responses

- 200 Successful operation

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 400 Invalid arguments supplied

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 403 Forbidden

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 404 Entry not found

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 408 Context timeout

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 500 Unexpected internal error

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

***

### Get list of namespace's meta info

```
[GET]/db/{database}/namespaces/{name}/metalist
```


Lists the namespace's metadata keys. In system namespaces, keys starting with `_CONFIG_SOURCE_` are reserved and unavailable through the public metadata API.  


#### Parameters(Query)

```ts
sort_order?: enum[asc, desc]
```

```ts
with_values?: boolean
```

```ts
offset?: integer
```

```ts
limit?: integer
```

#### Responses

- 200 successful operation

`application/json`

```ts
// List of meta info of the specified namespace
{
  // Total count of meta info in the namespace
  total_items: integer
  meta: {
    key: string
    // Optional: Provided if 'with_values' = true
    value?: string
  }[]
}
```

- 400 Invalid arguments supplied

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 403 Forbidden

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 404 Entry not found

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 408 Context timeout

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 500 Unexpected internal error

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

***

### Get namespace's meta info by key

```
[GET]/db/{database}/namespaces/{name}/metabykey/{key}
```


This operation will return value of namespace's meta with specified key  


#### Responses

- 200 Successful operation

`application/json`

```ts
// Meta info of the specified namespace
{
  key: string
  value: string
}
```

- 400 Invalid arguments supplied

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 403 Forbidden

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 404 Entry not found

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 408 Context timeout

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 500 Unexpected internal error

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

***

### Remove namespace's meta info for key

```
[DELETE]/db/{database}/namespaces/{name}/metabykey/{key}
```


This operation will remove meta with specified key from namespace  


#### Responses

- 200 Successful operation

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 400 Invalid arguments supplied

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 403 Forbidden

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 404 Entry not found

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 408 Context timeout

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 500 Unexpected internal error

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

***

### Put namespace's meta info with specified key and value

```
[PUT]/db/{database}/namespaces/{name}/metabykey
```


This operation will set namespace's meta with specified key and value  


#### RequestBody

- */*

```ts
// Meta info to be set
{
  key: string
  value: string
}
```

#### Responses

- 200 successful operation

`application/json`

```ts
{
  // Count of updated items
  updated?: integer
}
```

- 400 Invalid arguments supplied

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 403 Forbidden

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 404 Entry not found

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 408 Context timeout

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 500 Unexpected internal error

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

***

### Get documents from namespace

```
[GET]/db/{database}/namespaces/{name}/items
```


This operation will select documents from namespace with specified filters, and sort them by specified sort order. Paging with limit and offset are supported.  


#### Parameters(Query)

```ts
limit?: integer
```

```ts
offset?: integer
```

```ts
sort_field?: string
```

```ts
sort_order?: enum[asc, desc]
```

```ts
filter?: string
```

```ts
fields?: string
```

```ts
format?: enum[json, msgpack, protobuf, csv-file]
```

```ts
sharding?: enum[true, false]
```

```ts
with_shard_ids?: enum[true, false]
```

```ts
with_vectors?: enum[true, false]
```

```ts
with_columns?: enum[true, false]
```

```ts
width?: integer
```

#### Responses

- 200 successful operation

`application/json`

```ts
{
  // Total count of documents, matched specified filters
  total_items?: integer
  items: {
  }[]
}
```

- 400 Invalid arguments supplied

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 403 Forbidden

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 404 Entry not found

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 408 Context timeout

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 500 Unexpected internal error

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

***

### Update documents in namespace

```
[PUT]/db/{database}/namespaces/{name}/items
```


This operation will UPDATE documents in namespace, by their primary keys.  
Each document should be in request body as separate JSON object, e.g.  
```  
{"id":100, "name": "Pet"}  
{"id":101, "name": "Dog"}  
...  
```  


#### Parameters(Query)

```ts
precepts?: string[]
```

```ts
format?: enum[json, msgpack, protobuf]
```

#### RequestBody

- */*

```ts
{
}
```

#### Responses

- 200 successful operation

`application/json`

```ts
{
  // Count of updated items
  updated?: integer
  items: {
  }[]
}
```

- 400 Invalid arguments supplied

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 403 Forbidden

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 404 Entry not found

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 408 Context timeout

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 500 Unexpected internal error

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

***

### Insert documents to namespace

```
[POST]/db/{database}/namespaces/{name}/items
```


This operation will INSERT documents to namespace, by their primary keys.  
Each document should be in request body as separate JSON object, e.g.  
```  
{"id":100, "name": "Pet"}  
{"id":101, "name": "Dog"}  
...  
```  


#### Parameters(Query)

```ts
precepts?: string[]
```

```ts
format?: enum[json, msgpack, protobuf]
```

#### RequestBody

- */*

```ts
{
}
```

#### Responses

- 200 successful operation

`application/json`

```ts
{
  // Count of updated items
  updated?: integer
  items: {
  }[]
}
```

- 400 Invalid arguments supplied

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 403 Forbidden

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 404 Entry not found

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 408 Context timeout

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 500 Unexpected internal error

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

***

### Delete documents from namespace

```
[DELETE]/db/{database}/namespaces/{name}/items
```


This operation will DELETE documents from namespace, by their primary keys.  
Each document should be in request body as separate JSON object, e.g.  
```  
{"id":100}  
{"id":101}  
...  
```  


#### Parameters(Query)

```ts
precepts?: string[]
```

#### RequestBody

- */*

```ts
{
}
```

#### Responses

- 200 successful operation

`application/json`

```ts
{
  // Count of updated items
  updated?: integer
  items: {
  }[]
}
```

- 400 Invalid arguments supplied

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 403 Forbidden

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 404 Entry not found

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 408 Context timeout

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 500 Unexpected internal error

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

***

### Upsert documents in namespace

```
[PATCH]/db/{database}/namespaces/{name}/items
```


This operation will UPSERT documents in namespace, by their primary keys.  
Each document should be in request body as separate JSON object, e.g.  
```  
{"id":100, "name": "Pet"}  
{"id":101, "name": "Dog"}  
...  
```  


#### Parameters(Query)

```ts
precepts?: string[]
```

```ts
format?: enum[json, msgpack, protobuf]
```

#### RequestBody

- */*

```ts
{
}
```

#### Responses

- 200 successful operation

`application/json`

```ts
{
  // Count of updated items
  updated?: integer
  items: {
  }[]
}
```

- 400 Invalid arguments supplied

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 403 Forbidden

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 404 Entry not found

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 408 Context timeout

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 500 Unexpected internal error

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

***

### List available indexes

```
[GET]/db/{database}/namespaces/{name}/indexes
```


This operation will return list of available indexes, from specified database and namespace.  


#### Responses

- 200 successful operation

`application/json`

```ts
{
  items: {
    // Name of index, can contains letters, digits and underscores
    name: string //default: id
    json_paths?: string //default: id[]
    // Field data type
    field_type: enum[int, int64, double, string, bool, composite, point]
    // Index structure type
    index_type: enum[hash, tree, text, rtree, ttl, -] //default: hash
    // Specify, time to live for ttl index, in seconds
    expire_after?: integer
    // Specifies, that index is primary key. The update operations will checks, that PK field is unique. The namespace MUST have only 1 PK index
    is_pk?: boolean
    // Specifies, that index is array. Array indexes can work with array fields, or work with multiple fields
    is_array?: boolean
    // Reduces the index size. For hash and tree it will save ~8 bytes per unique key value. Useful for indexes with high selectivity, but for tree and hash indexes with low selectivity can seriously decrease update performance;
    is_dense?: boolean
    // Reduces the index size. Allows to save ~(`stored_type_size` * `namespace_items_count`) bytes, where `stored_type_size` is the size of the type stored in the index, and `namespace_items_count` is the number of items in the namespace. May reduce performance;
    is_no_column?: boolean
    // Value of index may not present in the document, and therefore, reduce data size but decreases speed operations on index
    is_sparse?: boolean
    // Algorithm to construct RTree index
    rtree_type?: enum[linear, quadratic, greene, rstar] //default: rstar
    // Use simple tag instead of actual index, which will notice rx about possible field name for strict policies
    is_simple_tag?: boolean
    // String collate mode
    collate_mode?: enum[none, ascii, utf8, numeric] //default: none
    // Sort order letters
    sort_order_letters?: string
    config?: FulltextConfig | FloatVectorConfig
    // Optional SQL WHERE expression without the WHERE keyword. Supported only
    // for fulltext indexes, including sparse and composite fulltext indexes.
    // Only documents matching the condition are included in the index.
    // The condition cannot reference fulltext, geospatial, or float vector indexes.
    // Empty or whitespace-only strings are rejected. Omit this property to create
    // an unconditional index or to remove a condition via UpdateIndex.
    // AddIndex without this property preserves the condition of an existing
    // compatible index. An explicitly specified condition must match the existing
    // one; use UpdateIndex to change it.
    // 
    indexing_condition?: string
  }[]
  // Total count of indexes
  total_items?: integer
}
```

- 400 Invalid arguments supplied

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 403 Forbidden

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 404 Entry not found

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 408 Context timeout

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 500 Unexpected internal error

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

***

### Update index in namespace

```
[PUT]/db/{database}/namespaces/{name}/indexes
```


This operation will update index parameters. E.g. type of field or type of index.  
Operation synchronous, so it can take long time, if namespace contains bunch of documents  


#### RequestBody

- */*

```ts
{
  // Name of index, can contains letters, digits and underscores
  name: string //default: id
  json_paths?: string //default: id[]
  // Field data type
  field_type: enum[int, int64, double, string, bool, composite, point]
  // Index structure type
  index_type: enum[hash, tree, text, rtree, ttl, -] //default: hash
  // Specify, time to live for ttl index, in seconds
  expire_after?: integer
  // Specifies, that index is primary key. The update operations will checks, that PK field is unique. The namespace MUST have only 1 PK index
  is_pk?: boolean
  // Specifies, that index is array. Array indexes can work with array fields, or work with multiple fields
  is_array?: boolean
  // Reduces the index size. For hash and tree it will save ~8 bytes per unique key value. Useful for indexes with high selectivity, but for tree and hash indexes with low selectivity can seriously decrease update performance;
  is_dense?: boolean
  // Reduces the index size. Allows to save ~(`stored_type_size` * `namespace_items_count`) bytes, where `stored_type_size` is the size of the type stored in the index, and `namespace_items_count` is the number of items in the namespace. May reduce performance;
  is_no_column?: boolean
  // Value of index may not present in the document, and therefore, reduce data size but decreases speed operations on index
  is_sparse?: boolean
  // Algorithm to construct RTree index
  rtree_type?: enum[linear, quadratic, greene, rstar] //default: rstar
  // Use simple tag instead of actual index, which will notice rx about possible field name for strict policies
  is_simple_tag?: boolean
  // String collate mode
  collate_mode?: enum[none, ascii, utf8, numeric] //default: none
  // Sort order letters
  sort_order_letters?: string
  config?: FulltextConfig | FloatVectorConfig
  // Optional SQL WHERE expression without the WHERE keyword. Supported only
  // for fulltext indexes, including sparse and composite fulltext indexes.
  // Only documents matching the condition are included in the index.
  // The condition cannot reference fulltext, geospatial, or float vector indexes.
  // Empty or whitespace-only strings are rejected. Omit this property to create
  // an unconditional index or to remove a condition via UpdateIndex.
  // AddIndex without this property preserves the condition of an existing
  // compatible index. An explicitly specified condition must match the existing
  // one; use UpdateIndex to change it.
  // 
  indexing_condition?: string
}
```

#### Responses

- 200 Successful operation

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 400 Invalid arguments supplied

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 403 Forbidden

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 404 Entry not found

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 408 Context timeout

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 500 Unexpected internal error

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

***

### Add new index to namespace

```
[POST]/db/{database}/namespaces/{name}/indexes
```


This operation will create new index. If index already exists with different parameters, then error will be returned.  
Operation synchronous, so it can take long time, if namespace contains bunch of documents.  


#### RequestBody

- */*

```ts
{
  // Name of index, can contains letters, digits and underscores
  name: string //default: id
  json_paths?: string //default: id[]
  // Field data type
  field_type: enum[int, int64, double, string, bool, composite, point]
  // Index structure type
  index_type: enum[hash, tree, text, rtree, ttl, -] //default: hash
  // Specify, time to live for ttl index, in seconds
  expire_after?: integer
  // Specifies, that index is primary key. The update operations will checks, that PK field is unique. The namespace MUST have only 1 PK index
  is_pk?: boolean
  // Specifies, that index is array. Array indexes can work with array fields, or work with multiple fields
  is_array?: boolean
  // Reduces the index size. For hash and tree it will save ~8 bytes per unique key value. Useful for indexes with high selectivity, but for tree and hash indexes with low selectivity can seriously decrease update performance;
  is_dense?: boolean
  // Reduces the index size. Allows to save ~(`stored_type_size` * `namespace_items_count`) bytes, where `stored_type_size` is the size of the type stored in the index, and `namespace_items_count` is the number of items in the namespace. May reduce performance;
  is_no_column?: boolean
  // Value of index may not present in the document, and therefore, reduce data size but decreases speed operations on index
  is_sparse?: boolean
  // Algorithm to construct RTree index
  rtree_type?: enum[linear, quadratic, greene, rstar] //default: rstar
  // Use simple tag instead of actual index, which will notice rx about possible field name for strict policies
  is_simple_tag?: boolean
  // String collate mode
  collate_mode?: enum[none, ascii, utf8, numeric] //default: none
  // Sort order letters
  sort_order_letters?: string
  config?: FulltextConfig | FloatVectorConfig
  // Optional SQL WHERE expression without the WHERE keyword. Supported only
  // for fulltext indexes, including sparse and composite fulltext indexes.
  // Only documents matching the condition are included in the index.
  // The condition cannot reference fulltext, geospatial, or float vector indexes.
  // Empty or whitespace-only strings are rejected. Omit this property to create
  // an unconditional index or to remove a condition via UpdateIndex.
  // AddIndex without this property preserves the condition of an existing
  // compatible index. An explicitly specified condition must match the existing
  // one; use UpdateIndex to change it.
  // 
  indexing_condition?: string
}
```

#### Responses

- 200 Successful operation

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 400 Invalid arguments supplied

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 403 Forbidden

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 404 Entry not found

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 408 Context timeout

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 500 Unexpected internal error

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

***

### Drop index from namespace

```
[DELETE]/db/{database}/namespaces/{name}/indexes/{indexname}
```


This operation will remove index from namespace. No data will be erased.  
Operation synchronous, so it can take long time, if namespace contains bunch of documents.  


#### Responses

- 200 Successful operation

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 400 Invalid arguments supplied

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 403 Forbidden

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 404 Entry not found

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 408 Context timeout

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 500 Unexpected internal error

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

***

### Get namespace schema

```
[GET]/db/{database}/namespaces/{name}/schema
```


This operation will return current schema from specified database and namespace

#### Responses

- 200 successful operation

`application/json`

```ts
{
  "$ref": "JsonObjectDef"
}
```

- 400 Invalid arguments supplied

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 403 Forbidden

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 404 Entry not found

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 408 Context timeout

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 500 Unexpected internal error

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

***

### Set namespace schema

```
[PUT]/db/{database}/namespaces/{name}/schema
```


This operation will set namespace schema (information about available fields and field types)  


#### RequestBody

- */*

```ts
{
  "$ref": "JsonObjectDef"
}
```

#### Responses

- 200 Successful operation

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 400 Invalid arguments supplied

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 403 Forbidden

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 404 Entry not found

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 408 Context timeout

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 500 Unexpected internal error

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

***

### Get protobuf communication parameters schema

```
[GET]/db/{database}/protobuf_schema
```


This operation allows to get client/server communication parameters as google protobuf schema (content of .proto file)  


#### Parameters(Query)

```ts
ns?: string[]
```

#### Responses

- 200 successful operation

- 400 Invalid arguments supplied

`text/plain`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 403 Forbidden

`text/plain`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 404 Entry not found

`text/plain`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 408 Context timeout

`text/plain`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 500 Unexpected internal error

`text/plain`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

***

### Convert SQL query

```
[POST]/query/convert/sql
```


Get SQL query and convert it into sql, prettified sql or dsl formats

#### Parameters(Query)

```ts
to: enum[sql, pretty_sql, dsl]
```

#### RequestBody

- */*

```ts
{
  "type": "string"
}
```

#### Responses

- 200 Successful operation

`application/json`

```ts
{
  format?: enum[sql, pretty_sql, dsl]
  query?: Query | string
}
```

- 400 Invalid arguments supplied

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 403 Forbidden

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 404 Entry not found

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 408 Context timeout

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 500 Unexpected internal error

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

***

### Convert DSL query

```
[POST]/query/convert/dsl
```


Get DSL query and convert it into sql, prettified sql or dsl formats

#### Parameters(Query)

```ts
to: enum[sql, pretty_sql, dsl]
```

#### RequestBody

- */*

```ts
{
  // Namespace name
  namespace: string
  // Type of query
  type?: enum[select, update, delete, truncate]
  // Maximum count of returned items
  limit?: integer
  // Offset of first returned item
  offset?: integer
  // Ask query to calculate total documents, match condition
  req_total?: enum[disabled, enabled, cached] //default: disabled
  // If contains 'filters' then cannot contain 'cond', 'field' and 'value'. If not contains 'filters' then 'field' and 'cond' are required
  filters: {
    // Expression on the left side of the condition. It may be a field, a computed expression or values. A computed expression may be compared with a field, values, another computed expression or a subquery. Values may be compared with a field, values, a computed expression or a subquery. If the filter contains 'subquery', the subquery is compared on the right side of the condition
    left_expression: {
      // Explicit expression type: 'field' for a field json path or index name, 'expression' for a computed expression, 'values' for the values of filter
      type?: enum[field, expression, values]
    }
    // Expression on the right side of the condition. It may be a field, a computed expression or values. If the filter contains 'subquery', the subquery is compared on the left side of the condition
    right_expression: {
      // Explicit expression type: 'field' for a field json path or index name, 'expression' for a computed expression (see left_expression), 'values' for the values of filter
      type?: enum[field, expression, values]
    }
    // Condition operator
    cond?: enum[EQ, GT, GE, LE, LT, SET, ALLSET, EMPTY, RANGE, LIKE, DWITHIN, KNN]
    // Logical operator for this filter. Defaults to AND. OR has higher precedence than AND, so A AND B OR C means A AND (B OR C). Use nested 'filters' arrays to group conditions explicitly.
    op?: enum[AND, OR, NOT]
    filters:FilterDef[]
    join_query: {
      // Namespace name
      namespace: string
      // Join type
      type: enum[LEFT, INNER, ORINNER]
      filters:FilterDef[]
      // Specifies results sorting order
      sort: {
        // Field or index name for sorting
        field: string
        values: {
        }[]
        // Descent or ascent sorting direction
        desc?: boolean
      }[]
      // Maximum count of returned items
      limit?: integer
      // Offset of first returned item
      offset?: integer
      on: {
        // Field from left namespace (main query namespace)
        left_field: string
        // Field from right namespace (joined query namespace)
        right_field: string
        // Condition operator
        cond: enum[EQ, GT, GE, LE, LT, SET]
        // Logic operator
        op?: enum[AND, OR, NOT]
      }[]
      select_filter?: string[]
    }
    // Subquery object. It must contain either 'select_filters' for the single field, single aggregation or must be matched against 'is null'/'is not null conditions'
    subquery: {
      // Namespace name
      namespace: string
      // Maximum count of returned items
      limit?: integer
      // Offset of first returned item
      offset?: integer
      // Ask query to calculate total documents, match condition
      req_total?: enum[disabled, enabled, cached] //default: disabled
      filters:FilterDef[]
      sort:SortDef[]
      select_filter?: string //default: id[]
      aggregations: {
        fields?: string[]
        // Aggregation function
        type: enum[SUM, AVG, MIN, MAX]
      }[]
    }
    // Array fields to be searched with equal array indexes
    equal_positions: {
      positions?: string[]
    }[]
    // Parameters for KNN search. Bruteforce and IVF require k and/or radius. HNSW streaming omits both and uses query limit/offset instead
    params: {
      // Maximum number of vector candidates from the index. Required for bruteforce and IVF. Optional for HNSW; omit together with radius for streaming KNN (see float_vector.md)
      k?: integer
      // Radius for filtering vectors by metric
      radius?: number
      // HNSW only. Dynamic candidate list size during search. For regular KNN with k, ef must be >= k (default k). For streaming KNN without k, ef > 1 overrides the server estimator; otherwise ef is chosen automatically
      ef?: integer
      // Applicable for IVF index only. The number of Voronoi cells to search during a query
      nprobe?: integer
    }
    // DEPRECATED. Use left_expression instead. Field json path or index name for filter
    field?: string
    // DEPRECATED. Use right_expression instead. Value of filter. Single integer or string for EQ, GT, GE, LE, LT condition, array of 2 elements for RANGE condition, variable len array for SET and ALLSET conditions, or something like that: '[[1, -3.5], 5.0]' for DWITHIN, or float vector for KNN
    value: {
    }
    // DEPRECATED. Use left_expression instead. First field json path or index name for filter by two fields
    first_field?: string
    // DEPRECATED. Use right_expression instead. Second field json path or index name for filter by two fields
    second_field?: string
  }[]
  sort:SortDef[]
  merge_queries: {
    // Namespace name
    namespace: string
    // Type of query
    type?: enum[select, update, delete, truncate]
    // Maximum count of returned items
    limit?: integer
    // Offset of first returned item
    offset?: integer
    // Ask query to calculate total documents, match condition
    req_total?: enum[disabled, enabled, cached] //default: disabled
    filters:FilterDef[]
    sort:SortDef[]
    merge_queries:Query[]
    select_filter?: string //default: id[]
    select_functions?: string[]
    drop_fields?: string[]
    update_fields: {
      // field name
      name: string
      // update entry type
      type?: enum[object, expression, value]
      // is updated value an array
      is_array?: boolean
      values: {
      }[]
    }[]
    aggregations: {
      fields?: string[]
      // Aggregation function
      type: enum[SUM, AVG, MIN, MAX, FACET, DISTINCT]
      // Specifies facet aggregations results sorting order
      sort: {
        // Field or index name for sorting
        field: string
        // Descent or ascent sorting direction
        desc?: boolean
      }[]
      // Number of rows to get from result set. Allowed only for FACET
      limit?: integer
      // Index of the first row to get from result set. Allowed only for FACET
      offset?: integer
    }[]
    // Add query execution explain information
    explain?: boolean
    // Output fulltext or KNN rank in QueryResult. Allowed only with fulltext or KNN queries query
    select_with_rank?: boolean
    // Strict mode for query. Adds additional check for fields('names')/indexes('indexes') existence in sorting and filtering conditions
    strict_mode?: enum[none, names, indexes] //default: names
  }[]
  select_filter?: string //default: id[]
  select_functions?: string[]
  drop_fields?: string[]
  update_fields:UpdateField[]
  aggregations:AggregationsDef[]
  // Add query execution explain information
  explain?: boolean
  // Output fulltext or KNN rank in QueryResult. Allowed only with fulltext or KNN queries query
  select_with_rank?: boolean
  // Strict mode for query. Adds additional check for fields('names')/indexes('indexes') existence in sorting and filtering conditions
  strict_mode?: enum[none, names, indexes] //default: names
}
```

#### Responses

- 200 Successful operation

`application/json`

```ts
{
  format?: enum[sql, pretty_sql, dsl]
  query?: Query | string
}
```

- 400 Invalid arguments supplied

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 403 Forbidden

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 404 Entry not found

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 408 Context timeout

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 500 Unexpected internal error

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

***

### Query documents from namespace

```
[GET]/db/{database}/query
```


This operation queries documents from namespace by SQL query. Query can be preceded by `EXPLAIN` statement, then query execution plan will be returned with query results. Two level paging is supported. At first, applied normal SQL `LIMIT` and `OFFSET`, then `limit` and `offset` from http request.

#### Parameters(Query)

```ts
q: string
```

```ts
limit?: integer
```

```ts
offset?: integer
```

```ts
with_columns?: boolean
```

```ts
width?: integer
```

```ts
format?: enum[json, msgpack, protobuf, csv-file]
```

```ts
sharding?: enum[true, false]
```

#### Responses

- 200 successful operation

`application/json`

```ts
{
  items: {
  }[]
  namespaces?: string[]
  // Enables to client cache returned items. If false, then returned items has been modified  by reindexer, e.g. by select filter, or by functions, and can't be cached
  cache_enabled?: boolean
  // Total count of documents, matched query
  query_total_items?: integer
  aggregations: {
    fields?: string[]
    // Aggregation function
    type: enum[SUM, AVG, MIN, MAX, FACET, DISTINCT]
    // Value, calculated by aggregator
    value?: number
    facets: {
      values?: string[]
      // Count of elements these fields values
      count: integer
    }[]
    distincts?: DistincOneItemDef | DistinctMultiItemDef[]
  }[]
  equal_position?: string[]
  // Query columns for table outputs
  columns: {
    // Column name
    name?: string
    // Column width in percents of total width
    width_percents?: number
    // Column width in chars
    width_chars?: number
    // Maximum count of chars in column
    max_chars?: number
  }[]
  explain?: SingleQueryExplainDef | MergedQueryExplainDef
}
```

- 400 Invalid arguments supplied

`application/json`

```ts
{
  success: boolean
  // Duplicates HTTP response code
  response_code: integer
  // Text description of error details
  description: string
  // Error location
  location: {
    // Line where the error starts, starting from 0
    line_start?: integer
    // Error position in bytes, starting from 0
    column_start?: integer
    // Line where the error ends, starting from 0
    line_end?: integer
    // Error position in bytes, starting from 0
    column_end?: integer
  }
}
```

- 403 Forbidden

`application/json`

```ts
{
  success: boolean
  // Duplicates HTTP response code
  response_code: integer
  // Text description of error details
  description: string
  // Error location
  location: {
    // Line where the error starts, starting from 0
    line_start?: integer
    // Error position in bytes, starting from 0
    column_start?: integer
    // Line where the error ends, starting from 0
    line_end?: integer
    // Error position in bytes, starting from 0
    column_end?: integer
  }
}
```

- 404 Entry not found

`application/json`

```ts
{
  success: boolean
  // Duplicates HTTP response code
  response_code: integer
  // Text description of error details
  description: string
  // Error location
  location: {
    // Line where the error starts, starting from 0
    line_start?: integer
    // Error position in bytes, starting from 0
    column_start?: integer
    // Line where the error ends, starting from 0
    line_end?: integer
    // Error position in bytes, starting from 0
    column_end?: integer
  }
}
```

- 408 Context timeout

`application/json`

```ts
{
  success: boolean
  // Duplicates HTTP response code
  response_code: integer
  // Text description of error details
  description: string
  // Error location
  location: {
    // Line where the error starts, starting from 0
    line_start?: integer
    // Error position in bytes, starting from 0
    column_start?: integer
    // Line where the error ends, starting from 0
    line_end?: integer
    // Error position in bytes, starting from 0
    column_end?: integer
  }
}
```

- 500 Unexpected internal error

`application/json`

```ts
{
  success: boolean
  // Duplicates HTTP response code
  response_code: integer
  // Text description of error details
  description: string
  // Error location
  location: {
    // Line where the error starts, starting from 0
    line_start?: integer
    // Error position in bytes, starting from 0
    column_start?: integer
    // Line where the error ends, starting from 0
    line_end?: integer
    // Error position in bytes, starting from 0
    column_end?: integer
  }
}
```

***

### Update documents in namespace

```
[PUT]/db/{database}/query
```


This operation updates documents in namespace by DSL query.  


#### RequestBody

- */*

```ts
{
  // Namespace name
  namespace: string
  // Type of query
  type?: enum[select, update, delete, truncate]
  // Maximum count of returned items
  limit?: integer
  // Offset of first returned item
  offset?: integer
  // Ask query to calculate total documents, match condition
  req_total?: enum[disabled, enabled, cached] //default: disabled
  // If contains 'filters' then cannot contain 'cond', 'field' and 'value'. If not contains 'filters' then 'field' and 'cond' are required
  filters: {
    // Expression on the left side of the condition. It may be a field, a computed expression or values. A computed expression may be compared with a field, values, another computed expression or a subquery. Values may be compared with a field, values, a computed expression or a subquery. If the filter contains 'subquery', the subquery is compared on the right side of the condition
    left_expression: {
      // Explicit expression type: 'field' for a field json path or index name, 'expression' for a computed expression, 'values' for the values of filter
      type?: enum[field, expression, values]
    }
    // Expression on the right side of the condition. It may be a field, a computed expression or values. If the filter contains 'subquery', the subquery is compared on the left side of the condition
    right_expression: {
      // Explicit expression type: 'field' for a field json path or index name, 'expression' for a computed expression (see left_expression), 'values' for the values of filter
      type?: enum[field, expression, values]
    }
    // Condition operator
    cond?: enum[EQ, GT, GE, LE, LT, SET, ALLSET, EMPTY, RANGE, LIKE, DWITHIN, KNN]
    // Logical operator for this filter. Defaults to AND. OR has higher precedence than AND, so A AND B OR C means A AND (B OR C). Use nested 'filters' arrays to group conditions explicitly.
    op?: enum[AND, OR, NOT]
    filters:FilterDef[]
    join_query: {
      // Namespace name
      namespace: string
      // Join type
      type: enum[LEFT, INNER, ORINNER]
      filters:FilterDef[]
      // Specifies results sorting order
      sort: {
        // Field or index name for sorting
        field: string
        values: {
        }[]
        // Descent or ascent sorting direction
        desc?: boolean
      }[]
      // Maximum count of returned items
      limit?: integer
      // Offset of first returned item
      offset?: integer
      on: {
        // Field from left namespace (main query namespace)
        left_field: string
        // Field from right namespace (joined query namespace)
        right_field: string
        // Condition operator
        cond: enum[EQ, GT, GE, LE, LT, SET]
        // Logic operator
        op?: enum[AND, OR, NOT]
      }[]
      select_filter?: string[]
    }
    // Subquery object. It must contain either 'select_filters' for the single field, single aggregation or must be matched against 'is null'/'is not null conditions'
    subquery: {
      // Namespace name
      namespace: string
      // Maximum count of returned items
      limit?: integer
      // Offset of first returned item
      offset?: integer
      // Ask query to calculate total documents, match condition
      req_total?: enum[disabled, enabled, cached] //default: disabled
      filters:FilterDef[]
      sort:SortDef[]
      select_filter?: string //default: id[]
      aggregations: {
        fields?: string[]
        // Aggregation function
        type: enum[SUM, AVG, MIN, MAX]
      }[]
    }
    // Array fields to be searched with equal array indexes
    equal_positions: {
      positions?: string[]
    }[]
    // Parameters for KNN search. Bruteforce and IVF require k and/or radius. HNSW streaming omits both and uses query limit/offset instead
    params: {
      // Maximum number of vector candidates from the index. Required for bruteforce and IVF. Optional for HNSW; omit together with radius for streaming KNN (see float_vector.md)
      k?: integer
      // Radius for filtering vectors by metric
      radius?: number
      // HNSW only. Dynamic candidate list size during search. For regular KNN with k, ef must be >= k (default k). For streaming KNN without k, ef > 1 overrides the server estimator; otherwise ef is chosen automatically
      ef?: integer
      // Applicable for IVF index only. The number of Voronoi cells to search during a query
      nprobe?: integer
    }
    // DEPRECATED. Use left_expression instead. Field json path or index name for filter
    field?: string
    // DEPRECATED. Use right_expression instead. Value of filter. Single integer or string for EQ, GT, GE, LE, LT condition, array of 2 elements for RANGE condition, variable len array for SET and ALLSET conditions, or something like that: '[[1, -3.5], 5.0]' for DWITHIN, or float vector for KNN
    value: {
    }
    // DEPRECATED. Use left_expression instead. First field json path or index name for filter by two fields
    first_field?: string
    // DEPRECATED. Use right_expression instead. Second field json path or index name for filter by two fields
    second_field?: string
  }[]
  sort:SortDef[]
  merge_queries: {
    // Namespace name
    namespace: string
    // Type of query
    type?: enum[select, update, delete, truncate]
    // Maximum count of returned items
    limit?: integer
    // Offset of first returned item
    offset?: integer
    // Ask query to calculate total documents, match condition
    req_total?: enum[disabled, enabled, cached] //default: disabled
    filters:FilterDef[]
    sort:SortDef[]
    merge_queries:Query[]
    select_filter?: string //default: id[]
    select_functions?: string[]
    drop_fields?: string[]
    update_fields: {
      // field name
      name: string
      // update entry type
      type?: enum[object, expression, value]
      // is updated value an array
      is_array?: boolean
      values: {
      }[]
    }[]
    aggregations: {
      fields?: string[]
      // Aggregation function
      type: enum[SUM, AVG, MIN, MAX, FACET, DISTINCT]
      // Specifies facet aggregations results sorting order
      sort: {
        // Field or index name for sorting
        field: string
        // Descent or ascent sorting direction
        desc?: boolean
      }[]
      // Number of rows to get from result set. Allowed only for FACET
      limit?: integer
      // Index of the first row to get from result set. Allowed only for FACET
      offset?: integer
    }[]
    // Add query execution explain information
    explain?: boolean
    // Output fulltext or KNN rank in QueryResult. Allowed only with fulltext or KNN queries query
    select_with_rank?: boolean
    // Strict mode for query. Adds additional check for fields('names')/indexes('indexes') existence in sorting and filtering conditions
    strict_mode?: enum[none, names, indexes] //default: names
  }[]
  select_filter?: string //default: id[]
  select_functions?: string[]
  drop_fields?: string[]
  update_fields:UpdateField[]
  aggregations:AggregationsDef[]
  // Add query execution explain information
  explain?: boolean
  // Output fulltext or KNN rank in QueryResult. Allowed only with fulltext or KNN queries query
  select_with_rank?: boolean
  // Strict mode for query. Adds additional check for fields('names')/indexes('indexes') existence in sorting and filtering conditions
  strict_mode?: enum[none, names, indexes] //default: names
}
```

#### Responses

- 200 Successful operation

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 400 Invalid arguments supplied

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 403 Forbidden

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 404 Entry not found

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 408 Context timeout

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 500 Unexpected internal error

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

***

### Query documents from namespace

```
[POST]/db/{database}/query
```


This operation queries documents from namespace by DSL query.  


#### Parameters(Query)

```ts
with_columns?: boolean
```

```ts
width?: integer
```

```ts
format?: enum[json, msgpack, protobuf, csv-file]
```

#### RequestBody

- */*

```ts
{
  // Namespace name
  namespace: string
  // Type of query
  type?: enum[select, update, delete, truncate]
  // Maximum count of returned items
  limit?: integer
  // Offset of first returned item
  offset?: integer
  // Ask query to calculate total documents, match condition
  req_total?: enum[disabled, enabled, cached] //default: disabled
  // If contains 'filters' then cannot contain 'cond', 'field' and 'value'. If not contains 'filters' then 'field' and 'cond' are required
  filters: {
    // Expression on the left side of the condition. It may be a field, a computed expression or values. A computed expression may be compared with a field, values, another computed expression or a subquery. Values may be compared with a field, values, a computed expression or a subquery. If the filter contains 'subquery', the subquery is compared on the right side of the condition
    left_expression: {
      // Explicit expression type: 'field' for a field json path or index name, 'expression' for a computed expression, 'values' for the values of filter
      type?: enum[field, expression, values]
    }
    // Expression on the right side of the condition. It may be a field, a computed expression or values. If the filter contains 'subquery', the subquery is compared on the left side of the condition
    right_expression: {
      // Explicit expression type: 'field' for a field json path or index name, 'expression' for a computed expression (see left_expression), 'values' for the values of filter
      type?: enum[field, expression, values]
    }
    // Condition operator
    cond?: enum[EQ, GT, GE, LE, LT, SET, ALLSET, EMPTY, RANGE, LIKE, DWITHIN, KNN]
    // Logical operator for this filter. Defaults to AND. OR has higher precedence than AND, so A AND B OR C means A AND (B OR C). Use nested 'filters' arrays to group conditions explicitly.
    op?: enum[AND, OR, NOT]
    filters:FilterDef[]
    join_query: {
      // Namespace name
      namespace: string
      // Join type
      type: enum[LEFT, INNER, ORINNER]
      filters:FilterDef[]
      // Specifies results sorting order
      sort: {
        // Field or index name for sorting
        field: string
        values: {
        }[]
        // Descent or ascent sorting direction
        desc?: boolean
      }[]
      // Maximum count of returned items
      limit?: integer
      // Offset of first returned item
      offset?: integer
      on: {
        // Field from left namespace (main query namespace)
        left_field: string
        // Field from right namespace (joined query namespace)
        right_field: string
        // Condition operator
        cond: enum[EQ, GT, GE, LE, LT, SET]
        // Logic operator
        op?: enum[AND, OR, NOT]
      }[]
      select_filter?: string[]
    }
    // Subquery object. It must contain either 'select_filters' for the single field, single aggregation or must be matched against 'is null'/'is not null conditions'
    subquery: {
      // Namespace name
      namespace: string
      // Maximum count of returned items
      limit?: integer
      // Offset of first returned item
      offset?: integer
      // Ask query to calculate total documents, match condition
      req_total?: enum[disabled, enabled, cached] //default: disabled
      filters:FilterDef[]
      sort:SortDef[]
      select_filter?: string //default: id[]
      aggregations: {
        fields?: string[]
        // Aggregation function
        type: enum[SUM, AVG, MIN, MAX]
      }[]
    }
    // Array fields to be searched with equal array indexes
    equal_positions: {
      positions?: string[]
    }[]
    // Parameters for KNN search. Bruteforce and IVF require k and/or radius. HNSW streaming omits both and uses query limit/offset instead
    params: {
      // Maximum number of vector candidates from the index. Required for bruteforce and IVF. Optional for HNSW; omit together with radius for streaming KNN (see float_vector.md)
      k?: integer
      // Radius for filtering vectors by metric
      radius?: number
      // HNSW only. Dynamic candidate list size during search. For regular KNN with k, ef must be >= k (default k). For streaming KNN without k, ef > 1 overrides the server estimator; otherwise ef is chosen automatically
      ef?: integer
      // Applicable for IVF index only. The number of Voronoi cells to search during a query
      nprobe?: integer
    }
    // DEPRECATED. Use left_expression instead. Field json path or index name for filter
    field?: string
    // DEPRECATED. Use right_expression instead. Value of filter. Single integer or string for EQ, GT, GE, LE, LT condition, array of 2 elements for RANGE condition, variable len array for SET and ALLSET conditions, or something like that: '[[1, -3.5], 5.0]' for DWITHIN, or float vector for KNN
    value: {
    }
    // DEPRECATED. Use left_expression instead. First field json path or index name for filter by two fields
    first_field?: string
    // DEPRECATED. Use right_expression instead. Second field json path or index name for filter by two fields
    second_field?: string
  }[]
  sort:SortDef[]
  merge_queries: {
    // Namespace name
    namespace: string
    // Type of query
    type?: enum[select, update, delete, truncate]
    // Maximum count of returned items
    limit?: integer
    // Offset of first returned item
    offset?: integer
    // Ask query to calculate total documents, match condition
    req_total?: enum[disabled, enabled, cached] //default: disabled
    filters:FilterDef[]
    sort:SortDef[]
    merge_queries:Query[]
    select_filter?: string //default: id[]
    select_functions?: string[]
    drop_fields?: string[]
    update_fields: {
      // field name
      name: string
      // update entry type
      type?: enum[object, expression, value]
      // is updated value an array
      is_array?: boolean
      values: {
      }[]
    }[]
    aggregations: {
      fields?: string[]
      // Aggregation function
      type: enum[SUM, AVG, MIN, MAX, FACET, DISTINCT]
      // Specifies facet aggregations results sorting order
      sort: {
        // Field or index name for sorting
        field: string
        // Descent or ascent sorting direction
        desc?: boolean
      }[]
      // Number of rows to get from result set. Allowed only for FACET
      limit?: integer
      // Index of the first row to get from result set. Allowed only for FACET
      offset?: integer
    }[]
    // Add query execution explain information
    explain?: boolean
    // Output fulltext or KNN rank in QueryResult. Allowed only with fulltext or KNN queries query
    select_with_rank?: boolean
    // Strict mode for query. Adds additional check for fields('names')/indexes('indexes') existence in sorting and filtering conditions
    strict_mode?: enum[none, names, indexes] //default: names
  }[]
  select_filter?: string //default: id[]
  select_functions?: string[]
  drop_fields?: string[]
  update_fields:UpdateField[]
  aggregations:AggregationsDef[]
  // Add query execution explain information
  explain?: boolean
  // Output fulltext or KNN rank in QueryResult. Allowed only with fulltext or KNN queries query
  select_with_rank?: boolean
  // Strict mode for query. Adds additional check for fields('names')/indexes('indexes') existence in sorting and filtering conditions
  strict_mode?: enum[none, names, indexes] //default: names
}
```

#### Responses

- 200 successful operation

`application/json`

```ts
{
  items: {
  }[]
  namespaces?: string[]
  // Enables to client cache returned items. If false, then returned items has been modified  by reindexer, e.g. by select filter, or by functions, and can't be cached
  cache_enabled?: boolean
  // Total count of documents, matched query
  query_total_items?: integer
  aggregations: {
    fields?: string[]
    // Aggregation function
    type: enum[SUM, AVG, MIN, MAX, FACET, DISTINCT]
    // Value, calculated by aggregator
    value?: number
    facets: {
      values?: string[]
      // Count of elements these fields values
      count: integer
    }[]
    distincts?: DistincOneItemDef | DistinctMultiItemDef[]
  }[]
  equal_position?: string[]
  // Query columns for table outputs
  columns: {
    // Column name
    name?: string
    // Column width in percents of total width
    width_percents?: number
    // Column width in chars
    width_chars?: number
    // Maximum count of chars in column
    max_chars?: number
  }[]
  explain?: SingleQueryExplainDef | MergedQueryExplainDef
}
```

- 400 Invalid arguments supplied

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 403 Forbidden

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 404 Entry not found

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 408 Context timeout

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 500 Unexpected internal error

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

***

### Delete documents from namespace

```
[DELETE]/db/{database}/query
```


This operation removes documents from namespace by DSL query.  


#### RequestBody

- */*

```ts
{
  // Namespace name
  namespace: string
  // Type of query
  type?: enum[select, update, delete, truncate]
  // Maximum count of returned items
  limit?: integer
  // Offset of first returned item
  offset?: integer
  // Ask query to calculate total documents, match condition
  req_total?: enum[disabled, enabled, cached] //default: disabled
  // If contains 'filters' then cannot contain 'cond', 'field' and 'value'. If not contains 'filters' then 'field' and 'cond' are required
  filters: {
    // Expression on the left side of the condition. It may be a field, a computed expression or values. A computed expression may be compared with a field, values, another computed expression or a subquery. Values may be compared with a field, values, a computed expression or a subquery. If the filter contains 'subquery', the subquery is compared on the right side of the condition
    left_expression: {
      // Explicit expression type: 'field' for a field json path or index name, 'expression' for a computed expression, 'values' for the values of filter
      type?: enum[field, expression, values]
    }
    // Expression on the right side of the condition. It may be a field, a computed expression or values. If the filter contains 'subquery', the subquery is compared on the left side of the condition
    right_expression: {
      // Explicit expression type: 'field' for a field json path or index name, 'expression' for a computed expression (see left_expression), 'values' for the values of filter
      type?: enum[field, expression, values]
    }
    // Condition operator
    cond?: enum[EQ, GT, GE, LE, LT, SET, ALLSET, EMPTY, RANGE, LIKE, DWITHIN, KNN]
    // Logical operator for this filter. Defaults to AND. OR has higher precedence than AND, so A AND B OR C means A AND (B OR C). Use nested 'filters' arrays to group conditions explicitly.
    op?: enum[AND, OR, NOT]
    filters:FilterDef[]
    join_query: {
      // Namespace name
      namespace: string
      // Join type
      type: enum[LEFT, INNER, ORINNER]
      filters:FilterDef[]
      // Specifies results sorting order
      sort: {
        // Field or index name for sorting
        field: string
        values: {
        }[]
        // Descent or ascent sorting direction
        desc?: boolean
      }[]
      // Maximum count of returned items
      limit?: integer
      // Offset of first returned item
      offset?: integer
      on: {
        // Field from left namespace (main query namespace)
        left_field: string
        // Field from right namespace (joined query namespace)
        right_field: string
        // Condition operator
        cond: enum[EQ, GT, GE, LE, LT, SET]
        // Logic operator
        op?: enum[AND, OR, NOT]
      }[]
      select_filter?: string[]
    }
    // Subquery object. It must contain either 'select_filters' for the single field, single aggregation or must be matched against 'is null'/'is not null conditions'
    subquery: {
      // Namespace name
      namespace: string
      // Maximum count of returned items
      limit?: integer
      // Offset of first returned item
      offset?: integer
      // Ask query to calculate total documents, match condition
      req_total?: enum[disabled, enabled, cached] //default: disabled
      filters:FilterDef[]
      sort:SortDef[]
      select_filter?: string //default: id[]
      aggregations: {
        fields?: string[]
        // Aggregation function
        type: enum[SUM, AVG, MIN, MAX]
      }[]
    }
    // Array fields to be searched with equal array indexes
    equal_positions: {
      positions?: string[]
    }[]
    // Parameters for KNN search. Bruteforce and IVF require k and/or radius. HNSW streaming omits both and uses query limit/offset instead
    params: {
      // Maximum number of vector candidates from the index. Required for bruteforce and IVF. Optional for HNSW; omit together with radius for streaming KNN (see float_vector.md)
      k?: integer
      // Radius for filtering vectors by metric
      radius?: number
      // HNSW only. Dynamic candidate list size during search. For regular KNN with k, ef must be >= k (default k). For streaming KNN without k, ef > 1 overrides the server estimator; otherwise ef is chosen automatically
      ef?: integer
      // Applicable for IVF index only. The number of Voronoi cells to search during a query
      nprobe?: integer
    }
    // DEPRECATED. Use left_expression instead. Field json path or index name for filter
    field?: string
    // DEPRECATED. Use right_expression instead. Value of filter. Single integer or string for EQ, GT, GE, LE, LT condition, array of 2 elements for RANGE condition, variable len array for SET and ALLSET conditions, or something like that: '[[1, -3.5], 5.0]' for DWITHIN, or float vector for KNN
    value: {
    }
    // DEPRECATED. Use left_expression instead. First field json path or index name for filter by two fields
    first_field?: string
    // DEPRECATED. Use right_expression instead. Second field json path or index name for filter by two fields
    second_field?: string
  }[]
  sort:SortDef[]
  merge_queries: {
    // Namespace name
    namespace: string
    // Type of query
    type?: enum[select, update, delete, truncate]
    // Maximum count of returned items
    limit?: integer
    // Offset of first returned item
    offset?: integer
    // Ask query to calculate total documents, match condition
    req_total?: enum[disabled, enabled, cached] //default: disabled
    filters:FilterDef[]
    sort:SortDef[]
    merge_queries:Query[]
    select_filter?: string //default: id[]
    select_functions?: string[]
    drop_fields?: string[]
    update_fields: {
      // field name
      name: string
      // update entry type
      type?: enum[object, expression, value]
      // is updated value an array
      is_array?: boolean
      values: {
      }[]
    }[]
    aggregations: {
      fields?: string[]
      // Aggregation function
      type: enum[SUM, AVG, MIN, MAX, FACET, DISTINCT]
      // Specifies facet aggregations results sorting order
      sort: {
        // Field or index name for sorting
        field: string
        // Descent or ascent sorting direction
        desc?: boolean
      }[]
      // Number of rows to get from result set. Allowed only for FACET
      limit?: integer
      // Index of the first row to get from result set. Allowed only for FACET
      offset?: integer
    }[]
    // Add query execution explain information
    explain?: boolean
    // Output fulltext or KNN rank in QueryResult. Allowed only with fulltext or KNN queries query
    select_with_rank?: boolean
    // Strict mode for query. Adds additional check for fields('names')/indexes('indexes') existence in sorting and filtering conditions
    strict_mode?: enum[none, names, indexes] //default: names
  }[]
  select_filter?: string //default: id[]
  select_functions?: string[]
  drop_fields?: string[]
  update_fields:UpdateField[]
  aggregations:AggregationsDef[]
  // Add query execution explain information
  explain?: boolean
  // Output fulltext or KNN rank in QueryResult. Allowed only with fulltext or KNN queries query
  select_with_rank?: boolean
  // Strict mode for query. Adds additional check for fields('names')/indexes('indexes') existence in sorting and filtering conditions
  strict_mode?: enum[none, names, indexes] //default: names
}
```

#### Responses

- 200 Successful operation

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 400 Invalid arguments supplied

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 403 Forbidden

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 404 Entry not found

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 408 Context timeout

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 500 Unexpected internal error

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

***

### Begin transaction to namespace

```
[POST]/db/{database}/namespaces/{name}/transactions/begin
```

#### Parameters(Query)

```ts
format?: enum[json, msgpack, protobuf]
```

#### Responses

- 200 successful operation

`application/json`

```ts
{
  // Unique transaction id
  tx_id?: string
}
```

- 400 Invalid arguments supplied

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 403 Forbidden

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 404 Entry not found

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 408 Context timeout

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 500 Unexpected internal error

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

***

### Commit transaction

```
[POST]/db/{database}/transactions/{tx_id}/commit
```

#### Responses

- 200 Successful operation

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 400 Invalid arguments supplied

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 403 Forbidden

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 404 Entry not found

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 408 Context timeout

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 500 Unexpected internal error

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

***

### Rollback transaction

```
[POST]/db/{database}/transactions/{tx_id}/rollback
```

#### Responses

- 200 Successful operation

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 400 Invalid arguments supplied

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 403 Forbidden

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 404 Entry not found

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 408 Context timeout

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 500 Unexpected internal error

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

***

### Update documents in namespace via transaction

```
[PUT]/db/{database}/transactions/{tx_id}/items
```


This will add UPDATE operation into transaction.  
It UPDATEs documents in namespace, by their primary keys.  
Each document should be in request body as separate JSON object, e.g.  
```  
{"id":100, "name": "Pet"}  
{"id":101, "name": "Dog"}  
...  
```  


#### Parameters(Query)

```ts
precepts?: string[]
```

```ts
format?: enum[json, msgpack, protobuf]
```

#### RequestBody

- */*

```ts
{
}
```

#### Responses

- 200 Successful operation

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 400 Invalid arguments supplied

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 403 Forbidden

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 404 Entry not found

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 408 Context timeout

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 500 Unexpected internal error

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

***

### Insert documents to namespace via transaction

```
[POST]/db/{database}/transactions/{tx_id}/items
```


This will add INSERT operation into transaction.  
It INSERTs documents to namespace, by their primary keys.  
Each document should be in request body as separate JSON object, e.g.  
```  
{"id":100, "name": "Pet"}  
{"id":101, "name": "Dog"}  
...  
```  


#### Parameters(Query)

```ts
precepts?: string[]
```

```ts
format?: enum[json, msgpack, protobuf]
```

#### RequestBody

- */*

```ts
{
}
```

#### Responses

- 200 Successful operation

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 400 Invalid arguments supplied

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 403 Forbidden

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 404 Entry not found

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 408 Context timeout

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 500 Unexpected internal error

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

***

### Delete documents from namespace via transaction

```
[DELETE]/db/{database}/transactions/{tx_id}/items
```


This will add DELETE operation into transaction.  
It DELETEs documents from namespace, by their primary keys.  
Each document should be in request body as separate JSON object, e.g.  
```  
{"id":100}  
{"id":101}  
...  
```  


#### Parameters(Query)

```ts
precepts?: string[]
```

#### RequestBody

- */*

```ts
{
}
```

#### Responses

- 200 Successful operation

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 400 Invalid arguments supplied

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 403 Forbidden

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 404 Entry not found

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 408 Context timeout

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 500 Unexpected internal error

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

***

### Upsert documents in namespace via transaction

```
[PATCH]/db/{database}/transactions/{tx_id}/items
```


This will add UPSERT operation into transaction.  
It UPDATEs documents in namespace, by their primary keys.  
Each document should be in request body as separate JSON object, e.g.  
```  
{"id":100, "name": "Pet"}  
{"id":101, "name": "Dog"}  
...  
```  


#### Parameters(Query)

```ts
precepts?: string[]
```

```ts
format?: enum[json, msgpack, protobuf]
```

#### RequestBody

- */*

```ts
{
}
```

#### Responses

- 200 Successful operation

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 400 Invalid arguments supplied

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 403 Forbidden

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 404 Entry not found

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 408 Context timeout

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 500 Unexpected internal error

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

***

### Delete/update queries for transactions

```
[GET]/db/{database}/transactions/{tx_id}/query
```


This will add DELETE/UPDATE SQL query into transaction.  
This query UPDATEs/DELETEs documents from namespace  


#### Parameters(Query)

```ts
q: string
```

```ts
width?: integer
```

```ts
format?: enum[json, msgpack, protobuf]
```

#### Responses

- 200 Successful operation

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 400 Invalid arguments supplied

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 403 Forbidden

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 404 Entry not found

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 408 Context timeout

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 500 Unexpected internal error

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

***

### Delete documents from namespace (transactions)

```
[DELETE]/db/{database}/transactions/{tx_id}/query
```


This will add DELETE query into transaction.  
DELETE query removes documents from namespace by DSL query.  


#### Parameters(Query)

```ts
tx_id?: string
```

#### RequestBody

- */*

```ts
{
  // Namespace name
  namespace: string
  // Type of query
  type?: enum[select, update, delete, truncate]
  // Maximum count of returned items
  limit?: integer
  // Offset of first returned item
  offset?: integer
  // Ask query to calculate total documents, match condition
  req_total?: enum[disabled, enabled, cached] //default: disabled
  // If contains 'filters' then cannot contain 'cond', 'field' and 'value'. If not contains 'filters' then 'field' and 'cond' are required
  filters: {
    // Expression on the left side of the condition. It may be a field, a computed expression or values. A computed expression may be compared with a field, values, another computed expression or a subquery. Values may be compared with a field, values, a computed expression or a subquery. If the filter contains 'subquery', the subquery is compared on the right side of the condition
    left_expression: {
      // Explicit expression type: 'field' for a field json path or index name, 'expression' for a computed expression, 'values' for the values of filter
      type?: enum[field, expression, values]
    }
    // Expression on the right side of the condition. It may be a field, a computed expression or values. If the filter contains 'subquery', the subquery is compared on the left side of the condition
    right_expression: {
      // Explicit expression type: 'field' for a field json path or index name, 'expression' for a computed expression (see left_expression), 'values' for the values of filter
      type?: enum[field, expression, values]
    }
    // Condition operator
    cond?: enum[EQ, GT, GE, LE, LT, SET, ALLSET, EMPTY, RANGE, LIKE, DWITHIN, KNN]
    // Logical operator for this filter. Defaults to AND. OR has higher precedence than AND, so A AND B OR C means A AND (B OR C). Use nested 'filters' arrays to group conditions explicitly.
    op?: enum[AND, OR, NOT]
    filters:FilterDef[]
    join_query: {
      // Namespace name
      namespace: string
      // Join type
      type: enum[LEFT, INNER, ORINNER]
      filters:FilterDef[]
      // Specifies results sorting order
      sort: {
        // Field or index name for sorting
        field: string
        values: {
        }[]
        // Descent or ascent sorting direction
        desc?: boolean
      }[]
      // Maximum count of returned items
      limit?: integer
      // Offset of first returned item
      offset?: integer
      on: {
        // Field from left namespace (main query namespace)
        left_field: string
        // Field from right namespace (joined query namespace)
        right_field: string
        // Condition operator
        cond: enum[EQ, GT, GE, LE, LT, SET]
        // Logic operator
        op?: enum[AND, OR, NOT]
      }[]
      select_filter?: string[]
    }
    // Subquery object. It must contain either 'select_filters' for the single field, single aggregation or must be matched against 'is null'/'is not null conditions'
    subquery: {
      // Namespace name
      namespace: string
      // Maximum count of returned items
      limit?: integer
      // Offset of first returned item
      offset?: integer
      // Ask query to calculate total documents, match condition
      req_total?: enum[disabled, enabled, cached] //default: disabled
      filters:FilterDef[]
      sort:SortDef[]
      select_filter?: string //default: id[]
      aggregations: {
        fields?: string[]
        // Aggregation function
        type: enum[SUM, AVG, MIN, MAX]
      }[]
    }
    // Array fields to be searched with equal array indexes
    equal_positions: {
      positions?: string[]
    }[]
    // Parameters for KNN search. Bruteforce and IVF require k and/or radius. HNSW streaming omits both and uses query limit/offset instead
    params: {
      // Maximum number of vector candidates from the index. Required for bruteforce and IVF. Optional for HNSW; omit together with radius for streaming KNN (see float_vector.md)
      k?: integer
      // Radius for filtering vectors by metric
      radius?: number
      // HNSW only. Dynamic candidate list size during search. For regular KNN with k, ef must be >= k (default k). For streaming KNN without k, ef > 1 overrides the server estimator; otherwise ef is chosen automatically
      ef?: integer
      // Applicable for IVF index only. The number of Voronoi cells to search during a query
      nprobe?: integer
    }
    // DEPRECATED. Use left_expression instead. Field json path or index name for filter
    field?: string
    // DEPRECATED. Use right_expression instead. Value of filter. Single integer or string for EQ, GT, GE, LE, LT condition, array of 2 elements for RANGE condition, variable len array for SET and ALLSET conditions, or something like that: '[[1, -3.5], 5.0]' for DWITHIN, or float vector for KNN
    value: {
    }
    // DEPRECATED. Use left_expression instead. First field json path or index name for filter by two fields
    first_field?: string
    // DEPRECATED. Use right_expression instead. Second field json path or index name for filter by two fields
    second_field?: string
  }[]
  sort:SortDef[]
  merge_queries: {
    // Namespace name
    namespace: string
    // Type of query
    type?: enum[select, update, delete, truncate]
    // Maximum count of returned items
    limit?: integer
    // Offset of first returned item
    offset?: integer
    // Ask query to calculate total documents, match condition
    req_total?: enum[disabled, enabled, cached] //default: disabled
    filters:FilterDef[]
    sort:SortDef[]
    merge_queries:Query[]
    select_filter?: string //default: id[]
    select_functions?: string[]
    drop_fields?: string[]
    update_fields: {
      // field name
      name: string
      // update entry type
      type?: enum[object, expression, value]
      // is updated value an array
      is_array?: boolean
      values: {
      }[]
    }[]
    aggregations: {
      fields?: string[]
      // Aggregation function
      type: enum[SUM, AVG, MIN, MAX, FACET, DISTINCT]
      // Specifies facet aggregations results sorting order
      sort: {
        // Field or index name for sorting
        field: string
        // Descent or ascent sorting direction
        desc?: boolean
      }[]
      // Number of rows to get from result set. Allowed only for FACET
      limit?: integer
      // Index of the first row to get from result set. Allowed only for FACET
      offset?: integer
    }[]
    // Add query execution explain information
    explain?: boolean
    // Output fulltext or KNN rank in QueryResult. Allowed only with fulltext or KNN queries query
    select_with_rank?: boolean
    // Strict mode for query. Adds additional check for fields('names')/indexes('indexes') existence in sorting and filtering conditions
    strict_mode?: enum[none, names, indexes] //default: names
  }[]
  select_filter?: string //default: id[]
  select_functions?: string[]
  drop_fields?: string[]
  update_fields:UpdateField[]
  aggregations:AggregationsDef[]
  // Add query execution explain information
  explain?: boolean
  // Output fulltext or KNN rank in QueryResult. Allowed only with fulltext or KNN queries query
  select_with_rank?: boolean
  // Strict mode for query. Adds additional check for fields('names')/indexes('indexes') existence in sorting and filtering conditions
  strict_mode?: enum[none, names, indexes] //default: names
}
```

#### Responses

- 200 Successful operation

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 400 Invalid arguments supplied

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 403 Forbidden

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 404 Entry not found

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 408 Context timeout

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 500 Unexpected internal error

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

***

### Suggest for autocompletion of SQL query

```
[GET]/db/{database}/suggest
```


This operation pareses SQL query, and suggests autocompletion variants  


#### Parameters(Query)

```ts
q: string
```

```ts
pos: integer
```

```ts
line: integer
```

#### Responses

- 200 successful operation

`application/json`

```ts
{
  suggests?: string[]
  // Error message
  error?: string
  // Error position
  error_location: {
    // Line where the error starts, starting from 0
    line_start?: integer
    // Error position in bytes, starting from 0
    column_start?: integer
    // Line where the error ends, starting from 0
    line_end?: integer
    // Error position in bytes, starting from 0
    column_end?: integer
  }
}
```

- 400 Invalid arguments supplied

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 403 Forbidden

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 404 Entry not found

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 408 Context timeout

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 500 Unexpected internal error

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

***

### Query documents from namespace

```
[POST]/db/{database}/sqlquery
```


This operation queries documents from namespace by SQL query. Query can be preceded by `EXPLAIN` statement, then query execution plan will be returned with query results.  


#### Parameters(Query)

```ts
with_columns?: boolean
```

```ts
width?: integer
```

```ts
format?: enum[json, msgpack, protobuf, csv-file]
```

#### RequestBody

- */*

```ts
{
  "type": "string"
}
```

#### Responses

- 200 successful operation

`application/json`

```ts
{
  items: {
  }[]
  namespaces?: string[]
  // Enables to client cache returned items. If false, then returned items has been modified  by reindexer, e.g. by select filter, or by functions, and can't be cached
  cache_enabled?: boolean
  // Total count of documents, matched query
  query_total_items?: integer
  aggregations: {
    fields?: string[]
    // Aggregation function
    type: enum[SUM, AVG, MIN, MAX, FACET, DISTINCT]
    // Value, calculated by aggregator
    value?: number
    facets: {
      values?: string[]
      // Count of elements these fields values
      count: integer
    }[]
    distincts?: DistincOneItemDef | DistinctMultiItemDef[]
  }[]
  equal_position?: string[]
  // Query columns for table outputs
  columns: {
    // Column name
    name?: string
    // Column width in percents of total width
    width_percents?: number
    // Column width in chars
    width_chars?: number
    // Maximum count of chars in column
    max_chars?: number
  }[]
  explain?: SingleQueryExplainDef | MergedQueryExplainDef
}
```

- 400 Invalid arguments supplied

`application/json`

```ts
{
  success: boolean
  // Duplicates HTTP response code
  response_code: integer
  // Text description of error details
  description: string
  // Error location
  location: {
    // Line where the error starts, starting from 0
    line_start?: integer
    // Error position in bytes, starting from 0
    column_start?: integer
    // Line where the error ends, starting from 0
    line_end?: integer
    // Error position in bytes, starting from 0
    column_end?: integer
  }
}
```

- 403 Forbidden

`application/json`

```ts
{
  success: boolean
  // Duplicates HTTP response code
  response_code: integer
  // Text description of error details
  description: string
  // Error location
  location: {
    // Line where the error starts, starting from 0
    line_start?: integer
    // Error position in bytes, starting from 0
    column_start?: integer
    // Line where the error ends, starting from 0
    line_end?: integer
    // Error position in bytes, starting from 0
    column_end?: integer
  }
}
```

- 404 Entry not found

`application/json`

```ts
{
  success: boolean
  // Duplicates HTTP response code
  response_code: integer
  // Text description of error details
  description: string
  // Error location
  location: {
    // Line where the error starts, starting from 0
    line_start?: integer
    // Error position in bytes, starting from 0
    column_start?: integer
    // Line where the error ends, starting from 0
    line_end?: integer
    // Error position in bytes, starting from 0
    column_end?: integer
  }
}
```

- 408 Context timeout

`application/json`

```ts
{
  success: boolean
  // Duplicates HTTP response code
  response_code: integer
  // Text description of error details
  description: string
  // Error location
  location: {
    // Line where the error starts, starting from 0
    line_start?: integer
    // Error position in bytes, starting from 0
    column_start?: integer
    // Line where the error ends, starting from 0
    line_end?: integer
    // Error position in bytes, starting from 0
    column_end?: integer
  }
}
```

- 500 Unexpected internal error

`application/json`

```ts
{
  success: boolean
  // Duplicates HTTP response code
  response_code: integer
  // Text description of error details
  description: string
  // Error location
  location: {
    // Line where the error starts, starting from 0
    line_start?: integer
    // Error position in bytes, starting from 0
    column_start?: integer
    // Line where the error ends, starting from 0
    line_end?: integer
    // Error position in bytes, starting from 0
    column_end?: integer
  }
}
```

***

### Get logger configuration

```
[GET]/logging/{component}/config
```


This operation will return logging configuration for the selected component.  
The response contains logger configuration in the following format:  
`{"level":"info","path":"stdout"}`.  


#### Responses

- 200 successful operation

`application/json`

```ts
{
  // Logger level
  level: enum[none, error, warning, info, trace]
  // Logger output path. `none` and empty string disable logging, `stdout` enables logging to stdout, other values enable logging to the specified file.
  path: string
}
```

- 400 Invalid arguments supplied

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 403 Forbidden

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 404 Entry not found

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 500 Unexpected internal error

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

***

### Update logger configuration

```
[PUT]/logging/{component}/config
```


This operation will update the logging level for the selected component.  
The request body contains logger configuration in the following format: `{"level":"info"}`.  
The log output target cannot be changed through the REST API. It is configured at startup through CLI options,  
`server.yml`, or the configuration object.  
Logging configuration is kept until server restart. After restart loggers are initialized from CLI options,  
`server.yml`, or the configuration object.  


#### RequestBody

- application/json

```ts
{
  // Logger level
  level: enum[none, error, warning, info, trace]
}
```

#### Responses

- 200 Successful operation

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 400 Invalid arguments supplied

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 403 Forbidden

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 404 Entry not found

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 500 Unexpected internal error

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

***

### Get system information

```
[GET]/check
```


This operation will return system information about server version, uptime, and resources consumption

#### Responses

- 200 successful operation

`application/json`

```ts
{
  // Server version
  version?: string
  // Server uptime in seconds
  uptime?: integer
  // Server start time in unix timestamp
  start_time?: integer
  // Current heap size in bytes
  heap_size?: integer
  // Current inuse allocated memory size in bytes
  current_allocated_bytes?: integer
  // Heap free size in bytes
  pageheap_free?: integer
  // Unmapped free heap size in bytes
  pageheap_unmapped?: integer
  // RPC server address
  rpc_address?: string
  // HTTP server address
  http_address?: string
  // Path to storage
  storage_path?: string
  // RPC server log path
  rpc_log?: string
  // GRPC server log path
  grpc_log?: string
  // HTTP server log path
  http_log?: string
  // Reindexer core log path
  core_log?: string
  // Reindexer server log path
  server_log?: string
  // Log level, should be one of these: trace, debug, info, warning, error, critical
  log_level?: string
  // Reindexer core log level
  core_log_level?: string
  // Reindexer server log level
  server_log_level?: string
  // RPC server log level
  rpc_log_level?: string
  // GRPC server log level
  grpc_log_level?: string
  // HTTP server log level
  http_log_level?: string
}
```

- 400 Invalid arguments supplied

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 403 Forbidden

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 404 Entry not found

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 408 Context timeout

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 500 Unexpected internal error

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

***

### Try to release free memory back to the operating system for reuse by other applications.

```
[POST]/allocator/drop_cache
```


Try to release free memory back to the operating system for reuse. Only for tcmalloc allocator.

#### Responses

- 200 Successful operation

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 403 Forbidden

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

***

### Get memory usage information

```
[GET]/allocator/info
```


This operation will return memory usage information from tcmalloc allocator.

#### Responses

- 200 successful operation

- 400 Invalid arguments supplied

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 403 Forbidden

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 404 Entry not found

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 408 Context timeout

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 500 Unexpected internal error

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

***

### Get user role

```
[GET]/user/role
```


Get the role of the currently authorized user in the Reindexer. If authorization is disabled, the owner's role is returned

#### Responses

- 200 successful operation

`application/json`

```ts
{
  // User role
  user_role?: enum[owner, db_admin, data_write, data_read, none, unauthorized]
}
```

- 401 Forbidden

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

***

### Get activity stats information

```
[GET]/db/{database}/namespaces/%23activitystats/items
```


This operation will return detailed information about current activity of all connected to the database clients

#### Responses

- 200 successful operation

`application/json`

```ts
{
  // Total count of documents, matched specified filters
  total_items?: integer
  items: {
    // Client identifier
    client: string
    // User name
    user?: string
    // Query text
    query: string
    // Query identifier
    query_id: integer
    // Query start time
    query_start: string
    // Current operation state
    state: enum[in_progress, wait_lock, sending, indexes_lookup, select_loop, proxied_via_cluster_proxy, proxied_via_sharding_proxy, items_deletion, items_modification, wait_replication]
    lock_description?: string
  }[]
}
```

- 400 Invalid arguments supplied

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 403 Forbidden

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 404 Entry not found

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 408 Context timeout

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 500 Unexpected internal error

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

***

### Get client connection information

```
[GET]/db/{database}/namespaces/%23clientsstats/items
```


This operation will return detailed information about all connections on the server

#### Responses

- 200 successful operation

`application/json`

```ts
{
  // Count of connected clients
  total_items?: integer
  items: {
    // Connection identifier
    connection_id: integer
    // Ip
    ip: string
    // User name
    user_name: string
    // User right
    user_rights: string
    // Database name
    db_name: string
    // Current activity
    current_activity: string
    // Server start time in unix timestamp
    start_time: integer
    // Receive byte
    recv_bytes: integer
    // Send byte
    sent_bytes: integer
    // Client version string
    client_version: string
    // Client's application name
    app_name: string
    // Count of currently opened transactions for this client
    tx_count: integer
    // Send buffer size
    send_buf_bytes?: integer
    // Timestamp of last send operation (ms)
    last_send_ts?: integer
    // Timestamp of last recv operation (ms)
    last_recv_ts?: integer
    // Current send rate (bytes/s)
    send_rate?: integer
    // Current recv rate (bytes/s)
    recv_rate?: integer
  }[]
}
```

- 400 Invalid arguments supplied

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 403 Forbidden

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 404 Entry not found

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 408 Context timeout

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 500 Unexpected internal error

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

***

### Get replication statistics

```
[GET]/db/{database}/namespaces/%23replicationstats/items
```


Returns statistics for this node's outgoing asynchronous replication targets or for its synchronous RAFT cluster.

#### Parameters(Query)

```ts
filter: string
```

#### Responses

- 200 successful operation

`application/json`

```ts
{
  // Total replication stat items count
  total_items?: integer
  items: {
    // Replication type. Either 'async' or 'cluster'
    type: string
    wal_syncs: {
      // Syncs count
      count: integer
      // Average sync time
      avg_time_us: integer
      // Max sync time
      max_time_us: integer
    }
    force_syncs:ReplicationSyncStat
    initial_sync: {
      wal_syncs:ReplicationSyncStat
      force_syncs:ReplicationSyncStat
      // Total time of initial sync
      total_time_us: integer
    }
    // Number of the online updates' drops on the updates queue overflow. The nodes are resynchronized after the drop
    update_drops: integer
    // Replication log level
    log_level: enum[none, error, warning, info, trace]
    // Number of online updates waiting to be replicated
    pending_updates_count: integer
    // Number of online updates waiting to be released
    allocated_updates_count: integer
    // Total online updates' size in bytes
    allocated_updates_size: integer
    nodes: {
      // The node's DSN. For a target RAFT cluster, this is the DSN of its current leader. The field is empty until the source validates that leader.
      dsn: string
      dsns?: string[]
      // Node's server id
      server_id: integer
      // Online updates waiting to be replicated to this node
      pending_updates_count: integer
      // Network status
      status: enum[none, offline, online, raft_error]
      // Replication role
      role: enum[none, follower, leader, candidate]
      // Node's synchronization state: 'none' - unknown; 'syncing' - namespaces are being synchronized (WAL or force sync); 'awaiting_resync' - the next synchronization attempt is awaited (before the first one or after an error); 'online_replication' - namespaces are synchronized, updates are replicated online; 'initial_leader_sync' - RAFT leader synchronizes its namespaces with the cluster after the elections; 'suspended' - this node has paused outgoing replication to the target (for example, after losing RAFT leadership)
      sync_state: enum[none, syncing, awaiting_resync, online_replication, initial_leader_sync, suspended]
      // True when this RAFT member is synchronized with the cluster.
      is_synchronized: boolean
      // Number of namespaces still waiting for synchronization to finish on this node.
      queued_namespace_syncs: integer
      last_error: {
        // A value of 0 means no error is recorded.
        code: integer
        // Error message
        message: string
      }
      namespaces?: string[]
      // Status of this member's shared async configuration (all settings except `role`). Available in cluster statistics only. The leader reports its own state and refreshes follower entries when it sends the configuration.
      async_replication_config: {
        // ID assigned by `apply_async_replication_config`. A value of -1 means the member has no configuration source from an action. The ID is omitted when the leader has no confirmed value. It can exceed 2^53.
        source_id?: integer
        // For a follower, reports an error sending or applying the shared configuration. For the leader, reports an error applying the latest configuration after an election.
        apply_error: ReplicationError
      }
    }[]
  }[]
}
```

- 400 Invalid arguments supplied

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 403 Forbidden

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 404 Entry not found

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 500 Unexpected internal error

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

***

### Get memory stats information

```
[GET]/db/{database}/namespaces/%23memstats/items
```


This operation will return detailed information about database memory consumption

#### Responses

- 200 successful operation

`application/json`

```ts
{
  // Total count of documents, matched specified filters
  total_items?: integer
  items: {
    // Name of namespace
    name?: string
    // Type of namespace. For now it's 'namespace' or 'embedders'
    type?: string
    // Total count of documents in namespace
    items_count?: integer
    // Size of strings deleted from namespace, but still used in queryResults
    strings_waiting_to_be_deleted_size?: integer
    // [[deprecated]]. do not use
    updated_unix_nano?: integer
    // Status of disk storage (true, if storage is enabled and writable)
    storage_ok?: boolean
    // Shows if storage is enabled (however it may still be unavailable)
    storage_enabled?: boolean
    // More detailed info about storage status. May contain 'OK', 'DISABLED', 'NO SPACE LEFT' or last error description
    storage_status?: string
    // Filesystem path to namespace storage
    storage_path?: string
    // Background indexes optimization has been completed
    optimization_completed?: boolean
    // Summary of total namespace memory consumption
    total: {
      // Total memory size of stored documents, including system structures
      data_size?: integer
      // Total memory consumption of namespace's indexes
      indexes_size?: integer
      // Total memory consumption of namespace's caches. e.g. idset and join caches
      cache_size?: integer
      // Total memory size, occupation by index optimizer (in bytes)
      index_optimizer_memory?: integer
      // Sum of storage.proxy_size and storage.async_batches_size in bytes
      inmemory_storage_size?: integer
    }
    // Summary of total async storage memory consumption
    storage: {
      // Total memory size, occupied by synchronous proxy map of the AsyncStorage (in bytes)
      proxy_size?: integer
      // Estimated serialized size in bytes of queued batches, excluding the batch being written
      async_batches_size?: integer
      // Number of queued put and delete operations, excluding the batch being written
      async_updates_count?: integer
    }
    // Join cache stats. Stores results of selects to right table by ON condition
    join_cache?: CacheMemStats
    // Query cache stats. Stores results of SELECT COUNT(*) by Where conditions
    query_cache?: CacheMemStats
    // State of namespace replication
    replication: {
      // Last Log Sequence Number (LSN) of applied namespace modification represented as single integer
      last_lsn?: integer
      // Last Log Sequence Number (LSN) of applied namespace record
      last_lsn_v2: {
        // Server ID of record source node
        server_id?: integer
        // Record ID (incremental counter)
        counter?: integer
      }
      // Namespace version, assigned on namespace creation
      ns_version: {
        // Server ID of creater node
        server_id?: integer
        // Version (incremental counter)
        counter?: integer
      }
      // Cluster operation status for the namespace
      clusterization_status: {
        // Server ID of the namespace's leader
        leader_id: integer
        // Namespace role in replication
        role: enum[none, cluster_replica, simple_replica]
        // False on a RAFT member when an external async source owns this namespace. Such namespaces are read-only for clients, including on the secondary leader. Ownership is tracked separately for each namespace.
        is_primary: boolean
        // Server ID of the external node replicating this namespace to the RAFT cluster. Omitted when the namespace is primary or the source is unknown.
        source_server_id?: integer
      }
      // Checksum of all records in namespace
      checksum?: integer
      // Write Ahead Log (WAL) records count
      wal_count?: integer
      // Total memory consumption of Write Ahead Log (WAL)
      wal_size?: integer
      // Current node ID
      server_id?: integer
      // Last update time
      updated_unix_nano?: integer
      // Items count in namespace
      data_count?: integer
      // Admissible replication token of the namespace
      admissible_token?: string
    }
    indexes: {
      // Name of index. There are special index with name `-tuple`. It's stores original document's json structure with non indexed fields
      name?: string
      // Count of unique keys values stored in index
      unique_keys_count?: integer
      // Total memory consumption (in bytes) of reverse index b-tree structures. For `dense` and `store` indexes always 0
      idset_btree_size?: integer
      // Total memory consumption (in bytes) of reverse index vectors. For `store` indexes always 0
      idset_plain_size?: integer
      // Total memory consumption (in bytes) of SORT statement and `GT`, `LT` conditions optimized structures. Applicable only to `tree` indexes
      sort_orders_size?: integer
      // Idset cache stats. Stores merged reverse index results of SELECT field IN(...) by IN(...) keys
      idset_cache?: CacheMemStats
      // Accounted memory (in bytes) of the main indexing structures (fulltext, ANN, etc.)
      indexing_struct_size?: integer
      // Memory estimates in bytes. All fields except postings_capacity_size and packed_data_size add up to indexing_struct_size. Source strings and query cache are reported separately. Allocator overhead and old posting lists temporarily retained by concurrent readers are excluded
      indexing_struct_details: {
        // UTF-16 word storage, including metadata and reserved capacity
        words_size?: integer
        // Word hash table and its UTF-8 strings
        words_map_size?: integer
        // Reserved word ID array
        word_ids_size?: integer
        // Suffix trees and their container
        suffixes_size?: integer
        // Typo tables, key group buffers and their container, including reserved capacity
        typos_size?: integer
        // Current posting lists, their buffers, containers and publication locks. Excludes shared_ptr control blocks
        postings_size?: integer
        // Subset of postings_size: allocated posting buffers. In CPU mode includes heap allocations for positions
        postings_capacity_size?: integer
        // Subset of postings_capacity_size: used packed bytes, including stale postings. Present only in Memory mode. The difference is unused buffer capacity
        packed_data_size?: integer
        // Virtual document array and its row/data-reference buffers. Excludes source strings
        vdocs_size?: integer
        // Virtual document versions and per-field word counts
        vdoc_merge_info_size?: integer
        // Reserved row ID to virtual document ID mapping
        vdoc_id_map_size?: integer
        // Reserved free virtual document ID array
        free_vdoc_ids_size?: integer
        // Reserved pending indexing queue, including unused capacity after fulltext index builds
        pending_vdocs_size?: integer
        // Estimated deduplication set key bytes; excludes hash table overhead
        vdoc_set_size?: integer
        // Accounted term boosts, synonym dictionaries and variant helpers, stemmer language strings and field word-count sums
        auxiliary_size?: integer
      }
      // Total memory consumation (in bytes) of shared vectors keeper structures (ANN indexes only)
      vectors_keeper_size?: integer
      // Total memory consumption (in bytes) of documents's data, held by index
      data_size?: integer
      // Updates count, pending in index updates tracker
      tracked_updates_count?: integer
      // Buckets count in index updates tracker map
      tracked_updates_buckets?: integer
      // Updates tracker map size in bytes
      tracked_updates_size?: integer
      // Updates tracker map overflow (number of elements, stored outside of the main buckets)
      tracked_updates_overflow?: integer
      // Shows whether KNN/fulltext indexing structure is fully built. If this field is missing, index does not require any specific build steps
      is_built?: boolean
      text_index_stats: {
        // Number of items represented in the fulltext index, counting identical texts separately
        indexed_items_count?: integer
        // Number of live virtual documents in the fulltext index
        total_vdocs?: integer
        // Number of removed virtual-document slots waiting for reuse
        removed_vdocs?: integer
        // Number of permanently retired virtual-document slots that cannot be reused
        dead_vdocs?: integer
        // Dictionary words, including words with only stale postings or empty lists. Pending documents are not included until the index is built
        words_count?: integer
        // Distinct typo variants, including variants without skipped characters. Counts persist until dictionary rebuild
        typos_groups_count?: integer
        // Sum of key counts across all typo groups, including variants without skipped characters. Multiple references to the same word are counted separately. Counts persist until dictionary rebuild
        typos_keys_count?: integer
      }
      // Shows whether HNSW-index quantized. If this field is nil, index does not support quantization
      is_quantized?: boolean
      upsert_embedder: {
        // Last request execution status
        last_request_result?: enum[OK, ERROR]
        last_error: {
          // Error code. 0 - no error.
          code?: integer
          // Error message
          message?: string
        }
      }
      query_embedder:EmbedderStatus
    }[]
    embedding_caches: {
      // Tag of cache from configuration
      cache_tag?: string
      // Capacity of cache
      capacity?: integer
      cache: {
        // Total memory consumption by this cache
        total_size?: integer
        // Count of used elements stored in this cache
        items_count?: integer
        // Count of empty elements slots in this cache
        empty_count?: integer
        // Number of hits of queries, to store results in cache
        hit_count_limit?: integer
      }
      // Status of disk storage (true, if storage is enabled and writable)
      storage_ok?: boolean
      // More detailed info about storage status. May contain 'OK', 'DISABLED', 'FAILED' or last error description
      storage_status?: string
      // Filesystem path to namespace storage
      storage_path?: string
      // Disk space occupied by storage
      storage_size?: integer
    }[]
    // Status of tags matcher
    tags_matcher: {
      // Current count of tags in tags matcher
      tags_count?: integer
      // Maximum count of tags in tags matcher
      max_tags_count?: integer
      // Version of tags matcher
      version?: integer
      // State token of tags matcher
      state_token?: integer
    }
  }[]
}
```

- 400 Invalid arguments supplied

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 403 Forbidden

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 404 Entry not found

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 408 Context timeout

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 500 Unexpected internal error

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

***

### Get performance stats information

```
[GET]/db/{database}/namespaces/%23perfstats/items
```


This operation will return detailed information about database performance timings. By default performance stats is turned off.

#### Responses

- 200 successful operation

`application/json`

```ts
{
  // Total count of documents, matched specified filters
  total_items?: integer
  items: {
    // Name of namespace
    name?: string
    // Performance statistics for update operations
    updates?: CommonPerfStats
    // Performance statistics for select operations
    selects?: CommonPerfStats
    // Performance statistics for transactions
    transactions: {
      // Total transactions count for this namespace
      total_count?: integer
      // Total namespace copy operations
      total_copy_count?: integer
      // Average steps count in transactions for this namespace
      avg_steps_count?: integer
      // Minimum steps count in transactions for this namespace
      min_steps_count?: integer
      // Maximum steps count in transactions for this namespace
      max_steps_count?: integer
      // Average transaction preparation time usec
      avg_prepare_time_us?: integer
      // Minimum transaction preparation time usec
      min_prepare_time_us?: integer
      // Maximum transaction preparation time usec
      max_prepare_time_us?: integer
      // Average transaction commit time usec
      avg_commit_time_us?: integer
      // Minimum transaction commit time usec
      min_commit_time_us?: integer
      // Maximum transaction commit time usec
      max_commit_time_us?: integer
      // Average namespace copy time usec
      avg_copy_time_us?: integer
      // Maximum namespace copy time usec
      min_copy_time_us?: integer
      // Minimum namespace copy time usec
      max_copy_time_us?: integer
    }
    // Performance of asynchronous storage flushes. A flush can write multiple batches.
    flushes: {
      // Number of flushes that wrote at least one batch
      total_count?: integer
      // Number of flushes in the last completed second
      last_sec_count?: integer
      // Average flush latency in microseconds
      total_avg_latency_us?: integer
      // Average flush latency in microseconds in the last completed second
      last_sec_avg_latency_us?: integer
      // Minimum flush latency in microseconds
      min_latency_us?: integer
      // Maximum flush latency in microseconds
      max_latency_us?: integer
      // Latency of the most recent flush in microseconds
      last_flush_latency_us?: integer
      // Total number of updates written to storage
      total_flushed_updates_count?: integer
      // Number of updates written in the last completed second
      last_sec_flushed_updates_count?: integer
      // Number of updates written by the most recent flush
      last_flushed_updates_count?: integer
    }
    // Performance statistics for specific LRU-cache instance
    join_cache: {
      // Queries total count
      total_queries?: integer
      // Cache hit rate (hits / total_queries)
      cache_hit_rate?: number
      // Determines if cache is currently in use. Usually it has 'false' value for uncommitted indexes
      is_active?: boolean
    }
    query_count_cache:LRUCachePerfStats
    indexes: {
      // Name of index
      name?: string
      updates:UpdatePerfStats
      selects:SelectPerfStats
      cleans: {
        // Total count of queries to this object
        total_queries_count?: integer
        // Average latency (execution time) for queries to this object
        total_avg_latency_us?: integer
        // Average waiting time for acquiring lock to this object
        total_avg_lock_time_us?: integer
        // Count of queries to this object, requested at last second
        last_sec_qps?: integer
        // Average latency (execution time) for queries to this object at last second
        last_sec_avg_latency_us?: integer
        // Average waiting time for acquiring lock to this object at last second
        last_sec_avg_lock_time_us?: integer
        // Standard deviation of latency values
        latency_stddev?: number
        // Minimal latency value
        min_latency_us?: integer
        // Maximum latency value
        max_latency_us?: integer
      }
      cache:LRUCachePerfStats
      upsert_embedder: {
        // Total number of calls to a specific embedder
        total_queries_count?: integer
        // Total number of requested vectors
        total_embed_documents_count?: integer
        // Number of calls to the embedder in the last second
        last_sec_qps?: integer
        // Number of embedded documents in the last second
        last_sec_dps?: integer
        // Total number of errors accessing the embedder
        total_errors_count?: integer
        // Number of errors in the last second
        last_second_errors_count?: integer
        // Current number of connections in use
        conn_in_use?: integer
        // Average number of connections used over the last second
        last_sec_avg_conn_in_use?: integer
        // Average overall autoembedding latency (over all time)
        total_avg_latency_us?: integer
        // Average autoembedding latency (over the last second)
        last_sec_avg_latency_us?: integer
        // Maximum total autoembedding latency (all time)
        max_latency_us?: integer
        // Minimum overall autoembedding latency (all time)
        min_latency_us?: integer
        // Average latency of waiting for a connection from the pool (over all time)
        total_avg_conn_await_latency_us?: integer
        // Average latency of waiting for a connection from the pool (over the last second)
        last_sec_avg_conn_await_latency_us?: integer
        // Average auto-embedding latency on cache miss (over all time)
        total_avg_embed_latency_us?: integer
        // Average auto-embedding latency for cache misses (last second)
        last_sec_avg_embed_latency_us?: integer
        // Maximum auto-embedding latency on cache miss (all time)
        max_embed_latency_us?: integer
        // Minimum auto-embedding latency on cache miss (all time)
        min_embed_latency_us?: integer
        // Average auto-embedding latency for cache hits (over all time)
        total_avg_cache_latency_us?: integer
        // Average auto-embedding latency for cache hits (last second)
        last_sec_avg_cache_latency_us?: integer
        // Maximum auto-embedding latency on a cache hit (all time)
        max_cache_latency_us?: integer
        // Minimum auto-embedding latency for a cache hit (all time)
        min_cache_latency_us?: integer
        // Total amount of data received from the embedding service over the network
        input_traffic_total_bytes?: integer
        // Total amount of data sent to the embedding service over the network
        output_traffic_total_bytes?: integer
        // Performance statistics for specific Embedder LRU-cache instance
        cache: {
          // Name. Identifier for linking settings
          cache_tag?: string
          // Queries total count
          total_queries?: integer
          // Cache hit rate (hits / total_queries)
          cache_hit_rate?: number
          // Determines if cache is currently in use. Usually it has 'false' value for uncommitted indexes
          is_active?: boolean
        }
      }
      query_embedder:EmbedderPerfStat
    }[]
  }[]
}
```

- 400 Invalid arguments supplied

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 403 Forbidden

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 404 Entry not found

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 408 Context timeout

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 500 Unexpected internal error

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

***

### Get SELECT queries performance stats information

```
[GET]/db/{database}/namespaces/%23queriesperfstats/items
```


This operation will return detailed information about database memory consumption. By default quires performance stat is turned off.

#### Responses

- 200 successful operation

`application/json`

```ts
{
  // Total count of documents, matched specified filters
  total_items?: integer
  // Performance statistics per each query
  items?: CommonPerfStats & {
     // normalized SQL representation of query
     query?: string
     // not normalized SQL representation of longest query
     longest_query?: string
   }[]
}
```

- 400 Invalid arguments supplied

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 403 Forbidden

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 404 Entry not found

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 408 Context timeout

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 500 Unexpected internal error

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

***

### Get system configs

```
[GET]/db/{database}/namespaces/%23config/items
```


This operation will return system configs

#### Responses

- 200 successful operation

`application/json`

```ts
{
  items: {
    type: enum[profiling, namespaces, replication, async_replication, embedders, action] //default: profiling
    profiling: {
      // Enables tracking activity statistics
      activitystats?: boolean
      // Enables tracking memory statistics
      memstats?: boolean //default: true
      // Enables tracking overall performance statistics
      perfstats?: boolean
      // Enables record queries performance statistics
      queriesperfstats?: boolean
      // Minimum query execution time to be recorded in #queriesperfstats namespace
      queries_threshold_us?: integer
      // Parameters for logging long queries and transactions
      long_queries_logging: {
        select: {
          // Threshold value for logging SELECT queries, if -1 logging is disabled
          threshold_us?: integer
          // Output the query in a normalized form
          normalized?: boolean
        }
        update_delete: {
          // Threshold value for logging UPDATE and DELETE queries, if -1 logging is disabled
          threshold_us?: integer
          // Output the query in a normalized form
          normalized?: boolean
        }
        transaction: {
          // Threshold value for total transaction commit time, if -1 logging is disabled
          threshold_us?: integer
          // Threshold value for the average step duration time in a transaction, if -1 logging is disabled
          avg_step_threshold_us?: integer
        }
      }
    }
    namespaces: {
      // Name of namespace, or `*` for setting to all namespaces
      namespace?: string
      // Log level of queries core logger
      log_level?: enum[none, error, warning, info, trace]
      // Join cache mode
      join_cache_mode?: enum[aggressive, on, off] //default: off
      // Enable namespace copying for transaction with steps count greater than this value (if copy_politics_multiplier also allows this)
      start_copy_policy_tx_size?: integer //default: 10000
      // Disables copy policy if namespace size is greater than copy_policy_multiplier * start_copy_policy_tx_size
      copy_policy_multiplier?: integer //default: 5
      // Force namespace copying for transaction with steps count greater than this value
      tx_size_to_always_copy?: integer //default: 100000
      // Count of threads, that will be created during transaction's commit to insert data into multithread ANN-indexes
      tx_vec_insertion_threads?: integer //default: 4
      // Timeout before background indexes optimization start after last update. 0 - disable optimizations
      optimization_timeout_ms?: integer //default: 800
      // Maximum number of background threads of sort indexes optimization. 0 - disable sort optimizations
      optimization_sort_workers?: integer //default: 4
      // Timeout before background fulltext postings cleanup start after last update. Independent from optimization_timeout_ms / optimization_sort_workers. 0 - disable cleanup
      ft_cleanup_timeout_ms?: integer //default: 50
      // Maximum WAL size for this namespace (maximum count of WAL records)
      wal_size?: integer //default: 4000000
      // Maximum preselect size for optimization of inner join by insertion of filters. If max_preselect_size is 0, then only max_preselect_part will be used. If max_preselect_size is 0 and max_preselect_part is 0, optimization with preselect will not be applied. If max_preselect_size is 0 and max_preselect_part is 1.0, then the optimization will always be applied
      max_preselect_size?: integer //default: 1000
      // Maximum preselect part of namespace's items for optimization of inner join by insertion of filters. If max_preselect_part is 0, then only max_preselect_size will be used. If max_preselect_size is 0 and max_preselect_part is 0, optimization with preselect will not be applied. If max_preselect_size is 0 and max_preselect_part is 1.0, then the optimization will always be applied
      max_preselect_part?: number //default: 0.1
      // Minimum preselect size for optimization of inner join by insertion of filters. Min_preselect_size will be used as preselect limit if (max_preselect_part * ns.size) is less than this value
      min_preselect_size?: integer //default: 1000
      // Maximum number of IdSet iterations of namespace preliminary result size for optimization
      max_iterations_idset_preresult?: integer //default: 20000
      // Enables 'simple counting mode' for index updates tracker. This will increase index optimization time, however may reduce insertion time
      index_updates_counting_mode?: boolean
      // Enables synchronous storage flush inside write-calls, if async updates count is more than sync_storage_flush_limit. 0 - disables synchronous storage flush, in this case storage will be flushed in background thread only
      sync_storage_flush_limit?: integer //default: 20000
      // Maximum estimated size of an async storage chunk in bytes. A larger operation gets its own chunk. Zero keeps only the 11000-operation limit. This setting takes effect on the next operation and does not trigger a synchronous flush or change buffer recycling.
      storage_flush_chunk_size_bytes?: integer //default: 0
      // Delay between last and namespace update background ANN-indexes storage cache creation. Storage cache is required for ANN-indexes for faster startup. 0 - disables background cache creation (cache will still be created on the database shutdown)
      ann_storage_cache_build_timeout_ms?: integer //default: 5000
      // Strict mode for queries. Adds additional check for fields('names')/indexes('indexes') existence in sorting and filtering conditions
      strict_mode?: enum[none, names, indexes] //default: names
      cache: {
        // Max size of the index IdSets cache in bytes (per index). Each index has it's own independent cache. This cache is used in any selections to store resulting sets of internal document IDs (it does not stores documents' content itself)
        index_idset_cache_size?: integer //default: 134217728
        // Default 'hits to cache' for index IdSets caches. This value determines how many requests required to put results into cache. For example with value of 2: first request will be executed without caching, second request will generate cache entry and put results into the cache and third request will get cached results. This value may be automatically increased if cache is invalidation too fast
        index_idset_hits_to_cache?: integer //default: 2
        // Max size of the fulltext indexes IdSets cache in bytes (per index). Each fulltext index has it's own independent cache. This cache is used in any selections to store resulting sets of internal document IDs, FT ranks and highlighted areas (it does not stores documents' content itself)
        ft_index_cache_size?: integer //default: 134217728
        // Default 'hits to cache' for fulltext index IdSets caches. This value determines how many requests required to put results into cache. For example with value of 2: first request will be executed without caching, second request will generate cache entry and put results into the cache and third request will get cached results. This value may be automatically increased if cache is invalidation too fast
        ft_index_hits_to_cache?: integer //default: 2
        // Max size of the index IdSets cache in bytes for each namespace. This cache will be enabled only if 'join_cache_mode' property is not 'off'. It stores resulting IDs, serialized JOINed queries and any other 'preselect' information for the JOIN queries (when target namespace is right namespace of the JOIN)
        joins_preselect_cache_size?: integer //default: 134217728
        // Default 'hits to cache' for joins preselect cache of the current namespace. This value determines how many requests required to put results into cache. For example with value of 2: first request will be executed without caching, second request will generate cache entry and put results into the cache and third request will get cached results. This value may be automatically increased if cache is invalidation too fast
        joins_preselect_hit_to_cache?: integer //default: 2
        // Max size of the cache for COUNT_CACHED() aggregation in bytes for each namespace. This cache stores resulting COUNTs and serialized queries for the COUNT_CACHED() aggregations
        query_count_cache_size?: integer //default: 134217728
        // Default 'hits to cache' for COUNT_CACHED() aggregation of the current namespace. This value determines how many requests required to put results into cache. For example with value of 2: first request will be executed without caching, second request will generate cache entry and put results into the cache and third request will get cached results. This value may be automatically increased if cache is invalidation too fast
        query_count_hit_to_cache?: integer //default: 2
      }
    }[]
    replication: {
      // Node ID used in replication. Prefer a distinct ID for every node in the replication setup. IDs must be unique within each RAFT cluster.
      server_id?: integer
      // All nodes connected by asynchronous or RAFT replication must use the same cluster ID.
      cluster_id?: integer //default: 2
      admissible_replication_tokens: {
        token?: string
        namespaces?: string[]
      }[]
    }
    // Outgoing async replication settings. In a multi-node RAFT cluster the elected leader distributes all settings except the local `role`.
    async_replication: {
      // Local role for asynchronous replication. When the replicator starts, `leader` clears the replica role of local namespaces outside the RAFT configuration. With `follower` or `none`, local namespaces keep their roles. A standalone node or the elected RAFT leader can send updates with any of these settings. To stop outgoing replication, set `nodes` to `[]`.
      role?: enum[none, follower, leader]
      // Application name, used by replicator as a login tag
      app_name?: string
      // Node response timeout for online-replication (seconds)
      online_updates_timeout_sec?: integer
      // Network timeout for communication with followers (for force and wal synchronization), in seconds
      sync_timeout_sec?: integer
      // Delay in milliseconds before the next synchronization attempt after an error.
      retry_sync_interval_msec?: integer //default: 20000
      // Number of data replication threads
      sync_threads?: integer
      // Max number of concurrent force/wal sync's per thread
      syncs_per_thread?: integer
      // Number of coroutines for updates batching (per replica). Higher value here may help to reduce networks triparound await time, but will require more RAM
      batching_routines_count?: integer
      // Delay between write operation and replication. Larger values here will lead to higher replication latency and buffering, but also will provide more effective network batching and CPU utilization
      online_updates_delay_msec?: integer
      // Enable network traffic compression
      enable_compression?: boolean
      // Maximum number of WAL records, which will be copied after force-sync
      max_wal_depth_on_force_sync?: integer
      // force resync on logic error conditions
      force_sync_on_logic_error?: boolean
      // force resync on wrong data hash conditions
      force_sync_on_wrong_data_hash?: boolean
      // Replication log level on replicator's startup
      log_level?: enum[none, error, warning, info, trace]
      namespaces?: string[]
      // Token of the current node that it sends to the follower for verification
      self_replication_token?: string
      nodes: {
        // DSN of a single target node. Set exactly one of `dsn` and `dsns`. Both accept `cproto://` and `cprotos://`.
        dsn?: string
        dsns?: string[]
        namespaces?: string[]
      }[]
    }
    caches: {
      // Name. Identifier for linking settings. Special value '*' is supported (applies to all)
      cache_tag?: string
      // Maximum size of the embedding results cache in items. This cache will only be enabled if the 'max_cache_items' property is not 'off' (value 0). It stores the results of the embedding calculation
      max_cache_items?: integer //default: 1000000
      // Default 'hits to cache' for embedding calculation cache. This value determines how many requests required to put results into cache. For example with value of 2: first request will be executed without caching, second request will generate cache entry and put results into the cache and third request will get cached results. 0 and 1 mean - when value added goes straight to the cache
      hit_to_cache?: integer //default: 1
    }[]
    // To run a command, upsert a `#config` item with `type` set to `action`. Put the command name and its parameters in the `action` object.
    action?: RestartReplicationAction | ResetReplicationRoleAction | SynchronizeReplicationRolesAction | ApplyAsyncReplicationConfigAction | SetLeaderNodeAction | SetLogLevelAction | ApplyShardingConfigAction | DropAnnStorageCacheAction | RebuildIvfIndexAction | CreateEmbeddingsAction | ClearEmbeddersCacheAction
  }[]
}
```

- 400 Invalid arguments supplied

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 403 Forbidden

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 404 Entry not found

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 408 Context timeout

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 500 Unexpected internal error

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

***

### Update system config

```
[PUT]/db/{database}/namespaces/%23config/items
```


Updates an existing `#config` item identified by `type`. To create or update an item, use  
`PATCH` on the same path.  


#### RequestBody

- */*

```ts
{
  type: enum[profiling, namespaces, replication, async_replication, embedders, action] //default: profiling
  profiling: {
    // Enables tracking activity statistics
    activitystats?: boolean
    // Enables tracking memory statistics
    memstats?: boolean //default: true
    // Enables tracking overall performance statistics
    perfstats?: boolean
    // Enables record queries performance statistics
    queriesperfstats?: boolean
    // Minimum query execution time to be recorded in #queriesperfstats namespace
    queries_threshold_us?: integer
    // Parameters for logging long queries and transactions
    long_queries_logging: {
      select: {
        // Threshold value for logging SELECT queries, if -1 logging is disabled
        threshold_us?: integer
        // Output the query in a normalized form
        normalized?: boolean
      }
      update_delete: {
        // Threshold value for logging UPDATE and DELETE queries, if -1 logging is disabled
        threshold_us?: integer
        // Output the query in a normalized form
        normalized?: boolean
      }
      transaction: {
        // Threshold value for total transaction commit time, if -1 logging is disabled
        threshold_us?: integer
        // Threshold value for the average step duration time in a transaction, if -1 logging is disabled
        avg_step_threshold_us?: integer
      }
    }
  }
  namespaces: {
    // Name of namespace, or `*` for setting to all namespaces
    namespace?: string
    // Log level of queries core logger
    log_level?: enum[none, error, warning, info, trace]
    // Join cache mode
    join_cache_mode?: enum[aggressive, on, off] //default: off
    // Enable namespace copying for transaction with steps count greater than this value (if copy_politics_multiplier also allows this)
    start_copy_policy_tx_size?: integer //default: 10000
    // Disables copy policy if namespace size is greater than copy_policy_multiplier * start_copy_policy_tx_size
    copy_policy_multiplier?: integer //default: 5
    // Force namespace copying for transaction with steps count greater than this value
    tx_size_to_always_copy?: integer //default: 100000
    // Count of threads, that will be created during transaction's commit to insert data into multithread ANN-indexes
    tx_vec_insertion_threads?: integer //default: 4
    // Timeout before background indexes optimization start after last update. 0 - disable optimizations
    optimization_timeout_ms?: integer //default: 800
    // Maximum number of background threads of sort indexes optimization. 0 - disable sort optimizations
    optimization_sort_workers?: integer //default: 4
    // Timeout before background fulltext postings cleanup start after last update. Independent from optimization_timeout_ms / optimization_sort_workers. 0 - disable cleanup
    ft_cleanup_timeout_ms?: integer //default: 50
    // Maximum WAL size for this namespace (maximum count of WAL records)
    wal_size?: integer //default: 4000000
    // Maximum preselect size for optimization of inner join by insertion of filters. If max_preselect_size is 0, then only max_preselect_part will be used. If max_preselect_size is 0 and max_preselect_part is 0, optimization with preselect will not be applied. If max_preselect_size is 0 and max_preselect_part is 1.0, then the optimization will always be applied
    max_preselect_size?: integer //default: 1000
    // Maximum preselect part of namespace's items for optimization of inner join by insertion of filters. If max_preselect_part is 0, then only max_preselect_size will be used. If max_preselect_size is 0 and max_preselect_part is 0, optimization with preselect will not be applied. If max_preselect_size is 0 and max_preselect_part is 1.0, then the optimization will always be applied
    max_preselect_part?: number //default: 0.1
    // Minimum preselect size for optimization of inner join by insertion of filters. Min_preselect_size will be used as preselect limit if (max_preselect_part * ns.size) is less than this value
    min_preselect_size?: integer //default: 1000
    // Maximum number of IdSet iterations of namespace preliminary result size for optimization
    max_iterations_idset_preresult?: integer //default: 20000
    // Enables 'simple counting mode' for index updates tracker. This will increase index optimization time, however may reduce insertion time
    index_updates_counting_mode?: boolean
    // Enables synchronous storage flush inside write-calls, if async updates count is more than sync_storage_flush_limit. 0 - disables synchronous storage flush, in this case storage will be flushed in background thread only
    sync_storage_flush_limit?: integer //default: 20000
    // Maximum estimated size of an async storage chunk in bytes. A larger operation gets its own chunk. Zero keeps only the 11000-operation limit. This setting takes effect on the next operation and does not trigger a synchronous flush or change buffer recycling.
    storage_flush_chunk_size_bytes?: integer //default: 0
    // Delay between last and namespace update background ANN-indexes storage cache creation. Storage cache is required for ANN-indexes for faster startup. 0 - disables background cache creation (cache will still be created on the database shutdown)
    ann_storage_cache_build_timeout_ms?: integer //default: 5000
    // Strict mode for queries. Adds additional check for fields('names')/indexes('indexes') existence in sorting and filtering conditions
    strict_mode?: enum[none, names, indexes] //default: names
    cache: {
      // Max size of the index IdSets cache in bytes (per index). Each index has it's own independent cache. This cache is used in any selections to store resulting sets of internal document IDs (it does not stores documents' content itself)
      index_idset_cache_size?: integer //default: 134217728
      // Default 'hits to cache' for index IdSets caches. This value determines how many requests required to put results into cache. For example with value of 2: first request will be executed without caching, second request will generate cache entry and put results into the cache and third request will get cached results. This value may be automatically increased if cache is invalidation too fast
      index_idset_hits_to_cache?: integer //default: 2
      // Max size of the fulltext indexes IdSets cache in bytes (per index). Each fulltext index has it's own independent cache. This cache is used in any selections to store resulting sets of internal document IDs, FT ranks and highlighted areas (it does not stores documents' content itself)
      ft_index_cache_size?: integer //default: 134217728
      // Default 'hits to cache' for fulltext index IdSets caches. This value determines how many requests required to put results into cache. For example with value of 2: first request will be executed without caching, second request will generate cache entry and put results into the cache and third request will get cached results. This value may be automatically increased if cache is invalidation too fast
      ft_index_hits_to_cache?: integer //default: 2
      // Max size of the index IdSets cache in bytes for each namespace. This cache will be enabled only if 'join_cache_mode' property is not 'off'. It stores resulting IDs, serialized JOINed queries and any other 'preselect' information for the JOIN queries (when target namespace is right namespace of the JOIN)
      joins_preselect_cache_size?: integer //default: 134217728
      // Default 'hits to cache' for joins preselect cache of the current namespace. This value determines how many requests required to put results into cache. For example with value of 2: first request will be executed without caching, second request will generate cache entry and put results into the cache and third request will get cached results. This value may be automatically increased if cache is invalidation too fast
      joins_preselect_hit_to_cache?: integer //default: 2
      // Max size of the cache for COUNT_CACHED() aggregation in bytes for each namespace. This cache stores resulting COUNTs and serialized queries for the COUNT_CACHED() aggregations
      query_count_cache_size?: integer //default: 134217728
      // Default 'hits to cache' for COUNT_CACHED() aggregation of the current namespace. This value determines how many requests required to put results into cache. For example with value of 2: first request will be executed without caching, second request will generate cache entry and put results into the cache and third request will get cached results. This value may be automatically increased if cache is invalidation too fast
      query_count_hit_to_cache?: integer //default: 2
    }
  }[]
  replication: {
    // Node ID used in replication. Prefer a distinct ID for every node in the replication setup. IDs must be unique within each RAFT cluster.
    server_id?: integer
    // All nodes connected by asynchronous or RAFT replication must use the same cluster ID.
    cluster_id?: integer //default: 2
    admissible_replication_tokens: {
      token?: string
      namespaces?: string[]
    }[]
  }
  // Outgoing async replication settings. In a multi-node RAFT cluster the elected leader distributes all settings except the local `role`.
  async_replication: {
    // Local role for asynchronous replication. When the replicator starts, `leader` clears the replica role of local namespaces outside the RAFT configuration. With `follower` or `none`, local namespaces keep their roles. A standalone node or the elected RAFT leader can send updates with any of these settings. To stop outgoing replication, set `nodes` to `[]`.
    role?: enum[none, follower, leader]
    // Application name, used by replicator as a login tag
    app_name?: string
    // Node response timeout for online-replication (seconds)
    online_updates_timeout_sec?: integer
    // Network timeout for communication with followers (for force and wal synchronization), in seconds
    sync_timeout_sec?: integer
    // Delay in milliseconds before the next synchronization attempt after an error.
    retry_sync_interval_msec?: integer //default: 20000
    // Number of data replication threads
    sync_threads?: integer
    // Max number of concurrent force/wal sync's per thread
    syncs_per_thread?: integer
    // Number of coroutines for updates batching (per replica). Higher value here may help to reduce networks triparound await time, but will require more RAM
    batching_routines_count?: integer
    // Delay between write operation and replication. Larger values here will lead to higher replication latency and buffering, but also will provide more effective network batching and CPU utilization
    online_updates_delay_msec?: integer
    // Enable network traffic compression
    enable_compression?: boolean
    // Maximum number of WAL records, which will be copied after force-sync
    max_wal_depth_on_force_sync?: integer
    // force resync on logic error conditions
    force_sync_on_logic_error?: boolean
    // force resync on wrong data hash conditions
    force_sync_on_wrong_data_hash?: boolean
    // Replication log level on replicator's startup
    log_level?: enum[none, error, warning, info, trace]
    namespaces?: string[]
    // Token of the current node that it sends to the follower for verification
    self_replication_token?: string
    nodes: {
      // DSN of a single target node. Set exactly one of `dsn` and `dsns`. Both accept `cproto://` and `cprotos://`.
      dsn?: string
      dsns?: string[]
      namespaces?: string[]
    }[]
  }
  caches: {
    // Name. Identifier for linking settings. Special value '*' is supported (applies to all)
    cache_tag?: string
    // Maximum size of the embedding results cache in items. This cache will only be enabled if the 'max_cache_items' property is not 'off' (value 0). It stores the results of the embedding calculation
    max_cache_items?: integer //default: 1000000
    // Default 'hits to cache' for embedding calculation cache. This value determines how many requests required to put results into cache. For example with value of 2: first request will be executed without caching, second request will generate cache entry and put results into the cache and third request will get cached results. 0 and 1 mean - when value added goes straight to the cache
    hit_to_cache?: integer //default: 1
  }[]
  // To run a command, upsert a `#config` item with `type` set to `action`. Put the command name and its parameters in the `action` object.
  action?: RestartReplicationAction | ResetReplicationRoleAction | SynchronizeReplicationRolesAction | ApplyAsyncReplicationConfigAction | SetLeaderNodeAction | SetLogLevelAction | ApplyShardingConfigAction | DropAnnStorageCacheAction | RebuildIvfIndexAction | CreateEmbeddingsAction | ClearEmbeddersCacheAction
}
```

#### Responses

- 200 successful operation

`application/json`

```ts
{
  // Count of updated items
  updated?: integer
}
```

- 400 Invalid arguments supplied

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 403 Forbidden

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 404 Entry not found

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 408 Context timeout

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 500 Unexpected internal error

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

***

### Get default system configs

```
[GET]/db/default_configs
```


This operation will return default system configs.

#### Parameters(Query)

```ts
type: enum[namespaces, replication, async_replication, profiling, embedders] //default: namespaces
```

#### Responses

- 200 successful operation

`application/json`

```ts
{
  type: enum[profiling, namespaces, replication, async_replication, embedders, action] //default: profiling
  profiling: {
    // Enables tracking activity statistics
    activitystats?: boolean
    // Enables tracking memory statistics
    memstats?: boolean //default: true
    // Enables tracking overall performance statistics
    perfstats?: boolean
    // Enables record queries performance statistics
    queriesperfstats?: boolean
    // Minimum query execution time to be recorded in #queriesperfstats namespace
    queries_threshold_us?: integer
    // Parameters for logging long queries and transactions
    long_queries_logging: {
      select: {
        // Threshold value for logging SELECT queries, if -1 logging is disabled
        threshold_us?: integer
        // Output the query in a normalized form
        normalized?: boolean
      }
      update_delete: {
        // Threshold value for logging UPDATE and DELETE queries, if -1 logging is disabled
        threshold_us?: integer
        // Output the query in a normalized form
        normalized?: boolean
      }
      transaction: {
        // Threshold value for total transaction commit time, if -1 logging is disabled
        threshold_us?: integer
        // Threshold value for the average step duration time in a transaction, if -1 logging is disabled
        avg_step_threshold_us?: integer
      }
    }
  }
  namespaces: {
    // Name of namespace, or `*` for setting to all namespaces
    namespace?: string
    // Log level of queries core logger
    log_level?: enum[none, error, warning, info, trace]
    // Join cache mode
    join_cache_mode?: enum[aggressive, on, off] //default: off
    // Enable namespace copying for transaction with steps count greater than this value (if copy_politics_multiplier also allows this)
    start_copy_policy_tx_size?: integer //default: 10000
    // Disables copy policy if namespace size is greater than copy_policy_multiplier * start_copy_policy_tx_size
    copy_policy_multiplier?: integer //default: 5
    // Force namespace copying for transaction with steps count greater than this value
    tx_size_to_always_copy?: integer //default: 100000
    // Count of threads, that will be created during transaction's commit to insert data into multithread ANN-indexes
    tx_vec_insertion_threads?: integer //default: 4
    // Timeout before background indexes optimization start after last update. 0 - disable optimizations
    optimization_timeout_ms?: integer //default: 800
    // Maximum number of background threads of sort indexes optimization. 0 - disable sort optimizations
    optimization_sort_workers?: integer //default: 4
    // Timeout before background fulltext postings cleanup start after last update. Independent from optimization_timeout_ms / optimization_sort_workers. 0 - disable cleanup
    ft_cleanup_timeout_ms?: integer //default: 50
    // Maximum WAL size for this namespace (maximum count of WAL records)
    wal_size?: integer //default: 4000000
    // Maximum preselect size for optimization of inner join by insertion of filters. If max_preselect_size is 0, then only max_preselect_part will be used. If max_preselect_size is 0 and max_preselect_part is 0, optimization with preselect will not be applied. If max_preselect_size is 0 and max_preselect_part is 1.0, then the optimization will always be applied
    max_preselect_size?: integer //default: 1000
    // Maximum preselect part of namespace's items for optimization of inner join by insertion of filters. If max_preselect_part is 0, then only max_preselect_size will be used. If max_preselect_size is 0 and max_preselect_part is 0, optimization with preselect will not be applied. If max_preselect_size is 0 and max_preselect_part is 1.0, then the optimization will always be applied
    max_preselect_part?: number //default: 0.1
    // Minimum preselect size for optimization of inner join by insertion of filters. Min_preselect_size will be used as preselect limit if (max_preselect_part * ns.size) is less than this value
    min_preselect_size?: integer //default: 1000
    // Maximum number of IdSet iterations of namespace preliminary result size for optimization
    max_iterations_idset_preresult?: integer //default: 20000
    // Enables 'simple counting mode' for index updates tracker. This will increase index optimization time, however may reduce insertion time
    index_updates_counting_mode?: boolean
    // Enables synchronous storage flush inside write-calls, if async updates count is more than sync_storage_flush_limit. 0 - disables synchronous storage flush, in this case storage will be flushed in background thread only
    sync_storage_flush_limit?: integer //default: 20000
    // Maximum estimated size of an async storage chunk in bytes. A larger operation gets its own chunk. Zero keeps only the 11000-operation limit. This setting takes effect on the next operation and does not trigger a synchronous flush or change buffer recycling.
    storage_flush_chunk_size_bytes?: integer //default: 0
    // Delay between last and namespace update background ANN-indexes storage cache creation. Storage cache is required for ANN-indexes for faster startup. 0 - disables background cache creation (cache will still be created on the database shutdown)
    ann_storage_cache_build_timeout_ms?: integer //default: 5000
    // Strict mode for queries. Adds additional check for fields('names')/indexes('indexes') existence in sorting and filtering conditions
    strict_mode?: enum[none, names, indexes] //default: names
    cache: {
      // Max size of the index IdSets cache in bytes (per index). Each index has it's own independent cache. This cache is used in any selections to store resulting sets of internal document IDs (it does not stores documents' content itself)
      index_idset_cache_size?: integer //default: 134217728
      // Default 'hits to cache' for index IdSets caches. This value determines how many requests required to put results into cache. For example with value of 2: first request will be executed without caching, second request will generate cache entry and put results into the cache and third request will get cached results. This value may be automatically increased if cache is invalidation too fast
      index_idset_hits_to_cache?: integer //default: 2
      // Max size of the fulltext indexes IdSets cache in bytes (per index). Each fulltext index has it's own independent cache. This cache is used in any selections to store resulting sets of internal document IDs, FT ranks and highlighted areas (it does not stores documents' content itself)
      ft_index_cache_size?: integer //default: 134217728
      // Default 'hits to cache' for fulltext index IdSets caches. This value determines how many requests required to put results into cache. For example with value of 2: first request will be executed without caching, second request will generate cache entry and put results into the cache and third request will get cached results. This value may be automatically increased if cache is invalidation too fast
      ft_index_hits_to_cache?: integer //default: 2
      // Max size of the index IdSets cache in bytes for each namespace. This cache will be enabled only if 'join_cache_mode' property is not 'off'. It stores resulting IDs, serialized JOINed queries and any other 'preselect' information for the JOIN queries (when target namespace is right namespace of the JOIN)
      joins_preselect_cache_size?: integer //default: 134217728
      // Default 'hits to cache' for joins preselect cache of the current namespace. This value determines how many requests required to put results into cache. For example with value of 2: first request will be executed without caching, second request will generate cache entry and put results into the cache and third request will get cached results. This value may be automatically increased if cache is invalidation too fast
      joins_preselect_hit_to_cache?: integer //default: 2
      // Max size of the cache for COUNT_CACHED() aggregation in bytes for each namespace. This cache stores resulting COUNTs and serialized queries for the COUNT_CACHED() aggregations
      query_count_cache_size?: integer //default: 134217728
      // Default 'hits to cache' for COUNT_CACHED() aggregation of the current namespace. This value determines how many requests required to put results into cache. For example with value of 2: first request will be executed without caching, second request will generate cache entry and put results into the cache and third request will get cached results. This value may be automatically increased if cache is invalidation too fast
      query_count_hit_to_cache?: integer //default: 2
    }
  }[]
  replication: {
    // Node ID used in replication. Prefer a distinct ID for every node in the replication setup. IDs must be unique within each RAFT cluster.
    server_id?: integer
    // All nodes connected by asynchronous or RAFT replication must use the same cluster ID.
    cluster_id?: integer //default: 2
    admissible_replication_tokens: {
      token?: string
      namespaces?: string[]
    }[]
  }
  // Outgoing async replication settings. In a multi-node RAFT cluster the elected leader distributes all settings except the local `role`.
  async_replication: {
    // Local role for asynchronous replication. When the replicator starts, `leader` clears the replica role of local namespaces outside the RAFT configuration. With `follower` or `none`, local namespaces keep their roles. A standalone node or the elected RAFT leader can send updates with any of these settings. To stop outgoing replication, set `nodes` to `[]`.
    role?: enum[none, follower, leader]
    // Application name, used by replicator as a login tag
    app_name?: string
    // Node response timeout for online-replication (seconds)
    online_updates_timeout_sec?: integer
    // Network timeout for communication with followers (for force and wal synchronization), in seconds
    sync_timeout_sec?: integer
    // Delay in milliseconds before the next synchronization attempt after an error.
    retry_sync_interval_msec?: integer //default: 20000
    // Number of data replication threads
    sync_threads?: integer
    // Max number of concurrent force/wal sync's per thread
    syncs_per_thread?: integer
    // Number of coroutines for updates batching (per replica). Higher value here may help to reduce networks triparound await time, but will require more RAM
    batching_routines_count?: integer
    // Delay between write operation and replication. Larger values here will lead to higher replication latency and buffering, but also will provide more effective network batching and CPU utilization
    online_updates_delay_msec?: integer
    // Enable network traffic compression
    enable_compression?: boolean
    // Maximum number of WAL records, which will be copied after force-sync
    max_wal_depth_on_force_sync?: integer
    // force resync on logic error conditions
    force_sync_on_logic_error?: boolean
    // force resync on wrong data hash conditions
    force_sync_on_wrong_data_hash?: boolean
    // Replication log level on replicator's startup
    log_level?: enum[none, error, warning, info, trace]
    namespaces?: string[]
    // Token of the current node that it sends to the follower for verification
    self_replication_token?: string
    nodes: {
      // DSN of a single target node. Set exactly one of `dsn` and `dsns`. Both accept `cproto://` and `cprotos://`.
      dsn?: string
      dsns?: string[]
      namespaces?: string[]
    }[]
  }
  caches: {
    // Name. Identifier for linking settings. Special value '*' is supported (applies to all)
    cache_tag?: string
    // Maximum size of the embedding results cache in items. This cache will only be enabled if the 'max_cache_items' property is not 'off' (value 0). It stores the results of the embedding calculation
    max_cache_items?: integer //default: 1000000
    // Default 'hits to cache' for embedding calculation cache. This value determines how many requests required to put results into cache. For example with value of 2: first request will be executed without caching, second request will generate cache entry and put results into the cache and third request will get cached results. 0 and 1 mean - when value added goes straight to the cache
    hit_to_cache?: integer //default: 1
  }[]
  // To run a command, upsert a `#config` item with `type` set to `action`. Put the command name and its parameters in the `action` object.
  action?: RestartReplicationAction | ResetReplicationRoleAction | SynchronizeReplicationRolesAction | ApplyAsyncReplicationConfigAction | SetLeaderNodeAction | SetLogLevelAction | ApplyShardingConfigAction | DropAnnStorageCacheAction | RebuildIvfIndexAction | CreateEmbeddingsAction | ClearEmbeddersCacheAction
}
```

- 400 Invalid arguments supplied

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 403 Forbidden

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 408 Context timeout

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

- 500 Unexpected internal error

`application/json`

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

## References

### LoggerConfig

```ts
{
  // Logger level
  level: enum[none, error, warning, info, trace]
  // Logger output path. `none` and empty string disable logging, `stdout` enables logging to stdout, other values enable logging to the specified file.
  path: string
}
```

### LoggerLevelConfig

```ts
{
  // Logger level
  level: enum[none, error, warning, info, trace]
}
```

### SysInfo

```ts
{
  // Server version
  version?: string
  // Server uptime in seconds
  uptime?: integer
  // Server start time in unix timestamp
  start_time?: integer
  // Current heap size in bytes
  heap_size?: integer
  // Current inuse allocated memory size in bytes
  current_allocated_bytes?: integer
  // Heap free size in bytes
  pageheap_free?: integer
  // Unmapped free heap size in bytes
  pageheap_unmapped?: integer
  // RPC server address
  rpc_address?: string
  // HTTP server address
  http_address?: string
  // Path to storage
  storage_path?: string
  // RPC server log path
  rpc_log?: string
  // GRPC server log path
  grpc_log?: string
  // HTTP server log path
  http_log?: string
  // Reindexer core log path
  core_log?: string
  // Reindexer server log path
  server_log?: string
  // Log level, should be one of these: trace, debug, info, warning, error, critical
  log_level?: string
  // Reindexer core log level
  core_log_level?: string
  // Reindexer server log level
  server_log_level?: string
  // RPC server log level
  rpc_log_level?: string
  // GRPC server log level
  grpc_log_level?: string
  // HTTP server log level
  http_log_level?: string
}
```

### ActivityStats

```ts
{
  // Total count of documents, matched specified filters
  total_items?: integer
  items: {
    // Client identifier
    client: string
    // User name
    user?: string
    // Query text
    query: string
    // Query identifier
    query_id: integer
    // Query start time
    query_start: string
    // Current operation state
    state: enum[in_progress, wait_lock, sending, indexes_lookup, select_loop, proxied_via_cluster_proxy, proxied_via_sharding_proxy, items_deletion, items_modification, wait_replication]
    lock_description?: string
  }[]
}
```

### ClientsStats

```ts
{
  // Count of connected clients
  total_items?: integer
  items: {
    // Connection identifier
    connection_id: integer
    // Ip
    ip: string
    // User name
    user_name: string
    // User right
    user_rights: string
    // Database name
    db_name: string
    // Current activity
    current_activity: string
    // Server start time in unix timestamp
    start_time: integer
    // Receive byte
    recv_bytes: integer
    // Send byte
    sent_bytes: integer
    // Client version string
    client_version: string
    // Client's application name
    app_name: string
    // Count of currently opened transactions for this client
    tx_count: integer
    // Send buffer size
    send_buf_bytes?: integer
    // Timestamp of last send operation (ms)
    last_send_ts?: integer
    // Timestamp of last recv operation (ms)
    last_recv_ts?: integer
    // Current send rate (bytes/s)
    send_rate?: integer
    // Current recv rate (bytes/s)
    recv_rate?: integer
  }[]
}
```

### ReplicationSyncStat

```ts
{
  // Syncs count
  count: integer
  // Average sync time
  avg_time_us: integer
  // Max sync time
  max_time_us: integer
}
```

### ReplicationError

```ts
{
  // A value of 0 means no error is recorded.
  code: integer
  // Error message
  message: string
}
```

### GlobalReplicationStats

```ts
{
  // Total replication stat items count
  total_items?: integer
  items: {
    // Replication type. Either 'async' or 'cluster'
    type: string
    wal_syncs: {
      // Syncs count
      count: integer
      // Average sync time
      avg_time_us: integer
      // Max sync time
      max_time_us: integer
    }
    force_syncs:ReplicationSyncStat
    initial_sync: {
      wal_syncs:ReplicationSyncStat
      force_syncs:ReplicationSyncStat
      // Total time of initial sync
      total_time_us: integer
    }
    // Number of the online updates' drops on the updates queue overflow. The nodes are resynchronized after the drop
    update_drops: integer
    // Replication log level
    log_level: enum[none, error, warning, info, trace]
    // Number of online updates waiting to be replicated
    pending_updates_count: integer
    // Number of online updates waiting to be released
    allocated_updates_count: integer
    // Total online updates' size in bytes
    allocated_updates_size: integer
    nodes: {
      // The node's DSN. For a target RAFT cluster, this is the DSN of its current leader. The field is empty until the source validates that leader.
      dsn: string
      dsns?: string[]
      // Node's server id
      server_id: integer
      // Online updates waiting to be replicated to this node
      pending_updates_count: integer
      // Network status
      status: enum[none, offline, online, raft_error]
      // Replication role
      role: enum[none, follower, leader, candidate]
      // Node's synchronization state: 'none' - unknown; 'syncing' - namespaces are being synchronized (WAL or force sync); 'awaiting_resync' - the next synchronization attempt is awaited (before the first one or after an error); 'online_replication' - namespaces are synchronized, updates are replicated online; 'initial_leader_sync' - RAFT leader synchronizes its namespaces with the cluster after the elections; 'suspended' - this node has paused outgoing replication to the target (for example, after losing RAFT leadership)
      sync_state: enum[none, syncing, awaiting_resync, online_replication, initial_leader_sync, suspended]
      // True when this RAFT member is synchronized with the cluster.
      is_synchronized: boolean
      // Number of namespaces still waiting for synchronization to finish on this node.
      queued_namespace_syncs: integer
      last_error: {
        // A value of 0 means no error is recorded.
        code: integer
        // Error message
        message: string
      }
      namespaces?: string[]
      // Status of this member's shared async configuration (all settings except `role`). Available in cluster statistics only. The leader reports its own state and refreshes follower entries when it sends the configuration.
      async_replication_config: {
        // ID assigned by `apply_async_replication_config`. A value of -1 means the member has no configuration source from an action. The ID is omitted when the leader has no confirmed value. It can exceed 2^53.
        source_id?: integer
        // For a follower, reports an error sending or applying the shared configuration. For the leader, reports an error applying the latest configuration after an election.
        apply_error: ReplicationError
      }
    }[]
  }[]
}
```

### Databases

```ts
{
  // Total count of databases
  total_items?: integer
  // Name of database
  items?: string[]
}
```

### Database

```ts
{
  // Name of database
  name?: string
}
```

### Namespaces

```ts
{
  items: {
    // Name of namespace
    name?: string
  }[]
  // Total count of namespaces
  total_items?: integer
}
```

### Namespace

```ts
{
  // Name of namespace
  name?: string
  storage: {
    // If true, then documents will be stored to disc storage, else all data will be lost on server shutdown
    enabled?: boolean
  }
  indexes: {
    // Name of index, can contains letters, digits and underscores
    name: string //default: id
    json_paths?: string //default: id[]
    // Field data type
    field_type: enum[int, int64, double, string, bool, composite, point]
    // Index structure type
    index_type: enum[hash, tree, text, rtree, ttl, -] //default: hash
    // Specify, time to live for ttl index, in seconds
    expire_after?: integer
    // Specifies, that index is primary key. The update operations will checks, that PK field is unique. The namespace MUST have only 1 PK index
    is_pk?: boolean
    // Specifies, that index is array. Array indexes can work with array fields, or work with multiple fields
    is_array?: boolean
    // Reduces the index size. For hash and tree it will save ~8 bytes per unique key value. Useful for indexes with high selectivity, but for tree and hash indexes with low selectivity can seriously decrease update performance;
    is_dense?: boolean
    // Reduces the index size. Allows to save ~(`stored_type_size` * `namespace_items_count`) bytes, where `stored_type_size` is the size of the type stored in the index, and `namespace_items_count` is the number of items in the namespace. May reduce performance;
    is_no_column?: boolean
    // Value of index may not present in the document, and therefore, reduce data size but decreases speed operations on index
    is_sparse?: boolean
    // Algorithm to construct RTree index
    rtree_type?: enum[linear, quadratic, greene, rstar] //default: rstar
    // Use simple tag instead of actual index, which will notice rx about possible field name for strict policies
    is_simple_tag?: boolean
    // String collate mode
    collate_mode?: enum[none, ascii, utf8, numeric] //default: none
    // Sort order letters
    sort_order_letters?: string
    config?: FulltextConfig | FloatVectorConfig
    // Optional SQL WHERE expression without the WHERE keyword. Supported only
    // for fulltext indexes, including sparse and composite fulltext indexes.
    // Only documents matching the condition are included in the index.
    // The condition cannot reference fulltext, geospatial, or float vector indexes.
    // Empty or whitespace-only strings are rejected. Omit this property to create
    // an unconditional index or to remove a condition via UpdateIndex.
    // AddIndex without this property preserves the condition of an existing
    // compatible index. An explicitly specified condition must match the existing
    // one; use UpdateIndex to change it.
    // 
    indexing_condition?: string
  }[]
}
```

### Index

```ts
{
  // Name of index, can contains letters, digits and underscores
  name: string //default: id
  json_paths?: string //default: id[]
  // Field data type
  field_type: enum[int, int64, double, string, bool, composite, point]
  // Index structure type
  index_type: enum[hash, tree, text, rtree, ttl, -] //default: hash
  // Specify, time to live for ttl index, in seconds
  expire_after?: integer
  // Specifies, that index is primary key. The update operations will checks, that PK field is unique. The namespace MUST have only 1 PK index
  is_pk?: boolean
  // Specifies, that index is array. Array indexes can work with array fields, or work with multiple fields
  is_array?: boolean
  // Reduces the index size. For hash and tree it will save ~8 bytes per unique key value. Useful for indexes with high selectivity, but for tree and hash indexes with low selectivity can seriously decrease update performance;
  is_dense?: boolean
  // Reduces the index size. Allows to save ~(`stored_type_size` * `namespace_items_count`) bytes, where `stored_type_size` is the size of the type stored in the index, and `namespace_items_count` is the number of items in the namespace. May reduce performance;
  is_no_column?: boolean
  // Value of index may not present in the document, and therefore, reduce data size but decreases speed operations on index
  is_sparse?: boolean
  // Algorithm to construct RTree index
  rtree_type?: enum[linear, quadratic, greene, rstar] //default: rstar
  // Use simple tag instead of actual index, which will notice rx about possible field name for strict policies
  is_simple_tag?: boolean
  // String collate mode
  collate_mode?: enum[none, ascii, utf8, numeric] //default: none
  // Sort order letters
  sort_order_letters?: string
  config?: FulltextConfig | FloatVectorConfig
  // Optional SQL WHERE expression without the WHERE keyword. Supported only
  // for fulltext indexes, including sparse and composite fulltext indexes.
  // Only documents matching the condition are included in the index.
  // The condition cannot reference fulltext, geospatial, or float vector indexes.
  // Empty or whitespace-only strings are rejected. Omit this property to create
  // an unconditional index or to remove a condition via UpdateIndex.
  // AddIndex without this property preserves the condition of an existing
  // compatible index. An explicitly specified condition must match the existing
  // one; use UpdateIndex to change it.
  // 
  indexing_condition?: string
}
```

### JsonObjectDef

```ts
{
  required?: string[]
  properties: {
    field1: {
      required?: string[]
      properties: {
        field1:JsonObjectDef
        field2:JsonObjectDef
      }
      items:JsonObjectDef
      // Allow additional fields in this schema level. Allowed for objects only
      additionalProperties?: boolean
      // Entity type
      type?: enum[object, string, number, array]
    }
    field2:JsonObjectDef
  }
  items:JsonObjectDef
  // Allow additional fields in this schema level. Allowed for objects only
  additionalProperties?: boolean
  // Entity type
  type?: enum[object, string, number, array]
}
```

### SchemaDef

```ts
{
  required?: string[]
  properties: {
    field1: {
      required?: string[]
      properties: {
        field1:JsonObjectDef
        field2:JsonObjectDef
      }
      items:JsonObjectDef
      // Allow additional fields in this schema level. Allowed for objects only
      additionalProperties?: boolean
      // Entity type
      type?: enum[object, string, number, array]
    }
    field2:JsonObjectDef
  }
  items:JsonObjectDef
  // Allow additional fields in this schema level. Allowed for objects only
  additionalProperties?: boolean
  // Entity type
  type?: enum[object, string, number, array]
}
```

### UpdateField

```ts
{
  // field name
  name: string
  // update entry type
  type?: enum[object, expression, value]
  // is updated value an array
  is_array?: boolean
  values: {
  }[]
}
```

### Query

```ts
{
  // Namespace name
  namespace: string
  // Type of query
  type?: enum[select, update, delete, truncate]
  // Maximum count of returned items
  limit?: integer
  // Offset of first returned item
  offset?: integer
  // Ask query to calculate total documents, match condition
  req_total?: enum[disabled, enabled, cached] //default: disabled
  // If contains 'filters' then cannot contain 'cond', 'field' and 'value'. If not contains 'filters' then 'field' and 'cond' are required
  filters: {
    // Expression on the left side of the condition. It may be a field, a computed expression or values. A computed expression may be compared with a field, values, another computed expression or a subquery. Values may be compared with a field, values, a computed expression or a subquery. If the filter contains 'subquery', the subquery is compared on the right side of the condition
    left_expression: {
      // Explicit expression type: 'field' for a field json path or index name, 'expression' for a computed expression, 'values' for the values of filter
      type?: enum[field, expression, values]
    }
    // Expression on the right side of the condition. It may be a field, a computed expression or values. If the filter contains 'subquery', the subquery is compared on the left side of the condition
    right_expression: {
      // Explicit expression type: 'field' for a field json path or index name, 'expression' for a computed expression (see left_expression), 'values' for the values of filter
      type?: enum[field, expression, values]
    }
    // Condition operator
    cond?: enum[EQ, GT, GE, LE, LT, SET, ALLSET, EMPTY, RANGE, LIKE, DWITHIN, KNN]
    // Logical operator for this filter. Defaults to AND. OR has higher precedence than AND, so A AND B OR C means A AND (B OR C). Use nested 'filters' arrays to group conditions explicitly.
    op?: enum[AND, OR, NOT]
    filters:FilterDef[]
    join_query: {
      // Namespace name
      namespace: string
      // Join type
      type: enum[LEFT, INNER, ORINNER]
      filters:FilterDef[]
      // Specifies results sorting order
      sort: {
        // Field or index name for sorting
        field: string
        values: {
        }[]
        // Descent or ascent sorting direction
        desc?: boolean
      }[]
      // Maximum count of returned items
      limit?: integer
      // Offset of first returned item
      offset?: integer
      on: {
        // Field from left namespace (main query namespace)
        left_field: string
        // Field from right namespace (joined query namespace)
        right_field: string
        // Condition operator
        cond: enum[EQ, GT, GE, LE, LT, SET]
        // Logic operator
        op?: enum[AND, OR, NOT]
      }[]
      select_filter?: string[]
    }
    // Subquery object. It must contain either 'select_filters' for the single field, single aggregation or must be matched against 'is null'/'is not null conditions'
    subquery: {
      // Namespace name
      namespace: string
      // Maximum count of returned items
      limit?: integer
      // Offset of first returned item
      offset?: integer
      // Ask query to calculate total documents, match condition
      req_total?: enum[disabled, enabled, cached] //default: disabled
      filters:FilterDef[]
      sort:SortDef[]
      select_filter?: string //default: id[]
      aggregations: {
        fields?: string[]
        // Aggregation function
        type: enum[SUM, AVG, MIN, MAX]
      }[]
    }
    // Array fields to be searched with equal array indexes
    equal_positions: {
      positions?: string[]
    }[]
    // Parameters for KNN search. Bruteforce and IVF require k and/or radius. HNSW streaming omits both and uses query limit/offset instead
    params: {
      // Maximum number of vector candidates from the index. Required for bruteforce and IVF. Optional for HNSW; omit together with radius for streaming KNN (see float_vector.md)
      k?: integer
      // Radius for filtering vectors by metric
      radius?: number
      // HNSW only. Dynamic candidate list size during search. For regular KNN with k, ef must be >= k (default k). For streaming KNN without k, ef > 1 overrides the server estimator; otherwise ef is chosen automatically
      ef?: integer
      // Applicable for IVF index only. The number of Voronoi cells to search during a query
      nprobe?: integer
    }
    // DEPRECATED. Use left_expression instead. Field json path or index name for filter
    field?: string
    // DEPRECATED. Use right_expression instead. Value of filter. Single integer or string for EQ, GT, GE, LE, LT condition, array of 2 elements for RANGE condition, variable len array for SET and ALLSET conditions, or something like that: '[[1, -3.5], 5.0]' for DWITHIN, or float vector for KNN
    value: {
    }
    // DEPRECATED. Use left_expression instead. First field json path or index name for filter by two fields
    first_field?: string
    // DEPRECATED. Use right_expression instead. Second field json path or index name for filter by two fields
    second_field?: string
  }[]
  sort:SortDef[]
  merge_queries: {
    // Namespace name
    namespace: string
    // Type of query
    type?: enum[select, update, delete, truncate]
    // Maximum count of returned items
    limit?: integer
    // Offset of first returned item
    offset?: integer
    // Ask query to calculate total documents, match condition
    req_total?: enum[disabled, enabled, cached] //default: disabled
    filters:FilterDef[]
    sort:SortDef[]
    merge_queries:Query[]
    select_filter?: string //default: id[]
    select_functions?: string[]
    drop_fields?: string[]
    update_fields: {
      // field name
      name: string
      // update entry type
      type?: enum[object, expression, value]
      // is updated value an array
      is_array?: boolean
      values: {
      }[]
    }[]
    aggregations: {
      fields?: string[]
      // Aggregation function
      type: enum[SUM, AVG, MIN, MAX, FACET, DISTINCT]
      // Specifies facet aggregations results sorting order
      sort: {
        // Field or index name for sorting
        field: string
        // Descent or ascent sorting direction
        desc?: boolean
      }[]
      // Number of rows to get from result set. Allowed only for FACET
      limit?: integer
      // Index of the first row to get from result set. Allowed only for FACET
      offset?: integer
    }[]
    // Add query execution explain information
    explain?: boolean
    // Output fulltext or KNN rank in QueryResult. Allowed only with fulltext or KNN queries query
    select_with_rank?: boolean
    // Strict mode for query. Adds additional check for fields('names')/indexes('indexes') existence in sorting and filtering conditions
    strict_mode?: enum[none, names, indexes] //default: names
  }[]
  select_filter?: string //default: id[]
  select_functions?: string[]
  drop_fields?: string[]
  update_fields:UpdateField[]
  aggregations:AggregationsDef[]
  // Add query execution explain information
  explain?: boolean
  // Output fulltext or KNN rank in QueryResult. Allowed only with fulltext or KNN queries query
  select_with_rank?: boolean
  // Strict mode for query. Adds additional check for fields('names')/indexes('indexes') existence in sorting and filtering conditions
  strict_mode?: enum[none, names, indexes] //default: names
}
```

### SubQuery

```ts
// Subquery object. It must contain either 'select_filters' for the single field, single aggregation or must be matched against 'is null'/'is not null conditions'
{
  // Namespace name
  namespace: string
  // Maximum count of returned items
  limit?: integer
  // Offset of first returned item
  offset?: integer
  // Ask query to calculate total documents, match condition
  req_total?: enum[disabled, enabled, cached] //default: disabled
  // If contains 'filters' then cannot contain 'cond', 'field' and 'value'. If not contains 'filters' then 'field' and 'cond' are required
  filters: {
    // Expression on the left side of the condition. It may be a field, a computed expression or values. A computed expression may be compared with a field, values, another computed expression or a subquery. Values may be compared with a field, values, a computed expression or a subquery. If the filter contains 'subquery', the subquery is compared on the right side of the condition
    left_expression: {
      // Explicit expression type: 'field' for a field json path or index name, 'expression' for a computed expression, 'values' for the values of filter
      type?: enum[field, expression, values]
    }
    // Expression on the right side of the condition. It may be a field, a computed expression or values. If the filter contains 'subquery', the subquery is compared on the left side of the condition
    right_expression: {
      // Explicit expression type: 'field' for a field json path or index name, 'expression' for a computed expression (see left_expression), 'values' for the values of filter
      type?: enum[field, expression, values]
    }
    // Condition operator
    cond?: enum[EQ, GT, GE, LE, LT, SET, ALLSET, EMPTY, RANGE, LIKE, DWITHIN, KNN]
    // Logical operator for this filter. Defaults to AND. OR has higher precedence than AND, so A AND B OR C means A AND (B OR C). Use nested 'filters' arrays to group conditions explicitly.
    op?: enum[AND, OR, NOT]
    filters:FilterDef[]
    join_query: {
      // Namespace name
      namespace: string
      // Join type
      type: enum[LEFT, INNER, ORINNER]
      filters:FilterDef[]
      // Specifies results sorting order
      sort: {
        // Field or index name for sorting
        field: string
        values: {
        }[]
        // Descent or ascent sorting direction
        desc?: boolean
      }[]
      // Maximum count of returned items
      limit?: integer
      // Offset of first returned item
      offset?: integer
      on: {
        // Field from left namespace (main query namespace)
        left_field: string
        // Field from right namespace (joined query namespace)
        right_field: string
        // Condition operator
        cond: enum[EQ, GT, GE, LE, LT, SET]
        // Logic operator
        op?: enum[AND, OR, NOT]
      }[]
      select_filter?: string[]
    }
    // Subquery object. It must contain either 'select_filters' for the single field, single aggregation or must be matched against 'is null'/'is not null conditions'
    subquery: {
      // Namespace name
      namespace: string
      // Maximum count of returned items
      limit?: integer
      // Offset of first returned item
      offset?: integer
      // Ask query to calculate total documents, match condition
      req_total?: enum[disabled, enabled, cached] //default: disabled
      filters:FilterDef[]
      sort:SortDef[]
      select_filter?: string //default: id[]
      aggregations: {
        fields?: string[]
        // Aggregation function
        type: enum[SUM, AVG, MIN, MAX]
      }[]
    }
    // Array fields to be searched with equal array indexes
    equal_positions: {
      positions?: string[]
    }[]
    // Parameters for KNN search. Bruteforce and IVF require k and/or radius. HNSW streaming omits both and uses query limit/offset instead
    params: {
      // Maximum number of vector candidates from the index. Required for bruteforce and IVF. Optional for HNSW; omit together with radius for streaming KNN (see float_vector.md)
      k?: integer
      // Radius for filtering vectors by metric
      radius?: number
      // HNSW only. Dynamic candidate list size during search. For regular KNN with k, ef must be >= k (default k). For streaming KNN without k, ef > 1 overrides the server estimator; otherwise ef is chosen automatically
      ef?: integer
      // Applicable for IVF index only. The number of Voronoi cells to search during a query
      nprobe?: integer
    }
    // DEPRECATED. Use left_expression instead. Field json path or index name for filter
    field?: string
    // DEPRECATED. Use right_expression instead. Value of filter. Single integer or string for EQ, GT, GE, LE, LT condition, array of 2 elements for RANGE condition, variable len array for SET and ALLSET conditions, or something like that: '[[1, -3.5], 5.0]' for DWITHIN, or float vector for KNN
    value: {
    }
    // DEPRECATED. Use left_expression instead. First field json path or index name for filter by two fields
    first_field?: string
    // DEPRECATED. Use right_expression instead. Second field json path or index name for filter by two fields
    second_field?: string
  }[]
  sort:SortDef[]
  select_filter?: string //default: id[]
  aggregations:SubQueryAggregationsDef[]
}
```

### EqualPositionDef

```ts
// Array fields to be searched with equal array indexes
{
  positions?: string[]
}
```

### FilterDef

```ts
// If contains 'filters' then cannot contain 'cond', 'field' and 'value'. If not contains 'filters' then 'field' and 'cond' are required
{
  // Expression on the left side of the condition. It may be a field, a computed expression or values. A computed expression may be compared with a field, values, another computed expression or a subquery. Values may be compared with a field, values, a computed expression or a subquery. If the filter contains 'subquery', the subquery is compared on the right side of the condition
  left_expression: {
    // Explicit expression type: 'field' for a field json path or index name, 'expression' for a computed expression, 'values' for the values of filter
    type?: enum[field, expression, values]
  }
  // Expression on the right side of the condition. It may be a field, a computed expression or values. If the filter contains 'subquery', the subquery is compared on the left side of the condition
  right_expression: {
    // Explicit expression type: 'field' for a field json path or index name, 'expression' for a computed expression (see left_expression), 'values' for the values of filter
    type?: enum[field, expression, values]
  }
  // Condition operator
  cond?: enum[EQ, GT, GE, LE, LT, SET, ALLSET, EMPTY, RANGE, LIKE, DWITHIN, KNN]
  // Logical operator for this filter. Defaults to AND. OR has higher precedence than AND, so A AND B OR C means A AND (B OR C). Use nested 'filters' arrays to group conditions explicitly.
  op?: enum[AND, OR, NOT]
  // If contains 'filters' then cannot contain 'cond', 'field' and 'value'. If not contains 'filters' then 'field' and 'cond' are required
  filters: {
    // Expression on the left side of the condition. It may be a field, a computed expression or values. A computed expression may be compared with a field, values, another computed expression or a subquery. Values may be compared with a field, values, a computed expression or a subquery. If the filter contains 'subquery', the subquery is compared on the right side of the condition
    left_expression: {
      // Explicit expression type: 'field' for a field json path or index name, 'expression' for a computed expression, 'values' for the values of filter
      type?: enum[field, expression, values]
    }
    // Expression on the right side of the condition. It may be a field, a computed expression or values. If the filter contains 'subquery', the subquery is compared on the left side of the condition
    right_expression: {
      // Explicit expression type: 'field' for a field json path or index name, 'expression' for a computed expression (see left_expression), 'values' for the values of filter
      type?: enum[field, expression, values]
    }
    // Condition operator
    cond?: enum[EQ, GT, GE, LE, LT, SET, ALLSET, EMPTY, RANGE, LIKE, DWITHIN, KNN]
    // Logical operator for this filter. Defaults to AND. OR has higher precedence than AND, so A AND B OR C means A AND (B OR C). Use nested 'filters' arrays to group conditions explicitly.
    op?: enum[AND, OR, NOT]
    filters:FilterDef[]
    join_query: {
      // Namespace name
      namespace: string
      // Join type
      type: enum[LEFT, INNER, ORINNER]
      filters:FilterDef[]
      // Specifies results sorting order
      sort: {
        // Field or index name for sorting
        field: string
        values: {
        }[]
        // Descent or ascent sorting direction
        desc?: boolean
      }[]
      // Maximum count of returned items
      limit?: integer
      // Offset of first returned item
      offset?: integer
      on: {
        // Field from left namespace (main query namespace)
        left_field: string
        // Field from right namespace (joined query namespace)
        right_field: string
        // Condition operator
        cond: enum[EQ, GT, GE, LE, LT, SET]
        // Logic operator
        op?: enum[AND, OR, NOT]
      }[]
      select_filter?: string[]
    }
    // Subquery object. It must contain either 'select_filters' for the single field, single aggregation or must be matched against 'is null'/'is not null conditions'
    subquery: {
      // Namespace name
      namespace: string
      // Maximum count of returned items
      limit?: integer
      // Offset of first returned item
      offset?: integer
      // Ask query to calculate total documents, match condition
      req_total?: enum[disabled, enabled, cached] //default: disabled
      filters:FilterDef[]
      sort:SortDef[]
      select_filter?: string //default: id[]
      aggregations: {
        fields?: string[]
        // Aggregation function
        type: enum[SUM, AVG, MIN, MAX]
      }[]
    }
    // Array fields to be searched with equal array indexes
    equal_positions: {
      positions?: string[]
    }[]
    // Parameters for KNN search. Bruteforce and IVF require k and/or radius. HNSW streaming omits both and uses query limit/offset instead
    params: {
      // Maximum number of vector candidates from the index. Required for bruteforce and IVF. Optional for HNSW; omit together with radius for streaming KNN (see float_vector.md)
      k?: integer
      // Radius for filtering vectors by metric
      radius?: number
      // HNSW only. Dynamic candidate list size during search. For regular KNN with k, ef must be >= k (default k). For streaming KNN without k, ef > 1 overrides the server estimator; otherwise ef is chosen automatically
      ef?: integer
      // Applicable for IVF index only. The number of Voronoi cells to search during a query
      nprobe?: integer
    }
    // DEPRECATED. Use left_expression instead. Field json path or index name for filter
    field?: string
    // DEPRECATED. Use right_expression instead. Value of filter. Single integer or string for EQ, GT, GE, LE, LT condition, array of 2 elements for RANGE condition, variable len array for SET and ALLSET conditions, or something like that: '[[1, -3.5], 5.0]' for DWITHIN, or float vector for KNN
    value: {
    }
    // DEPRECATED. Use left_expression instead. First field json path or index name for filter by two fields
    first_field?: string
    // DEPRECATED. Use right_expression instead. Second field json path or index name for filter by two fields
    second_field?: string
  }[]
  join_query:JoinedDef
  subquery:SubQuery
  equal_positions:EqualPositionDef[]
  params:KnnSearchParamsDef
  // DEPRECATED. Use left_expression instead. Field json path or index name for filter
  field?: string
  // DEPRECATED. Use right_expression instead. Value of filter. Single integer or string for EQ, GT, GE, LE, LT condition, array of 2 elements for RANGE condition, variable len array for SET and ALLSET conditions, or something like that: '[[1, -3.5], 5.0]' for DWITHIN, or float vector for KNN
  value: {
  }
  // DEPRECATED. Use left_expression instead. First field json path or index name for filter by two fields
  first_field?: string
  // DEPRECATED. Use right_expression instead. Second field json path or index name for filter by two fields
  second_field?: string
}
```

### KnnSearchParamsDef

```ts
// Parameters for KNN search. Bruteforce and IVF require k and/or radius. HNSW streaming omits both and uses query limit/offset instead
{
  // Maximum number of vector candidates from the index. Required for bruteforce and IVF. Optional for HNSW; omit together with radius for streaming KNN (see float_vector.md)
  k?: integer
  // Radius for filtering vectors by metric
  radius?: number
  // HNSW only. Dynamic candidate list size during search. For regular KNN with k, ef must be >= k (default k). For streaming KNN without k, ef > 1 overrides the server estimator; otherwise ef is chosen automatically
  ef?: integer
  // Applicable for IVF index only. The number of Voronoi cells to search during a query
  nprobe?: integer
}
```

### SortDef

```ts
// Specifies results sorting order
{
  // Field or index name for sorting
  field: string
  values: {
  }[]
  // Descent or ascent sorting direction
  desc?: boolean
}
```

### JoinedDef

```ts
{
  // Namespace name
  namespace: string
  // Join type
  type: enum[LEFT, INNER, ORINNER]
  // If contains 'filters' then cannot contain 'cond', 'field' and 'value'. If not contains 'filters' then 'field' and 'cond' are required
  filters: {
    // Expression on the left side of the condition. It may be a field, a computed expression or values. A computed expression may be compared with a field, values, another computed expression or a subquery. Values may be compared with a field, values, a computed expression or a subquery. If the filter contains 'subquery', the subquery is compared on the right side of the condition
    left_expression: {
      // Explicit expression type: 'field' for a field json path or index name, 'expression' for a computed expression, 'values' for the values of filter
      type?: enum[field, expression, values]
    }
    // Expression on the right side of the condition. It may be a field, a computed expression or values. If the filter contains 'subquery', the subquery is compared on the left side of the condition
    right_expression: {
      // Explicit expression type: 'field' for a field json path or index name, 'expression' for a computed expression (see left_expression), 'values' for the values of filter
      type?: enum[field, expression, values]
    }
    // Condition operator
    cond?: enum[EQ, GT, GE, LE, LT, SET, ALLSET, EMPTY, RANGE, LIKE, DWITHIN, KNN]
    // Logical operator for this filter. Defaults to AND. OR has higher precedence than AND, so A AND B OR C means A AND (B OR C). Use nested 'filters' arrays to group conditions explicitly.
    op?: enum[AND, OR, NOT]
    filters:FilterDef[]
    join_query: {
      // Namespace name
      namespace: string
      // Join type
      type: enum[LEFT, INNER, ORINNER]
      filters:FilterDef[]
      // Specifies results sorting order
      sort: {
        // Field or index name for sorting
        field: string
        values: {
        }[]
        // Descent or ascent sorting direction
        desc?: boolean
      }[]
      // Maximum count of returned items
      limit?: integer
      // Offset of first returned item
      offset?: integer
      on: {
        // Field from left namespace (main query namespace)
        left_field: string
        // Field from right namespace (joined query namespace)
        right_field: string
        // Condition operator
        cond: enum[EQ, GT, GE, LE, LT, SET]
        // Logic operator
        op?: enum[AND, OR, NOT]
      }[]
      select_filter?: string[]
    }
    // Subquery object. It must contain either 'select_filters' for the single field, single aggregation or must be matched against 'is null'/'is not null conditions'
    subquery: {
      // Namespace name
      namespace: string
      // Maximum count of returned items
      limit?: integer
      // Offset of first returned item
      offset?: integer
      // Ask query to calculate total documents, match condition
      req_total?: enum[disabled, enabled, cached] //default: disabled
      filters:FilterDef[]
      sort:SortDef[]
      select_filter?: string //default: id[]
      aggregations: {
        fields?: string[]
        // Aggregation function
        type: enum[SUM, AVG, MIN, MAX]
      }[]
    }
    // Array fields to be searched with equal array indexes
    equal_positions: {
      positions?: string[]
    }[]
    // Parameters for KNN search. Bruteforce and IVF require k and/or radius. HNSW streaming omits both and uses query limit/offset instead
    params: {
      // Maximum number of vector candidates from the index. Required for bruteforce and IVF. Optional for HNSW; omit together with radius for streaming KNN (see float_vector.md)
      k?: integer
      // Radius for filtering vectors by metric
      radius?: number
      // HNSW only. Dynamic candidate list size during search. For regular KNN with k, ef must be >= k (default k). For streaming KNN without k, ef > 1 overrides the server estimator; otherwise ef is chosen automatically
      ef?: integer
      // Applicable for IVF index only. The number of Voronoi cells to search during a query
      nprobe?: integer
    }
    // DEPRECATED. Use left_expression instead. Field json path or index name for filter
    field?: string
    // DEPRECATED. Use right_expression instead. Value of filter. Single integer or string for EQ, GT, GE, LE, LT condition, array of 2 elements for RANGE condition, variable len array for SET and ALLSET conditions, or something like that: '[[1, -3.5], 5.0]' for DWITHIN, or float vector for KNN
    value: {
    }
    // DEPRECATED. Use left_expression instead. First field json path or index name for filter by two fields
    first_field?: string
    // DEPRECATED. Use right_expression instead. Second field json path or index name for filter by two fields
    second_field?: string
  }[]
  sort:SortDef[]
  // Maximum count of returned items
  limit?: integer
  // Offset of first returned item
  offset?: integer
  on:OnDef[]
  select_filter?: string[]
}
```

### OnDef

```ts
{
  // Field from left namespace (main query namespace)
  left_field: string
  // Field from right namespace (joined query namespace)
  right_field: string
  // Condition operator
  cond: enum[EQ, GT, GE, LE, LT, SET]
  // Logic operator
  op?: enum[AND, OR, NOT]
}
```

### AggregationsDef

```ts
{
  fields?: string[]
  // Aggregation function
  type: enum[SUM, AVG, MIN, MAX, FACET, DISTINCT]
  // Specifies facet aggregations results sorting order
  sort: {
    // Field or index name for sorting
    field: string
    // Descent or ascent sorting direction
    desc?: boolean
  }[]
  // Number of rows to get from result set. Allowed only for FACET
  limit?: integer
  // Index of the first row to get from result set. Allowed only for FACET
  offset?: integer
}
```

### SubQueryAggregationsDef

```ts
{
  fields?: string[]
  // Aggregation function
  type: enum[SUM, AVG, MIN, MAX]
}
```

### AggregationsSortDef

```ts
// Specifies facet aggregations results sorting order
{
  // Field or index name for sorting
  field: string
  // Descent or ascent sorting direction
  desc?: boolean
}
```

### FtStopWordObject

```ts
{
  // Stop word
  word?: string
  // If the value is true, the word can be included in search results in queries such as 'word*', 'word~' etc.
  is_morpheme?: boolean
}
```

### FloatVectorConfig

```ts
// Float Vector Index configuration
{
  // Dimension of vectors in index
  dimension: integer
  metric: enum[l2, inner_product, cosine]
  // Start size of index. Allowed for HNSW and Brute Force indexes only.
  start_size?: integer //default: 1000
  // Number of bi-directional links created for every new element during construction. Allowed for HNSW indexes only.
  m?: integer //default: 16
  // Size of dynamic list for the nearest neighbors used during construction. Allowed for HNSW indexes only.
  ef_construction?: integer //default: 200
  // Multithread insertions. Allowed for HNSW indexes only.
  multithreading?: enum[0, 1]
  // Clusters count for construct IFV index. Required for IVF indexes. Allowed for IVF indexes only.
  centroids_count?: integer
  // Raduis for filtering vectors by metric in queries
  radius?: number
  // Quantization config. Supported only for HNSW-index
  quantization_config: {
    // Type of the quantization. Currently, only 8-bit scalar quantization is supported
    quantization_type?: enum[scalar_quantization_8_bit]
    // Quantile used to determine the clipping range for vector components during quantization. The value is automatically computed based on vector dimensionality. Changing it is recommended only if you understand the distribution of vector values and need to tune recall
    quantile?: number
    // Number of vectors sampled from the index to estimate the min/max range (with quantile clipping) used for quantization
    sample_size?: integer //default: 20000
    // Minimum number of vectors in the index required to trigger background quantization
    quantization_threshold?: integer //default: 100000
  }
  // Embedding configuration
  embedding: {
    // Upsert embedding configuration
    upsert_embedder: {
      // Embedder name. Optional. Used in RX protocol URL path; ignored for openai
      name?: string
      // Embed service URL. For protocol "rx": base URL of the service. For protocol "openai": full embeddings endpoint URL (e.g. http://127.0.0.1:8080/v1/embeddings)
      // 
      URL: string
      // Embedder HTTP protocol options. Omit to use RX defaults
      protocol: {
        // Protocol type
        type: enum[rx, openai] //default: rx
        // Model name for OpenAI-compatible requests. Required when type is openai
        model?: string
        // How upsert fields are turned into OpenAI input. OpenAI upsert embedder only. "stringify" — serialize fields as a JSON object string; "join" — concatenate field values with newline
        // 
        fields_format?: enum[join, stringify] //default: stringify
      }
      // tag is used to cache results of insertion
      cache_tag?: string
      fields?: string[]
      // Embedding application strategy
      embedding_strategy?: enum[always, empty_only, strict] //default: always
      // Connection pool configuration
      pool: {
        // Number connections to service
        connections?: integer //default: 10
        // Connection/reconnection timeout to any embedding service (milliseconds)
        connect_timeout_ms?: integer //default: 300
        // Timeout reading data from embedding service (milliseconds)
        read_timeout_ms?: integer //default: 5000
        // Timeout writing data from embedding service (milliseconds)
        write_timeout_ms?: integer //default: 5000
        // Optional circuit breaker for cache-miss HTTP calls to the embedding service
        circuit_breaker: {
          // Consecutive failed network requests required to open the breaker. Value 0 disables the circuit breaker
          threshold?: integer //default: 16
          // Idle timeout that resets the consecutive failure counter (milliseconds). Value 0 disables idle reset
          threshold_timeout_ms?: integer //default: 15000
          // Time to block cache-miss requests after the breaker opens (milliseconds). Value 0 disables the circuit breaker
          cooldown_ms?: integer //default: 7500
        }
      }
    }
    // Query embedding configuration
    query_embedder: {
      // Embedder name. Optional. Used in RX protocol URL path; ignored for openai
      name?: string
      // Embed service URL. For protocol "rx": base URL of the service. For protocol "openai": full embeddings endpoint URL (e.g. http://127.0.0.1:8080/v1/embeddings)
      // 
      URL: string
      // Embedder HTTP protocol options. Omit to use RX defaults
      protocol: {
        // Protocol type
        type: enum[rx, openai] //default: rx
        // Model name for OpenAI-compatible requests. Required when type is openai
        model?: string
      }
      // tag is used to cache results of insertion
      cache_tag?: string
      // Connection pool configuration
      pool: {
        // Number connections to service
        connections?: integer //default: 10
        // Connection/reconnection timeout to any embedding service (milliseconds)
        connect_timeout_ms?: integer //default: 300
        // Timeout reading data from embedding service (milliseconds)
        read_timeout_ms?: integer //default: 5000
        // Timeout writing data from embedding service (milliseconds)
        write_timeout_ms?: integer //default: 5000
        // Optional circuit breaker for cache-miss HTTP calls to the embedding service
        circuit_breaker: {
          // Consecutive failed network requests required to open the breaker. Value 0 disables the circuit breaker
          threshold?: integer //default: 16
          // Idle timeout that resets the consecutive failure counter (milliseconds). Value 0 disables idle reset
          threshold_timeout_ms?: integer //default: 15000
          // Time to block cache-miss requests after the breaker opens (milliseconds). Value 0 disables the circuit breaker
          cooldown_ms?: integer //default: 7500
        }
      }
    }
  }
}
```

### FulltextConfig

```ts
// Fulltext Index configuration
{
  // Enable search of concatenated adjacent terms. e.g. terms 'di caprio' will match word 'dicaprio'
  enable_terms_concat?: boolean //default: true
  // Enable search of term parts. e.g. terms 'dicaprio' will match words 'di' and 'caprio' (works only for terms without + and -)
  enable_terms_split?: boolean //default: true
  // Enable russian translit variants processing. e.g. term 'luntik' will match word 'лунтик'
  enable_translit?: boolean //default: true
  // Enable number variants processing. e.g. term '100' will match words one hundred
  enable_numbers_search?: boolean
  // Wrong keyboard layout variants processing: disable, enable or heuristic. The 'heuristic' mode is recommended for most cases. It will try to guess the correct keyboard layout based on the search query and preselcted results. The 'disable' mode will completely disable the keyboard layout variants generation. The 'enable' mode will always generate all possible keyboard layout variants
  enable_kb_layout?: enum[disable, enable, heuristic] //default: heuristic
  // Log level of full text search engine
  log_level?: integer
  // Maximum documents count which will be processed in merge query results. Increasing this value may refine ranking of queries with high frequency words, but will decrease search speed
  merge_limit?: integer
  // List of symbols, which will be treated as word part delimiters
  word_part_delimiters?: string //default: -/+_`'
  // Min word part size for indexing and searching
  min_word_part_size?: integer //default: 3
  // List of symbols, which will be treated as word part, all other symbols will be treated as word separators, extra_word_symbols will be replenished with word_part_delimiters automatically at startup
  extra_word_symbols?: string //default: -/+_`'
  stop_words: {
    // Stop word
    word?: string
    // If the value is true, the word can be included in search results in queries such as 'word*', 'word~' etc.
    is_morpheme?: boolean
  }[]
  keep_diacritics?: string[]
  stemmers?: string[]
  // Fulltext synonym definition
  synonyms: {
    tokens?: string[]
    alternatives?: string[]
  }[]
  // Fulltext terms boost definition
  terms_boost: {
    terms?: string[]
    // Rank multiplier for boosted terms
    boost?: number
  }[]
  // Boost of bm25 ranking
  bm25_boost?: number //default: 1
  // Weight of bm25 rank in final rank 0: bm25 will not change final rank. 1: bm25 will affect to final rank in 0 - 100% range
  bm25_weight?: number //default: 0.1
  // Boost of search query term distance in found document
  distance_boost?: number //default: 1
  // Weight of search query terms distance in found document in final rank 0: distance will not change final rank. 1: distance will affect to final rank in 0 - 100% range
  distance_weight?: number //default: 0.5
  // Boost of search query term length
  term_len_boost?: number //default: 1
  // Weight of search query term length in final rank. 0: term length will not change final rank. 1: term length will affect to final rank in 0 - 100% range
  term_len_weight?: number //default: 0.3
  // Boost of search query term position
  position_boost?: number //default: 1
  // Weight of search query term position in final rank. 0: term position will not change final rank. 1: term position will affect to final rank in 0 - 100% range
  position_weight?: number //default: 0.1
  // Boost of full match of search phrase with doc
  full_match_boost?: number //default: 1.1
  // Decrease of relevancy in case of partial match by value: partial_match_decrease * (non matched symbols) / (matched symbols)
  partial_match_decrease?: integer
  // DEPRECATED. Minimum relevancy of found documents. 0: all found documents will be returned 1: only documents with rank >= 100 will be returned 
  min_relevancy?: number //default: 0.05
  // Minimum rank of found documents. 0: all found documents will be returned 255: only documents with rank = 255 will be returned 
  min_rank?: number //default: 5
  // Maximum possible typos in word. 0: typos is disabled, words with typos will not match. N: words with N possible typos will match. It is not recommended to set more than 2 possible typo -It will seriously increase RAM usage, and decrease search speed
  max_typos?: integer
  // Maximum word length for building and matching variants with typos.
  max_typo_len?: integer
  // Config for more precise typos algorithm tuning
  typos_detailed_config: {
    // Maximum distance between symbols in initial and target words to perform substitution
    max_typo_distance?: integer
    // Maximum distance between same symbols in initial and target words to perform substitution (to handle cases, when two symbols were switched with each other)
    max_symbol_permutation_distance?: integer
    // Maximum number of symbols, which may be removed from the initial term to transform it into the result word
    max_missing_letters?: integer
    // Maximum number of symbols, which may be added to the initial term to transform it into the result word
    max_extra_letters?: integer
  }
  // Ratio to summation of ranks of match one term in several fields. For example, if value of this ratio is K, request is '@+f1,+f2,+f3 word', ranks of match in fields are R1, R2, R3 and R2 < R1 < R3, final rank will be R = R2 + K*R1 + K*K*R3
  sum_ranks_by_fields_ratio?: number
  // Optimize the index by memory or by cpu
  optimization?: enum[Memory, CPU] //default: Memory
  // Ratio of deleted documents to live documents that triggers cleanup of stale postings in the full text index when exceeded
  deleted_docs_optimization_threshold?: number //default: 0.2
  // Enable to execute others queries before the ft query
  enable_preselect_before_ft?: boolean
  // Maximum number of areas per field per document for snippet() and highlight(). -1 means unlimited.
  max_areas_in_doc?: integer //default: 5
  // Maximum total number of areas in fulltext result, when result still remains cacheable. -1 means unlimited
  max_total_areas_to_cache?: number
  // Config for document ranking function
  bm25_config: {
    // Coefficient k1 in the formula for calculating bm25. Coefficient that sets the saturation threshold for the frequency of the term. The higher the coefficient, the higher the threshold and the lower the saturation rate.
    bm25_k1?: number //default: 2
    // Coefficient b in the formula for calculating bm25. If b is bigger, the effects of the length of the document compared to the average length are more amplified.
    bm25_b?: number //default: 0.75
    // Formula for calculating document relevance (rx_bm25, bm25, word_count)
    bm25_type?: enum[rx_bm25, bm25, word_count] //default: rx_bm25
  }
  // Configuration for certain field if it differ from whole index configuration
  fields: {
    // Field name
    field_name?: string
    // Boost of bm25 ranking
    bm25_boost?: number //default: 1
    // Weight of bm25 rank in final rank 0: bm25 will not change final rank. 1: bm25 will affect to final rank in 0 - 100% range
    bm25_weight?: number //default: 0.1
    // Boost of search query term length
    term_len_boost?: number //default: 1
    // Weight of search query term length in final rank. 0: term length will not change final rank. 1: term length will affect to final rank in 0 - 100% range
    term_len_weight?: number //default: 0.3
    // Boost of search query term position
    position_boost?: number //default: 1
    // Weight of search query term position in final rank. 0: term position will not change final rank. 1: term position will affect to final rank in 0 - 100% range
    position_weight?: number //default: 0.1
  }[]
  // Config for subterm proc rank.
  base_ranking: {
    // Relevancy of full word match
    full_match_proc?: integer
    // Base relevancy of concatenated terms match
    concat_proc?: integer
    // Base relevancy of term parts match
    split_proc?: integer
    // Minimum relevancy of prefix word match
    prefix_min_proc?: integer
    // Minimum relevancy of suffix word match
    suffix_min_proc?: integer
    // Base relevancy of typo match
    base_typo_proc?: integer
    // Extra penalty for each word's permutation (addition/deletion of the symbol) in typo algorithm
    typo_proc_penalty?: integer
    // Penalty for the variants, created by stemming
    stemmer_proc_penalty?: integer
    // Relevancy of the match in incorrect kblayout
    kblayout_proc?: integer
    // Relevancy of the match in translit
    translit_proc?: integer
    // Relevancy of the synonym match
    synonyms_proc?: integer
    // Relevancy of the delimited word part match
    delimited_proc?: integer
  }
  // Text tokenization algorithm. 'fast' - splits text by spaces, special characters and unsupported UTF-8 symbols. Each token is a combination of letters from supported UTF-8 subset, numbers and extra word symbols. 'mmseg_cn' - algorithm based on friso implementation of mmseg for Chinese and English
  splitter?: enum[fast, mmseg_cn] //default: fast
}
```

### FulltextFieldConfig

```ts
// Configuration for certain field if it differ from whole index configuration
{
  // Field name
  field_name?: string
  // Boost of bm25 ranking
  bm25_boost?: number //default: 1
  // Weight of bm25 rank in final rank 0: bm25 will not change final rank. 1: bm25 will affect to final rank in 0 - 100% range
  bm25_weight?: number //default: 0.1
  // Boost of search query term length
  term_len_boost?: number //default: 1
  // Weight of search query term length in final rank. 0: term length will not change final rank. 1: term length will affect to final rank in 0 - 100% range
  term_len_weight?: number //default: 0.3
  // Boost of search query term position
  position_boost?: number //default: 1
  // Weight of search query term position in final rank. 0: term position will not change final rank. 1: term position will affect to final rank in 0 - 100% range
  position_weight?: number //default: 0.1
}
```

### FulltextSynonym

```ts
// Fulltext synonym definition
{
  tokens?: string[]
  alternatives?: string[]
}
```

### FulltextTermsBoost

```ts
// Fulltext terms boost definition
{
  terms?: string[]
  // Rank multiplier for boosted terms
  boost?: number
}
```

### MetaInfo

```ts
// Meta info to be set
{
  key: string
  value: string
}
```

### MetaListResponse

```ts
// List of meta info of the specified namespace
{
  // Total count of meta info in the namespace
  total_items: integer
  meta: {
    key: string
    // Optional: Provided if 'with_values' = true
    value?: string
  }[]
}
```

### MetaByKeyResponse

```ts
// Meta info of the specified namespace
{
  key: string
  value: string
}
```

### Items

```ts
{
  // Total count of documents, matched specified filters
  total_items?: integer
  items: {
  }[]
}
```

### SuggestItems

```ts
{
  suggests?: string[]
  // Error message
  error?: string
  // Error position
  error_location: {
    // Line where the error starts, starting from 0
    line_start?: integer
    // Error position in bytes, starting from 0
    column_start?: integer
    // Line where the error ends, starting from 0
    line_end?: integer
    // Error position in bytes, starting from 0
    column_end?: integer
  }
}
```

### QueryConversionResponse

```ts
{
  format?: enum[sql, pretty_sql, dsl]
  query?: Query | string
}
```

### QueryItems

```ts
{
  items: {
  }[]
  namespaces?: string[]
  // Enables to client cache returned items. If false, then returned items has been modified  by reindexer, e.g. by select filter, or by functions, and can't be cached
  cache_enabled?: boolean
  // Total count of documents, matched query
  query_total_items?: integer
  aggregations: {
    fields?: string[]
    // Aggregation function
    type: enum[SUM, AVG, MIN, MAX, FACET, DISTINCT]
    // Value, calculated by aggregator
    value?: number
    facets: {
      values?: string[]
      // Count of elements these fields values
      count: integer
    }[]
    distincts?: DistincOneItemDef | DistinctMultiItemDef[]
  }[]
  equal_position?: string[]
  // Query columns for table outputs
  columns: {
    // Column name
    name?: string
    // Column width in percents of total width
    width_percents?: number
    // Column width in chars
    width_chars?: number
    // Maximum count of chars in column
    max_chars?: number
  }[]
  explain?: SingleQueryExplainDef | MergedQueryExplainDef
}
```

### Indexes

```ts
{
  items: {
    // Name of index, can contains letters, digits and underscores
    name: string //default: id
    json_paths?: string //default: id[]
    // Field data type
    field_type: enum[int, int64, double, string, bool, composite, point]
    // Index structure type
    index_type: enum[hash, tree, text, rtree, ttl, -] //default: hash
    // Specify, time to live for ttl index, in seconds
    expire_after?: integer
    // Specifies, that index is primary key. The update operations will checks, that PK field is unique. The namespace MUST have only 1 PK index
    is_pk?: boolean
    // Specifies, that index is array. Array indexes can work with array fields, or work with multiple fields
    is_array?: boolean
    // Reduces the index size. For hash and tree it will save ~8 bytes per unique key value. Useful for indexes with high selectivity, but for tree and hash indexes with low selectivity can seriously decrease update performance;
    is_dense?: boolean
    // Reduces the index size. Allows to save ~(`stored_type_size` * `namespace_items_count`) bytes, where `stored_type_size` is the size of the type stored in the index, and `namespace_items_count` is the number of items in the namespace. May reduce performance;
    is_no_column?: boolean
    // Value of index may not present in the document, and therefore, reduce data size but decreases speed operations on index
    is_sparse?: boolean
    // Algorithm to construct RTree index
    rtree_type?: enum[linear, quadratic, greene, rstar] //default: rstar
    // Use simple tag instead of actual index, which will notice rx about possible field name for strict policies
    is_simple_tag?: boolean
    // String collate mode
    collate_mode?: enum[none, ascii, utf8, numeric] //default: none
    // Sort order letters
    sort_order_letters?: string
    config?: FulltextConfig | FloatVectorConfig
    // Optional SQL WHERE expression without the WHERE keyword. Supported only
    // for fulltext indexes, including sparse and composite fulltext indexes.
    // Only documents matching the condition are included in the index.
    // The condition cannot reference fulltext, geospatial, or float vector indexes.
    // Empty or whitespace-only strings are rejected. Omit this property to create
    // an unconditional index or to remove a condition via UpdateIndex.
    // AddIndex without this property preserves the condition of an existing
    // compatible index. An explicitly specified condition must match the existing
    // one; use UpdateIndex to change it.
    // 
    indexing_condition?: string
  }[]
  // Total count of indexes
  total_items?: integer
}
```

### ExplainDef

```ts
{
  "oneOf": [
    {
      "$ref": "SingleQueryExplainDef"
    },
    {
      "$ref": "MergedQueryExplainDef"
    }
  ]
}
```

### SingleQueryExplainDef

```ts
// Explanations of query execution
{
  // Namespace name
  namespace?: string
  // Total query execution time
  total_us?: integer
  // Intersection loop time
  loop_us?: integer
  // Indexes keys selection time
  indexes_us?: integer
  // Query post process time
  postprocess_us?: integer
  // Query preselect processing time
  preselect_us?: integer
  // Query prepare and optimize time
  prepare_us?: integer
  // Result sort time
  general_sort_us?: integer
  // Index, which used for sort results
  sort_index?: string
  // Optimization of sort by uncompleted index has been performed
  sort_by_uncommitted_index?: boolean
  selectors: {
    // Method, used to process condition
    method?: enum[scan, index, inner_join, left_join]
    // Field or index name
    field?: string
    // Shows which kind of the field was used for the filtration. Non-indexed fields are usually really slow for 'scan' and should be avoided
    field_type?: enum[non-indexed, indexed]
    // Count of scanned documents by this selector
    items?: integer
    // Count of processed documents, matched this selector
    matched?: integer
    // Count of comparators used, for this selector
    comparators?: integer
    // Cost expectation of this selector
    cost?: integer
    // Number of uniq keys, processed by this selector (may be incorrect, in case of internal query optimization/caching
    keys?: integer
    // Condition on the field
    condition?: string
    // Select iterator type
    type?: enum[Comparator, TwoFieldsComparison, Skipped, Forward, Reverse, SingleRange, SingleIdset, SingleIdSetWithDeferedSort, RevSingleRange, RevSingleIdset, RevSingleIdSetWithDeferedSort, OnlyComparator, Unsorted, UnbuiltSortOrdersIndex]
    // Description of the selector
    description?: string
    // Explanations of query execution
    explain_preselect: {
      // Namespace name
      namespace?: string
      // Total query execution time
      total_us?: integer
      // Intersection loop time
      loop_us?: integer
      // Indexes keys selection time
      indexes_us?: integer
      // Query post process time
      postprocess_us?: integer
      // Query preselect processing time
      preselect_us?: integer
      // Query prepare and optimize time
      prepare_us?: integer
      // Result sort time
      general_sort_us?: integer
      // Index, which used for sort results
      sort_index?: string
      // Optimization of sort by uncompleted index has been performed
      sort_by_uncommitted_index?: boolean
      selectors: {
        // Method, used to process condition
        method?: enum[scan, index, inner_join, left_join]
        // Field or index name
        field?: string
        // Shows which kind of the field was used for the filtration. Non-indexed fields are usually really slow for 'scan' and should be avoided
        field_type?: enum[non-indexed, indexed]
        // Count of scanned documents by this selector
        items?: integer
        // Count of processed documents, matched this selector
        matched?: integer
        // Count of comparators used, for this selector
        comparators?: integer
        // Cost expectation of this selector
        cost?: integer
        // Number of uniq keys, processed by this selector (may be incorrect, in case of internal query optimization/caching
        keys?: integer
        // Condition on the field
        condition?: string
        // Select iterator type
        type?: enum[Comparator, TwoFieldsComparison, Skipped, Forward, Reverse, SingleRange, SingleIdset, SingleIdSetWithDeferedSort, RevSingleRange, RevSingleIdset, RevSingleIdSetWithDeferedSort, OnlyComparator, Unsorted, UnbuiltSortOrdersIndex]
        // Description of the selector
        description?: string
        explain_preselect:SingleQueryExplainDef
        explain_select:SingleQueryExplainDef
      }[]
      on_conditions_insertions: {
        // Joinable ns name
        namespace?: string
        // Original ON-conditions clause. SQL-like string
        on_condition?: string
        // Total amount of time spent on checking and substituting all conditions
        total_time_us?: integer
        // Result of insertion attempt
        success?: boolean
        // Optional{succeed==false}. Explains condition insertion failure
        reason?: string
        // Values source: preselect values(by_value) or additional select(select)
        type?: string
        // Inserted condition. SQL-like string
        inserted_condition?: string
        conditions: {
          // single condition from Join ON section. SQL-like string
          condition?: string
          // total time elapsed from insertion attempt start till the end of substitution or rejection
          total_time_us?: integer
          explain_select:SingleQueryExplainDef
          // Optional. Aggregation type used in subquery
          agg_type?: enum[min, max, distinct]
          // result of insertion attempt
          success?: boolean
          // Optional. Explains condition insertion failure
          reason?: string
          // substituted inserted condition. SQL-like string
          new_condition?: string
          // resulting size of query values set
          values_count?: integer
        }[]
      }[]
      subqueries: {
        // Subquery's namespace name
        namespace?: string
        // Count of keys being compared with the subquery's result
        keys?: integer
        // Name of field being compared with the subquery's result
        field?: string
        explain:SingleQueryExplainDef
      }[]
    }
    explain_select:SingleQueryExplainDef
  }[]
  on_conditions_insertions: {
    // Joinable ns name
    namespace?: string
    // Original ON-conditions clause. SQL-like string
    on_condition?: string
    // Total amount of time spent on checking and substituting all conditions
    total_time_us?: integer
    // Result of insertion attempt
    success?: boolean
    // Optional{succeed==false}. Explains condition insertion failure
    reason?: string
    // Values source: preselect values(by_value) or additional select(select)
    type?: string
    // Inserted condition. SQL-like string
    inserted_condition?: string
    conditions: {
      // single condition from Join ON section. SQL-like string
      condition?: string
      // total time elapsed from insertion attempt start till the end of substitution or rejection
      total_time_us?: integer
      explain_select:SingleQueryExplainDef
      // Optional. Aggregation type used in subquery
      agg_type?: enum[min, max, distinct]
      // result of insertion attempt
      success?: boolean
      // Optional. Explains condition insertion failure
      reason?: string
      // substituted inserted condition. SQL-like string
      new_condition?: string
      // resulting size of query values set
      values_count?: integer
    }[]
  }[]
  subqueries: {
    // Subquery's namespace name
    namespace?: string
    // Count of keys being compared with the subquery's result
    keys?: integer
    // Name of field being compared with the subquery's result
    field?: string
    explain:SingleQueryExplainDef
  }[]
}
```

### MergedQueryExplainDef

```ts
{
  // Namespace name
  namespace?: string
  // Total query execution time
  total_us?: integer
  // Intersection loop time (includes loop_us of all merged queries)
  loop_us?: integer
  // Indexes keys selection time (includes indexes_us of all merged queries)
  indexes_us?: integer
  // Query post process time (includes postprocess_us of all merged queries)
  postprocess_us?: integer
  // Query preselect processing time (includes preselect_us of all merged queries)
  preselect_us?: integer
  // Query prepare and optimize time (includes prepare_us of all merged queries)
  prepare_us?: integer
  // Result sort time (includes indexes_us of all merged queries and post-merge sort time of merged result)
  general_sort_us?: integer
  // Index, which used for sort results
  sort_index?: string
  // Explanations of query execution
  merged: {
    // Namespace name
    namespace?: string
    // Total query execution time
    total_us?: integer
    // Intersection loop time
    loop_us?: integer
    // Indexes keys selection time
    indexes_us?: integer
    // Query post process time
    postprocess_us?: integer
    // Query preselect processing time
    preselect_us?: integer
    // Query prepare and optimize time
    prepare_us?: integer
    // Result sort time
    general_sort_us?: integer
    // Index, which used for sort results
    sort_index?: string
    // Optimization of sort by uncompleted index has been performed
    sort_by_uncommitted_index?: boolean
    selectors: {
      // Method, used to process condition
      method?: enum[scan, index, inner_join, left_join]
      // Field or index name
      field?: string
      // Shows which kind of the field was used for the filtration. Non-indexed fields are usually really slow for 'scan' and should be avoided
      field_type?: enum[non-indexed, indexed]
      // Count of scanned documents by this selector
      items?: integer
      // Count of processed documents, matched this selector
      matched?: integer
      // Count of comparators used, for this selector
      comparators?: integer
      // Cost expectation of this selector
      cost?: integer
      // Number of uniq keys, processed by this selector (may be incorrect, in case of internal query optimization/caching
      keys?: integer
      // Condition on the field
      condition?: string
      // Select iterator type
      type?: enum[Comparator, TwoFieldsComparison, Skipped, Forward, Reverse, SingleRange, SingleIdset, SingleIdSetWithDeferedSort, RevSingleRange, RevSingleIdset, RevSingleIdSetWithDeferedSort, OnlyComparator, Unsorted, UnbuiltSortOrdersIndex]
      // Description of the selector
      description?: string
      explain_preselect:SingleQueryExplainDef
      explain_select:SingleQueryExplainDef
    }[]
    on_conditions_insertions: {
      // Joinable ns name
      namespace?: string
      // Original ON-conditions clause. SQL-like string
      on_condition?: string
      // Total amount of time spent on checking and substituting all conditions
      total_time_us?: integer
      // Result of insertion attempt
      success?: boolean
      // Optional{succeed==false}. Explains condition insertion failure
      reason?: string
      // Values source: preselect values(by_value) or additional select(select)
      type?: string
      // Inserted condition. SQL-like string
      inserted_condition?: string
      conditions: {
        // single condition from Join ON section. SQL-like string
        condition?: string
        // total time elapsed from insertion attempt start till the end of substitution or rejection
        total_time_us?: integer
        explain_select:SingleQueryExplainDef
        // Optional. Aggregation type used in subquery
        agg_type?: enum[min, max, distinct]
        // result of insertion attempt
        success?: boolean
        // Optional. Explains condition insertion failure
        reason?: string
        // substituted inserted condition. SQL-like string
        new_condition?: string
        // resulting size of query values set
        values_count?: integer
      }[]
    }[]
    subqueries: {
      // Subquery's namespace name
      namespace?: string
      // Count of keys being compared with the subquery's result
      keys?: integer
      // Name of field being compared with the subquery's result
      field?: string
      explain:SingleQueryExplainDef
    }[]
  }[]
}
```

### AggregationResDef

```ts
{
  fields?: string[]
  // Aggregation function
  type: enum[SUM, AVG, MIN, MAX, FACET, DISTINCT]
  // Value, calculated by aggregator
  value?: number
  facets: {
    values?: string[]
    // Count of elements these fields values
    count: integer
  }[]
  distincts?: DistincOneItemDef | DistinctMultiItemDef[]
}
```

### DistincOneItemDef

```ts
{
  "type": "string"
}
```

### DistinctMultiItemDef

```ts
string[]
```

### QueryColumnDef

```ts
// Query columns for table outputs
{
  // Column name
  name?: string
  // Column width in percents of total width
  width_percents?: number
  // Column width in chars
  width_chars?: number
  // Maximum count of chars in column
  max_chars?: number
}
```

### StatusResponse

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

### SqlStatusResponse

```ts
{
  success: boolean
  // Duplicates HTTP response code
  response_code: integer
  // Text description of error details
  description: string
  // Error location
  location: {
    // Line where the error starts, starting from 0
    line_start?: integer
    // Error position in bytes, starting from 0
    column_start?: integer
    // Line where the error ends, starting from 0
    line_end?: integer
    // Error position in bytes, starting from 0
    column_end?: integer
  }
}
```

### ItemsUpdateResponse

```ts
{
  // Count of updated items
  updated?: integer
  items: {
  }[]
}
```

### UpdateResponse

```ts
{
  // Count of updated items
  updated?: integer
}
```

### DatabaseMemStats

```ts
{
  // Total count of documents, matched specified filters
  total_items?: integer
  items: {
    // Name of namespace
    name?: string
    // Type of namespace. For now it's 'namespace' or 'embedders'
    type?: string
    // Total count of documents in namespace
    items_count?: integer
    // Size of strings deleted from namespace, but still used in queryResults
    strings_waiting_to_be_deleted_size?: integer
    // [[deprecated]]. do not use
    updated_unix_nano?: integer
    // Status of disk storage (true, if storage is enabled and writable)
    storage_ok?: boolean
    // Shows if storage is enabled (however it may still be unavailable)
    storage_enabled?: boolean
    // More detailed info about storage status. May contain 'OK', 'DISABLED', 'NO SPACE LEFT' or last error description
    storage_status?: string
    // Filesystem path to namespace storage
    storage_path?: string
    // Background indexes optimization has been completed
    optimization_completed?: boolean
    // Summary of total namespace memory consumption
    total: {
      // Total memory size of stored documents, including system structures
      data_size?: integer
      // Total memory consumption of namespace's indexes
      indexes_size?: integer
      // Total memory consumption of namespace's caches. e.g. idset and join caches
      cache_size?: integer
      // Total memory size, occupation by index optimizer (in bytes)
      index_optimizer_memory?: integer
      // Sum of storage.proxy_size and storage.async_batches_size in bytes
      inmemory_storage_size?: integer
    }
    // Summary of total async storage memory consumption
    storage: {
      // Total memory size, occupied by synchronous proxy map of the AsyncStorage (in bytes)
      proxy_size?: integer
      // Estimated serialized size in bytes of queued batches, excluding the batch being written
      async_batches_size?: integer
      // Number of queued put and delete operations, excluding the batch being written
      async_updates_count?: integer
    }
    // Join cache stats. Stores results of selects to right table by ON condition
    join_cache?: CacheMemStats
    // Query cache stats. Stores results of SELECT COUNT(*) by Where conditions
    query_cache?: CacheMemStats
    // State of namespace replication
    replication: {
      // Last Log Sequence Number (LSN) of applied namespace modification represented as single integer
      last_lsn?: integer
      // Last Log Sequence Number (LSN) of applied namespace record
      last_lsn_v2: {
        // Server ID of record source node
        server_id?: integer
        // Record ID (incremental counter)
        counter?: integer
      }
      // Namespace version, assigned on namespace creation
      ns_version: {
        // Server ID of creater node
        server_id?: integer
        // Version (incremental counter)
        counter?: integer
      }
      // Cluster operation status for the namespace
      clusterization_status: {
        // Server ID of the namespace's leader
        leader_id: integer
        // Namespace role in replication
        role: enum[none, cluster_replica, simple_replica]
        // False on a RAFT member when an external async source owns this namespace. Such namespaces are read-only for clients, including on the secondary leader. Ownership is tracked separately for each namespace.
        is_primary: boolean
        // Server ID of the external node replicating this namespace to the RAFT cluster. Omitted when the namespace is primary or the source is unknown.
        source_server_id?: integer
      }
      // Checksum of all records in namespace
      checksum?: integer
      // Write Ahead Log (WAL) records count
      wal_count?: integer
      // Total memory consumption of Write Ahead Log (WAL)
      wal_size?: integer
      // Current node ID
      server_id?: integer
      // Last update time
      updated_unix_nano?: integer
      // Items count in namespace
      data_count?: integer
      // Admissible replication token of the namespace
      admissible_token?: string
    }
    indexes: {
      // Name of index. There are special index with name `-tuple`. It's stores original document's json structure with non indexed fields
      name?: string
      // Count of unique keys values stored in index
      unique_keys_count?: integer
      // Total memory consumption (in bytes) of reverse index b-tree structures. For `dense` and `store` indexes always 0
      idset_btree_size?: integer
      // Total memory consumption (in bytes) of reverse index vectors. For `store` indexes always 0
      idset_plain_size?: integer
      // Total memory consumption (in bytes) of SORT statement and `GT`, `LT` conditions optimized structures. Applicable only to `tree` indexes
      sort_orders_size?: integer
      // Idset cache stats. Stores merged reverse index results of SELECT field IN(...) by IN(...) keys
      idset_cache?: CacheMemStats
      // Accounted memory (in bytes) of the main indexing structures (fulltext, ANN, etc.)
      indexing_struct_size?: integer
      // Memory estimates in bytes. All fields except postings_capacity_size and packed_data_size add up to indexing_struct_size. Source strings and query cache are reported separately. Allocator overhead and old posting lists temporarily retained by concurrent readers are excluded
      indexing_struct_details: {
        // UTF-16 word storage, including metadata and reserved capacity
        words_size?: integer
        // Word hash table and its UTF-8 strings
        words_map_size?: integer
        // Reserved word ID array
        word_ids_size?: integer
        // Suffix trees and their container
        suffixes_size?: integer
        // Typo tables, key group buffers and their container, including reserved capacity
        typos_size?: integer
        // Current posting lists, their buffers, containers and publication locks. Excludes shared_ptr control blocks
        postings_size?: integer
        // Subset of postings_size: allocated posting buffers. In CPU mode includes heap allocations for positions
        postings_capacity_size?: integer
        // Subset of postings_capacity_size: used packed bytes, including stale postings. Present only in Memory mode. The difference is unused buffer capacity
        packed_data_size?: integer
        // Virtual document array and its row/data-reference buffers. Excludes source strings
        vdocs_size?: integer
        // Virtual document versions and per-field word counts
        vdoc_merge_info_size?: integer
        // Reserved row ID to virtual document ID mapping
        vdoc_id_map_size?: integer
        // Reserved free virtual document ID array
        free_vdoc_ids_size?: integer
        // Reserved pending indexing queue, including unused capacity after fulltext index builds
        pending_vdocs_size?: integer
        // Estimated deduplication set key bytes; excludes hash table overhead
        vdoc_set_size?: integer
        // Accounted term boosts, synonym dictionaries and variant helpers, stemmer language strings and field word-count sums
        auxiliary_size?: integer
      }
      // Total memory consumation (in bytes) of shared vectors keeper structures (ANN indexes only)
      vectors_keeper_size?: integer
      // Total memory consumption (in bytes) of documents's data, held by index
      data_size?: integer
      // Updates count, pending in index updates tracker
      tracked_updates_count?: integer
      // Buckets count in index updates tracker map
      tracked_updates_buckets?: integer
      // Updates tracker map size in bytes
      tracked_updates_size?: integer
      // Updates tracker map overflow (number of elements, stored outside of the main buckets)
      tracked_updates_overflow?: integer
      // Shows whether KNN/fulltext indexing structure is fully built. If this field is missing, index does not require any specific build steps
      is_built?: boolean
      text_index_stats: {
        // Number of items represented in the fulltext index, counting identical texts separately
        indexed_items_count?: integer
        // Number of live virtual documents in the fulltext index
        total_vdocs?: integer
        // Number of removed virtual-document slots waiting for reuse
        removed_vdocs?: integer
        // Number of permanently retired virtual-document slots that cannot be reused
        dead_vdocs?: integer
        // Dictionary words, including words with only stale postings or empty lists. Pending documents are not included until the index is built
        words_count?: integer
        // Distinct typo variants, including variants without skipped characters. Counts persist until dictionary rebuild
        typos_groups_count?: integer
        // Sum of key counts across all typo groups, including variants without skipped characters. Multiple references to the same word are counted separately. Counts persist until dictionary rebuild
        typos_keys_count?: integer
      }
      // Shows whether HNSW-index quantized. If this field is nil, index does not support quantization
      is_quantized?: boolean
      upsert_embedder: {
        // Last request execution status
        last_request_result?: enum[OK, ERROR]
        last_error: {
          // Error code. 0 - no error.
          code?: integer
          // Error message
          message?: string
        }
      }
      query_embedder:EmbedderStatus
    }[]
    embedding_caches: {
      // Tag of cache from configuration
      cache_tag?: string
      // Capacity of cache
      capacity?: integer
      cache: {
        // Total memory consumption by this cache
        total_size?: integer
        // Count of used elements stored in this cache
        items_count?: integer
        // Count of empty elements slots in this cache
        empty_count?: integer
        // Number of hits of queries, to store results in cache
        hit_count_limit?: integer
      }
      // Status of disk storage (true, if storage is enabled and writable)
      storage_ok?: boolean
      // More detailed info about storage status. May contain 'OK', 'DISABLED', 'FAILED' or last error description
      storage_status?: string
      // Filesystem path to namespace storage
      storage_path?: string
      // Disk space occupied by storage
      storage_size?: integer
    }[]
    // Status of tags matcher
    tags_matcher: {
      // Current count of tags in tags matcher
      tags_count?: integer
      // Maximum count of tags in tags matcher
      max_tags_count?: integer
      // Version of tags matcher
      version?: integer
      // State token of tags matcher
      state_token?: integer
    }
  }[]
}
```

### NamespaceMemStats

```ts
{
  // Name of namespace
  name?: string
  // Type of namespace. For now it's 'namespace' or 'embedders'
  type?: string
  // Total count of documents in namespace
  items_count?: integer
  // Size of strings deleted from namespace, but still used in queryResults
  strings_waiting_to_be_deleted_size?: integer
  // [[deprecated]]. do not use
  updated_unix_nano?: integer
  // Status of disk storage (true, if storage is enabled and writable)
  storage_ok?: boolean
  // Shows if storage is enabled (however it may still be unavailable)
  storage_enabled?: boolean
  // More detailed info about storage status. May contain 'OK', 'DISABLED', 'NO SPACE LEFT' or last error description
  storage_status?: string
  // Filesystem path to namespace storage
  storage_path?: string
  // Background indexes optimization has been completed
  optimization_completed?: boolean
  // Summary of total namespace memory consumption
  total: {
    // Total memory size of stored documents, including system structures
    data_size?: integer
    // Total memory consumption of namespace's indexes
    indexes_size?: integer
    // Total memory consumption of namespace's caches. e.g. idset and join caches
    cache_size?: integer
    // Total memory size, occupation by index optimizer (in bytes)
    index_optimizer_memory?: integer
    // Sum of storage.proxy_size and storage.async_batches_size in bytes
    inmemory_storage_size?: integer
  }
  // Summary of total async storage memory consumption
  storage: {
    // Total memory size, occupied by synchronous proxy map of the AsyncStorage (in bytes)
    proxy_size?: integer
    // Estimated serialized size in bytes of queued batches, excluding the batch being written
    async_batches_size?: integer
    // Number of queued put and delete operations, excluding the batch being written
    async_updates_count?: integer
  }
  // Join cache stats. Stores results of selects to right table by ON condition
  join_cache?: CacheMemStats
  // Query cache stats. Stores results of SELECT COUNT(*) by Where conditions
  query_cache?: CacheMemStats
  // State of namespace replication
  replication: {
    // Last Log Sequence Number (LSN) of applied namespace modification represented as single integer
    last_lsn?: integer
    // Last Log Sequence Number (LSN) of applied namespace record
    last_lsn_v2: {
      // Server ID of record source node
      server_id?: integer
      // Record ID (incremental counter)
      counter?: integer
    }
    // Namespace version, assigned on namespace creation
    ns_version: {
      // Server ID of creater node
      server_id?: integer
      // Version (incremental counter)
      counter?: integer
    }
    // Cluster operation status for the namespace
    clusterization_status: {
      // Server ID of the namespace's leader
      leader_id: integer
      // Namespace role in replication
      role: enum[none, cluster_replica, simple_replica]
      // False on a RAFT member when an external async source owns this namespace. Such namespaces are read-only for clients, including on the secondary leader. Ownership is tracked separately for each namespace.
      is_primary: boolean
      // Server ID of the external node replicating this namespace to the RAFT cluster. Omitted when the namespace is primary or the source is unknown.
      source_server_id?: integer
    }
    // Checksum of all records in namespace
    checksum?: integer
    // Write Ahead Log (WAL) records count
    wal_count?: integer
    // Total memory consumption of Write Ahead Log (WAL)
    wal_size?: integer
    // Current node ID
    server_id?: integer
    // Last update time
    updated_unix_nano?: integer
    // Items count in namespace
    data_count?: integer
    // Admissible replication token of the namespace
    admissible_token?: string
  }
  indexes: {
    // Name of index. There are special index with name `-tuple`. It's stores original document's json structure with non indexed fields
    name?: string
    // Count of unique keys values stored in index
    unique_keys_count?: integer
    // Total memory consumption (in bytes) of reverse index b-tree structures. For `dense` and `store` indexes always 0
    idset_btree_size?: integer
    // Total memory consumption (in bytes) of reverse index vectors. For `store` indexes always 0
    idset_plain_size?: integer
    // Total memory consumption (in bytes) of SORT statement and `GT`, `LT` conditions optimized structures. Applicable only to `tree` indexes
    sort_orders_size?: integer
    // Idset cache stats. Stores merged reverse index results of SELECT field IN(...) by IN(...) keys
    idset_cache?: CacheMemStats
    // Accounted memory (in bytes) of the main indexing structures (fulltext, ANN, etc.)
    indexing_struct_size?: integer
    // Memory estimates in bytes. All fields except postings_capacity_size and packed_data_size add up to indexing_struct_size. Source strings and query cache are reported separately. Allocator overhead and old posting lists temporarily retained by concurrent readers are excluded
    indexing_struct_details: {
      // UTF-16 word storage, including metadata and reserved capacity
      words_size?: integer
      // Word hash table and its UTF-8 strings
      words_map_size?: integer
      // Reserved word ID array
      word_ids_size?: integer
      // Suffix trees and their container
      suffixes_size?: integer
      // Typo tables, key group buffers and their container, including reserved capacity
      typos_size?: integer
      // Current posting lists, their buffers, containers and publication locks. Excludes shared_ptr control blocks
      postings_size?: integer
      // Subset of postings_size: allocated posting buffers. In CPU mode includes heap allocations for positions
      postings_capacity_size?: integer
      // Subset of postings_capacity_size: used packed bytes, including stale postings. Present only in Memory mode. The difference is unused buffer capacity
      packed_data_size?: integer
      // Virtual document array and its row/data-reference buffers. Excludes source strings
      vdocs_size?: integer
      // Virtual document versions and per-field word counts
      vdoc_merge_info_size?: integer
      // Reserved row ID to virtual document ID mapping
      vdoc_id_map_size?: integer
      // Reserved free virtual document ID array
      free_vdoc_ids_size?: integer
      // Reserved pending indexing queue, including unused capacity after fulltext index builds
      pending_vdocs_size?: integer
      // Estimated deduplication set key bytes; excludes hash table overhead
      vdoc_set_size?: integer
      // Accounted term boosts, synonym dictionaries and variant helpers, stemmer language strings and field word-count sums
      auxiliary_size?: integer
    }
    // Total memory consumation (in bytes) of shared vectors keeper structures (ANN indexes only)
    vectors_keeper_size?: integer
    // Total memory consumption (in bytes) of documents's data, held by index
    data_size?: integer
    // Updates count, pending in index updates tracker
    tracked_updates_count?: integer
    // Buckets count in index updates tracker map
    tracked_updates_buckets?: integer
    // Updates tracker map size in bytes
    tracked_updates_size?: integer
    // Updates tracker map overflow (number of elements, stored outside of the main buckets)
    tracked_updates_overflow?: integer
    // Shows whether KNN/fulltext indexing structure is fully built. If this field is missing, index does not require any specific build steps
    is_built?: boolean
    text_index_stats: {
      // Number of items represented in the fulltext index, counting identical texts separately
      indexed_items_count?: integer
      // Number of live virtual documents in the fulltext index
      total_vdocs?: integer
      // Number of removed virtual-document slots waiting for reuse
      removed_vdocs?: integer
      // Number of permanently retired virtual-document slots that cannot be reused
      dead_vdocs?: integer
      // Dictionary words, including words with only stale postings or empty lists. Pending documents are not included until the index is built
      words_count?: integer
      // Distinct typo variants, including variants without skipped characters. Counts persist until dictionary rebuild
      typos_groups_count?: integer
      // Sum of key counts across all typo groups, including variants without skipped characters. Multiple references to the same word are counted separately. Counts persist until dictionary rebuild
      typos_keys_count?: integer
    }
    // Shows whether HNSW-index quantized. If this field is nil, index does not support quantization
    is_quantized?: boolean
    upsert_embedder: {
      // Last request execution status
      last_request_result?: enum[OK, ERROR]
      last_error: {
        // Error code. 0 - no error.
        code?: integer
        // Error message
        message?: string
      }
    }
    query_embedder:EmbedderStatus
  }[]
  embedding_caches: {
    // Tag of cache from configuration
    cache_tag?: string
    // Capacity of cache
    capacity?: integer
    cache: {
      // Total memory consumption by this cache
      total_size?: integer
      // Count of used elements stored in this cache
      items_count?: integer
      // Count of empty elements slots in this cache
      empty_count?: integer
      // Number of hits of queries, to store results in cache
      hit_count_limit?: integer
    }
    // Status of disk storage (true, if storage is enabled and writable)
    storage_ok?: boolean
    // More detailed info about storage status. May contain 'OK', 'DISABLED', 'FAILED' or last error description
    storage_status?: string
    // Filesystem path to namespace storage
    storage_path?: string
    // Disk space occupied by storage
    storage_size?: integer
  }[]
  // Status of tags matcher
  tags_matcher: {
    // Current count of tags in tags matcher
    tags_count?: integer
    // Maximum count of tags in tags matcher
    max_tags_count?: integer
    // Version of tags matcher
    version?: integer
    // State token of tags matcher
    state_token?: integer
  }
}
```

### IndexMemStat

```ts
{
  // Name of index. There are special index with name `-tuple`. It's stores original document's json structure with non indexed fields
  name?: string
  // Count of unique keys values stored in index
  unique_keys_count?: integer
  // Total memory consumption (in bytes) of reverse index b-tree structures. For `dense` and `store` indexes always 0
  idset_btree_size?: integer
  // Total memory consumption (in bytes) of reverse index vectors. For `store` indexes always 0
  idset_plain_size?: integer
  // Total memory consumption (in bytes) of SORT statement and `GT`, `LT` conditions optimized structures. Applicable only to `tree` indexes
  sort_orders_size?: integer
  // Idset cache stats. Stores merged reverse index results of SELECT field IN(...) by IN(...) keys
  idset_cache?: CacheMemStats
  // Accounted memory (in bytes) of the main indexing structures (fulltext, ANN, etc.)
  indexing_struct_size?: integer
  // Memory estimates in bytes. All fields except postings_capacity_size and packed_data_size add up to indexing_struct_size. Source strings and query cache are reported separately. Allocator overhead and old posting lists temporarily retained by concurrent readers are excluded
  indexing_struct_details: {
    // UTF-16 word storage, including metadata and reserved capacity
    words_size?: integer
    // Word hash table and its UTF-8 strings
    words_map_size?: integer
    // Reserved word ID array
    word_ids_size?: integer
    // Suffix trees and their container
    suffixes_size?: integer
    // Typo tables, key group buffers and their container, including reserved capacity
    typos_size?: integer
    // Current posting lists, their buffers, containers and publication locks. Excludes shared_ptr control blocks
    postings_size?: integer
    // Subset of postings_size: allocated posting buffers. In CPU mode includes heap allocations for positions
    postings_capacity_size?: integer
    // Subset of postings_capacity_size: used packed bytes, including stale postings. Present only in Memory mode. The difference is unused buffer capacity
    packed_data_size?: integer
    // Virtual document array and its row/data-reference buffers. Excludes source strings
    vdocs_size?: integer
    // Virtual document versions and per-field word counts
    vdoc_merge_info_size?: integer
    // Reserved row ID to virtual document ID mapping
    vdoc_id_map_size?: integer
    // Reserved free virtual document ID array
    free_vdoc_ids_size?: integer
    // Reserved pending indexing queue, including unused capacity after fulltext index builds
    pending_vdocs_size?: integer
    // Estimated deduplication set key bytes; excludes hash table overhead
    vdoc_set_size?: integer
    // Accounted term boosts, synonym dictionaries and variant helpers, stemmer language strings and field word-count sums
    auxiliary_size?: integer
  }
  // Total memory consumation (in bytes) of shared vectors keeper structures (ANN indexes only)
  vectors_keeper_size?: integer
  // Total memory consumption (in bytes) of documents's data, held by index
  data_size?: integer
  // Updates count, pending in index updates tracker
  tracked_updates_count?: integer
  // Buckets count in index updates tracker map
  tracked_updates_buckets?: integer
  // Updates tracker map size in bytes
  tracked_updates_size?: integer
  // Updates tracker map overflow (number of elements, stored outside of the main buckets)
  tracked_updates_overflow?: integer
  // Shows whether KNN/fulltext indexing structure is fully built. If this field is missing, index does not require any specific build steps
  is_built?: boolean
  text_index_stats: {
    // Number of items represented in the fulltext index, counting identical texts separately
    indexed_items_count?: integer
    // Number of live virtual documents in the fulltext index
    total_vdocs?: integer
    // Number of removed virtual-document slots waiting for reuse
    removed_vdocs?: integer
    // Number of permanently retired virtual-document slots that cannot be reused
    dead_vdocs?: integer
    // Dictionary words, including words with only stale postings or empty lists. Pending documents are not included until the index is built
    words_count?: integer
    // Distinct typo variants, including variants without skipped characters. Counts persist until dictionary rebuild
    typos_groups_count?: integer
    // Sum of key counts across all typo groups, including variants without skipped characters. Multiple references to the same word are counted separately. Counts persist until dictionary rebuild
    typos_keys_count?: integer
  }
  // Shows whether HNSW-index quantized. If this field is nil, index does not support quantization
  is_quantized?: boolean
  upsert_embedder: {
    // Last request execution status
    last_request_result?: enum[OK, ERROR]
    last_error: {
      // Error code. 0 - no error.
      code?: integer
      // Error message
      message?: string
    }
  }
  query_embedder:EmbedderStatus
}
```

### TextIndexStats

```ts
{
  // Number of items represented in the fulltext index, counting identical texts separately
  indexed_items_count?: integer
  // Number of live virtual documents in the fulltext index
  total_vdocs?: integer
  // Number of removed virtual-document slots waiting for reuse
  removed_vdocs?: integer
  // Number of permanently retired virtual-document slots that cannot be reused
  dead_vdocs?: integer
  // Dictionary words, including words with only stale postings or empty lists. Pending documents are not included until the index is built
  words_count?: integer
  // Distinct typo variants, including variants without skipped characters. Counts persist until dictionary rebuild
  typos_groups_count?: integer
  // Sum of key counts across all typo groups, including variants without skipped characters. Multiple references to the same word are counted separately. Counts persist until dictionary rebuild
  typos_keys_count?: integer
}
```

### TextIndexMemoryStats

```ts
// Memory estimates in bytes. All fields except postings_capacity_size and packed_data_size add up to indexing_struct_size. Source strings and query cache are reported separately. Allocator overhead and old posting lists temporarily retained by concurrent readers are excluded
{
  // UTF-16 word storage, including metadata and reserved capacity
  words_size?: integer
  // Word hash table and its UTF-8 strings
  words_map_size?: integer
  // Reserved word ID array
  word_ids_size?: integer
  // Suffix trees and their container
  suffixes_size?: integer
  // Typo tables, key group buffers and their container, including reserved capacity
  typos_size?: integer
  // Current posting lists, their buffers, containers and publication locks. Excludes shared_ptr control blocks
  postings_size?: integer
  // Subset of postings_size: allocated posting buffers. In CPU mode includes heap allocations for positions
  postings_capacity_size?: integer
  // Subset of postings_capacity_size: used packed bytes, including stale postings. Present only in Memory mode. The difference is unused buffer capacity
  packed_data_size?: integer
  // Virtual document array and its row/data-reference buffers. Excludes source strings
  vdocs_size?: integer
  // Virtual document versions and per-field word counts
  vdoc_merge_info_size?: integer
  // Reserved row ID to virtual document ID mapping
  vdoc_id_map_size?: integer
  // Reserved free virtual document ID array
  free_vdoc_ids_size?: integer
  // Reserved pending indexing queue, including unused capacity after fulltext index builds
  pending_vdocs_size?: integer
  // Estimated deduplication set key bytes; excludes hash table overhead
  vdoc_set_size?: integer
  // Accounted term boosts, synonym dictionaries and variant helpers, stemmer language strings and field word-count sums
  auxiliary_size?: integer
}
```

### EmbedderStatus

```ts
{
  // Last request execution status
  last_request_result?: enum[OK, ERROR]
  last_error: {
    // Error code. 0 - no error.
    code?: integer
    // Error message
    message?: string
  }
}
```

### EmbedderLastError

```ts
{
  // Error code. 0 - no error.
  code?: integer
  // Error message
  message?: string
}
```

### EmbeddersCacheMemStat

```ts
{
  // Tag of cache from configuration
  cache_tag?: string
  // Capacity of cache
  capacity?: integer
  cache: {
    // Total memory consumption by this cache
    total_size?: integer
    // Count of used elements stored in this cache
    items_count?: integer
    // Count of empty elements slots in this cache
    empty_count?: integer
    // Number of hits of queries, to store results in cache
    hit_count_limit?: integer
  }
  // Status of disk storage (true, if storage is enabled and writable)
  storage_ok?: boolean
  // More detailed info about storage status. May contain 'OK', 'DISABLED', 'FAILED' or last error description
  storage_status?: string
  // Filesystem path to namespace storage
  storage_path?: string
  // Disk space occupied by storage
  storage_size?: integer
}
```

### JoinCacheMemStats

```ts
{
  "description": "Join cache stats. Stores results of selects to right table by ON condition",
  "allOf": [
    {
      "$ref": "CacheMemStats"
    }
  ]
}
```

### QueryCacheMemStats

```ts
{
  "description": "Query cache stats. Stores results of SELECT COUNT(*) by Where conditions",
  "allOf": [
    {
      "$ref": "CacheMemStats"
    }
  ]
}
```

### IndexCacheMemStats

```ts
{
  "description": "Idset cache stats. Stores merged reverse index results of SELECT field IN(...) by IN(...) keys",
  "allOf": [
    {
      "$ref": "CacheMemStats"
    }
  ]
}
```

### CacheMemStats

```ts
{
  // Total memory consumption by this cache
  total_size?: integer
  // Count of used elements stored in this cache
  items_count?: integer
  // Count of empty elements slots in this cache
  empty_count?: integer
  // Number of hits of queries, to store results in cache
  hit_count_limit?: integer
}
```

### ReplicationStats

```ts
// State of namespace replication
{
  // Last Log Sequence Number (LSN) of applied namespace modification represented as single integer
  last_lsn?: integer
  // Last Log Sequence Number (LSN) of applied namespace record
  last_lsn_v2: {
    // Server ID of record source node
    server_id?: integer
    // Record ID (incremental counter)
    counter?: integer
  }
  // Namespace version, assigned on namespace creation
  ns_version: {
    // Server ID of creater node
    server_id?: integer
    // Version (incremental counter)
    counter?: integer
  }
  // Cluster operation status for the namespace
  clusterization_status: {
    // Server ID of the namespace's leader
    leader_id: integer
    // Namespace role in replication
    role: enum[none, cluster_replica, simple_replica]
    // False on a RAFT member when an external async source owns this namespace. Such namespaces are read-only for clients, including on the secondary leader. Ownership is tracked separately for each namespace.
    is_primary: boolean
    // Server ID of the external node replicating this namespace to the RAFT cluster. Omitted when the namespace is primary or the source is unknown.
    source_server_id?: integer
  }
  // Checksum of all records in namespace
  checksum?: integer
  // Write Ahead Log (WAL) records count
  wal_count?: integer
  // Total memory consumption of Write Ahead Log (WAL)
  wal_size?: integer
  // Current node ID
  server_id?: integer
  // Last update time
  updated_unix_nano?: integer
  // Items count in namespace
  data_count?: integer
  // Admissible replication token of the namespace
  admissible_token?: string
}
```

### DatabasePerfStats

```ts
{
  // Total count of documents, matched specified filters
  total_items?: integer
  items: {
    // Name of namespace
    name?: string
    // Performance statistics for update operations
    updates?: CommonPerfStats
    // Performance statistics for select operations
    selects?: CommonPerfStats
    // Performance statistics for transactions
    transactions: {
      // Total transactions count for this namespace
      total_count?: integer
      // Total namespace copy operations
      total_copy_count?: integer
      // Average steps count in transactions for this namespace
      avg_steps_count?: integer
      // Minimum steps count in transactions for this namespace
      min_steps_count?: integer
      // Maximum steps count in transactions for this namespace
      max_steps_count?: integer
      // Average transaction preparation time usec
      avg_prepare_time_us?: integer
      // Minimum transaction preparation time usec
      min_prepare_time_us?: integer
      // Maximum transaction preparation time usec
      max_prepare_time_us?: integer
      // Average transaction commit time usec
      avg_commit_time_us?: integer
      // Minimum transaction commit time usec
      min_commit_time_us?: integer
      // Maximum transaction commit time usec
      max_commit_time_us?: integer
      // Average namespace copy time usec
      avg_copy_time_us?: integer
      // Maximum namespace copy time usec
      min_copy_time_us?: integer
      // Minimum namespace copy time usec
      max_copy_time_us?: integer
    }
    // Performance of asynchronous storage flushes. A flush can write multiple batches.
    flushes: {
      // Number of flushes that wrote at least one batch
      total_count?: integer
      // Number of flushes in the last completed second
      last_sec_count?: integer
      // Average flush latency in microseconds
      total_avg_latency_us?: integer
      // Average flush latency in microseconds in the last completed second
      last_sec_avg_latency_us?: integer
      // Minimum flush latency in microseconds
      min_latency_us?: integer
      // Maximum flush latency in microseconds
      max_latency_us?: integer
      // Latency of the most recent flush in microseconds
      last_flush_latency_us?: integer
      // Total number of updates written to storage
      total_flushed_updates_count?: integer
      // Number of updates written in the last completed second
      last_sec_flushed_updates_count?: integer
      // Number of updates written by the most recent flush
      last_flushed_updates_count?: integer
    }
    // Performance statistics for specific LRU-cache instance
    join_cache: {
      // Queries total count
      total_queries?: integer
      // Cache hit rate (hits / total_queries)
      cache_hit_rate?: number
      // Determines if cache is currently in use. Usually it has 'false' value for uncommitted indexes
      is_active?: boolean
    }
    query_count_cache:LRUCachePerfStats
    indexes: {
      // Name of index
      name?: string
      updates:UpdatePerfStats
      selects:SelectPerfStats
      cleans: {
        // Total count of queries to this object
        total_queries_count?: integer
        // Average latency (execution time) for queries to this object
        total_avg_latency_us?: integer
        // Average waiting time for acquiring lock to this object
        total_avg_lock_time_us?: integer
        // Count of queries to this object, requested at last second
        last_sec_qps?: integer
        // Average latency (execution time) for queries to this object at last second
        last_sec_avg_latency_us?: integer
        // Average waiting time for acquiring lock to this object at last second
        last_sec_avg_lock_time_us?: integer
        // Standard deviation of latency values
        latency_stddev?: number
        // Minimal latency value
        min_latency_us?: integer
        // Maximum latency value
        max_latency_us?: integer
      }
      cache:LRUCachePerfStats
      upsert_embedder: {
        // Total number of calls to a specific embedder
        total_queries_count?: integer
        // Total number of requested vectors
        total_embed_documents_count?: integer
        // Number of calls to the embedder in the last second
        last_sec_qps?: integer
        // Number of embedded documents in the last second
        last_sec_dps?: integer
        // Total number of errors accessing the embedder
        total_errors_count?: integer
        // Number of errors in the last second
        last_second_errors_count?: integer
        // Current number of connections in use
        conn_in_use?: integer
        // Average number of connections used over the last second
        last_sec_avg_conn_in_use?: integer
        // Average overall autoembedding latency (over all time)
        total_avg_latency_us?: integer
        // Average autoembedding latency (over the last second)
        last_sec_avg_latency_us?: integer
        // Maximum total autoembedding latency (all time)
        max_latency_us?: integer
        // Minimum overall autoembedding latency (all time)
        min_latency_us?: integer
        // Average latency of waiting for a connection from the pool (over all time)
        total_avg_conn_await_latency_us?: integer
        // Average latency of waiting for a connection from the pool (over the last second)
        last_sec_avg_conn_await_latency_us?: integer
        // Average auto-embedding latency on cache miss (over all time)
        total_avg_embed_latency_us?: integer
        // Average auto-embedding latency for cache misses (last second)
        last_sec_avg_embed_latency_us?: integer
        // Maximum auto-embedding latency on cache miss (all time)
        max_embed_latency_us?: integer
        // Minimum auto-embedding latency on cache miss (all time)
        min_embed_latency_us?: integer
        // Average auto-embedding latency for cache hits (over all time)
        total_avg_cache_latency_us?: integer
        // Average auto-embedding latency for cache hits (last second)
        last_sec_avg_cache_latency_us?: integer
        // Maximum auto-embedding latency on a cache hit (all time)
        max_cache_latency_us?: integer
        // Minimum auto-embedding latency for a cache hit (all time)
        min_cache_latency_us?: integer
        // Total amount of data received from the embedding service over the network
        input_traffic_total_bytes?: integer
        // Total amount of data sent to the embedding service over the network
        output_traffic_total_bytes?: integer
        // Performance statistics for specific Embedder LRU-cache instance
        cache: {
          // Name. Identifier for linking settings
          cache_tag?: string
          // Queries total count
          total_queries?: integer
          // Cache hit rate (hits / total_queries)
          cache_hit_rate?: number
          // Determines if cache is currently in use. Usually it has 'false' value for uncommitted indexes
          is_active?: boolean
        }
      }
      query_embedder:EmbedderPerfStat
    }[]
  }[]
}
```

### NamespacePerfStats

```ts
{
  // Name of namespace
  name?: string
  // Performance statistics for update operations
  updates?: CommonPerfStats
  // Performance statistics for select operations
  selects?: CommonPerfStats
  // Performance statistics for transactions
  transactions: {
    // Total transactions count for this namespace
    total_count?: integer
    // Total namespace copy operations
    total_copy_count?: integer
    // Average steps count in transactions for this namespace
    avg_steps_count?: integer
    // Minimum steps count in transactions for this namespace
    min_steps_count?: integer
    // Maximum steps count in transactions for this namespace
    max_steps_count?: integer
    // Average transaction preparation time usec
    avg_prepare_time_us?: integer
    // Minimum transaction preparation time usec
    min_prepare_time_us?: integer
    // Maximum transaction preparation time usec
    max_prepare_time_us?: integer
    // Average transaction commit time usec
    avg_commit_time_us?: integer
    // Minimum transaction commit time usec
    min_commit_time_us?: integer
    // Maximum transaction commit time usec
    max_commit_time_us?: integer
    // Average namespace copy time usec
    avg_copy_time_us?: integer
    // Maximum namespace copy time usec
    min_copy_time_us?: integer
    // Minimum namespace copy time usec
    max_copy_time_us?: integer
  }
  // Performance of asynchronous storage flushes. A flush can write multiple batches.
  flushes: {
    // Number of flushes that wrote at least one batch
    total_count?: integer
    // Number of flushes in the last completed second
    last_sec_count?: integer
    // Average flush latency in microseconds
    total_avg_latency_us?: integer
    // Average flush latency in microseconds in the last completed second
    last_sec_avg_latency_us?: integer
    // Minimum flush latency in microseconds
    min_latency_us?: integer
    // Maximum flush latency in microseconds
    max_latency_us?: integer
    // Latency of the most recent flush in microseconds
    last_flush_latency_us?: integer
    // Total number of updates written to storage
    total_flushed_updates_count?: integer
    // Number of updates written in the last completed second
    last_sec_flushed_updates_count?: integer
    // Number of updates written by the most recent flush
    last_flushed_updates_count?: integer
  }
  // Performance statistics for specific LRU-cache instance
  join_cache: {
    // Queries total count
    total_queries?: integer
    // Cache hit rate (hits / total_queries)
    cache_hit_rate?: number
    // Determines if cache is currently in use. Usually it has 'false' value for uncommitted indexes
    is_active?: boolean
  }
  query_count_cache:LRUCachePerfStats
  indexes: {
    // Name of index
    name?: string
    updates:UpdatePerfStats
    selects:SelectPerfStats
    cleans: {
      // Total count of queries to this object
      total_queries_count?: integer
      // Average latency (execution time) for queries to this object
      total_avg_latency_us?: integer
      // Average waiting time for acquiring lock to this object
      total_avg_lock_time_us?: integer
      // Count of queries to this object, requested at last second
      last_sec_qps?: integer
      // Average latency (execution time) for queries to this object at last second
      last_sec_avg_latency_us?: integer
      // Average waiting time for acquiring lock to this object at last second
      last_sec_avg_lock_time_us?: integer
      // Standard deviation of latency values
      latency_stddev?: number
      // Minimal latency value
      min_latency_us?: integer
      // Maximum latency value
      max_latency_us?: integer
    }
    cache:LRUCachePerfStats
    upsert_embedder: {
      // Total number of calls to a specific embedder
      total_queries_count?: integer
      // Total number of requested vectors
      total_embed_documents_count?: integer
      // Number of calls to the embedder in the last second
      last_sec_qps?: integer
      // Number of embedded documents in the last second
      last_sec_dps?: integer
      // Total number of errors accessing the embedder
      total_errors_count?: integer
      // Number of errors in the last second
      last_second_errors_count?: integer
      // Current number of connections in use
      conn_in_use?: integer
      // Average number of connections used over the last second
      last_sec_avg_conn_in_use?: integer
      // Average overall autoembedding latency (over all time)
      total_avg_latency_us?: integer
      // Average autoembedding latency (over the last second)
      last_sec_avg_latency_us?: integer
      // Maximum total autoembedding latency (all time)
      max_latency_us?: integer
      // Minimum overall autoembedding latency (all time)
      min_latency_us?: integer
      // Average latency of waiting for a connection from the pool (over all time)
      total_avg_conn_await_latency_us?: integer
      // Average latency of waiting for a connection from the pool (over the last second)
      last_sec_avg_conn_await_latency_us?: integer
      // Average auto-embedding latency on cache miss (over all time)
      total_avg_embed_latency_us?: integer
      // Average auto-embedding latency for cache misses (last second)
      last_sec_avg_embed_latency_us?: integer
      // Maximum auto-embedding latency on cache miss (all time)
      max_embed_latency_us?: integer
      // Minimum auto-embedding latency on cache miss (all time)
      min_embed_latency_us?: integer
      // Average auto-embedding latency for cache hits (over all time)
      total_avg_cache_latency_us?: integer
      // Average auto-embedding latency for cache hits (last second)
      last_sec_avg_cache_latency_us?: integer
      // Maximum auto-embedding latency on a cache hit (all time)
      max_cache_latency_us?: integer
      // Minimum auto-embedding latency for a cache hit (all time)
      min_cache_latency_us?: integer
      // Total amount of data received from the embedding service over the network
      input_traffic_total_bytes?: integer
      // Total amount of data sent to the embedding service over the network
      output_traffic_total_bytes?: integer
      // Performance statistics for specific Embedder LRU-cache instance
      cache: {
        // Name. Identifier for linking settings
        cache_tag?: string
        // Queries total count
        total_queries?: integer
        // Cache hit rate (hits / total_queries)
        cache_hit_rate?: number
        // Determines if cache is currently in use. Usually it has 'false' value for uncommitted indexes
        is_active?: boolean
      }
    }
    query_embedder:EmbedderPerfStat
  }[]
}
```

### FlushPerfStats

```ts
// Performance of asynchronous storage flushes. A flush can write multiple batches.
{
  // Number of flushes that wrote at least one batch
  total_count?: integer
  // Number of flushes in the last completed second
  last_sec_count?: integer
  // Average flush latency in microseconds
  total_avg_latency_us?: integer
  // Average flush latency in microseconds in the last completed second
  last_sec_avg_latency_us?: integer
  // Minimum flush latency in microseconds
  min_latency_us?: integer
  // Maximum flush latency in microseconds
  max_latency_us?: integer
  // Latency of the most recent flush in microseconds
  last_flush_latency_us?: integer
  // Total number of updates written to storage
  total_flushed_updates_count?: integer
  // Number of updates written in the last completed second
  last_sec_flushed_updates_count?: integer
  // Number of updates written by the most recent flush
  last_flushed_updates_count?: integer
}
```

### CommonPerfStats

```ts
{
  // Total count of queries to this object
  total_queries_count?: integer
  // Average latency (execution time) for queries to this object
  total_avg_latency_us?: integer
  // Average waiting time for acquiring lock to this object
  total_avg_lock_time_us?: integer
  // Count of queries to this object, requested at last second
  last_sec_qps?: integer
  // Average latency (execution time) for queries to this object at last second
  last_sec_avg_latency_us?: integer
  // Average waiting time for acquiring lock to this object at last second
  last_sec_avg_lock_time_us?: integer
  // Standard deviation of latency values
  latency_stddev?: number
  // Minimal latency value
  min_latency_us?: integer
  // Maximum latency value
  max_latency_us?: integer
}
```

### UpdatePerfStats

```ts
{
  "description": "Performance statistics for update operations",
  "allOf": [
    {
      "$ref": "CommonPerfStats"
    }
  ]
}
```

### SelectPerfStats

```ts
{
  "description": "Performance statistics for select operations",
  "allOf": [
    {
      "$ref": "CommonPerfStats"
    }
  ]
}
```

### TransactionsPerfStats

```ts
// Performance statistics for transactions
{
  // Total transactions count for this namespace
  total_count?: integer
  // Total namespace copy operations
  total_copy_count?: integer
  // Average steps count in transactions for this namespace
  avg_steps_count?: integer
  // Minimum steps count in transactions for this namespace
  min_steps_count?: integer
  // Maximum steps count in transactions for this namespace
  max_steps_count?: integer
  // Average transaction preparation time usec
  avg_prepare_time_us?: integer
  // Minimum transaction preparation time usec
  min_prepare_time_us?: integer
  // Maximum transaction preparation time usec
  max_prepare_time_us?: integer
  // Average transaction commit time usec
  avg_commit_time_us?: integer
  // Minimum transaction commit time usec
  min_commit_time_us?: integer
  // Maximum transaction commit time usec
  max_commit_time_us?: integer
  // Average namespace copy time usec
  avg_copy_time_us?: integer
  // Maximum namespace copy time usec
  min_copy_time_us?: integer
  // Minimum namespace copy time usec
  max_copy_time_us?: integer
}
```

### QueriesPerfStats

```ts
{
  // Total count of documents, matched specified filters
  total_items?: integer
  // Performance statistics per each query
  items?: CommonPerfStats & {
     // normalized SQL representation of query
     query?: string
     // not normalized SQL representation of longest query
     longest_query?: string
   }[]
}
```

### QueryPerfStats

```ts
{
  "description": "Performance statistics per each query",
  "allOf": [
    {
      "$ref": "CommonPerfStats"
    },
    {
      "type": "object",
      "properties": {
        "query": {
          "type": "string",
          "description": "normalized SQL representation of query"
        },
        "longest_query": {
          "type": "string",
          "description": "not normalized SQL representation of longest query"
        }
      }
    }
  ]
}
```

### LRUCachePerfStats

```ts
// Performance statistics for specific LRU-cache instance
{
  // Queries total count
  total_queries?: integer
  // Cache hit rate (hits / total_queries)
  cache_hit_rate?: number
  // Determines if cache is currently in use. Usually it has 'false' value for uncommitted indexes
  is_active?: boolean
}
```

### EmbedderCachePerfStat

```ts
// Performance statistics for specific Embedder LRU-cache instance
{
  // Name. Identifier for linking settings
  cache_tag?: string
  // Queries total count
  total_queries?: integer
  // Cache hit rate (hits / total_queries)
  cache_hit_rate?: number
  // Determines if cache is currently in use. Usually it has 'false' value for uncommitted indexes
  is_active?: boolean
}
```

### EmbedderPerfStat

```ts
{
  // Total number of calls to a specific embedder
  total_queries_count?: integer
  // Total number of requested vectors
  total_embed_documents_count?: integer
  // Number of calls to the embedder in the last second
  last_sec_qps?: integer
  // Number of embedded documents in the last second
  last_sec_dps?: integer
  // Total number of errors accessing the embedder
  total_errors_count?: integer
  // Number of errors in the last second
  last_second_errors_count?: integer
  // Current number of connections in use
  conn_in_use?: integer
  // Average number of connections used over the last second
  last_sec_avg_conn_in_use?: integer
  // Average overall autoembedding latency (over all time)
  total_avg_latency_us?: integer
  // Average autoembedding latency (over the last second)
  last_sec_avg_latency_us?: integer
  // Maximum total autoembedding latency (all time)
  max_latency_us?: integer
  // Minimum overall autoembedding latency (all time)
  min_latency_us?: integer
  // Average latency of waiting for a connection from the pool (over all time)
  total_avg_conn_await_latency_us?: integer
  // Average latency of waiting for a connection from the pool (over the last second)
  last_sec_avg_conn_await_latency_us?: integer
  // Average auto-embedding latency on cache miss (over all time)
  total_avg_embed_latency_us?: integer
  // Average auto-embedding latency for cache misses (last second)
  last_sec_avg_embed_latency_us?: integer
  // Maximum auto-embedding latency on cache miss (all time)
  max_embed_latency_us?: integer
  // Minimum auto-embedding latency on cache miss (all time)
  min_embed_latency_us?: integer
  // Average auto-embedding latency for cache hits (over all time)
  total_avg_cache_latency_us?: integer
  // Average auto-embedding latency for cache hits (last second)
  last_sec_avg_cache_latency_us?: integer
  // Maximum auto-embedding latency on a cache hit (all time)
  max_cache_latency_us?: integer
  // Minimum auto-embedding latency for a cache hit (all time)
  min_cache_latency_us?: integer
  // Total amount of data received from the embedding service over the network
  input_traffic_total_bytes?: integer
  // Total amount of data sent to the embedding service over the network
  output_traffic_total_bytes?: integer
  // Performance statistics for specific Embedder LRU-cache instance
  cache: {
    // Name. Identifier for linking settings
    cache_tag?: string
    // Queries total count
    total_queries?: integer
    // Cache hit rate (hits / total_queries)
    cache_hit_rate?: number
    // Determines if cache is currently in use. Usually it has 'false' value for uncommitted indexes
    is_active?: boolean
  }
}
```

### SystemConfigItems

```ts
{
  items: {
    type: enum[profiling, namespaces, replication, async_replication, embedders, action] //default: profiling
    profiling: {
      // Enables tracking activity statistics
      activitystats?: boolean
      // Enables tracking memory statistics
      memstats?: boolean //default: true
      // Enables tracking overall performance statistics
      perfstats?: boolean
      // Enables record queries performance statistics
      queriesperfstats?: boolean
      // Minimum query execution time to be recorded in #queriesperfstats namespace
      queries_threshold_us?: integer
      // Parameters for logging long queries and transactions
      long_queries_logging: {
        select: {
          // Threshold value for logging SELECT queries, if -1 logging is disabled
          threshold_us?: integer
          // Output the query in a normalized form
          normalized?: boolean
        }
        update_delete: {
          // Threshold value for logging UPDATE and DELETE queries, if -1 logging is disabled
          threshold_us?: integer
          // Output the query in a normalized form
          normalized?: boolean
        }
        transaction: {
          // Threshold value for total transaction commit time, if -1 logging is disabled
          threshold_us?: integer
          // Threshold value for the average step duration time in a transaction, if -1 logging is disabled
          avg_step_threshold_us?: integer
        }
      }
    }
    namespaces: {
      // Name of namespace, or `*` for setting to all namespaces
      namespace?: string
      // Log level of queries core logger
      log_level?: enum[none, error, warning, info, trace]
      // Join cache mode
      join_cache_mode?: enum[aggressive, on, off] //default: off
      // Enable namespace copying for transaction with steps count greater than this value (if copy_politics_multiplier also allows this)
      start_copy_policy_tx_size?: integer //default: 10000
      // Disables copy policy if namespace size is greater than copy_policy_multiplier * start_copy_policy_tx_size
      copy_policy_multiplier?: integer //default: 5
      // Force namespace copying for transaction with steps count greater than this value
      tx_size_to_always_copy?: integer //default: 100000
      // Count of threads, that will be created during transaction's commit to insert data into multithread ANN-indexes
      tx_vec_insertion_threads?: integer //default: 4
      // Timeout before background indexes optimization start after last update. 0 - disable optimizations
      optimization_timeout_ms?: integer //default: 800
      // Maximum number of background threads of sort indexes optimization. 0 - disable sort optimizations
      optimization_sort_workers?: integer //default: 4
      // Timeout before background fulltext postings cleanup start after last update. Independent from optimization_timeout_ms / optimization_sort_workers. 0 - disable cleanup
      ft_cleanup_timeout_ms?: integer //default: 50
      // Maximum WAL size for this namespace (maximum count of WAL records)
      wal_size?: integer //default: 4000000
      // Maximum preselect size for optimization of inner join by insertion of filters. If max_preselect_size is 0, then only max_preselect_part will be used. If max_preselect_size is 0 and max_preselect_part is 0, optimization with preselect will not be applied. If max_preselect_size is 0 and max_preselect_part is 1.0, then the optimization will always be applied
      max_preselect_size?: integer //default: 1000
      // Maximum preselect part of namespace's items for optimization of inner join by insertion of filters. If max_preselect_part is 0, then only max_preselect_size will be used. If max_preselect_size is 0 and max_preselect_part is 0, optimization with preselect will not be applied. If max_preselect_size is 0 and max_preselect_part is 1.0, then the optimization will always be applied
      max_preselect_part?: number //default: 0.1
      // Minimum preselect size for optimization of inner join by insertion of filters. Min_preselect_size will be used as preselect limit if (max_preselect_part * ns.size) is less than this value
      min_preselect_size?: integer //default: 1000
      // Maximum number of IdSet iterations of namespace preliminary result size for optimization
      max_iterations_idset_preresult?: integer //default: 20000
      // Enables 'simple counting mode' for index updates tracker. This will increase index optimization time, however may reduce insertion time
      index_updates_counting_mode?: boolean
      // Enables synchronous storage flush inside write-calls, if async updates count is more than sync_storage_flush_limit. 0 - disables synchronous storage flush, in this case storage will be flushed in background thread only
      sync_storage_flush_limit?: integer //default: 20000
      // Maximum estimated size of an async storage chunk in bytes. A larger operation gets its own chunk. Zero keeps only the 11000-operation limit. This setting takes effect on the next operation and does not trigger a synchronous flush or change buffer recycling.
      storage_flush_chunk_size_bytes?: integer //default: 0
      // Delay between last and namespace update background ANN-indexes storage cache creation. Storage cache is required for ANN-indexes for faster startup. 0 - disables background cache creation (cache will still be created on the database shutdown)
      ann_storage_cache_build_timeout_ms?: integer //default: 5000
      // Strict mode for queries. Adds additional check for fields('names')/indexes('indexes') existence in sorting and filtering conditions
      strict_mode?: enum[none, names, indexes] //default: names
      cache: {
        // Max size of the index IdSets cache in bytes (per index). Each index has it's own independent cache. This cache is used in any selections to store resulting sets of internal document IDs (it does not stores documents' content itself)
        index_idset_cache_size?: integer //default: 134217728
        // Default 'hits to cache' for index IdSets caches. This value determines how many requests required to put results into cache. For example with value of 2: first request will be executed without caching, second request will generate cache entry and put results into the cache and third request will get cached results. This value may be automatically increased if cache is invalidation too fast
        index_idset_hits_to_cache?: integer //default: 2
        // Max size of the fulltext indexes IdSets cache in bytes (per index). Each fulltext index has it's own independent cache. This cache is used in any selections to store resulting sets of internal document IDs, FT ranks and highlighted areas (it does not stores documents' content itself)
        ft_index_cache_size?: integer //default: 134217728
        // Default 'hits to cache' for fulltext index IdSets caches. This value determines how many requests required to put results into cache. For example with value of 2: first request will be executed without caching, second request will generate cache entry and put results into the cache and third request will get cached results. This value may be automatically increased if cache is invalidation too fast
        ft_index_hits_to_cache?: integer //default: 2
        // Max size of the index IdSets cache in bytes for each namespace. This cache will be enabled only if 'join_cache_mode' property is not 'off'. It stores resulting IDs, serialized JOINed queries and any other 'preselect' information for the JOIN queries (when target namespace is right namespace of the JOIN)
        joins_preselect_cache_size?: integer //default: 134217728
        // Default 'hits to cache' for joins preselect cache of the current namespace. This value determines how many requests required to put results into cache. For example with value of 2: first request will be executed without caching, second request will generate cache entry and put results into the cache and third request will get cached results. This value may be automatically increased if cache is invalidation too fast
        joins_preselect_hit_to_cache?: integer //default: 2
        // Max size of the cache for COUNT_CACHED() aggregation in bytes for each namespace. This cache stores resulting COUNTs and serialized queries for the COUNT_CACHED() aggregations
        query_count_cache_size?: integer //default: 134217728
        // Default 'hits to cache' for COUNT_CACHED() aggregation of the current namespace. This value determines how many requests required to put results into cache. For example with value of 2: first request will be executed without caching, second request will generate cache entry and put results into the cache and third request will get cached results. This value may be automatically increased if cache is invalidation too fast
        query_count_hit_to_cache?: integer //default: 2
      }
    }[]
    replication: {
      // Node ID used in replication. Prefer a distinct ID for every node in the replication setup. IDs must be unique within each RAFT cluster.
      server_id?: integer
      // All nodes connected by asynchronous or RAFT replication must use the same cluster ID.
      cluster_id?: integer //default: 2
      admissible_replication_tokens: {
        token?: string
        namespaces?: string[]
      }[]
    }
    // Outgoing async replication settings. In a multi-node RAFT cluster the elected leader distributes all settings except the local `role`.
    async_replication: {
      // Local role for asynchronous replication. When the replicator starts, `leader` clears the replica role of local namespaces outside the RAFT configuration. With `follower` or `none`, local namespaces keep their roles. A standalone node or the elected RAFT leader can send updates with any of these settings. To stop outgoing replication, set `nodes` to `[]`.
      role?: enum[none, follower, leader]
      // Application name, used by replicator as a login tag
      app_name?: string
      // Node response timeout for online-replication (seconds)
      online_updates_timeout_sec?: integer
      // Network timeout for communication with followers (for force and wal synchronization), in seconds
      sync_timeout_sec?: integer
      // Delay in milliseconds before the next synchronization attempt after an error.
      retry_sync_interval_msec?: integer //default: 20000
      // Number of data replication threads
      sync_threads?: integer
      // Max number of concurrent force/wal sync's per thread
      syncs_per_thread?: integer
      // Number of coroutines for updates batching (per replica). Higher value here may help to reduce networks triparound await time, but will require more RAM
      batching_routines_count?: integer
      // Delay between write operation and replication. Larger values here will lead to higher replication latency and buffering, but also will provide more effective network batching and CPU utilization
      online_updates_delay_msec?: integer
      // Enable network traffic compression
      enable_compression?: boolean
      // Maximum number of WAL records, which will be copied after force-sync
      max_wal_depth_on_force_sync?: integer
      // force resync on logic error conditions
      force_sync_on_logic_error?: boolean
      // force resync on wrong data hash conditions
      force_sync_on_wrong_data_hash?: boolean
      // Replication log level on replicator's startup
      log_level?: enum[none, error, warning, info, trace]
      namespaces?: string[]
      // Token of the current node that it sends to the follower for verification
      self_replication_token?: string
      nodes: {
        // DSN of a single target node. Set exactly one of `dsn` and `dsns`. Both accept `cproto://` and `cprotos://`.
        dsn?: string
        dsns?: string[]
        namespaces?: string[]
      }[]
    }
    caches: {
      // Name. Identifier for linking settings. Special value '*' is supported (applies to all)
      cache_tag?: string
      // Maximum size of the embedding results cache in items. This cache will only be enabled if the 'max_cache_items' property is not 'off' (value 0). It stores the results of the embedding calculation
      max_cache_items?: integer //default: 1000000
      // Default 'hits to cache' for embedding calculation cache. This value determines how many requests required to put results into cache. For example with value of 2: first request will be executed without caching, second request will generate cache entry and put results into the cache and third request will get cached results. 0 and 1 mean - when value added goes straight to the cache
      hit_to_cache?: integer //default: 1
    }[]
    // To run a command, upsert a `#config` item with `type` set to `action`. Put the command name and its parameters in the `action` object.
    action?: RestartReplicationAction | ResetReplicationRoleAction | SynchronizeReplicationRolesAction | ApplyAsyncReplicationConfigAction | SetLeaderNodeAction | SetLogLevelAction | ApplyShardingConfigAction | DropAnnStorageCacheAction | RebuildIvfIndexAction | CreateEmbeddingsAction | ClearEmbeddersCacheAction
  }[]
}
```

### SystemConfigItem

```ts
{
  type: enum[profiling, namespaces, replication, async_replication, embedders, action] //default: profiling
  profiling: {
    // Enables tracking activity statistics
    activitystats?: boolean
    // Enables tracking memory statistics
    memstats?: boolean //default: true
    // Enables tracking overall performance statistics
    perfstats?: boolean
    // Enables record queries performance statistics
    queriesperfstats?: boolean
    // Minimum query execution time to be recorded in #queriesperfstats namespace
    queries_threshold_us?: integer
    // Parameters for logging long queries and transactions
    long_queries_logging: {
      select: {
        // Threshold value for logging SELECT queries, if -1 logging is disabled
        threshold_us?: integer
        // Output the query in a normalized form
        normalized?: boolean
      }
      update_delete: {
        // Threshold value for logging UPDATE and DELETE queries, if -1 logging is disabled
        threshold_us?: integer
        // Output the query in a normalized form
        normalized?: boolean
      }
      transaction: {
        // Threshold value for total transaction commit time, if -1 logging is disabled
        threshold_us?: integer
        // Threshold value for the average step duration time in a transaction, if -1 logging is disabled
        avg_step_threshold_us?: integer
      }
    }
  }
  namespaces: {
    // Name of namespace, or `*` for setting to all namespaces
    namespace?: string
    // Log level of queries core logger
    log_level?: enum[none, error, warning, info, trace]
    // Join cache mode
    join_cache_mode?: enum[aggressive, on, off] //default: off
    // Enable namespace copying for transaction with steps count greater than this value (if copy_politics_multiplier also allows this)
    start_copy_policy_tx_size?: integer //default: 10000
    // Disables copy policy if namespace size is greater than copy_policy_multiplier * start_copy_policy_tx_size
    copy_policy_multiplier?: integer //default: 5
    // Force namespace copying for transaction with steps count greater than this value
    tx_size_to_always_copy?: integer //default: 100000
    // Count of threads, that will be created during transaction's commit to insert data into multithread ANN-indexes
    tx_vec_insertion_threads?: integer //default: 4
    // Timeout before background indexes optimization start after last update. 0 - disable optimizations
    optimization_timeout_ms?: integer //default: 800
    // Maximum number of background threads of sort indexes optimization. 0 - disable sort optimizations
    optimization_sort_workers?: integer //default: 4
    // Timeout before background fulltext postings cleanup start after last update. Independent from optimization_timeout_ms / optimization_sort_workers. 0 - disable cleanup
    ft_cleanup_timeout_ms?: integer //default: 50
    // Maximum WAL size for this namespace (maximum count of WAL records)
    wal_size?: integer //default: 4000000
    // Maximum preselect size for optimization of inner join by insertion of filters. If max_preselect_size is 0, then only max_preselect_part will be used. If max_preselect_size is 0 and max_preselect_part is 0, optimization with preselect will not be applied. If max_preselect_size is 0 and max_preselect_part is 1.0, then the optimization will always be applied
    max_preselect_size?: integer //default: 1000
    // Maximum preselect part of namespace's items for optimization of inner join by insertion of filters. If max_preselect_part is 0, then only max_preselect_size will be used. If max_preselect_size is 0 and max_preselect_part is 0, optimization with preselect will not be applied. If max_preselect_size is 0 and max_preselect_part is 1.0, then the optimization will always be applied
    max_preselect_part?: number //default: 0.1
    // Minimum preselect size for optimization of inner join by insertion of filters. Min_preselect_size will be used as preselect limit if (max_preselect_part * ns.size) is less than this value
    min_preselect_size?: integer //default: 1000
    // Maximum number of IdSet iterations of namespace preliminary result size for optimization
    max_iterations_idset_preresult?: integer //default: 20000
    // Enables 'simple counting mode' for index updates tracker. This will increase index optimization time, however may reduce insertion time
    index_updates_counting_mode?: boolean
    // Enables synchronous storage flush inside write-calls, if async updates count is more than sync_storage_flush_limit. 0 - disables synchronous storage flush, in this case storage will be flushed in background thread only
    sync_storage_flush_limit?: integer //default: 20000
    // Maximum estimated size of an async storage chunk in bytes. A larger operation gets its own chunk. Zero keeps only the 11000-operation limit. This setting takes effect on the next operation and does not trigger a synchronous flush or change buffer recycling.
    storage_flush_chunk_size_bytes?: integer //default: 0
    // Delay between last and namespace update background ANN-indexes storage cache creation. Storage cache is required for ANN-indexes for faster startup. 0 - disables background cache creation (cache will still be created on the database shutdown)
    ann_storage_cache_build_timeout_ms?: integer //default: 5000
    // Strict mode for queries. Adds additional check for fields('names')/indexes('indexes') existence in sorting and filtering conditions
    strict_mode?: enum[none, names, indexes] //default: names
    cache: {
      // Max size of the index IdSets cache in bytes (per index). Each index has it's own independent cache. This cache is used in any selections to store resulting sets of internal document IDs (it does not stores documents' content itself)
      index_idset_cache_size?: integer //default: 134217728
      // Default 'hits to cache' for index IdSets caches. This value determines how many requests required to put results into cache. For example with value of 2: first request will be executed without caching, second request will generate cache entry and put results into the cache and third request will get cached results. This value may be automatically increased if cache is invalidation too fast
      index_idset_hits_to_cache?: integer //default: 2
      // Max size of the fulltext indexes IdSets cache in bytes (per index). Each fulltext index has it's own independent cache. This cache is used in any selections to store resulting sets of internal document IDs, FT ranks and highlighted areas (it does not stores documents' content itself)
      ft_index_cache_size?: integer //default: 134217728
      // Default 'hits to cache' for fulltext index IdSets caches. This value determines how many requests required to put results into cache. For example with value of 2: first request will be executed without caching, second request will generate cache entry and put results into the cache and third request will get cached results. This value may be automatically increased if cache is invalidation too fast
      ft_index_hits_to_cache?: integer //default: 2
      // Max size of the index IdSets cache in bytes for each namespace. This cache will be enabled only if 'join_cache_mode' property is not 'off'. It stores resulting IDs, serialized JOINed queries and any other 'preselect' information for the JOIN queries (when target namespace is right namespace of the JOIN)
      joins_preselect_cache_size?: integer //default: 134217728
      // Default 'hits to cache' for joins preselect cache of the current namespace. This value determines how many requests required to put results into cache. For example with value of 2: first request will be executed without caching, second request will generate cache entry and put results into the cache and third request will get cached results. This value may be automatically increased if cache is invalidation too fast
      joins_preselect_hit_to_cache?: integer //default: 2
      // Max size of the cache for COUNT_CACHED() aggregation in bytes for each namespace. This cache stores resulting COUNTs and serialized queries for the COUNT_CACHED() aggregations
      query_count_cache_size?: integer //default: 134217728
      // Default 'hits to cache' for COUNT_CACHED() aggregation of the current namespace. This value determines how many requests required to put results into cache. For example with value of 2: first request will be executed without caching, second request will generate cache entry and put results into the cache and third request will get cached results. This value may be automatically increased if cache is invalidation too fast
      query_count_hit_to_cache?: integer //default: 2
    }
  }[]
  replication: {
    // Node ID used in replication. Prefer a distinct ID for every node in the replication setup. IDs must be unique within each RAFT cluster.
    server_id?: integer
    // All nodes connected by asynchronous or RAFT replication must use the same cluster ID.
    cluster_id?: integer //default: 2
    admissible_replication_tokens: {
      token?: string
      namespaces?: string[]
    }[]
  }
  // Outgoing async replication settings. In a multi-node RAFT cluster the elected leader distributes all settings except the local `role`.
  async_replication: {
    // Local role for asynchronous replication. When the replicator starts, `leader` clears the replica role of local namespaces outside the RAFT configuration. With `follower` or `none`, local namespaces keep their roles. A standalone node or the elected RAFT leader can send updates with any of these settings. To stop outgoing replication, set `nodes` to `[]`.
    role?: enum[none, follower, leader]
    // Application name, used by replicator as a login tag
    app_name?: string
    // Node response timeout for online-replication (seconds)
    online_updates_timeout_sec?: integer
    // Network timeout for communication with followers (for force and wal synchronization), in seconds
    sync_timeout_sec?: integer
    // Delay in milliseconds before the next synchronization attempt after an error.
    retry_sync_interval_msec?: integer //default: 20000
    // Number of data replication threads
    sync_threads?: integer
    // Max number of concurrent force/wal sync's per thread
    syncs_per_thread?: integer
    // Number of coroutines for updates batching (per replica). Higher value here may help to reduce networks triparound await time, but will require more RAM
    batching_routines_count?: integer
    // Delay between write operation and replication. Larger values here will lead to higher replication latency and buffering, but also will provide more effective network batching and CPU utilization
    online_updates_delay_msec?: integer
    // Enable network traffic compression
    enable_compression?: boolean
    // Maximum number of WAL records, which will be copied after force-sync
    max_wal_depth_on_force_sync?: integer
    // force resync on logic error conditions
    force_sync_on_logic_error?: boolean
    // force resync on wrong data hash conditions
    force_sync_on_wrong_data_hash?: boolean
    // Replication log level on replicator's startup
    log_level?: enum[none, error, warning, info, trace]
    namespaces?: string[]
    // Token of the current node that it sends to the follower for verification
    self_replication_token?: string
    nodes: {
      // DSN of a single target node. Set exactly one of `dsn` and `dsns`. Both accept `cproto://` and `cprotos://`.
      dsn?: string
      dsns?: string[]
      namespaces?: string[]
    }[]
  }
  caches: {
    // Name. Identifier for linking settings. Special value '*' is supported (applies to all)
    cache_tag?: string
    // Maximum size of the embedding results cache in items. This cache will only be enabled if the 'max_cache_items' property is not 'off' (value 0). It stores the results of the embedding calculation
    max_cache_items?: integer //default: 1000000
    // Default 'hits to cache' for embedding calculation cache. This value determines how many requests required to put results into cache. For example with value of 2: first request will be executed without caching, second request will generate cache entry and put results into the cache and third request will get cached results. 0 and 1 mean - when value added goes straight to the cache
    hit_to_cache?: integer //default: 1
  }[]
  // To run a command, upsert a `#config` item with `type` set to `action`. Put the command name and its parameters in the `action` object.
  action?: RestartReplicationAction | ResetReplicationRoleAction | SynchronizeReplicationRolesAction | ApplyAsyncReplicationConfigAction | SetLeaderNodeAction | SetLogLevelAction | ApplyShardingConfigAction | DropAnnStorageCacheAction | RebuildIvfIndexAction | CreateEmbeddingsAction | ClearEmbeddersCacheAction
}
```

### ProfilingConfig

```ts
{
  // Enables tracking activity statistics
  activitystats?: boolean
  // Enables tracking memory statistics
  memstats?: boolean //default: true
  // Enables tracking overall performance statistics
  perfstats?: boolean
  // Enables record queries performance statistics
  queriesperfstats?: boolean
  // Minimum query execution time to be recorded in #queriesperfstats namespace
  queries_threshold_us?: integer
  // Parameters for logging long queries and transactions
  long_queries_logging: {
    select: {
      // Threshold value for logging SELECT queries, if -1 logging is disabled
      threshold_us?: integer
      // Output the query in a normalized form
      normalized?: boolean
    }
    update_delete: {
      // Threshold value for logging UPDATE and DELETE queries, if -1 logging is disabled
      threshold_us?: integer
      // Output the query in a normalized form
      normalized?: boolean
    }
    transaction: {
      // Threshold value for total transaction commit time, if -1 logging is disabled
      threshold_us?: integer
      // Threshold value for the average step duration time in a transaction, if -1 logging is disabled
      avg_step_threshold_us?: integer
    }
  }
}
```

### LongQueriesLogging

```ts
// Parameters for logging long queries and transactions
{
  select: {
    // Threshold value for logging SELECT queries, if -1 logging is disabled
    threshold_us?: integer
    // Output the query in a normalized form
    normalized?: boolean
  }
  update_delete: {
    // Threshold value for logging UPDATE and DELETE queries, if -1 logging is disabled
    threshold_us?: integer
    // Output the query in a normalized form
    normalized?: boolean
  }
  transaction: {
    // Threshold value for total transaction commit time, if -1 logging is disabled
    threshold_us?: integer
    // Threshold value for the average step duration time in a transaction, if -1 logging is disabled
    avg_step_threshold_us?: integer
  }
}
```

### SelectLogging

```ts
{
  // Threshold value for logging SELECT queries, if -1 logging is disabled
  threshold_us?: integer
  // Output the query in a normalized form
  normalized?: boolean
}
```

### UpdateDeleteLogging

```ts
{
  // Threshold value for logging UPDATE and DELETE queries, if -1 logging is disabled
  threshold_us?: integer
  // Output the query in a normalized form
  normalized?: boolean
}
```

### TransactionLogging

```ts
{
  // Threshold value for total transaction commit time, if -1 logging is disabled
  threshold_us?: integer
  // Threshold value for the average step duration time in a transaction, if -1 logging is disabled
  avg_step_threshold_us?: integer
}
```

### NamespacesConfig

```ts
{
  // Name of namespace, or `*` for setting to all namespaces
  namespace?: string
  // Log level of queries core logger
  log_level?: enum[none, error, warning, info, trace]
  // Join cache mode
  join_cache_mode?: enum[aggressive, on, off] //default: off
  // Enable namespace copying for transaction with steps count greater than this value (if copy_politics_multiplier also allows this)
  start_copy_policy_tx_size?: integer //default: 10000
  // Disables copy policy if namespace size is greater than copy_policy_multiplier * start_copy_policy_tx_size
  copy_policy_multiplier?: integer //default: 5
  // Force namespace copying for transaction with steps count greater than this value
  tx_size_to_always_copy?: integer //default: 100000
  // Count of threads, that will be created during transaction's commit to insert data into multithread ANN-indexes
  tx_vec_insertion_threads?: integer //default: 4
  // Timeout before background indexes optimization start after last update. 0 - disable optimizations
  optimization_timeout_ms?: integer //default: 800
  // Maximum number of background threads of sort indexes optimization. 0 - disable sort optimizations
  optimization_sort_workers?: integer //default: 4
  // Timeout before background fulltext postings cleanup start after last update. Independent from optimization_timeout_ms / optimization_sort_workers. 0 - disable cleanup
  ft_cleanup_timeout_ms?: integer //default: 50
  // Maximum WAL size for this namespace (maximum count of WAL records)
  wal_size?: integer //default: 4000000
  // Maximum preselect size for optimization of inner join by insertion of filters. If max_preselect_size is 0, then only max_preselect_part will be used. If max_preselect_size is 0 and max_preselect_part is 0, optimization with preselect will not be applied. If max_preselect_size is 0 and max_preselect_part is 1.0, then the optimization will always be applied
  max_preselect_size?: integer //default: 1000
  // Maximum preselect part of namespace's items for optimization of inner join by insertion of filters. If max_preselect_part is 0, then only max_preselect_size will be used. If max_preselect_size is 0 and max_preselect_part is 0, optimization with preselect will not be applied. If max_preselect_size is 0 and max_preselect_part is 1.0, then the optimization will always be applied
  max_preselect_part?: number //default: 0.1
  // Minimum preselect size for optimization of inner join by insertion of filters. Min_preselect_size will be used as preselect limit if (max_preselect_part * ns.size) is less than this value
  min_preselect_size?: integer //default: 1000
  // Maximum number of IdSet iterations of namespace preliminary result size for optimization
  max_iterations_idset_preresult?: integer //default: 20000
  // Enables 'simple counting mode' for index updates tracker. This will increase index optimization time, however may reduce insertion time
  index_updates_counting_mode?: boolean
  // Enables synchronous storage flush inside write-calls, if async updates count is more than sync_storage_flush_limit. 0 - disables synchronous storage flush, in this case storage will be flushed in background thread only
  sync_storage_flush_limit?: integer //default: 20000
  // Maximum estimated size of an async storage chunk in bytes. A larger operation gets its own chunk. Zero keeps only the 11000-operation limit. This setting takes effect on the next operation and does not trigger a synchronous flush or change buffer recycling.
  storage_flush_chunk_size_bytes?: integer //default: 0
  // Delay between last and namespace update background ANN-indexes storage cache creation. Storage cache is required for ANN-indexes for faster startup. 0 - disables background cache creation (cache will still be created on the database shutdown)
  ann_storage_cache_build_timeout_ms?: integer //default: 5000
  // Strict mode for queries. Adds additional check for fields('names')/indexes('indexes') existence in sorting and filtering conditions
  strict_mode?: enum[none, names, indexes] //default: names
  cache: {
    // Max size of the index IdSets cache in bytes (per index). Each index has it's own independent cache. This cache is used in any selections to store resulting sets of internal document IDs (it does not stores documents' content itself)
    index_idset_cache_size?: integer //default: 134217728
    // Default 'hits to cache' for index IdSets caches. This value determines how many requests required to put results into cache. For example with value of 2: first request will be executed without caching, second request will generate cache entry and put results into the cache and third request will get cached results. This value may be automatically increased if cache is invalidation too fast
    index_idset_hits_to_cache?: integer //default: 2
    // Max size of the fulltext indexes IdSets cache in bytes (per index). Each fulltext index has it's own independent cache. This cache is used in any selections to store resulting sets of internal document IDs, FT ranks and highlighted areas (it does not stores documents' content itself)
    ft_index_cache_size?: integer //default: 134217728
    // Default 'hits to cache' for fulltext index IdSets caches. This value determines how many requests required to put results into cache. For example with value of 2: first request will be executed without caching, second request will generate cache entry and put results into the cache and third request will get cached results. This value may be automatically increased if cache is invalidation too fast
    ft_index_hits_to_cache?: integer //default: 2
    // Max size of the index IdSets cache in bytes for each namespace. This cache will be enabled only if 'join_cache_mode' property is not 'off'. It stores resulting IDs, serialized JOINed queries and any other 'preselect' information for the JOIN queries (when target namespace is right namespace of the JOIN)
    joins_preselect_cache_size?: integer //default: 134217728
    // Default 'hits to cache' for joins preselect cache of the current namespace. This value determines how many requests required to put results into cache. For example with value of 2: first request will be executed without caching, second request will generate cache entry and put results into the cache and third request will get cached results. This value may be automatically increased if cache is invalidation too fast
    joins_preselect_hit_to_cache?: integer //default: 2
    // Max size of the cache for COUNT_CACHED() aggregation in bytes for each namespace. This cache stores resulting COUNTs and serialized queries for the COUNT_CACHED() aggregations
    query_count_cache_size?: integer //default: 134217728
    // Default 'hits to cache' for COUNT_CACHED() aggregation of the current namespace. This value determines how many requests required to put results into cache. For example with value of 2: first request will be executed without caching, second request will generate cache entry and put results into the cache and third request will get cached results. This value may be automatically increased if cache is invalidation too fast
    query_count_hit_to_cache?: integer //default: 2
  }
}
```

### ReplicationConfig

```ts
{
  // Node ID used in replication. Prefer a distinct ID for every node in the replication setup. IDs must be unique within each RAFT cluster.
  server_id?: integer
  // All nodes connected by asynchronous or RAFT replication must use the same cluster ID.
  cluster_id?: integer //default: 2
  admissible_replication_tokens: {
    token?: string
    namespaces?: string[]
  }[]
}
```

### AsyncReplicationConfig

```ts
// Outgoing async replication settings. In a multi-node RAFT cluster the elected leader distributes all settings except the local `role`.
{
  // Local role for asynchronous replication. When the replicator starts, `leader` clears the replica role of local namespaces outside the RAFT configuration. With `follower` or `none`, local namespaces keep their roles. A standalone node or the elected RAFT leader can send updates with any of these settings. To stop outgoing replication, set `nodes` to `[]`.
  role?: enum[none, follower, leader]
  // Application name, used by replicator as a login tag
  app_name?: string
  // Node response timeout for online-replication (seconds)
  online_updates_timeout_sec?: integer
  // Network timeout for communication with followers (for force and wal synchronization), in seconds
  sync_timeout_sec?: integer
  // Delay in milliseconds before the next synchronization attempt after an error.
  retry_sync_interval_msec?: integer //default: 20000
  // Number of data replication threads
  sync_threads?: integer
  // Max number of concurrent force/wal sync's per thread
  syncs_per_thread?: integer
  // Number of coroutines for updates batching (per replica). Higher value here may help to reduce networks triparound await time, but will require more RAM
  batching_routines_count?: integer
  // Delay between write operation and replication. Larger values here will lead to higher replication latency and buffering, but also will provide more effective network batching and CPU utilization
  online_updates_delay_msec?: integer
  // Enable network traffic compression
  enable_compression?: boolean
  // Maximum number of WAL records, which will be copied after force-sync
  max_wal_depth_on_force_sync?: integer
  // force resync on logic error conditions
  force_sync_on_logic_error?: boolean
  // force resync on wrong data hash conditions
  force_sync_on_wrong_data_hash?: boolean
  // Replication log level on replicator's startup
  log_level?: enum[none, error, warning, info, trace]
  namespaces?: string[]
  // Token of the current node that it sends to the follower for verification
  self_replication_token?: string
  nodes: {
    // DSN of a single target node. Set exactly one of `dsn` and `dsns`. Both accept `cproto://` and `cprotos://`.
    dsn?: string
    dsns?: string[]
    namespaces?: string[]
  }[]
}
```

### EmbeddersConfig

```ts
{
  // Name. Identifier for linking settings. Special value '*' is supported (applies to all)
  cache_tag?: string
  // Maximum size of the embedding results cache in items. This cache will only be enabled if the 'max_cache_items' property is not 'off' (value 0). It stores the results of the embedding calculation
  max_cache_items?: integer //default: 1000000
  // Default 'hits to cache' for embedding calculation cache. This value determines how many requests required to put results into cache. For example with value of 2: first request will be executed without caching, second request will generate cache entry and put results into the cache and third request will get cached results. 0 and 1 mean - when value added goes straight to the cache
  hit_to_cache?: integer //default: 1
}
```

### ActionCommand

```ts
{
  "description": "To run a command, upsert a `#config` item with `type` set to `action`. Put the command name and its parameters in the `action` object.",
  "oneOf": [
    {
      "$ref": "RestartReplicationAction"
    },
    {
      "$ref": "ResetReplicationRoleAction"
    },
    {
      "$ref": "SynchronizeReplicationRolesAction"
    },
    {
      "$ref": "ApplyAsyncReplicationConfigAction"
    },
    {
      "$ref": "SetLeaderNodeAction"
    },
    {
      "$ref": "SetLogLevelAction"
    },
    {
      "$ref": "ApplyShardingConfigAction"
    },
    {
      "$ref": "DropAnnStorageCacheAction"
    },
    {
      "$ref": "RebuildIvfIndexAction"
    },
    {
      "$ref": "CreateEmbeddingsAction"
    },
    {
      "$ref": "ClearEmbeddersCacheAction"
    }
  ],
  "discriminator": {
    "propertyName": "command",
    "mapping": {
      "restart_replication": "RestartReplicationAction",
      "reset_replication_role": "ResetReplicationRoleAction",
      "synchronize_replication_roles": "SynchronizeReplicationRolesAction",
      "apply_async_replication_config": "ApplyAsyncReplicationConfigAction",
      "set_leader_node": "SetLeaderNodeAction",
      "set_log_level": "SetLogLevelAction",
      "apply_sharding_config": "ApplyShardingConfigAction",
      "drop_ann_storage_cache": "DropAnnStorageCacheAction",
      "rebuild_ivf_index": "RebuildIvfIndexAction",
      "create_embeddings": "CreateEmbeddingsAction",
      "clear_embedders_cache": "ClearEmbeddersCacheAction"
    }
  }
}
```

### RestartReplicationAction

```ts
// Restarts outgoing asynchronous replication on this node using its current settings.
{
  command: enum[restart_replication]
}
```

### ResetReplicationRoleAction

```ts
// Clears the follower role of asynchronously replicated namespaces so clients can write to them again.
{
  command: enum[reset_replication_role]
  // Name of the namespace to release. To release a specific externally owned RAFT namespace, run this action on the secondary leader. An omitted or empty name resets all open async replicas on this node and releases externally owned RAFT namespaces on a secondary leader.
  namespace?: string
}
```

### SynchronizeReplicationRolesAction

```ts
// Run this command on the async replication leader. It clears the `simple_replica` role on a configured follower when the namespace still belongs to this leader but is outside that follower's replication list. To release namespaces replicated into a secondary RAFT cluster, run `reset_replication_role` on its leader.
{
  command: enum[synchronize_replication_roles]
}
```

### ApplyAsyncReplicationConfigAction

```ts
// Replaces the shared async replication settings. Omitted settings revert to their defaults. Each node keeps its own `role`. A standalone node applies the change locally. In a RAFT cluster, followers forward the request to the leader. The request succeeds when a majority of members, including the member you contacted, have applied the change. Offline members receive the settings when they reconnect.
{
  command: enum[apply_async_replication_config]
  // Outgoing async replication settings. In a multi-node RAFT cluster the elected leader distributes all settings except the local `role`.
  config: {
    // Local role for asynchronous replication. When the replicator starts, `leader` clears the replica role of local namespaces outside the RAFT configuration. With `follower` or `none`, local namespaces keep their roles. A standalone node or the elected RAFT leader can send updates with any of these settings. To stop outgoing replication, set `nodes` to `[]`.
    role?: enum[none, follower, leader]
    // Application name, used by replicator as a login tag
    app_name?: string
    // Node response timeout for online-replication (seconds)
    online_updates_timeout_sec?: integer
    // Network timeout for communication with followers (for force and wal synchronization), in seconds
    sync_timeout_sec?: integer
    // Delay in milliseconds before the next synchronization attempt after an error.
    retry_sync_interval_msec?: integer //default: 20000
    // Number of data replication threads
    sync_threads?: integer
    // Max number of concurrent force/wal sync's per thread
    syncs_per_thread?: integer
    // Number of coroutines for updates batching (per replica). Higher value here may help to reduce networks triparound await time, but will require more RAM
    batching_routines_count?: integer
    // Delay between write operation and replication. Larger values here will lead to higher replication latency and buffering, but also will provide more effective network batching and CPU utilization
    online_updates_delay_msec?: integer
    // Enable network traffic compression
    enable_compression?: boolean
    // Maximum number of WAL records, which will be copied after force-sync
    max_wal_depth_on_force_sync?: integer
    // force resync on logic error conditions
    force_sync_on_logic_error?: boolean
    // force resync on wrong data hash conditions
    force_sync_on_wrong_data_hash?: boolean
    // Replication log level on replicator's startup
    log_level?: enum[none, error, warning, info, trace]
    namespaces?: string[]
    // Token of the current node that it sends to the follower for verification
    self_replication_token?: string
    nodes: {
      // DSN of a single target node. Set exactly one of `dsn` and `dsns`. Both accept `cproto://` and `cprotos://`.
      dsn?: string
      dsns?: string[]
      namespaces?: string[]
    }[]
  }
}
```

### SetLeaderNodeAction

```ts
// Requests that the specified cluster member become the next RAFT leader.
{
  command: enum[set_leader_node]
  // Server ID of the member that should become leader.
  server_id: integer
}
```

### SetLogLevelAction

```ts
// Changes the replication log level on this node at runtime.
{
  command: enum[set_log_level]
  // Use `async_replication` for async replication logs or `cluster` for RAFT and synchronous replication logs.
  type: enum[async_replication, cluster]
  // Use `none`, `error`, `warning`, `info` or `trace`.
  level?: string //default: info
}
```

### ApplyShardingConfigAction

```ts
// Applies the sharding configuration across the shards by default. To disable sharding on this node only, set `locally` to `true` and omit `config`.
{
  command: enum[apply_sharding_config]
  // Defines the shards and how documents are routed between them.
  config: {
    version: enum[1]
    shards: {
      shard_id?: integer
      dsns?: string[]
    }[]
    // Routes a namespace's documents by the value of its sharding index.
    namespaces: {
      namespace: string
      // Index used as the sharding key.
      index: string
      // Shard for values outside the explicit routing rules.
      default_shard?: integer
      keys: {
        shard_id?: integer
        values?: ShardingKeyValue | {
           // A single sharding key value used on its own or as the endpoint of an inclusive range.
           range?: string | number | boolean[]
         }[]
      }[]
    }[]
    // Local shard ID. When applying the configuration across shards, the server sets this value for each shard.
    this_shard_id?: integer
    // Timeout in milliseconds for a node status check.
    reconnect_timeout_msec?: integer //default: 3000
    // Default wait in seconds for all shards to become available. Zero or a negative value skips the wait.
    shards_awaiting_timeout_sec?: integer //default: 30
    // Seconds before an unconfirmed configuration is rolled back. Positive values below 10 use 10 seconds.
    config_rollback_timeout_sec?: integer //default: 30
    // Number of proxy connections to a remote node, up to 64.
    proxy_conn_count?: integer //default: 8
    // Concurrent requests per proxy connection, up to 1024.
    proxy_conn_concurrency?: integer //default: 8
    // Number of threads per proxy client.
    proxy_conn_threads?: integer //default: 4
  }
  // Set to `true` to apply the change on this node only.
  locally?: boolean
  // For a local update, the node generates a source ID unless you supply one here.
  source_id?: integer
}
```

### DropAnnStorageCacheAction

```ts
// Removes the on-disk cache used to load approximate nearest neighbor indexes at startup.
{
  command: enum[drop_ann_storage_cache]
  // Omit this field or use `*` to include all namespaces.
  namespace?: string //default: *
  // Omit this field or use `*` to include all ANN indexes in the selected namespaces.
  index?: string //default: *
}
```

### RebuildIvfIndexAction

```ts
// Retrains the centroids of the selected IVF vector indexes using their current vectors.
{
  command: enum[rebuild_ivf_index]
  // Omit this field or use `*` to include all namespaces.
  namespace?: string //default: *
  // Omit this field or use `*` to include all IVF indexes in the selected namespaces.
  index?: string //default: *
  // Requested fraction of indexed vectors to use for training. Use a value from 0 to 1.
  data_part?: number //default: 1
}
```

### CreateEmbeddingsAction

```ts
// Creates or updates embeddings in existing documents on this node. Each field's upsert embedder and embedding strategy determine which vectors are updated.
{
  command: enum[create_embeddings]
  // Omit this field or use `*` to include all namespaces with an upsert embedder. On a RAFT follower, both forms skip cluster namespaces and log a warning for each one.
  namespace?: string //default: *
  // Maximum number of documents to update per transaction. Omit it or pass 0 to use 100.
  batch_size?: integer //default: 100
}
```

### ClearEmbeddersCacheAction

```ts
// Clears cached embeddings for the specified cache tag.
{
  command: enum[clear_embedders_cache]
  // Nonempty cache tag. Use `*` to clear all embedder caches.
  cache_tag: string
}
```

### ShardingConfig

```ts
// Defines the shards and how documents are routed between them.
{
  version: enum[1]
  shards: {
    shard_id?: integer
    dsns?: string[]
  }[]
  // Routes a namespace's documents by the value of its sharding index.
  namespaces: {
    namespace: string
    // Index used as the sharding key.
    index: string
    // Shard for values outside the explicit routing rules.
    default_shard?: integer
    keys: {
      shard_id?: integer
      values?: ShardingKeyValue | {
         // A single sharding key value used on its own or as the endpoint of an inclusive range.
         range?: string | number | boolean[]
       }[]
    }[]
  }[]
  // Local shard ID. When applying the configuration across shards, the server sets this value for each shard.
  this_shard_id?: integer
  // Timeout in milliseconds for a node status check.
  reconnect_timeout_msec?: integer //default: 3000
  // Default wait in seconds for all shards to become available. Zero or a negative value skips the wait.
  shards_awaiting_timeout_sec?: integer //default: 30
  // Seconds before an unconfirmed configuration is rolled back. Positive values below 10 use 10 seconds.
  config_rollback_timeout_sec?: integer //default: 30
  // Number of proxy connections to a remote node, up to 64.
  proxy_conn_count?: integer //default: 8
  // Concurrent requests per proxy connection, up to 1024.
  proxy_conn_concurrency?: integer //default: 8
  // Number of threads per proxy client.
  proxy_conn_threads?: integer //default: 4
}
```

### ShardingNamespaceConfig

```ts
// Routes a namespace's documents by the value of its sharding index.
{
  namespace: string
  // Index used as the sharding key.
  index: string
  // Shard for values outside the explicit routing rules.
  default_shard?: integer
  keys: {
    shard_id?: integer
    values?: ShardingKeyValue | {
       // A single sharding key value used on its own or as the endpoint of an inclusive range.
       range?: string | number | boolean[]
     }[]
  }[]
}
```

### ShardingKeyValue

```ts
{
  "description": "A single sharding key value used on its own or as the endpoint of an inclusive range.",
  "oneOf": [
    {
      "type": "string"
    },
    {
      "type": "number"
    },
    {
      "type": "boolean"
    }
  ]
}
```

### BeginTransactionResponse

```ts
{
  // Unique transaction id
  tx_id?: string
}
```

### UserRoleResponse

```ts
{
  // User role
  user_role?: enum[owner, db_admin, data_write, data_read, none, unauthorized]
}
```

### OK

- application/json

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

### BadRequest

- application/json

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

### RequestTimeout

- application/json

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

### Forbidden

- application/json

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

### NotFound

- application/json

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```

### UnexpectedError

- application/json

```ts
{
  success?: boolean
  // Duplicates HTTP response code
  response_code?: integer
  // Text description of error details
  description?: string
}
```