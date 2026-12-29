# Version 5.20.0 (29.12.2026)

*All performance figures are based on our benchmarks against v5.19.0.*

## Core
- [fea] [Nested JOINs](readme.md#nested-join) now run faster and allocate less memory. `INNER JOIN` with `ReqTotal()` is approximately 3× faster, and `LEFT JOIN` without a total count is 1.5–2× faster
- [fea] Sorting by hash-indexed `int` and `string` fields takes 10–20% less time
- [fea] Single-row updates with [`SET` expressions](readme.md#update-queries) take about 20% less time
- [fea] [Facet aggregation](readme.md#aggregations) on array fields takes about 10% less time
- [fea] Added [`storage_flush_chunk_size_bytes`](cpp_src/server/contrib/server.md#namespacesconfig) to limit the estimated size of async storage batches per namespace. By default (`0`), only the 11,000-operation limit applies. Oversized writes get their own batch
- [fea] Added per-namespace metrics for async storage writes. [`#memstats`](cpp_src/server/contrib/server.md#namespacememstats) shows the number of queued operations and their estimated size in bytes, while [`#perfstats`](cpp_src/server/contrib/server.md#flushperfstats) reports flush counts, latency and updates written
- [fea] `total.inmemory_storage_size` in `#memstats` now includes the estimated size of pending storage batches
- [fea] Async storage now releases oversized batch buffers after a flush to reduce memory use after large writes
- [fea] [`RANGE` with an array field](readme.md#array-field-on-the-right-of-range) now accepts values, lists, expressions and subqueries on the left. For example, `WHERE 150 RANGE price_range` matches a document with `{"price_range": [100, 200]}`
- [fea] [`flat_array_len()`](readme.md#values-on-the-left-side) now supports `ALLSET` and comparisons with lists using `<`, `<=`, `>` and `>=`
- [fea] SQL [`ST_DWithin()`](readme.md#geometry) can now check whether any point returned by a subquery lies within a given radius of the point specified by `ST_GeomFromText()`
- [fea] SQL `WHERE` now accepts comparisons between string, boolean and `NULL` literals without extra parentheses, as in `WHERE 'red' IN ('red', 'blue')`
- [fix] Fixed a possible crash on Linux when multiple threads throw exceptions concurrently in builds with `libunwind`
- [fix] Updating one field in an array index covering multiple JSON paths no longer removes index keys belonging to other fields
- [fix] Fixed a bug where rolling back a failed `UPDATE` could reorder array elements in fields sharing the same array index
- [fix] Fixed stale cached JOIN results after updates to namespaces involved in nested JOINs
- [fix] Fixed a potential use-after-free in the JOIN cache when filtering on non-indexed string fields or string components of composite indexes
- [fix] Fixed excessive JOIN cache memory usage. Results larger than [`joins_preselect_cache_size`](cpp_src/server/contrib/server.md#namespacesconfig) no longer evict cached entries
- [fix] Fixed missing JOIN results when `WHERE` and `ON` conditions match different elements of the same array
- [fix] Fixed incorrect total counts and pagination in `INNER JOIN` queries with [`ON ... AND ...`](readme.md#join). A row could be counted even if no single row in the joined namespace met all the conditions
- [fix] Fixed a bug where nested JOINs could omit joined items or attach them to the wrong parent, including when using multi-column sorting with `OFFSET`
- [fix] **May break compatibility**. [Subquery comparisons](readme.md#comparison-with-a-subquery) now use consistent collation and numeric conversion rules regardless of `LIMIT`
- [fix] **May break compatibility**. When a subquery returns a full-text field, `=` now compares whole strings. To match individual words, use a [full-text filter](fulltext.md#query-to-full-text-index) inside the subquery
- [fix] **May break compatibility**. `RANGE` no longer matches documents when the [array of bounds](readme.md#array-field-on-the-right-of-range) contains more than two elements. Previously, only the first two elements were used
- [fix] **May break compatibility**. Sorting directly by fields from two different joined namespaces now returns an error
- [fix] Fixed [`ORDER BY FIELD(...)`](readme.md#forced-sort) on joined fields with `LIMIT` or `OFFSET`
- [fix] Fixed incorrect matches when combining `ALLSET` on an indexed field with `OR` or `NOT`
- [fix] [`UPDATE SET` with a JSON object](readme.md#update-field-with-object) now rejects `null` in scalar fields and array elements covered by regular, non-sparse indexes
- [fix] A transaction containing deletes by primary key now fails at commit if the order of fields in the composite primary key has changed
- [fix] **May break compatibility**. Fixed handling of leading, trailing and consecutive dots in JSON paths. Previously ignored empty segments now refer to fields with empty names
- [fix] JSON parsing now correctly handles Unicode surrogate pairs. For example, `"\uD83D\uDE00"` is decoded as `"😀"`
- [fix] Fixed copying UUIDs into non-indexed fields with [`array_remove()`](readme.md#remove-array-elements-by-values). UUIDs are now stored as strings
- [fix] Fixed a bug where `INNER JOIN` could ignore [preselection limits](cpp_src/server/contrib/server.md#namespacesconfig) for `ON` conditions using `<`, `<=`, `>` or `>=`
- [fix] Fixed [`EXPLAIN`](readme.md#debug-queries) for nested JOINs. `explain_select` could show the execution plan for a row skipped by `OFFSET` or a JOIN lookup that returned no matches
- [fix] Fixed memory usage estimates in `#memstats` for indexes, the embedding cache and the storage proxy
- [fix] **May break compatibility**. SQL now rejects a trailing comma in a value list, as in `WHERE id IN (1, 2,)`

## Fulltext
- [fea] [`indexing_condition`](fulltext.md#conditional-indexing-indexing_condition) now supports arithmetic expressions and `flat_array_len()` on either side of a comparison
- [fea] Full-text searches immediately [after document updates](fulltext.md#performance-and-memory-usage) take about 10% less time
- [fea] Single-word searches allocate about 60% less memory per query. Suffix searches with selective filters also use less temporary memory
- [fix] With [`max_areas_in_doc`](fulltext.md#base-config-parameters) set to `0`, `highlight()` and `snippet()` now skip highlighting without crashing
- [fix] Fixed excessive full-text cache memory usage caused by ignoring the size of ranking and highlighting data
- [fix] The full-text cache now respects [`max_total_areas_to_cache`](fulltext.md#base-config-parameters) for queries with `debug_rank()`
- [fix] Fixed `UpdateIndex` failures when a JSON path in a composite full-text index matched the name of the sparse index being replaced

## Vector indexes
- [fea] Reduced temporary memory usage for HNSW and IVF [KNN searches](float_vector.md#knn-search)
- [fea] Reduced threading overhead when inserting a single vector into an IVF index
- [fix] Fixed a case where [copying a namespace on commit](readme.md#transactions-commit-strategies) could lose unflushed vector changes when the transaction updated only scalar fields
- [fix] Fixed a potential use-after-free in the JOIN cache when [selecting float vectors](float_vector.md#float-vector-fields-in-selection-results) from the joined namespace
- [fix] Fixed [streaming KNN](float_vector.md#streaming-knn-hnsw) skipping candidates at equal distances from the query vector
- [fix] **May break compatibility**. On a RAFT follower, [`create_embeddings`](float_vector.md#create-embedding-for-existing-documents) with `"namespace": "*"` or no namespace now skips cluster namespaces and logs a warning. Run it on the leader to include them
- [fix] Returning a float vector field from a `WHERE` subquery now produces a clear error

## Replication
- [fea] When you remove a target or namespace from async replication, automatic role reset can now [restore write access](replication.md#detaching-a-secondary) on secondary RAFT clusters
- [fea] Changing the source's async `role` alone no longer triggers a [role reset](replication.md#automatic-role-reset) on replication targets
- [fea] Added `replication.clusterization_status.source_server_id` to [`#memstats`](replication.md#check-replication-status) to identify the external replication source of a RAFT namespace
- [fix] Fixed a race condition that could cause a newly elected RAFT leader to start replicating data before completing its [initial sync](replication.md#operating-as-leader)
- [fix] Fixed WAL snapshot validation so a stale `TRUNCATE` cannot discard newer writes on the target
- [fix] Transactions that copy a namespace now wait for the RAFT leader's initial sync and replicate in the correct order relative to concurrent writes

## Reindexer server
- [fea] Added [Prometheus metrics](cpp_src/readme.md#prometheus-server-side) for queued storage writes, flush rate, latency and updates written
- [fea] Added support for Snappy compression over `cproto` on Windows
- [fea] On Windows, the server now shuts down gracefully when it receives `CTRL_BREAK_EVENT`
- [fix] **May break compatibility**. The server now rejects invalid or out-of-range values for [HTTP size limits, the updates queue size](cpp_src/cmd/reindexer_server/contrib/config.yml.in#L25-L30) and the [background thread count](cpp_src/cmd/reindexer_server/contrib/config.yml.in#L51-L54) at startup

## Reindexer tool
- [fea] `\namespaces list` and autocompletion now skip opening storage for closed namespaces
- [fix] Fixed [dump and restore](cpp_src/cmd/reindexer_tool/readme.md#examples) for metadata with spaces in keys or values and for empty values
- [fix] Fixed settings file corruption when several instances of `reindexer_tool` run at once
- [fix] Fixed [table output](cpp_src/cmd/reindexer_tool/readme.md#set-output-format) when piping results to another command or redirecting them to a file

## Go connector
- [fea] Added [`reindexer.ArithmeticExpression`](readme.md#arithmetic-expressions-in-where) for either side of `WhereExpressions()` and for [`Set()`](readme.md#update-queries)
- [fea] Sped up float vector decoding in `builtin` mode. KNN queries returning vectors take 30–50% less time
- [fea] Added [`Iterator.JoinedObjectsFor(parent, field)`](readme.md#nested-join) to read nested JOIN results for a particular parent in the current row
- [fea] Added `DBNamespacesConfig.StorageFlushChunkSizeBytes` to configure the maximum estimated size of [async storage batches](cpp_src/server/contrib/server.md#namespacesconfig)
- [fea] Added [storage queue statistics](cpp_src/server/contrib/server.md#namespacememstats) to `NamespaceMemStat.Storage` and [flush statistics](cpp_src/server/contrib/server.md#flushperfstats) to `NamespacePerfStat.Flushes`
- [fea] Added `SourceServerID` to `NamespaceMemStat.Replication.ClusterizationStatus` to identify the [external replication source](cpp_src/server/contrib/server.md#replicationstats) of a RAFT namespace
- [fix] **May break compatibility**. The `builtin` binding now applies settings passed as `*bindings.ConnectOptions`. Previously it ignored them
- [fix] Fixed a panic when parsing a JSON DSL filter whose `value` array starts with `null`
- [fix] Fixed a panic when logging decoding errors for documents containing arrays of float vectors

## Build
- [fea] **May break compatibility**. When building tar packages with `CPACK_THREADS` greater than 1, CPack now produces `.tar.zst` archives if CMake supports Zstandard. Check scripts that expect `.tar.gz`
- [fea] CMake now builds the bundled LevelDB 1.23 with the project's build type

## Face
- [fea] Added [`storage_flush_chunk_size_bytes`](cpp_src/server/contrib/server.md#namespacesconfig) to namespace settings
- [fea] The Memory stats table now shows the estimated size of pending storage batches ([`async_batches_size`](cpp_src/server/contrib/server.md#namespacememstats))
- [fea] The Replication table now displays [DSNs](replication.md#async-replication-and-raft-clusters) for all nodes of a target RAFT cluster
- [fea] Time fields now display their units of measurement
- [fix] The Meta tab no longer inherits the page number from the Items tab

# Version 5.19.0 (01.12.2026)

## Core
- [fea] Added arithmetic on either side of [SQL `WHERE` comparisons](readme.md#arithmetic-expressions-in-where). The parser now treats `id+date` as the sum of the two fields. In both versions, use `"id+date"` for a JSON field or composite index with that name
- [fea] SQL, JSON DSL and the C++ query builder now support [comparisons with values on the left](readme.md#values-on-the-left-side) and [subqueries on either side](readme.md#comparison-with-a-subquery)
- [fea] `flat_array_len()` now compares array lengths with fractional values and numeric subquery results. For example, `flat_array_len(tags) > 1.5` matches arrays with at least two elements
- [fea] Unified [escaping in SQL strings, quoted names and expressions](readme.md#escaping-in-strings-and-names). **May break compatibility**. Unknown escapes such as `\q` now keep their backslash. Use `\\` for a literal backslash and double the enclosing quote to include it, as in `'it''s'`
- [fea] Sped up arithmetic filters on indexed `int`, `int64` and `double` fields and reduced the cost of sorting [MERGE results](readme.md#merge) by indexed or joined fields
- [fea] [`UPDATE SET` expressions](readme.md#update-queries) are now parsed when the query is built without namespace's lock
- [fix] Fixed [quoting of field and index names](readme.md#names-and-quotes) in generated SQL. Comparing the fields `id` and `123` used to produce `WHERE id = 123`. It now produces `WHERE id = "123"`, preserving the field reference
- [fix] **May break compatibility**. In SQL `WHERE`, `now("msec")` used to return the current time in milliseconds. It now raises an error because double quotes denote an identifier. Use [`now(msec)` or `now('msec')`](readme.md#nowunit)\
- [fix] Fixed stale composite index entries after updating or dropping nested fields, including fields inside arrays
- [fix] Assigning `null` to an element of a regular indexed array now returns an error
- [fix] Fixed comparisons of arrays containing `null` that could leave stale sparse index entries after updates
- [fix] Fixed a possible crash when inserting into a large hash index after deletions, and excess memory use when deleting duplicate or collation-equivalent strings from array indexes
- [fix] Fixed row-count estimates for `OR` and `NOT` conditions to avoid unnecessary scans
- [fix] Fixed errors and incorrect results when an empty condition or subquery precedes `OR`, including `OR INNER JOIN` under `NOT`. Fixed a hang when an `INNER JOIN` precedes an always-true `OR` condition
- [fix] Fixed JOIN matches on mixed-type fields and sorting by a joined field when the JOIN cache is in use
- [fix] Fixed incorrect matches in numeric comparisons involving `NaN` and in `ALLSET` filters on mixed-type arrays
- [fix] `DISTINCT` on an R-tree point index now consistently returns an error, including with [`ORDER BY FIELD(...)`](readme.md#forced-sort) and `LIMIT`
- [fix] Fixed empty-string comparisons with numeric collation and integer overflow in `EXPLAIN` statistics
- [fix] Single-value JSON inputs now reject trailing garbage or a second value. **May break compatibility**. Pass one value at a time, or pass an end pointer to C++ `Item::FromJSON` when reading consecutive objects
- [fix] Fixed storage error handling so changes already applied in memory are still queued for persistence and replication. Closing a namespace now retries pending writes after a replication-state write fails

## Fulltext
- [fea] Added [conditional full-text indexing](fulltext.md#conditional-indexing-indexing_condition) for regular, sparse and composite text indexes. Set `indexing_condition` to a `WHERE` predicate such as `published = true`. Changing only the condition updates index membership without rebuilding the text index
- [fea] Added `indexed_items_count` to [full-text index statistics](cpp_src/server/contrib/server.md#textindexstats) in `#memstats`. The count is available before the first search and counts documents with identical text separately
- [fea] Full-text search now skips transliteration of [keyboard-layout corrections](fulltext.md#wrong-keyboard-layout). **May break compatibility**. With both options enabled, `vjybnjh` still matches `монитор` but no longer matches `monitor` through that correction
- [fix] Fixed `rank()` sorting for sparse full-text indexes, including [hybrid queries](hybrid.md), and error reporting for invalid rank references
- [fix] Fixed `data_size` accounting for full-text indexes in `#memstats` after deletions

## Vector indexes
- [fix] Fixed an integer overflow when [rebuilding IVF centroids](float_vector.md#rebuilding-clusters-for-ivf-index) with large training sets
- [fix] Fixed [auto-embedding](float_vector.md#embedding-configuration) requests that could keep waiting for a connection after a failed connection attempt returned a slot to the pool

## Replication
- [fea] Added asynchronous replication to RAFT clusters from another cluster or a standalone node. The source automatically discovers the target cluster's new leader after an election. Replicated namespaces are read-only on the secondary. See [async replication and RAFT clusters](replication.md#async-replication-and-raft-clusters)
- [fea] **May break compatibility**. The `replication_mode` setting is deprecated and now has no effect. Only the elected RAFT leader sends async updates. Apply shared settings with [`apply_async_replication_config`](replication.md#replication-from-the-raft-cluster) so they survive leader changes
- [fea] **May break compatibility**. `role: none` now allows outgoing async replication when targets are configured. Use `nodes: []` to stop sending updates. At startup, `role: leader` clears the replica role of local namespaces outside the RAFT configuration. See [async replication configuration](replication.md#configuration)
- [fea] An async leader now resets follower namespaces marked `simple_replica` in the background when it removes a target or namespace, or gives up its async leader role. **May break compatibility**. Those namespaces become writable after the reset. Retry missed resets on configured followers with [`synchronize_replication_roles`](replication.md#actions)
- [fea] Exposed the current target leader and shared configuration status in [`#replicationstats`](replication.md#statistics). `#memstats` now reports `is_primary` for namespaces on a secondary RAFT cluster
- [fix] Fixed a split-brain case where overlapping RAFT elections could leave two nodes acting as leader
- [fix] Fixed cluster shutdown delays during synchronization or a replication role change
- [fix] Fixed excessive replication queue growth on the leader when a follower disconnected before receiving updates for writes it had forwarded
- [fix] Fixed unnecessary follower resyncs when a rejected `UPDATE` with a new field was followed by a successful update to the same field

## Reindexer server
- [fix] Each [`#config` item](cpp_src/server/contrib/server.md#systemconfigitem) now applies only the section selected by its `type`. **May break compatibility**. Send separate items if a configuration update previously combined several sections
- [fix] Fixed a startup race where `SIGTERM` or `SIGINT` could terminate the server without a graceful shutdown just after it started accepting connections
- [fix] The HTTP API now returns `400 Bad Request` for malformed `Content-Length` headers and `413` for lengths above the supported limit

## Reindexer tool
- [fix] Fixed [dump restoration](cpp_src/cmd/reindexer_tool/readme.md#usage) with blank lines or `--` comments between `\upsert` commands. Restore errors now report the original line number
- [fix] `reindexer_tool --help` now exits with status `0` (previously `2`)

## Go connector
- [fea] Added `IndexDef.IndexingCondition` for [conditional full-text indexing](fulltext.md#conditional-indexing-indexing_condition). Set it with `UpdateIndex` after creating the referenced indexes
- [fea] Added `QueryPerfStat.LongestQuery` for the full SQL of the slowest query
- [fea] Added `DBAsyncReplicationNode.DSNs` for RAFT targets
- [fix] Empty JSON objects (`{}`) now decode as empty maps in map and `interface{}` fields. **May break compatibility** for code that relied on `{}` decoding as `nil`
- [fix] Fixed races in [event subscriptions](readme.md#events-subscription) that could delay delivery or leave a stream blocked on close
- [fix] `PerfStat.LatencyStddev` now uses `float64` to preserve fractional values. **May break compatibility**. Update Go code that expects an `int64`
- [upd] Removed `DBAsyncReplicationConfig.ReplicationMode` (this field was deprecated). **May break compatibility**. Remove references to this field from Go code

## C++ connector
- [fix] Chaining `WithTimeout()` or `WithCompletion()` after `WithContext()` now preserves cancellation. Transaction requests also retain the shard ID selected when the transaction was opened
- [fix] Reading the message from a moved `Error` no longer clears the message in other copies

## Face
- [fea] Face can now prefill fields from the JSON schema when one is available
- [fea] Added support for conditional full-text indexing

# Version 5.18.1 (05.11.2026)
## Vector indexes
- [fix] Enabled `TCP_NODELAY` for [auto-embedding](float_vector.md#embedding-configuration) HTTP connections to reduce latency for requests with small payloads

# Version 5.18.0 (02.11.2026)
## Core
- [fea] Reworked the `UPDATE` query engine. The new implementation supports updates with multidimensional arrays and arrays of vectors (for example: `UPDATE ns SET vecs_arr = [[1.0, 1.1], [0.0, 0.7], [[0.5, 0.1], [0.3, 1.0]]]`). It also fixes 24 issues with updates to array elements by position or wildcard, arrays of objects, and uninitialized indexed fields
- [fea] Added explicit sorting to [MERGE queries](readme.md#merge). `MERGE` now works with any selection, not just full-text queries
- [fea] Added [deduplication](readme.md#deduplication) to `MERGE` queries. **May break compatibility**: automatic deduplication changes the results in some cases
- [fea] Added [`merged_query_id()`](readme.md#sorting) for sort expressions. It lets you explicitly prioritize subquery results in `MERGE`
- [fea] Optimized collision handling for string `hash` indexes, reducing unnecessary string comparisons
- [fea] Added the `items_deletion`, `items_modification`, and `wait_replication` states to [`#activitystats`](cpp_src/server/contrib/server.md#activitystats) for `UPDATE`/`DELETE` queries, transactions, and RAFT cluster replication
- [fix] Fixed a possible hang in `UnsubscribeUpdates` when closing an [updates subscription](readme.md#events-subscription) with pending events
- [fix] Fixed event loss and unnecessary queue retention when subscribers join or leave
- [fix] Fixed event delivery after queue overflow. Event-loss notifications no longer repeat indefinitely and are delivered to all subscription streams regardless of their filters
- [fix] Fixed metadata key compatibility for the [`serial()` precept](readme.md#atomic-on-update-functions). Both the old key format and the new one introduced after `v5.11.0` are now recognized correctly

## Fulltext
- [fea] Reduced full-text index memory usage during builds and background cleanup by limiting excess buffer capacity and releasing unused space
- [fea] Reduced peak memory usage for full-text queries by using more compact temporary structures to combine term matches
- [fea] Added `indexing_struct_details` to `#memstats` with a more detailed breakdown of text index memory usage. See the full list of fields in the [`TextIndexMemoryStats` schema](cpp_src/server/contrib/server.md#textindexmemorystats)
- [fix] Improved BM25 ranking accuracy when deleted or updated documents have not yet been cleaned up from the full-text index
- [fix] Fixed [highlight/snippet](fulltext.md#using-select-functions) for arrays of certain lengths
- [fix] Fixed [phrase search](fulltext.md#phrase-search) in individual fields of composite text indexes and in arrays

## Replication
- [fix] Fixed a possible temporary split-brain in RAFT clusters during overlapping leader elections. A node could start a new election after already accepting another leader
- [fix] Fixed error handling for snapshots during initial RAFT leader synchronization. Previously, this could terminate the process in rare cases

## Reindexer server
- [fea] Added IPv6 address support when displaying connected clients in `#clientsstats`
- [fix] `WAL` queries are now rejected for `CSV`, `Protobuf`, and `MsgPack` output formats
- [fix] Fixed transaction lifetime handling in [gRPC](cpp_src/readme.md#grpc-api). Active transactions no longer expire prematurely
- [fix] Fixed a possible `heap-use-after-free` when stopping the RPC server while a client connection is closing

## Reindexer tool
- [fea] SQL errors are now displayed when attempting to autocomplete an invalid query
- [fix] Fixed CLI autocompletion for backslash commands, empty input, and commands with leading whitespace

## Build
- [fea] CMake now detects and uses `ccache` and `mold` when available

## Face
- [fea] Changed the script of the "Save" button availability for the forms
- [fea] Added new `ft_cleanup_timeout_ms` field to the "Namespace settings"
- [fea] Added new `deleted_docs_optimization_threshold` field to the full-text indexes config
- [fix] Changed some Russian labels in accordance with the documentation

# Version 5.17.0 (26.09.2026)
## Core
- [fea] Optimized [transaction](readme.md#transactions-and-batch-update) commit. Transactions with CJSON items now commit 10-20% faster
- [fea] The namespace write lock is now released before the storage flush during write operations
- [fea] Reduced PK index memory usage by ~20%
- [fea] Added support for [subqueries](readme.md#subqueries-nested-queries) inside [joined queries](readme.md#join)
- [fix] Fixed [`Explain`](readme.md#debug-queries) timings for queries with [`MERGE`](fulltext.md#merging-queries-results). Previously, JOIN preselect time was calculated incorrectly for such queries
- [fix] Fixed several rare issues with document migration in storage after a PK index change
- [fix] Fixed `*` and `/` operator precedence in [`UPDATE SET` expressions](readme.md#update-queries)
- [fix] Fixed `total.data_size` calculation for indexes in `#memstats`. Previously, it could become negative in some cases
- [fix] Combining [`EQUAL_POSITION`](readme.md#search-in-array-fields-with-matching-indexes) with `ALLSET` conditions is now prohibited (such queries used to work incorrectly)
- [fix] SQL conditions with `NULL` now follow the Query API rules: `<`, `<=`, `>`, `>=`, and `LIKE` with `NULL` return an error instead of silently working as [`IS NULL`](readme.md#null-values-filtration). `EMPTY` and `NOT NULL` are now allowed only after `IS`
- [fix] Fixed a data race on transaction commit while multithreaded vector inserts were still running
- [fix] [Text functions](fulltext.md#using-select-functions) (`snippet()`, `highlight()`, etc.) now return an error when applied to a field without a full-text index
- [fix] Fixed validation of `#lsn` conditions inside nested queries (`MERGE`/`JOIN`/subqueries)
- [fix] A failed index update (`UpdateIndex`) no longer drops the original index, even if the error occurs while converting data to the new index type
- [upd] Removed the deprecated `replication.data_hash` field from `#memstats`. Use `replication.checksum` instead

## Fulltext
- [fea] Reworked incremental builds for text indexes. Accumulated updates no longer trigger a full blocking index rebuild: documents deleted from the index are now cleaned up in the background instead. Cleanup is controlled by the new `deleted_docs_optimization_threshold` option in the [text index config](fulltext.md#base-config-parameters) and by the [`ft_cleanup_timeout_ms`](https://github.com/Restream/reindexer/blob/v5.17.0/cpp_src/server/contrib/server.yml#L6978) option in the `namespaces` section of `#config`
- [fea] Improved handling of queries typed in the [wrong keyboard layout](fulltext.md#wrong-keyboard-layout)
- [fix] Fixed [snippets](fulltext.md#snippet) for array indexes where only some of the array elements match the query

## Vector indexes
- [fea] Added support for OpenAI-compatible embedding APIs in [auto-embedding](float_vector.md#embedding-configuration) (`protocol.type: "openai"`)
- [fea] Query-builder and DSL `UPDATE` results no longer include float vector fields unless they are requested explicitly (`SelectAllFields()` or `vectors()`), the same as `SELECT`. SQL `UPDATE` and `DELETE` still return vector fields. See [Float vector fields in selection results](float_vector.md#float-vector-fields-in-selection-results)
- [fix] Improved handling of invalid responses from the [embedding service](float_vector.md#embedding-configuration)

## Replication
- [fea] `DELETE` queries, and the delete record written when an `UPDATE` changes the primary key, now store only primary key fields in the WAL and in the replication payload. This cuts WAL size and replication traffic for large documents
- [fea] Namespace meta (`PutMeta` / `DeleteMeta`) and WAL records are now written asynchronously and do not interfere with background storage flush
- [fea] Reduced the number of namespace resyncs on intermediate nodes in [cascade replication](replication.md#cascade-replication-setups)

## Reindexer server
- [fea] Added [runtime log level management](readme.md#configure-server-logging-via-rest-api) via the HTTP API
- [fea] Added individual log levels for the `core`, `server`, `http`, `rpc`, and `grpc` loggers. See [logging configuration](readme.md#configure-server-logging-via-rest-api) and `RX_*_LOGLEVEL` [Docker variables](cpp_src/readme.md#container-configuration)
- [fea] Added a separate [gRPC request log](readme.md#configure-server-logging-via-rest-api) (`grpclog` / `--grpclog`, disabled by default)
- [fea] HTTP/RPC/gRPC request logs now use the `error` level for failed requests and `info` for successful ones. Previously, all requests were logged at `info`
- [fea] Improved memory release after large requests in RPC/HTTP connections and in the C++ client. This also reduces memory footprint for replication Leader with a large number of Followers
- [fix] Fixed handling of relative paths in HTTP requests for static files
- [fix] Fixed a server crash when an invalid path was passed to `--config`

## Reindexer tool
- [fea] Relaxed format requirements for dumps restored via [`-f`/`--filename`](cpp_src/cmd/reindexer_tool/readme.md#usage)

## Go connector
- [fix] `ExecSQL` and `ExecSQLToJSON` now take the namespace from `UPDATE` and `TRUNCATE` for metrics and tracing. Those statements have no `FROM`, so the namespace label used to stay empty

## Build
- [fea] Added [pre-built packages](cpp_src/readme.md#linux) for `Ubuntu 26.04` and `AltLinux p11`
- [upd] Stopped publishing pre-built packages for `Ubuntu 22.04` and `AltLinux p10`

## Face
- [fea] Added the `openai` protocol type to the auto-embedding config on the vector index config page
- [fea] Added per-component runtime log level settings to the Database config page
- [fix] Fixed the replication table layout

# Version 5.16.0 (19.08.2026)
## Core
- [fea] Added support for [nested left/inner joins](readme.md#nested-join). **Warning:** For `builtin` builds, `Query`/`QueryResults` serialization was migrated to a new format. Updated bindings are required for `builtin` mode to work correctly. Full compatibility is preserved for `cproto`/`ucproto`
- [fea] Improved heuristics for scan order and sort index selection when using `Distinct` under mixed read/write workloads
- [fea] Optimized cost/iteration estimation when planning B-tree scans under mixed read/write workloads
- [fix] Fixed `#memstats` calculation for indexes. Since `v5.15.0`, `idset_plain_size` could overflow
- [fix] Fixed a race when cancelling background index optimization. Since `v5.15.0`, background optimization could finish in an incomplete state and cause exceptions during select queries
- [fix] Fixed a crash on `int64` overflow for string indexes with `collate_mode: numeric`
- [fix] Fixed a crash when a [subquery](readme.md#subqueries-nested-queries) and an [inner join](readme.md#join) were placed in the same parentheses
- [fix] Fixed a crash in [forced sort](readme.md#forced-sort) for composite indexes
- [fix] Improved number parsing in [UPDATE SET](readme.md#update-queries) expressions. Combinations like `9ddd` are now treated as field names, not numbers

## Fulltext
- [fea] Reworked the in-memory storage and incremental build layer for text indexes. The new implementation significantly improves index performance under mixed read/write workloads
- [fea] Removed `max_rebuild_steps` and `max_step_size` from the text index config: the new logic is based on the share of deleted documents in the index (rebuild when 50%+ of documents are deleted)
- [fea] Added `total_vdocs`, `removed_vdocs`, and `vdocs_compactions` fields to `#memstats` for text indexes
- [fea] Improved variant generation for [wrong keyboard layout](fulltext.md#wrong-keyboard-layout). The new version produces fewer potentially irrelevant variants
- [fea] Improved [term splitting](fulltext.md#base-config-parameters) (`EnableTermsSplit`). Letter/digit boundary splitting now works regardless of term length (e.g. `season1` produces the `season 1` variant)

## Vector indexes
- [fea] Added built-in [circuit breaker](float_vector.md#circuit-breaker) logic for auto-embedding. **Warning:** The circuit breaker is enabled by default and may affect previously configured embedders

## Replication
- [fix] Fixed a race between proxying logic and RAFT leader elections. Previously, this race could lead to errors like `Request was proxied to follower node`

## Reindexer server
- [fea] Improved SQL suggest generation via `/db/{database}/suggest` in some cases
- [fea] HTTP endpoint `/db/{database}/suggest` now returns the position in characters, not bytes
- [fix] Fixed a connection object leak when the client closed the connection immediately without sending any requests (typical for [HAProxy](https://www.haproxy.org/) keep-alive probes)
- [fix] Fixed error reporting when trying to use protobuf with multidimensional arrays

## Reindexer tool
- [fea] Added a progress bar when creating a database dump. See [reindexer tool options](cpp_src/cmd/reindexer_tool/readme.md#usage) (`--no-progress-meter`)
- [fea] Added CLI commands for [index management](cpp_src/cmd/reindexer_tool/readme.md#manipulate-indexes) (`\index add` / `\index update` / `\index drop`)
- [fea] The [`output`](cpp_src/cmd/reindexer_tool/readme.md#set-output-format) option now also affects the format of aggregation results (previously always printed as a table)

## Go connector
- [fea] Removed `panic` from the public user API (except for dedicated calls like `MustCommit`, where `panic` is part of the contract)
- [fix] Updated the [go-json](https://github.com/goccy/go-json) module. The old version had a race and could panic when working with aggregation results (on the first call)

## Face
- [fea] Added `Circuit breaker` fields to the vector index config page
- [fea] Removed `MaxRebuildSteps` and `MaxStepSize` fields from the text index config page
- [fea] Changed the `enable_kb_layout` field on the text index config page to support new enum values
- [fix] Fixed the `Git documentation` link

# Version 5.15.0 (09.07.2026)
## Core
- [fea] Optimized ID-set intersection logic during queries. The new implementation adapts better to different ID distributions within sets
- [fea] Added heap-based intersection for geo-queries with a large number of points. In certain scenarios, this can provide up to a 10x speedup (see the `RStarRTreePointDWithin/1%` benchmark)
- [fea] Reduced the impact of background index optimization on write operations by increasing the granularity of optimization cancellation checks. Previously, background index optimization could trigger latency spikes for write operations
- [fea] Made stack traces more informative for MUSL builds
- [fea] Slightly optimized indexes memory layout under mixed write/read workloads
- [fix] Fixed a bug with row invalidation in the joined cache
- [fix] Added explicit error in case of `fulltext` index inside `JOIN's ON clause`. Previously those queries did not work correctly in the most of the cases

## Fulltext
- [fix] Fixed possible crash in long words (256+ bytes) indexing

## Vector indexes
- [fea] Added an optional [streaming fetch for HNSW indexes](float_vector.md#streaming-knn-hnsw). In this case, the query planner will rely on the query's final `limit`/`offset` instead of the `k` value

## Replication
- [fea] Added stricter checks for coroutine stack sizes
- [fix] Fixed a rare issue where a RAFT cluster `leader` received a false error from Ping while another coroutine was handling an exception, causing it to fall back to the `candidate` role

## Go connector
- [fea] Optimized encoding/decoding logic for binary structures related to queries and query results
- [fix] Fixed `NextObj` and joined-fields oncorrect interactions: previously it could generate panic even on the correct data

## Build
- [fea] Added `WITH_UBSAN` build option
- [fea] Updated the base Docker image to `alpine:3.23`

## Face
- [fea] Changed format for the `Keep diacritics` option (`fulltext` indexes)
- [fix] Fixed `Replication` table column width

# Version 5.14.1 (23.06.2026)
## Core
- [fix] Fixed collisions in large index hash tables with extendible hashing

# Version 5.14.0 (03.06.2026)
## Core
- [fea] Improved heuristic for scan order selection when a multi-condition query requires sorting but background index optimization has not run (typical for mixed read/write workloads)
- [fea] Improved planner logic for scan order selection when explicit sorting is not required
- [fea] Replaced hash value mixing logic for `composite` indexes. The new implementation significantly reduces collision probability on insert into `hash-composite` indexes (mean insert time reduced by 5-20% depending on composite value composition)
- [fix] Fixed `checksum mismatch` error when loading data from disk after removing a UUID index

## Fulltext
- [fea] Added term splitting (handles missing whitespace). For example, query `leonardodicaprio` can now match a document with `Leonardo Di'Caprio`. See `EnableTermsSplit` and `SplitProc` in the [fulltext index config](fulltext.md#base-config-parameters)
- [fix] Fixed search for terms ending with a dot-character (`.`) — previously this conflicted with incorrect keyboard layout search
- [fix] Fixed `EnableTranslit` and `EnableKbLayout` flag behavior — since v5.12.0, transliteration and wrong keyboard layout search could not be disabled by setting these flags to `False`

## Vector indexes
- [fea] Added support for vector arrays in [auto-embedding on insert](float_vector.md#embedding-configuration). Auto-embedding can now be used for data chunking on the embedding service side

## Reindexer server
- [fea] Added HTTP endpoints `POST /api/v1/query/convert/dsl` and `POST /api/v1/query/convert/sql` to convert and prettify SQL/DSL queries
- [fea] HTTP endpoint `GET /db/{database}/suggest` now returns parsing error details
- [fix] Fixed `--max-http-req=0` flag behavior. A zero value now sets the maximum request size to `unlimited`

## Reindexer tool
- [fea] Added `dry-run` mode to validate a dump file without applying it. [More on validation](cpp_src/cmd/reindexer_tool/readme.md#what-dry-run-validates)
- [fea] Added progress bar display while applying a dump

## Go connector
- [fea] Optimized CJSON encoding/decoding
- [fea] Optimized Query building process

## Build/Deploy
- [fea] Added pre-built packages for Fedora 43/44
- [upd] Deprecated Fedora 41/42 pre-built packages

## Face
- [fea] Added `queued_namespace_syncs` column to `Statistics` table
- [fea] Implemented Backend-side `Prettify` for Frontend: the new prettify version not only formats the query but also places parentheses according to actual operator precedence
- [fea] Improved error interpretation for SQL editor
- [fea] Added `EnableTermsSplit` and `SplitProc` to `Fulltext` config
- [fix] Fixed default value for UUID field


# Version 5.13.0 (29.04.2026)
## Core
- [fea] Optimized [grouping equal positions](readme.md#search-in-array-fields-with-matching-indexes-using-grouping) comparator
- [fea] Added implicit conversion between scalar values and single-value composites
- [fea] Added extendible hashing into `hash`-indexes. This slightly increases mean insertion time, but makes it much more stable, allowing to avoid huge latency spikes on resizing
- [fea] Improved estimate cost calculation for [equal_positions](readme.md#search-in-array-fields-with-matching-indexes)
- [fix] Disallowed creating a `sparse` index over JSON fields with type 'object'. Previously this behavior could cause a few critical bugs and inconsistent states, and was mostly unusable. **This may break compatibility if you have object fields in your sparse indexes**
- [fix] Fixed data migration on PK update, when some of the documents are marked as 'deleted'
- [fix] Fixed support for subqueries on the left side of `WhereExpressions`

## Fulltext
- [fea] Reworked initial term variants generation logic. Now the search engine uses variants from previous steps to generate more variants on the current step. For example, variants received from the typos-handling mechanism will be used for stemming, etc.
- [fea] Changed ranking for multiword synonyms. Now rank divides proportionally between all the new terms
- [fea] Changed logic around [base ranking config](fulltext.md#base-ranking-config). Now full match will always have the best rank, and all the other base ranks will be proportionally decreased according to the configured values. **This may break compatibility in some cases, because from now on there is no way to make full-match rank lower than any other base rank**
- [fea] `MinRelevancy` parameter in [config](fulltext.md#base-config-parameters) has been deprecated. Added new `MinRank` parameter, which covers the full ranking range
- [fea] Deprecated `FuzzyTextIndex` and related configs were removed completely
- [fix] Fixed crash during `IS NOT NULL` filtering condition and `EnablePreselectBeforeFt` index option interaction

## Vector indexes
- [fea] Added support for multiple vectors in a single field (i.e. [array vector indexes](float_vector.md#knn-search-by-array-indexes))
- [fix] Fixed crash in dequantizing of empty (null) vectors during [quantization config update](float_vector.md#updating-and-disabling-quantization)

## Reindexer server
- [fea] Added memory limit for max response size (default value is 1 GB) to avoid unexpected OOMs. Limit may be changed via `net.max_http_rsp_size` yaml-config option, `--max-http-rsp` CLI flag or `RX_MAX_HTTP_RSP` Docker env
- [fea] Optimized tags synchronization for Update/Delete queries (new logic allows reducing response sizes by cutting off CJSON tags dictionary)
- [fea] Updated swagger to v5.32

## Go connector
- [fea] Bumped dependency versions and updated min Go version (v1.24.0)
- [fea] Optimized some of the CJSON marshaling logic
- [fea] Updated content returned in `IsSortable` and `Conditions` fields of the `IndexDescription` object. Now it corresponds to the actual index capabilities
- [upd] Updated fulltext config structure according to changes in core fulltext indexes

## Face
- [fea] Added vertical resize for the JSON preview window on the `Index edit` page
- [fea] Added new fields to the `Vector index settings`

# Version 5.12.2 (07.04.2026)
## Go connector
- [fix] Fixed decoding of empty slice into single `interface{}`

# Version 5.12.1 (03.04.2026)
## Core
- [fix] Fixed crash during error handling in `IndexUpdate` when PK is missing
- [fix] Fixed `composite` values validation in `ALLSET` operator
- [fix] Fixed `composite` indexes error handling in [equal_position](readme.md#search-in-array-fields-with-matching-indexes)
- [fix] Fixed negative radius validation in `DWithin` condition for [geo index](readme.md#geometry)

## Vector indexes
- [fix] Fixed disk ANN cache for `composite` primary keys. Previously it could lead to crash on startup
- [fix] Fixed KNN search with radius for [quantized HNSW index](float_vector.md#quantization-configuration-for-hnsw-index)

## Go connector
- [fix] Fixed type tags handling for empty slices

# Version 5.12.0 (20.03.2026)
## Core
- [fea] Added [now()-function](readme.md#nowunit) support into `WHERE`-clause. Now it may be used both in `UPDATE SET` and `WHERE` clauses
- [fea] Added [flat_array_len()-function](readme.md#flat_array_lenfield_name) into `UPDATE SET`. Now it may be used both in `UPDATE SET` and `WHERE` clauses
- [fea] Added `checksum` field into `#memstats`-namespaces as better alternative for `datahash`
- [fea] Changed [grouping logic for equal_position](readme.md#search-in-array-fields-with-matching-indexes-using-grouping). New syntax/logic has better match with standard json-paths and also supports nested arrays in explicit way
- [fix] Fixed possible memory leak during `composite`-indexes substitution inside WHERE-clauses (in cases, when `int`->`string` conversion was performed before `composite` substitution)
- [fix] Fixed SQL parsing for queries with combination of `or inner join(...)` and `left join(...)`
- [fix] Fixed storage data migration, when Primary key index was changed
- [fix] Fixed `2D points` conversion on WHERE-clause (previously it could lead to crashes on assertion)
- [fix] Added explicit check for `rtree` Primary keys. [Geo-indexes](readme.md#geometry) can not be PK anymore
- [fix] Fixed [forced sort](readme.md#forced-sort) errors handling for [KNN-queries](float_vector.md), when query has `LIMIT` and `OFFSET`
- [fix] Fixed `UUID`->`string` conversions for nested arrays on `UUID`-index deletion

## Fulltext
- [fea] Added [optional terms boost](fulltext.md#base-config-parameters), that allows to set rank multiplier for specific terms

## Vector indexes
- [fea] Added 8 bit scalar quantization for HNSW-index. [Read more...](float_vector.md#quantization-configuration-for-hnsw-index)
- [fea] Added more effective vectorized implementations for `L2`, `IP` and `cosine` metrics.

## Replication
- [fea] Added `checksum` check instead of `datahash` - `checksum` implementation has lower collisions rate and higher impact from each document's field
- [fix] Fixed some rare case, when `temporary` namespace could remain alive after replication error

## Reindexer server
- [fea] Changed [FilterDef](https://github.com/Restream/reindexer/blob/v5.12.0/cpp_src/server/contrib/server.yml#L4161) in Query DSL: some of the fields were marked as deprecated and `left_expression`/`right_expression` were as more unified alternatives for better [functions](readme.md#functions) support and future filtering expressions development

## Go connector
- [fea] Added unified `WhereExpressions` method for better [functions](readme.md#functions) support and future filtering expressions development
- [fix] Fixed deserialization crash for queries, where `inner join` stays before [equal_position](readme.md#search-in-array-fields-with-matching-indexes) in brackets

## Face
- [fea] Added `Explain` visualization for queries with [MERGE](fulltext.md#merging-queries-results)
- [fea] Added `Boost for specific fulltext terms` into fulltext config tab
- [fix] Fixed up/down buttons for custom field on pagination section
- [fix] Fixed the issue related to the page opening in a new window from left bar
- [fix] Fixed the issue related to the page opening in a new window from `Namespace` tabs
- [fix] Fixed `Explain` table in `Query Builder`

# Version 5.11.1 (05.03.2026)
## Fulltext
- [fix] Fixed possible heap-use-after in composite fulltext indexes, created over non-indexed fields
- [fix] Fixed composite fulltext index cache invalidation after `UPDATE`-queries
- [fix] Fixed deleted docs handling, when selection results exceeding `merge_limit` and there are multiple build steps in incremental index

## Vector indexes
- [fix] Fixed possible buffer overflow in transactions logic in case of multithreading insertion into `HNSW`

# Version 5.11.0 (06.02.2026)
## Core
- [fea] Optimized indexes memory layout for namespaces with large amount of items. Index `IdSet`-structures now produce noticeably less overhead
- [fea] Added support for `JOIN` on `composite`-indexes (i.e. queries like `SELECT * FROM ns1 INNER JOIN (SELECT * ns2) ON ns1.composite = ns2.composite`)
- [fea] Added support for [serial()/now() precepts](readme.md#atomic-on-update-functions) with non-indexed fields
- [fea] Added more optimal `preselect` for `JOIN`-queries in cases, when right namespace is small and right query does not have filtering conditions with `IdSets`
- [fea] Added new `EXPLAIN` format for `SELECT`-queries with [MERGE](fulltext.md#merging-queries-results). Now it contains aggregated timing information and separate explains for each query
- [fix] Fixed [serial()/now() precepts](readme.md#atomic-on-update-functions) with indexed fields, when target `jsonpath` is missing in document
- [fix] Fixed `UPDATE`-queries for indexed fields, when target `jsonpath` is missing in document
- [fix] Fixed indexing of empty arrays after `UPDATE`-queries: previously those arrays won't be selected by `IS NULL` condition
- [fix] Fixed memory leak in `composite`-indexes after particular item update via `UPDATE` query
- [fix] Fixed `UPDATE DROP` for `composite`-index parts, when `jsonpath` of subindex has nested field
- [fix] Fixed `UPDATE`-query interaction with `null`-fields
- [fix] Fixed handling for duplicate `sparse`-indexes in [DISTINCT](readme.md#aggregations) with multiple fields
- [fix] Fixed storage data migration after `Primary key` index update

## Fulltext
- [fea] Changed indexing structure for [typos handling](fulltext.md#typos-algorithm). New structure has noticeably less memory consumption
- [fea] Added support for `ORDER BY ft_composite` created over non-indexed fields
- [fix] Fixed few incorrect interactions between `UPDATE`-queries and `text composite` index with `null`/missing fields

## Vector indexes
- [fix] Fixed situation, when some row IDs in `KNN` results with `range search` could be incorrect (due to missing internal/external index mapping)

## Reindexer server
- [fix] Fixed QPS in [Prometheus-metrics](cpp_src/readme.md#prometheus-server-side) for `SELECT`-queries (after `5.9.0` it was always equal to `UPDATE`-queries QPS)
- [fix] Fixed `columns` list content in HTTP query results response (now it will contain full list of existing columns)

## Face
- [fea] Removed autocomplete from index fields for create/edit index forms
- [fea] Added caching of added float vector data config
- [fea] Deleted `is_appendable` field from index config

# Version 5.10.0 (29.12.2025)
## Core
- [fea] Added [filtering by field length](readme.md#functions)
- [fea] Optimized selection plan for `tree` `sparse`-indexes with `is null`/`is not null` conditions
- [fea] Support multifield sort by `tree` `sparse`-indexes
- [fea] Improved index detection logic for target fields in [update-queries](readme.md#update-queries) in cases, when `jsonpath` does not equal to `index name`
- [fix] Fixed [arrays concatenation](readme.md#concatenate-arrays) for `sparse`-indexes
- [fix] Fixed `assertion throw` for non-existing fields in [forced sort](readme.md#forced-sort)
- [fix] Fixed multiple issues with `collate numeric` [index option](readme.md#index-types-and-their-capabilities): `null`-values handling and space characters handling
- [fix] Fixed original strings content preservation for `collate ascii` and `collate utf-8` (previously those strings could be normalized)
- [fix] Disabled invalid config with multiple `jsonpaths` for [geo indexes](readme.md#geometry)
- [fix] Fixed `update drop` for heterogeneous arrays with `sparse`-indexes
- [fix] Fixed array fields rollback for unsuccessful [update-queries](readme.md#update-queries) in some corner cases

## Fulltext
- [fea] Added [terms concatenation](fulltext.md#base-config-parameters). Enabled by default. Check `EnableTermsConcat` flag and `ConcatProc` value
- [fix] Fixed crash on `null`-values with `enable_preselect_before_ft: true` index option

## Vector indexes
- [fea] Added `embed_input_traffic` and `output_traffic` [prometheus metrics](cpp_src/readme.md#prometheus-server-side) for [auto-embedding](float_vector.md#knn-search-with-auto-embedding)
- [fea] Added `skip_embedding()` precept for vector fields. Check [embedding configuration](float_vector.md#embedding-configuration) for details
- [fix] Fixed [auto-embedding](float_vector.md#knn-search-with-auto-embedding) statistics in `#perfstats` after vector index update

## Replication
- [fea] Added `queued_namespace_syncs` field into `#replicationstats`. It shows current `WAL`/`force`-sync queue size for each node
- [fea] Improved namespaces sync ordering. Now replicator tries to achieve better vectors data sharing
- [fea] Extended [admissible_replication_tokens](replication.md#configuration) functionality: now those tokens may be used on `leader` to protect it from role switch by other node (useful in scenarios, when `follower` has to become new `leader`)

## Go connector
- [fix] Fixed `panic` in case of `inner join` with closed namespace

## C++ connector
- [fea] Added support for array-fields setting via `Item::operator[]`

## Reindexer tool
- [fea] Improved interaction with between [DB dump restoration](cpp_src/readme.md#dump-and-restore-database) and [auto-embedding](float_vector.md#knn-search-with-auto-embedding): auto-embedding will be skipped for existing data


# Version 5.9.1 (23.11.2025)
## Build
- [fea] Added `WITH_BUILTIN_LEVELDB` option into CMakeLists to optionaly merge `libleveldb.a` into `libreindexer.a`
- [fea] Added `VERSION_SUFFIX` option into CMakeLists to parametrize package version string

# Version 5.9.0 (21.11.2025)
## Core
- [fea] Added direct support for nested arrays storing/indexing in `JSON`, `CJSON` and `MsgPack` (i.e. JSONs like this `{ "id": 7, "arr": [ 1, "string", [ 1, 2, 3], { "field": 10 }] }` now may be stored into database)
- [fea] Allowed to sort `null`-values in `hash`-indexes (including `null's` inside arrays). `Nulls`-order is now consistent for different indexes/fields: `null` is considering less than any other value. **This changes behavior for some queries with `sparse tree` indexes: previously `nulls`-order was inconsistent and had depent on the selection plan and index/field type**
- [fea] Added `TagsMatcher's` info into `#memstats`
- [fea] Added fields check according to current `StrictMode` for joined fields inside `ON`-clause
- [fea] Added `Distinct`-support for `composite`-indexes
- [fix] Fixed assertion in ordered queries with `Distinct` over fulltext-indexes
- [fix] Fixed background index optimization in cases, when target index contains `null`-values
- [fix] Fixed `CJSON`-corruption after `UPDATE`-queries with non-existing array indexes

## Fulltext
- [fea] Improved merging logic, when [MergeLimit](fulltext.md#base-config-parameters) is exceeded. Search engine will try to find documents with maximum corresponding terms. This may be slower, but provides better quality. You may set environment variable `REINDEXER_NO_2PHASE_FT_MERGE=1` to disable 2-phase merging and fallback to the old merge logic
- [fea] Supported [select functions](fulltext.md#using-select-functions) for array values in composite indexes
- [fix] Allowed to index `null`-fields in `fulltext composite` indexes

## Vector indexes
- [fea] Added performance metrics for [auto-embedding logic](float_vector.md#knn-search-with-auto-embedding). Check `indexes` performance stats in `#perfstats` namespace for details (make sure, that `perfstats` are enabled in `#config`)
- [fix] Fixed segmentation fault in KNN-queries with `radius`, when target index is empty
- [fix] Disabled vector indexes update/create operations, when namespace does not have PK-index (it could led to disk storage corruption)

## Go connector
- [fea] Added support for nested arrays into `CJSON`-coding/decoding
- [fix] Fixed Transactions with `Update`/`Delete`-queries. Now such transactions will return actual count of items, affected by the queries

## Reindexer server
- [fea] Added [Prometheus-metrics](cpp_src/readme.md#prometheus-server-side) for [auto-embedding logic](float_vector.md#knn-search-with-auto-embedding)
- [fix] Fixed screening in `api/v1/db/:db/namespaces/:ns/meta*` endpoints

## Reindexer tool
- [fix] Fixed screening in `\meta`-calls

## Face
- [fea] Added total for `Memory Statistics` of namespace
- [fix] Fixed issue appeared on `Performance Statistics` refresh
- [fix] Fixed Embedder's URL validation to allow local domains

# Version 5.8.1 (05.11.2025)
## Core
- [fix] Fixed `INNER JOIN` in composition with multicolumn sort by `tree` index and `LIMIT`. Previously, `joined`-array could be missing in the result items, although the result itself was correct

# Version 5.8.0 (23.10.2025)
## Core
- [fea] Added [new EqualPosition syntax](readme.md#search-in-array-fields-with-matching-indexes-using-grouping) to perform grouping conditions over object arrays
- [fea] Added [MERGE support](hybrid.md#merging-queries-results) for hybrid select results
- [fea] Optimized comparator for multifield `Distinct` (for conditions like `Distinct(field1,field2,...)`)
- [fea] Added `Distinct` support for fulltext indexed (works the same way as `Distinct` for regular indexes)
- [fea] Optimized selection plan for empty query results
- [fix] Fixed error handling in `composite`-index update/delete operations
- [fix] Fixed [DSN masking](cpp_src/readme.md#masking) in `#config`-namespace
- [fix] Fixed token's positions in SQL parsing error descriptions
- [fix] Fixed data race in namespaces renaming

## Fulltext
- [fea] Added extra strict validation for non-existing fields/indexes in [fulltext dsl](fulltext.md#text-query-format)

## Vector indexes
- [fea] Added vector's data sharing between multiple query results to reduce peak memory footprint for results, containing vectors

## Replication
- [fix] Fixed possible "split mind" in RAFT-cluster

## Sharding
- [fea] Added forced RAFT-leader elections request after proxying errors during `#replicationstats` request for more stable errors handling
- [fix] Disabled sharding by vector indexes

## Reindexer tool
- [fix] Fixed interactive mode termination after error

## Face
- [fea] Added new `vectors keeper size` field to the Statistics page

# Version 5.7.0 (18.09.2025)
## Core
- [fea] Added support for [sorting](readme.md#sort) with array fields (i.e. `ORDER BY array_field`)
- [fea] Json-paths ordering for [composite indexes](readme.md#complex-primary-keys-and-composite-indexes) was made consistent and now depends on initial json-paths ordering in indexes definition array
- [fea] Improved error messages in cases, when user tries to create new PK-index over the field with duplicated values
- [fea] Optimized dynamic memory allocations count in [JOIN-queries](readme.md#join)
- [fix] Fixed crash during `null`-values handling in [equal_position](readme.md#search-in-array-fields-with-matching-array-indexes)
- [fix] Fixed quotes handling in [sort expressions](readme.md#sort)

## Fulltext
- [fea] Sufficiently optimized ranks merging loop for queries with large relevant results count (up to 25% performance boost according to our [CPP-benchmarks](cpp_src/gtests/bench))
- [fix] Fixed composite fulltext indexes update when target index has individual fields configs
- [fix] Fixed crash when indexing arrays with `enable_numbers_search`
- [fix] Fixed fast-path index update

## Reindexer server
- [fea] Added support for transaction in Protobuf and MsgPack format (in `/api/v1/db/:db/namespaces/:ns/transactions` endpoint)
- [fix] Fixed crash on incorrect JSON for `equal_positions` and `join_query` fields in Query DSL parser
- [fix] Fixed response for [GRPC EnumNamespaces](cpp_src/readme.md#grpc-api) with `onlyNames`-option

## CXX API
- [fea] Added few more safety checks for `client::Reindexer`
- [fix] Fixed handling of nested json-paths in `reindexer::Item::operator[]` (i.e. cases like `item["obj.field"] = 10`)
- [ref] Method `Select(std::string_view sql)` was renamed to `ExecSQL(std::string_view sql)`
- [ref] Removed deprecated `temporary` flag from namespace's `#memstat`

## Deploy
- [upd] Updated base docker image from `alpine:3.21` to `alpine:3.22`

# Version 5.6.0 (29.08.2025)
## Core
- [fea] Added subqueries and `or inner join` support for [UPDATE](readme.md#update-queries-with-inner-joins-and-subqueries) and [DELETE](readme.md#delete-queries) queries
- [fea] Added more informative error message in case of unsuccessful index creation
- [fea] Improved [anti-join](#anti-join) handling (excessive braces do not required anymore)
- [fea] Added more strict validation for incorrect conditions with LEFT JOINS
- [fea] Improved protobuf/msgpack content validation
- [fea] Added more strict validation for [UPDATE-queries](#update-queries) targeting non-array fields
- [fix] Fixed SQL/DSL(JSON) parsing of `NOT`-operator inside JOIN's ON-clause
- [fix] Fixed case-insensitive namespaces names in DSL(JSON) queries
- [fix] Fixed automatic indexes substitution for array-indexes with multiple `jsonpaths` and `sparse`-indexes
- [fix] Fixed compatibility in empty arrays JOINs
- [fix] Fixed incorrect LIMIT handling in queries with combination of array-field [DISTINCT/multi-DISTINCT](readme.md#aggregations) and [forced sort](readme.md#forced-sort)
- [fix] Fixed `matched` field value in `explain` results for conditions with `NOT` operators

## Vector indexes
- [fea] Added automatic fallback in [hybrid query](hybrid.md), when [embedder](float_vector.md#embedding-configuration) is not available. This query will be executed as pure fulltext query without KNN-part
- [fix] Fixed incorrect handling of the deleted vectors by [KNN-conditions](float_vector.md#knn-search) with `radius`
- [fix] Changed [embedders](float_vector.md#embedding-configuration) validation logic to avoid indexes creation error on startup

## Replication
- [fea] Added proxying for UPDATE and DELETE queries with subqueries and inner joins

## Reindexer tool
- [fea] Added [storage conversion tool](cpp_src/readme.md#converting-storage-type-for-existing-database)

## Deploy
- [upd] Added deployment for `debian:13` (trixie)
- [upd] Removed deployment for `debian:11` (bookworm)

## Face
- [fea] Added new fields to fulltext index config (`keep_diacritics`, `min_word_part_size` and `word_part_delimiters`)
- [fix] Fixed ms measure for statistics column titles

# Version 5.5.0 (31.07.2025)
## Core
- [fea] Added support for `INNER JOIN` (as filters) in `UPDATE`/`DELETE`-queries, including queries with self-joins (`UPDATE ns1 SET v=1 INNER JOIN ns1 ON ns1.idx IN ns1.allowed_ids INNER JOIN ns2 ON ns1.prices = ns2.price_id`)
- [fea] Added support for mixed field types (scalars + arrays) into [multifield DISTINCT](readme.md#aggregations)
- [fea] Added support for `JOINs` between null-values
- [fix] Fixed multi-fields sort by `composite` indexes with `tree`-type (i.e. cases with `ORDER BY tree_composite_1, other_filed`)
- [fix] Fixed PK index validation: now it can't be created, if there are duplicated values in the target field

## Vector indexes
- [fea] Change [auto-embedding API](embedders_api.yaml) for more embedding flexibility and future chunking support
- [fix] Fixed data-race in distance calculation in multithread HNSW index
- [fix] Fixed crash in `QueryResults` containing combination of multiple null/non-null vectors fields
- [fix] Fixed error handling in case of inappropriate index update

## Fulltext
- [fea] Added specific handling for composite words with delimiters (e.g., `resident's`, that may be splitted into `resident` and `s`, or `Biot–Savart`, that may be splitted into `Biot` and `Savart`). Check `WordPartDelimiters` and `MinWordPartSize` [config fields](fulltext.md#base-config-parameters). Default value of the `ExtraWordSymbols` was also changed due to this feature
- [fix] Fixed phrase search with `composite fulltext` indexes

## Replication
- [fix] Fixed logical race in async replication role switch of the target follower (may lead to unnecessary resync)
- [fix] Added check for the replication role in `DropNamespace`-call (now follower's namespaces can't be deleted by user, if replication is active)

## Go connector
- [fea] Change interface of `NewReindex()`-call. Now it returns current status in `error` to force user to check DB's status
- [fix] Changed `SetDefaultQueryDebug()` for better corner cases handling

## Reindexer server
- [fea] Support [multifield DISTINCT](readme.md#aggregations) in proto-schemas
- [fix] Fixed integer types support in [Protobuf interface](cpp_src/readme.md#protobuf). **This breaks compatibility with old protobuf clients and requires repeated client generation for the new schema**

## Reindexer tool
- [fea] Added `-n`/`--namespaces` options to specify namespaces list, that will be restored from the dump file
- [fix] Fixed erros output during dump restoration process

## Face
- [fea] Added validation of URL field in Auto-embedding Config form
- [fea] Added blocking of `is_no_column` field for the composite field type
- [fea] Added measures conversion for "String waiting to be deleted size" field
- [fea] Removed default value for `radius` field in vector indexes config
- [fix] Fixed error that appeared on statistics reset

# Version 5.4.0 (27.06.2025)
## Core
- [fix] Added ignore empty sorting expression
- [fix] Fixed invalidation of index cache
- [fix] Added validation of types of arguments of condition `Set` in query
- [fix] Added validation of types of arguments of forced sort
- [fix] Turned off of optimization of forced sort by fulltext index
- [fix] Fixed parsing of invalid item json
- [fix] Added validation of operation `OR` in `join` `ON` statement

## Vector indexes
- [fea] Added [hybrid](hybrid.md) Fulltext and KNN query
- [fea] Added [`radius`](float_vector.md#knn-search) search-parameter in KNN query
- [fea] Added [`radius`](float_vector.md#creation) parameter in KNN index
- [fea] Added [embedding action](float_vector.md#create-embedding-for-existing-documents)
- [fea] Added selective rebuild vector index on the index's config update

## Fulltext
- [fea] Added ignore accent and vocalization marks. Check `keep_diacritics` in the fulltext index config
- [fix] Fixed search by phrase with binary operator

## Replication
- [fea] Removed compatibility with V3-followers
- [fix] Fixed possible `lsn` breaking during `WAL sync`

## Go connector
- [fix] Added support for condition `LIKE` in dsl query parser
- [fix] Added validation of item values types in cjson parser

## Reindexer server
- [fix] Added parameter `width` in `HTTP` method `GET /db/{database}/namespaces/{name}/items`
- [fix] Fixed format of result of `HTTP` method `POST /db/{database}/query`

## Face
- [fea] Added the index name locking during editing
- [fea] Improved validation of the embedding configuration
- [fea] Added the `radius` option to the vector index configuration
- [fix] Fixed the inability to save an item if any of the item fields has a null value
- [fix] Fixed a validation error that made it impossible to clear the Query embedding configuration
- [fix] Fixed an error when canceling selected items for deletion
- [fix] Fixed `max_typos` tooltips
- [fix] Fixed the error of substituting default values of the profiling config

# Version 5.3.0 (27.05.2025)
## Core
- [fea] Added random sorting via `hash()`/`hash(seed)` functions in [sort expressions](readme.md#sort)
- [fea] Added support for exponential numbers in SQL parser
- [fea] Allow to switch index type (from `array` to `scalar` and from `scalar` to `array`) for empty namespaces via `UpdateIndex` interface

## Vector indexes
- [fea] Added optional built-in [auto-embedding cache](float_vector.md#embedding-cache-configuration) with hybrid (RAM+disk) structure
- [fea] Optimize single modification requests for `HNSW` indexes with enabled `multithreading` option. Now they have the same performance as `HNSW`-indexes with disabled `multithreading`
- [fix] Fixed `AVX512` implementation of `L2` distance calculation for some specific dimensions count

## Replication
- [fix] Fixed possible hanging/timeout in `set_leader_node` config action

## Sharding
- [fix] Fixed incorrect sorting by expressions in distributed queries

## Reindexer server
- [fix] Fixed race in connections Listener during server termination

## Reindexer tool
- [fea] Added multithreading into dump restoration process. This allows to restore dumps with multiple namespaces 2.5-3 times faster if network is good enough
- [fea] Added optional transactions into dump restoration process (`--txsize` option). This allows to speedup dumps restoration on local hosts a little more

## Go connector
- [fea] Improved parsing for `ttl`-index tags. Now `expire_after=xxx` option may be combined with any other options (like `dense` or `is_no_column`)
- [fix] Fixed [events stream](readme.md#events-subscription) drop on idle connections

## Build
- [fea] Added `uninstall` target for `make`

## Face
- [fea] Added default configs requests from the backend
- [fea] Added new fields for auto-embedding cache to `Statistics` -> `Memory`
- [fix] Fixed items view on using query with `like`
- [fix] Fixed Vector values disappearing issue that appeared on items deleting
- [fix] Fixed result value view on using query with `distinct`

# Version 5.2.1 (16.05.2025)
## Core
- [fix] Fixed [forced sort](readme.md#forced-sort) with `sparse` indexes

## Fulltext
- [fix] Fixed zero `rank` values in cached fulltext results

## Replication
- [fix] Added missing timeouts into replication requests/connections

## Reindexer server
- [fix] Fixed conflict between `OpenSSL's` handshake and connection rebalancing. Previously, this could lead to connections hanging

## Go connector
- [fix] Added missing `is_sortable` and `conditions` fields into `IndexDescription`. Information in these fields was actualized according to the current indexes behavior

# Version 5.2.0 (29.04.2025)
## Core
- [fea] Added support for `distinct` with multiple fields (i.e. something like `distinct(field1, field2, field3)`)
- [fea] Allowed `null`-values inside `IN()`-clause (they automatically will be transformed into `OR IS NULL`)
- [fea] Made `IS NULL`/`IS NOT NULL` behavior more consistent between `sparse`-indexes and `non-indexed`-fields. Check [readme](readme.md#null-values-filtration) for more details
- [fea] Added extra validation for `sprase` indexes. Previously incorrect values in those indexes were silently ignored and from now they will produce errors on insertion
- [fix] Fixed crash in vector index during `index drop` operation
- [fix] Fixed timings calculations in `#perfstats`/`#queriesperfstats`
- [ref] Changed `Connect()`-method behavior. Now this call is required before any other database calls. **This may require changes in C++ code, that uses Reindexer**

## Replication
- [fea] Added optional [replication_token](replication.md#configuration) mechanism for extra validation
- [fea] Added execution timeouts for all replication's queries
- [fix] Fixed possible transaction's steps reordering in synchronous cluster proxy

## Reindexer server
- [fea] Added `GET /api/v1/db/default_configs` method to get default config JSONs
- [fix] Fixed possible heap-use-after-free during RPC server termination
- [fix] Fixed segfault in case of incorrect items format

## Go connector
- [fea] Added `DBMSVersion`-method to get builtin/remote `reindexer` version
- [fea] Added [events](readme.md#events-subscription) on `forced`/`WAL` synchronization
- [fea] Added support for multi-fields `distinct`. `AggregationResult` struct was slightly changed. **This requires changes in Go code that uses Distinct: for the single field distinct just take values with 0 index in each slice**
- [fix] Fixed heap-user-after free in `DB.Close()`-call when `ActivityStats` flag was enabled

## Build
- [fix] Updated min cmake versions to fix build with latest `cmake`

## Deploy
- [fea] Added prebuilt package for `fedora:42`
- [upd] Deprecated `fedora:40` repository

## Face
- [fea] Added embedding settings for the `float_vector` index types
- [fea] Disabled the `is_no_column` flag for `sparse`-indexes
- [fea] Changed the `is_no_column` flag visibility from disappearing to disabling
- [fix] Fixed the Save button on the Config form after switching to the Schema tab

# Version 5.1.0 (07.04.2025)
## Core
- [fea] Added separate `is_no_column` index option, which allows to disable column subindex (previously this option was included into `is_dense`)
- [fix] Fixed race on concurrent creation of the same namespace by multiple users/replication
- [fix] Fixed crash in strings comparator for `sparse`-indexes
- [fix] Fixed timeout handling in `UPDATE`-queries
- [fix] Disallowed to create `sparse PK` indexes

## Vector indexes
- [fea] Allow to use empty/null vector values in `UPDATE`-queries with `set`
- [fea] Added support for `IS NULL`/`IS NOT NULL` conditions with indexed vector fields
- [fea] Added [autoembedding logic](float_vectors.md#embedding-configuration) with external user's service for single documents insertion/modification, transactions and [SELECT-queries](float_vectors.md#knn-search-with-auto-embedding)
- [fix] Fixed race in concurrent deleted point reusing in `HNSW` multithread transactions
- [fix] Fixed vector index rebuild on config update

## Replication
- [fix] Fixed replicated `WAL` size on the `follower` after `force sync`

## Reindexer server
- [ref] Removed `autorepair` logic and related flags due to undesirable side effects. LevelDB's repair call could lead to sufficient storage slowdown, so any repair operations should be intentionally called via `reindexer_tool`

## Go connector
- [fix] Fixed possible `heap-use-after-free` in background results recycling logic after database closing (in `builtin`/`builtinserver` modes)
- [fix] Fixed possible `heap-use-after-free` in `UnsubscribeUpdated()`-call during `builtinserver` termination

## Face
- [fea] Added `sync_state` labels for async and sync replications
- [fea] Added new NC config fields: `ann_storage_cache_build_timeout_ms` and `tx_vec_insertion_threads`
- [fea] Added new parameters for the `float_vector` index
- [fea] Added `is_no_column` field to Indexes
- [fix] Added info message about exceeding the acceptable MAX_SAFE_INTEGER value
- [fix] Blocked unnecessary scheme saving

# Version 5.0.1 (13.03.2025)
## Core
- [fix] Fixed incorrect aggregations (`min`, `max`, `avg`, `sum`) interaction with [force sort](readme.md#forced-sort)/`hash`-index sort and `LIMIT`
- [fix] Fixed undefined behaviour in one of the background threads (it was the reason of the stalls on `Windows`-platform)
- [fix] Fixed OSX build for `python` connector

## Vector indexes
- [fix] Fixed `cosine` normalization coefficient update in `HNSW` after corresponding vector reuse
- [fix] Fixed multithread `HNSW` transactions with empty/null vector values
- [fix] Fixed multithread `HNSW` transactions with multiple updates of the same item
- [fix] Fixed possible incorrect `DELETE`-queries handling in multithread `HNSW` transactions
- [fix] Fixed data race in multithread `HNSW` transactions after deleted vector reuse

## Face
- [fix] Fixed issue on the item list getting with checked `with_vectors` field
- [fix] Changed disabled selectors background
- [fix] Changed some column titles on the `Statistics` -> `Memory` -> `NS` (RU version)
- [fix] Fixed displaying of aggregation fields view

# Version 5.0.0 (04.03.2025)
## Core
- [fea] Added `HNSW`, `IVF` and `bruteforce` indexes for [ANN-search](float_vector.md)
- [fea] Optimized internal memory layout for [key_strings](cpp_src/core/payload/readme.md#key_string) (allows to reduce memory consumption for each indexed string and each unique `-tuple`)
- [fea] Added separate CJSON tag for float values for more effective memory consumption and JSON serialization (CPP/Go-bindings will use it automatically)
- [fix] Fixed internal meta flush on namespace close (fixes false positive warning about datahash missmatch on database load)
- [fix] Fixed incorrect `DISTINCT`, [force sort](readme.md#forced-sort) and `LIMIT` interaction
- [fix] Fixed incorrect `force sort` and `always_false` virtual query entry interaction
- [fix] Fixed possible `heap-use-after-free` error in documents with deep nested object-arrays
- [fix] Fixed `segfault` on attempt to create array value with `precept`

## Replication
- [fix] Disabled buggy statement-based replication for `DELETE`-queries
- [fix] Fixed WAL references cleanup for `TRUNCATE`-queries and `DELETE`-queries

## Reindexer server
- [fea] Added `--version` flag to output version information
- [fea] Migrated to `openapi 3.0.1` in [REST API description](cpp_src/server/contrib/server.yml)

## Reindexer tool
- [fea] Added `--version` flag to output local version information and `\version` command to output remote server version information
- [fix] Fixed `with_shard_id` env behavior

## Go connector
- [fea] Added support for tags related to `vector indexes` configuration
- [fix] Fixed nil-values handling in item modification operations (`Insert`, `Delete`, etc.)

## Build
- [upd] Updated to C++20

## Deploy
- [fea] Enabled `ENABLE_V3_FOLLOWERS` flag for all prebuilt packages (this flag allows to Reindexer v5 to be a `leader` for Reindexer v3 followers). This is temporary functionality
- [upd] Deprecated deploy for `ubuntu:20.04` packages
- [upd] Packages were renamed to `reindexer-dev` and `reindexer-server` (without explicit major version)

## Face
- [fea] Added new Field type: float_vector.
- [fea] Renamed fulltext_size to indexing_struct_size on the Memstats page
- [fea] Added the "Vector fields" toggle to get the Vector fields
- [fix] Fixed the Index configuration filling for non-text and non-vector indexes
- [fix] Fixed the namespace name position in the page title

# Version 4.20.0 (04.02.2025)
## Core
- [fea] Optimized indexed strings memory layout (each unique indexed string now requires 20-36 bytes less memery, depending on platform)
- [fea] Optimized non-built btree-index selection
- [fea] Optimized selections with large documents count in results
- [fea] Reduced allocations count in inserts/upserts and select-queries
- [fea] Changed index compatibility check in `AddIndex`: now `dense` and `regular` indexes are treated compatible
- [fix] Fixed parsing for [EQUAL_POSITION](readme.md#search-in-array-fields-with-matching-array-indexes) with brackets in SQL

## Replication
- [fea] Improved full sync performance for namespaces with large amount of empty documents

## Reindexer server
- [fix] Added more TCP-requests format checks
- [fix] Fixed [server.yml](cpp_src/server/contrib/server.yml) format errors

## Go connector
- [fea] Added support for absolute path on Windows platforms in `builtin`-binding

## Build
- [fix] Fixed build for ARM docker image

## Ported
- [fea/fix] Ported all the fixes and features from [v3.31.0](https://github.com/Restream/reindexer/releases/tag/v3.31.0)

# Version 4.19.0 (17.12.2024)

## Core
- [fea] Added automatic masking for reindexer user's credentials in log files and cluster/sharding JSON's (except for `async_replication`-config in `#config`-namespace)
- [fix] Fixed assertion on attempt to use 'null'-values with `=`, `IN()`, `<`, `>`, `<=`, `>=` and `RANGE()` operators

## Replication
- [fea] Optimized memory footprint for online-updates queue

## Reindexer server
- [fea] Added `OpenSSL` support for HTTP-server (`https`) and RPC-server (`cprotos`). [Read more...](cpp_src/readme.md#tls-support)
- [fea] Added special user roles `sharding` and `replication` with all required rights and restrictions for corresponding scenarios
- [fea] Added support for SHA256/SHA512-based encryption for user's passwords in `users.yml`. [Read more...](cpp_src/readme.md#authentication)
- [fea] Added HTTP method `GET api/v1/user/role` to check current user's role
- [fix] Fixed possible update buffer overflow for [events subscription](readme.md#events-subscription) in TCP-mode

## Ported
- [fea/fix] Ported all the fixes and features from [v3.30.0](https://github.com/Restream/reindexer/releases/tag/v3.30.0)

## Face
- [fea] Added `column_size` field to the Memory table
- [fea] Added `splitter` field to the Full text index config
- [fix] Fixed wrong info message about disabled statistics when the database didn't have Namespaces
- [fix] Fixed last row position in the Memory table
- [fix] Fixed wrong input field clearing on cache settings page
- [fix] Fixed sort order icon on the tables
- [fix] Fixed Replication Statistics table behavior on tabs switching
- [fix] Fixed data saving in JSON view on the Fulltext index settings page

# Version 4.18.0 (31.10.2024) *beta*
## Replication
- [fix] Fixed possible origin LSN missmatch in snapshots during WAL/Force syncs

## Reindexer server
- [fix] Fixed logical operations (`or`, `not`) parsing in JSON DSL joined queries

## Ported
- [fea/fix] Ported all the fixes and features from [v3.29.0](https://github.com/Restream/reindexer/releases/tag/v3.29.0)

## Face
- [fea] Added disabled mode for selectors on NS config page
- [fix] Fixed `shard_id` filter on the Items table after the Item editing
- [fix] Fixed scroll position on NS menu 
- [fix] Fixed the issue related to NS config changes saving on tabs switching
- [fix] Fixed duplicated requests on Indexes and Items pages

# Version 4.17.2 *beta* (19.09.2024)
## Core
- [fix] Fixed data race in cached comparators (`joins cache` may cause incorrect comparators deletion)
- [fix] Changed `select fields filters` behavior: incorrect fields in the filter will be ignored (instead of full filter reset)

## Go connector
- [fix] Unexported fields and fields, marked with `"json":-`, will not create indexes anymore (including nested ones). Check updated example [here](readme.md#nested-structs)
- [fix] Unexported fields, marked with `joined` now produce explicit error (previously such fields silently did not work)

## Deploy
- [fea] Added `RedOS 8` prebuilt packages

## Face
- [fea] Changed column tooltips on `Statistics->Queries` page
- [fea] Grouped slow log settings on `Database config` page
- [fix] Fixed the `JOIN` links in `Explain result` table

# Version 4.17.1 *beta* (05.09.2024)
## Core
- [fix] Fixed pagination for `MERGE` fulltext queries. Previously those queries could return duplicates on different pages due to missing ordering guarantees
- [fix] Fixed fields filters serialization for `DISTINCT` aggregations (affects SQL logging only)
- [fix] Temporary disabled default values logic for indexed fields from v4.16.0 - this logic may cause stability issues and will be reworked in further releases
- [fix] Add extra check for composites indexes substitution
- [fix] Fix composites substitution after indexes update

## Reindexer tool
- [fix] Fixed crash in `\quit`-command after previous errors
- [fix] Fixed crash in `git bash` on `Windows` platforms

## Face
- [fea] Added RU language in UI
- [fea] Changed BM25 settings layout
- [fea] Added new documentation links
- [fix] Fixed database deletion
- [fix] Fixed default value of the stop words in fulltext config
- [fix] Fixed default value of the rtree-indexes in item creation tab
- [fix] Fixed last namespace displaying
- [fix] Fixed the issue with removing of 'Statistics -> Replication' table on the page reloading
- [fix] Renamed 'Stat(ms)' field on Replication page
- [fix] Fixed XSS vulnerability in table view

# Version 4.17.0 *beta* (16.08.2024)
## Core
- [fea] Updated [logging library](https://github.com/gabime/spdlog) to v1.14.1 and [formatting library](https://github.com/fmtlib/fmt) to v11.0.2
- [fea] Optimized log level checks to avoid excessive serialization in core logs
- [fea] Added support for [array_remove](readme.md#remove-array-elements-by-values) with scalar values in SQL
- [fea] Added support for [array_remove](readme.md#remove-array-elements-by-values) with non-integral values
- [fix] Disabled default values creation for object array indexes to avoid Go/Java connectors incompatibility
- [fix] Fixed sorted JOIN-subqueries over optimized `tree`-indexes with unordered conditions

## Reindexer server
- [fix] Fixed [docker's](https://hub.docker.com/r/reindexer/reindexer) SEGFAULT on M1 CPU
- [fix] Disable network compression on Windows (it some cases it may lead to crashes)

## Reindexer tool
- [fix] Fixed possible hang in interactive mode on Windows
## Replication
# Version 4.16.0 *beta* (26.07.2024)

## Reindexer server
- [fea] Added RPC API for updates subscription

## Go connector
- [fea] Added database [events subscription](readme.md#events-subscription)

## Sharding
- [fea] Improved errors handling in proxied transactions

## Ported
- [fea/fix] Ported all the fixes and features from [v3.25.0](https://github.com/Restream/reindexer/releases/tag/v3.25.0), [v3.26.0](https://github.com/Restream/reindexer/releases/tag/v3.26.0) and [v3.27.0](https://github.com/Restream/reindexer/releases/tag/v3.27.0)

## Deploy
- [fea] Added build for Ubuntu 24.04
- [ref] CentOS 7 reindexer repo is no longer supported due to CentOS 7 EOL

## Face
- [fea] Increased max allowed value of the `position_boost` field
- [fea] Added "Minimum preselect size for optimization of inner join by insertion of filters" field to NS config 
- [fea] Added `UUID` index type to PK options
- [fix] Fixed the issue related to Aggregation result displaying
- [fix] Fixed the pagination issue
- [fix] Fixed the console issue in Meta section
- [fix] Fixed Explain tab layout on SQL result page
- [fix] Fixed placeholder layout for "Forced sort values" field and filer condition on Query Builder page
- [fix] Fixed icons and tabs layout on NS page
- [fix] Fixed "Tags" input layout in Index config modal 
- [fix] Fixed default value for array fields
- [fix] Fixed tabs layout on NS page after Explain request
- [fix] Fixed input width in the settings

# Version 4.15.0 *beta* (22.04.2024)

## Core
- [fea] Optimized comparators execution logic to avoid excessive runtime checks
- [fea] Rewritten comparators for the composite indexes. The new version does not extract fields from the tuple in each iteration. Overall performance boost for queries with composite conditions is up to ~40%
- [fea] Added extra column subindex for the `hash`/`tree`-indexes. It requires extra memory, but gives ~20-50%% overall speedup (depending on the indexes' selectivity). The column subindex may be disabled with the `dense` index option
- [fea] Optimized general sorting logic for the `hash`/`store`-indexes: now it uses column subindexes if possible for the cache efficiency. In some cases this approach provides up to 45% performance gain for the low-selectivity indexes
- [fea] Added extra column subindex for the `string` `store(-)` indexes. Previously `store(-)` indexes have used the column for `int`, `int64`, `double`, `uuid` and `bool` types only. The column subindex may be disabled with the `dense` index option
- [fix] Fixed types conversions for non-index fields in the select queries

## Go connector
- [fix] Fixed `WhereUUID`-method. Now it works for non-index fields too

## Ported
- [fea/fix] Ported all the fixes and features from [v3.23.0](https://github.com/Restream/reindexer/releases/tag/v3.23.0), [v3.23.1](https://github.com/Restream/reindexer/releases/tag/v3.23.1) and [v3.24.0](https://github.com/Restream/reindexer/releases/tag/v3.24.0)

## Deploy
- [fea] Added [APT-repo](cpp_src/readme.md#altlinux) for `AltLinux P10`

## Face
- [fea] Changed the fonts
- [fea] Added the ability to delete NS Meta data 
- [fea] Added the Cache settings to the NS config
- [fea] Made the new UI component for the pagination
- [fea] Added redirect to the created NS
- [fea] Added the new settings to the Full text config
- [fea] Moved field descriptions to the tooltips on the DB Config page
- [fea] Added Git documentation link for the Bm25 config
- [fea] Improved the layout of the Stop words and Synonyms lists
- [fea] Changed empty data to the null value in the Grid view
- [fix] Fixed the Pin NS button
- [fix] Fixed the search panel layout on the NS page
- [fix] Fixed the incorrect message about the empty result of the Explain operation
- [fix] Fixed caching of the NS config 
- [fix] Fixed inform window that appeared on the Cancel button on the NS Config page
- [fix] Removed ESlint popup
- [fix] Fixed the layout issues on the Index form
- [fix] Fixed "see & edit" link on the Queries Perfstats page
- [fix] Fixed the console issue appeared on the SQL -> Explain query
- [fix] Fixed extra data uploading on the Performance page
- [fix] Fixed the console issues on the add/edit indexes
- [fix] Fixed the mergeLimit variable

# Version 4.14.0 *beta* (22.02.2024)

## Core
- [fea] In C++ `Reindexer::Connect`- call is now thread-safe

## Replication
- [fea] Added more data consistency checks for the force syncs
- [fix] Fixed situation, when some concurrently written documents could be lost during RAFT leader resync in case of leader's switch
- [fix] Fixed possible request timeouts on the user's `set_leader_node` command
- [fix] Fixed possible request timeouts during leadership transition
- [fix] Fixed possible deadlock on the initial leader sync during sharding config synchronization
- [fix] Fixed logical race on the cluster's startup (when some of the user's requests could be handled, while RAFT layer is not initialized yet)

## Sharding
- [fea] Added namespaces' content check during sharding reconfiguration: now it is possible to set sharding config at runtime for non-empty namespace if contents of all the namespaces corresponds to sharding keys distribution
- [fea] Added support for subqueries to the sharded namespaces
- [fea] Added `config_rollback_timeout_sec` into `sharding.conf` (option for debug purposes)

## Ported
- [fea/fix] Ported all the fixes from [v3.22.0](https://github.com/Restream/reindexer/releases/tag/v3.22.0) and [v3.22.1](https://github.com/Restream/reindexer/releases/tag/v3.22.1)

## Face
- [fea] Added the ability to use hot keys to navigate over the UI
- [fea] Changed the Server ID range
- [fea] Added the default values to the config form when the default config is using
- [fea] Upgraded Webpack to 5.х
- [fea] Added the default values to the NS config during the mode changing
- [fea] Added a new tooltip with the UTC converted date to the Timestamp data on the NS Grid 
- [fea] Made yarn upgrade
- [fea] Added Prettify button to the SQL Query
- [fea] Added the subqueries field to the explain mode
- [fix] Fixed Check request
- [fix] Added bottom padding to the Performance Updates chart
- [fix] Fixed the pagination on the SQL query result page
- [fix] Fixed NS config popup opened from the Statistics page
- [fix] Fixed the available column list in the grid settings after NS changing 
- [fix] Fixed the message about the outdated browser version after Chrome upgraded to v120.
- [fix] Fixed the settings panel layout on the Performance page, which was overlapped by the message about the outdated browser version
- [fix] Fixed the table columns auto resizing
- [fix] Fixed the table header width issue that appeared on the table resizing
- [fix] Fixed the table layout that crashed on scrolling
- [fix] Fixed the empty space between the last NS and the Total section on the Memory page
- [fix] Fixed the title changing on the NS page during a new NS creating
- [fix] Fixed the tooltip position in the sidebar menu
- [fix] Fixed “+” button for the Expires after field

# Version 4.13.0 *beta* (22.12.2023)

## Core
- [ref] Deprecated `EnableStorage` API was removed

## Replication
- [fea] Added compatibility mode for the replication. If reindexer v4 was built with `ENABLE_V3_FOLLOWERS` cmake option, it is able to replicate to the reindexer v3 followers (v3.21.0 or newer)

## Sharding
- [fea] Sharding configuration [command](sharding.md#runtime-sharding-configuration) is now works with RAFT-cluster shards (on the empty namespaces)
- [fix] Fixed #config-namespace rollback on the sharding configuration errors

## Go connector
- [fea] Go object cache (LRU) is now able to work with sharded clusters, RAFT-clusters and async replicas 

## Ported
- [fea/fix] Ported all the fixes from [v3.20.0](https://github.com/Restream/reindexer/releases/tag/v3.20.0) and [v3.21.0](https://github.com/Restream/reindexer/releases/tag/v3.21.0)

# Version 4.12.0 *beta* (13.10.2023)
## Sharding
- [fea] Added [commands](sharding.md#runtime-sharding-configuration) for the runtime sharding configuration (on the empty namespaces)

## Go connector
- [fix] Fixed potential deadlock in builtin binding, when `SetLogger` method is called multiple

## Ported
- [fea/fix] Ported all the fixes from [v3.17.0](https://github.com/Restream/reindexer/releases/tag/v3.17.0), [v3.18.0](https://github.com/Restream/reindexer/releases/tag/v3.18.0) and [v3.19.0](https://github.com/Restream/reindexer/releases/tag/v3.19.0)

## Face
- [fea] Improved the drop-down section behavior on the Query builder page
- [fea] Added a link to the online documentation
- [fea] Added new proc settings to the Index config
- [fea] Changed the scale window icon for textareas
- [fea] Added the background color to the Close icon in the search history on the Namespace page
- [fea] Improved the buttons' behavior on the Query builder page
- [fea] Added the database name size limit
- [fea] Added the ability to use spaces for JSON paths
- [fea] Changed the numeric values position in the Grid
- [fix] Fixed the columns' settings resetting after the Perfstats page reloading
- [fix] Removed the double requests on the Perfstats page
- [fix] Fixed the JSON Paths tooltip description
- [fix] Fixed the pie chart position in Safari
- [fix] Fixed the popup window size for the long text
- [fix] Fixed the bottom padding on the statistics legend window
- [fix] Fixed the modal window to inform about disabled memory statistics
- [fix] Fixed the filter removal
- [fix] Fixed the filter result page when the filter is removed
- [fix] Fixed the redirect to the wrong page after all items were removed
- [fix] Fixed the Statistics chart for undefined replication.wal_size
- [fix] Fixed the column set for the namespace items during the namespace switching
- [fix] Fixed the JSON paths view for values included spaces
- [fix] Changed the value format for width on the integer for sqlquery 
- [fix] Fixed the bug related to the query history on the Namespace Items list 
- [fix] Fixed the column titles in the table settings menu on the Performance page
- [fix] Added the validation of the negative values for the index settings
- [fix] Fixed the SQL query result table
- [fix] Fixed the aggregation panel
- [fix] Fixed the items sorting 
- [fix] Fixed the last column settings

# Version 4.11.0 *beta* (09.06.2023)
## Server
- [fix] Fixed HTTP-transactions timeout handling

## Replication
- [fix] Fixed SEGFAULT on 'set_leader_node'-command, when RAFT cluster is not configured

## Face
- [fix] Fixed the issue with the total section of the Memory/Grid table appeared on scrolling
- [fix] Added the tab choice to the local storage on the Statistics-> Replication page

## Ported
- [fea/fix] Ported all the fixes from [v3.15.0](https://github.com/Restream/reindexer/releases/tag/v3.15.0) and [v3.16.0](https://github.com/Restream/reindexer/releases/tag/v3.16.0)

# Version 4.10.1 *beta* (05.04.2023)
## Core
- [fix] Reduced preselect limit for joined queries (previous values from v4.10.0 could cause some performance issues)

## Ported
- [fix] Ported all the fixes from [v3.14.1](https://github.com/Restream/reindexer/blob/v3.14.1/changelog.md#version-3141-31032023) and [v3.14.2](https://github.com/Restream/reindexer/blob/v3.14.2/changelog.md#version-3142-05042023)

# Version 4.10.0 *beta* (25.03.2023)
## Core
- [fix] Fixed cost calculation for 'between fields' comparators

## Reindexer server
- [fix] Fixed server connections drops after outdated Close() call from RPC-client

## Go connector
- [fix] Fixed client connections drops after some queries time outs (CPROTO)

## Replication
- [fix] Fixed server ID validation

## Sharding
- [fea] Changed default sorting order for distributed query results. If explicit sort was not requested, results will be sorted by shard IDs
- [fix] Fixed reconnect between shards with RAFT cluster in case, when shard config does not contain all the RAFT nodes

## Ported
- [fea/fix] Ported all the features and fixes from [v3.13.2](https://github.com/Restream/reindexer/blob/v3.13.2/changelog.md#version-3132-23022023) and [v3.14.0](https://github.com/Restream/reindexer/blob/v3.14.0/changelog.md#version-3140-18032023)

## Face
- [fea] Added the information about supported browsers
- [fea] Replaced 'Create new database' label to the Choose a database in the main menu
- [fea] Forbade entering cyrillic symbols for DB and NS titles
- [fea] Added the ability to rollback to the default DB config
- [fea] Improved the filtering on the Namespace page
- [fea] Replaced the empty page with the inform message on the Meta page
- [fea] Disabled the Create NS button if none DB exists
- [fea] Added the ability to export the SQL result in CSV
- [fea] Added the settings of the slow requests logging to the NS config
- [fea] Fixed the ability to change the Item limit on the page if it exceeds the item total
- [fix] Added the redirect from a selected namespace to the index page during the DB changing
- [fix] Fixed the pagination on the Connections page
- [fix] Fixed minor issues with Queries Perfstats and Explain features
- [fix] Fixed the filtered list of Namespaces on the Memory page
- [fix] Fixed the item list after removing of all items on a page
- [fix] Fixed the displaying of the empty and fact result at the same time
- [fix] Fixed the redirect to the Explain page during loading new items on the List and Grid list on the QUERY -> SQL page
- [fix] Fixed the error appeared on the list resizing on the Query Builder page
- [fix] Fixed the infinity requests to namespaces on the Config page
- [fix] Fixed boolean values displaying in the Grid view 
- [fix] Fixed the validator of the tag field
- [fix] Fixed the error on the Explain page
- [fix] Fixed issues with the Position boost
- [fix] Replaced the step from 0.001 to 0.05 for input fields
- [fix] Fixed the sorting pointer icon on the Queries table
- [fix] Fixed the column settings for the Statistics table
- [fix] Improved the Statistics UI
- [fix] Fixed the SQL -> truncate response

# Version 4.9.0 *beta* (26.01.2023)
## Core
- [fix] Fixed potential memory access error on cluster's termination

## Sharding
- [fea] Added support for range-based based shard configs (check [sharding config example](cpp_src/cluster/sharding/sharding.conf) for details)
- [fix] Fixed distributed multishard queries for namespaces with upper case names

## Go connector
- [ref] Added version postfix to the modules' name (.../reindexer -> .../reindexer/v3)

## Ported
- [fea/fix] Ported all the features and fixes from v3.13.0 and v3.13.1

## Build/Deploy
- [fea] Switched Fedora's versions for prebuilt packages to Fedora 36/37

## Face
- [fea] Added the bulk deleting items on the list
- [fea] Changed the lifetime of the editing form for the Item adding operation
- [fix] Fixed collapsing/expanding details for the list items after the page changing
- [fix] Changed the double quotes with the quotes for strings in json-view-tree
- [fix] Fixed the Index list displaying after the DB removing

# Version 4.8.0 *beta* (27.12.2022)
## Core
- [fea] Added logging for slow queries and transactions (check `profiling.long_queries_logging` section in `#config`-namespace)

## Reindexer server
- [fix] Fixed connections balancing and threads creation in default (shared) mode
- [fix] Fixed cleanup for balancing mode for reused connections

# Version 4.7.0 *beta* (13.12.2022)
## Replication
- [fea] Added `online_updates_delay_msec` param for async replication config. It significantly improves online updates batching and reduces CPU consumption for async online-replication.
- [fea] Added config-action `set_log_level` and config-option `log_level` for sync/async replication to control replication logs independently from the main logs.
- [fea] Improved overall online-replication performance
- [fix] Fixed stacking on local namespaces requests, when cluster leader is not chosen
- [fix] Fixed compression flag (it was also fixed for C++ Reindexer's client)

## Build/Deploy
- [fea] Added support for RedOS 7

## Face
- [fea] Added tooltips to the sidebar buttons
- [fea] Renewed the Onboarding UI
- [fea] Replaced the scroll component with the vue-scroll one
- [fea] Removed the "Pended updates" field from Statistics->Connections
- [fea] Added strings_waiting_to_be_deleted_size to Statistics -> Memory for NC
- [fea] Added the data-test attribute
- [fea] Added tooltips to the action bar on the Namespace page
- [fea] Added a default value for Rtree type
- [fea] Made visible the default options of namespaces
- [fix] Fixed console errors appeared on hover for the Client cell in the Current Statistics
- [fix] Fixed disappearing of the Item table part on the Namespace page
- [fix] Fixed sending NULL value for max_preselect_part
- [fix] Removed use of obsolete libraries
- [fix] Fixed the column width resizing on the page reloading
- [fix] Fixed the Expand/Collapse actions for lists
- [fix] Fixed the Collapse all button on the Namespace page
- [fix] Fixed the Statistics menu pointer

## Ported
- [fea/fix] Ported all the features and fixes from v3.11.0

# Version 4.6.1 *beta* (17.11.2022)
## Go connector
- [fea] Add go.mod file with dependencies versions
- [ref] Cproto binding now requires explicit import of the `_ "github.com/restream/reindexer/bindings/cproto"`-module

## Repo
- [ref] Move benchmarks into separate [repository](https://github.com/Restream/reindexer-benchmarks)

# Version 4.6.0 *beta* (11.11.2022)
## Sharding
- [fix] Fix sorting in distributed queries for cases, when json path is not equal to index's name

## Core
- [fea] Totally replace deprecated CPP-client with the new one

## Reindexer server
- [fea] Add new logic for shared thread pool, which allows to create thread on request. Dedicated mode is no longer required for cluster and sharding anymore
- [fea] `enable-cluster` flags was deprecated. Cluster does not need any explicit options now

## Reindexer tool
- [fix] Fix 'binary buffer broken' error on large proxied selects

## Face
- [fea] Add the Namespace settings button to the Namespace list
- [fea] Add the ability to pin Namespaces in the Namespace list
- [fea] Add the enable_preselect_before_ft option to the indexconfig
- [fea] Improve the Precepts UI
- [fea] Make the "Gear" button visible for tables
- [fea] Redesign the Statistics->Memory page
- [fea] Redesign the Statistics->Performance page
- [fea] Improve snackbars view
- [fea] Redesign the feature of the column resizing
- [fix] Fix UI availability with DB config issues
- [fix] Fix a misprint in the database config
- [fix] Fix the issue with Scroll on the Statistic page
- [fix] Fix the title of the index editor
- [fix] Remove the search bar from the Indexes page

## Ported
- [fea/fix] Port all features and fixes from v3.9.0, v3.9.1, v3.10.0

# Version 4.5.0 *beta* (21.09.2022)
## Sharding
- [fea] Optimize proxying (proxying via raw buffers)

## Reindexer client
- [fea] Optimize status request

## Go connector
- [fea] Add sharding support for `builtinserver`
- [fix] Fix potential connection leak

## Face
- [fea] Increase cache life-time of a few resources basing on Google recommendation
- [fea] Add strict_mode to the NS config
- [fix] Fix the uptime issue
- [fea] Add `max_areas_in_doc`, `max_total_areas_to_cache`, `optimization` to Indexes
- [fea] Add `index_optimizer_memory`, `tracked_updates_size` to Statistics -> Memory
- [fea] Improve the Precepts UI
- [fea] Add the pagination instead of the 'load more' feature
- [fix] Fix the value array clearing
- [fix] Change column headers on the Statistics -> Queries page
- [fea] Add a flag of the server unavailability 
- [fea] Add the parsing of the 500 code response in the log
- [fea] Add `sync_storage_flush_limit` to the config
- [fix] Fix the column list for the grid view on the Statistics -> Memory page
- [fea] Add the description of the 5хх codes to the message body

## Ported
- [fea/fix] Port all features and fixes from v3.7.0, v3.8.0

# Version 4.4.0 *beta* (29.06.2022)
## Core
- [fea] Add 'last error' field into replication statistics
- [fix] Fix replicas network status logic

## Sharding
- [fea] Add sorting support for distributed (sharded) select queries
- [fea] Add aggregation support (min, max, sum) for distributed (sharded) select queries
- [fea] Make transactions' proxying asynchronous
- [fea] Add multithreading support for sharding proxy
- [fea] Add activity statistics support for sharding and cluster proxy
- [fea] Add parallel execution for distributed (sharded) select queries

## Reindexer tool
- [fea] Add #shard_id field for sharded select results

## Face
- [fea] Add `with_shard_ids` param to Items query
- [fix] Fix the default shard displaying
- [fix] Fix the limit in the request of the items on the SQL page
- [fix] Fix the NavigationDuplicated error

## Ported
- [fea/fix] Port all features and fixes from v3.6.0, v3.6.1(v3.6.2)

# Version 4.3.0 *beta* (24.05.2022)
## Core
- [fea] Improve cluster/sharding proxy performance (+add multiple proxying threads support)
- [fea] Add `local` keyword to SQL syntax. This allows to disable sharding proxying via SQL
- [fea] Add `from_sync_leader` mode for async replication from cluster. In this mode async namespaces will always be replicated from current sync cluster leader
- [fea] Improve tmp namespaces autoremove logic
- [fix] Fix `set_leader` behavior
- [fix] Fix `count` and `count_cached` aggregation for distributed sharding requests
- [fix] Fix reconnect interval for replicator

## Reindexer server
- [fea] Add `with_shard_ids` option for `GET /db/{database}/namespaces/{name}/items`. Allows to get `#shard_id` for each item

## Go connector
- [fix] Fix context timeout/deadline handling for cproto connect

## Face
- [fix] Fix sharding indexes duplication in indexes tab
- [fix] Remove old replication settings page
- [fix] Fix `current shard` switch
- [fix] Fix fulltext index config settings

## Ported
- [fea/fix] Port all features and fixes from v3.3.3, v3.4.0, v3.5.0 and v3.5.2

# Version 4.2.1 *beta* (14.03.2022)
## Core
- [fix] Fix compatibility with builtin java connector
- [fix] Fix error handling in queryresults iterator

# Version 4.2.0 *beta* (20.02.2022)
## Core
- [fea] Add sharding support. Check [sharding.md](sharding.md) for details
- [fea] Add support for mixed replication setups (now it's possible to replicate some the sync cluster namespaces asynchronously)
- [fix] Now transactions will return error on commit, if there were any errors in previous operations with this transaction

## Build
- [fea] Add build for debian-11 (bullseye)

## Reindexer tool
- [fea] Add different modes for \dump to support sharding

## Go connector
- [fea] Add support for sharding in LRU cproto items cache
- [fix] Fix LRU cproto items cache invalidation

## Face
- [fea] Add sharding support
- [fix] Fix 'explain' visualization for queries with facet()

# Version 4.1.0 *beta* (25.01.2022)
## Core
- [fea] Optimize tags updates replication
- [fea] Add multiple connections to cluster proxy to improve parallel proxying

## Reindexer server
- [fix] Fix vector overflow in json-parsing (when json ends with '\n')

## Go connector
- [fea] Add different reconnect strategies for async and sync cluster setups

## Docker
- [fea] Add flags for http timeouts

## Face
- [fix] Fix the issue with the Replication page opening

## Ported
- [fea/fix] Port all features and fixes from v3.2.6, v3.3.0, v3.3.1 and v3.3.2

# Version 4.0.0 *beta* (15.11.2021)
## Core
- [fea] Add synchronous replication support (RAFT-like cluster)
- [fea] Rewrite asynchronous replication logic

*WARNING*: This release breaks compatibility for replication and requires reconfiguration [replication.md](replication.md)
Storages for v3 and v4 are compatible in both ways.

## Face
[fea] Add replication statistics

# Version 3.2.5 (30.10.2021)
## Build
- [fix] Fix building in directories, containing dots (also fixes homebrew installation)

# Version 3.2.4 (14.10.2021)
## Core
- [fix] Fix memory leak in SetObject for non-index fields
- [fea] Optimize join queries with filters in both main and joined query
- [fix] Fix join queries SQL serialization
- [fix] Fix join queries with '<', '<=', '>' and '>=" operators in join condition

## Reindexer tool
- [fix] Fix \quit command

## Face
- [fea] Changed position of the Config menu for Namespaces
- [fix] Changed the log level input with selector
- [fea] Added the possibility to keep synonyms with spaces
- [fix] Removed excess requests in the tutorial
- [fix] Fixed the message popup position
- [fea] Changed the first item in the list view with namespace_<pk_name>_<pk_value>
- [fix] Fixed the set of columns on Statistics after forwarding from a Namespace
- [fix] Fixed the displaying of the enabled columns on Statistics -> Performance
- [fix] Fixed the format of the "start-time" value on the index page
- [fix] Fixed the scroll that appeared on the SQL page after enabling the disabled columns
- [fix] Fixed the long-name issue in the popup of the namespace deleting

# Version 3.2.3 (27.08.2021)
## Core
- [fix] Fixed indexes for client stats
- [fix] Fixed optimization cancelling for concurrent queries
- [fix] Do not rebuild composite indexes after update
- [fix] Removed TSAN suppression for tests

## Face
- [fea] Added tooltips to Grid columns
- [fea] Changed the DB Config menu position
- [fix] Fixed the issue with an empty table appearing on the Query result page after another query applying
- [fea] Added the ability to create PK during the Namespace creation
- [fix] Removed incorrect functions of editing and deleting items on the SQL result page
- [fix] Fixed the issue with the "Top-up" button
- [fix] Fixed the 'Desc' sorting on Statistics -> Grid
- [fix] Fixed the issue with losing a namespace focus during tabs changing
- [fix] Performed yarn upgrade
- [fix] Fixed the issue with the sorting params keeping 
- [fix] Fixed the issue with case-sensitive field names during the grid building
- [fix] Fixed the issue with slow 3g in the Namespace list
- [fix] Fixed the "Default stop words" option on the "Add index" form
- [fix] Fixed the issue with the full-text config and full-text synonyms definition config areas on the "Add index" form
- [fix] Fixed the table settings displaying 
- [fix] Fixed the converting from timestamp to human-readable date
- [fix] Fixed issues appeared after the bootstrap upgrade 
- [fix] Fixed the issue with the grid building appeared for indexes with multiple JSON paths

# Version 3.2.2 (16.07.2021)
## Core
- [fea] Optimize string refs counting for wide-range queries
- [fix] Fix merge limit handling for deleted values in fulltext index
- [fix] Fix cascade replication for nodes without storage
- [fix] Fix sorted indexes update

## Reindexer server
- [fix] Fix authorization for http update sql-queries and schema getters

## Go connector
- [fix] Fix pprof segfault during CPU profiling of builtin/builtinserver

## Build
- [fix] Fix special characters escaping in asm files regexp

# Version 3.2.1 (16.06.2021)
## Core
- [fea] Added optional fulltext index warmup after atomic namespace copy (EnableWarmupOnNsCopy)
- [fix] Fixed assertion on namespace reconfiguration, while force-sync is in progress
- [fix] Fixed fulltext index rebuilding after max_typos config update
- [fix] Fixed sort by expression in joined queries
- [fix] Fixed numeric strings handling (for cases, when value is greater than "2147483648")
- [fix] Fixed assertion in upsert with multiple jsonpaths (now it returns error instead)
- [fix] Fixed indexing for null-value
- [fea] Covered more text representation for huge numbers in fulltext search

## Reindexer tool
- [fix] Fixed sigabort on remote's server disconnect

## Face
- [fix] Collate mode became required for the 'string' field type only
- [fea] Added enable_warmup_on_ns_copy option to the full text index
- [fix] Fixed issue with the namespace config during database switching
- [fix] Slight design changes in the top menu and left sidebar
- [fix] Fixed type errors for Namespace -> Grid

# Version 3.2.0 (21.05.2021)
## Core
- [fea] Added fields ranks summation syntax for fulltext queries
- [fea] Changed typos handling config for fulltext (new max_typos option)
- [fix] Fixed error handling for fulltext PK

## Reindexer server
- [fea] Added separate options for http and rpc threading modes
- [fea] Added option for max http request size
- [fix] Fixed dangling threads for http-connections in dedicated threading mode

## Reindexer tool
- [fix] Fixed sigabort in \bench

## Face
- [fix] Fixed double requests during the sorting in the Performance table.
- [fea] Changed the step of the Bm25 weight option 
- [fea] Changed max_typos_in_word to max_typos 
- [fea] Added the sum_ranks_by_fields_ratio option
- [fea] Changed data type to integer for max_typo_len and max_rebuild_steps

# Version 3.1.4 (30.04.2021)
## Reindexer server
- [fix] Disable dedicated threads mode for HTTP-server

# Version 3.1.3 (26.04.2021)
## Build
- [fea] C++17 is now required to build reindexer from sources

## Core
- [fix] Fixed segfault in fulltext query with brackets
- [fix] Fixed deadlock in selector in case of concurrent namespace removing
- [fix] Fixed true/false tokens parsing inside query to composite index

## Reindexer server
- [fea] Optional dedicated threads mode for RPC and HTTP server
- [fix] Fixed heap use after free in concurrent requests to HTTP server
- [fix] Fixed stack use after free on RPC client disconnect and server shutdown

## Face
- [fix] Fixed bug on Statistics -> Performance -> Selects/Updates 
- [fix] Fixed default config for join_cache_mode
- [fix] Centered table data 
- [fea] Design changes on Performance statistics
- [fix] Limited responsive layout by 1280px
- [fea] Design changes for DB creation 
- [fea] Added DB name to DB removing UI 
- [fea] Added extra actions to Reset to default config and Save changes buttons
- [fea] Added samples to namespace search panel 
- [fix] Replaced color for rtree tips on Indexes
- [fix] Changed font to Hack for code in popups
- [fix] Removed sorting from Query table
- [fix] Fixed Load more error on Query -> SQL
- [fix] Fixed zero value displaying in Grid view

# Version 3.1.2 (9.04.2021)
## Face
- [fix] Fixed hot-key S for SQL query on tablets
- [fix] Fixed scroll issue for tables

# Version 3.1.1 (29.03.2021)
## Core
- [fix] Bug in full text query with single mandatory word fixed
- [fix] Bug in query with condition ALLSET by non indexed field fixed
- [fix] Bug in query with merge and join by the same namespace fixed
- [fix] Simultaneous update of field and whole object fixed
- [fix] Build on aarch64 architecture fixed
- [fix] Fixed replication updates limit tracking, and possible infinity full namespace sync
- [fix] Fixed web face page corruption on Windows builds

## Reindexer server
- [fea] GRPC module included in docker container and enabled by default
- [fix] Select with DISTINCT by GRPC fixed

## Face
- [fix] Fix for removing a single database
- [fix] Increased the edit label width of the index row
- [fea] Added the server configs to the homepage
- [fea] Added relevance between "Fields specific config" and "JSON paths" fields
- [fix] Upgraded Lo-Dash to the last version.
- [fix] Changed the font style of the "Create new database" menu.

# Version 3.1.0 (12.03.2021)
## Core
- [fix] Start of reindexer with DB containing indexes with invalid names fixed
- [fix] Mandatory terms with multiword synonyms in fulltext queries fixed
- [fea] Verification of EQUAL_POSITION by the same field added
- [fea] Added new syntax for update of array's elements
- [fea] Improved verification of fulltext index configuration

## Reindexer server
- [fea] api/v1/check returns more information
- [fea] GRPC module moved to dynamic library

## Go connector
- [fea] Call of Go signal handler improved

## Face
- [fix] Fixed the tables sorting
- [fix] Limited the modal window width
- [fix] Fixed the Statistics -> Queries view
- [fix] Fixed the horizontal scroll for /statistics-memory_stats and /statistics-perfstats
- [fix] Fixed the memory issue for big data
- [fea] Changes for the full-text config
- [fea] Added new fields to the Clientstats
- [fea] Added the ability to save column set for tables

# Version 3.0.3 (15.02.2021)
## Core
- [fix] Crash on full text query with empty variants
- [fix] Race namespace caches on transactions with atomic ns change
- [fix] Race on force sync replication
- [fea] Improved position search in fulltext
- [fea] Improved timeouts handling in select operations

## Reindexer server
- [fea] Added support for Content-Encoding: gzip in http server

## Go connector
- [fix] Build builtin/builtinserver on mingw

## Face
- [fea] Added tooltips to the longest query
- [fix] Fixed the query view on the Query -> SQL page
- [fix] Added checking for unsaved data during the window closing 
- [fix] Bug with the pagination in the List mode
- [fea] Added validation for the Server ID field 
- [fea] Added validation for the positive value of the Cluster ID field

# Version 3.0.2 (29.01.2021)
## Core
- [fea] Extra parameters added to fulltext config
- [fea] Validate PK index to be not scan, strict index names validation
- [fea] COUNT and COUNT_CACHED results added to aggregations results
- [fix] DISTINCT with 800k+ unique value execution time on Linux improved
- [fix] SQL representation of JOIN queries
- [fea] Optimize indexes before atomic transactions ns exchange
- [fea] Choose IN condition execution plan depend on another condition selectivity

## Reindexer server
- [fea] Added configurable size limit of online replication updates buffer
- [fix] Cascade replication fixes
- [fix] Shutdown time reduced

# Version 3.0.1 (31.12.2020)

## Core
- [fix] Search by multi-word synonyms is fixed
- [fix] Comparator performance issue of condition IN (many strings) 

## Face
- [fix] List view performance issues
- [fix] Enable edit items in query results page
# Version 3.0 (22.12.2020)
## Core
- [fea] Sort by distance
- [fea] Geo indexes performance improved
- [fix] Disable rename ns on slave
- [fix] Disable fulltext log in case loglevel is set to 0
- [fix] Overlap and possible assert on serial int32 overflow

## Reindexer server
- [fea] Added GRPC support. [reindexer.proto](cpp_src/server/proto/reindexer.proto)
- [fea] Added reindexer version to prometheus metrics
- [fix] Decreased time of shutdown reindexer server with enabled prometheus
## Reindexer tool
- [fea] Completely rewritten network cproto client
- [fix] reindexer.SetDefaultQueryDebug behavior fixed in case missed default namespace config 
## Face
- [fea] Completely redesigned

## Go connector 
- [fea] Added debug traces for Query and Iterator misuse. To enable tracer set REINDEXER_GODEBUG env

# Version 2.14.1 (02.11.2020)

## Core
- [fix] Binary incompatibility of UpdateQuery with pre v2.14.0 fixed, except case with Update array with single element
- [fix] Binary incompatibility of SetSchema WAL Record with pre v2.14.0 fixed. 

# Version 2.14.0 (30.10.2020)

## Core
- [fea] Add geometry indexes support
- [fea] Add logs for current query in case of crash
- [fix] Fix secondary slave replication after main master restart
- [fix] Fix set and update methods for non-indexed array fields
- [fix] Fix select filters for aggregation functions

## Reindexer server
- [fea] Add protobuf schema generating and protobuf data handling
- [fea] Add upsert command to http-api
- [fix] Fix outdated namespace removing from prometheus stats

## Reindexer tool
- [fix] Fix command execution interrupts on SIGINT
- [fix] Disable replicator for reindexer_tool

## Go connector
- [fix] Fix objects cache size setting
- [fix] Fix Status()-call for cproto-connector

# Version 2.13.0 (18.09.2020)

## Core
- [fea] Added extra parameter to clients stats
- [fea] Added update, delete, truncate statement in DSL
- [fix] Added support for equal_positions in sql suggester
- [fix] Crash on distinct with composite index
- [fix] Crash on query with incorrect index type after index conversion

## Reindexer tool 
- [fix] Crash on upsert array object as first json tag

## Version 2.12.2 (15.09.2020)

## Go connector
- [fix] Cproto connection freezes if timeout occurs while reading from socket

# Version 2.12.1 (10.09.2020)

- [fix] Crash on fulltext build, if typos map exceed 2GB
- [fix] Crash on DSL query with IN (string,...) conditions

## Go connector
- [fix] Cproto connection freezes on async transaction timeout

# Version 2.12.0 (02.09.2020)

## Core
- [fea] WAL size settings via #config namespace
- [fea] WAL updates filtering
- [fea] Return error for queries with EqualPosition to fields with IS NULL condition

# Reindexer server
- [fea] Transactions HTTP API
- [fea] Add RPC-transactions limit for each connection
- [fea] More advanced JSON DSL validation for queries

# Go connector
- [fea] Items cache size limits setting
- [fix] Fix SEGFAULT on unauthorized builtin server

# Version 2.11.2 (25.08.2020)

# Core
- [fix] Fulltext snippet location in text
- [fix] Unneeded force replication fixed

# Go connector
- [fix] Reset state on reconnect to different server

# Version 2.11.1 (14.08.2020)

# Core
- [fix] Increased performance of queries with custom sort order
- [fix] Fixed behavior of SQL UPDATE statement with true/false/null values
- [fix] Do not reset expire_after value of ttl indexes after copying tx
- [fix] Error loading of system records (indexes/tags/replState) after copying tx
- [fix] To config added default value of `optimization_sort_workers` 
- [fix] Windows specific error with IN () condition executed by comparator

# Reindexer server
- [fea] Removed default limit=10 in GET :db/namespaces/:ns/items method
- [fea] Added `REINDEXER_NOREUSEIDLE` env var for disable server connection reuse

# Go connector
- [fix] Fixed async tx goroutines leak

# Version 2.11.0 (29.07.2020)

# Core
- [fix] Crash with SEGV or assert on ordered queries after copying tx
- [fix] Correct normalization of SELECT COUNT(*) SQL queries
- [fea] More efficient replication startup on active master updates
- [fix] Namespace indexes optimization after load was not started
- [fix] Centos 7 build fixed

# Version 2.10.0 (05.07.2020)

# Core
- [fea] Cascade replication
- [fea] MsgPack format support for query and updates
- [fea] Initial JsonSchema v4 support. 
- [fea] Query strict mode support - Check indexes or fields names before query execution

# Reindexer server
- [fea] MsgPack format support for http and cproto

# Python connector
- [fea] Moved to separate repository


# Version 2.9.2 (24.06.2020)
- [fix] Optimize indexes after ns load
- [fix] Correct Drop fields by json path 
- [opt] Execution plan with wide IN condition to low selectivity indexes

# Version 2.9.1 (10.06.2020)

# Core 
- [fix] Fulltext search kb layout filter with symbols like ',' ']'
- [fix] Segfault with distinct on field with different types

# Reindexer tool 
- [fix] Behavior of --help command line argument
- [fix] Do not report error on restore exiting namespaces with compatible indexes

# Reindexer server
- [fix] Backtrace behavior with musl builds

# Go connector
- [fix] Turn cgo backtrace symbolizer off by default (fixes random crashes on go 1.14)
- [fix] Alpine linux build

# Version 2.9.0 (15.05.2020)

# Core
- [fea] Output relevancy rank information to json format
- [fea] Optimized query to #memstats. Now it's O(1) 
- [fea] Added app_name field #clientsstats
- [fix] Fixed SQL suggestion behavior on concatenated tokens

# Go connector
- [fix] Fixed and enabled multiple dsn support in cproto

# Version 2.8.1 (12.05.2020)

- [fix] unexpected "terminate called" 

# Version 2.8.0 (24.04.2020)

# Core

- [fea] Fulltext - rank by word position
- [fea] Explain information improved
- [fix] Memory corruption on copying tx-es

# Reindexer tool
- [fix] Fixed crash on query with joins

# Reindexer server
- [del] Removed useless "storage_enabled" flag from GET db/namespaces method response

# Face

- [fea] Query builder refactored
- [fea] New document page now modal

# Misc

- [ci] Ubuntu 20.04 build added

# Version 2.7.1 (14.04.2020)

# Go connector
- [rev] Disabled multiple dsn support in cproto

# Version 2.7.0 (10.04.2020)

# Core
- [fix] Requests with general sort and offset without limit can produce wrong sort
- [fix] Full text synonyms can not work after transactions
- [fea] More efficient arrays packing from json source
- [fix] NOT operator in full text queries
- [fix] Tuple memory leak on Update by condition
- [fea] Multi-word synonyms support 
- [fix] Potential large memory allocation on DISTINCT queries
- [fix] Potential crash with aggregation on object fields

# Reindexer server
- [fea] Optional snappy network traffic compression
- [fea] OnWALUpdates now used shared buffers - can seriously decrease memory usage with many slave
- [fix] Replication fixes on bad network connections
- [fix] Connection ID overflow, and bad connID error fixed

# Reindexer tool
- [fea] Added --createdb flag.
- [fea] Improved behavior while input is redirected

# Go connector
- [fix] Enable to create multiple instances of built-in server
- [fea] Multiple dsn support in cproto

# Face
- [fix] Fixed precepts of new item
- [fea] Rename namespace feature
- [fea] Namespace config moved to dedicated page

# Version 2.6.4 (31.03.2020)

# Reindexer server
- [fix] Wrong conn id full fix 

# Version 2.6.3 (27.03.2020)

# Core
- [fix] Full text search ranking with synonyms
- [fea] Distinct execution plan optimization
- [fix] Crash on incorrect json in config (array, when object expected)
- [fix] Crash on concurrent full text updates/selects
- [fix] Search by second field in full text, while term present in first field
- [fea] Multiple dsn support in cproto client

# Reindexer server
- [fix] Do not create users.yml in in-memory only mode
- [fix] Wrong conn id fix

# Reindexer tool
- [fix] Hang on error in batch mode
- [fix] db name begins with cproto or builtin correct handling 

 # go connector
- [fix] Hang on parsing recursive types references in struct

# Version 2.6.2 (13.03.2020)

# Core
- [fea] Multiple distinct in single query using indexes
- [fix] Unload by idle timeout feature is disabled
- [fea] Update Query now can update object or array of objects

# Reindexer server
- [fea] Enable tx.Rollback after tx.Commit
- [fix] Crash on Upsert to tables with composite pk with non indexed fields as part of PK
- [fea] Stronger txID & queryID validation and isolation between clients
- [fix] Correct lsn & id invalidation after UpdateQuery
- [fea] Clients connection statistics added


# go connector
- [fea] Enable tx.Rollback after tx.Commit, 
- [fea] Added read tx.Query support
- [fea] Log warning about reindexer library and client mismatch
- [fix] Unmarshall []bool indexed fields
- [fix] Unsafe Query flag reset after recycle from sync.Pool
- [fea] DB.SetDefaultQueryDebug now copies default ns settings


# Version 2.6.1 (02.03.2020)

# Core
- [fea] Synonyms feature in fulltext search
- [fea] New full_match_boost parameter in fulltext search
- [fix] last_updated_time of ns will not change on restart

# Reindexer server
- [fea] Enable server startup without storage
- [fea] Backward compatibility of tx replication with old reindexer versions

## go connector
- [fix] Windows build

# Version 2.6.0 (21.02.2020)

## Core
- [fea] Atomic applying transaction with namespace copy & replace
- [fea] Transaction performance statistics
- [fix] Equal position behavior fixed
- [fea] Sort queries by right namespace field 
- [fix] UPDATE statement fixes 
- [fix] Transaction replication fixes 
- [fix] Select fields filter fix for right namespace

# Reindexer server
- [fea] web static resources are embedded to server binary by default

# Version 2.5.5 (07.02.2020)

# Reindexer server
- [fix] Fixed backward compat of RPC with 2.5.2-

# Version 2.5.3 (06.02.2020)
## Core

- [fea] Added rename namespace API
- [fea] Improved -dev package behavior
- [fix] Transactions memory consumption are seriously decreased

# Reindexer tool
- [fea] Added `\namespace rename` command

# Reindexer server
- [add] Added HTTP API method /namespaces/rename
- [fix] Fixed docker image

## go connector
- [fea] Auto pass list of detected C/C++ dependencies libraries to go 
- [fea] Added RenameNamespace function

# Version 2.4.6 (24.01.2020)
## Core
- [fea] Replication of transactions
- [fea] EqualPosition support in sql in dsl
- [fix] Forced sort fixes
- [fix] Distinct keyword fixes in sql-dsl parsers/encoders 
- [fix] Sql auto-complete fixes
- [fix] Replication lsn mismatch fix
- [fix] Merge queries with joins fix 

## Reindexer tool
- [fix] Mac OS X table-view paging fix

# Version 2.4.5 (30.12.2019)

## Core
- [fix] Fix: forced replication can lead to infinite loop
- [fea] Add .pkg file and autotest in -dev package
- [fix] Replication of meta in forcedSync

## go connector
- [fea] Canceling of connecting to server if the deadline is expired

## Reindexer tool
- [fix] Fix of incorrect paging when output to file or stdout redirection
- [fix] Fix of suggest of '\<key word>'

# Version 2.4.4 (17.12.2019)

## Core
- [fix] Do not lock preResult values if from cache fixed potential assert on queries with join with used join cache
- [fix] Fix assert in sort by composite indexes
- [fea] Add composite values parsing for SQL select
- [fix] Make circular accumulator for stddev performance statistic
- [fix] Fix unhandled exception while calculating perf stat

## go connector
- [fix] RawBuffer leak due to unclosed iterators in transactions

# Version 2.4.3 (06.12.2019)

## Core
- [fea] Add '\' as a special escaping symbol to FtDSL
- [fix] Merge-join queries fixes and optimizations
- [fix] Fix hit_count_to_cache overflow for idset cache

## Reindexer server
- [fea] Add master's config check on slave connect
- [fea] Disable automatic database creation on RPC-connect
- [fix] Add force-resync after online replication errors
- [fix] Fix lsn overflow after conversion to int

## go connector
- [fea] Add replication status to memstats

# Version 2.4.2 (21.11.2019)

## Core
- [fix] Joins optimizations

## go connector
- [fix] cjson lock + deep copy performance fixes

# Version 2.4.1 (15.11.2019)

## Core
- [fea] Sort by expressions
- [fea] Optimized lock time for joins with small pre-result set
- [fea] Added more info about replication state to #memstat namespace
- [fix] LSN on row-based query replication (possible assert on server startup)
- [fix] Replication clusterID for namespaces without storage
- [fix] PK precepts replication

## Reindexer server
- [fix] Query results row calculation for http queries with limit

## Reindexer tool
- [fea] Table pagination
- [fea] Queries cancellation

## go connector
- [fix] Tags race on concurrent transactions

# Version 2.3.4 (29.10.2019)

## go connector
- [fix] Iterator.NextObj(): performance fix

## Core
- [fix] Fix of Windows build

# Version 2.3.3 (29.10.2019)

## Core
- [fix] disabled OR operator for Fulltext indexes
- [fix] replication: using row records instead of statements for UpdateQuery/DeleteQuery (performance improvement)

## Reindexer server
- [fea] new statistics parameter: items count (for prometheus)

## Reindexer tool
- [fix] UpdateQuery/DeleteQuery crash fix
- [fea] Cancelling queries execution by Ctrl+C

## go connector
- [fea] Iterator.NextObj() unmarshal data to any user provided struct

# Version 2.3.2 (25.10.2019)

# Core
- [fix] wrong WAL ring buffer size calculation on load from storage
- [fix] Make storage auto-repair optional
- [fix] firstSortIndex assert on sort by hash indexes

# Version 2.3.0 (11.10.2019)

## Core

- [fix] Possible deadlock on tx, if it is canceled by timeout
- [fea] Join optimization (use indexes from left ns, instead of scan) if possible
- [fix] Replication races fixes
- [fea] Atomic namespace replace on forced sync replication
- [fea] Try to auto repair storage if reindexer does not shutdown correctly

## Reindexer tool
- [fea] Table mode output

## Reindexer server

- [fea] Added columns pre calculation for table output  in GET /query request

## go connector

- [fea] Added averaged cgo limiter usage statistics
- [fea] CGOSymbolizer added, output mixed go/c++ backtraces on crash

## Face

- [fea] Improved SQL editor component
- [fix] Fixed behavior of keyboard shortcuts
- [fix] Total count of update/select operation in perf stats

# Version 2.2.4 (30.09.2019)

## Core

- [fix] Idset cache invalidation on upsert/delete null values to indexes
- [fix] Possible crash if sort orders disabled
- [fix] Wrong lowercase field name on SQL UPDATE query
- [fea] Delete & Update queries in transactions

## Reindexer tool

- [fea] Add command `databases` for operating with databases
- [fea] Add suggestions for commands and databases names
- [fix] Replxx dependency reverted to stable version
- [fea] Using default dsn cproto:://127.0.0.1:6534/

## go connector

- [fea] Delete & Update queries in transactions
# Version 2.2.3 (18.09.2019)

## Core 

- [fix] Fulltext queries sort by another field
- [fea] Number of background threads for sort optimization can be changed from #config namespace
- [fix] Sort optimization choose logic is improved

## go connector

- [fix] leak seq from chan
- [fix] check ctx.Done while waiting on cgo limiter


# Version 2.2.2 (15.09.2019)

## Core 

- [fea] More effective usage of btree index for GT/LT and sort in concurrent read write operations
- [fix] Potential crash on index update or deletion
- [fea] Timeout of background indexes optimization can be changed from #config namespace

## Reindexer server

- [fea] User list moved from users.json to users.yml
- [fea] Hash is used instead of plain password in users.yml file
- [fix] Pass operation timeout from cproto client to core

# Version 2.2.1 (07.09.2019)

## Core 

- [fea] Updated behaviour of Or InnerJoin statement
- [fea] Store backups of system records in storage
- [fix] Replicator can start before db initialization completed
- [fix] Search prefixes if enabled only postfixes

## Reindexer server

- [fea] Added prometheus /metrics handler

## Face

- [fea] Fulltext config editor
- [fea] Quick copy item's JSON from list view

# Version 2.2.0 (27.08.2019)

## Core

- [fea] Dynamic switch of replication role
- [fea] Facets by array fields 
- [fea] JOIN now can be used in expression with another query conditions 
- [fea] Support rocksdb as storage engine
- [fix] Race on concurrent read from system namespaces
- [fix] Replication config sync fixed

## Reindexer tool

- [fea] Add repair storage function

## go connector

- [fix] Async tx goroutine fixed
- [fix] Replication in builtin mode fixed

# Version 2.1.4 (15.08.2019)

- [fea] Reindexer server will not start if storage is corrupted, `startwitherrors` config flag is used to override
- [fix] Do not write to WAL empty update queries
- [fix] Replication config sync

# Version 2.1.3 (14.08.2019)

## Core

- [fea] Added two-way sync of replication config and namespace
- [fea] Memory usage of indexes decreased (tsl::sparesmap has been added)
- [fea] Added non-normalized query in queries stats
- [fea] Add truncate namespace function
- [fix] Fixed unexpected hang and huge memory alloc on select by uncommitted indexes
- [fix] Correct usage of '*' entry as default in namespaces config
- [fix] Memory statistics calculation are improved
- [fix] Slave will not try to clear expired by ttl records

# Version 2.1.2 (04.08.2019)

## Core

- [fea] Added requests execution timeouts and cancellation contexts
- [fea] Join memory consumption optimization
- [fea] Current database activity statistics
- [fea] Use composite indexes for IN condition to index's fields
- [fea] Reset performance and queries statistics by write to corresponding namespace
- [fix] Crashes on index removal
- [fix] Do not lock namespace on tx operations
- [fix] SQL dumper will not add exceeded brackets
- [fea] Added `updated_at` field to namespace attributes


# go connector

- [fea] Added requests execution timeouts and cancellation contexts
- [fea] Added async tx support
- [fea] Removed (moved to core) `updated_at` legacy code


# Version 2.1.1 (12.06.2019)

## Core 

- [fix] sparse index crashes on type conflicts
- [fix] fixed memory stats for dataSize of string hash indexes 

# Reindexer server

- [fix] possible crash on http meta update
- [fix] return back item data via cproto  on UpdateQuery operation 

# go connector

- [fix] Build builtinserver with libunwind conflict fixed
- [fix] Query.Update panic fixed
- [fix] Stronger check of namespace's item's type (PkgPath is included to check)

# Version 2.1.0 (08.06.2019)

## Core

- [fea] Brackets in DSL & SQL queries
- [fix] Crash on LRUCache fast invalidation
- [fix] Relaxed JSON validation. Symbols with codes < 0x20 now are valid
- [fix] The '\0' character in JSON will not break the parser
- [fea] Backtrace with line numbers for debug builds
- [fix] Replication fixes
- [fea] Support for jemalloc pprof features
- [fea] Detect tcmalloc pprof features in runtime
- [opt] Optimized memory statistics calculation

# Reindexer server
- [fea] Return back item after update with atomic on update functions

# Golang connector
- [fea] Add timeout/deadline support
- [fea] Add *Ctx methods with context.Context
- [fea] Return back item after update with atomic on update functions

## Face

- [fea] Added table view of memory statistics
- [fea] Added red mark of error in SQL editor


# Version 2.0.3 (04.04.2019)

## Core
- [fea] Facets API improved. Multiply fields and SORT features
- [fea] TTL added
- [fea] `LIKE` condition added 
- [fea] Add expressions support in SQL `UPDATE` statement
- [fix] Invalid JSON generation with empty object name
- [fix] Unnecessary updating of tagsmatcher on transactions
- [fix] LRUCache invalidation crash fix

# Reindexer server

- [fea] Added metadata manipulation methods

## Face

- [fea] Added metadata manipulation GUI
- [fix] Performance statistics GUI improvements

# Version 2.0.2 (08.03.2019)

## Core 
- [fea] Update fields of documents, with SQL `UPDATE` statement support
- [fea] Add SQL query suggestions
- [fea] Add `DISTINCT` support to SQL query
- [fea] Queries to non-nullable indexes with NULL condition will return error
- [fix] Fixes of full text search, raised on incremental index build
- [fix] Queries with forced sort order can return wrong sequences
- [fix] RPC client&replicator multithread races
- [fix] DISTINCT condition to store indexes
- [fix] Caches crash on too fast data invalidation
- [fix] Disable execution of delete query from namespace in slave mode
- [fix] Rebuild fulltext index if configuration changed
- [fix] Fixed handling SQL numeric conditions values with extra leading 0

# Golang connector
- [fea] `Query.Update` method added
- [doc] Updated documentation and mapping for system Namespaces struct
- [fix] Support of POD types derived custom types
- [fix] Added `MATCH` condition support (alias `EQ`) to DSL

# Reindexer server
- [fix] Report error if config file is not found

# Reindexer tool
- [fea] Add `UPDATE` statement support

# Face
- [fea] Add SQL query suggest
- [fea] GUI for database configuration
- [fea] GUI and charts for performance and memory statistics

# Version 2.0.0 (07.01.2019) 

## Core
- [fea] Master-slave replication added (beta). [Documentation](replication.md)
- [fea] Transactions support
- [fea] min/max/stddev values added to perfstat
- [fea] storage lazy load option added

## Reindexer tool

- [fea] \subscribe command added


# Version 1.10.4 (20.12.2018)

## Core

- [fix] int64 and double conversion in JSON parser loose precision
- [fea] `DELETE FROM` SQL statement added
- [fix] `SELECT *,COUNT(*)` will not return items
- [fix] Crash on condition with arguments of different type to same index
- [fea] Aggregation function name added to aggregations results
- [fix] Incorrect limit/offset calculation on queries with `SORT` by non indexed fields

## Go connector

- [fix] Struct verifier incorrect validation of composite `reindex` tags
- [fea] Pool usage statistics added to `DB.Status()` method

## Reindexer server

- [fea] Added fields `namespaces` and `enable_cache` to GET|POST /db/:db/query method

## Face

- [fea] Query builder added
- [fea] `Delete all` button added to items page
- [fea] Aggregation results view
- [fea] Edit/Delete function of query results added
- [fea] JSON index configuration editor
- [fea] Memory usage statistics round precision

# Version 1.10.3 (02.12.2018)

## Core 

- [fix] Potential crash on delete from store string index
- [fix] Slow cache cleanup
- [fix] Print precision of double values decreased to actual double range

## Reindexer server
- [fix] Invalid http redirects, if compiled with -DLINK_RESOURCES

## Reindexer tool
- [fix] Unhandled exception in case trying of create output file in non-existing directory
- [fix] RPC client optimizations and races fixes
- [fea] \bench command added


# Version 1.10.2 (20.11.2018)

## Core

- [fea] Indexes rebuilding now is non-blocking background task, concurrent R-W queries performance increased
- [fix] Fulltext index incremental rebuild memory grow fixed

## Reindexer server

- [fix] Logger buffer increased, and will not block on errors
- [fix] DELETE Query method fixed
- [fix] urldecode of database names fixed

## Reindexer tool

- [fix] Pretty print fixed

# Version 1.10.1 (06.11.2018)

## Core

- [fea] Incremental fulltext search index rebuild 
- [fea] Async C++ RPC client
- [fix] Fixed incorrect behaviour with non indexed field conditions
- [fix] Extra non indexed fields tests added
- [fix] Fixed Json parser memory leak

## Reindexer server

- [fea] REST API documentation improved
- [fea] Optimized performance

## Reindexer tool

- [fea] Operation speed is improved


# Version 1.10.0 (29.10.2018)

## Core

- [fea] Added explain query feature
- [fea] Added min, max and facets aggregation functions
- [fea] Added EqualPosition query function
- [fea] In SQL query parser/printer added is NULL condition
- [fea] Native bool data type support
- [fea] Filter nested fields in SelectFilter statement
- [fix] Fix crash on comparator with Join queries
- [fix] Incorrect sort order using with Join queries in join cache optimization step 
- [ref] Composite indexes now using json_paths for list of fields
- [ref] Storage format has been changed, and incompatible with this version. To migrate date from previous version use [reindexer_tool](cpp_src/cmd/reindexer_tool/readme.md)

## Go connector

- [fea] reindexer.Status method added, to check connector status after initialization
- [fea] OpenNamespace now register namespace <-> struct mapping without server connection requirement
- [fix] int type is now converted to int32/int64 depends on architecture

## Python connector

- [fea] [Python connector](connectors/py_reindexer) v.0.0.1 is released.

## Reindexer server

- [fea] Added fields filter to method GET /api/v1/:db/:namespace:/items matched
- [fea] Added method DELETE /api/v1/:db/query
- [fea] Added poll loop backend (osx,bsd)
- [ref] `json_path` renamed to `json_paths`, and now array
- [ref] Binary cproto protocol has been optimized and changed. Please consider to update clients
- [fix] EnumMeta method has been fixed
- [fix] ModifyItem will retry attempt if tags <-> names state is invalidated

## Face

- [fea] Added EXPLAIN query stats view
- [fea] Added tags selector component for json_paths to index create/modify form

# Version 1.9.7 (28.09.2018)

## Core
- [fea] Storing index configuration in storage
- [fea] Concurrent R-W queries performance optimization
- [fea] Added indexes runtime performance statistics
- [fix] Incorrect NOT behaviour on queries with only comparators
- [fix] Race condition on shutdown
- [fix] Type conversion on queries without indexes

## Go connector
- [fea] Added public AddIndex/DropIndex/UpdateIndex methods
- [ref] ConfigureIndex method deprecated
- [ref] `appendable` logic has been moved from C++ core to golang connector
- [fix] Multiple database support in `embeded` mode.

## Reindexer tool
- [fix] Fixed restoring namespaces with index names non-equal to json paths

# Version 1.9.6 (03.09.2018)

## Core
- [fea] Merge with Join queries support
- [fea] Sort by multiple columns/indexes
- [fix] Case insensitivity for index/namespaces names
- [fix] Sparse indexes behavior fixed
- [fix] Full text index - correct calculation of distance between words
- [fix] Race condition on concurrent ConfigureIndex requests

## Reindexer server
- [fea] Added modify index method

## Go connector
- [fea] New built-in server binding: builtin mode for go application + bundled server for external clients
- [fea] Improved validation of go struct `reindex` tags

# Version 1.9.5 (04.08.2018)

## Core

- [fea] Sparse indexes
- [fix] Fixed errors in conditions for non-indexed fields
- [fix] Fulltext terms relevancy, then query contains 2 terms included to single word
- [fea] Customizable symbols set of "words" symbols for fulltext
- [fix] Incorrect behavior on addition index with duplicated json path of another index

## Reindexer tool

- [fix] Fixed deadlock on linux
- [fix] Fixed \dump command namespace list parsing

## Reindexer server

- [fea] Added method /api/v1/check with system information about memory consumption, uptime and version
- [fea] Passing to RPC client information about version and uptime
- [fea] Optional embed web resources to server binary

## Face

- [fix] Incorrect urlencoded for document update API url
- [fix] Namespace view layout updated, jsonPath added to table

## Go connector

- [fix] Fixed error after closing connection by timeout
- [fix] Caches invalidation on server restart

# Version 1.9.4 (25.07.2018)

## Core

- [fea] Conditions to any fields, even not indexed
- [fea] cproto network client added 
- [fix] Query execution plan optimization fixes.

## Reindexer tool

- [fea] Command line editor. tool has been mostly rewritten at all
- [fea] Interoperation with standalone server

## Reindexer server

- [fea] Pagination in the GET sqlquery HTTP method
- [fea] Filtration in the GET items HTTP method

## Face

- [fea] Table view of items page
- [fea] Filtration in the items page
- [fea] SQL queries history

# Version 1.9.3 (20.06.2018)

## Core

- [fea] Added system namespaces #memstats #profstats #queriesstats #namespaces with execution and profiling statistics
- [fea] Added system namespace #config with runtime profiling configuration
- [fix] Join cache memory limitation
- [fix] Fixed bug with cjson parsing in nested objects on delete
- [fix] 32 bit reference counter for records instead of 16 bit
- [fix] Crash on load namespaces from storage with custom sort order
- [fix] Crash on select from composite index, after delete last shared string copy for sub part of composite index
- [fix] Full text build threads limited to 8

## Reindexer Server

- [fea] Load data in multiple threads on startup
- [fea] Auto re-balance connection between worker threads
- [fix] "Authorization" http header case insensitivity lookup
- [fix] Unexpected exit on SIGPIPE
- [fix] Namespaces names are now url decoded

## Go connector

- [fea] Ability to pass extra options to bindings
- [ref] cgo buffers cleanup optimization

# Version 1.9.2 (04.06.2018)

## Core
- [fea] SQL parser performance improved
- [fea] Caching of intermediate join results
- [fix] Assert on error cjson parser disabled: server will not crash on application errors
- [fix] Relaxed check of fields type on index addition and loading from storage
- [fix] Potential field data corruption on runtime index addition

## Reindexer server
- [fix] Correct grow of input buffer for http and cproto connections
- [ref] HTTP parser and router refactored.
- [fix] gprof handlers fixes
- [fix] packages dependencies fixed, installation errors on centos fixes, path to webroot fixed
- [ci] added sanity tests of packages installations

## Go connector
- [fea] Checking for duplicate names in `json` structs tags on OpenNamespace
- [fea] Checking DeepCopy interface for correct return value on OpenNamespace
- [fix] Fixed error with sync payload types, on json queries
- [fix] Local imports of ./repo in benchmarks package broke gb

# Version 1.9.1 (17.05.2018)

## Reindexer server
- [fix] path to queries API

## Face
- [fix] error on create indexes
- [fix] show 'new database windows 'in case of start without any databases 

# Version 1.9.0 (16.05.2018)

## C++ core

- [fea] Search digits by words representation (now only for Russian language) in ft1
- [fix] Forced flush all batched writes to disk on exit
- [fix] Incorrect total count for queries without where clause
- [fea] custom collate now accepts sequence of letters
- [fix] Build issues with clang 3.9
- [fix] Cmake build dependencies, leveldb and snappy optionally added as ExternalProject
- [port] Windows and BSD build
- [port] 32 bit build

## Reindexer tool
- [fea] Ability to input/output dump from stdin/stdout

## Reindexer server
- [ref] Flags `create_if_missed` and `drop_on_format_error` are removed from namespaces API
- [fix] Correct behavior on logging different loggers to the same file
- [fix] CPU profiler error in case of 
- [port] Ability to run as Windows service and cmake Windows NSIS installer

## Go connector
- [fea] Removed cproto connector dependency on cgo
- [fea] cproto connector are compiled by default

# Version 1.8.1 (26.04.2018)

## C++ core

- [fix] Fix KeyValue::operator == for strings (IdSetCache isn't worked due this)
- [fix] Describe for composite indexes will return name alias
- [fix] Check for invalid PK indexes: Throw error on '-' (scan) PK
- [fix] Add missed comma in IndexDef JSON serializer 
- [fix] Relevancy in case when first term from query found in non boosted field first
- [opt] Optimize AND performance in ft1
- [fea] Add extra debug output to ft1


## Go connector
- [fix] Golang SQL query pseudo pre-parser accept all whitespace chars, not only ' ' 
- [fix] Correct composite PK handling in QueryTest
- [fix] Support of multiply index options in struct tag


# Version 1.8.0 (17.04.2018)

## C++ core

- [fea] Support of custom letters order set for string collates
- [fea] Full text indexing memory consumption optimization
- [fea] Thread russian letter `ё` as `е` in full text index
- [fix] Fixed incorrect behavior of full text search with term `*<stop-word>`
- [fix] Fixed full text behavior with FtDSL started with `+`
- [fix] Fix conflict of with Leveldb's and reindexer's tcmalloc library

## Reindexer server
- [fea] Added daemonize mode to reindexer_server
- [fix] init.d script fixes
- [fea] Added CPU profiling mode to built-in HTTP pprof server

# Version 1.7.0 (05.04.2018)

## C++ core

- [fea] Support join, marge, aggregations in json DSL & SQL queries
- [fea] Added multiline form and comments in SQL query
- [fix] Last symbol of documents was not used by fulltext indexer
- [fix] Potential data corruption after removing index

## Go connector
- [fea] Batching of free c-buffers calls
- [fea] Added cgo limiter for deleteQuery call

## Reindexer server beta
- [fea] POST /api/v1/:db/sqlquery method
- [fea] Added sort_order to GET /api/v1/db method

# Version 1.6.0 (18.03.2018)

## C++ core
- [fea] Composite indexes direct queries support
- [fea] Fulltext support functions `snippet` and `highlight`
- [fix] Added utf8 strings validation
- [fix] WrSerializer::Printf incorrect buffer maxlen calculation
- [ref] utf8 collates does not allocate extra memory
- [ref] sort by unordered indexes optimizations
- [ref] Join queries optimizations

## Go connector
- [ref] Raise panic on Query reuse in Join
- [fea] Composite indexes direct queries support

## Reindexer server beta
- [fea] Write components logs to separate files
- [ref] Protocol breaking changes

# Version 1.5.0 (02.03.2018)

## Reindexer server beta released:
- [fea] Added cmake package target for RPM & DEB based systems
- [fea] sysv5 init script added
- [fea] Binary cproto RPC protocol introduced
- [fea] Graceful server shutdown on SIGTERM and SIGINT
- [fea] Multiply databases support was implemented
- [fea] HTTP REST API changed: db name added to path, optional HTTP basic authorization (disabled by default)
- [fea] HTTP REST API for add/drop indexes added
- [fea] Configuration moved to separate .yml file

## C++ Core
- [ref] Item and Reindexer classes API has been redesigned. C++ tests was refactored to run with new API
- [fix] Potential race conditions and memory leak was fixed
- [fix] Fixed Query optimization bug. Queries with Join and precondition with GT/LT condition can return incorrect results
- [fea] Add/Drop indexes without reloading data
- [ref] Redundant Makefiles removed
- [del] Ugly RenameNamespace & CloneNamespace API was removed
- [fix] Fixed unnecessary copy results of precondition Join Query

## Go connector
- [fea] cproto connector to standalone server
- [fix] Potential races was fixed
- [del] Tx now alias to Batch. Old update logic was deprecated
- [fix] Limit cgo execution to 2K goroutines to avoid exceed of OS threads limit 
- [ref] EnableStorage method was deprecated
- [fix] Query builder did not reset opOR after InnerJoin
