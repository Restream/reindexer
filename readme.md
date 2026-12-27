# Reindexer

[![GoDoc](https://godoc.org/github.com/Restream/reindexer?status.svg)](https://godoc.org/github.com/Restream/reindexer)
[![Build Status](https://github.com/Restream/reindexer/workflows/build/badge.svg?branch=master)](https://github.com/Restream/reindexer/actions)
[![Build Status](https://ci.appveyor.com/api/projects/status/yonpih8vx3acaj86?svg=true)](https://ci.appveyor.com/project/olegator77/reindexer)

**Reindexer** is an embeddable, in-memory, document-oriented database with a high-level Query builder interface.

Reindexer's goal is to provide fast search with complex queries. We at Restream weren't happy with Elasticsearch and created Reindexer as a more performant alternative.

The core is written in C++ and the application level API is in Go.

This document describes the Go connector and its API. For information about the Reindexer server and HTTP API, refer to the
[Reindexer documentation](cpp_src/readme.md).

# Table of contents:

- [Features](#features)
  - [Performance](#performance)
  - [Memory Consumption](#memory-consumption)
  - [Full text search](#full-text-search)
  - [Vector indexes (ANN/KNN)](#vector-indexes-annknn)
  - [Hybrid search](#hybrid-search)
  - [Disk Storage](#disk-storage)
  - [Replication](#replication)
  - [Sharding](#sharding)
- [Usage](#usage)
  - [SQL compatible interface](#sql-compatible-interface)
    - [Escaping in strings and names](#escaping-in-strings-and-names)
- [Installation](#installation)
  - [Installation for server mode](#installation-for-server-mode)
    - [Official docker image](#official-docker-image)
  - [Installation for embedded mode](#installation-for-embedded-mode)
    - [Prerequisites](#prerequisites)
    - [Get Reindexer using go.mod](#get-reindexer-using-gomod)
    - [Get Reindexer using go.mod and replace](#get-reindexer-using-gomod-and-replace)
    - [Get Reindexer for apps without go.mod (vendoring)](#get-reindexer-for-apps-without-gomod-vendoring)
    - [Get Reindexer using go.mod (vendoring)](#get-reindexer-using-gomod-vendoring)
- [Advanced Usage](#advanced-usage)
  - [Index Types and Their Capabilities](#index-types-and-their-capabilities)
    - [NULL-values filtration](#null-values-filtration)
  - [Nested Structs](#nested-structs)
  - [Sort](#sort)
    - [Forced sort](#forced-sort)
  - [Functions](#functions)
    - [flat_array_len(field_name)](#flat_array_lenfield_name)
    - [now(unit)](#nowunit)
  - [Arithmetic expressions in WHERE](#arithmetic-expressions-in-where)
    - [Values on the left side](#values-on-the-left-side)
    - [Comparison with a subquery](#comparison-with-a-subquery)
    - [Names and quotes](#names-and-quotes)
    - [Arithmetic expressions in Go](#arithmetic-expressions-in-go)
  - [Counting](#counting)
  - [Text pattern search with LIKE condition](#text-pattern-search-with-like-condition)
  - [Update queries](#update-queries)
    - [Updating a missing indexed field](#updating-a-missing-indexed-field)
    - [Update queries with inner joins and subqueries](#update-queries-with-inner-joins-and-subqueries)
    - [Update field with object](#update-field-with-object)
    - [Remove field via update-query](#remove-field-via-update-query)
    - [Update array elements by indexes](#update-array-elements-by-indexes)
    - [Concatenate arrays](#concatenate-arrays)
    - [Remove array elements by values](#remove-array-elements-by-values)
  - [Delete queries](#delete-queries)
  - [Truncate queries](#truncate-queries)
  - [Transactions and batch update](#transactions-and-batch-update)
    - [Synchronous mode](#synchronous-mode)
    - [Async batch mode](#async-batch-mode)
    - [Transactions commit strategies](#transactions-commit-strategies)
    - [Implementation notes](#implementation-notes)
  - [Merge](#merge)
    - [Sorting](#sorting)
    - [Deduplication](#deduplication)
  - [Join](#join)
    - [Nested Join](#nested-join)
    - [Anti-join](#anti-join)
    - [Joinable interface](#joinable-interface)
  - [Subqueries (nested queries)](#subqueries-nested-queries)
  - [Complex Primary Keys and Composite Indexes](#complex-primary-keys-and-composite-indexes)
  - [Aggregations](#aggregations)
  - [Search in array fields](#search-in-array-fields)
    - [Search in array fields with matching indexes](#search-in-array-fields-with-matching-indexes)
    - [Search in array fields with matching indexes using grouping](#search-in-array-fields-with-matching-indexes-using-grouping)
      - [Query Execution Examples](#query-execution-examples)
    - [Grouped values extraction examples for more complex cases](#grouped-values-extraction-examples-for-more-complex-cases)
  - [Atomic on update functions](#atomic-on-update-functions)
  - [Expire Data from Namespace by Setting TTL](#expire-data-from-namespace-by-setting-ttl)
  - [Direct JSON operations](#direct-json-operations)
    - [Upsert data in JSON format](#upsert-data-in-json-format)
    - [Get Query results in JSON format](#get-query-results-in-json-format)
  - [Using object cache](#using-object-cache)
    - [DeepCopy interface](#deepcopy-interface)
    - [Get shared objects from object cache (USE WITH CAUTION)](#get-shared-objects-from-object-cache-use-with-caution)
    - [Limit size of object cache](#limit-size-of-object-cache)
    - [Geometry](#geometry)
- [Events subscription](#events-subscription)
- [Logging, debug, profiling and tracing](#logging-debug-profiling-and-tracing)
  - [Turn on logger](#turn-on-logger)
  - [Configure server logging via REST API](#configure-server-logging-via-rest-api)
  - [Slow actions logging](#slow-actions-logging)
  - [Debug queries](#debug-queries)
  - [Custom allocators support](#custom-allocators-support)
  - [Profiling](#profiling)
    - [Heap profiling](#heap-profiling)
    - [CPU profiling](#cpu-profiling)
    - [Known profiling issues](#known-profiling-issues)
  - [Tracing](#tracing)
- [Integration with other programming languages](#integration-with-other-programming-languages)
  - [Reindexer for python](#pyreindexer-for-python)
  - [Reindexer for java](#reindexer-for-java)
    - [Spring wrapper](#spring-wrapper)
  - [3rd party open source connectors](#3rd-party-open-source-connectors)
    - [PHP](#php)
    - [Rust](#rust)
    - [.NET](#net)
- [Limitations and known issues](#limitations-and-known-issues)
- [Getting help](#getting-help)
- [References](#references)

## Features

Key features:

- Sortable indices
- Aggregation queries
- Indices on array fields
- Complex primary keys
- Composite indices
- Join operations
- Full-text search
- Up to 256 indexes (255 user's index + 1 internal index) for each namespace
- ORM-like query interface
- SQL queries

### Performance

Performance has been our top priority from the start, and we think we managed to get it pretty good. Benchmarks show that Reindexer's performance is on par with a typical key-value database. On a single CPU core, we get:

- up to 500K queries/sec for queries `SELECT * FROM items WHERE id='?'`
- up to 50K queries/sec for queries `SELECT * FROM items WHERE year > 2010 AND name = 'string' AND id IN (....)`
- up to 20K queries/sec for queries `SELECT * FROM items WHERE year > 2010 AND name = 'string' JOIN subitems ON ...`

See benchmarking results and more details in [benchmarking repo](https://github.com/Restream/reindexer-benchmarks)

### Memory Consumption

Reindexer aims to consume as little memory as possible; most queries are processed without any memory allocation at all.

To achieve that, several optimizations are employed, both on the C++ and Go level:

- Documents and indices are stored in dense binary C++ structs, so they don't impose any load on Go's garbage collector.

- String duplicates are merged.

- Memory overhead is about 32 bytes per document + ≈4-16 bytes per each search index.

- There is an object cache on the Go level for deserialized documents produced after query execution. Future queries use pre-deserialized documents, which cuts repeated deserialization and allocation costs

- The Query interface uses `sync.Pool` for reusing internal structures and buffers.
  The combination of these technologies allows Reindexer to handle most queries without any allocations.

### Full text search

Reindexer has internal full text search engine. Full text search usage documentation and examples are [here](fulltext.md)

### Vector indexes (ANN/KNN)

Reindexer has internal k-nearest neighbors search engine. k-nearest neighbors search usage documentation and examples are [here](float_vector.md). For selective post-filtered pages on HNSW, see [streaming KNN](float_vector.md#streaming-knn-hnsw) (omit `k` and `radius`, use `LIMIT`/`OFFSET` on the query).

### Hybrid search

Reindexer has internal hybrid full text and k-nearest neighbors search engine. Its usage documentation and examples are [here](hybrid.md)

### Disk Storage

Reindexer can store documents to and load documents from disk via LevelDB. Documents are written to the storage backend asynchronously by large batches automatically in background.

When a namespace is created, all its documents are stored into RAM, so the queries on these documents run entirely in in-memory mode.

### Replication

Reindexer supports synchronous RAFT replication and asynchronous replication between standalone nodes and RAFT clusters. See the [replication guide](replication.md) and the [cluster-to-cluster configuration example](replication.md#async-replication-and-raft-clusters).

### Sharding

Reindexer has some basic support for sharding. Check sharding documentation [here](sharding.md)

## Usage

Here is complete example of basic Reindexer usage:

```go
package main

// Import package
import (
	"fmt"
	"math/rand"

	"github.com/restream/reindexer/v5"
	// choose how the Reindexer binds to the app (in this case "builtin," which means link Reindexer as a static library)
	_ "github.com/restream/reindexer/v5/bindings/builtin"

	// OR use Reindexer as standalone server and connect to it via TCP or unix domain socket (if available).
	// _ "github.com/restream/reindexer/v5/bindings/cproto"

	// OR link Reindexer as static library with bundled server.
	// _ "github.com/restream/reindexer/v5/bindings/builtinserver"
	// "github.com/restream/reindexer/v5/bindings/builtinserver/config"

)

// Define struct with reindex tags. Fields must be exported - private fields cannot be written into Reindexer
type Item struct {
	ID       int64  `reindex:"id,,pk"`    // 'id' is primary key
	Name     string `reindex:"name"`      // add index by 'name' field
	Articles []int  `reindex:"articles"`  // add index by articles 'articles' array
	Year     int    `reindex:"year,tree"` // add sortable index by 'year' field
}

func main() {
	// Init a database instance and choose the binding (builtin)
	db, err := reindexer.NewReindex("builtin:///tmp/reindex/testdb")

	// OR - Init a database instance and choose the binding (connect to server via TCP sockets)
	// Database should be created explicitly via reindexer_tool or via WithCreateDBIfMissing option:
	// If server security mode is enabled, then username and password are mandatory
	// db, err := reindexer.NewReindex("cproto://user:pass@127.0.0.1:6534/testdb", reindexer.WithCreateDBIfMissing())

	// OR - Init a database instance and choose the binding (connect to server via TCP sockets with TLS support
	// using cprotos-protocol and a package tls from the standard GO library)
	// Database should be created explicitly via reindexer_tool or via WithCreateDBIfMissing option:
	// If server security mode is enabled, then username and password are mandatory
	// It is assumed that reindexer RPC-server with TLS support is running at this address. 6535 is the default port for it.
	// tlsConfig := tls.Config{
	// 	/*required options*/
	// }
	// db, err := reindexer.NewReindex("cprotos://user:pass@127.0.0.1:6535/testdb", reindexer.WithCreateDBIfMissing(), reindexer.WithTLSConfig(&tlsConfig))

	// OR - Init a database instance and choose the binding (connect to server via unix domain sockets)
	// Unix domain sockets are available on the unix systems only (socket file has to be explicitly set on the server's side with '--urpcaddr' option)
	// Database should be created explicitly via reindexer_tool or via WithCreateDBIfMissing option:
	// If server security mode is enabled, then username and password are mandatory
	// db, err := reindexer.NewReindex("ucproto://user:pass@/tmp/reindexer.socket:/testdb", reindexer.WithCreateDBIfMissing())

	// OR - Init a database instance and choose the binding (builtin, with bundled server)
	// serverConfig := config.DefaultServerConfig ()
	// If server security mode is enabled, then username and password are mandatory
	// db, err := reindexer.NewReindex("builtinserver://user:pass@testdb",reindexer.WithServerConfig(100*time.Second, serverConfig))

	// Check the error after rx instance init
	if err != nil {
		panic(err)
	}

	// Create new namespace with name 'items', which will store structs of type 'Item'
	db.OpenNamespace("items", reindexer.DefaultNamespaceOptions(), Item{})

	// Generate dataset
	for i := 0; i < 100000; i++ {
		err := db.Upsert("items", &Item{
			ID:       int64(i),
			Name:     "Vasya",
			Articles: []int{rand.Int() % 100, rand.Int() % 100},
			Year:     2000 + rand.Int()%50,
		})
		if err != nil {
			panic(err)
		}
	}

	// Query a single document
	elem, found := db.Query("items").
		Where("id", reindexer.EQ, 40).
		Get()

	if found {
		item := elem.(*Item)
		fmt.Println("Found document:", *item)
	}

	// Query multiple documents
	query := db.Query("items").
		Sort("year", false).                          // Sort results by 'year' field in ascending order
		WhereString("name", reindexer.EQ, "Vasya").   // 'name' must be 'Vasya'
		WhereInt("year", reindexer.GT, 2020).         // 'year' must be greater than 2020
		WhereInt("articles", reindexer.SET, 6, 1, 8). // 'articles' must contain one of [6,1,8]
		Limit(10).                                    // Return maximum 10 documents
		Offset(0).                                    // from 0 position
		ReqTotal()                                    // Calculate the total count of matching documents

	// Execute the query and return an iterator
	iterator := query.Exec()
	// Iterator must be closed
	defer iterator.Close()

	fmt.Println("Found", iterator.TotalCount(), "total documents, first", iterator.Count(), "documents:")

	// Iterate over results
	for iterator.Next() {
		// Get the next document and cast it to a pointer
		elem := iterator.Object().(*Item)
		fmt.Println(*elem)
	}
	// Check the error
	if err = iterator.Error(); err != nil {
		panic(err)
	}
}
```

There are also some basic samples for C++ and Go [here](samples)

### SQL compatible interface

As an alternative to the Query builder, Reindexer provides SQL-compatible query interface. Here is a sample of SQL interface usage:

```go
    ...
	iterator := db.ExecSQL ("SELECT * FROM items WHERE name='Vasya' AND year > 2020 AND articles IN (6,1,8) ORDER BY year LIMIT 10")
    ...
```

Please note, that the Query Builder interface is preferred: it has more features and is faster than the SQL interface

> **In Reindexer `WHERE` clauses, `OR` has higher precedence than `AND`.** Standard SQL gives `AND` higher precedence. The same precedence applies to all the other query builders and the JSON DSL.
>
> - `A AND B OR C` means `A AND (B OR C)`.
> - `A OR B AND C` means `(A OR B) AND C`.

String literals should be enclosed in single quotes. See [Escaping in strings and names](#escaping-in-strings-and-names) for quotes, backslashes and special characters inside them.

Field and index names can be written as is when they start with a letter, `_`, `#` or `@` and contain only letters, digits, `_`, `#`, `@`, `.` and array brackets (`arr[0]`, `arr[*]`). Other names must be enclosed in double quotes. Inside the quotes any character is allowed, and `"` and `\` are escaped as described in [Escaping in strings and names](#escaping-in-strings-and-names):
- a name that starts with a digit: unquoted, `123` is a number;
- a name with `+`, `-`, `*`, `/`, spaces or parentheses: unquoted, `+` and `-` in `WHERE` are arithmetic operators, so `id+date` is an expression and `"id+date"` is the composite index. See [Arithmetic expressions in WHERE](#arithmetic-expressions-in-where);
- the words `true`, `false` and `null`: unquoted, they are values;
- the words `select`, `not` and `equal_position` inside an expression. See [Names and quotes](#names-and-quotes). Other keywords, such as `and`, `or` and `empty`, can be field names without quotes where a keyword is not expected.

Quotes do not change how a name is resolved. A dot still separates nested fields: `"x.y"` is the field `y` inside `x`, so a top-level JSON key that contains a dot can't be selected. An index is found by its name, so `".a"` selects by an index named `.a`.

Examples:
```sql
SELECT * FROM items WHERE "field1+field2" = 'Vasya'
```

```sql
UPDATE items DROP "123"
```

```sql
SELECT * FROM ns WHERE "123abc" = 123
```

```sql
DELETE FROM ns WHERE "-1" = 111 OR "a b" = 'some_value'
```

```sql
SELECT * FROM ns WHERE "not" = 1 AND and = or
```

Simple Joins may be done via default SQL syntax:
```sql
SELECT * FROM ns INNER JOIN ns2 ON ns2.id = ns.fk_id WHERE a > 0
```

Joins with condition on the left namespace must use subquery-like syntax:
```sql
SELECT * FROM ns WHERE a > 0 AND INNER JOIN (SELECT * FROM ns2 WHERE b > 10 AND c = 1) ON ns2.id = ns.fk_id
```

Subquery can also be a part of the WHERE-condition:
```sql
SELECT * FROM ns WHERE (SELECT * FROM ns2 WHERE id < 10 LIMIT 0) IS NOT NULL
```

```sql
SELECT * FROM ns WHERE id = (SELECT id FROM ns2 WHERE id < 10)
```

```sql
SELECT * FROM ns WHERE (SELECT COUNT(*) FROM ns2 WHERE id < 10) > 18
```

A subquery can be compared with an arithmetic expression on either side. See [Arithmetic expressions in WHERE](#arithmetic-expressions-in-where).

```sql
SELECT * FROM ns WHERE price * 2 > (SELECT max(price) FROM ns2)
SELECT * FROM ns WHERE (SELECT updated_at FROM ns2 WHERE id = 1) < now() - 60
```

#### Escaping in strings and names

Escaping works the same way in string literals (`'...'`) and in quoted names (`"..."`):
- the enclosing quote is written twice or with a backslash: `'it''s'` and `'it\'s'` are the string `it's`, `"a""b"` and `"a\"b"` are the name `a"b`;
- the other quote character is an ordinary character and needs no escaping: `'say "hi"'`, `"it's"`;
- a backslash starts an escape sequence:

| Sequence | Result | Byte, hex |
| --- | --- | --- |
| `\0` | NUL | `00` |
| `\a` | Bell, BEL | `07` |
| `\b` | Backspace, BS | `08` |
| `\t` | Horizontal tab, HT | `09` |
| `\n` | Line feed, LF | `0A` |
| `\v` | Vertical tab, VT | `0B` |
| `\f` | Form feed, FF | `0C` |
| `\r` | Carriage return, CR | `0D` |
| `\e` | Escape, ESC | `1B` |
| `\'` | Single quote `'` | `27` |
| `\"` | Double quote `"` | `22` |
| `\\` | Backslash `\` | `5C` |

Any other sequence `\c` is kept as is, together with the backslash. Sequences are decoded once, from left to right, and the result is not decoded again:

```sql
'\n'          -- 0A: line feed
'\\n'         -- 5C 6E: backslash and the letter n
'\q'          -- 5C 71: the backslash is kept
```

Sequences like `\xHH` or `\N` are not supported: they are kept as is too.

SQL generated by Reindexer escapes `\`, the enclosing quote and the control characters from the table, so it is parsed back into the same query. This is `longest_query` in the `#queriesperfstats` namespace. [Slow actions logging](#slow-actions-logging) writes that SQL when `normalized` is false. In the normalized form (`query` in `#queriesperfstats`, and that log when `normalized` is true) values are replaced with `?`, so it does not reproduce the query.

Field names and values that are passed as is are used literally, and their backslashes are not decoded again. These are SQL names and string literals after decoding, strings in JSON DSL after JSON decoding, and the names and values passed to the Go and C++ query builders. Expression text is parsed by the expression rules: quotes in it delimit names and string literals, and escape sequences inside them are decoded by the rules above. So a literal backslash inside a name or a string in an expression is written as `\\`. Whether a string is a name, a value or an expression text depends on the DSL operand type or on the API argument, not on the string content.

In the DSL, a string in a position that holds expression text, such as `value` of an operand with `"type": "expression"` or `values` of an update field with `"type": "expression"`, is decoded by the JSON rules first and then parsed by the expression rules. In Go, the second argument of `SetExpression()` and `Expression` of `ArithmeticExpression` are expression text. In C++, `ArithmeticExpression` and update expressions are expression text. Escape sequences in Go and C++ string literals are processed by the compiler before that, except in raw literals.

All of these refer to the same field `a"b`:

| Context | Notation |
| --- | --- |
| SQL name | `"a""b"` or `"a\"b"` |
| DSL, field name | `{"type":"field","value":"a\"b"}` |
| DSL, name in an expression, doubled quote | `{"type":"expression","value":"\"a\"\"b\" + 1"}` |
| DSL, name in an expression, backslash | `{"type":"expression","value":"\"a\\\"b\" + 1"}` |
| Go, field name | ``Where("a\"b", reindexer.EQ, 10)`` or ``Where(`a"b`, reindexer.EQ, 10)`` |
| Go, name in an expression, doubled quote | ``SetExpression("c", `"a""b" + 1`)`` |
| Go, name in an expression, backslash | ``SetExpression("c", `"a\"b" + 1`)`` |
| Go `ArithmeticExpression`, doubled quote | ``ArithmeticExpression{Expression: `"a""b" + 1`}`` |
| C++ builder, field name | `R"(a"b)"` or `"a\"b"` |
| C++ `ArithmeticExpression`, doubled quote | `ArithmeticExpression{R"("a""b" + 1)"}` |
| C++ `ArithmeticExpression`, backslash | `ArithmeticExpression{R"("a\"b" + 1)"}` |

A backslash and the letter `n` between `a` and `b` is a different name from a line feed between them:

| Context | `a`, backslash, `n`, `b` | `a`, line feed, `b` |
| --- | --- | --- |
| SQL name | `"a\\nb"` | `"a\nb"` |
| DSL, field name | `{"type":"field","value":"a\\nb"}` | `{"type":"field","value":"a\nb"}` |
| DSL, name in an expression | `{"type":"expression","value":"\"a\\\\nb\" + 1"}` | `{"type":"expression","value":"\"a\\nb\" + 1"}` |
| Go, field name | ``Where(`a\nb`, reindexer.EQ, 10)`` | `Where("a\nb", reindexer.EQ, 10)` |
| Go, name in an expression | ``SetExpression("c", `"a\\nb" + 1`)`` | ``SetExpression("c", `"a\nb" + 1`)`` |

```sql
SELECT * FROM ns WHERE "a\\nb" = 10 AND s = 'it''s "quoted"'
UPDATE ns SET tags = tags || ['it\'s', 'C:\\dir']
```

## Installation

Reindexer can run in 3 different modes:

- `embedded (builtin)` Reindexer is embedded into application as static library, and does not require separate server process.
- `embedded with server (builtinserver)` Reindexer is embedded into the application as a static library and starts a server. In this mode, other
  clients can connect to the application via cproto, cprotos, ucproto, http, or https.
- `standalone` Reindexer runs as a standalone server; the application connects to Reindexer via network or Unix domain sockets.

### Installation for server mode

In this mode Reindexer's Go-binding does not depend on reindexer's static library.

1.  [Install Reindexer Server](cpp_src/readme.md#installation)
2.  go get -a github.com/restream/reindexer/v5

#### Official docker image

The simplest way to get Reindexer server is to pull and run the Docker image from [Docker Hub](https://hub.docker.com/r/reindexer/reindexer/).

```bash
docker run -p9088:9088 -p6534:6534 -it reindexer/reindexer
```

[Dockerfile](cpp_src/cmd/reindexer_server/contrib/Dockerfile)

### Installation for embedded mode

#### Prerequisites

Reindexer's core is written in C++20 and uses LevelDB as the storage backend, so CMake, a C++20 toolchain, and LevelDB must be installed before installing Reindexer. Also, OpenMP and BLAS/LAPACK libraries may be required for full vector index support.

To build Reindexer, g++ 10+, clang 15+, or [mingw64](https://sourceforge.net/projects/mingw-w64/) is required.

In embedded mode, Reindexer's Go binding depends on Reindexer's static libraries (core, server, and resource).

#### Get Reindexer using go.mod

This way is recommended and will fit for the most scenarios.

Go modules with go.mod do not allow to build C++ libraries in modules' directories. Go-binding will use [pkg-config](https://pkg.go.dev/github.com/rjeczalik/pkgconfig/cmd/pkg-config) to detect libraries' directories.

Reindexer's libraries must be either installed from [sources](cpp_src/readme.md#installation-from-sources) or from [prebuilt package via package manager](cpp_src/readme.md#linux).

Then get the module:

```bash
go get -a github.com/restream/reindexer/v5
```

#### Get Reindexer using go.mod and replace

If you need modified Reindexer's sources, you can use `replace` like that.

1. Download and build reindexer:
```bash
# Clone reindexer via git. It's also possible to use 'go get -a github.com/restream/reindexer/v5', but its behavior may vary depending on Go's version
git clone https://github.com/restream/reindexer.git $GOPATH/src/reindexer
bash $GOPATH/src/reindexer/dependencies.sh
# Generate builtin binding
cd $GOPATH/src/reindexer
go generate ./bindings/builtin
# Optional (build builtin server binding)
go generate ./bindings/builtinserver
```

2. Add Reindexer's module to your application's go.mod and replace it with the local package:
```bash
# Go to your app's directory
cd /your/app/path
go get -a github.com/restream/reindexer/v5
go mod edit -replace github.com/restream/reindexer/v5=$GOPATH/src/reindexer
```

In this case, Go-binding will generate explicit libraries' and paths' list and will not use pkg-config.

#### Get Reindexer for apps without go.mod (vendoring)

If you're not using go.mod it's possible to get and build reindexer from sources this way:

```bash
export GO111MODULE=off # Disable go1.11 modules
# Go to your app's directory
cd /your/app/path
# Clone reindexer via git. It's also possible to use 'go get -a github.com/restream/reindexer', but its behavior may vary depending on Go's version
git clone https://github.com/restream/reindexer.git vendor/github.com/restream/reindexer/v5
# Generate builtin binding
go generate -x ./vendor/github.com/restream/reindexer/v5/bindings/builtin
# Optional (build builtin server binding)
go generate -x ./vendor/github.com/restream/reindexer/v5/bindings/builtinserver
```

#### Get Reindexer using go.mod (vendoring)

Go does not support proper vendoring for CGO code (https://github.com/golang/go/issues/26366), however, it's possible to use [vend](https://github.com/nomad-software/vend) to copy Reindexer's sources into vendor-directory.

With `vend` you'll be able to call `go generate -mod=vendor` for `builtin` and `builtinserver`, placed in your vendor-directory.

It's also possible to simply copy Reindexer's sources into your project using `git clone`.

In these cases all the dependencies from Reindexer's [go.mod](go.mod) must be installed manually with proper versions.

## Advanced Usage

### Index Types and Their Capabilities

Internally, structs are split into two parts:

- indexed fields, marked with `reindex` struct tag
- tuple of non-indexed fields

Queries are possible only on the indexed fields, marked with `reindex` tag. The `reindex` tag contains the index name, type, and additional options:

`reindex:"<name>[[,<type>],<opts>]"`

- `name` - index name.
- `type` - index type:
  - `hash` - fast select by EQ and SET match. Used by default. Allows _slow_ and inefficient sorting by field.
  - `tree` - fast select by RANGE, GT, and LT matches. A bit slower for EQ and SET matches than `hash` index. Allows fast sorting results by field.
  - `text` - full-text search index. Details of full-text search are described [here](fulltext.md)
  - `-` - column index. Can't perform fast select because it's implemented with a full-scan technique. Has the smallest memory overhead.
  - `ttl` - TTL index that works only with int64 fields. These indexes are quite convenient for representation of date fields (stored as UNIX timestamps) that expire after specified amount of seconds.
  - `rtree` - available only DWITHIN match. Acceptable only for `[2]float64` (or `reindexer.Point`) field type. For details see [geometry subsection](#geometry).
- `opts` - additional index options:
  - `pk` - field is part of a primary key. Struct must have at least 1 field tagged with `pk`
  - `composite` – create composite index. The field type must be an empty struct: `struct{}`.
  - `joined` – field is a recipient for join. The field type must be `[]*SubitemType`.
  - `dense` - reduce index size. For `hash` and `tree` it will save 8-16 bytes per unique key value. For `-` it will save 4-16 bytes per each element. Useful for indexes with high selectivity, but for `tree` and `hash` indexes with low selectivity can seriously decrease update performance. Also `dense` will slow down wide fullscan queries on `-` indexes, due to lack of CPU cache optimization. For the `text` index does not reduce index' size, but switches index' rebuild to the single-thread mode.
  - `sparse` - Row (document) contains a value of Sparse index only in case if it's set on purpose - there are no empty (or default) records of this type of indexes in the row (document). It allows to save RAM, but it will cost you performance - it works a bit slower than regular indexes.
  - `collate_numeric` - create string index that provides values order in numeric sequence. The field type must be a string.
  - `collate_ascii` - create a case-insensitive string index that works with ASCII. The field type must be a string.
  - `collate_utf8` - create a case-insensitive string index that works with UTF-8. The field type must be a string.
  - `collate_custom=<ORDER>` - create custom order string index. The field type must be a string. `<ORDER>` is sequence of letters, which defines sort order.
  - `linear`, `quadratic`, `greene` or `rstar` - specify algorithm for construction of `rtree` index (by default `rstar`). For details see [geometry subsection](#geometry).
  - `uuid` - store this value as UUID. This is much more effective from the RAM/network consumption standpoint for UUIDs than strings. Only `hash` and `-` index types are supported for UUIDs. Can be used with any UUID variant, except variant 0

Fields with regular indexes are not nullable. Condition `is NULL` is supported only by `sparse` and `array` indexes.

#### NULL-values filtration

Conditions `IS NULL`/`IS NOT NULL` may have different behavior depending on target index type.
In the tables below you can find results of `IS NULL` for different values/indexes/jsonpaths (`IS NOT NULL` will have the opposite value).

Shortcuts:
- `+` - document will be in the results;
- `-` - document will not be in the results;
- `n` - document is not valid.

Non-nested fields. Index has `json_paths: ["f"]` or `json_paths: ["obj"]` depending on context:
| Documents                      | Non-indexed | Indexed array  | Sparse | Sparse array  |
|--------------------------------|-------------|----------------|--------|---------------|
| `{}`                           | +           | +              | +      | +             |
| `{"f": null}`                  | +           | +              | +      | +             |
| `{"f": []}`                    | +           | +              | +      | +             |
| `{"f": [null]}`                | +           | -              | +      | +             |
| `{"f": [1, null]}`             | +           | -              | +      | +             |
| `{"f": 0}`                     | -           | -              | -      | -             |
| `{"f": [0]}`                   | -           | -              | -      | -             |
| `{"obj": {}}`                  | -           | n              | n      | n             |
| `{"obj": {"f": null}}`         | -           | n              | n      | n             |
| `{"obj": {"f": null, "a": 0}}` | -           | n              | n      | n             |

Non-nested fields. Index has `json_paths: ["f1", "f2"]` or `json_paths: ["obj1", "obj2"]` depending on context:
| Documents                                                        | Array with multiple jsonpaths |
|------------------------------------------------------------------|-------------------------------|
| `{}`, `{}`                                                       | +                             |
| `{"f1": 1}`, `{}`                                                | -                             |
| `{"f1": null}`, `{"f2": null}`                                   | +                             |
| `{"f1": 1}`, `{"f2": null}`                                      | -                             |
| `{"f1": []}`, `{"f2": []}`                                       | +                             |
| `{"f1": [1]}`, `{"f2": []}`                                      | -                             |
| `{"f1": [null]}`, `{"f2": [null]}`                               | -                             |
| `{"f1": [1, null]}`, `{"f2": [1, null]}`                         | -                             |
| `{"f1": 0}`, `{"f2": 0}`                                         | -                             |
| `{"f1": [0]}`, `{"f2": [0]}`                                     | -                             |
| `{"obj1": {}}`, `{"obj2": {}}`                                   | n                             |
| `{"obj1": {"f": null}}`, `{"obj2": {"f": null}}`                 | n                             |
| `{"obj1": {"f": null, "a": 0}}`, `{"obj2": {"f": null, "a": 0}}` | n                             |

Nested fields. Index has `json_paths: ["obj.f"]`:
| Documents                      | Indexed array | Sparse | Sparse array |
|--------------------------------|---------------|--------|--------------|
| `{"obj": {}}`                  | +             | +      | +            |
| `{"obj": {"f": null}}`         | +             | +      | +            |
| `{"obj": {"f": null, "a": 0}}` | +             | +      | +            |
| `{"obj": {"f": [null]}}`       | -             | n      | +            |
| `{"obj": {"f": [1, null]}}`    | -             | n      | +            |

Nested fields. Index has `json_paths: ["obj1.f", "obj2.f"]`:
| Documents                                                        | Array with multiple jsonpaths |
|------------------------------------------------------------------|-------------------------------|
| `{"obj1": {}}`, `{"obj2": {}}`                                   | +                             |
| `{"obj1": {"f": 1}}`, `{"obj2": {}}`                             | -                             |
| `{"obj1": {"f": null}}`, `{"obj2": {"f": null}}`                 | +                             |
| `{"obj1": {"f": 1}}`, `{"obj2": {"f": null}}`                    | -                             |
| `{"obj1": {"f": null, "a": 0}}`, `{"obj2": {"f": null, "a": 0}}` | +                             |
| `{"obj1": {"f": 1, "a": 0}}`, `{"obj2": {"f": null, "a": 0}}`    | -                             |
| `{"obj1": {"f": [null]}}`, `{"obj2": {"f": [null]}}`             | -                             |
| `{"obj1": {"f": [1, null]}}`, `{"obj2": {"f": [1, null]}}`       | -                             |

### Nested Structs

By default, Reindexer scans all nested structs and adds their fields to the namespace (as well as indexes specified).
During index tags scanning, private (non-exported) fields, fields tagged with `reindex:"-"`, and fields tagged with `json:"-"` will be skipped.

```go
type Actor struct {
	Name string `reindex:"actor_name"`
	Age  int    `reindex:"age"`
}

type BaseItem struct {
	ID        int64  `reindex:"id,hash,pk"`
	UUIDValue string `reindex:"uuid_value,hash,uuid"`
}

type ComplexItem struct {
	BaseItem              // Index fields of BaseItem will be added to reindex
	Actor         []Actor // Index fields ("name" and "age") of Actor will be added to reindex as array-indexes
	Name          string  `reindex:"name"`      // Hash-index for "name"
	Year          int     `reindex:"year,tree"` // Tree-index for "year"
	Value         int     `reindex:"value,-"`   // Store(column)-index for "value"
	Metainfo      int     `json:"-"`            // Field "MetaInfo" will not be stored in reindexer
	Parent        *Item   `reindex:"-"`         // Index fields of "Parent" will NOT be added to reindex and all of the "Parent" exported content will be stored as non-indexed data
	ParentHidden  *Item   `json:"-"`            // Indexes and fields of "ParentHidden" will NOT be added to reindexer
	privateParent *Item                         // Indexes and fields of "ParentHidden" will NOT be added to reindexer (same as with `json:"-"`)
	AnotherActor  Actor   `reindex:"actor"`     // Index fields of "AnotherActor" will be added to reindexer with prefix "actor." (in this example two indexes will be created: "actor.actor_name" and "actor.age")
}
```

### Sort

Reindexer can sort documents by fields (including nested and fields of the joined namespaces) or by expressions in ascending or descending order.

To sort by non-indexed fields, all the values must be convertible to each other, i.e. either have the same types or be one of the numeric types (`bool`, `int`, `int64`, or `float`).

Sort expressions can contain:
 - field and index names (including nested fields and fields of the joined namespaces) of `bool`, `int`, `int64`, `float`, or `string` types. All the values must be convertible to numbers ignoring leading and trailing spaces;
 - numbers;
 - functions `rank()`, `abs()`, `ST_Distance()` and `merged_query_id()`;
 - parenthesis;
 - arithmetic operations: `+`, `-` (unary and binary), `*` and `/`.

If a field name is followed by `+`, it must be separated by a space to distinguish a composite index name.
Fields of the joined namespaces must be written like this: `joined_namespace.field`.

In `WHERE`, `id+date` and `id + date` are the same arithmetic expression (see [Arithmetic expressions in WHERE](#arithmetic-expressions-in-where)). In a sort expression they differ: `'id+date'` is the composite index `id+date`, and `'id + date'` is the sum of `id` and `date`.

`Abs()` means absolute value of an argument.

`Rank()` means fulltext or KNN rank of match and is applicable only in fulltext and KNN queries.

`ST_Distance()` means distance between geometry points (see [geometry subsection](#geometry)). The points could be columns in current or joined namespaces or fixed point in format `ST_GeomFromText('point(1 -3)')`

`hash()` or `hash(seed)` returns a hash (`uint32`) from the record id. If `seed` is not specified, it is generated randomly. This function is useful to achieve randomized sort order.

`merged_query_id()` returns the index of the current query in a `MERGE`. The main query and every joined query are `0`. Each query added with `MERGE` is `1`, `2`, `3`, ... in that order. A query without `MERGE` returns `0`.

In SQL query sort expression must be quoted.

```go
type Person struct {
	Name string `reindex:"name"`
	Age  int    `reindex:"age"`
}

type City struct {
	Id                 int               `reindex:"id"`
	NumberOfPopulation int               `reindex:"population"`
	Center             reindexer.Point `reindex:"center,rtree,linear"`
}

type Actor struct {
	ID          int               `reindex:"id"`
	PersonData  Person            `reindex:"person"`
	Price       int               `reindex:"price"`
	Description string            `reindex:"description,text"`
	BirthPlace  int               `reindex:"birth_place_id"`
	Location    reindexer.Point `reindex:"location,rtree,greene"`
}
....

query := db.Query("actors").Sort("id", true)           // Sort by field
....
query = db.Query("actors").Sort("person.age", true)   // Sort by nested field
....
// Sort by joined field
// Works for inner join only, when each item from left namespace has exactly one joined item from right namespace
query = db.Query("actors").
	InnerJoin(db.Query("cities")).On("birth_place_id", reindexer.EQ, "id").
	Sort("cities.population", true)
....
// Sort by expression:
query = db.Query("actors").Sort("person.age / -10 + price / 1000 * (id - 5)", true)
....
query = db.Query("actors").Where("description", reindexer.EQ, "ququ").
    Sort("rank() + id / 100", true)   // Sort with rank
....
// Sort by geometry distance
query = db.Query("actors").
    Join(db.Query("cities")).On("birth_place_id", reindexer.EQ, "id").
    SortStPointDistance(cities.center, reindexer.Point{1.0, -3.0}, true).
    SortStFieldDistance("location", "cities.center", true)
....
// Random sorting with stable seed:
query = db.Query("actors").Sort("hash(123123)", true)
....
// In SQL query:
iterator := db.ExecSQL ("SELECT * FROM actors ORDER BY person.name ASC")
....
iterator := db.ExecSQL ("SELECT * FROM actors WHERE description = 'ququ' ORDER BY 'rank() + id / 100' DESC")
....
iterator := db.ExecSQL ("SELECT * FROM actors ORDER BY 'ST_Distance(location, ST_GeomFromText(\'point(1 -3)\'))' ASC")
....
iterator := db.ExecSQL ("SELECT * FROM actors ORDER BY 'ST_Distance(location, cities.center)' ASC")
....
iterator := db.ExecSQL ("SELECT * FROM actors ORDER BY 'hash(123123)'")
```

It is also possible to set a custom sort order like this

```go
type SortModeCustomItem struct {
	ID      int    `reindex:"id,,pk"`
	InsItem string `reindex:"item_custom,hash,collate_custom=a-zA-Z0-9"`
}
```

or like this

```go
type SortModeCustomItem struct {
	ID      int    `reindex:"id,,pk"`
	InsItem string `reindex:"item_custom,hash,collate_custom=АаБбВвГгДдЕеЖжЗзИиКкЛлМмНнОоПпРрСсТтУуФфХхЦцЧчШшЩщЪъЫыЬьЭ-ЯAaBbCcDdEeFfGgHhIiJjKkLlMmNnOoPpQqRrSsTtUuVvWwXxYyZz0-9ЁёЙйэ-я"`
}
```

The very first character in this list has the highest priority, priority of the last character is the smallest one. It means that sorting algorithm will put items that start with the first character before others. If some characters are skipped their priorities would have their usual values (according to characters in the list).

#### Forced sort

It's possible to force sorting order by pulling some specific keys on the top of the selection results (works with `ASC` sort only):

```go
query := db.Query("actors").Sort("id", false, 10, 15, 17) // Documents with IDs 10, 15, 17 will be on the top (if corresponding documents exist)
```

Sorting, tie-break and deduplication of merged queries are described in [Merge](#merge).

### Counting

Reindexer supports two versions of counting aggregation:
- `count()` - this aggregation counts all the documents that match the query's filters;
- `count_cached()` - this allows Reindexer to use cached count results. Generally this method is faster (especially for queries with low `limit()` values); however, it may return outdated results if the cache was not invalidated after some documents' changes.

Go example for `count()`:
```go
query := db.Query("items").
		WhereString("name", reindexer.EQ, "Vasya").
		Limit(10).
		ReqTotal()
it := query.MustExec()
it.TotalCount() // Get total count of items, matching condition "WhereString("name", reindexer.EQ, "Vasya")"
```

Go example for `count_cached()`:
```go
query := db.Query("items").
		WhereString("name", reindexer.EQ, "Vasya").
		Limit(10).
		CachedTotal()
it := query.MustExec()
it.TotalCount() // Get total count of items, matching condition "WhereString("name", reindexer.EQ, "Vasya"), using queries cache"
```

If you need to get total count field in JSON representation via Go-API, you have to set name for this field (otherwise it won't be serialized to JSON):
```go
query := db.Query("items").
		WhereString("name", reindexer.EQ, "Vasya").
		Limit(10).
		ReqTotal("my_total_count_name")
json, err := query.ExecToJson().FetchAll()
```

### Text pattern search with LIKE condition

For simple searching text pattern in string fields condition `LIKE` can be used. It looks for strings matching the pattern. In the pattern `_` means any char and `%` means any sequence of chars.

Go example:
```go
	query := db.Query("items").
		Where("field", reindexer.LIKE, "pattern")
```
SQL example:
```sql
SELECT * FROM items WHERE fields LIKE 'pattern'
```

'me_t' corresponds to 'meet', 'meat', 'melt' and so on
'%tion' corresponds to 'tion', 'condition', 'creation' and so on

*CAUTION*: condition LIKE uses scan method. It can be used for debug purposes or within queries with another good selective conditions.

Generally for full text search with reasonable speed we recommend to use fulltext index.

### Functions
Reindexer provides built-in functions that can be used within WHERE clauses to enable advanced filtering capabilities beyond simple field comparisons.

#### flat_array_len(field_name)

For an array, `flat_array_len()` returns the number of elements. For a scalar or object it returns 1, and for a missing field it returns 0. The call is an [arithmetic expression](#arithmetic-expressions-in-where).

```sql
-- Find orders with exactly two product_id values across the items array
SELECT * FROM orders WHERE flat_array_len(items.product_id) = 2

-- Find documents with exactly 3 tags
SELECT * FROM items WHERE flat_array_len(tags) = 3

-- Find documents with more than 5 comments
SELECT * FROM articles WHERE flat_array_len(comments) > 5

-- Find documents with at least one phone number
SELECT * FROM users WHERE flat_array_len(phone_numbers) >= 1

-- Update field value with flat_array_len function
UPDATE items SET size = flat_array_len(comments) where id = 100;
```

```Go
// Find social media posts with between 10 and 50 comments
// and at least 3 attached media files
query := DB.Query("posts").
    WhereFlatArrayLen("comment", reindexer.GE, 10).
    WhereFlatArrayLen("comment", reindexer.LE, 50).
    WhereFlatArrayLen("media", reindexer.GE, 3)

// Execute query
it := query.Exec()

// Update field 'size' with flat_array_len function
res, err := DB.Query("items").Where("id", reindexer.EQ, 1).SetExpression("size", "flat_array_len(comments)").Update().FetchAll()
```

Notes:

- Supports `=`, `>`, `>=`, `<`, `<=`, `IN`, `RANGE` and `ALLSET`.
- Comparisons accept integer and floating-point values. For example, `flat_array_len(tags) > 1.5` matches arrays with at least two elements.

#### now(unit)

The `now()` function returns the current system timestamp, making it particularly useful for time-based filtering and data synchronization. This function can be used in both SELECT and UPDATE queries.

Arguments:
- `sec` - returns timestamp in seconds (default if no argument is provided)
- `msec` - returns timestamp in milliseconds
- `usec` - returns timestamp in microseconds
- `nsec` - returns timestamp in nanoseconds

Examples:
```sql
-- Find documents with exact current timestamp
SELECT * FROM logs WHERE timestamp = now(sec)

-- Filter documents with timestamps in the future (milliseconds)
SELECT * FROM schedules WHERE start_time > now(msec)

-- Update a document with current timestamp in nanoseconds
UPDATE items SET last_modified = now(nsec) WHERE id = 100

-- Set both creation time and modification time
UPDATE users SET created_at = now(sec), updated_at = now(sec) WHERE status = 'new'
```
```go
// Find events that occurred in the past
query := DB.Query("events").
    WhereExpressions(reindexer.Field{Name: "timestamp"}, reindexer.LE, reindexer.Now{TimeUnit: reindexer.Sec})

// Update document with current microsecond timestamp
res, err := DB.Query("items").
    Where("id", reindexer.EQ, 42).
    SetExpression("updated_at", "now(usec)").
    Update().
    FetchAll()

// Insert document with serial ID and current timestamp
item := Item{Name: "test"}
DB.Insert("items", &item, "id=serial()", "created_at=now(msec)")
```

Notes:
- The returned timestamp represents seconds (or subunits) since the Unix epoch (January 1, 1970)
- Time resolution depends on the specified unit - use nsec for maximum precision
- All instances of Now() within a single query share the same value, which is computed at the start of the query execution
- Useful for implementing TTL (Time-To-Live) functionality and audit logging
- The time unit is a bare word or a single-quoted string: `now(msec)` and `now('msec')`. Double quotes name an identifier, so `now("msec")` is an error

### Arithmetic expressions in WHERE

A `WHERE` condition can compare an arithmetic expression. The expression can stand on the left, on the right, or on both sides.

```sql
SELECT * FROM items WHERE price * 2 > 100
SELECT * FROM items WHERE (price - discount) / 2 >= 10
SELECT * FROM items WHERE price * 2 > discount + 10
SELECT * FROM logs WHERE now(msec) - timestamp < 60000
```

Spaces around operators do not matter: `price*2` and `price * 2` are the same expression. A plain comparison `id = 10` is still a filter by the field `id`.

Fields in an expression must be numeric and not arrays: a string or array field, a string literal or `NULL` is an error. `LIKE` and `IS NULL` are not supported for an arithmetic expression.

#### Values on the left side

A value or a list can stand on the left of a field or an expression. `RANGE` takes lower and upper bounds in that order. For subqueries, see [Comparison with a subquery](#comparison-with-a-subquery).

| Condition | Left | Right | Result |
|---|---|---|---|
| `=`, `IN` | a value or a list | a field or an expression | Turned around. `(1, 2) = id` is `id IN (1, 2)` |
| `<`, `<=`, `>`, `>=` | one value | a field or an expression | Turned around, and the operator is mirrored. `5 < price` is `price > 5` |
| `<`, `<=`, `>`, `>=` | a list | a field | Error. `(10, 20) > price` |
| `<`, `<=`, `>`, `>=` | a field | a list | Error. `price > (10, 20)` |
| `<`, `<=`, `>`, `>=` | a list | an expression | True if any value matches. `(10, 20) > price * 2` is `price * 2 < (10, 20)` |
| `<`, `<=`, `>`, `>=` | an expression | a list | True if any value matches. `flat_array_len(tags) < (2, 5)` matches lengths 0–4 |
| `ALLSET` | a value or a list | a field | Stays as written. True if every element of the field is one of the values. An empty field does not match. `(1, 7) ALLSET tags` is not `tags ALLSET (1, 7)` |
| `ALLSET` | a value or a list | an expression | Stays as written. True if the result is one of the values. `(1, 2) ALLSET price / 5` is true when the result is 1 or 2 |
| `ALLSET` | an expression | a value or a list | True if every listed value equals the result. `ALLSET (2, 2)` is equivalent to `= 2`; `ALLSET (1, 2)` matches nothing. An empty list does not match |
| `RANGE` | a value or a list | two values | True if at least one value on the left lies within the bounds. `5 RANGE (1, 10)` |
| `RANGE` | a value or a list | a field | Stays as written. The field holds the two bounds. See [Array field on the right of RANGE](#array-field-on-the-right-of-range). `5 RANGE price_range` |
| `RANGE` | a value or a list | an expression or a function | Error. `5 RANGE price * 2` and `5 RANGE now()` |

Values can also be compared with values, as in `3 > 1` or `5 RANGE (1, 10)`. The condition stays as written.

A string compared with a number must hold a number: `5 = '5'` is true, `5 = 'a'` is an error.

```sql
SELECT * FROM items WHERE (1, 7) ALLSET tags
SELECT * FROM items WHERE 2 ALLSET price / 5
SELECT * FROM items WHERE (10, 20) > price * 2
SELECT * FROM items WHERE flat_array_len(tags) < (2, 5)
```

#### Comparison with a subquery

An expression, a value or a list of values can be compared with a subquery on either side. The subquery is not an operand inside the expression, so `id + (SELECT ...)` and `(SELECT ...) - 50` are errors. Two subqueries cannot be compared with each other: `(SELECT ...) = (SELECT ...)` is an error with any condition.

An expression here is an [arithmetic expression](#arithmetic-expressions-in-where). A plain number and a `now()` call without arithmetic, such as `now()` or `now(msec)`, are values. Where the row says "either side", the sides can be swapped: `now() > (SELECT year FROM other)` is `(SELECT year FROM other) < now()`.

For `RANGE`, the bounds are not reordered. When a subquery returns them, use `ORDER BY` in it.

| Condition | Left | Right | Result |
|---|---|---|---|
| `=`, `IN` | anything except a subquery, either side | a subquery | True if at least one returned value matches. Any number of values is allowed |
| `<`, `<=`, `>`, `>=` | an expression, either side | a subquery | Exactly one returned value, as with a field. An empty result or several values is an error. Use an aggregation such as `max()` |
| `<`, `<=`, `>`, `>=` | a number or `now()`, either side | a subquery | True if at least one returned value matches. False for an empty result |
| `<`, `<=`, `>`, `>=` | a list of values, either side | a subquery | Error. `(1, 5) > (SELECT id FROM other)` |
| `ALLSET` | an expression, a number or `now()` | a subquery | True if every returned value equals the left side, including duplicates. False for an empty result |
| `ALLSET` | a value or a list | a subquery | True if every returned value is one of the listed values. False for an empty result |
| `ALLSET` | a subquery | a field, an expression or values | True if the returned values contain every value of the right side. An empty field on the right does not match. One value on the right is the same as `IN` |
| `RANGE` | an expression, a number or `now()` | a subquery | Exactly two returned values. True if the left side lies within them |
| `RANGE` | a value or a list | a subquery | Exactly two returned values. True if at least one listed value lies within them |
| `RANGE` | a subquery | two values | True if at least one returned value lies within the bounds. False when none does |
| `RANGE` | a subquery | a field | The field holds the two bounds. See [Array field on the right of RANGE](#array-field-on-the-right-of-range). `(SELECT price FROM other) RANGE price_range` |
| `RANGE` | a subquery | an expression or a function | Error. `(SELECT ...) RANGE age + 1` and `(SELECT ...) RANGE now()` |

```sql
SELECT * FROM items WHERE price * 2 > (SELECT max(price) FROM other)
SELECT * FROM items WHERE (SELECT updated_at FROM other WHERE id = 1) < now() - 60
SELECT * FROM items WHERE 5 > (SELECT price FROM other)
SELECT * FROM items WHERE price * 2 IN (SELECT price FROM other)
SELECT * FROM items WHERE (1, 2, 3) ALLSET (SELECT id FROM other)
SELECT * FROM items WHERE (SELECT id FROM other) ALLSET tags
SELECT * FROM items WHERE price * 2 RANGE (SELECT price FROM other ORDER BY price)
SELECT * FROM items WHERE (SELECT price FROM other) RANGE (10, 30)
```

#### Array field on the right of RANGE

The field stores the two bounds in order: `[10, 1]` matches nothing. A document matches when at least one value on the left lies between them, inclusive. A missing field, a null bound or any other number of elements does not match. Strings use the collation of the first field from the left. `name RANGE names` uses the collation of `name`, like any other comparison of two fields, and `('M') RANGE names` uses the collation of `names`.

```sql
SELECT * FROM items WHERE price RANGE price_range
```

The left side can also be a list, an expression, `now()`, `flat_array_len()` or a subquery. An indexed field on the right has to be an array. `150 RANGE price_range` reads every document; on a large namespace two indexed fields are faster: `min_price <= 150 AND max_price >= 150`.

#### Names and quotes

`+` and `-` in `WHERE` are operators. An unquoted name that contains them is an expression.

| SQL | Meaning |
| --- | --- |
| `id = 10` | filter by the field `id` |
| `id + date = 10` | expression: `id` plus `date` |
| `id+date = 10` | the same expression |
| `"id+date" = {1, '2025-07-01'}` | filter by the composite index `id+date` |
| `name = 'id + date'` | filter by the field `name` equal to the string `id + date` |

The words `select`, `not` and `equal_position` start other constructs in `WHERE`: at the start of a condition `not` is a logical `NOT` and `equal_position(...)` is a clause, and `(select` opens a subquery. So that one rule holds in every position, an operand of more than one token, such as an expression or a name in parentheses, must double-quote these words wherever they appear in it, even after an operator: `1 + "not"`, not `1 + not`. An operand that is a single name (`id = not`, `id = select`) and a function argument (`flat_array_len(not)`) need no quotes.

```sql
SELECT * FROM ns WHERE "not" + 1 > 5
SELECT * FROM ns WHERE "equal_position" * 2 = 1
SELECT * FROM ns WHERE ("select" * price) > id / 2
SELECT * FROM ns WHERE (SELECT max(id) FROM other) > id + 1
SELECT * FROM ns WHERE id = not AND flat_array_len(select) > 0
```

In `ORDER BY`, a sort expression is written in single quotes and spaces matter: `'id+date'` is the composite index, `'id + date'` is an expression. See [Sort](#sort).

In the HTTP API DSL, a computed expression is `left_expression` or `right_expression` with `"type": "expression"`.

#### Arithmetic expressions in Go

`reindexer.ArithmeticExpression` is an operand of `WhereExpressions`. Its text is written as in SQL `WHERE`, and the server parses it when the query is executed. The `index` argument of `Where()` and the other `Where*` methods is a field name. `db.QueryFrom` does not read `left_expression` or `right_expression`.

```go
// SELECT * FROM items WHERE price * 2 > 100
query := db.Query("items").
	WhereExpressions(reindexer.ArithmeticExpression{Expression: "price * 2"}, reindexer.GT, reindexer.Values{Values: []any{100}})

// SELECT * FROM items WHERE 5 < price * 2
query = db.Query("items").
	WhereExpressions(reindexer.Values{Values: []any{5}}, reindexer.LT, reindexer.ArithmeticExpression{Expression: "price * 2"})

// SELECT * FROM items WHERE price * 2 > (SELECT max(price) FROM other)
query = db.Query("items").
	WhereExpressions(reindexer.ArithmeticExpression{Expression: "price * 2"}, reindexer.GT,
		reindexer.SubQuery{SubQuery: db.Query("other").AggregateMax("price")})
```

`now()` and `flat_array_len()` are written in that text, for example `now(msec) - timestamp`. A `WHERE` condition combines with `Or()`, `Not()` and brackets and works in `Update()`, `Delete()`, joins and subqueries.

`Set` accepts `ArithmeticExpression` and passes the text to `SetExpression`. That text follows the [UPDATE SET](#update-queries) rules, not the `WHERE` rules. A string passed to `Set()` is stored as a string.

```go
// UPDATE items SET discount = discount * 2 + 1 WHERE price * 2 > 60
_, err := db.Query("items").
	WhereExpressions(reindexer.ArithmeticExpression{Expression: "price * 2"}, reindexer.GT, reindexer.Values{Values: []any{60}}).
	Set("discount", reindexer.ArithmeticExpression{Expression: "discount * 2 + 1"}).
	Update().FetchAll()
```

Operands of `WhereExpressions` and their SQL counterparts:

| Go | SQL |
| --- | --- |
| `reindexer.Field{Name: "price"}` | `price` |
| `reindexer.Values{Values: []any{10, 20}}` | `(10, 20)` |
| `reindexer.ArithmeticExpression{Expression: "price * 2"}` | `price * 2` |
| `reindexer.FlatArrayLen{Field: "tags"}` | `flat_array_len(tags)` |
| `reindexer.Now{TimeUnit: reindexer.Msec}` | `now(msec)` |
| `reindexer.SubQuery{SubQuery: db.Query("other").Select("price")}` | `(SELECT price FROM other)` |

Supported combinations of operands:

| Left | Right |
| --- | --- |
| a field | a field, values, a function, an expression or a subquery |
| values | a field, values, an expression or a subquery |
| a function (`FlatArrayLen`, `Now`) | values or a subquery |
| an expression | a field, values, an expression or a subquery |
| a subquery | a field, values, a function or an expression |

To put `flat_array_len()` or `now()` on the left of a field, or on the right of values, pass the call as text: `reindexer.ArithmeticExpression{Expression: "flat_array_len(tags)"}`. Comparisons follow [Values on the left side](#values-on-the-left-side) and [Comparison with a subquery](#comparison-with-a-subquery). Names in the text are quoted by the rules of [Names and quotes](#names-and-quotes), for example ``reindexer.ArithmeticExpression{Expression: `"not" + 1`}``. Escapes inside names are described in [Escaping in strings and names](#escaping-in-strings-and-names).

### Update queries

UPDATE queries are used to modify existing items of a namespace.
There are several kinds of update queries: updating existing fields, adding new fields and dropping existing non-indexed fields.

General UPDATE SQL-Syntax:
```sql
UPDATE nsName
SET field1 = value1, field2 = value2, ..
WHERE condition;
```

It is also possible to use arithmetic expressions with +, -, /, \* and brackets

```sql
UPDATE NS SET field1 = field2+field3-(field4+5)/2
```

including functions like `now()`, `sec()` and `serial()`. To use expressions from Golang code, call `SetExpression()` or pass `reindexer.ArithmeticExpression` to `Set()`. A string passed to `Set()` is stored as a string.

```go
db.Query("NS").SetExpression("field1", "field2+field3-(field4+5)/2").Update()
db.Query("NS").Set("field1", reindexer.ArithmeticExpression{Expression: "field2+field3-(field4+5)/2"}).Update()
```

To make an array-field empty

```sql
UPDATE NS SET arrayfield = [] WHERE id = 100
```

and set it to null

```sql
UPDATE NS SET field = NULL WHERE id > 100
```

In case of non-indexed fields, setting its value to a value of a different type will replace it completely; in case of indexed fields, it is only possible to convert it from adjacent type (integral types and bool), numeric strings (like "123456") to integral types and back. Setting indexed field to null resets it to a default value.

It is possible to add new fields to existing items

```sql
UPDATE NS SET newField = 'Brand new!' WHERE id > 100
```

and even add a new field by a complex nested path like this

```sql
UPDATE NS SET nested.nested2.nested3.nested4.newField = 'new nested field!' WHERE id > 100
```

will create the following nested objects: nested, nested2, nested3, nested4 and newField as a member of object nested4.

Example of using Update queries in golang code:

```go
db.Query("items").Where("id", reindexer.EQ, 40).Set("field1", value1).Set("field2", value2).Update()
```
- there can be multiple `.Set` expressions - one for a field. Also, it is possible to combine several `Set...` expressions of different types in one query, like this: `Set().SetExpression().SetObject()...`

#### Updating a missing indexed field

`UPDATE` can set an indexed field that was absent from a document. The field is added at the index's JSON path, appears in the updated document, and can be found through the index. When the namespace uses persistent storage, the new value is preserved after a restart.

For example, suppose index `idx` has `json_paths: ["field"]` and a document contains `{"id": 0, "data": "12345"}`:

```sql
UPDATE ns SET field = 10 WHERE id = 0
SELECT * FROM ns WHERE idx = 10
```

The updated document is `{"id": 0, "data": "12345", "field": 10}`, and the `SELECT` query returns it. If the index name differs from its JSON path, the `SET` clause can use either name or JSON path.

For an index with multiple JSON paths, specify the path to update instead of the index name. For example, if `idx` has `json_paths: ["field1", "field2"]`, use `SET field1 = 10` or `SET field2 = 10`. Updating `idx` by name is ambiguous and returns an error.

#### Update queries with inner joins and subqueries

Inner join and subquery may also be used as WHERE conditions. Inner joins don't actually join items, but are applied as filtering conditions.

SQL syntax:
```sql
UPDATE ns SET val = 100 WHERE INNER JOIN (SELECT * FROM join_ns WHERE id > 100) ON ns.id = join_ns.id
UPDATE ns SET val = 100 WHERE field = (SELECT id FROM subq_ns WHERE val = 200)
```
Go syntax:
```go
db.Query(items).
	OpenBracket()
		q.InnerJoin(DB.Query(joinItems).Where("id", reindexer.GT, 100)).
		On("ID", reindexer.EQ, "ID")
	q.CloseBracket().
	Set("val", 100).Update()

DB.Query(items).
	Where("field", reindexer.EQ,
		DB.Query(subq_ns).Select("id").Where("val", reindexer.EQ, 200)
	).
	Set("val", 100).Update()
```

#### Update field with object

Reindexer enables to update and add object fields. Object can be set by either a struct, a map or a byte array (that is a JSON version of object representation).

```go
type ClientData struct {
    Name          string `reindex:"name" json:"name"`
	Age           int    `reindex:"age" json:"age"`
	Address       int    `reindex:"year" json:"year"`
	Occupation    string `reindex:"occupation" json:"occupation"`
	TaxYear       int    `reindex:tax_year json:"tax_year"`
	TaxConsultant string `reindex:tax_consultant json:"tax_consultant"`
}
type Client struct {
	ID      int         `reindex:"id" json:"id"`
	Data    ClientData  `reindex:"client_data" json:"client_data"`
	...
}
clientData := updateClientData(clientId)
db.Query("clients").Where("id", reindexer.EQ, 100).SetObject("client_data", clientData).Update()
```

In this case, `Map` in golang can only work with string as a key. `map[string]interface{}` is a perfect choice.

Updating an object field via SQL statement:

```sql
UPDATE clients SET client_data = {"Name":"John Doe","Age":40,"Address":"Fifth Avenue, Manhattan","Occupation":"Bank Manager","TaxYear":1999,"TaxConsultant":"Jane Smith"} WHERE id = 100;
```

#### Remove field via update-query

`UPDATE DROP` removes fields or array elements from the items matched by the query. It changes item data, but does not remove index definitions or alter the namespace schema.

Complete fields can be dropped if they are non-indexed or belong to sparse indexes. Dropping a non-sparse indexed field is not supported.

SQL syntax:

```sql
UPDATE nsName
DROP field1, field2, ..
WHERE condition;
```

Nested JSON paths and array indexes are supported:

```sql
-- Remove a field
UPDATE items DROP obsolete WHERE id = 100;

-- Remove a nested field
UPDATE items DROP metadata.legacy WHERE id = 100;

-- Remove the element at the zero-based index 2
UPDATE items DROP tags[2] WHERE id = 100;

-- Remove all existing array elements, leaving an empty array
UPDATE items DROP tags[*] WHERE id = 100;
```

Paths are resolved independently for each matched item and for each array branch. A path may legitimately exist only in some branches of a heterogeneous array. Branches where the path is missing are skipped without an error, while the operation is applied to every node that was found. An array index outside the array bounds is also treated as a missing target and produces no change.

For example, the following query removes the first `tags` element from the first and third branches and skips the second branch:

```json
{
  "items": [
    {"tags": [1, 2]},
    {"name": "item"},
    {"tags": [3, 4]}
  ]
}
```

```sql
UPDATE nsName DROP items[*].tags[0];
```

DSL syntax:

```json
{
  "namespace": "items",
  "type": "update",
  "drop_fields": [
    "obsolete",
    "metadata.legacy",
    "tags[2]"
  ]
}
```

Go API:

```go
db.Query("items").Where("id", reindexer.EQ, 40).Drop("field1").Drop("field2").Update()
```

#### Update array elements by indexes

Reindexer update mechanism enables to modify array fields: to modify a certain item of an existing array or even to replace an entire field.

To update an item subscription operator syntax is used:

```sql
UPDATE NS SET array[*].prices[0] = 9999 WHERE id = 5
```

where `*` means all items.

To update entire array the following is used:

```sql
UPDATE NS SET prices = [999, 1999, 2999] WHERE id = 9
```

any non-indexed field can be easily converted to array using this syntax.

Reindexer also allows to update items of object arrays:

```sql
UPDATE NS SET extra.objects[0] = {"Id":0,"Description":"Updated!"} WHERE id = 9
```

also like this

```golang
db.Query("clients").Where("id", reindexer.EQ, 100).SetObject("extra.objects[0]", updatedValue).Update()
```

Reindexer supports heterogeneous arrays:

```sql
UPDATE NS SET info = ["hi", "bro", 111, 2.71] WHERE id = 9
```

```golang
	q := DB.Query(ns).Where("id", reindexer.EQ, 1).Set("array", []interface{}{"whatsup", 777, "bro"})
	res, err := q.Update().FetchAll()
```

Index array-fields support values that can be converted to an index type only. When saved, such values may change precision due to conversion.

```sql
UPDATE NS SET prices_idx = [11, '2', 3]
```

An array on the right-hand side replaces the entire value selected on the left-hand side; it does not append elements. This also works for indexed array fields and nested arrays. For example, given `idx = [[1, 2], [3, 4]]`, each of the following statements produces the shown value of `idx` (run each statement independently):

| UPDATE statement | Resulting `idx` |
| --- | --- |
| `UPDATE NS SET idx = [[5, 6], [7, 8]] WHERE id = 9` | `[[5, 6], [7, 8]]` |
| `UPDATE NS SET idx[0] = [5, 6] WHERE id = 9` | `[[5, 6], [3, 4]]` |
| `UPDATE NS SET idx[*] = [5, 6] WHERE id = 9` | `[[5, 6], [5, 6]]` |
| `UPDATE NS SET idx[0][0] = [5, 6] WHERE id = 9` | `[[[5, 6], 2], [3, 4]]` |
| `UPDATE NS SET idx[0][*] = [5, 6] WHERE id = 9` | `[[[5, 6], [5, 6]], [3, 4]]` |
| `UPDATE NS SET idx[*][0] = [5, 6] WHERE id = 9` | `[[[5, 6], 2], [[5, 6], 4]]` |
| `UPDATE NS SET idx[*][*] = [5, 6] WHERE id = 9` | `[[[5, 6], [5, 6]], [[5, 6], [5, 6]]]` |

`[*]` selects every existing element at that level and assigns the right-hand value to each one. It does not create new elements. The selected element can itself be replaced with an array, even if it previously held a scalar. Indexed array fields still require every resulting scalar value to be convertible to the index type.

The same syntax applies to arrays of objects and objects containing arrays. Given `nested = [{"values": [1]}, {"values": [2]}]`:

```sql
UPDATE NS SET nested[*].values = [3, 4] WHERE id = 9
```

This produces `nested = [{"values": [3, 4]}, {"values": [3, 4]}]`. To replace an entire object in the array, use a path such as `nested[0]` and an object value:

```sql
UPDATE NS SET nested[0] = {"values": [5, 6]} WHERE id = 9
```

For a point field, an array of two coordinates replaces the whole point, for example `UPDATE NS SET location = [10.5, 20.5] WHERE id = 9`. A float vector field likewise accepts a complete vector with the dimension configured for its index, such as `UPDATE NS SET vec_idx = [0.1, 0.2, 0.3] WHERE id = 9`. If the vector index is configured as an array, use an array of vectors to replace the whole field, or select one vector to replace:

```sql
UPDATE NS SET vec_idx = [[0.1, 0.2, 0.3], [0.4, 0.5, 0.6]] WHERE id = 9
UPDATE NS SET vec_idx[0] = [0.7, 0.8, 0.9] WHERE id = 9
```

Vector coordinates cannot be updated through nested array indexes such as `vec_idx[0][0]`; replace the vector instead.

#### Concatenate arrays

To add items to an existing array the following syntax is supported:

```sql
UPDATE NS SET integer_array = integer_array || [5,6,7,8]
```

and

```sql
UPDATE NS SET integer_array = [1,2,3,4,5] || integer_array
```

The first one adds elements to the end of `integer_array`, the second one adds 5 items to the front of it. To make this code work in Golang `SetExpression()` should be used instead of `Set()`.

#### Remove array elements by values

To remove items by value into an existing array the following syntax is supported:

```sql
UPDATE NS SET integer_array = array_remove(integer_array, [5,6,7,8])
```

and

```sql
UPDATE NS SET integer_array = array_remove_once(integer_array, [5,6,7,8,6])
```

The first one removes all occurrences of the listed values in `integer_array`, the second one deletes only the first occurrence found. To make this code work in Golang `SetExpression()` should be used instead of `Set()`.
If you need to remove one value, you can use square brackets `[5]` or simple value `5`.

```sql
UPDATE NS SET integer_array = array_remove(integer_array, [5])
```
```sql
update ns set integer_array = array_remove(integer_array, 5)
```

Remove command can be combined with array concatenate:

```sql
UPDATE NS SET integer_array = array_remove_once(integer_array, [5,6,7,8]) || [1,2,3]
```

also like this

```golang
db.Query("main_ns").SetExpression("integer_array", "array_remove(integer_array, [5,6,7,8]) || [1,2,3]").Update()
```

It is possible to remove the values of the second field from the values of the first field. And also add new values etc.
Note: The first parameter in commands is expected to be an array/field-array, the second parameter can be an array/scalar/field-array/field-scalar. For values compatibility/convertibility required

```sql
UPDATE NS SET integer_array = [3] || array_remove(integer_array, integer_array2) || integer_array3 || array_remove_once(integer_array, [8,1]) || [2,4]
```
```sql
UPDATE NS SET integer_array = array_remove(integer_array, integer_array2) || array_remove(integer_array, integer_array3) || array_remove_once(integer_array, [33,777])
```

```golang
db.Query("main_ns").SetExpression("integer_array", "[3] || array_remove(integer_array, integer_array2) || integer_array3 || array_remove(integer_array, [8,1]) || [2,4]").Update()
```

### Delete queries

Reindexer also supports `delete` queries. Those queries may contain conditions, inner joins, and subqueries. Inner joins don't actually join items, but are applied as filtering conditions.

SQL syntax for delete queries:
```sql
DELETE FROM ns WHERE field = 111
DELETE FROM ns WHERE id < 5 OR INNER JOIN ns_join ON ns.id = ns_join.id
DELETE FROM ns WHERE id < 5 OR INNER JOIN (SELECT * FROM ns_join WHERE age > 18) ON ns.id = ns_join.id
DELETE FROM ns WHERE id = (SELECT id FROM sub_ns WHERE age < 13)
```

Go syntax for delete queries:
```go
// Delete query with INNER JOIN
DB.Query(ns).Where("id", reindexer.EQ, 1).
	OpenBracket().
		InnerJoin(
			DB.Query(join_ns).Where("DEVICE", reindexer.EQ, "android"),
			"some random name").
		On("PRICE_ID", reindexer.SET, "ID")
	CloseBracket().
	Delete()

// Delete query with subquery
DB.Query(ns).
	Where("ID", reindexer.EQ,
		DB.Query(sub_ns).Select("id").Where("age", reindexer.LT, 13)
	).
	Delete()
```

### Truncate queries

`Truncate` is more effective alternative to `delete`-query for cases, when you need to remove all the items from namespace without filtering:
```sql
TRUNCATE ns
```

Go syntax:
```go
DB.TruncateNamespace(ns)
```

Unlike queries like `delete * from ns`, `truncate` also deallocates dynamic memory associated with indexing structures and does not bloat `WAL` with serialized primary keys of deleted items.

### Transactions and batch update

Reindexer supports transactions. Transactions perform atomic namespace updates. There are synchronous and async transactions available. To start transaction method `db.BeginTx()` is used. This method creates transaction object, which provides usual Update/Upsert/Insert/Delete interface for application.
For RPC clients there is transactions count limitation - each connection can't have more than 1024 open transactions at the same time.

#### Synchronous mode

```go
	// Create new transaction object
	tx, err := db.BeginTx("items");
	if err != nil {
		panic(err)
	}
	// Fill transaction object
	tx.Upsert(&Item{ID: 100})
	tx.Upsert(&Item{ID: 101})
	tx.Query().WhereInt("id", reindexer.EQ, 102).Set("Name", "Petya").Update()
	// Apply transaction
	if err := tx.Commit(); err != nil {
		panic(err)
	}
```

#### Async batch mode

For speed up insertion of bulk records async mode can be used.

```go
	// Create new transaction object
	tx, err := db.BeginTx("items");
	if err != nil {
		panic(err)
	}
	// Prepare transaction object async.
	tx.UpsertAsync(&Item{ID: 100},func(err error) {})
	tx.UpsertAsync(&Item{ID: 100},func(err error) {})
	// Wait for async operations done, and apply transaction.
	if err := tx.Commit(); err != nil {
		panic(err)
	}
```

The second argument of `UpsertAsync` is completion function, which will be called after receiving server response. Also, if any error occurred during prepare process, then `tx.Commit` should
return an error.
So it is enough, to check error returned by `tx.Commit` - to be sure, that all data has been successfully committed or not.

#### Transactions commit strategies

Depending on amount of changes in transaction there are 2 possible Commit strategies:

- Locked atomic update. Reindexer locks namespace and applying all changes under common lock. This mode is used with small amounts of changes.
- Copy & atomic replace. In this mode Reindexer makes namespace's snapshot, applying all changes to this snapshot, and atomically replaces namespace without lock

The amount of data for selecting a Commit strategy can be selected in the namespace configuration. Check fields `StartCopyPolicyTxSize`, `CopyPolicyMultiplier` and `TxSizeToAlwaysCopy` in `struct DBNamespacesConfig`([describer.go](describer.go))

If transaction size is less than `TxSizeToAlwaysCopy`, reindexer uses extra heuristic and trying to avoid namespace copying, if there were no selecting queries seen for this namespace.
In some cases this heuristic may increase selects latency, so it may be disabled by setting `REINDEXER_NOTXHEURISTIC` env variable to any non-empty value.

#### Implementation notes

1. Transaction object is not thread safe and can't be used from different goroutines;
2. Transaction object holds Reindexer's resources, therefore application should explicitly call Rollback or Commit, otherwise resources will leak;
3. It is safe to call Rollback after Commit;
4. It is possible to call Query from transaction by call `tx.Query("ns").Exec() ...`;
5. Only serializable isolation is available, i.e. each transaction takes exclusive lock over the target namespace until all the steps of the transaction committed.

### Merge

`MERGE` appends the rows of one or more queries to the main query. The queries may read different namespaces. `Limit` and `Offset` belong to the main query and are applied to the merged result; an inner query cannot set its own limit or offset. Joins inside a merged query are described in [Join](#join). Aggregations of the main query apply to every merged subquery; see [Aggregations](#aggregations).

```sql
SELECT * FROM books WHERE year > 2000
MERGE (SELECT * FROM archived_books WHERE year > 1990)
```

```go
it := db.Query("books").
	Where("year", reindexer.GT, 2000).
	Merge(db.Query("archived_books").Where("year", reindexer.GT, 1990)).
	Exec()
```

Without `Sort()` / `ORDER BY`, rows of the main query come first, then each merged query in the order it was written. Within one query the smaller row id comes first.

#### Sorting

`Sort()` / `ORDER BY` belongs to the main query. `ORDER BY` inside `MERGE (...)` is rejected, except for a hybrid reranker ([Hybrid search](hybrid.md#merging-queries-results)). The sort is applied in every merged namespace and then to the concatenated rows. The same field name is resolved separately in each namespace. A field missing from one of the namespaces is checked with that query's strict mode.

When the sort keys are equal, the tie-break follows the direction of the first entry. `ASC` puts the smaller row id and the earlier merged query first. `DESC` puts the larger row id and the later merged query first.

A joined field (`joined_namespace.field`) is resolved in each merged query's own join. Every merged query must join that namespace; the joined row must be unique, the same as for a query without `MERGE`. An expression may mix the main document's fields with joined fields.

A merge of ranked fulltext or KNN queries without an explicit sort is ordered by rank. Fulltext, inner-product KNN and cosine KNN put the higher rank first; L2 KNN puts the smaller distance first. Equal ranks use the same tie-break as that direction. `rank()` is allowed in an explicit sort expression when every merged query is ranked. See [Full-text search](fulltext.md#merging-queries-results) and [Hybrid search](hybrid.md#merging-queries-results).

```sql
SELECT * FROM books ORDER BY year ASC, id DESC
MERGE (SELECT * FROM archived_books WHERE year > 1990)
```

```go
it := db.Query("books").
	Merge(db.Query("archived_books").Where("year", reindexer.GT, 1990)).
	Sort("year", false).
	Sort("id", true).
	Exec()
```

`merged_query_id()` in a sort expression is `0` for a row of the main query and `1`, `2`, `3`, ... for each following merged query. Joined queries stay `0`. With `ASC` the main query's rows come first:

```sql
SELECT * FROM books
MERGE (SELECT * FROM archived_books)
ORDER BY 'merged_query_id()', id
```

```go
it = db.Query("books").
	Merge(db.Query("archived_books")).
	Sort("merged_query_id()", false).
	Sort("id", false).
	Exec()
```

#### Deduplication

If several merged queries read the same namespace, with the same field list, and return the same document, one copy is kept: the one that comes first after sorting. A different `SELECT` list is a different projection, so both copies stay. Rows from different namespaces are not deduplicated.

```sql
SELECT * FROM books WHERE year > 2000
MERGE (SELECT * FROM books WHERE year < 2010)
```

```sql
SELECT * FROM books WHERE year > 2000
MERGE (SELECT id, title FROM books WHERE year < 2010)
```

In the first query a document that matches both conditions is returned once. In the second query the field lists differ, so that document is returned twice.

### Join

Reindexer can join documents from multiple namespaces into a single result:

```go
type Actor struct {
	ID        int    `reindex:"id"`
	Name      string `reindex:"name"`
	IsVisible bool   `reindex:"is_visible"`
}

// Fields, marked with 'joined' must also be exported - otherwise reindexer's binding will not be able to put data in those fields
type ItemWithJoin struct {
	ID          int      `reindex:"id"`
	Name        string   `reindex:"name"`
	ActorsIDs   []int    `reindex:"actors_ids"`
	ActorsNames []int    `reindex:"actors_names"`
	Actors      []*Actor `reindex:"actors,,joined"`
}
....

query := db.Query("items_with_join").Join(
	db.Query("actors").
		WhereBool("is_visible", reindexer.EQ, true),
	"actors"
).On("actors_ids", reindexer.SET, "id")

it := query.Exec()
defer it.Close()
```

In this example, Reindexer uses reflection under the hood to create Actor slice and copy Actor struct.

Join query may have from one to several `On` conditions connected with `And` (by default), `Or` or `Not` operators:

```go
query := db.Query("items_with_join").
	Join(
		db.Query("actors").
			WhereBool("is_visible", reindexer.EQ, true),
		"actors").
	On("actors_ids", reindexer.SET, "id").
	Or().
	On("actors_names", reindexer.SET, "name")
```

The query passed to `Join`, `InnerJoin`, or `LeftJoin` may contain subqueries in its `Where` conditions.

```go
visibleActorIDs := db.Query("actors").
	Select("id").
	WhereBool("is_visible", reindexer.EQ, true)

actors := db.Query("actors").
	Where("id", reindexer.SET, visibleActorIDs)

query := db.Query("items_with_join").
	Join(actors, "actors").
	On("actors_ids", reindexer.SET, "id")
```

An `InnerJoin` combines data from two namespaces where there is a match on the joining fields in both namespaces. A `LeftJoin` returns all valid items from the namespaces on the left side of the `LeftJoin` keyword, along with the values from the table on the right side, or nothing if a matching item doesn't exist. `Join` is an alias for `LeftJoin`.

`InnerJoins` can be used as a condition in `Where` clause:

```go
query1 := db.Query("items_with_join").
	WhereInt("id", reindexer.RANGE, []int{0, 100}).
	Or().
	InnerJoin(db.Query("actors").WhereString("name", reindexer.EQ, "ActorName"), "actors").
	On("actors_ids", reindexer.SET, "id").
	Or().
	InnerJoin(db.Query("actors").WhereInt("id", reindexer.RANGE, []int{100, 200}), "actors").
	On("actors_ids", reindexer.SET, "id")

query2 := db.Query("items_with_join").
	WhereInt("id", reindexer.RANGE, []int{0, 100}).
	Or().
	OpenBracket().
		InnerJoin(db.Query("actors").WhereString("name", reindexer.EQ, "ActorName"), "actors").
		On("actors_ids", reindexer.SET, "id").
		InnerJoin(db.Query("actors").WhereInt("id", reindexer.RANGE, []int{100, 200}), "actors").
		On("actors_ids", reindexer.SET, "id").
	CloseBracket()

query3 := db.Query("items_with_join").
	WhereInt("id", reindexer.RANGE, []int{0, 100}).
	Or().
	InnerJoin(db.Query("actors").WhereInt("id", reindexer.RANGE, []int{100, 200}), "actors").
	On("actors_ids", reindexer.SET, "id").
	Limit(0)
```

Note that usually `Or` operator implements short-circuiting for `Where` conditions: if the previous condition is true the next one is not evaluated. But in case of `InnerJoin` it works differently: in `query1` (from the example above) both `InnerJoin` conditions are evaluated despite the result of `WhereInt`.
`Limit(0)` as part of `InnerJoin` (`query3` from the example above) does not join any data - it works like a filter only to verify conditions.

#### Nested Join

A join query may also contain other join queries.

In the following example, `books` joins `authors`, `authors` joins `locations`, and `locations` joins `countries`. Each `InnerJoin` or `LeftJoin` call accepts the query for the joined namespace. The subsequent `On` clause defines the join condition between the parent namespace and that joined namespace.

```go
type Book struct {
	ID       int       `reindex:"id,,pk"`
	Title    string    `reindex:"title"`
	Price    int       `reindex:"price,tree"`
	AuthorID int       `reindex:"author_id"`
	Authors  []*Author `reindex:"authors,,joined"`
}

type Author struct {
	ID         int         `reindex:"id,,pk"`
	Name       string      `reindex:"name"`
	Age        int         `reindex:"age,tree"`
	LocationID int         `reindex:"location_id"`
	Locations  []*Location `reindex:"locations,,joined"`
}

type Location struct {
	ID        int        `reindex:"id,,pk"`
	City      string     `reindex:"city"`
	Code      int        `reindex:"code,tree"`
	CountryID int        `reindex:"country_id"`
	Countries []*Country `reindex:"countries,,joined"`
}

type Country struct {
	ID     int    `reindex:"id,,pk"`
	Name   string `reindex:"name"`
	Active bool   `reindex:"active"`
}
```

```go
countries := db.Query("countries").
	WhereBool("active", reindexer.EQ, true)

locations := db.Query("locations").
	WhereInt("code", reindexer.GE, 1)
locations.InnerJoin(countries, "countries").
	On("country_id", reindexer.EQ, "id")

authors := db.Query("authors").
	WhereInt("age", reindexer.GE, 40)
authors.InnerJoin(locations, "locations").
	On("location_id", reindexer.EQ, "id")

books := db.Query("books").
	WhereInt("price", reindexer.GE, 10)
books.InnerJoin(authors, "authors").
	On("author_id", reindexer.EQ, "id")

it := books.Exec()
defer it.Close()
if err := it.Error(); err != nil {
	panic(err)
}

for it.Next() {
	book := it.Object().(*Book)
	for _, author := range book.Authors {
		for _, location := range author.Locations {
			for _, country := range location.Countries {
				fmt.Printf("%s by %s in %s, %s\n", book.Title, author.Name, location.City, country.Name)
			}
		}
	}
}
```

In the Go query builder, the source query of an `InnerJoin` or `LeftJoin` call defines the parent query for the new join. Multiple joins called on the same source query are added to the same join level:

```go
root := db.Query("root")

// These are two joins of the root query.
// They do not create level1 -> level2 nesting.
root.InnerJoin(db.Query("level1"), "level1").
	On("level1_id", reindexer.EQ, "id").
	InnerJoin(db.Query("level2"), "level2").
	On("level2_id", reindexer.EQ, "id")
```

Use a joined query as the parent when the next join must be nested:

```go
level1 := db.Query("level1")
level1.InnerJoin(db.Query("level2"), "level2").
	On("level2_id", reindexer.EQ, "id")

root := db.Query("root")
root.InnerJoin(level1, "level1").
	On("level1_id", reindexer.EQ, "id")
```

In SQL, put a nested joined query in parentheses:

```sql
SELECT * FROM books
WHERE price >= 10
INNER JOIN (
	SELECT * FROM authors
	WHERE age >= 40
	INNER JOIN (
		SELECT * FROM locations
		WHERE code >= 1
		INNER JOIN countries ON locations.country_id = countries.id
	) ON authors.location_id = locations.id
) ON books.author_id = authors.id
```

Join queries may be combined with `MERGE`. If the main query and a merged query both need joins, describe those joins inside each query:

```sql
SELECT * FROM books
WHERE price >= 10
INNER JOIN (
	SELECT * FROM authors
	WHERE age >= 40
	INNER JOIN locations ON authors.location_id = locations.id
) ON books.author_id = authors.id
MERGE (
	SELECT * FROM archived_books
	WHERE price >= 10
	INNER JOIN (
		SELECT * FROM authors
		WHERE age >= 40
		INNER JOIN locations ON authors.location_id = locations.id
	) ON archived_books.author_id = authors.id
)
```

`LEFT JOIN` and `INNER JOIN` keep their usual meaning wherever they appear. In the example below all matching `posts` are returned because the first join is a `LEFT JOIN`. The joined `comments`, however, are filtered by their own nested `INNER JOIN` with `moderation_flags`:

```go
posts := db.Query("posts")

comments := db.Query("comments")
comments.InnerJoin(db.Query("moderation_flags"), "flags").
	On("flag_id", reindexer.EQ, "id")

posts.LeftJoin(comments, "comments").
	On("id", reindexer.EQ, "post_id")
```

`JoinedObjects(field)` returns the joined objects for a root-level field. Their nested joined fields are already filled, so you can read them directly:

```go
it := books.Exec()
defer it.Close()

for it.Next() {
	book := it.Object().(*Book)
	authors, err := it.JoinedObjects("authors")
	if err != nil {
		panic(err)
	}

	for i, rawAuthor := range authors {
		author := rawAuthor.(*Author)
		fmt.Println(book.Authors[i].ID, author.Locations)
	}
}
```

You can also read nested joins through the iterator with `JoinedObjectsFor(parent, field)`. For example, pass an author to get that author's locations, then pass a location to get its countries.

To use this approach, replace the loop above with:

```go
for it.Next() {
	book := it.Object().(*Book)

	// JoinedObjects returns the joined objects for this root-level field.
	authors, err := it.JoinedObjects("authors")
	if err != nil {
		panic(err)
	}

	for _, rawAuthor := range authors {
		author := rawAuthor.(*Author)
		locations, err := it.JoinedObjectsFor(author, "locations")
		if err != nil {
			panic(err)
		}

		for _, rawLocation := range locations {
			location := rawLocation.(*Location)
			countries, err := it.JoinedObjectsFor(location, "countries")
			if err != nil {
				panic(err)
			}

			for _, rawCountry := range countries {
				country := rawCountry.(*Country)
				fmt.Printf("%s by %s in %s, %s\n", book.Title, author.Name, location.City, country.Name)
			}
		}
	}
}
```

`JoinedObjectsFor` expects a pointer. If `authors[i]` is already a pointer, pass `authors[i]`. If it holds a struct value, pass `&authors[i]` using the original slice returned by `JoinedObjects` or `JoinedObjectsFor`.

Use `it.JoinedObjects(field)` to get the joined items for a root-level object. `it.JoinedObjectsFor(it.Object(), field)` does the same when `it.Object()` is a pointer.

When using these methods:

- Read the joins after a successful `Next` or `NextObj`, before moving to the next row or calling `Close`.
- Field names are case-insensitive. An unknown field returns an error; a join with no matches returns `nil, nil`.
- `JoinedObjectsFor` returns `ErrJoinUnexpectedParent` if the parent is invalid, comes from another row, or is a nested object with no joins of its own.

`JoinedObjects` and `JoinedObjectsFor` return the joined items regardless of whether a `JoinHandler` is registered or what it returns, because Reindexer stores the joined items in the iterator before looking up the handler.

`ExecToJson` keeps the same structure. Joined rows appear as arrays on the item that owns that join:

```json
{
  "id": 1,
  "title": "Reindexer Guide",
  "joined_authors": [
    {
      "id": 10,
      "name": "Ada",
      "joined_locations": [
        {
          "id": 20,
          "city": "London",
          "joined_countries": [
            {"id": 30, "name": "United Kingdom", "active": true}
          ]
        }
      ]
    }
  ]
}
```

Join query details:

1. Joins inside joins are supported for `SELECT` queries (including `SELECT` queries with `MERGE`).
2. Joined queries may contain subqueries in `Where` conditions at any join depth.
3. `UPDATE` and `DELETE` may use nested `INNER JOIN` queries as filters, but joined data is not returned from modification queries.
4. To store `JOIN` results in a Go struct, the destination field must be exported and marked with the `reindex:"<field_name>,,joined"` struct tag. This tag is required for fields intended to receive joined data. Joined items may also be attached by implementing the `Joinable` interface or by using a custom `JoinHandler`.
5. `JoinedObjects(field)` returns root-level joined objects. Their nested data can be read through the joined fields in the structs or through `JoinedObjectsFor(parent, field)`.
6. Query options such as `Explain`, `Debug`, and `Strict` are applied recursively to joined queries at every depth.
7. Older clients or servers that still use `QueryFormatV1` cannot serialize nested joins. The Go binding rejects such queries with `nested joins are not supported by QueryFormatV1`.
8. For sharded namespaces, every joined query level must contain the required shard-key condition.

#### Anti-join

Reindexer does not support `ANTI JOIN` SQL construction, however, it supports logical operations with JOINs. In fact `NOT INNER JOIN ...` is totally equivalent to the `ANTI JOIN`:
```go
query := db.Query("items_with_join").
	Not().
	InnerJoin(
	db.Query("actors").
		WhereBool("is_visible", reindexer.EQ, true),
	"actors").
	On("id", reindexer.EQ, "id")
```
```SQL
SELECT * FROM items_with_join WHERE NOT INNER JOIN (SELECT * FROM actors WHERE is_visible = true) ON items_with_join.id = actors.id
```

#### Joinable interface

To avoid using reflection, `Item` can implement the `Joinable` interface. If that is implemented, Reindexer uses this instead of the slow reflection-based implementation. This increases overall performance by 10-20%, and reduces the amount of allocations.

```go
// Joinable interface implementation.
// Join adds items from the joined namespace to the `ItemWithJoin` object.
// When calling Joinable interface, additional context variable can be passed to implement extra logic in Join.
func (item *ItemWithJoin) Join(field string, subitems []interface{}, context interface{}) {

	switch field {
	case "actors":
		for _, joinItem := range subitems {
			item.Actors = append(item.Actors, joinItem.(*Actor))
		}
	}
}
```

### Subqueries (nested queries)

A condition could be applied to result of another query (subquery) included into the current query.
The condition may either be on resulting rows of the subquery:

```go
query := db.Query("main_ns").
	WhereQuery(db.Query("second_ns").Select("id").Where("age", reindexer.GE, 18), reindexer.GE, 100)
```
or between a field of main query's namespace and result of the subquery:
```go
query := db.Query("main_ns").
	Where("id", reindexer.EQ, db.Query("second_ns").Select("id").Where("age", reindexer.GE, 18))
```
The result of the subquery may either be a certain field pointed to by the `Select` method (in this case it must set the single field filter):
```go
query1 := db.Query("main_ns").
	WhereQuery(db.Query("second_ns").Select("id").Where("age", reindexer.GE, 18), reindexer.GE, 100)
query2 := db.Query("main_ns").
	Where("id", reindexer.EQ, db.Query("second_ns").Select("id").Where("age", reindexer.GE, 18))
```
or count of items satisfying to the subquery required by `ReqTotal` or `CachedTotal` methods:
```go
query1 := db.Query("main_ns").
	WhereQuery(db.Query("second_ns").Where("age", reindexer.GE, 18).ReqTotal(), reindexer.GE, 100)
query2 := db.Query("main_ns").
	Where("id", reindexer.EQ, db.Query("second_ns").Where("age", reindexer.GE, 18).CachedTotal())
```
or aggregation:
```go
query1 := db.Query("main_ns").
	WhereQuery(db.Query("second_ns").Where("age", reindexer.GE, 18).AggregateMax("age"), reindexer.GE, 33)
query2 := db.Query("main_ns").
	Where("age", reindexer.GE, db.Query("second_ns").Where("age", reindexer.GE, 18).AggregateAvg("age"))
```
`Min`, `Max`, `Avg`, `Sum`, `Count` and `CountCached` aggregations are allowed only. Subquery can not contain multiple aggregations at the same time.

Subquery can be applied to the same namespace or to the another one.

A subquery cannot contain another subquery, join, or merge.

If you want to check if at least one of the items is satisfying to the subqueries, you may use `ANY` or `EMPTY` condition:
```go
query1 := db.Query("main_ns").
	WhereQuery(db.Query("second_ns").Where("age", reindexer.GE, 18), reindexer.ANY, nil)
query2 := db.Query("main_ns").
		WhereQuery(db.Query("second_ns").Where("age", reindexer.LE, 18), reindexer.EMPTY, nil)
```

### Complex Primary Keys and Composite Indexes

A Document can have multiple fields as a primary key. To enable this feature add composite index to struct.
Composite index is an index that involves multiple fields, it can be used instead of multiple separate indexes.

```go
type Item struct {
	ID    int64 `reindex:"id"`     // 'id' is a part of a primary key
	SubID int   `reindex:"sub_id"` // 'sub_id' is a part of a primary key
	// Fields
	//	....
	// Composite index
	_ struct{} `reindex:"id+sub_id,,composite,pk"`
}
```

OR

```go
type Item struct {
	ID       int64 `reindex:"id,-"`         // 'id' is a part of primary key, WITHOUT personal searchable index
	SubID    int   `reindex:"sub_id,-"`     // 'sub_id' is a part of a primary key, WITHOUT a personal searchable index
	SubSubID int   `reindex:"sub_sub_id,-"` // 'sub_sub_id' is a part of a primary key WITHOUT a personal searchable index

	// Fields
	// ....

	// Composite index
	_ struct{} `reindex:"id+sub_id+sub_sub_id,,composite,pk"`
}
```

Also composite indexes are useful for sorting results by multiple fields:

```go
type Item struct {
	ID     int64 `reindex:"id,,pk"`
	Rating int   `reindex:"rating"`
	Year   int   `reindex:"year"`

	// Composite index
	_ struct{} `reindex:"rating+year,tree,composite"`
}

...
	// Sort query results by rating first, then by year
	query := db.Query("items").Sort("rating+year", true)

	// Sort query results by rating first, then by year, and put item where rating == 5 and year == 2010 first
	query := db.Query("items").Sort("rating+year", true, []interface{}{5,2010})
```

To query the composite index, pass `[]interface{}` to the `.WhereComposite` function of the Query builder:

```go
	// Get results where rating == 5 and year == 2010
	query := db.Query("items").WhereComposite("rating+year", reindexer.EQ,[]interface{}{5,2010})
```

All the fields in a regular (non-fulltext) composite index must be indexed. I.e. to be able to create composite index `rating+year`, it is necessary to create some kind of indexes for both `rating` and `year` first:

```go
type Item struct {
	ID     int64 `reindex:"id,,pk"`
	Rating int   `reindex:"rating,-"` // this field must be indexed (using index type '-' in this example)
	Year   int   `reindex:"year"`     // this field must be indexed (using index type 'hash' in this example)
	_ struct{} `reindex:"rating+year,tree,composite"`
}
```

### Aggregations

Reindexer allows to retrieve aggregated results. Currently Count, CountCached, Average, Sum, Minimum, Maximum, Facet and
Distinct
aggregations are supported.

- `Count` - get total number of documents that meet the query's conditions
- `CountCached` - get total number of documents that meet the query's conditions. Result value will be cached and may
  be reused by the other queries with CountCached aggregation
- `AggregateMax` - get maximum field value
- `AggregateMin` - get minimum field value
- `AggregateSum` - get sum field value
- `AggregateAvg` - get average field value
- `AggregateFacet` - get fields facet value
- `Distinct` - get list of unique values of the field

In order to support aggregation, `Query` has methods `AggregateAvg`, `AggregateSum`, `AggregateMin`, `AggregateMax`
, `AggregateFacet`, and `Distinct` should be called before the `Query` execution: this will ask Reindexer to
calculate data aggregations.
Aggregation Facet is applicable to multiple data columns and the result of that could be sorted by any data column or '
count' and cut off by offset and limit.
In order to support this functionality method `AggregateFacet` returns `AggregationFacetRequest` which has
methods `Sort`, `Limit` and `Offset`.

Queries with MERGE will apply aggregations from the main query to all the merged subqueries. Subqueries cannot have
their own aggregations. Available aggregations for MERGE-queries are: Count, CountCached, Sum, Min and Max.

To get aggregation results, `Iterator` has method `AggResults`: it is available after query execution and returns slice
of results.

Example code for aggregate `items` by `price` and `name`

```go
	query := db.Query("items")
	query.AggregateMax("price")
	query.AggregateFacet("name", "price").Sort("name", true).Sort("count", false).Offset(10).Limit(100)
	iterator := query.Exec()
	// Check the error
	if err := iterator.Error(); err != nil {
		panic(err)
	}
	defer iterator.Close()

	aggMaxRes := iterator.AggResults()[0]

	if aggMaxRes.Value != nil {
		fmt.Printf ("max price = %d\n", *aggMaxRes.Value)
	} else {
		fmt.Println ("no data to aggregate")
	}

	aggFacetRes := iterator.AggResults()[1]

	fmt.Printf ("'name' 'price' -> count")
	for _, facet := range aggFacetRes.Facets {
		fmt.Printf ("'%s' '%s' -> %d", facet.Values[0], facet.Values[1], facet.Count)
	}
```

```go
	query := db.Query("items")
	query.Distinct("name").Distinct("price")
	iterator := query.Exec()
	// Check the error
	if err := iterator.Error(); err != nil {
		panic(err)
	}
	defer iterator.Close()

	aggResults := iterator.AggResults()

	distNames := aggResults[0]
	fmt.Println ("names:")
	for _, name := range distNames.Distincts {
		fmt.Println(name[0])
	}

	distPrices := aggResults[1]
	fmt.Println ("prices:")
	for _, price := range distPrices.Distincts {
		fmt.Println(price[0])
	}
```

Sorting by aggregated`FACET`'s fields has distinct syntax in its SQL version:
```sql
SELECT FACET(name, price ORDER BY "name" ASC, "count" DESC) FROM items
```

`Distinct(field1,field2,...)`  works as follows
1. If a single field is specified (Scalar fields, arrays, and composite indexes are supported)
A namespace row is considered unique if
- The scalar is unique
- One of the array values is unique
- Composite value `v1+v2+..` is unique
All unique values (including all array values) are added to the distinct aggregation result
2. If multiple fields are specified (Scalar fields and arrays are supported.)
A table row is considered unique if
- Scalar `v1+v2+..` is unique
- Arrays are padded with empty values up to the same length. Scalars are represented as arrays of maximum length with the same value. It turns out to be a rectangular table. Each row of the `v1[i]+v2[i]+...` table is taken, and it checks whether there is such a value in the list of unique values.
 If at least one of these values is unique, then the string is considered unique.
The aggregation result adds up all the unique values `v1[i]+v2[i]+...`.

### Search in array fields

Let's consider the case of filtering data by multiple arrays.
Suppose we have the following data structure:

```go
type Element struct {
    Project   string   `reindex:"project"`
    Countries []string `reindex:"countries"`
}

type Filters struct {
    Filters []Element
    Array   []int `reindex:"array"`
}
```

with the following data:

```json
{
  "Filters": [
    {"Project": "wink", "Countries": ["ru", "am"]},
    {"Project": "dns", "Countries": ["ru"]}
  ],
  "Array": [10, 20],
  "Array2": [[1,2],[3,4]]
}
```

When filtering with the query:
```sql
SELECT * FROM Namespace WHERE Array = 10 AND Filters.Countries = 'ru'
```
or
```sql
SELECT * FROM Namespace WHERE array = 10 AND countries = 'ru'
```

the condition `Array = 10` checks whether the value `10` is present in the array `[10, 20]`,
the condition `Filters.Countries = 'ru'` checks whether the value `'ru'` is present in the array `["ru", "am"]`.
It does not matter at which position in the array the value was found.

#### Search in array fields with matching indexes

In some tasks, it is necessary to require that matches occur at the same indexes. To solve this problem, there is the function
`EQUAL_POSITION(FieldName1, FieldName2, ...)`, where the `FieldNameN` parameter can be a JSON path or an index name:

```sql
SELECT * FROM Namespace WHERE Filters.Project = 'wink' AND Array = 20 EQUAL_POSITION(Filters.Project, Array)
```

The query above will be processed as follows:

1. Values are extracted:
```
Filters.Project -> ["wink", "dns"]
Array           -> [10, 20]
```
2. The query condition is checked for array index 0:
```
Filters.Project[0]('wink') = 'wink' AND Array[0](10) = 20
```
3. The query condition is checked for array index 1:
```
Filters.Project[1]('dns') = 'wink' AND Array[1](20) = 20
```
4. Since the condition is not met for any of the array indexes, this document does not satisfy the query condition.

Consider another query:
```sql
SELECT * FROM Namespace WHERE Filters.Project = 'wink' AND Array = 10 EQUAL_POSITION(Filters.Project, Array)
```
1. Values are extracted:
```
Filters.Project -> ["wink", "dns"]
Array           -> [10, 20]
```
2. The query condition is checked for array index 0:
```
Filters.Project[0]('wink') = 'wink' AND Array[0](10) = 10
```
3. The query condition is checked for array index 1:
```
Filters.Project[1]('dns') = 'wink' AND Array[1](20) = 10
```
4. Since the condition is met for index 0, this document satisfies the query condition.

For conditions with parentheses, `EQUAL_POSITION(...)` applies to the conditions inside the parentheses. Multiple `EQUAL_POSITION` functions can be specified for a single set of parentheses.
`EQUAL_POSITION` can't be combined with the following conditions: `IS NULL`, `IS EMPTY`, `IN` (with an empty list of values), `ALLSET`, `KNN`, and `DWithin`. Such queries return an error.
Query examples:
```sql
SELECT * FROM Namespace WHERE (f1 >= 5 AND f2 = 100 EQUAL_POSITION(f1,f2)) OR (f3 = 3 AND f4 < 4 AND f5 = 7 EQUAL_POSITION(f3,f4,f5));

SELECT * FROM Namespace WHERE (f1 >= 5 AND f2 = 100 AND f3 = 3 AND f4 < 4 EQUAL_POSITION(f1,f3) EQUAL_POSITION(f2,f4)) OR (f5 = 3 AND f6 < 4 AND f7 = 7 EQUAL_POSITION(f5,f7));

SELECT * FROM Namespace WHERE f1 >= 5 AND (f2 = 100 AND f3 = 3 AND f4 < 4 EQUAL_POSITION(f2,f3)) AND f5 = 3 AND f6 < 4 EQUAL_POSITION(f1,f5,f6);
```
Both index names and JSON paths can be used in conditions and `EQUAL_POSITION`.
The following combinations are allowed:

Index (index) built on a single JSON path (json_path)

| Condition | Equal_position | Allowed |
|-----------|----------------|---------|
| index     | index          | +       |
| index     | json_path      | +       |
| json_path | json_path      | +       |
| json_path | index          | +       |

Index (index) built on two JSON paths (json_path1, json_path2)

| Condition  | Equal_position | Allowed |
|------------|----------------|---------|
| index      | index          | +       |
| index      | json_path1     | +       |
| index      | json_path2     | +       |
| json_path1 | json_path1     | +       |
| json_path1 | json_path2     | -       |
| json_path2 | json_path1     | -       |
| json_path2 | json_path2     | +       |
| json_path1 | index          | -       |
| json_path2 | index          | -       |

#### Search in array fields with matching indexes using grouping

For nested arrays, grouping logic is supported.
To get the values, you need to specify the path considering all intermediate arrays.
For an array, use `[*]`, for the array by whose indices the grouping will be performed, use `[#]`.

It should be noted that in this case, only the JSON path is used because the index name does not reflect the document's structure.
In this case, during processing, a table will be formed: each row contains all values
for one index of the marked array, and the row number corresponds to this index.

For example, if we need to group the values of the `Filters.Countries` field by the indexes of the `Filters` array,
the notation would look like this: `Filters[#].Countries`.
The table created as a result of grouping will be as follows:

| N |      |     |
|---|------|-----|
| 0 | "ru" | "am"|
| 1 | "ru" |     |

If we need to group the values of the `Filters.Project` field by the indices of the `Filters` array,
the notation would look like this: `Filters[#].Project`.
The table created as a result of grouping will be as follows:

| N |      |
|---|------|
| 0 |"wink"|
| 1 |"dns" |

To check the condition, rows with the same indices are selected.

Grouping with a two-dimensional array:
`Array2[#][*]`
| N |      |     |
|---|------|-----|
| 0 |  1   |  2  |
| 1 |  3   |  4  |

`Array2[*][#]`
| N |      |     |
|---|------|-----|
| 0 |  1   |  3  |
| 1 |  2   |  4  |


##### Query Execution Examples

Field values are extracted according to the tables above.

**Example 1:**
```go
db.Query("Namespace").
    Where("Filters.Project", reindexer.EQ, "dns").
    Where("Filters.Countries", reindexer.EQ, "ru").
    EqualPosition("Filters[#].Project", "Filters[#].Countries")
```
```sql
SELECT * FROM ns WHERE Filters.Project = 'dns' AND Filters.Countries = 'ru'
  EQUAL_POSITION(Filters[#].Project, Filters[#].Countries)
```

1. The query condition is checked for array index 0:
```
Filters[0].Countries[0]('ru') = 'ru' OR Filters[0].Countries[1]('am') = 'ru'
AND
Filters[0].Project[0]('wink') = 'dns'
```
2. The query condition is checked for array index 1:
```
Filters[1].Countries[0]('ru') = 'ru'
AND
Filters[1].Project[0]('dns') = 'dns'
```
3. Since the condition is met for index 1, this document satisfies the query condition.

**Example 2:**
```go
db.Query("Namespace").
    Where("Filters.Project", reindexer.EQ, "dns").
    Where("Filters.Countries", reindexer.EQ, "am").
    EqualPosition("Filters[#].Project", "Filters[#].Countries")
```

1. The query condition is checked for array index 0:
```
Filters[0].Countries[0]('ru') = 'am' OR Filters[0].Countries[1]('am') = 'am'
AND
filters[0].Project[0]('wink') = 'dns'
```
2. The query condition is checked for array index 1:
```
Filters[1].Countries[0]('ru') = 'am'
AND
Filters[1].Project[0]('dns') = 'dns'
```
3. Since the condition is not met for any index, this document does not satisfy the query condition.

**Example 3:**
```go
db.Query("Namespace").
    Where("Filters.Project", reindexer.EQ, "wink").
    Where("Filters.Countries", reindexer.EQ, "am").
    EqualPosition("Filters[#].Project", "Filters[#].Countries")
```

1. The query condition is checked for array index 0:
```
Filters[0].Countries[0]('ru') = 'am' OR Filters[0].Countries[1]('am') = 'am'
AND
Filters[0].Project[0]('wink') = 'wink'
```
2. The query condition is checked for array index 1:
```
Filters[1].Countries[0]('ru') = 'am'
AND
Filters[1].Project[0]('dns') = 'wink'
```
3. Since the condition is met for index 0, this document satisfies the query condition.

#### Grouped values extraction examples for more complex cases

Consider the document:

```json
"arr_root": [
  {
    "obj_nested": {
      "arr_nested": [
        {
          "field": 1
        },
        {
          "field": [5, 3]
        }
      ]
    }
  },
  {
  },
  {
    "obj_nested": {
      "arr_nested": [
        {
          "field": null
        },
        {
          "field": [4, 7]
        }
      ]
    }
  }
]
```

Grouping by `arr_root[*].obj_nested.arr_nested[*].field[#]`:

| N |   |   |     |   |
|---|---|---|-----|---|
| 0 | 1 | 5 | null| 4 |
| 1 | 3 | 7 |     |   |

Grouping by `arr_root[*].obj_nested.arr_nested[#].field`:

| N |   |      |   |   |
|---|---|------|---|---|
| 0 | 1 | null |   |   |
| 1 | 5 | 3    | 4 | 7 |


Grouping by `arr_root[#].obj_nested.arr_nested[*].field`:

| N |      |   |   |
|---|------|---|---|
| 0 | 1    | 5 | 3 |
| 1 |      |   |   |
| 2 | null | 4 | 7 |

### Atomic on update functions

There are atomic functions, which execute under a namespace lock and therefore guarantee data consistency:

- serial() - sequence of integer, useful for auto-increment keys
- now() - current time stamp, useful for data synchronization. It may have one of the following arguments:  msec, usec, nsec and sec. The “sec” argument is used by default.

These functions can be passed to Upsert/Insert/Update in 3-rd and next arguments.

If these functions are provided, the passed by reference item will be changed to updated value

```go
	// set ID field from serial generator
	db.Insert ("items",&item,"id=serial()")

	// set current timestamp in nanoseconds to updated_at field
	db.Update ("items",&item,"updated_at=now(NSEC)")

	// set current timestamp and ID
	db.Upsert ("items",&item,"updated_at=now(NSEC)","id=serial()")
```

### Expire Data from Namespace by Setting TTL

Data expiration is useful for some classes of information, including machine generated event data, logs, and session information that only need to persist for a limited period of time.

Reindexer makes it possible to set TTL (time to live) for Namespace items. Adding TtlIndex to Namespace automatically removes items after a specified number of seconds.

Ttl indexes work only with int64 fields and store UNIX timestamp data. Items containing ttl index expire after `expire_after` seconds. Example of declaring TtlIndex in Golang:

```go
type NamespaceExample struct {
	ID   int    `reindex:"id,,pk" json:"id"`
	Date int64  `reindex:"date,ttl,,expire_after=3600" json:"date"`
}
...
	ns.Date = time.Now().Unix()
```

In this case items of namespace NamespaceExample expire in 3600 seconds after NamespaceExample.Date field value (which is UNIX timestamp).

A TTL index supports queries in the same way non-TTL indexes do.

### Direct JSON operations

#### Upsert data in JSON format

If source data is available in JSON format, then it is possible to improve performance of Upsert/Delete operations by directly passing JSON to reindexer. JSON deserialization will be done by C++ code, without extra allocs/deserialization in Go code.

Upsert or Delete functions can process JSON just by passing []byte argument with json

```go
	json := []byte (`{"id":1,"name":"test"}`)
	db.Upsert  ("items",json)
```

It is just faster equivalent of:

```go
	item := &Item{}
	json.Unmarshal ([]byte (`{"id":1,"name":"test"}`),item)
	db.Upsert ("items",item)
```

#### Get Query results in JSON format

In case of requirement to serialize results of Query in JSON format, then it is possible to improve performance by directly obtaining results in JSON format from reindexer. JSON serialization will be done by C++ code, without extra allocs/serialization in Go code.

```go
...
	iterator := db.Query("items").
		Select ("id","name").        // Filter output JSON: select only "id" and "name" fields of items; other fields will be omitted. These fields should be specified in the same case as the jsonpaths corresponding to them.
		Limit (1).
		ExecToJson ("root_object")   // Name of root object of output JSON

	json,err := iterator.FetchAll()
	// Check the error
	if err != nil {
		panic(err)
	}
	fmt.Printf ("%s\n",string (json))
...
```

This code will print something like:

```json
{ "root_object": [{ "id": 1, "name": "test" }] }
```

### Using object cache

To avoid race conditions, by default object cache is turned off and all objects are allocated and deserialized from Reindexer's internal format (called `CJSON`) for each query.
Deserialization uses reflection, so its speed is not optimal (in fact `CJSON` deserialization is ~3-10x faster than `JSON`, and ~1.2x faster than `GOB`), but performance is still seriously limited by reflection overhead.

There are 2 ways to enable object cache:

- Provide DeepCopy interface
- Ask query return shared objects from cache

#### DeepCopy interface

If an object implements the DeepCopy interface, then Reindexer will turn on object cache and use the DeepCopy interface to copy objects from cache to query results. The DeepCopy interface is responsible for making a deep copy of the source object.

Here is sample of DeepCopy interface implementation

```go
func (item *Item) DeepCopy () interface {} {
	copyItem := &Item{
		ID: item.ID,
		Name: item.Name,
		Articles: make ([]int,cap (item.Articles),len (item.Articles)),
		Year: item.Year,
	}
	copy (copyItem.Articles,item.Articles)
	return copyItem
}
```

#### Get shared objects from object cache (USE WITH CAUTION)

To speed up queries and avoid allocating new objects for each query, it is possible to have the query return objects directly from object cache. To enable this behavior, call `AllowUnsafe(true)` on `Iterator`.

WARNING: when `AllowUnsafe(true)` is used, queries return shared pointers to structs in object cache. Therefore, application MUST NOT modify returned objects.

```go
	res, err := db.Query("items").WhereInt ("id",reindexer.EQ,1).Exec().AllowUnsafe(true).FetchAll()
	if err != nil {
		panic (err)
	}

	if len (res) > 1 {
		// item is SHARED pointer to struct in object cache
		item = res[0].(*Item)

		// It's OK - fmt.Printf will not modify item
		fmt.Printf ("%v",item)

		// It's WRONG - can race, and will corrupt data in object cache
		item.Name = "new name"
	}
```

#### Limit size of object cache

By default, maximum size of object cache is 256000 items for each namespace. To change maximum size use `ObjCacheSize` method of `NamespaceOptions`, passed
to OpenNamespace. e.g.

```go
	// Set object cache limit to 4096 items
	db.OpenNamespace("items_with_huge_cache", reindexer.DefaultNamespaceOptions().ObjCacheSize(4096), Item{})
```

!This cache should not be used for the namespaces, which were replicated from the other nodes: it may be inconsistent for those replica's namespaces.

### Geometry

The only supported geometry data type is 2D point, which implemented in Golang as `[2]float64` (`reindexer.Point`).

In SQL, a point can be created as `ST_GeomFromText('point(1 -3)')`.

The only supported request for geometry field is to find all points within a distance from a point.
`DWithin(field_name, point, distance)` as on example below.

Corresponding SQL function is `ST_DWithin(field_name, point, distance)`.

RTree index can be created for points. To do so, `rtree` and `linear`, `quadratic`, `greene` or `rstar` tags should be declared. `linear`, `quadratic`, `greene` or `rstar` means which algorithm of RTree construction would be used. Here algorithms are listed in order from optimized for insertion to optimized for search. But it depends on data. Test which is more appropriate for you. Default algorithm is `rstar`.

```go
type Item struct {
	id              int               `reindex:"id,,pk"`
	pointIndexed    reindexer.Point `reindex:"point_indexed,rtree,linear"`
	pointNonIndexed reindexer.Point `json:"point_non_indexed"`
}

query1 := db.Query("items").DWithin("point_indexed", reindexer.Point{-1.0, 1.0}, 4.0)
```

```SQL
SELECT * FROM items WHERE ST_DWithin(point_non_indexed, ST_GeomFromText('point(1 -3.5)'), 5.0);
```

## Events subscription

When reindexer used as caching DB by multiple applications, it may be helpful to subscribe on the database updates (for example, if you need to invalidate internal application cache on some database event):

```go

import events "github.com/restream/reindexer/v5/events"

// Create subscription options for the specific event types (any documents modifications + transactions commits)
opts := events.DefaultEventsStreamOptions().WithDocModifyEvents().WithTransactionCommitEvents()
// Create events stream
stream := db.Subscribe(opts)
if err := stream.Error(); err != nil {
	panic(err)
}
// Stream must be finalized. Finalization here basically means 'unsubscribe'
defer stream.Close(context.Background())

for {
	// Reading events
	event, ok := <- stream.Chan()
	if !ok {
		// Events channel is closed
		fmt.Printf("Reindexer events stream was invalidated: %v\n", stream.Error())
		break
	}
	// Event handling logic
	...
}
```

Single Go binding supports up to 32 simultaneous streams. All the streams are handled together via separated connection (for `cproto`) or separated goroutine (for `builtin`/`builtinserver`).

In case of critical errors `Chan()` will be closed automatically. New stream must be created to renew events subscription in this case.

To configure subscription `EventsStreamOptions`-object should be used. It is possible to subscribe for the specific operations types and namespaces.
There are predefined events collections in [streamopts.go](#events/streamopts.go), but any required types may also be specified via `WithEvents`-option. With default options events stream will receive all the events from all the namespaces (except `#config`-namespace).

`EventsStreamOptions` also allow to configure events contents: LSN, database name, timestamps, etc. Currently events do not contain related documents' JSON/CJSON.

Note: Reindexer's core is using internal queue to collect and send events to the subscribers. Events objects are shared between events queue and replication queue. Max size of those queues may be configured via `maxupdatessize`(standalone)/`MaxUpdatesSizeBytes`(builtinserver)/`WithMaxUpdatesSize()`(builtin) DB parameter (default size is 1 GB).
In case of queue overflow some events may be dropped and `EventTypeUpdatesDrop` will be generated instead of them.

## Logging, debug, profiling and tracing

### Turn on logger

Reindexer logger can be turned on by `db.SetLogger()` method, just like in this snippet of code:

```go
type Logger struct {
}
func (Logger) Printf(level int, format string, msg ...interface{}) {
	log.Printf(format, msg...)
}
...
	db.SetLogger (Logger{})
```

### Configure server logging via REST API

Reindexer server loggers can be configured at runtime via HTTP REST API.

Logging configuration is kept until server restart. After restart loggers are initialized from CLI options, `server.yml`, or the configuration object.

Server logging is split into components: `core`, `server`, `http`, `rpc`, and `grpc`.

The `loglevel` option sets the default level for all enabled loggers. Component-specific levels override that default:

| Component | `server.yml` option | CLI option |
| --- | --- | --- |
| `core` | `core_loglevel` | `--core-loglevel` |
| `server` | `server_loglevel` | `--server-loglevel` |
| `http` | `http_loglevel` | `--http-loglevel` |
| `rpc` | `rpc_loglevel` | `--rpc-loglevel` |
| `grpc` | `grpc_loglevel` | `--grpc-loglevel` |

The gRPC request logger output is configured with `grpclog` in `server.yml` or `--grpclog` in CLI. It is disabled by default.

If a component-specific level is set, it overrides `loglevel` only for that component. For example, with `loglevel: info` and `http_loglevel: error`, the `core`, `server`, `rpc`, and `grpc` loggers use `info`, and the `http` logger uses `error`.

HTTP, RPC, and gRPC request logs are written with a level based on the request result: successful requests use `info`, failed requests use `error`.

#### Update logging configuration

Use the following endpoints to update the log level for a specific server component:

```http
PUT /api/v1/logging/core/config
PUT /api/v1/logging/server/config
PUT /api/v1/logging/http/config
PUT /api/v1/logging/rpc/config
PUT /api/v1/logging/grpc/config
```

The request format and restrictions are described in the [OpenAPI specification](cpp_src/server/contrib/server.yml).

#### Get logging configuration

Use the following endpoints to read current logger configuration for a specific server component:

```http
GET /api/v1/logging/core/config
GET /api/v1/logging/server/config
GET /api/v1/logging/http/config
GET /api/v1/logging/rpc/config
GET /api/v1/logging/grpc/config
```

Response fields:

```json
{
  "level": "info",
  "path": "stdout"
}
```

| Field | Type | Description |
| --- | --- | --- |
| `level` | string | Current log level: `none`, `error`, `warning`, `info`, or `trace`. |
| `path` | string | Current log output target. |

### Slow actions logging

Reindexer supports logging of slow actions. It can be configured via `profiling.long_queries_logging` section of the `#config` system namespace. The logging of next actions can be configured:

- SELECT queries:
  - `threshold_us (integer)`: The threshold value (in microseconds) for execution of SELECT query. If exceeded, a core-log entry will be made, if `threshold_us` is -1 logging is disabled.
  - `normalized (boolean)`: Output the query in a normalized form.

- UPDATE and  DELETE queries:
  - `threshold_us (integer)`: The threshold value (in microseconds) for execution of UPDATE or DELETE query. If exceeded, a core-log entry will be made, if `threshold_us` is -1 logging is disabled.
  - `normalized (boolean)`: Output the query in a normalized form.

- Transactions:
  - `threshold_us (integer)`: Threshold value (in microseconds) for total transaction commit time, if `threshold_us` is -1 logging by total transaction commit time is disabled.
  - `avg_step_threshold_us (integer)`: Threshold value (in microseconds) for the average step duration time in the transaction. If `avg_step_threshold_us` is -1 logging by average transaction's step duration is disabled.

### Debug queries

Another useful feature is debug print of processed Queries. To debug print queries details there are 2 methods:

- `db.SetDefaultQueryDebug(namespace string,level int)` - it globally enables print details of all queries by namespace
- `query.Debug(level int)` - print details of query execution
  `level` is level of verbosity:
- `reindexer.INFO` - will print only query conditions
- `reindexer.TRACE` - will print query conditions and execution details with timings

- `query.Explain ()` - calculate and store query execution details.
- `iterator.GetExplainResults ()` - return query execution details

### Custom allocators support

Reindexer has support for [TCMalloc](https://github.com/google/tcmalloc) (which is also a part of [GPerfTools](https://github.com/gperftools/gperftools)) and [JEMalloc](https://github.com/jemalloc/jemalloc) allocators (check `ENABLE_TCMALLOC` and `ENABLE_JEMALLOC` in [CMakeLists.txt](cpp_src/CMakeLists.txt)).

If you have built standalone server from sources available allocators will be detected and used automatically.

In `go:generate` builds and prebuilt packages reindexer has TCMalloc support, however none of TCMalloc libraries will be linked automatically. To force allocator's libraries linkage `LD_PRELOAD` with required library has to be used:

```
LD_PRELOAD=/usr/lib/x86_64-linux-gnu/libtcmalloc_and_profiler.so ./my_executable
```

A custom allocator may be handy to track memory consumption, profile heap/CPU, or to improve general performance.

### Profiling

#### Heap profiling

Because reindexer core is written in C++ all calls to reindexer and their memory consumption are not visible for go profiler. To profile reindexer core there are cgo profiler available. cgo profiler now is part of reindexer, but it can be used with any another cgo code.

Usage of cgo profiler is very similar with usage of [go profiler](https://golang.org/pkg/net/http/pprof/).

1. Add import:

```go
import _ "github.com/restream/reindexer/v5/pprof"
```

2. If your application is not already running a http server, you need to start one. Add "net/http" and "log" to your imports and the following code to your main function:

```go
go func() {
	log.Println(http.ListenAndServe("localhost:6060", nil))
}()
```

3. Run application with environment variable `HEAPPROFILE=/tmp/pprof` or `TCMALLOC_SAMPLE_PARAMETER=512000`
4. Then use the pprof tool to look at the heap profile:

```bash
pprof -symbolize remote http://localhost:6060/debug/cgo/pprof/heap
```

In some cases the remote symbolizer is unable to resolve the symbols, so you may try the default:
```bash
pprof http://localhost:6060/debug/cgo/pprof/heap
```

#### CPU profiling

Internal Reindexer's profiler is based on gperf_tools library and unable to get CPU profile via Go runtime. However, [go profiler](https://golang.org/pkg/net/http/pprof/) may be used with symbolizer to retrieve C++ CPU usage.

1. Add import:

```go
import _ "net/http/pprof"
```

2. If your application is not already running a http server, you need to start one. Add "net/http" and "log" to your imports and the following code to your main function:

```go
go func() {
	log.Println(http.ListenAndServe("localhost:6060", nil))
}()
```

3. Run application with environment variable `REINDEXER_CGOBACKTRACE=1`
4. Then use the pprof tool to get CPU profile:

```bash
pprof -symbolize remote http://localhost:6060/debug/pprof/profile?seconds=10
```

#### Known profiling issues

Due to Go-specific behavior, it is not recommended to try to get CPU and heap profiles simultaneously, because it may cause a deadlock inside the profiler.

### Tracing

Go binding for Reindexer comes with optional support for [OpenTelemetry](https://opentelemetry.io/) integration.

To enable generation of OpenTelemetry tracing spans for all exported client side calls (`OpenNamespace`, `Upsert`, etc),
pass `reindexer.WithOpenTelemetry()` option when creating a Reindexer DB instance:

```go
db, err := reindexer.NewReindex("cproto://user:pass@127.0.0.1:6534/testdb", reindexer.WithOpenTelemetry())
```

All client side calls on the `db` instance will generate OpenTelemetry spans with the name of the performed
operation and information about Reindexer DSN, namespace name (if applicable), etc.

For example, a call like this on the `db` instance above:

```go
db.OpenNamespace("items", reindexer.DefaultNamespaceOptions(), Item{})
```

will generate an OpenTelemetry span with the span name of `Reindexer.OpenNamespace` and with span attributes like this:

- `rx.dsn`: `cproto://user:pass@127.0.0.1:6534/testdb`
- `rx.ns`: `items`

Use [opentelemetry-go](https://opentelemetry.io/docs/instrumentation/go/getting-started/) in your client go application
to export the information externally. For example, as a minimum, you will need to configure OpenTelemetry SDK exporter
to expose the generated spans externally (see the `Getting Started` guide for more information).

## Integration with other programming languages

A list of connectors for working with Reindexer via other programming languages:

### Pyreindexer for Python

Pyreindexer is official connector, and maintained by Reindexer's team. It supports both builtin and standalone modes.
Before installation reindexer-dev should be installed. Check [installation instructions](cpp_src/readme.md#Installation) for details.

- *Support modes*: standalone, builtin
- *API Used:* binary ABI, cproto
- *Dependency on reindexer library (reindexer-dev package):* yes

Run to install:

```bash
pip3 install pyreindexer
```

Related URLs:
- https://github.com/Restream/reindexer-py
- https://pypi.org/project/pyreindexer/

Python version >=3.8 is required.

#### LangChain integration

Reindexer has integration with [LangChain](https://github.com/langchain-ai/langchain) framework.

Run to install:

```bash
pip3 install langchain-reindexer
```

The LangChain integration library is able to interact with Reindexer in `builtin` and `cproto` modes.

Related URLs:
- https://github.com/Restream/langchain-reindexer
- https://pypi.org/project/langchain-reindexer/

### Reindexer for Java

- *Support modes*: standalone, builtin, builtin-server
- *API Used*: binary ABI, cproto
- *Dependency on reindexer library (reindexer-dev package):* yes, for builtin & builtin-server

Reindexer for java is official connector, and maintained by Reindexer's team. It supports both builtin and standalone modes.
To enable builtin mode support reindexer-dev should be installed. Check [installation instructions](cpp_src/readme.md#Installation) for details.

To install Reindexer in a Java or Kotlin project, add the following lines to the Maven project file
```
<dependency>
	<groupId>com.github.restream</groupId>
	<artifactId>rx-connector</artifactId>
	<version>[LATEST_VERSION]</version>
</dependency>
```
URL: https://github.com/Restream/reindexer-java

Note: Java version >= 1.8 is required.

#### Spring wrapper
Spring wrapper for Java-connector: https://github.com/evgeniycheban/spring-data-reindexer

### 3rd party open source connectors
#### PHP
URL: https://github.com/Smolevich/reindexer-client
- *Support modes:* standalone only
- *API Used:* HTTP REST API
- *Dependency on reindexer library (reindexer-dev package):* no
#### Rust
URL: https://github.com/coinrust/reindexer-rs
- *Support modes:* standalone, builtin
- *API Used:* binary ABI, cproto
- *Dependency on reindexer library (reindexer-dev package):* yes
#### .NET
URL: https://github.com/oruchreis/ReindexerNet
- *Support modes:* builtin
- *API Used:* binary ABI
- *Dependency on reindexer library (reindexer-dev package):* yes

## Limitations and known issues

Currently, Reindexer is stable and production ready, but it is still a work in progress, so there are some limitations and issues:

- Internal C++ API is not stabilized and is subject to change.

## Getting help

You can get help in several ways:

1. Join Reindexer [Telegram group](https://t.me/reindexer)
2. Write [an issue](https://github.com/restream/reindexer/issues/new)

## References

Landing: https://reindexer.io/

Packages repo: https://repo.reindexer.io/

More documentation (RU): https://reindexer.io/reindexer-docs/
