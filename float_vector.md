<!-- toc -->

- [Creation](#creation)
  * [Circuit breaker](#circuit-breaker)
  * [HNSW options](#hnsw-options)
  * [IVF options](#ivf-options)
  * [Embedding configuration](#embedding-configuration)
  * [Embedding cache configuration](#embedding-cache-configuration)
  * [Quantization (HNSW)](#quantization-configuration-for-hnsw-index)
- [Float vector fields in selection results](#float-vector-fields-in-selection-results)
- [KNN search](#knn-search)
- [Streaming KNN (HNSW)](#streaming-knn-hnsw)
- [KNN search with auto-embedding](#knn-search-with-auto-embedding)
- [Rank](#rank)
- [Query examples](#query-examples)
- [Environment variables affecting vector indexes](#environment-variables-affecting-vector-indexes)
- [Additional action commands](#additional-action-commands)
  * [Rebuilding clusters for IVF index](#rebuilding-clusters-for-ivf-index)
  * [Removing disk cache for ANN indexes](#removing-disk-cache-for-ann-indexes)
  * [Create embedding for existing documents](#create-embedding-for-existing-documents)
  * [Removing disk cache for embedders](#removing-disk-cache-for-embedders)

<!-- tocstop -->

## Creation
Reindexer supports three types of vector indexes: `hnsw` (based on [HNSWlib](https://github.com/nmslib/hnswlib)), `ivf` (based on [FAISS IVF FLAT](https://github.com/facebookresearch/faiss)) and brute force (`vec_bf`),
and three types of metrics for calculating the measure of similarity of vectors: `inner_product`, `l2` and `cosine`.

For all types of vector indexes, the `metric` and the `dimension` should be explicitly specified.
Vectors of only the specified dimension can be inserted and searched in the index.

Optionally `radius` could be specified for filtering vectors by metric.

The initial size `start_size` can optionally be specified for `brute force` and `hnsw` indexes, which helps to avoid reallocation and reindexing.
The optimal value is equal to the size of the fully filled index.
A much larger `start_size` value will result in memory overuse, while a much smaller `start_size` value will slow down inserts.
Minimum and default values are 1000.

Automatic embedding of vector indexes is also supported. It is expected that the vector generation service is configured.
Its URL is needed, and the basic index fields are specified. Contents of the base fields are passed to the service, and the service returns the calculated vector value.

### Circuit breaker

Network calls to the embedding service are protected by a circuit breaker. It is enabled by default. See [Embedding configuration](#embedding-configuration) for `circuit_breaker` settings:
- after `threshold` consecutive failed network embedding requests (with less than `threshold_timeout_ms` idle between them) the breaker opens;
- while open, cache-miss requests fail immediately for `cooldown_ms` without contacting the service (error text includes the remaining cooldown);
- after cooldown, a single probe request is allowed; other requests still fail until it finishes;
- probe success closes the breaker; probe failure keeps it open and restarts the cooldown;
- a successful request in the closed state resets the error counter by default.

### HNSW options
`Hnsw` index is also configured with the following parameters:
- `m` - https://github.com/nmslib/hnswlib/blob/master/ALGO_PARAMS.md#construction-parameters.
Optional, range of values is [2, 128], default value is 16.
- `ef_construction` - https://github.com/nmslib/hnswlib/blob/master/ALGO_PARAMS.md#construction-parameters.
Optional, range of values is [4, 1024], default value is 200.
- `multithreading` - 0 or 1. 0 - single thread insert mode is used (uses less memory and CPU, but inserting into the index is slower). 1 - multithread insertion mode is used for transactions, but single inserts are still single thread (the index itself takes up more memory, but has a high parallelism factor).
The number of insertion threads is specified via `tx_vec_insertion_threads` in namespace `#config`, by default 4 threads.\
Optional, default value is 0.

### IVF options
For `ivf` index, the number of vectors (called centroids) should be specified, that will be chosen to partition the entire set of vectors into clusters.
Each vector belongs to the cluster of the centroid closest to itself.
The higher the `centroids_count`, the fewer vectors each cluster contains, this will speed up the search but will slow down the index building.\
Required, range of values is [1, 65536].
It is recommended to take values of the order between $4 * \sqrt{number\: of\: vectors\: in\: the\: index}$ and $16 * \sqrt{number\: of\: vectors\: in\: the\: index}$.

### Examples
```go
// For a vector field, the data type must be array or slice of `float32`.
// For an array vector field, the data type must be slice of array or slice of `float32`.
type Item struct {
	Id        int             `reindex:"id,,pk"`
	// In case of a slice, `dimension` should be explicitly specified in the field tag.
	VecBF     []float32       `reindex:"vec_bf,vec_bf,start_size=1000,metric=l2,dimension=1000"`
	// In case of an array, `dimension` is taken to be equal to the size of the array.
	VecHnsw   [2048]float32   `reindex:"vec_hnsw,hnsw,m=16,ef_construction=200,start_size=1000,metric=inner_product,multithreading=1"`
	VecIvf    [1024]float32   `reindex:"vec_ivf,ivf,centroids_count=80,metric=cosine,radius=0.5"`
	// Array float vector index:
	ArrVecBf  [][]float32     `reindex:"arr_vec_bf,vec_bf,start_size=1000,metric=l2,dimension=1000"`
	ArrVecIvf [][1024]float32 `reindex:"arr_vec_ivf,ivf,centroids_count=80,metric=cosine,radius=0.5"`
}
```

When adding a vector index to an existing namespace, the field on which the index will be built must be empty or contain an array of numbers of length equal to the `dimension` of the index.
```go
ivfOpts := reindexer.FloatVectorIndexOpts {
	Metric:         "l2",
	Dimension:      1024,
	CentroidsCount: 32,
	Radius:         1e20,
}
indexDef := reindexer.IndexDef {
	Name:       "vec",
	JSONPaths:  []string{"vec"},
	IndexType:  "ivf",
	FieldType:  "float_vector",
	Config:     ivfOpts,
}
err := DB.AddIndex("ns_name", indexDef)
if err != nil {
	panic(err)
}
```

### Embedding configuration

Reindexer is able to perform automatic remote HTTP API calls to receive embedding for documents' fields or strings in KNN queries conditions. Currently, reindexer's core simply sends fields/conditions content to external user's service and expects to receive embedding results.

By default (`protocol.type: "rx"`) the embedding service has to implement this [openapi spec](embedders_api.yaml). With `protocol.type: "openai"` Reindexer talks to an OpenAI-compatible embeddings endpoint (for example llama.cpp) instead.

> Notice: current embedding callback API is in beta and may be changed in the next releases

To configure automatic embedding you should set `config` field in the target vector index:

```json
"config": {
  "embedding": {
    "upsert_embedder": {
      "name": <Embedder name>
      "URL": <URL service>,
      "protocol": {
        "type": <"rx"|"openai">,
        "model": <OpenAI model name>,
        "fields_format": <"join"|"stringify">
      },
      "cache_tag": <name, used to access the cache>,
      "fields": [ "idx1", "idx2" ]
      "embedding_strategy": <"always"|"empty_only"|"strict">
      "pool": {
        "connections": 10,
        "connect_timeout_ms": 300,
        "read_timeout_ms": 5000,
        "write_timeout_ms": 5000
      }
    },
    "query_embedder": {
      "name": <Embedder name>
      "URL": <URL service>,
      "protocol": {
        "type": <"rx"|"openai">,
        "model": <OpenAI model name>
      },
      "cache_tag": <name, used to access the cache>,
      "pool": {
        "connections": 10,
        "connect_timeout_ms": 300,
        "read_timeout_ms": 5000,
        "write_timeout_ms": 5000
      }
    }
  }
}
```
- `name` - Embedder name. Optional. If not set, default generation logic is used, in lower case: <NS_NAME>_<INDEX_NAME>. Used in the RX protocol URL path; ignored for `openai`
- `URL` - Embed service URL. Required
  + for `protocol.type: "rx"` (default): base URL of the service; path `/api/v1/embedder/{name}/produce?format=...` is appended
  + for `protocol.type: "openai"`: full embeddings endpoint URL (e.g. `http://127.0.0.1:8080/v1/embeddings`). If path is omitted, `/v1/embeddings` is used
- `protocol` - Embedder HTTP protocol options. Optional object; omit to use RX defaults
  + `type` - Protocol type. Required when the `protocol` object is present
    - `rx` - Reindexer produce API (see [openapi spec](embedders_api.yaml)). Only `type` is used for this protocol
    - `openai` - OpenAI-compatible embeddings API (`POST` with `{"model","input"}` → `data[].embedding`). Suitable for tools like llama.cpp out of the box. One document produces one vector (no multi-chunk response), so a scalar `float_vector` (`is_array: false`) is enough; native RX-style chunking into a vector array is not available with this protocol.
      Only unauthenticated HTTP endpoints are currently supported; HTTPS and authorization headers are not available for this protocol
  + `model` - Model name for OpenAI-compatible requests. Required when `type` is `openai`
  + `fields_format` - How upsert `fields` are turned into OpenAI `input`. Optional, only for `type: "openai"` (upsert embedder). Default `stringify`
    - `stringify` - serialize the document fields as a JSON object string
    - `join` - concatenate field values in config order with newline; array values within a field joined with space
- `cache_tag` - Name, used to access the cache. Optional, if not specified, caching is not used
- `fields` - List of index fields to calculate embedding for. Required. Sparse or composite fields are not supported. Don't use fields with precept (may produce incorrect results)
- `embedding_strategy` - Embedding insertion strategy. Optional
  + `always` - Default value, always embed
  + `empty_only` - When the user specified any value for the embedded field (non-empty vector), then automatic embedding is not performed
  + `strict` - When the user sets some value for the embedded field (non-empty vector), we return an error. If the field is empty, we automatically embed
- `pool` - Connection pool configuration

It is also optionally possible to configure a connection `pool`:
  + `connections` - Number connections to service. Optional, [1..1024], default 10
  + `connect_timeout_ms` - Connection/reconnection timeout to any embedding service (milliseconds). Optional, minimum 100, default 300
  + `read_timeout_ms` - Timeout reading data from embedding service (milliseconds). Optional, minimum 500, default 5000
  + `write_timeout_ms` - Timeout writing data from embedding service (milliseconds). Optional, minimum 500, default 5000
  + `circuit_breaker` - Optional circuit breaker for cache-miss HTTP calls to the embedding service:
    ```json
    "circuit_breaker": {
      "threshold": 16,
      "threshold_timeout_ms": 15000,
      "cooldown_ms": 7500
    }
    ```
    - `threshold` - Consecutive failed network requests required to open the breaker. Optional, default 16. Value `0` disables the circuit breaker. Maximum 255
    - `threshold_timeout_ms` - Idle timeout that resets the consecutive failure counter (milliseconds). Optional, default 15000. Value `0` disables idle reset
    - `cooldown_ms` - Time to block cache-miss requests after the breaker opens (milliseconds). Optional, default 7500. Value `0` disables the circuit breaker

For the default `rx` protocol, upsert embedder used in Insert/Update/Upsert operations, send format is json: /api/v1/embedder/*NAME*/produce?format=json.
Query embedder starts with `WhereKNN`, sending a string as the search value (?format=text).
The embedding process: sends JSON values for all fields involved in the embedding to the specified URL.
For one requested vector:
```json
{"data":[{"field0":val0, "field1":val1, "field2":[val20, val21, ...], ...}]
```
Or a batch for several:
```json
{"data":[{"field0":val0, "field1":[val10, val11], ...}, ..., {"field0":val0, "field1":[], ...}]}
```
Query embedder format for single and for package for multiple:
```json
{"data":["WhereKNN input search text", ...]}
```
For information on request/response formats, [openapi spec](embedders_api.yaml).
As a response, the produce should always return an array of arrays of objects to support subsequent chunking:
```json
[
  "_comment": "One array corresponds to one object/string that came to produce",
  [
    "_comment": "One such object corresponds to one chunk. At this stage, there should always be one chunk, and the data from the 'chunk' itself will be ignored - only the vector from the embedding field will be used",
    {
      "chunk": "some data",
      "embedding": [ 1.1, 0.7, ...]
    },
    {
      "chunk": "more data",
      "embedding": [ 0.1, -1.0, ...]
    },
    ...
  ],
  ...
]
```

For the `openai` protocol, a query or a single upsert document is sent as one string in `input`:
```json
{"model":"text-embedding-model","input":"text or serialized document fields"}
```
The response must contain exactly one embedding with index `0`:
```json
{"data":[{"index":0,"embedding":[1.1,0.7,...]}]}
```

- Go
```go
connectConfig := &bindings.EmbedderConnectionPoolConfig{
	Connections:    3,
	ConnectTimeout: 500,
	ReadTimeout:    500,
	WriteTimeout:   500,
	CircuitBreaker: bindings.DefaultEmbedderCircuitBreakerConfig(),
}
embedderConfig := &bindings.EmbedderConfig{
	URL:                  "http://127.0.0.1:8000",
	Fields:               []string{"name", "value"},
	CacheTag:             "HNSW",
	EmbeddingStrategy:    "always",
	ConnectionPoolConfig: connectConfig,
}
embeddingConfig := &bindings.EmbeddingConfig{
	UpsertEmbedder: embedderConfig,
}
hnswSTOpts := reindexer.FloatVectorIndexOpts{
	Metric:             "inner_product",
	Dimension:          1024,
	M:                  8,
	EfConstruction:     100,
	StartSize:          256,
	MultithreadingMode: 1,
	EmbeddingConfig:    embeddingConfig,
}
indexDef := reindexer.IndexDef{
	Name:      "vec",
	JSONPaths: []string{"vec"},
	IndexType: "hnsw",
	FieldType: "float_vector",
	Config:    hnswSTOpts,
}
err := DB.AddIndex("embedding_hnsw", indexDef)
if err != nil {
	panic(err)
}
```
In some cases, embedding may need to be skipped. To do this, you can set a precept like `vec_index_name=skip_embedding()` or, if you want to skip it for all vector indexes, `*=skip_embedding()`. If a record is being updated via update query, you can specify a vector index for which embedding will not be called, like `set vec_indx=skip_embedding() ...`

### Embedding cache configuration
When doing embedding, it makes sense to use result caching, which can improve performance. To do this, you need to configure it.
Setting up embedding caches is done in two places. Firstly, `cache_tag` parameter that was described above.
`cache_tag` is part of the `config` field in the target vector index description. `cache_tag` is a simple name/identifier,
used to access the cache. Optional, if not specified, caching is not used. The name may not be unique.
In this case, different embedders can put the result in the same cache. But keep in mind that this only works well
if the source data for the embedder does not overlap. Or if the embedders return exactly the same values for the same request.
Secondly, special item in system `#config` namespace, with type `embedders`. Optional, if not specified, caching is not used for all embedders.
```json
{
  "type":"embedders",
  "caches":[
    {
      "cache_tag":"*",
      "max_cache_items":1000000,
      "hit_to_cache":1
    },
    {
      "cache_tag":"the jungle book",
      "max_cache_items":2025,
      "hit_to_cache":3
    }
  ]
}
```
- SQL
```sql
UPDATE #config set caches=[{"cache_tag":"*","max_cache_items":1000000,"hit_to_cache":1},{"cache_tag":"the jungle book","max_cache_items":2025,"hit_to_cache":3}] where type='embedders'
```
- `cache_tag` - Name, used to access the cache. Required. The special character `*` can be used, in which case the settings apply to all configured embedders with not empty `cache_tag`.
Provided there is no specialization. The specialization is determined by the match of the `cache_tag` values in this configuration and for the embedder (like `the jungle book`).
- `max_cache_items` - Maximum size of the embedding results cache in items. This cache will only be enabled if the `max_cache_items` property is not `off` (value `0`).
It stores the results of the embedding calculation. Minimum `0`, default `1000000`.
- `hit_to_cache` - This value determines how many requests required to put results into cache. For example with value of `2`: first request will be executed without caching,
second request will generate cache entry and put results into the cache and third request will get cached results. `0` and `1` mean - when value added goes straight to the cache.
Minimum `0`, default `1`.
- GO
```go
nsConfig := make([]reindexer.DBEmbeddersConfig, 1)
nsConfig[0].CacheTag = "*"
nsConfig[0].MaxCacheItems = 10000
nsConfig[0].HitToCache = 0
item := reindexer.DBConfigItem{
	Type:      "embedders",
	Embedders: &nsConfig,
}
err := DB.Upsert(reindexer.ConfigNamespaceName, item)
if err != nil {
	panic(err)
}
```
- SQL
```SQL
update #config set caches[0] = {"cache_tag":"*", "max_cache_items":10000, "hit_to_cache":0} where type='embedders'
```
Or you can update one parameter
```SQL
update #config set caches[0].max_cache_items = 4 where type='embedders'
```

### Quantization Configuration for HNSW Index

The HNSW index supports vector quantization. Quantization helps reduce the memory footprint of the index (by approximately 75%) and lowers the computational cost of search. At the moment, only **[8-bit scalar quantization](https://www.elastic.co/search-labs/blog/scalar-quantization-101)** is supported.

Quantization is configured via the `quantization_config` object in the index definition under the `config` field and is currently available **only for HNSW indexes**.

#### Configuration Example

```json
{
  "indexes": [
    {
      "name": "some_hnsw_index",
      ///...
      "config": {
        "dimension": 1024,
        "metric": "cosine",
        ///...
        "quantization_config": {
          "quantization_type": "scalar_quantization_8_bit",
          "quantile": 0.99,
          "sample_size": 30000,
          "quantization_threshold": 150000
        },
        "embedding": {
          ///...
        }
      }
    }
  ]
}
```

#### `quantization_config` Fields

| Field | Type | Default Value | Description |
|---|---|---:|---|
| `quantization_type` | `string` | — | Quantization type. Currently, only the `scalar_quantization_8_bit` value is supported, which corresponds to 8-bit scalar quantization. If the `quantization_config` object is absent from the index configuration, quantization is disabled |
| `quantile` | `number` | computed automatically | Quantile used to determine the clipping range of vector components before quantization. Allowed values range from `0.95` to `1.0`. The default value is computed automatically based on the dimensionality of vectors in the index. It is recommended to change this parameter only if the distribution of vector component values is known and additional search quality tuning is required, for example to achieve the expected `recall` |
| `sample_size` | `integer` | `20000` | Number of vectors sampled from the index to build a sample used for estimating the quantization range. Minimum and maximum component values are computed on this sample with `quantile` taken into account, after which the effective quantization range is determined |
| `quantization_threshold` | `integer` | `100000` | Minimum number of vectors in the index required to trigger background quantization |

### Default Behavior

To enable quantization, it is enough to specify only `quantization_type` (tag `reindex:"quantization=sq8"` in the Go connector):

- JSON

```json
{
  "quantization_config": {
    "quantization_type": "scalar_quantization_8_bit"
  }
}
```
- Go

```go
type Item struct {
	Id      int           `reindex:"id,,pk"`
	VecHnsw [1024]float32 `reindex:"hnsw_idx,hnsw,m=16,ef_construction=200,metric=inner_product,multithreading=1,start_size=1000,quantization=sq8"`
}
```

All other parameters will use their default values:

- `quantile` — computed automatically;
- `sample_size` — `20000`;
- `quantization_threshold` — `100000`.

### Updating and Disabling Quantization

The user can update the parameters of an existing quantization config (`quantile`, `sample_size`, `quantization_threshold`), but only until the index has been quantized:

```go
err := DB.UpdateIndex(ns, reindexer.IndexDef{
  Name:      hnswIndexName,
  IndexType: "hnsw",
  FieldType: "float_vector",
  ///...
  Config: reindexer.FloatVectorIndexOpts{
    ///...
    QuantizationConfig: &bindings.QuantizationConfig{
      Type:       "scalar_quantization_8_bit",
      Quantile:   0.987,
      SampleSize: 200000,
      Threshold:  1000000,
    },
  },
})
```

Otherwise, an error will be returned, and the new configuration can only be applied after resetting the old one.

The absence of `quantization_config` means the index operates without quantization.  
To disable quantization, the index must be updated by removing the `quantization_config` object from its configuration.

If quantization has already been performed for this index, removing this section is treated as resetting the quantization configuration and reloading the original `float` vector values.

## Float vector fields in selection results
By default, float vector fields are excluded from the results of all queries to namespaces containing vector indexes.
If you need to get float vector fields, you should specify this explicitly in the query.
Either by listing the required fields, or by requesting the output of all `vectors()`.

- By default, without explicitly requesting vector fields:
```sql
SELECT * FROM test_ns;
```
```go
db.Query("test_ns")
db.Query("test_ns").Select("*")
```
Result:
```json
{"id": 0}
```
- Requesting for specific fields:
```sql
SELECT *, VecBF FROM test_ns;
```
```go
db.Query("test_ns").Select("*", "VecBF")
```
Result:
```json
{"id": 0, "vec_bf": [0.0, 1.1, ...]}
```
- Requesting all vector fields:
```sql
SELECT *, vectors() FROM test_ns;
```
```go
db.Query("test_ns").Select("*", "vectors()")
db.Query("test_ns").SelectAllFields()
```
Result:
```json
{"id": 0, "vec_bf": [0.0, 1.1, ...], "vec_hnsw": [1.2, 3.5, ...], "vec_ivf": [5.1, 4.7, ...]}
```
- `UPDATE`/`DELETE` queries in SQL always return vectors. In DSL/Query-builder, `DELETE` queries return only the number of deleted documents, and `UPDATE` queries by default will not return vectors from the affected documents. Just like with `SELECT`, vectors can be requested explicitly:
```go
db.Query("test_ns").Set("field", 42).Select("*", "vectors()")
db.Query("test_ns").Set("field", 42).SelectAllFields()
```

## KNN search
Supported filtering operations on floating-point vector fields are `KNN`, `Empty`, and `Any`.
It is not possible to use multiple `KNN` filters in a query, but it is possible to combine filtering by `KNN` and fulltext (see [here](hybrid.md)).

Parameters set for a `KNN` query depend on the specific index type. For bruteforce and `ivf` indexes, `k` or `radius` (or both) is required. `k` is the maximum number of documents returned from the index for subsequent filtering. For `hnsw`, `k` and `radius` may both be omitted to use [streaming KNN](#streaming-knn-hnsw) instead.

In addition to the parameter `k` (or instead of it), the query results can also be filtered by a `rank`-value using the parameter `radius`. It's named so because, under the `L2`-metric, it restricts vectors from query result to a sphere of the specified radius.

*Note: To avoid confusion, in case of `L2`-metric, for performance optimization, the ranks of vectors in the query result are actually squared distances to the query vector. Thus, while the parameter is called `radius`, the passed value is interpreted as the squared distance.*

- For the `L2`-metric, vectors are discarded if their ranks are greater than the `radius`-parameter value.
- For `cosine` and `inner product` metrics, the logic is reversed: vectors with rank-values less than the threshold are discarded. The `radius`-parameter can also take negative values for these metrics.
Both parameters (`k` and `radius`) can be specified together, or only one of them may be used.

When searching by `hnsw` index, you can additionally specify the `ef` parameter.
Increasing this parameter allows you to get a higher quality result (recall rate), but at the same time slows down the search.
See description [here](https://github.com/nmslib/hnswlib/blob/master/ALGO_PARAMS.md#search-parameters).
For a regular KNN query with `k`, `ef` must be `>= k` (default is `k`). For [streaming KNN](#streaming-knn-hnsw) without `k`, optional `ef > 1` overrides the server-side batch estimator; otherwise `ef` is chosen automatically.

When searching by `ivf` index, you can additionally specify the `nprobe` parameter - the number of clusters to be looked at during the search.
Increasing this parameter allows you to get a higher quality result (recall rate), but at the same time slows down the search.
Optional, should be greater than 0, default value is 1.

- SQL\
KNN search condition is written as a function `KNN`, which takes the vector field as its first argument, the desired vector as its second argument, and `k`, `ef`, and `nprobe` as named arguments at the end:
```sql
SELECT * FROM test_ns WHERE KNN(vec_bf, [2.4, 3.5, ...], k=100, radius=1.23)
SELECT * FROM test_ns WHERE KNN(vec_hnsw, [2.4, 3.5, ...], k=100, radius=-1.23, ef=200)
SELECT * FROM test_ns WHERE category = 42 AND KNN(vec_hnsw, [2.4, 3.5, ...], ef=200) LIMIT 20 OFFSET 5
SELECT * FROM test_ns WHERE KNN(vec_ivf, [2.4, 3.5, ...], k=100, nprobe=10)
```
- Go\
The `knn` query parameters are passed in the `reindexer.BaseKnnSearchParam` structure, or in specific structures for each index type: `reindexer.IndexBFSearchParam`, `reindexer.IndexHnswSearchParam` or `reindexer.IndexIvfSearchParam`.
There are factory methods for constructing them:
```go
func NewIndexBFSearchParam(baseParam BaseKnnSearchParam) (IndexBFSearchParam, error)
func NewIndexHnswSearchParam(ef int, baseParam BaseKnnSearchParam) (IndexHnswSearchParam, error)
func NewIndexIvfSearchParam(nprobe int, baseParam BaseKnnSearchParam) (IndexIvfSearchParam, error)
```
```go
knnBaseSearchParams := reindexer.BaseKnnSearchParam{}.SetK(4291)
// knnBaseSearchParams := reindexer.BaseKnnSearchParam{}.SetK(4291).SetRadius(31.2)
// knnBaseSearchParams := reindexer.BaseKnnSearchParam{}.SetRadius(31.2)
// brute force
db.Query("test_ns").WhereKnn("vec_bf", []float32{2.4, 3.5, ...}, knnBaseSearchParams)
// hnsw
hnswSearchParams, err := reindexer.NewIndexHnswSearchParam(100000, knnBaseSearchParams)
if err != nil {
	panic(err)
}
db.Query("test_ns").WhereKnn("vec_hnsw", []float32{2.4, 3.5, ...}, hnswSearchParams)
// ivf
ivfSearchParams, err := reindexer.NewIndexIvfSearchParam(10, knnBaseSearchParams)
if err != nil {
	panic(err)
}
db.Query("test_ns").WhereKnn("vec_ivf", []float32{2.4, 3.5, ...}, ivfSearchParams)
```

## Streaming KNN (HNSW)

### Purpose

Streaming is for queries that combine **KNN on an HNSW index**, **other `WHERE` conditions**, and **`LIMIT`/`OFFSET`**, when the post-filter removes many vector candidates.

With a fixed `k`, a small `k` may not leave enough rows after filtering; a large `k` scans the index unnecessarily. Streaming reads HNSW neighbors in batches until `offset + limit` rows pass the post-filter.

### When it is used

Streaming is enabled when **all** of the following are true:

- the vector field uses an **HNSW** index;
- the KNN condition has **no `k`** and **no effective `radius`** (neither in query params nor as the index default);
- the query is ranked by vector KNN only (not a [hybrid](hybrid.md) fulltext + KNN query);

Bruteforce and IVF still require `k` and/or `radius`.

### How it works

1. Estimate selectivity of the non-KNN filters (how many namespace rows are expected to match).
2. From `offset + limit` and that selectivity, compute an initial batch size and search `ef`.
3. Fetch the next batch of nearest neighbors from HNSW.
4. Apply post-filters to each candidate; keep survivors with their ranks.
5. If fewer than `offset + limit` survivors were collected, increase the next batch size using the ratio of scanned candidates to survivors.
6. Stop when enough survivors are collected or the index is exhausted.
7. Return the page: survivors are emitted in HNSW traversal order; `OFFSET` and `LIMIT` are applied as matches are found (no final re-sort).

Optional `ef > 1` in KNN params overrides the auto-estimated value.

### Limitations

Streaming mode follows the same ranked-query semantics as KNN with explicit `k` (post-filter over vector candidates, `LIMIT`/`OFFSET`, joins, ...). Differences:

- the candidate pool grows in batches until `offset + limit` matches pass the post-filter (or the index is exhausted), instead of a fixed `k`;
- result order follows HNSW traversal (see [Rank](#rank) below): approximately by `rank()`, but not strictly sorted;
- `ORDER BY` is not supported (including `ORDER BY rank()` and `ORDER BY rank(index)`);
- KNN conditions cannot be used inside joined subqueries (`INNER JOIN` / `LEFT JOIN` right-hand query);
- [hybrid](hybrid.md) fulltext + KNN queries are not supported (plain KNN ranked query only);
- a default `radius` on the HNSW index switches to range search, not streaming;

### Examples

- SQL
```sql
SELECT *, RANK() FROM test_ns
WHERE category = 42 AND KNN(vec_hnsw, [2.4, 3.5, ...], ef=200)
LIMIT 20 OFFSET 5
```
- Go
```go
streamingParams, err := reindexer.NewIndexHnswSearchParam(200, reindexer.BaseKnnSearchParam{})
if err != nil {
	panic(err)
}
db.Query("test_ns").Where("category", reindexer.EQ, 42).
	WhereKnn("vec_hnsw", []float32{2.4, 3.5, ...}, streamingParams).
	Limit(20).Offset(5).WithRank().Exec()
```

## KNN search with auto-embedding
KNN search with automatic embedding works much like simple KNN search.
With one exception, it expects a string instead of a vector. It then sends that string to the embedding service, gets back a calculated vector.
And that vector is then used as the actual value for filtering the database.
Before that, you need to configure the "query_embedder".

- SQL\
  All queries are similar to KNN search
```sql
SELECT * FROM test_ns WHERE KNN(vec_bf, '<text to embed calculate>', k=100)
SELECT * FROM test_ns WHERE KNN(vec_hnsw, '<text to embed calculate>', k=100, ef=200)
SELECT * FROM test_ns WHERE KNN(vec_ivf, '<text to embed calculate>', k=100, nprobe=10)
```
- Go
```go
knnBaseSearchParams := reindexer.BaseKnnSearchParam{}.SetK(4291)
// brute force
it := db.Query("test_ns").WhereKnnString("vec_bf", "<text to embed calculate>", knnBaseSearchParams).Exec()
defer it.Close()

// hnsw
hnswSearchParams, err := reindexer.NewIndexHnswSearchParam(100000, knnBaseSearchParams)
if err != nil {
    panic(err)
}
it := db.Query("test_ns").WhereKnnString("vec_hnsw", "<text to embed calculate>", hnswSearchParams).Exec()
defer it.Close()

// ivf
ivfSearchParams, err := reindexer.NewIndexIvfSearchParam(10, knnBaseSearchParams)
if err != nil {
    panic(err)
}
it := db.Query("test_ns").WhereKnnString("vec_ivf", "<text to embed calculate>", ivfSearchParams).Exec()
defer it.Close()
```
-HTTP
```http request
curl --location --request POST 'http://127.0.0.1:9088/api/v1/db/vectors_db/query' \
--header 'Content-Type: application/json' \
--data-raw '{
  "namespace": "test_ns",
  "type": "select",
  "filters": [
    {
      "op": "and",
      "cond": "knn",
      "field": "vec_bf",
      "value": "<text to embed calculate>",
      "params": {"k": 100}
    }
  ],
}'
```

## Rank
By default, the results of queries with KNN are sorted by `rank`, that is equal to requested metric values.
For indexes with the `l2` metric, from a lower value to a higher value, and with the `inner_product` and `cosine` metrics, from a higher value to a lower value.
This is consistent with the best match for the specified metrics.

In [streaming KNN](#streaming-knn-hnsw) mode, results are returned in **HNSW traversal order**: within each batch, candidates are roughly ordered by `rank` (increasing for `l2`, decreasing for `inner_product` and `cosine`), but **strict** monotonic ordering by `rank()` is **not** guaranteed—especially after post-filters remove rows or when better matches appear in a later batch. The returned page is the first `limit` survivors after `offset` in that traversal order, not a globally re-sorted top‑`k`. Explicit `ORDER BY` (including `ORDER BY rank()`) is not allowed.

When it is necessary to get the `rank`-value of each document in the query result, it must be requested explicitly via the `RANK()` function in SQL or `WithRank()` in GO:
```sql
SELECT *, RANK() FROM test_ns WHERE KNN(vec_bf, [2.4, 3.5, ...], k=200)
```
```go
knnBaseSearchParams := reindexer.BaseKnnSearchParam{}.SetK(200)
db.Query("test_ns").WithRank().WhereKnn("vec_bf", []float32{2.4, 3.5, ...}, knnBaseSearchParams)
```
Result:
```json
{"id": 0, "rank()": 1.245}
```
`rank` can also be used to sort by expression. Described in detail [here](readme.md/#sort).

## KNN search by array indexes

A KNN-index with `is_array: false` is treated as 'scalar' and may contain either a single vector or an empty array (`[]`). In cases when you need to index multiple vectors per document within the same index, the flag `is_array: true` may be used. Array vector indexes allow setting from 0 to N vectors in each document as a 2-dimensional array of floats. After KNN search, deduplication per item is performed: if several found vectors belong to the same item, only the best matched vector will be counted in the resulting metric value. Consequently, a KNN query with parameter `k` may return fewer than `k` items.

For example, if a namespace with an array vector index `fv` and `metric=L2` contains the following items:
```JSON
{"id": 0, "fv": [[1.0, 1.0], [1.1, 1.0], [1.0, 1.1]]}
{"id": 1, "fv": [[2.0, 0.0]]}
{"id": 2, "fv": [[3.0, 0.0]]}
```
The result of the query
```sql
SELECT * FROM test_ns WHERE KNN(fv, [1.0, 1.0], k=3)
```
will contain a single item
```JSON
{"id": 0, "fv": [[1.0, 1.0], [1.1, 1.0], [1.0, 1.1]]}
```
because all three most suitable vectors belong to this item.

Declaration of the array vector index in Go looks as follows:
```go
type TestItemHnswSTArray struct {
	ID   int              `reindex:"id,,pk"`
	Vec1 [][1024]float32  `reindex:"vec,hnsw,metric=cosine,multithreading=1"`		 // Syntax with slice of arrays
	Vec2 [][]float32      `reindex:"vec,hnsw,metric=cosine,multithreading=1,dimension=1024"` // Syntax with slice of slices
}
```
Index may also be created explicitly via an `AddIndex` call, using `IsArray: true` in the `reindexer.IndexDef` object.

## Query examples
- Simple `KNN` query on `hnsw` index:
```sql
SELECT * FROM test_ns WHERE KNN(vec_hnsw, [2.4, 3.5, ...], k=100, ef=150)
```
```go
knnBaseSearchParams := reindexer.BaseKnnSearchParam{}.SetK(100)
hnswSearchParams, err := reindexer.NewIndexHnswSearchParam(150, knnBaseSearchParams)
if err != nil {
	panic(err)
}
db.Query("test_ns").WhereKnn("vec_hnsw", []float32{2.4, 3.5, ...}, hnswSearchParams)
```
- Simple `KNN` query on `brute force` index with `rank` requesting:
```sql
SELECT *, RANK() FROM test_ns WHERE KNN(vec_bf, [2.4, 3.5, ...], k=100)
```
```go
knnBaseSearchParams := reindexer.BaseKnnSearchParam{}.SetK(100)
db.Query("test_ns").
	WithRank().
	WhereKnn("vec_bf", []float32{2.4, 3.5, ...}, knnBaseSearchParams)
```
- Simple `KNN` query on `ivf` index with requesting of vector fields:
```sql
SELECT *, vectors() FROM test_ns WHERE KNN(vec_ivf, [2.4, 3.5, ...], k=200, nprobe=32)
```
```go
knnBaseSearchParams := reindexer.BaseKnnSearchParam{}.SetK(100)
ivfSearchParams, err := reindexer.NewIndexIvfSearchParam(32, knnBaseSearchParams)
if err != nil {
	panic(err)
}
db.Query("test_ns").
	SelectAllFields().
	WhereKnn("vec_ivf", []float32{2.4, 3.5, ...}, ivfSearchParams)
```
- `id` > 5 `AND` `KNN` query on `ivf` index with requesting one vector field:
```sql
SELECT *, VecBF FROM test_ns WHERE id > 5 AND KNN(vec_ivf, [2.4, 3.5, ...], k=300, nprobe=32)
```
```go
knnBaseSearchParams := reindexer.BaseKnnSearchParam{}.SetK(300)
ivfSearchParams, err := reindexer.NewIndexIvfSearchParam(32, knnBaseSearchParams)
if err != nil {
	panic(err)
}
db.Query("test_ns").
	Select("*", "VecBF").
	Where("id", reindexer.GT, 5).
	WhereKnn("vec_ivf", []float32{2.4, 3.5, ...}, ivfSearchParams)
```
- Query with parentheses and ordering by expression with `rank`:
```sql
SELECT * FROM test_ns
WHERE
	id < 1000
	AND (
		id > 5
		AND KNN(vec_ivf, [2.4, 3.5, ...], k=10000, nprobe=32)
	)
ORDER BY 'rank() * 10 - id' DESC
```
```go
knnBaseSearchParams := reindexer.BaseKnnSearchParam{}.SetK(10000)
ivfSearchParams, err := reindexer.NewIndexIvfSearchParam(32, knnBaseSearchParams)
if err != nil {
	panic(err)
}
db.Query("test_ns").
	Where("id", reindexer.LT, 1000).
	OpenBracket().
		Where("id", reindexer.GT, 5).
		WhereKnn("vec_ivf", []float32{2.4, 3.5, ...}, ivfSearchParams).
	CloseBracket().
	Sort("rank() * 10 - id", true)
```

## Environment variables affecting vector indexes
- `RX_IVF_MT` -  0 or 1. If it is 1, then for `IVF` indexes a multithread search mode is used. Default value is 0.
- `RX_IVF_OMP_THREADS` - number of OpenMP threads, used during constructing clusters for `IVF` indices. Default value is 8.
- `RX_DISABLE_ANN_CACHE` - if set, reindexer turns off disk ANN-cache to build vector indexes when loading data from disk during startup (it is not recommended to turn off the cache, as it slows down startup).
- `RX_CUSTOM_BLAS_LIB_NAME` - allows to set a custom name for BLAS library, used in `IVF` indexes (for cases when reindexer cannot find it on its own).
- `RX_CUSTOM_LAPACK_LIB_NAME` - allows to set a custom name for LAPACK library, used in `IVF` indexes (for cases when reindexer cannot find it on its own).
- `RX_TARGET_INSTRUCTIONS` - expects one of the values `avx512`, `avx2`, `avx` or `sse`.
Allows you to select a set of vector instructions used for distance calculation functions.
By default, if it is not set, reindexer uses the "best" available for the CPU it is running on, but occasionally `avx512` may be less effective than `avx2`/`avx` in multithread environment.

## Additional action commands
These commands can be used by inserting them via upsert into the #config namespace.

### Rebuilding clusters for IVF index
```json
{"type":"action","action":{"command":"rebuild_ivf_index", "namespace":"*", "index":"*", "data_part": 0.5}}
```
The command can be useful for cases where the composition of vectors in the index has changed significantly and the current centroids do not provide sufficiently high-quality output.
- `namespace` - the target namespace (`*` - applies the command to all namespaces);
- `index` - the target index (`*` - applies the command to all suitable indexes in namespace);
- `data_part` - the portion of the total data in the index that will be used to build new clusters (range [0.0, 1.0]). The more data is used, the more accurate the resulting clusters will be, but the computation time for the centroids will also be longer.

### Removing disk cache for ANN indexes
```json
{"type":"action","action":{"command":"drop_ann_storage_cache", "namespace":"*", "index":"*"}}
```
The command can be useful for cases when you need to force the re-creation of the disk cache for ANN indexes, or disable it completely (using it together with the `RX_DISABLE_ANN_CACHE` environment variable).
- `namespace` - the target namespace (`*` - applies the command to all namespaces);
- `index` - the target index (`*` - applies the command to all suitable indexes in namespace).

### Create embedding for existing documents
- JSON
```json
{"type":"action","action":{"command":"create_embeddings", "namespace":"*", "batch_size":100}}
```
- SQL
```sql
UPDATE #config set action={ "command": "create_embeddings", "namespace": "*", "batch_size": 100} where type='action'
```
- Go
```go
err := DB.Upsert("#config", []byte("{\"type\":\"action\",\"action\":{\"command\":\"create_embeddings\", \"namespace\":\"*\", \"batch_size\":100}}"))
```
The command can be useful in cases when you need to add embedded values to existing documents after setting up automatic embedding
or to update existing values when changing the embedder. The update occurs for all embedders in the namespace.
You need to be careful and pay close attention to the settings of the strategy for updating embedders.
The 'strict' strategy does not make sense at this stage. If documents contain embedded values, but there are also documents without filled vectors,
it makes sense to use the 'empty_only' strategy. If you need to replace all values in a field with configured auto-embed,
then you should use the 'always' strategy. The strategy is an embedder setting and can be set individually ("config": {
"embedding": { "upsert_embedder": { "embedding_strategy": ...). This action is only applied locally.
- `namespace` - the target namespace. Omit this field or use `*` to include all namespaces with an upsert embedder. On a RAFT follower, both forms skip cluster namespaces and log a warning for each one.
- `batch_size` - number, how many documents to update in the namespace at a time (batch size in transaction). Optional parameter.

### Removing disk cache for embedders
- JSON
```json
{"type":"action","action":{"command":"clear_embedders_cache", "cache_tag":"*"}}
```
- SQL
```sql
UPDATE #config set action={ "command": "clear_embedders_cache", "cache_tag": "*" } where type='action'
```
- Go
```go
err := DB.Upsert("#config", []byte("{\"type\":\"action\",\"action\":{\"command\":\"clear_embedders_cache\", \"cache_tag\":\"*\"}}"))
```
The command can be useful in cases where it is necessary to reset cached content for all or a specific embedder
- `cache_tag` - the target tag (`*` - applies the command to all matching embedder caches in the namespace).
