package reindexer

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"

	"github.com/goccy/go-json"

	"github.com/restream/reindexer/v5/bindings"
	"github.com/restream/reindexer/v5/cjson"
)

// Strict modes for queries
type QueryStrictMode int

const (
	queryStrictModeNotSet  QueryStrictMode = bindings.QueryStrictModeNotSet
	QueryStrictModeNone                    = bindings.QueryStrictModeNone    // Allows any fields in conditions but doesn't check actual values for non-existing names
	QueryStrictModeNames                   = bindings.QueryStrictModeNames   // Allows only valid fields and indexes in conditions. Otherwise, query will return error
	QueryStrictModeIndexes                 = bindings.QueryStrictModeIndexes // Allows only indexes in conditions. Otherwise, query will return error
)

// Constants for query serialization
const (
	queryCondition                 = bindings.QueryCondition
	querySortIndex                 = bindings.QuerySortIndex
	queryJoinOn                    = bindings.QueryJoinOn
	queryLimit                     = bindings.QueryLimit
	queryOffset                    = bindings.QueryOffset
	queryReqTotal                  = bindings.QueryReqTotal
	queryDebugLevel                = bindings.QueryDebugLevel
	queryAggregation               = bindings.QueryAggregation
	querySelectFilter              = bindings.QuerySelectFilter
	queryExplain                   = bindings.QueryExplain
	querySelectFunction            = bindings.QuerySelectFunction
	queryEqualPosition             = bindings.QueryEqualPosition
	queryUpdateField               = bindings.QueryUpdateField
	queryEnd                       = bindings.QueryEnd
	queryAggregationLimit          = bindings.QueryAggregationLimit
	queryAggregationOffset         = bindings.QueryAggregationOffset
	queryAggregationSort           = bindings.QueryAggregationSort
	queryOpenBracket               = bindings.QueryOpenBracket
	queryCloseBracket              = bindings.QueryCloseBracket
	queryJoinCondition             = bindings.QueryJoinCondition
	queryDropField                 = bindings.QueryDropField
	queryUpdateObject              = bindings.QueryUpdateObject
	queryWithRank                  = bindings.QueryWithRank
	queryStrictMode                = bindings.QueryStrictMode
	queryUpdateFieldV2             = bindings.QueryUpdateFieldV2
	queryBetweenFieldsCondition    = bindings.QueryBetweenFieldsCondition
	queryAlwaysFalseCondition      = bindings.QueryAlwaysFalseCondition
	queryAlwaysTrueCondition       = bindings.QueryAlwaysTrueCondition
	querySubQueryCondition         = bindings.QuerySubQueryCondition
	queryFieldSubQueryCondition    = bindings.QueryFieldSubQueryCondition
	queryKnnCondition              = bindings.QueryKnnCondition
	queryKnnConditionExt           = bindings.QueryKnnConditionExt
	queryFunction                  = bindings.QueryFunction
	queryFunctionSubQueryCondition = bindings.QueryFunctionSubQueryCondition
	queryExpressions               = bindings.QueryExpressions
)

// Constants for KNN query types
const (
	knnQueryTypeBase       = bindings.KnnQueryTypeBase
	knnQueryTypeBruteForce = bindings.KnnQueryTypeBruteForce
	knnQueryTypeHnsw       = bindings.KnnQueryTypeHnsw
	knnQueryTypeIvf        = bindings.KnnQueryTypeIvf

	knnQueryParamsVersion = bindings.KnnQueryParamsVersion

	knnSerializeWithK      = 1
	knnSerializeWithRadius = 1 << 1
)

// Constants for KNN query data formats
const (
	knnQueryDataFormatVector = bindings.KnnQueryDataFormatVector
	knnQueryDataFormatString = bindings.KnnQueryDataFormatString
)

// Constants for calc total
const (
	modeNoCalc        = bindings.ModeNoCalc
	modeCachedTotal   = bindings.ModeCachedTotal
	modeAccurateTotal = bindings.ModeAccurateTotal
)

// Operators
const (
	opAND = bindings.OpAnd
	opOR  = bindings.OpOr
	opNOT = bindings.OpNot
)

// Join types
const (
	innerJoin   = bindings.InnerJoin
	orInnerJoin = bindings.OrInnerJoin
	leftJoin    = bindings.LeftJoin
	merge       = bindings.Merge
)

// Constants for value types
const (
	cInt32Max        = bindings.CInt32Max
	valueInt         = bindings.ValueInt
	valueBool        = bindings.ValueBool
	valueInt64       = bindings.ValueInt64
	valueDouble      = bindings.ValueDouble
	valueString      = bindings.ValueString
	valueComposite   = bindings.ValueComposite
	valueTuple       = bindings.ValueTuple
	valueUuid        = bindings.ValueUuid
	valueFloatVector = bindings.ValueFloatVector
)

const (
	functionFlatArrayLen = bindings.FunctionFlatArrayLen
	functionNow          = bindings.FunctionNow
)

const (
	expressionTypeField      = bindings.ExpressionTypeField
	expressionTypeValues     = bindings.ExpressionTypeValues
	expressionTypeExpression = bindings.ExpressionTypeExpression
	expressionTypeSubQuery   = bindings.ExpressionTypeSubQuery
	expressionTypeArithmetic = bindings.ExpressionTypeArithmetic
)

const (
	defaultFetchCount = 1000
)

const (
	queryFormatVersionV1 = bindings.QueryFormatV1
	queryFormatVersionV2 = bindings.QueryFormatV2
)

var (
	errQueryNilSubQuery                 = errors.New("rq: nil subquery")
	errQueryNilExpression               = errors.New("rq: nil query expression")
	errKnnEfLessThanK                   = errors.New("Ef should not be less than K")
	errKnnNProbeLessThanOne             = errors.New("Nprobe should not be less than 1")
	errQueryOperationBeforeCloseBracket = errors.New("rq: operation before close bracket")
	errQueryCloseBracketBeforeOpen      = errors.New("rq: close bracket before open it")
	errQueryNilKnnSearchParams          = errors.New("rq: nil knn search params")
	errQueryExecClosed                  = errors.New("Exec call on already closed query. You should create new Query")
	errQueryExecExecuted                = errors.New("Exec call on already executed query. You should create new Query")
	errQueryDeleteClosed                = errors.New("Delete call on already closed query. You should create new Query")
	errQueryDeleteExecuted              = errors.New("Delete call on already executed query. You should create new Query")
	errQueryUpdateClosed                = errors.New("Update call on already closed query. You should create new Query")
	errQueryUpdateExecuted              = errors.New("Update call on already executed query. You should create new Query")
	errQueryJoinNil                     = errors.New("query.Join call with nil query")
	errQueryJoinAlreadyJoined           = errors.New("query.Join call on already joined query. You should create new Query")
	errQueryMergeNil                    = errors.New("query.Merge call with nil query")
	errQueryOnClosed                    = errors.New("query.On call on already closed query. You should create new Query")
	errQueryOnRoot                      = errors.New("Can't join on root query")
)

type nsArrayEntry struct {
	*reindexerNamespace
	localCjsonState cjson.State
}

type noCopy struct{}

// Lock is a no-op used by -copylocks checker from `go vet`.
func (*noCopy) Lock()   {}
func (*noCopy) Unlock() {}

// Query represents a database query object
type Query struct {
	noCopy             noCopy
	Namespace          string
	db                 *reindexerImpl
	nextOp             int
	ser                cjson.Serializer
	root               *Query
	joinQueries        []*Query
	mergedQueries      []*Query
	joinToFields       []string
	joinHandlers       []JoinHandler
	context            any
	joinType           int
	closed             bool
	initBuf            [256]byte
	nsArray            []nsArrayEntry
	tmVersions         []int32
	iterator           Iterator
	jsonIterator       JSONIterator
	aggregateFacet     AggregateFacetRequest
	items              []any
	json               []byte
	jsonOffsets        []int
	totalName          string
	executed           bool
	err                error
	fetchCount         int
	whereEntriesCount  int
	openedBrackets     []int
	tx                 *Tx
	queryFormatVersion int
	traceNew           []byte
	traceClose         []byte
	joinsTable         *QueryJoinsTable
}

type KnnSearchParam interface {
	serialize(*cjson.Serializer)
}

// BaseKnnSearchParam holds common KNN query parameters.
// Omit both K and Radius for HNSW streaming search (use Limit/Offset on the query).
// Bruteforce and IVF still require K and/or Radius — validated on the server.
type BaseKnnSearchParam struct {
	K      *int
	Radius *float32
}

type IndexBFSearchParam struct {
	BaseKnnSearchParam
}

type IndexHnswSearchParam struct {
	BaseKnnSearchParam
	Ef int
}

type IndexIvfSearchParam struct {
	BaseKnnSearchParam
	NProbe int
}

func NewIndexBFSearchParam(baseParam BaseKnnSearchParam) (IndexBFSearchParam, error) {
	return IndexBFSearchParam{baseParam}, nil
}

func NewIndexHnswSearchParam(ef int, baseParam BaseKnnSearchParam) (IndexHnswSearchParam, error) {
	if baseParam.K != nil && ef < *baseParam.K {
		return IndexHnswSearchParam{}, errKnnEfLessThanK
	}
	return IndexHnswSearchParam{baseParam, ef}, nil
}

func NewIndexIvfSearchParam(nprobe int, baseParam BaseKnnSearchParam) (IndexIvfSearchParam, error) {
	if nprobe < 1 {
		return IndexIvfSearchParam{}, errKnnNProbeLessThanOne
	}
	return IndexIvfSearchParam{baseParam, nprobe}, nil
}

func serializeKandRadius(p BaseKnnSearchParam, ser *cjson.Serializer) {
	var mask uint8
	if p.K != nil {
		mask |= knnSerializeWithK
	}
	if p.Radius != nil {
		mask |= knnSerializeWithRadius
	}
	ser.PutUInt8(mask)
	if p.K != nil {
		ser.PutVarCUInt(*p.K)
	}
	if p.Radius != nil {
		ser.PutFloat32(*p.Radius)
	}
}

func (p BaseKnnSearchParam) SetK(k int) BaseKnnSearchParam {
	p.K = &k
	return p
}

func (p BaseKnnSearchParam) SetRadius(radius float32) BaseKnnSearchParam {
	p.Radius = &radius
	return p
}

func (p BaseKnnSearchParam) serialize(ser *cjson.Serializer) {
	ser.PutVarCUInt(knnQueryTypeBase)
	ser.PutVarCUInt(knnQueryParamsVersion)
	serializeKandRadius(p, ser)
}

func (p IndexBFSearchParam) serialize(ser *cjson.Serializer) {
	ser.PutVarCUInt(knnQueryTypeBruteForce)
	ser.PutVarCUInt(knnQueryParamsVersion)
	serializeKandRadius(p.BaseKnnSearchParam, ser)
}

func (p IndexHnswSearchParam) serialize(ser *cjson.Serializer) {
	ser.PutVarCUInt(knnQueryTypeHnsw)
	ser.PutVarCUInt(knnQueryParamsVersion)
	serializeKandRadius(p.BaseKnnSearchParam, ser)
	ser.PutVarCUInt(p.Ef)
}

func (p IndexIvfSearchParam) serialize(ser *cjson.Serializer) {
	ser.PutVarCUInt(knnQueryTypeIvf)
	ser.PutVarCUInt(knnQueryParamsVersion)
	serializeKandRadius(p.BaseKnnSearchParam, ser)
	ser.PutVarCUInt(p.NProbe)
}

func serializeSubQuery(subQuery *Query, ser *cjson.Serializer, queryFormatVersion int) {
	queryBytes := subQuery.GetBytes(queryFormatVersion)
	if subQuery.hasNestedJoins() {
		ser.PutVarCUInt(len(queryBytes) + 3) // Query size: query + 3 extra bytes (queryEnd + 2 zero counts)
		ser.Write(queryBytes)
		ser.PutVarCUInt(queryEnd)
		ser.PutVarCUInt(0) // join count: 0
		ser.PutVarCUInt(0) // merge count: 0
		return
	}
	if queryFormatVersion == queryFormatVersionV2 {
		ser.PutVarCUInt(len(queryBytes) + 3)
		ser.Write(queryBytes)
		ser.PutVarCUInt(queryEnd)
		ser.PutVarCUInt(0) // join count: 0
		ser.PutVarCUInt(0) // merge count: 0
		return
	}
	ser.PutVarCUInt(len(queryBytes))
	ser.Write(queryBytes)
}

func (q *Query) hasNestedJoins() bool {
	if q == nil {
		return false
	}
	for _, joinQuery := range q.joinQueries {
		if len(joinQuery.joinQueries) > 0 || joinQuery.hasNestedJoins() {
			return true
		}
	}
	for _, mergedQuery := range q.mergedQueries {
		if mergedQuery.hasNestedJoins() {
			return true
		}
	}
	return false
}

var queryPool sync.Pool

// Create new DB query
func newQuery(db *reindexerImpl, namespace string, tx *Tx) *Query {
	var q *Query
	obj := queryPool.Get()
	if obj != nil {
		q = obj.(*Query)
	}
	if q == nil {
		q = &Query{}
		q.ser = cjson.NewSerializer(q.initBuf[:0])
	} else {
		q.tx = nil
		q.nextOp = 0
		q.root = nil
		q.joinType = 0
		q.context = nil
		q.joinToFields = q.joinToFields[:0]
		q.joinQueries = q.joinQueries[:0]
		q.joinHandlers = q.joinHandlers[:0]
		q.mergedQueries = q.mergedQueries[:0]
		q.tmVersions = q.tmVersions[:0]
		q.ser = cjson.NewSerializer(q.ser.Bytes()[:0])
		q.closed = false
		q.totalName = ""
		q.executed = false
		q.err = nil
		q.nsArray = q.nsArray[:0]
		q.whereEntriesCount = 0
		q.openedBrackets = q.openedBrackets[:0]
		q.joinsTable = nil
	}
	q.Namespace = namespace
	q.db = db
	q.nextOp = opAND
	q.fetchCount = defaultFetchCount
	q.tx = tx
	q.queryFormatVersion = queryFormatVersionV1
	if db != nil && db.binding != nil {
		q.queryFormatVersion = db.binding.QueryFormatVersion()
	}

	q.ser.PutUInt8(0)
	q.ser.PutVString(namespace)
	return q
}

// MakeCopy - create copy of query with same or different DB. This resets query context
func (q *Query) MakeCopy(db *Reindexer) *Query {
	return q.makeCopy(db.impl, nil)
}

func (q *Query) makeCopy(db *reindexerImpl, root *Query) *Query {
	var qC *Query
	obj := queryPool.Get()
	if obj != nil {
		qC = obj.(*Query)
	}

	if qC == nil {
		qC = &Query{}
	}
	qC.ser = cjson.NewSerializer(qC.initBuf[:0])

	qC.db = db
	qC.Namespace = q.Namespace
	qC.nextOp = q.nextOp
	qC.queryFormatVersion = q.queryFormatVersion

	qC.ser.Append(q.ser)

	qC.joinToFields = append(q.joinToFields[:0:0], q.joinToFields...)
	qC.joinHandlers = append(q.joinHandlers[:0:0], q.joinHandlers...)
	//TODO not real copy
	qC.context = q.context
	qC.joinType = q.joinType
	qC.nsArray = append(q.nsArray[:0:0], q.nsArray...)
	qC.tmVersions = append(q.tmVersions[:0:0], q.tmVersions...)
	qC.items = append(q.items[:0:0], q.items...)
	qC.json = append(q.json[:0:0], q.json...)
	qC.jsonOffsets = append(q.jsonOffsets[:0:0], q.jsonOffsets...)
	qC.totalName = q.totalName
	qC.executed = q.executed
	qC.err = q.err
	qC.fetchCount = q.fetchCount
	qC.joinsTable = nil

	qC.closed = q.closed
	if q.root != nil && root == nil {
		qC.root = q.root.makeCopy(db, nil)
	} else if root != nil {
		qC.root = root
	} else {
		qC.root = nil
	}
	qC.joinQueries = qC.joinQueries[:0]
	for _, qj := range q.joinQueries {
		qC.joinQueries = append(qC.joinQueries, qj.makeCopy(db, qC))
	}
	qC.mergedQueries = qC.mergedQueries[:0]
	for _, qm := range q.mergedQueries {
		qC.mergedQueries = append(qC.mergedQueries, qm.makeCopy(db, qC))
	}
	return qC

}

func (q *Query) GetBytes(queryFormatVersion int) []byte {
	buf := q.ser.Bytes()
	if len(buf) == 0 {
		return buf
	}
	if queryFormatVersion == queryFormatVersionV2 {
		buf[0] = byte(queryFormatVersion)
		return buf
	}
	return buf[1:]
}

func (q *Query) setErr(err error) {
	if err == nil {
		return
	}
	if q.root != nil {
		q = q.root
	}
	if q.err == nil {
		q.err = err
	}
}

func subQueryErr(subQuery *Query) error {
	if subQuery == nil {
		return errQueryNilSubQuery
	}
	if subQuery.root != nil {
		subQuery = subQuery.root
	}
	return subQuery.err
}

// Where - Add where condition to DB query
// 'keys' may be:
// - single value
// - slice/arrays of values
// - nil for CondAny/CondEmpty
// - []interface{} with 1 value per subindex for composite indexes
// - *Query for subquery where-filters
func (q *Query) Where(index string, condition int, keys any) *Query {
	switch v := keys.(type) {
	case nil:
		q.putWhereHeader(index, condition)
		q.ser.PutVarUInt(0)
		return q.finishWhere()
	case *Query:
		if err := subQueryErr(v); err != nil {
			q.setErr(err)
			return q
		}
		q.putWhereSubQuery(index, condition, v)
		return q.finishWhere()
	case Query:
		if err := subQueryErr(&v); err != nil {
			q.setErr(err)
			return q
		}
		q.putWhereSubQuery(index, condition, &v)
		return q.finishWhere()
	case int:
		q.putWhereHeader(index, condition)
		q.ser.PutVarCUInt(1)
		q.putIntValue(v)
		return q.finishWhere()
	case int32:
		q.putWhereHeader(index, condition)
		q.ser.PutVarCUInt(1)
		q.ser.PutVarCUInt(valueInt).PutVarInt(int64(v))
		return q.finishWhere()
	case int64:
		q.putWhereHeader(index, condition)
		q.ser.PutVarCUInt(1)
		q.ser.PutVarCUInt(valueInt64).PutVarInt(v)
		return q.finishWhere()
	case string:
		q.putWhereHeader(index, condition)
		q.ser.PutVarCUInt(1)
		q.ser.PutVarCUInt(valueString).PutVString(v)
		return q.finishWhere()
	case bool:
		q.putWhereHeader(index, condition)
		q.ser.PutVarCUInt(1)
		q.putBoolValue(v)
		return q.finishWhere()
	case float32:
		q.putWhereHeader(index, condition)
		q.ser.PutVarCUInt(1)
		q.ser.PutVarCUInt(valueDouble).PutDouble(float64(v))
		return q.finishWhere()
	case float64:
		q.putWhereHeader(index, condition)
		q.ser.PutVarCUInt(1)
		q.ser.PutVarCUInt(valueDouble).PutDouble(v)
		return q.finishWhere()
	case []int:
		q.putWhereHeader(index, condition)
		q.ser.PutVarCUInt(len(v))
		for _, value := range v {
			q.putIntValue(value)
		}
		return q.finishWhere()
	case []int32:
		q.putWhereHeader(index, condition)
		q.ser.PutVarCUInt(len(v))
		for _, value := range v {
			q.ser.PutVarCUInt(valueInt).PutVarInt(int64(value))
		}
		return q.finishWhere()
	case []int64:
		q.putWhereHeader(index, condition)
		q.ser.PutVarCUInt(len(v))
		for _, value := range v {
			q.ser.PutVarCUInt(valueInt64).PutVarInt(value)
		}
		return q.finishWhere()
	case []string:
		q.putWhereHeader(index, condition)
		q.ser.PutVarCUInt(len(v))
		for _, value := range v {
			q.ser.PutVarCUInt(valueString).PutVString(value)
		}
		return q.finishWhere()
	case []bool:
		q.putWhereHeader(index, condition)
		q.ser.PutVarCUInt(len(v))
		for _, value := range v {
			q.putBoolValue(value)
		}
		return q.finishWhere()
	case []float32:
		q.putWhereHeader(index, condition)
		q.ser.PutVarCUInt(len(v))
		for _, value := range v {
			q.ser.PutVarCUInt(valueDouble).PutDouble(float64(value))
		}
		return q.finishWhere()
	case []float64:
		q.putWhereHeader(index, condition)
		q.ser.PutVarCUInt(len(v))
		for _, value := range v {
			q.ser.PutVarCUInt(valueDouble).PutDouble(value)
		}
		return q.finishWhere()
	case []any:
		q.putWhereHeader(index, condition)
		q.ser.PutVarCUInt(len(v))
		for _, value := range v {
			if err := q.ser.PutValue(reflect.ValueOf(value)); err != nil {
				q.setErr(err)
				return q
			}
		}
		return q.finishWhere()
	}

	v := reflect.ValueOf(keys)

	q.putWhereHeader(index, condition)
	if k := v.Kind(); k == reflect.Slice || k == reflect.Array {
		l := v.Len()
		q.ser.PutVarCUInt(l)
		for i := range l {
			if err := q.ser.PutValue(v.Index(i)); err != nil {
				q.setErr(err)
				return q
			}
		}
		return q.finishWhere()
	}

	q.ser.PutVarCUInt(1)
	if err := q.ser.PutValue(v); err != nil {
		q.setErr(err)
		return q
	}
	return q.finishWhere()
}

func (q *Query) putWhereHeader(index string, condition int) {
	q.ser.PutVarCUInt(queryCondition).PutVString(index).PutVarCUInt(q.nextOp).PutVarCUInt(condition)
}

func (q *Query) putWhereSubQuery(index string, condition int, subQuery *Query) {
	q.ser.PutVarCUInt(queryFieldSubQueryCondition).PutVarCUInt(q.nextOp).PutVString(index).PutVarCUInt(condition)
	serializeSubQuery(subQuery, &q.ser, q.queryFormatVersion)
}

func (q *Query) putIntValue(v int) {
	if strconv.IntSize == 64 {
		q.ser.PutVarCUInt(valueInt64).PutVarInt(int64(v))
	} else {
		q.ser.PutVarCUInt(valueInt).PutVarInt(int64(v))
	}
}

func (q *Query) putBoolValue(v bool) {
	q.ser.PutVarCUInt(valueBool)
	if v {
		q.ser.PutVarUInt(1)
	} else {
		q.ser.PutVarUInt(0)
	}
}

func (q *Query) finishWhere() *Query {
	q.whereEntriesCount++
	q.nextOp = opAND
	return q
}

// WhereQuery - Add subquery condition to DB query// 'keys' may be:
// - single value
// - slice/arrays of values
// - nil for CondAny/CondEmpty
func (q *Query) WhereQuery(subQuery *Query, condition int, keys any) *Query {
	if err := subQueryErr(subQuery); err != nil {
		q.setErr(err)
		return q
	}
	q.ser.PutVarCUInt(querySubQueryCondition)
	q.ser.PutVarCUInt(q.nextOp)
	serializeSubQuery(subQuery, &q.ser, q.queryFormatVersion)
	q.ser.PutVarCUInt(condition)
	q.nextOp = opAND
	q.whereEntriesCount++

	if keys == nil {
		q.ser.PutVarUInt(0)
		return q
	}

	t := reflect.TypeOf(keys)
	v := reflect.ValueOf(keys)
	if t.Kind() == reflect.Slice || t.Kind() == reflect.Array {
		q.ser.PutVarCUInt(v.Len())
		for i := range v.Len() {
			if err := q.ser.PutValue(v.Index(i)); err != nil {
				q.setErr(err)
				return q
			}
		}
	} else {
		q.ser.PutVarCUInt(1)
		if err := q.ser.PutValue(v); err != nil {
			q.setErr(err)
			return q
		}
	}
	return q
}

// WhereBetweenFields - Add condition comparing two fields to DB query
func (q *Query) WhereBetweenFields(firstField string, condition int, secondField string) *Query {
	q.ser.PutVarCUInt(queryBetweenFieldsCondition)
	q.ser.PutVarCUInt(q.nextOp)
	q.ser.PutVString(firstField)
	q.ser.PutVarCUInt(condition)
	q.ser.PutVString(secondField)
	q.nextOp = opAND
	q.whereEntriesCount++
	return q
}

// OpenBracket - Open bracket for where condition to DB query
func (q *Query) OpenBracket() *Query {
	q.ser.PutVarCUInt(queryOpenBracket)
	q.ser.PutVarCUInt(q.nextOp)
	q.nextOp = opAND
	q.openedBrackets = append(q.openedBrackets, q.whereEntriesCount)
	q.whereEntriesCount++
	return q
}

// CloseBracket - Close bracket for where condition to DB query
func (q *Query) CloseBracket() *Query {
	if q.nextOp != opAND {
		q.setErr(errQueryOperationBeforeCloseBracket)
		return q
	}
	if len(q.openedBrackets) < 1 {
		q.setErr(errQueryCloseBracketBeforeOpen)
		return q
	}
	q.ser.PutVarCUInt(queryCloseBracket)
	q.openedBrackets = q.openedBrackets[:len(q.openedBrackets)-1]
	return q
}

// WhereInt - Add where condition to DB query with int arguments
func (q *Query) WhereInt(index string, condition int, keys ...int) *Query {

	q.ser.PutVarCUInt(queryCondition).PutVString(index).PutVarCUInt(q.nextOp).PutVarCUInt(condition)
	q.nextOp = opAND
	q.whereEntriesCount++

	q.ser.PutVarCUInt(len(keys))
	for _, v := range keys {
		q.ser.PutVarCUInt(valueInt).PutVarInt(int64(v))
	}
	return q
}

// WhereInt - Add where condition to DB query with int32 arguments
func (q *Query) WhereInt32(index string, condition int, keys ...int32) *Query {

	q.ser.PutVarCUInt(queryCondition).PutVString(index).PutVarCUInt(q.nextOp).PutVarCUInt(condition)
	q.nextOp = opAND
	q.whereEntriesCount++

	q.ser.PutVarCUInt(len(keys))
	for _, v := range keys {
		q.ser.PutVarCUInt(valueInt).PutVarInt(int64(v))
	}
	return q
}

// WhereInt64 - Add where condition to DB query with int64 arguments
func (q *Query) WhereInt64(index string, condition int, keys ...int64) *Query {
	q.ser.PutVarCUInt(queryCondition).PutVString(index).PutVarCUInt(q.nextOp).PutVarCUInt(condition)
	q.nextOp = opAND
	q.whereEntriesCount++

	q.ser.PutVarCUInt(len(keys))
	for _, v := range keys {
		q.ser.PutVarCUInt(valueInt64).PutVarInt(v)
	}
	return q
}

// WhereString - Add where condition to DB query with string arguments
func (q *Query) WhereString(index string, condition int, keys ...string) *Query {
	q.ser.PutVarCUInt(queryCondition).PutVString(index).PutVarCUInt(q.nextOp).PutVarCUInt(condition)
	q.nextOp = opAND
	q.whereEntriesCount++

	q.ser.PutVarCUInt(len(keys))
	for _, v := range keys {
		q.ser.PutVarCUInt(valueString).PutVString(v)
	}
	return q
}

// WhereUuid - Add where condition to DB query with UUID arguments.
// This function applies binary encoding to the UUID value.
// 'index' MUST be declared as UUID index in this case
func (q *Query) WhereUuid(index string, condition int, keys ...string) *Query {
	q.ser.PutVarCUInt(queryCondition).PutVString(index).PutVarCUInt(q.nextOp).PutVarCUInt(condition)
	q.nextOp = opAND
	q.whereEntriesCount++

	q.ser.PutVarCUInt(len(keys))
	for _, v := range keys {
		uuid, err := cjson.ParseUuid(v)
		if err != nil {
			q.ser.PutVarCUInt(valueString).PutVString(v)
		} else {
			q.ser.PutVarCUInt(valueUuid).PutUuid(uuid)
		}
	}
	return q
}

// WhereKnn - Add where condition to DB query with float-point vector arguments.
// 'index' MUST be declared as "float_vector" index in this case
func (q *Query) WhereKnn(index string, vec []float32, params KnnSearchParam) *Query {
	if params == nil {
		q.setErr(errQueryNilKnnSearchParams)
		return q
	}
	q.ser.PutVarCUInt(queryKnnCondition).PutVString(index).PutVarCUInt(q.nextOp).PutFloatVector(vec)
	params.serialize(&q.ser)
	q.nextOp = opAND
	q.whereEntriesCount++
	return q
}

// WhereKnnString - Add where condition to DB query with auto-embedded float-point vector args calculated from 'val'.
// Before this, you need to configure "query_embedder".
// 'index' MUST be declared as "float_vector" index in this case
func (q *Query) WhereKnnString(index string, val string, params KnnSearchParam) *Query {
	if params == nil {
		q.setErr(errQueryNilKnnSearchParams)
		return q
	}
	q.ser.PutVarCUInt(queryKnnConditionExt).PutVString(index).PutVarCUInt(q.nextOp).PutVarCUInt(knnQueryDataFormatString).PutVString(val)
	params.serialize(&q.ser)
	q.nextOp = opAND
	q.whereEntriesCount++
	return q
}

// WhereComposite - Add where condition to DB query with interface args for composite indexes
func (q *Query) WhereComposite(index string, condition int, keys ...any) *Query {
	return q.Where(index, condition, keys)
}

// Match - Add where string EQ-condition to DB query with string args
func (q *Query) Match(index string, keys ...string) *Query {
	return q.WhereString(index, EQ, keys...)
}

// WhereBool - Add where condition to DB query with bool args
func (q *Query) WhereBool(index string, condition int, keys ...bool) *Query {

	q.ser.PutVarCUInt(queryCondition).PutVString(index).PutVarCUInt(q.nextOp).PutVarCUInt(condition)
	q.nextOp = opAND
	q.whereEntriesCount++

	q.ser.PutVarCUInt(len(keys))
	for _, v := range keys {
		q.ser.PutVarCUInt(valueBool)
		if v {
			q.ser.PutVarUInt(1)
		} else {
			q.ser.PutVarUInt(0)
		}
	}
	return q
}

// WhereDouble - Add where condition to DB query with float args
func (q *Query) WhereDouble(index string, condition int, keys ...float64) *Query {

	q.ser.PutVarCUInt(queryCondition).PutVString(index).PutVarCUInt(q.nextOp).PutVarCUInt(condition)
	q.nextOp = opAND
	q.whereEntriesCount++

	q.ser.PutVarCUInt(len(keys))
	for _, v := range keys {
		q.ser.PutVarCUInt(valueDouble).PutDouble(v)
	}
	return q
}

// WhereExpressions - Add where condition with expressions
// Supported combinations:
// - [field] condition [field|values|function|arithmetic|subquery]
// - [values] condition [field|values|arithmetic|subquery]
// - [function] condition [values|subquery]
// - [arithmetic] condition [field|values|arithmetic|subquery]
// - [subquery] condition [field|values|function|arithmetic]
// Functions are FlatArrayLen and Now. To put flat_array_len() or now() on the left of a field,
// or on the right of values, pass the call as ArithmeticExpression text.
// See IExpression.
//
//	q.WhereExpressions(reindexer.ArithmeticExpression{Expression: "price * 2"}, reindexer.GT, reindexer.Values{Values: []any{100}})
func (q *Query) WhereExpressions(left IExpression, condition int, right IExpression) *Query {
	q.ser.PutVarCUInt(queryExpressions)

	for i, expression := range [...]IExpression{left, right} {
		if expression == nil {
			q.setErr(errQueryNilExpression)
			return q
		}

		switch v := expression.(type) {
		case Field:
			v.Serialize(&q.ser)
		case Values:
			q.ser.PutVarCUInt(expressionTypeValues)
			q.ser.PutVarCUInt(len(v.Values))
			for _, value := range v.Values {
				if err := q.ser.PutValue(reflect.ValueOf(value)); err != nil {
					q.setErr(err)
					return q
				}
			}
		case SubQuery:
			if err := subQueryErr(v.SubQuery); err != nil {
				q.setErr(err)
				return q
			}
			v.Serialize(&q.ser)
		case FlatArrayLen:
			v.Serialize(&q.ser)
		case Now:
			v.Serialize(&q.ser)
		case ArithmeticExpression:
			v.Serialize(&q.ser)
		case *ArithmeticExpression:
			if v == nil {
				q.setErr(errQueryNilExpression)
				return q
			}
			v.Serialize(&q.ser)
		default:
			expression.Serialize(&q.ser)
		}

		if i == 0 {
			q.ser.PutVarCUInt(q.nextOp)
			q.ser.PutVarCUInt(condition)
		}
	}

	q.whereEntriesCount++
	q.nextOp = opAND

	return q
}

// WhereFlatArrayLen - Add where condition to DB query for flat_array_len() function
func (q *Query) WhereFlatArrayLen(index string, condition int, keys ...any) *Query {
	q.WhereExpressions(FlatArrayLen{Field: index}, condition, Values{Values: keys})
	return q
}

// DWithin - Add DWithin condition to DB query
func (q *Query) DWithin(index string, point Point, distance float64) *Query {

	q.ser.PutVarCUInt(queryCondition).PutVString(index).PutVarCUInt(q.nextOp).PutVarCUInt(DWITHIN)
	q.nextOp = opAND
	q.whereEntriesCount++

	q.ser.PutVarCUInt(3)
	q.ser.PutVarCUInt(valueDouble).PutDouble(point[0])
	q.ser.PutVarCUInt(valueDouble).PutDouble(point[1])
	q.ser.PutVarCUInt(valueDouble).PutDouble(distance)
	return q
}

func (q *Query) setAggregate(field string, aggregateType int) *Query {
	q.ser.PutVarCUInt(queryAggregation).PutVarCUInt(aggregateType).PutVarCUInt(1).PutVString(field)
	return q
}
func (q *Query) AggregateSum(field string) *Query { return q.setAggregate(field, AggSum) }
func (q *Query) AggregateAvg(field string) *Query { return q.setAggregate(field, AggAvg) }
func (q *Query) AggregateMin(field string) *Query { return q.setAggregate(field, AggMin) }
func (q *Query) AggregateMax(field string) *Query { return q.setAggregate(field, AggMax) }

type AggregateFacetRequest struct {
	query *Query
}

// fields should not be empty.
func (q *Query) AggregateFacet(fields ...string) *AggregateFacetRequest {
	q.ser.PutVarCUInt(queryAggregation).PutVarCUInt(AggFacet).PutVarCUInt(len(fields))
	for _, f := range fields {
		q.ser.PutVString(f)
	}
	q.aggregateFacet.query = q
	return &q.aggregateFacet
}

func (r *AggregateFacetRequest) setAggregateType(aggregateType int, value int) *AggregateFacetRequest {
	r.query.ser.PutVarCUInt(aggregateType).PutVarCUInt(value)
	return r
}
func (r *AggregateFacetRequest) Limit(limit int) *AggregateFacetRequest {
	return r.setAggregateType(queryAggregationLimit, limit)
}
func (r *AggregateFacetRequest) Offset(offset int) *AggregateFacetRequest {
	return r.setAggregateType(queryAggregationOffset, offset)
}

// Use field 'count' to sort by facet's count value.
func (r *AggregateFacetRequest) Sort(field string, desc bool) *AggregateFacetRequest {
	r.query.ser.PutVarCUInt(queryAggregationSort).PutVString(field)
	if desc {
		r.query.ser.PutVarUInt(1)
	} else {
		r.query.ser.PutVarUInt(0)
	}
	return r
}

// Sort - Apply sort order to returned from query items
// If values argument specified, then items equal to values, if found will be placed in the top positions
// For composite indexes values must be []interface{}, with value of each subindex
// Forced sort is support for the first sorting field only
func (q *Query) Sort(sortIndex string, desc bool, values ...any) *Query {
	q.ser.PutVarCUInt(querySortIndex)
	q.ser.PutVString(sortIndex)
	if desc {
		q.ser.PutVarUInt(1)
	} else {
		q.ser.PutVarUInt(0)
	}

	q.ser.PutVarCUInt(len(values))
	for i := range values {
		if err := q.ser.PutValue(reflect.ValueOf(values[i])); err != nil {
			q.setErr(err)
			return q
		}
	}

	return q
}

// SortStDistance - wrapper for geometry sorting by shortest distance between geometry field and point (ST_Distance)
func (q *Query) SortStPointDistance(field string, p Point, desc bool) *Query {
	var sb strings.Builder
	sb.Grow(256)
	sb.WriteString("ST_Distance(")
	sb.WriteString(field)
	sb.WriteString(",ST_GeomFromText('point(")
	sb.WriteString(strconv.FormatFloat(p[0], 'f', -1, 64))
	sb.WriteRune(' ')
	sb.WriteString(strconv.FormatFloat(p[1], 'f', -1, 64))
	sb.WriteString(")'))")
	return q.Sort(sb.String(), desc)
}

// SortStDistance - wrapper for geometry sorting by the shortest distance between two geometry fields (ST_Distance)
func (q *Query) SortStFieldDistance(field1 string, field2 string, desc bool) *Query {
	var sb strings.Builder
	sb.Grow(256)
	sb.WriteString("ST_Distance(")
	sb.WriteString(field1)
	sb.WriteRune(',')
	sb.WriteString(field2)
	sb.WriteRune(')')
	return q.Sort(sb.String(), desc)
}

// And connects the next condition or group with AND, the default in WHERE clauses.
// OR has higher precedence than AND. See [Query.Or].
func (q *Query) And() *Query {
	q.nextOp = opAND
	return q
}

// Or connects the next condition or group with OR.
//
// In Reindexer WHERE clauses, OR has higher precedence than AND.
// A AND B OR C means A AND (B OR C). To get (A AND B) OR C, group A and B
// with [Query.OpenBracket] and [Query.CloseBracket].
//
// OR short-circuits when the previous condition is true, except for JOIN conditions.
func (q *Query) Or() *Query {
	q.nextOp = opOR
	return q
}

// Not - the next condition will be added with NOT AND.
// Implements short-circuiting:
// if the previous condition fails, the next will not be evaluated.
func (q *Query) Not() *Query {
	q.nextOp = opNOT
	return q
}

// Distinct - Return only items with uniq value of field
func (q *Query) Distinct(distinctFields ...string) *Query {
	l := len(distinctFields)
	q.ser.PutVarCUInt(queryAggregation).PutVarCUInt(AggDistinct).PutVarCUInt(l)
	for i := range l {
		q.ser.PutVString(distinctFields[i])
	}
	return q
}

func (q *Query) reqTotal(accurateMode int, totalNames ...string) *Query {
	q.ser.PutVarCUInt(queryReqTotal)
	q.ser.PutVarCUInt(accurateMode)
	if len(totalNames) != 0 {
		q.totalName = totalNames[0]
	}
	return q
}

// ReqTotal Request total items calculation
func (q *Query) ReqTotal(totalNames ...string) *Query {
	return q.reqTotal(modeAccurateTotal, totalNames...)
}

// CachedTotal Request cached total items calculation
func (q *Query) CachedTotal(totalNames ...string) *Query {
	return q.reqTotal(modeCachedTotal, totalNames...)
}

func (q *Query) setValue(qmode int, value int) *Query {
	if value > cInt32Max {
		value = cInt32Max
	}
	q.ser.PutVarCUInt(qmode).PutVarCUInt(value)
	return q
}

// Limit - Set limit (count) of returned items
func (q *Query) Limit(limitItems int) *Query { return q.setValue(queryLimit, limitItems) }

// Offset - Set start offset of returned items
func (q *Query) Offset(startOffset int) *Query { return q.setValue(queryOffset, startOffset) }

// Debug - Set debug level
func (q *Query) Debug(level int) *Query { return q.setValue(queryDebugLevel, level) }

// Strict - Set query strict mode
func (q *Query) Strict(mode QueryStrictMode) *Query { return q.setValue(queryStrictMode, int(mode)) }

// Explain - Request explain for query
func (q *Query) Explain() *Query {
	q.ser.PutVarCUInt(queryExplain)
	return q
}

// Output fulltex or KNN rank
// Allowed only with fulltext or KNN queries
func (q *Query) WithRank() *Query {
	q.ser.PutVarCUInt(queryWithRank)
	return q
}

// SetContext set interface, which will be passed to Joined interface
func (q *Query) SetContext(ctx any) *Query {
	q.context = ctx
	if q.root != nil {
		q.root.context = ctx
	}

	return q
}

// Exec will execute query, and return slice of items
func (q *Query) Exec() *Iterator {
	return q.ExecCtx(context.Background())
}

// ExecCtx will execute query, and return slice of items
func (q *Query) ExecCtx(ctx context.Context) *Iterator {
	if q.root != nil {
		q = q.root
	}
	if q.closed {
		panic(errQueryExecClosed)
	}
	if q.executed {
		panic(errQueryExecExecuted)
	}
	if q.err != nil {
		err := q.err
		q.close()
		return errIterator(err)
	}

	q.executed = true

	return q.db.execQuery(ctx, q)
}

// ExecToJson will execute query, and return iterator
func (q *Query) ExecToJson(jsonRoots ...string) *JSONIterator {
	return q.ExecToJsonCtx(context.Background(), jsonRoots...)
}

// ExecToJsonCtx will execute query, and return iterator
func (q *Query) ExecToJsonCtx(ctx context.Context, jsonRoots ...string) *JSONIterator {
	if q.root != nil {
		q = q.root
	}
	if q.closed {
		panic(errQueryExecClosed)
	}
	if q.executed {
		panic(errQueryExecExecuted)
	}
	if q.err != nil {
		err := q.err
		q.close()
		return errJSONIterator(err)
	}

	q.executed = true

	jsonRoot := q.Namespace
	if len(jsonRoots) != 0 && len(jsonRoots[0]) != 0 {
		jsonRoot = jsonRoots[0]
	}

	return q.db.execToJsonQuery(ctx, q, jsonRoot)
}

func (q *Query) close() {
	if q.root != nil {
		q = q.root
	}
	if q.closed {
		panic(errors.New("Close call on already closed query"))
	}

	q.closeNestedQueries()
	q.closed = true
	q.tx = nil
	queryPool.Put(q)
}

func (q *Query) closeNestedQueries() {
	for i, jq := range q.joinQueries {
		jq.closeNestedQueries()
		jq.closed = true
		queryPool.Put(jq)
		q.joinQueries[i] = nil
	}

	for i, mq := range q.mergedQueries {
		mq.closeNestedQueries()
		mq.closed = true
		queryPool.Put(mq)
		q.mergedQueries[i] = nil
	}

	for i := range q.joinHandlers {
		q.joinHandlers[i] = nil
	}

	ReleaseJoinsTable(q.joinsTable)
	q.joinsTable = nil
	q.iterator.joinsTable = nil
	q.tx = nil
}

// Delete will execute query, and delete items, matches query
// On success return number of deleted elements
func (q *Query) Delete() (int, error) {
	return q.DeleteCtx(context.Background())
}

// DeleteCtx will execute query, and delete items, matches query
// On success return number of deleted elements
func (q *Query) DeleteCtx(ctx context.Context) (int, error) {
	if q.root != nil {
		q = q.root
	}

	if q.closed {
		panic(errQueryDeleteClosed)
	}
	if q.executed {
		panic(errQueryDeleteExecuted)
	}

	defer q.close()
	if q.err != nil {
		return 0, q.err
	}

	if q.tx != nil {
		return q.db.deleteQueryTx(ctx, q, q.tx)
	}

	return q.db.deleteQuery(ctx, q)
}

var emptyObjectJSON = []byte("{}")

func getValueJSON(value any) ([]byte, error) {
	if value == nil {
		return emptyObjectJSON, nil
	}
	if objectJSON, ok := value.([]byte); ok {
		return objectJSON, nil
	}
	t := reflect.TypeOf(value)
	if t.Kind() == reflect.Struct || t.Kind() == reflect.Map {
		objectJSON, err := json.Marshal(value)
		if err != nil {
			return nil, err
		}
		return objectJSON, nil
	}
	return nil, errors.New("SetObject doesn't support this type of objects: " + t.Kind().String())
}

// SetObject adds update of object field request for update query
func (q *Query) SetObject(field string, values any) *Query {
	switch v := values.(type) {
	case nil:
		return q.putSetObjectBytes(field, emptyObjectJSON)
	case []byte:
		return q.putSetObjectBytes(field, v)
	case [][]byte:
		return q.putSetObjectBytesArray(field, v)
	}

	size := 1
	isArray := false
	t := reflect.TypeOf(values)
	v := reflect.ValueOf(values)
	if t != reflect.TypeFor[[]byte]() && (t.Kind() == reflect.Array || t.Kind() == reflect.Slice) {
		size = v.Len()
		isArray = true
	}
	var jsonValue []byte
	var jsonValues [][]byte
	if isArray {
		jsonValues = make([][]byte, size)
		for i := range size {
			var err error
			jsonValues[i], err = getValueJSON(v.Index(i).Interface())
			if err != nil {
				q.setErr(err)
				return q
			}
		}
	} else if size > 0 {
		var err error
		jsonValue, err = getValueJSON(values)
		if err != nil {
			q.setErr(err)
			return q
		}
	}
	q.putSetObjectHeader(field, size, isArray)
	for i := range size {
		// function/value flag
		q.ser.PutVarUInt(0)
		q.ser.PutVarCUInt(valueString)
		if isArray {
			q.ser.PutVBytes(jsonValues[i])
		} else {
			q.ser.PutVBytes(jsonValue)
		}
	}

	return q
}

func (q *Query) putSetObjectHeader(field string, size int, isArray bool) {
	q.ser.PutVarCUInt(queryUpdateObject)
	q.ser.PutVString(field)

	// values count
	q.ser.PutVarCUInt(size)
	// is array flag
	if isArray {
		q.ser.PutVarCUInt(1)
	} else {
		q.ser.PutVarCUInt(0)
	}
}

func (q *Query) putSetObjectBytes(field string, value []byte) *Query {
	q.putSetObjectHeader(field, 1, false)
	q.ser.PutVarUInt(0)
	q.ser.PutVarCUInt(valueString)
	q.ser.PutVBytes(value)
	return q
}

func (q *Query) putSetObjectBytesArray(field string, values [][]byte) *Query {
	q.putSetObjectHeader(field, len(values), true)
	for _, value := range values {
		q.ser.PutVarUInt(0)
		q.ser.PutVarCUInt(valueString)
		q.ser.PutVBytes(value)
	}
	return q
}

// Set adds update field request for update query.
// An ArithmeticExpression value is set as an expression, the same as SetExpression(field, value.Expression).
func (q *Query) Set(field string, values any) *Query {
	switch v := values.(type) {
	case ArithmeticExpression:
		return q.SetExpression(field, v.Expression)
	case *ArithmeticExpression:
		if v == nil {
			q.setErr(errQueryNilExpression)
			return q
		}
		return q.SetExpression(field, v.Expression)
	case int:
		q.putSetHeader(field, queryUpdateField, false)
		q.ser.PutVarCUInt(1).PutVarUInt(0)
		q.putIntValue(v)
		return q
	case int32:
		q.putSetHeader(field, queryUpdateField, false)
		q.ser.PutVarCUInt(1).PutVarUInt(0)
		q.ser.PutVarCUInt(valueInt).PutVarInt(int64(v))
		return q
	case int64:
		q.putSetHeader(field, queryUpdateField, false)
		q.ser.PutVarCUInt(1).PutVarUInt(0)
		q.ser.PutVarCUInt(valueInt64).PutVarInt(v)
		return q
	case string:
		q.putSetHeader(field, queryUpdateField, false)
		q.ser.PutVarCUInt(1).PutVarUInt(0)
		q.ser.PutVarCUInt(valueString).PutVString(v)
		return q
	case bool:
		q.putSetHeader(field, queryUpdateField, false)
		q.ser.PutVarCUInt(1).PutVarUInt(0)
		q.putBoolValue(v)
		return q
	case float32:
		q.putSetHeader(field, queryUpdateField, false)
		q.ser.PutVarCUInt(1).PutVarUInt(0)
		q.ser.PutVarCUInt(valueDouble).PutDouble(float64(v))
		return q
	case float64:
		q.putSetHeader(field, queryUpdateField, false)
		q.ser.PutVarCUInt(1).PutVarUInt(0)
		q.ser.PutVarCUInt(valueDouble).PutDouble(v)
		return q
	case []int:
		q.putSetHeader(field, setCmdForLen(len(v)), true)
		q.ser.PutVarCUInt(len(v))
		for _, value := range v {
			q.ser.PutVarUInt(0)
			q.putIntValue(value)
		}
		return q
	case []int32:
		q.putSetHeader(field, setCmdForLen(len(v)), true)
		q.ser.PutVarCUInt(len(v))
		for _, value := range v {
			q.ser.PutVarUInt(0)
			q.ser.PutVarCUInt(valueInt).PutVarInt(int64(value))
		}
		return q
	case []int64:
		q.putSetHeader(field, setCmdForLen(len(v)), true)
		q.ser.PutVarCUInt(len(v))
		for _, value := range v {
			q.ser.PutVarUInt(0)
			q.ser.PutVarCUInt(valueInt64).PutVarInt(value)
		}
		return q
	case []string:
		q.putSetHeader(field, setCmdForLen(len(v)), true)
		q.ser.PutVarCUInt(len(v))
		for _, value := range v {
			q.ser.PutVarUInt(0)
			q.ser.PutVarCUInt(valueString).PutVString(value)
		}
		return q
	case []bool:
		q.putSetHeader(field, setCmdForLen(len(v)), true)
		q.ser.PutVarCUInt(len(v))
		for _, value := range v {
			q.ser.PutVarUInt(0)
			q.putBoolValue(value)
		}
		return q
	case []float32:
		q.putSetHeader(field, setCmdForLen(len(v)), true)
		q.ser.PutVarCUInt(len(v))
		for _, value := range v {
			q.ser.PutVarUInt(0)
			q.ser.PutVarCUInt(valueDouble).PutDouble(float64(value))
		}
		return q
	case []float64:
		q.putSetHeader(field, setCmdForLen(len(v)), true)
		q.ser.PutVarCUInt(len(v))
		for _, value := range v {
			q.ser.PutVarUInt(0)
			q.ser.PutVarCUInt(valueDouble).PutDouble(value)
		}
		return q
	}

	if values == nil {
		q.putSetHeader(field, queryUpdateField, false)
		q.ser.PutVarUInt(0) // size
		return q
	}

	t := reflect.TypeOf(values)
	if t.Kind() == reflect.Struct || t.Kind() == reflect.Map {
		return q.SetObject(field, values)
	}
	if (t.Kind() == reflect.Slice || t.Kind() == reflect.Array) && t.Elem().Kind() == reflect.Struct {
		return q.SetObject(field, values)
	}
	v := reflect.ValueOf(values)

	cmd := queryUpdateField
	if (t.Kind() == reflect.Slice || t.Kind() == reflect.Array) && v.Len() <= 1 {
		// If field is slice, with size eq 0 or 1, then old
		// queryUpdateField command cant encode it properly
		cmd = queryUpdateFieldV2
	}

	q.ser.PutVarCUInt(cmd)
	q.ser.PutVString(field)

	if t.Kind() == reflect.Slice || t.Kind() == reflect.Array {
		if cmd == queryUpdateFieldV2 {
			q.ser.PutVarUInt(1) // is array
		}
		q.ser.PutVarCUInt(v.Len())
		for i := range v.Len() {
			// function/value flag
			q.ser.PutVarUInt(0)
			if err := q.ser.PutValue(v.Index(i)); err != nil {
				q.setErr(err)
				return q
			}
		}
	} else {
		if cmd == queryUpdateFieldV2 {
			q.ser.PutVarUInt(0) // is array
		}
		q.ser.PutVarCUInt(1) // size
		// function/value flag
		q.ser.PutVarUInt(0)
		if err := q.ser.PutValue(v); err != nil {
			q.setErr(err)
			return q
		}
	}
	return q
}

func setCmdForLen(l int) int {
	if l <= 1 {
		return queryUpdateFieldV2
	}
	return queryUpdateField
}

func (q *Query) putSetHeader(field string, cmd int, isArray bool) {
	q.ser.PutVarCUInt(cmd)
	q.ser.PutVString(field)
	if cmd == queryUpdateFieldV2 {
		if isArray {
			q.ser.PutVarUInt(1)
		} else {
			q.ser.PutVarUInt(0)
		}
	}
}

// Drop removes field from item within Update statement
func (q *Query) Drop(field string) *Query {
	q.ser.PutVarCUInt(queryDropField)
	q.ser.PutVString(field)
	return q
}

// SetExpression updates indexed field by arithmetical expression
func (q *Query) SetExpression(field string, value string) *Query {
	q.ser.PutVarCUInt(queryUpdateField)
	q.ser.PutVString(field)

	q.ser.PutVarCUInt(1) // size
	q.ser.PutVarUInt(1)  // is expression
	if err := q.ser.PutValue(reflect.ValueOf(value)); err != nil {
		q.setErr(err)
	}

	return q
}

// Update will execute query and update fields in items that match this query
// On success, it returns number of updated elements
func (q *Query) Update() *Iterator {
	return q.UpdateCtx(context.Background())
}

// UpdateCtx will execute query and update fields in items that match this query
// On success, it returns number of updated elements
func (q *Query) UpdateCtx(ctx context.Context) *Iterator {
	if q.root != nil {
		q = q.root
	}
	if q.closed {
		panic(errQueryUpdateClosed)
	}
	if q.executed {
		panic(errQueryUpdateExecuted)
	}
	if q.err != nil {
		err := q.err
		q.close()
		return errIterator(err)
	}

	q.executed = true

	if q.tx != nil {
		return q.db.updateQueryTx(ctx, q, q.tx)
	}

	return q.db.updateQuery(ctx, q)
}

// MustExec will execute query and return iterator. Generates panic on error
func (q *Query) MustExec() *Iterator {
	return q.MustExecCtx(context.Background())
}

// MustExecCtx will execute query and return iterator. Generates panic on error
func (q *Query) MustExecCtx(ctx context.Context) *Iterator {
	it := q.ExecCtx(ctx)
	if it.err != nil {
		panic(it.err)
	}
	return it
}

// Get will execute query and return 1 st item. Generates panic on error
func (q *Query) Get() (item any, found bool) {
	return q.GetCtx(context.Background())
}

// GetCtx will execute query and return first item. Generates panic on error
func (q *Query) GetCtx(ctx context.Context) (item any, found bool) {
	item, found, err := q.GetErrCtx(ctx)
	if err != nil {
		panic(err)
	}
	return item, found
}

// GetErr will execute query and return first item or error.
func (q *Query) GetErr() (item any, found bool, err error) {
	return q.GetErrCtx(context.Background())
}

// GetErrCtx will execute query and return first item or error.
func (q *Query) GetErrCtx(ctx context.Context) (item any, found bool, err error) {
	if q.root != nil {
		q = q.root
	}
	iter := q.Limit(1).ExecCtx(ctx)
	defer iter.Close()
	if err := iter.Error(); err != nil {
		return nil, false, err
	}
	if !iter.Next() {
		return nil, false, iter.Error()
	}
	return iter.Object(), true, nil
}

// GetJson will execute query, and return 1 st item. Generates panic on error
func (q *Query) GetJson() (json []byte, found bool) {
	return q.GetJsonCtx(context.Background())
}

// GetJsonCtx will execute query, and return first item. Generates panic on error
func (q *Query) GetJsonCtx(ctx context.Context) (json []byte, found bool) {
	json, found, err := q.GetJsonErrCtx(ctx)
	if err != nil {
		panic(err)
	}
	return json, found
}

// GetJsonErr will execute query, and return first item as json or error.
func (q *Query) GetJsonErr() (json []byte, found bool, err error) {
	return q.GetJsonErrCtx(context.Background())
}

// GetJsonErrCtx will execute query, and return first item as json or error.
func (q *Query) GetJsonErrCtx(ctx context.Context) (json []byte, found bool, err error) {
	if q.root != nil {
		q = q.root
	}
	it := q.Limit(1).ExecToJsonCtx(ctx)
	defer it.Close()
	if it.Error() != nil {
		return nil, false, it.Error()
	}
	if !it.Next() {
		return nil, false, it.Error()
	}

	return it.JSON(), true, nil
}

// Join joins 2 queries
func (q *Query) join(q2 *Query, field string, joinType int) *Query {
	if q.root != nil {
		q = q.root
	}
	if q2 == nil {
		q.setErr(errQueryJoinNil)
		return q
	}
	if q2.root != nil {
		q.setErr(errQueryJoinAlreadyJoined)
		return q
	}
	q.setErr(q2.err)
	if joinType != leftJoin {
		q.ser.PutVarCUInt(queryJoinCondition)
		q.ser.PutVarCUInt(joinType)
		q.ser.PutVarCUInt(len(q.joinQueries)) // index of join query
	}
	q2.joinType = joinType
	q2.root = q
	q.joinQueries = append(q.joinQueries, q2)
	q.joinToFields = append(q.joinToFields, field)
	q.joinHandlers = append(q.joinHandlers, nil)
	return q2
}

// InnerJoin joins 2 queries
// Items from the 1-st query are filtered by and expanded with the data from the 2-nd query
//
// `field` parameter serves as unique identifier for the join between `q` and `q2`
// One of the conditions below must hold for `field` parameter in order for InnerJoin to work:
// - namespace of `q2` contains `field` as one of its fields marked as `joined`
// - `q` has a join handler (registered via `q.JoinHandler(...)` call) with the same `field` value
func (q *Query) InnerJoin(q2 *Query, field string) *Query {

	q.whereEntriesCount++
	if q.nextOp == opOR {
		q.nextOp = opAND
		return q.join(q2, field, orInnerJoin)
	}

	return q.join(q2, field, innerJoin)
}

// Join is an alias for LeftJoin
func (q *Query) Join(q2 *Query, field string) *Query {
	return q.join(q2, field, leftJoin)
}

// LeftJoin joins 2 queries
// Items from the 1-st query are expanded with the data from the 2-nd query
//
// `field` parameter serves as unique identifier for the join between `q` and `q2`
// One of the conditions below must hold for `field` parameter in order for LeftJoin to work:
// - namespace of `q2` contains `field` as one of its fields marked as `joined`
// - `q` has a join handler (registered via `q.JoinHandler(...)` call) with the same `field` value
func (q *Query) LeftJoin(q2 *Query, field string) *Query {
	return q.join(q2, field, leftJoin)
}

// JoinHandler registers join handler that will be called when join, registered on `field` value, finds a match
// Handler will be always set to the main query
func (q *Query) JoinHandler(field string, handler JoinHandler) *Query {
	if q.root != nil {
		// Joined queries can not have JoinHandlers themselves. Routing this call to the root query if current query is joined
		if slices.Contains(q.root.joinQueries, q) {
			q.root.JoinHandler(field, handler)
			return q
		}
	}
	index := -1
	for i := range q.joinToFields {
		if strings.EqualFold(q.joinToFields[i], field) {
			index = i
		}
	}
	if index != -1 {
		q.joinHandlers[index] = handler
	}
	return q
}

// Merge 2 queries
func (q *Query) Merge(q2 *Query) *Query {
	if q.root != nil {
		q = q.root
	}
	if q2 == nil {
		q.setErr(errQueryMergeNil)
		return q
	}
	if q2.root != nil {
		q2 = q2.root
	}
	q.setErr(q2.err)
	q2.root = q
	q.mergedQueries = append(q.mergedQueries, q2)
	return q
}

// On specifies join condition
//
// `index` parameter specifies which field from `q` namespace should be used during join
// `condition` parameter specifies how `q` will be joined with the latest join query issued on `q` (e.g. `EQ`/`GT`/`SET`/...)
// `joinIndex` parameter specifies which field from namespace for the latest join query issued on `q` should be used during join
func (q *Query) On(index string, condition int, joinIndex string) *Query {
	if q.closed {
		panic(errQueryOnClosed)
	}
	if q.root == nil {
		q.setErr(errQueryOnRoot)
		return q
	}
	q.ser.PutVarCUInt(queryJoinOn)
	q.ser.PutVarCUInt(q.nextOp)
	q.ser.PutVarCUInt(condition)
	q.ser.PutVString(index)
	q.ser.PutVString(joinIndex)
	q.nextOp = opAND

	return q
}

func (q *Query) addFields(itemType int, fields ...string) *Query {
	for _, field := range fields {
		q.ser.PutVarCUInt(itemType).PutVString(field)
	}
	return q
}

// Select add filter to  fields of result's objects
// The `fields` should be specified in the same case as the jsonpaths corresponding to them.
// Non-existent `fields` and `fields` in the wrong case are ignored.
// If there are no `fields` in this list that meet these conditions, then the filter works as "*".
func (q *Query) Select(fields ...string) *Query {
	return q.addFields(querySelectFilter, fields...)
}

func (q *Query) SelectAllFields() *Query {
	return q.addFields(querySelectFilter, "*", "vectors()")
}

// FetchCount sets the number of items that will be fetched by one operation
// When n <= 0 query will fetch all results in one operation
func (q *Query) FetchCount(n int) *Query {
	q.fetchCount = n
	return q
}

// Functions add optional select functions (e.g highlight or snippet ) to fields of result's objects
func (q *Query) Functions(fields ...string) *Query {
	return q.addFields(querySelectFunction, fields...)
}

// Adds equal position fields to arrays
func (q *Query) EqualPosition(fields ...string) *Query {
	q.ser.PutVarCUInt(queryEqualPosition)
	if len(q.openedBrackets) == 0 {
		q.ser.PutVarCUInt(0)
	} else {
		q.ser.PutVarCUInt(q.openedBrackets[len(q.openedBrackets)-1] + 1)
	}
	q.ser.PutVarCUInt(len(fields))
	for _, field := range fields {
		q.ser.PutVString(field)
	}
	return q
}
