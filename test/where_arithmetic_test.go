package reindexer

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/restream/reindexer/v5"
	"github.com/stretchr/testify/require"
)

type TestItemArithmeticOther struct {
	ID    int `json:"id" reindex:"id,,pk"`
	Price int `json:"price" reindex:"price"`
}

type TestItemArithmetic struct {
	ID       int                        `json:"id" reindex:"id,,pk"`
	Price    int                        `json:"price" reindex:"price"`
	Discount int                        `json:"discount"`
	Rate     float64                    `json:"rate" reindex:"rate,tree"`
	Year     int64                      `json:"year" reindex:"year,tree"`
	Tags     []int                      `json:"tags" reindex:"tags"`
	Updated  int64                      `json:"updated"`
	Dashed   int                        `json:"a-b"`
	Name     string                     `json:"name" reindex:"name"`
	Joined   []*TestItemArithmeticOther `reindex:"joined,,joined"`
}

type TestItemArithmeticNullable struct {
	ID     int  `json:"id" reindex:"id,,pk"`
	Sparse *int `json:"sparse,omitempty" reindex:"sparse,hash,sparse"`
	Value  *int `json:"value"`
}

const (
	testSetArithmeticErrorsNs     = "test_set_arithmetic_errors"
	testWhereArithmeticNullableNs = "test_where_arithmetic_nullable"
	testWhereArithmeticNs         = "test_where_arithmetic"
	testWhereArithmeticOtherNs    = "test_where_arithmetic_other"
	testWhereArithmeticModifyNs   = "test_where_arithmetic_modify"
	testWhereArithmeticErrorsNs   = "test_where_arithmetic_errors"
	testWhereFunctionOperandsNs   = "test_where_function_operands"
)

func init() {
	tnamespaces[testSetArithmeticErrorsNs] = TestItemArithmetic{}
	tnamespaces[testWhereArithmeticNullableNs] = TestItemArithmeticNullable{}
	tnamespaces[testWhereArithmeticNs] = TestItemArithmetic{}
	tnamespaces[testWhereArithmeticOtherNs] = TestItemArithmeticOther{}
	tnamespaces[testWhereArithmeticModifyNs] = TestItemArithmetic{}
	tnamespaces[testWhereArithmeticErrorsNs] = TestItemArithmetic{}
	tnamespaces[testWhereFunctionOperandsNs] = TestItemArithmetic{}
}

func newTestItemArithmetic(i int, now int64) TestItemArithmetic {
	tags := make([]int, 0, i%5)
	for j := 0; j < i%5; j++ {
		tags = append(tags, i+j)
	}
	return TestItemArithmetic{
		ID:       i,
		Price:    (i * 7) % 50,
		Discount: i % 7,
		Rate:     float64(i%10) / 4,
		Year:     int64(2000 + i%30),
		Tags:     tags,
		Updated:  now - int64(i)*100,
		Dashed:   i % 3,
		Name:     fmt.Sprintf("name_%d", i),
	}
}

func fillWhereArithmeticNs(t *testing.T, ns string, count int) []TestItemArithmetic {
	now := time.Now().Unix()
	tx := newTestTx(DB, ns)
	for i := 0; i < count; i++ {
		require.NoError(t, tx.Upsert(newTestItemArithmetic(i, now)))
	}
	tx.MustCommit()
	return fetchWhereArithmeticItems(t, ns)
}

// Items are read back from the namespace, so they are compared in the same form as the query results
func fetchWhereArithmeticItems(t *testing.T, ns string) []TestItemArithmetic {
	all, err := DBD.Query(ns).Sort("id", false).MustExec().FetchAll()
	require.NoError(t, err)
	items := make([]TestItemArithmetic, 0, len(all))
	for _, item := range all {
		items = append(items, *item.(*TestItemArithmetic))
	}
	return items
}

func filterWhereArithmeticItems(items []TestItemArithmetic, filter func(it TestItemArithmetic) bool) []TestItemArithmetic {
	res := make([]TestItemArithmetic, 0, len(items))
	for _, it := range items {
		if filter(it) {
			res = append(res, it)
		}
	}
	return res
}

func whereArithmeticIDs(items []TestItemArithmetic) []int {
	ids := make([]int, 0, len(items))
	for _, it := range items {
		ids = append(ids, it.ID)
	}
	return ids
}

func TestWhereArithmeticExpressions(t *testing.T) {
	t.Parallel()

	const ns = testWhereArithmeticNs
	const nsOther = testWhereArithmeticOtherNs

	items := fillWhereArithmeticNs(t, ns, 100)
	tx := newTestTx(DB, nsOther)
	for i := 0; i < 10; i++ {
		require.NoError(t, tx.Upsert(TestItemArithmeticOther{ID: i, Price: i * 5}))
	}
	tx.MustCommit()

	type arithmeticExpr = reindexer.ArithmeticExpression
	values := func(v ...any) reindexer.Values { return reindexer.Values{Values: v} }
	field := func(name string) reindexer.Field { return reindexer.Field{Name: name} }
	subQuery := func(q *reindexer.Query) reindexer.SubQuery { return reindexer.SubQuery{SubQuery: q} }
	nowSec := func() int64 { return time.Now().Unix() }

	testCases := []struct {
		name   string
		query  func() *reindexer.Query
		where  string // the same condition in SQL
		filter func(it TestItemArithmetic) bool
	}{
		{
			name: "expression vs value",
			query: func() *reindexer.Query {
				return DBD.Query(ns).WhereExpressions(arithmeticExpr{Expression: "price * 2"}, reindexer.GT, values(60))
			},
			where:  "price * 2 > 60",
			filter: func(it TestItemArithmetic) bool { return it.Price*2 > 60 },
		},
		{
			name: "expression without spaces",
			query: func() *reindexer.Query {
				return DBD.Query(ns).WhereExpressions(arithmeticExpr{Expression: "price*2"}, reindexer.GT, values(60))
			},
			where:  "price*2 > 60",
			filter: func(it TestItemArithmetic) bool { return it.Price*2 > 60 },
		},
		{
			name: "non-indexed field, brackets and division",
			query: func() *reindexer.Query {
				return DBD.Query(ns).WhereExpressions(arithmeticExpr{Expression: "(price - discount) / 4"}, reindexer.GT, values(5))
			},
			where:  "(price - discount) / 4 > 5",
			filter: func(it TestItemArithmetic) bool { return float64(it.Price-it.Discount)/4 > 5 },
		},
		{
			name: "double field",
			query: func() *reindexer.Query {
				return DBD.Query(ns).WhereExpressions(arithmeticExpr{Expression: "rate * 4 + year"}, reindexer.LT, values(2015))
			},
			where:  "rate * 4 + year < 2015",
			filter: func(it TestItemArithmetic) bool { return it.Rate*4+float64(it.Year) < 2015 },
		},
		{
			name: "double value",
			query: func() *reindexer.Query {
				return DBD.Query(ns).WhereExpressions(arithmeticExpr{Expression: "price + discount"}, reindexer.GE, values(30.5))
			},
			where:  "price + discount >= 30.5",
			filter: func(it TestItemArithmetic) bool { return float64(it.Price+it.Discount) >= 30.5 },
		},
		{
			name: "unary minus",
			query: func() *reindexer.Query {
				return DBD.Query(ns).WhereExpressions(arithmeticExpr{Expression: "-price + 40"}, reindexer.GT, values(0))
			},
			where:  "-price + 40 > 0",
			filter: func(it TestItemArithmetic) bool { return -it.Price+40 > 0 },
		},
		{
			name: "field vs expression",
			query: func() *reindexer.Query {
				return DBD.Query(ns).WhereExpressions(field("year"), reindexer.GT, arithmeticExpr{Expression: "price + 1990"})
			},
			where:  "year > price + 1990",
			filter: func(it TestItemArithmetic) bool { return it.Year > int64(it.Price+1990) },
		},
		{
			name: "expression vs field",
			query: func() *reindexer.Query {
				return DBD.Query(ns).WhereExpressions(arithmeticExpr{Expression: "price + discount"}, reindexer.LE, field("id"))
			},
			where:  "price + discount <= id",
			filter: func(it TestItemArithmetic) bool { return it.Price+it.Discount <= it.ID },
		},
		{
			name: "expression vs expression",
			query: func() *reindexer.Query {
				return DBD.Query(ns).WhereExpressions(arithmeticExpr{Expression: "price * 2"}, reindexer.GT,
					arithmeticExpr{Expression: "year - 1970"})
			},
			where:  "price * 2 > year - 1970",
			filter: func(it TestItemArithmetic) bool { return int64(it.Price*2) > it.Year-1970 },
		},
		{
			name: "value vs expression",
			query: func() *reindexer.Query {
				return DBD.Query(ns).WhereExpressions(values(50), reindexer.LT, arithmeticExpr{Expression: "price * 2"})
			},
			where:  "50 < price * 2",
			filter: func(it TestItemArithmetic) bool { return 50 < it.Price*2 },
		},
		{
			name: "expression IN values",
			query: func() *reindexer.Query {
				return DBD.Query(ns).WhereExpressions(arithmeticExpr{Expression: "discount * 2"}, reindexer.SET, values(0, 4, 8))
			},
			where:  "discount * 2 IN (0, 4, 8)",
			filter: func(it TestItemArithmetic) bool { return slices.Contains([]int{0, 4, 8}, it.Discount*2) },
		},
		{
			name: "expression vs list of values",
			query: func() *reindexer.Query {
				return DBD.Query(ns).WhereExpressions(arithmeticExpr{Expression: "price * 2"}, reindexer.LT, values(10, 20))
			},
			where:  "price * 2 < (10, 20)",
			filter: func(it TestItemArithmetic) bool { return it.Price*2 < 20 },
		},
		{
			name: "expression RANGE values",
			query: func() *reindexer.Query {
				return DBD.Query(ns).WhereExpressions(arithmeticExpr{Expression: "price - discount"}, reindexer.RANGE, values(10, 20))
			},
			where:  "price - discount RANGE (10, 20)",
			filter: func(it TestItemArithmetic) bool { return it.Price-it.Discount >= 10 && it.Price-it.Discount <= 20 },
		},
		{
			name: "values ALLSET field",
			query: func() *reindexer.Query {
				return DBD.Query(ns).WhereExpressions(values(10, 11, 12, 13), reindexer.ALLSET, field("tags"))
			},
			where: "(10, 11, 12, 13) ALLSET tags",
			filter: func(it TestItemArithmetic) bool {
				return len(it.Tags) > 0 && !slices.ContainsFunc(it.Tags, func(tag int) bool { return tag < 10 || tag > 13 })
			},
		},
		{
			name: "values ALLSET expression",
			query: func() *reindexer.Query {
				return DBD.Query(ns).WhereExpressions(values(1, 2), reindexer.ALLSET, arithmeticExpr{Expression: "flat_array_len(tags)"})
			},
			where:  "(1, 2) ALLSET flat_array_len(tags)",
			filter: func(it TestItemArithmetic) bool { return len(it.Tags) == 1 || len(it.Tags) == 2 },
		},
		{
			name: "flat_array_len() in expression",
			query: func() *reindexer.Query {
				return DBD.Query(ns).WhereExpressions(arithmeticExpr{Expression: "flat_array_len(tags) + 1"}, reindexer.EQ, values(3))
			},
			where:  "flat_array_len(tags) + 1 = 3",
			filter: func(it TestItemArithmetic) bool { return len(it.Tags)+1 == 3 },
		},
		{
			name: "flat_array_len() vs field",
			query: func() *reindexer.Query {
				return DBD.Query(ns).WhereExpressions(arithmeticExpr{Expression: "flat_array_len(tags)"}, reindexer.LT, field("discount"))
			},
			where:  "flat_array_len(tags) < discount",
			filter: func(it TestItemArithmetic) bool { return len(it.Tags) < it.Discount },
		},
		{
			name: "value vs flat_array_len()",
			query: func() *reindexer.Query {
				return DBD.Query(ns).WhereExpressions(values(2), reindexer.GE, arithmeticExpr{Expression: "flat_array_len(tags)"})
			},
			where:  "2 >= flat_array_len(tags)",
			filter: func(it TestItemArithmetic) bool { return 2 >= len(it.Tags) },
		},
		{
			name: "now() in expression",
			query: func() *reindexer.Query {
				return DBD.Query(ns).WhereExpressions(arithmeticExpr{Expression: "now() - updated"}, reindexer.LT, values(3050))
			},
			where:  "now() - updated < 3050",
			filter: func(it TestItemArithmetic) bool { return nowSec()-it.Updated < 3050 },
		},
		{
			name: "now(msec) in expression",
			query: func() *reindexer.Query {
				return DBD.Query(ns).WhereExpressions(field("updated"), reindexer.GT, arithmeticExpr{Expression: "now(msec) / 1000 - 2050"})
			},
			where:  "updated > now(msec) / 1000 - 2050",
			filter: func(it TestItemArithmetic) bool { return it.Updated > nowSec()-2050 },
		},
		{
			name: "quoted name",
			query: func() *reindexer.Query {
				return DBD.Query(ns).WhereExpressions(arithmeticExpr{Expression: `"a-b" * 2`}, reindexer.EQ, values(2))
			},
			where:  `"a-b" * 2 = 2`,
			filter: func(it TestItemArithmetic) bool { return it.Dashed*2 == 2 },
		},
		{
			name: "expression vs subquery with aggregation",
			query: func() *reindexer.Query {
				return DBD.Query(ns).WhereExpressions(arithmeticExpr{Expression: "price * 2"}, reindexer.GT,
					subQuery(DBD.Query(nsOther).AggregateMax("price")))
			},
			where:  "price * 2 > (SELECT max(price) FROM " + nsOther + ")",
			filter: func(it TestItemArithmetic) bool { return it.Price*2 > 45 },
		},
		{
			name: "subquery vs expression",
			query: func() *reindexer.Query {
				return DBD.Query(ns).WhereExpressions(subQuery(DBD.Query(nsOther).Select("price").WhereInt("id", reindexer.EQ, 3)),
					reindexer.LT, arithmeticExpr{Expression: "price + discount"})
			},
			where:  "(SELECT price FROM " + nsOther + " WHERE id = 3) < price + discount",
			filter: func(it TestItemArithmetic) bool { return 15 < it.Price+it.Discount },
		},
		{
			name: "expression IN subquery",
			query: func() *reindexer.Query {
				return DBD.Query(ns).WhereExpressions(arithmeticExpr{Expression: "price * 2"}, reindexer.SET,
					subQuery(DBD.Query(nsOther).Select("price")))
			},
			where:  "price * 2 IN (SELECT price FROM " + nsOther + ")",
			filter: func(it TestItemArithmetic) bool { return it.Price*2%5 == 0 && it.Price*2 <= 45 },
		},
		{
			name: "expression RANGE subquery",
			query: func() *reindexer.Query {
				return DBD.Query(ns).WhereExpressions(arithmeticExpr{Expression: "price - discount"}, reindexer.RANGE,
					subQuery(DBD.Query(nsOther).Select("price").WhereInt("id", reindexer.SET, 2, 4).Sort("price", false)))
			},
			where:  "price - discount RANGE (SELECT price FROM " + nsOther + " WHERE id IN (2, 4) ORDER BY price)",
			filter: func(it TestItemArithmetic) bool { return it.Price-it.Discount >= 10 && it.Price-it.Discount <= 20 },
		},
		{
			name: "brackets, OR and NOT",
			query: func() *reindexer.Query {
				return DBD.Query(ns).
					OpenBracket().
					WhereExpressions(arithmeticExpr{Expression: "price * 2"}, reindexer.GT, values(80)).
					Or().
					WhereExpressions(arithmeticExpr{Expression: "discount * 3"}, reindexer.EQ, values(18)).
					CloseBracket().
					Not().
					WhereExpressions(arithmeticExpr{Expression: "year - 2000"}, reindexer.LT, values(5))
			},
			where: "(price * 2 > 80 OR discount * 3 = 18) AND NOT year - 2000 < 5",
			filter: func(it TestItemArithmetic) bool {
				return (it.Price*2 > 80 || it.Discount*3 == 18) && !(it.Year-2000 < 5)
			},
		},
		{
			name: "mixed with regular conditions",
			query: func() *reindexer.Query {
				return DBD.Query(ns).
					WhereInt("id", reindexer.LT, 20).
					Or().
					WhereExpressions(arithmeticExpr{Expression: "price + discount"}, reindexer.GT, values(50)).
					WhereExpressions(field("rate"), reindexer.LT, arithmeticExpr{Expression: "discount / 2"})
			},
			where: "id < 20 OR price + discount > 50 AND rate < discount / 2",
			filter: func(it TestItemArithmetic) bool {
				return (it.ID < 20 || it.Price+it.Discount > 50) && it.Rate < float64(it.Discount)/2
			},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			expected := filterWhereArithmeticItems(items, tc.filter)
			require.NotEmpty(t, expected, "the case has to select something")
			require.Less(t, len(expected), len(items), "the case has to filter something out")

			checkResultItems(t, tc.query().Sort("id", false).MustExec(), expected)

			sql := "SELECT * FROM " + ns + " WHERE " + tc.where + " ORDER BY id"
			checkResultItems(t, DBD.ExecSQL(sql), expected)
		})
	}

	t.Run("count and aggregations", func(t *testing.T) {
		expected := filterWhereArithmeticItems(items, func(it TestItemArithmetic) bool { return it.Price*2 > 60 })
		it := DBD.Query(ns).WhereExpressions(arithmeticExpr{Expression: "price * 2"}, reindexer.GT, values(60)).
			ReqTotal().AggregateMax("price").MustExec()
		defer it.Close()
		require.NoError(t, it.Error())
		require.Equal(t, len(expected), it.TotalCount())
		aggs := it.AggResults()
		idx := slices.IndexFunc(aggs, func(agg reindexer.AggregationResult) bool { return agg.Type == "max" })
		require.GreaterOrEqual(t, idx, 0, "no max aggregation in %v", aggs)
		require.NotNil(t, aggs[idx].Value)
		require.Equal(t, 49.0, *aggs[idx].Value)
	})

	t.Run("inner join with expressions", func(t *testing.T) {
		expected := filterWhereArithmeticItems(items, func(it TestItemArithmetic) bool {
			// other.price * 2 >= 40 holds for other.id >= 4
			return it.ID >= 4 && it.ID < 10 && it.Price+it.Discount > 20
		})
		require.NotEmpty(t, expected)
		// Repeated to cover the join cache
		for i := 0; i < 3; i++ {
			joined := DBD.Query(nsOther).WhereExpressions(arithmeticExpr{Expression: "price * 2"}, reindexer.GE, values(40))
			it := DBD.Query(ns).
				WhereExpressions(arithmeticExpr{Expression: "price + discount"}, reindexer.GT, values(20)).
				InnerJoin(joined, "joined").On("id", reindexer.EQ, "id").
				Sort("id", false).
				MustExec()
			res, err := it.FetchAll()
			require.NoError(t, err)
			ids := make([]int, 0, len(res))
			for _, r := range res {
				item := r.(*TestItemArithmetic)
				ids = append(ids, item.ID)
				require.Len(t, item.Joined, 1)
				require.Equal(t, item.ID, item.Joined[0].ID)
			}
			require.Equal(t, whereArithmeticIDs(expected), ids)
		}
	})

	t.Run("expression in subquery", func(t *testing.T) {
		// other.price * 3 > 100 holds for other.id >= 7
		expected := filterWhereArithmeticItems(items, func(it TestItemArithmetic) bool { return it.ID >= 7 && it.ID < 10 })
		sub := DBD.Query(nsOther).Select("id").WhereExpressions(arithmeticExpr{Expression: "price * 3"}, reindexer.GT, values(100))
		it := DBD.Query(ns).Where("id", reindexer.SET, sub).Sort("id", false).MustExec()
		ids := []int{}
		for it.Next() {
			ids = append(ids, it.Object().(*TestItemArithmetic).ID)
		}
		it.Close()
		require.Equal(t, whereArithmeticIDs(expected), ids)
	})

	t.Run("pointer to expression", func(t *testing.T) {
		expected := filterWhereArithmeticItems(items, func(it TestItemArithmetic) bool { return it.Price*2 > 60 })
		it := DBD.Query(ns).WhereExpressions(&arithmeticExpr{Expression: "price * 2"}, reindexer.GT, values(60)).
			Sort("id", false).MustExec()
		checkResultItems(t, it, expected)
	})
	t.Run("pointer to expression on the right", func(t *testing.T) {
		expected := filterWhereArithmeticItems(items, func(it TestItemArithmetic) bool { return it.Price*2 > 60 })
		it := DBD.Query(ns).WhereExpressions(values(60), reindexer.LT, &arithmeticExpr{Expression: "price * 2"}).
			Sort("id", false).MustExec()
		checkResultItems(t, it, expected)
	})

	for _, tc := range []struct {
		name  string
		left  reindexer.IExpression
		right reindexer.IExpression
	}{
		{"nil pointer on the left", (*arithmeticExpr)(nil), values(60)},
		{"nil pointer on the right", arithmeticExpr{Expression: "price * 2"}, (*arithmeticExpr)(nil)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var query *reindexer.Query
			require.NotPanics(t, func() {
				query = DBD.Query(ns).WhereExpressions(tc.left, reindexer.GT, tc.right)
			})
			it := query.Exec()
			defer it.Close()
			require.ErrorContains(t, it.Error(), "nil query expression")
		})
	}
}

func TestWhereArithmeticExpressionsErrors(t *testing.T) {
	t.Parallel()

	const ns = testWhereArithmeticErrorsNs
	type arithmeticExpr = reindexer.ArithmeticExpression
	values := func(v ...any) reindexer.Values { return reindexer.Values{Values: v} }

	// Some errors are found only when an expression is calculated for an item
	fillWhereArithmeticNs(t, ns, 10)

	testCases := []struct {
		name  string
		query *reindexer.Query
		err   string
	}{
		{
			name:  "syntax error",
			query: DBD.Query(ns).WhereExpressions(arithmeticExpr{Expression: "price *"}, reindexer.GT, values(1)),
			err:   "Unexpected token in expression",
		},
		{
			name:  "empty expression",
			query: DBD.Query(ns).WhereExpressions(arithmeticExpr{Expression: ""}, reindexer.GT, values(1)),
			err:   "Empty WHERE arithmetic expression",
		},
		{
			name:  "string field",
			query: DBD.Query(ns).WhereExpressions(arithmeticExpr{Expression: "name + 1"}, reindexer.GT, values(1)),
			err:   "Only integral type non-array fields are supported in arithmetical expressions: name",
		},
		{
			name:  "array field",
			query: DBD.Query(ns).WhereExpressions(arithmeticExpr{Expression: "tags + 1"}, reindexer.GT, values(1)),
			err:   "Only integral type non-array fields are supported in arithmetical expressions: tags",
		},
		{
			name:  "LIKE condition",
			query: DBD.Query(ns).WhereExpressions(arithmeticExpr{Expression: "price * 2"}, reindexer.LIKE, values("1%")),
			err:   "Condition LIKE is not supported by arithmetic expressions in WHERE",
		},
		{
			name:  "division by zero",
			query: DBD.Query(ns).WhereExpressions(arithmeticExpr{Expression: "price / 0"}, reindexer.GT, values(1)),
			err:   "Division by zero",
		},
		{
			name: "subquery inside expression",
			query: DBD.Query(ns).WhereExpressions(arithmeticExpr{Expression: "price + (SELECT max(price) FROM " + ns + ")"},
				reindexer.GT, values(1)),
			err: "Unexpected token in expression",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			it := tc.query.Exec()
			defer it.Close()
			require.ErrorContains(t, it.Error(), tc.err)
		})
	}
}

func TestWhereArithmeticExpressionsModify(t *testing.T) {
	t.Parallel()

	const ns = testWhereArithmeticModifyNs
	type arithmeticExpr = reindexer.ArithmeticExpression
	values := func(v ...any) reindexer.Values { return reindexer.Values{Values: v} }

	items := fillWhereArithmeticNs(t, ns, 50)

	t.Run("update", func(t *testing.T) {
		filter := func(it TestItemArithmetic) bool { return it.Price*2 > 60 }
		expected := filterWhereArithmeticItems(items, filter)
		require.NotEmpty(t, expected)

		updated, err := DBD.Query(ns).
			WhereExpressions(arithmeticExpr{Expression: "price * 2"}, reindexer.GT, values(60)).
			Set("name", "updated").
			SetExpression("discount", "discount + 100").
			Update().FetchAll()
		require.NoError(t, err)
		require.Equal(t, len(expected), len(updated))

		for i := range items {
			if filter(items[i]) {
				items[i].Name = "updated"
				items[i].Discount += 100
			}
		}
		require.Equal(t, items, fetchWhereArithmeticItems(t, ns))
	})

	t.Run("update with Set", func(t *testing.T) {
		filter := func(it TestItemArithmetic) bool { return it.Year-2000 >= 20 }
		expected := filterWhereArithmeticItems(items, filter)
		require.NotEmpty(t, expected)
		require.Less(t, len(expected), len(items))

		updated, err := DBD.Query(ns).
			WhereExpressions(arithmeticExpr{Expression: "year - 2000"}, reindexer.GE, values(20)).
			Set("discount", arithmeticExpr{Expression: "discount * 2 + 1"}).
			Set("price", &arithmeticExpr{Expression: "price + 1"}).
			Update().FetchAll()
		require.NoError(t, err)
		require.Equal(t, len(expected), len(updated))

		for i := range items {
			if filter(items[i]) {
				items[i].Discount = items[i].Discount*2 + 1
				items[i].Price++
			}
		}
		require.Equal(t, items, fetchWhereArithmeticItems(t, ns))

		_, err = DBD.Query(ns).Set("price", (*arithmeticExpr)(nil)).Update().FetchAll()
		require.ErrorContains(t, err, "nil query expression")
		require.Equal(t, items, fetchWhereArithmeticItems(t, ns))
	})

	t.Run("transaction update with Set", func(t *testing.T) {
		filter := func(it TestItemArithmetic) bool { return it.Year-2000 >= 20 }
		expected := filterWhereArithmeticItems(items, filter)
		require.NotEmpty(t, expected)
		require.Less(t, len(expected), len(items))

		tx, err := DBD.BeginTx(ns)
		require.NoError(t, err)
		defer tx.Rollback()
		_, err = tx.Query().
			WhereExpressions(arithmeticExpr{Expression: "year - 2000"}, reindexer.GE, values(20)).
			Set("discount", arithmeticExpr{Expression: "discount * 2 + 1"}).
			Set("price", &arithmeticExpr{Expression: "price + 1"}).
			Update().FetchAll()
		require.NoError(t, err)
		require.Equal(t, items, fetchWhereArithmeticItems(t, ns))
		require.NoError(t, tx.Commit())

		for i := range items {
			if filter(items[i]) {
				items[i].Discount = items[i].Discount*2 + 1
				items[i].Price++
			}
		}
		require.Equal(t, items, fetchWhereArithmeticItems(t, ns))
	})

	t.Run("delete", func(t *testing.T) {
		filter := func(it TestItemArithmetic) bool { return it.Discount-100 >= 0 || it.Year-2000 < 10 }
		require.NotEmpty(t, filterWhereArithmeticItems(items, filter))

		deleted, err := DBD.Query(ns).
			WhereExpressions(arithmeticExpr{Expression: "discount - 100"}, reindexer.GE, values(0)).
			Or().
			WhereExpressions(values(10), reindexer.GT, arithmeticExpr{Expression: "year - 2000"}).
			Delete()
		require.NoError(t, err)

		left := filterWhereArithmeticItems(items, func(it TestItemArithmetic) bool { return !filter(it) })
		require.NotEmpty(t, left)
		require.Equal(t, len(items)-len(left), deleted)
		require.Equal(t, left, fetchWhereArithmeticItems(t, ns))
	})
}

func TestSetArithmeticExpressionsErrors(t *testing.T) {
	t.Parallel()

	const ns = testSetArithmeticErrorsNs
	items := fillWhereArithmeticNs(t, ns, 10)

	for _, tc := range []struct {
		name       string
		expression string
		err        string
	}{
		{"empty expression", "", "Empty expression"},
		{"syntax error", "price *", "Unexpected token in expression"},
		{"division by zero", "price / 0", "Division by zero"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			expression := reindexer.ArithmeticExpression{Expression: tc.expression}
			for _, value := range []any{expression, &expression} {
				_, err := DBD.Query(ns).
					Set("price", value).
					Update().FetchAll()
				require.ErrorContains(t, err, tc.err)
				require.Equal(t, items, fetchWhereArithmeticItems(t, ns))
			}
		})
	}
}

func TestWhereArithmeticExpressionsNullable(t *testing.T) {
	t.Parallel()

	const ns = testWhereArithmeticNullableNs
	require.NoError(t, DBD.Upsert(ns, []byte(`{"id":1}`)))
	require.NoError(t, DBD.Upsert(ns, []byte(`{"id":2,"sparse":null,"value":null}`)))
	require.NoError(t, DBD.Upsert(ns, []byte(`{"id":3,"sparse":5,"value":5}`)))

	for _, field := range []struct {
		name           string
		matchingIDs    []int
		nonMatchingIDs []int
	}{
		{"sparse", []int{3}, []int{1, 2}},
		{"value", []int{3}, []int{1, 2}},
		{"unknown", []int{}, []int{1, 2, 3}},
	} {
		t.Run(field.name, func(t *testing.T) {
			for _, tc := range []struct {
				name     string
				negate   bool
				brackets bool
			}{
				{name: "comparison"},
				{name: "NOT", negate: true},
				{name: "NOT brackets", negate: true, brackets: true},
			} {
				t.Run(tc.name, func(t *testing.T) {
					query := DBD.Query(ns).Strict(reindexer.QueryStrictModeNone)
					expected := field.matchingIDs
					if tc.negate {
						query.Not()
						expected = field.nonMatchingIDs
					}
					if tc.brackets {
						query.OpenBracket()
					}
					query.WhereExpressions(reindexer.ArithmeticExpression{Expression: field.name + " + 1"},
						reindexer.EQ, reindexer.Values{Values: []any{6}})
					if tc.brackets {
						query.CloseBracket()
					}
					results, err := query.Sort("id", false).Exec().FetchAll()
					require.NoError(t, err)
					ids := make([]int, 0, len(results))
					for _, result := range results {
						ids = append(ids, result.(*TestItemArithmeticNullable).ID)
					}
					require.Equal(t, expected, ids)
				})
			}
		})
	}

	for _, mode := range []reindexer.QueryStrictMode{reindexer.QueryStrictModeNames, reindexer.QueryStrictModeIndexes} {
		_, err := DBD.Query(ns).Strict(mode).
			WhereExpressions(reindexer.ArithmeticExpression{Expression: "unknown + 1"},
				reindexer.EQ, reindexer.Values{Values: []any{6}}).
			Exec().FetchAll()
		require.Error(t, err)
		var rxErr reindexer.Error
		require.ErrorAs(t, err, &rxErr)
		require.Equal(t, reindexer.ErrCodeStrictMode, rxErr.Code())
		require.ErrorContains(t, err, "unknown")
	}
}

func TestWhereExpressionsFunctionOperands(t *testing.T) {
	t.Parallel()

	const ns = testWhereFunctionOperandsNs
	const count = 100

	type arithmeticExpr = reindexer.ArithmeticExpression
	type item = TestItemArithmetic
	values := func(v ...any) reindexer.Values { return reindexer.Values{Values: v} }
	field := func(name string) reindexer.Field { return reindexer.Field{Name: name} }
	tagsLen := reindexer.FlatArrayLen{Field: "tags"}
	nowSec := reindexer.Now{TimeUnit: reindexer.Sec}
	nowMsec := reindexer.Now{TimeUnit: reindexer.Msec}

	// Half of the items are in the past and half in the future, at least 30 minutes from now,
	// so the results do not depend on the duration of the test
	start := time.Now().Unix()
	tx := newTestTx(DB, ns)
	for i := 0; i < count; i++ {
		it := newTestItemArithmetic(i, start)
		it.Updated = start + int64(i-count/2)*3600 + 1800
		require.NoError(t, tx.Upsert(it))
	}
	tx.MustCommit()
	items := fetchWhereArithmeticItems(t, ns)
	isPast := func(it item) bool { return it.Updated < start }

	// The same operand with the function written as an expression text
	asText := func(operand reindexer.IExpression) reindexer.IExpression {
		switch v := operand.(type) {
		case reindexer.FlatArrayLen:
			return arithmeticExpr{Expression: "flat_array_len(" + v.Field + ")"}
		case reindexer.Now:
			return arithmeticExpr{Expression: "now(" + string(v.TimeUnit) + ")"}
		}
		return operand
	}

	testCases := []struct {
		name   string
		left   reindexer.IExpression
		cond   int
		right  reindexer.IExpression
		filter func(it item) bool
	}{
		{"flat_array_len() LT field", tagsLen, reindexer.LT, field("discount"),
			func(it item) bool { return len(it.Tags) < it.Discount }},
		{"now() GT field", nowSec, reindexer.GT, field("updated"), isPast},

		{"flat_array_len() EQ flat_array_len()", tagsLen, reindexer.EQ, reindexer.FlatArrayLen{Field: "id"},
			func(it item) bool { return len(it.Tags) == 1 }},
		{"flat_array_len() LT now()", tagsLen, reindexer.LT, nowSec, func(item) bool { return true }},
		{"now() LT flat_array_len()", nowSec, reindexer.LT, tagsLen, func(item) bool { return false }},
		{"now(sec) LT now(msec)", nowSec, reindexer.LT, nowMsec, func(item) bool { return true }},
		{"now(sec) GT now(msec)", nowSec, reindexer.GT, nowMsec, func(item) bool { return false }},

		{"flat_array_len() GE expression", tagsLen, reindexer.GE, arithmeticExpr{Expression: "discount - 1"},
			func(it item) bool { return len(it.Tags) >= it.Discount-1 }},
		{"now() GT expression", nowSec, reindexer.GT, arithmeticExpr{Expression: "updated + 7200"},
			func(it item) bool { return it.Updated+7200 < start }},

		{"expression LT flat_array_len()", arithmeticExpr{Expression: "discount * 2"}, reindexer.LT, tagsLen,
			func(it item) bool { return it.Discount*2 < len(it.Tags) }},
		{"expression LT now()", arithmeticExpr{Expression: "updated + 7200"}, reindexer.LT, nowSec,
			func(it item) bool { return it.Updated+7200 < start }},

		{"value GE flat_array_len()", values(2), reindexer.GE, tagsLen,
			func(it item) bool { return len(it.Tags) <= 2 }},
		{"values IN flat_array_len()", values(1, 3), reindexer.SET, tagsLen,
			func(it item) bool { return len(it.Tags) == 1 || len(it.Tags) == 3 }},
		{"values ALLSET flat_array_len()", values(1, 3), reindexer.ALLSET, tagsLen,
			func(it item) bool { return len(it.Tags) == 1 || len(it.Tags) == 3 }},
		{"value LT now()", values(start - 3600), reindexer.LT, nowSec, func(item) bool { return true }},
		{"value GT now()", values(start - 3600), reindexer.GT, nowSec, func(item) bool { return false }},

		{"field GT flat_array_len()", field("discount"), reindexer.GT, tagsLen,
			func(it item) bool { return it.Discount > len(it.Tags) }},
		{"field LT now()", field("updated"), reindexer.LT, nowSec, isPast},

		{"flat_array_len() LE value", tagsLen, reindexer.LE, values(2),
			func(it item) bool { return len(it.Tags) <= 2 }},
		{"flat_array_len() IN values", tagsLen, reindexer.SET, values(1, 3),
			func(it item) bool { return len(it.Tags) == 1 || len(it.Tags) == 3 }},
		{"now() GT value", nowSec, reindexer.GT, values(start - 3600), func(item) bool { return true }},
		{"now() LT value", nowSec, reindexer.LT, values(start - 3600), func(item) bool { return false }},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			expected := filterWhereArithmeticItems(items, tc.filter)
			checkResultItems(t, DBD.Query(ns).WhereExpressions(tc.left, tc.cond, tc.right).Sort("id", false).MustExec(), expected)
			checkResultItems(t, DBD.Query(ns).WhereExpressions(asText(tc.left), tc.cond, asText(tc.right)).Sort("id", false).MustExec(), expected)
		})
	}

	subQuery := reindexer.SubQuery{SubQuery: DBD.Query(ns).Select("price")}
	const rangeErr = "Condition RANGE with "
	const likeErr = "Condition LIKE is not supported by arithmetic expressions in WHERE"
	errorCases := []struct {
		name  string
		left  reindexer.IExpression
		cond  int
		right reindexer.IExpression
		err   string
	}{
		{"value RANGE flat_array_len()", values(5), reindexer.RANGE, tagsLen, rangeErr + "a value on the left side"},
		{"value RANGE now()", values(5), reindexer.RANGE, nowSec, rangeErr + "a value on the left side"},
		{"field RANGE flat_array_len()", field("price"), reindexer.RANGE, tagsLen, rangeErr + "a field on the left side"},
		{"field RANGE now()", field("price"), reindexer.RANGE, nowSec, rangeErr + "a field on the left side"},
		{"function RANGE function", tagsLen, reindexer.RANGE, nowSec, rangeErr + "an expression on the left side"},
		{"function RANGE expression", nowSec, reindexer.RANGE, arithmeticExpr{Expression: "price * 2"}, rangeErr + "an expression on the left side"},
		{"expression RANGE function", arithmeticExpr{Expression: "price * 2"}, reindexer.RANGE, tagsLen, rangeErr + "an expression on the left side"},
		{"expression RANGE now()", arithmeticExpr{Expression: "price * 2"}, reindexer.RANGE, nowSec, rangeErr + "an expression on the left side"},
		{"subquery RANGE flat_array_len()", subQuery, reindexer.RANGE, tagsLen, rangeErr + "a subquery on the left side"},
		{"subquery RANGE now()", subQuery, reindexer.RANGE, nowSec, rangeErr + "a subquery on the left side"},
		{"function LIKE field", tagsLen, reindexer.LIKE, field("name"), likeErr},
		{"function LIKE function", tagsLen, reindexer.LIKE, nowSec, likeErr},
		{"expression LIKE function", arithmeticExpr{Expression: "price * 2"}, reindexer.LIKE, tagsLen, likeErr},
		{"flat_array_len() LIKE value", tagsLen, reindexer.LIKE, values("1%"), likeErr},
		{"now() LIKE value", nowSec, reindexer.LIKE, values("1%"), likeErr},
		{"value LIKE flat_array_len()", values("1%"), reindexer.LIKE, tagsLen, likeErr},
		{"value LIKE now()", values("1%"), reindexer.LIKE, nowSec, likeErr},
		{"field LIKE flat_array_len()", field("name"), reindexer.LIKE, tagsLen, likeErr},
	}

	for _, tc := range errorCases {
		t.Run(tc.name, func(t *testing.T) {
			for _, query := range []*reindexer.Query{
				DBD.Query(ns).WhereExpressions(tc.left, tc.cond, tc.right),
				DBD.Query(ns).WhereExpressions(asText(tc.left), tc.cond, asText(tc.right)),
			} {
				it := query.Exec()
				require.ErrorContains(t, it.Error(), tc.err)
				it.Close()
			}
		})
	}

	// now() on the right of a field becomes a value of the condition, so the error differs from the one for the text
	t.Run("field LIKE now()", func(t *testing.T) {
		it := DBD.Query(ns).WhereExpressions(field("name"), reindexer.LIKE, nowSec).Exec()
		defer it.Close()
		require.ErrorContains(t, it.Error(), "Condition CondLike must have string argument")

		textIt := DBD.Query(ns).WhereExpressions(field("name"), reindexer.LIKE, asText(nowSec)).Exec()
		defer textIt.Close()
		require.ErrorContains(t, textIt.Error(), likeErr)
	})
}
