package reindexer

import (
	"reflect"

	"github.com/restream/reindexer/v5/cjson"
)

type TimeUnit string

const (
	Sec  TimeUnit = "sec"
	Msec TimeUnit = "msec"
	Usec TimeUnit = "usec"
	Nsec TimeUnit = "nsec"
)

// IExpression is a serializable operand for WhereExpressions: a field reference, literal values,
// a nested query, a built-in function or an arithmetic expression
// (see Field, Values, SubQuery, FlatArrayLen, Now, ArithmeticExpression).
type IExpression interface {
	Type() int
	Serialize(ser *cjson.Serializer)
}

// ==================== IExpressions implemetations list begins here ====================

// Field names an indexed field for use as the left or right side of an expression condition.
type Field struct {
	Name string
}

// Values is a list of literal values serialized as the right-hand side of an expression (or other supported positions).
type Values struct {
	Values []any
}

// SubQuery embeds another Query’s serialized body as an expression operand (e.g. correlated filters).
type SubQuery struct {
	SubQuery *Query
}

// FlatArrayLen is the flat_array_len(field) expression; implements IFunction and IExpression.
type FlatArrayLen struct {
	Field string
}

// Now is the now(time_unit) expression; implements IFunction and IExpression.
type Now struct {
	TimeUnit TimeUnit
}

// ArithmeticExpression is expression text for WhereExpressions and Set.
// WhereExpressions parses it with the SQL WHERE rules when the query is executed:
// fields, numbers, brackets, +, -, *, /, now() and flat_array_len(), for example "price * 2".
// Names are double-quoted by the SQL rules, e.g. `"a-b" * 2` or `"not" + 1`.
// Set passes the text to SetExpression, so it follows the UPDATE SET rules.
type ArithmeticExpression struct {
	Expression string
}

// ==================== IExpressions implemetations list ends here ====================

// Type returns expressionTypeField.
func (f Field) Type() int {
	return expressionTypeField
}

// Serialize writes the field expression tag and name.
func (f Field) Serialize(ser *cjson.Serializer) {
	ser.PutVarCUInt(int(f.Type()))
	ser.PutVString(f.Name)
}

// Type returns expressionTypeValues.
func (v Values) Type() int {
	return expressionTypeValues
}

// Serialize writes the values tag, count, and each element with PutValue.
func (v Values) Serialize(ser *cjson.Serializer) {
	ser.PutVarCUInt(int(v.Type()))
	ser.PutVarCUInt(len(v.Values))
	for _, v := range v.Values {
		if err := ser.PutValue(reflect.ValueOf(v)); err != nil {
			panic(err)
		}
	}
}

// Type returns expressionTypeSubQuery.
func (q SubQuery) Type() int {
	return expressionTypeSubQuery
}

// Serialize writes the subquery tag and the nested query’s serialized buffer.
func (s SubQuery) Serialize(ser *cjson.Serializer) {
	ser.PutVarCUInt(int(s.Type()))
	serializeSubQuery(s.SubQuery, ser, s.SubQuery.queryFormatVersion)
}

// Type returns expressionTypeArithmetic.
func (e ArithmeticExpression) Type() int {
	return expressionTypeArithmetic
}

// Serialize writes the arithmetic expression tag and the expression text.
func (e ArithmeticExpression) Serialize(ser *cjson.Serializer) {
	ser.PutVarCUInt(int(e.Type()))
	ser.PutVString(e.Expression)
}

func (f FlatArrayLen) FunctionType() int {
	return functionFlatArrayLen
}

func (f FlatArrayLen) Fields() []string {
	return []string{f.Field}
}

func (f FlatArrayLen) Args() []any {
	return []any{}
}

func (f Now) FunctionType() int {
	return functionNow
}

func (f Now) Fields() []string {
	return []string{}
}

func (f Now) Args() []any {
	return []any{f.TimeUnit}
}

type IFunction interface {
	FunctionType() int
	Fields() []string
	Args() []any
}

func SerializeFunction(fn IFunction, ser *cjson.Serializer) {
	ser.PutVarCUInt(len(fn.Fields()))
	for _, field := range fn.Fields() {
		ser.PutVString(field)
	}
	ser.PutVarCUInt(len(fn.Args()))
	for _, arg := range fn.Args() {
		if err := ser.PutValue(reflect.ValueOf(arg)); err != nil {
			panic(err)
		}
	}
	ser.PutVarCUInt(fn.FunctionType())
}

// Type reports expressionTypeExpression for the flat_array_len function node.
func (f FlatArrayLen) Type() int {
	return expressionTypeExpression
}

// Serialize writes the function expression tag and flat_array_len payload.
func (f FlatArrayLen) Serialize(ser *cjson.Serializer) {
	ser.PutVarCUInt(int(f.Type()))
	ser.PutVarCUInt(1)
	ser.PutVString(f.Field)
	ser.PutVarCUInt(0)
	ser.PutVarCUInt(functionFlatArrayLen)
}

// Type reports expressionTypeExpression for the now function node.
func (n Now) Type() int {
	return expressionTypeExpression
}

// Serialize writes the function expression tag and now() payload.
func (n Now) Serialize(ser *cjson.Serializer) {
	ser.PutVarCUInt(int(n.Type()))
	ser.PutVarCUInt(0)
	ser.PutVarCUInt(1)
	ser.PutVarCUInt(valueString).PutVString(string(n.TimeUnit))
	ser.PutVarCUInt(functionNow)
}
