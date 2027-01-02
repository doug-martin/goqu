package exp

import (
	"database/sql/driver"
	"encoding/json"
	"reflect"
	"regexp"
)

type boolean struct {
	lhs Expression
	rhs interface{}
	op  BooleanOperation
}

func NewBooleanExpression(op BooleanOperation, lhs Expression, rhs interface{}) BooleanExpression {
	return boolean{op: op, lhs: lhs, rhs: rhs}
}

func (b boolean) Clone() Expression {
	return NewBooleanExpression(b.op, b.lhs.Clone(), b.rhs)
}

func (b boolean) Expression() Expression {
	return b
}

func (b boolean) RHS() interface{} {
	return b.rhs
}

func (b boolean) LHS() Expression {
	return b.lhs
}

func (b boolean) Op() BooleanOperation {
	return b.op
}

func (b boolean) As(val interface{}) AliasedExpression {
	return NewAliasExpression(b, val)
}

// used internally to create an equality BooleanExpression
func eq(lhs Expression, rhs interface{}) BooleanExpression {
	return checkBoolExpType(EqOp, lhs, rhs, false)
}

// used internally to create an in-equality BooleanExpression
func neq(lhs Expression, rhs interface{}) BooleanExpression {
	return checkBoolExpType(EqOp, lhs, rhs, true)
}

// used internally to create an gt comparison BooleanExpression
func gt(lhs Expression, rhs interface{}) BooleanExpression {
	return NewBooleanExpression(GtOp, lhs, rhs)
}

// used internally to create an gte comparison BooleanExpression
func gte(lhs Expression, rhs interface{}) BooleanExpression {
	return NewBooleanExpression(GteOp, lhs, rhs)
}

// used internally to create an lt comparison BooleanExpression
func lt(lhs Expression, rhs interface{}) BooleanExpression {
	return NewBooleanExpression(LtOp, lhs, rhs)
}

// used internally to create an lte comparison BooleanExpression
func lte(lhs Expression, rhs interface{}) BooleanExpression {
	return NewBooleanExpression(LteOp, lhs, rhs)
}

func inNotIn(lhs Expression, op BooleanOperation, vals ...interface{}) BooleanExpression {
	if len(vals) == 1 {
		valType := reflect.Indirect(reflect.ValueOf(vals[0]))
		// a single binary/JSON value or driver.Valuer is one element of the list, not the list itself
		if valType.Kind() == reflect.Slice && !isSingleValue(vals[0]) {
			return NewBooleanExpression(op, lhs, vals[0])
		}
		if _, ok := vals[0].(AppendableExpression); ok {
			return NewBooleanExpression(op, lhs, vals[0])
		}
	}
	return NewBooleanExpression(op, lhs, vals)
}

// used internally to create an IN BooleanExpression
func in(lhs Expression, vals ...interface{}) BooleanExpression {
	return inNotIn(lhs, InOp, vals...)
}

// used internally to create a NOT IN BooleanExpression
func notIn(lhs Expression, vals ...interface{}) BooleanExpression {
	return inNotIn(lhs, NotInOp, vals...)
}

// used internally to create an IS BooleanExpression
func is(lhs Expression, val interface{}) BooleanExpression {
	return checkBoolExpType(IsOp, lhs, val, false)
}

// used internally to create an IS NOT BooleanExpression
func isNot(lhs Expression, val interface{}) BooleanExpression {
	return checkBoolExpType(IsOp, lhs, val, true)
}

// used internally to create a LIKE BooleanExpression
func like(lhs Expression, val interface{}) BooleanExpression {
	return checkLikeExp(LikeOp, lhs, val, false)
}

// used internally to create an ILIKE BooleanExpression
func iLike(lhs Expression, val interface{}) BooleanExpression {
	return checkLikeExp(ILikeOp, lhs, val, false)
}

// used internally to create a NOT LIKE BooleanExpression
func notLike(lhs Expression, val interface{}) BooleanExpression {
	return checkLikeExp(LikeOp, lhs, val, true)
}

// used internally to create a NOT ILIKE BooleanExpression
func notILike(lhs Expression, val interface{}) BooleanExpression {
	return checkLikeExp(ILikeOp, lhs, val, true)
}

// used internally to create a LIKE BooleanExpression
func regexpLike(lhs Expression, val interface{}) BooleanExpression {
	return checkLikeExp(RegexpLikeOp, lhs, val, false)
}

// used internally to create an ILIKE BooleanExpression
func regexpILike(lhs Expression, val interface{}) BooleanExpression {
	return checkLikeExp(RegexpILikeOp, lhs, val, false)
}

// used internally to create a NOT LIKE BooleanExpression
func regexpNotLike(lhs Expression, val interface{}) BooleanExpression {
	return checkLikeExp(RegexpLikeOp, lhs, val, true)
}

// used internally to create a NOT ILIKE BooleanExpression
func regexpNotILike(lhs Expression, val interface{}) BooleanExpression {
	return checkLikeExp(RegexpILikeOp, lhs, val, true)
}

// checks an like rhs to create the proper like expression for strings or regexps
func checkLikeExp(op BooleanOperation, lhs Expression, val interface{}, invert bool) BooleanExpression {
	rhs := val

	if t, ok := val.(*regexp.Regexp); ok {
		switch op {
		case LikeOp:
			op = RegexpLikeOp
		case ILikeOp:
			op = RegexpILikeOp
		default:
			// Other operators stay as written.
		}
		rhs = t.String()
	}
	if invert {
		op = operatorInversions[op]
	}
	return NewBooleanExpression(op, lhs, rhs)
}

var byteType = reflect.TypeOf(byte(0))

// isSingleValue returns true for slices that are written as a single value rather than a list of values: byte slices
// (binary or JSON) and slices with a driver.Valuer (e.g. pq.StringArray).
func isSingleValue(v any) bool {
	if valuer, ok := v.(driver.Valuer); ok {
		return isSingleValuerResult(valuer.Value())
	}
	return !isList(v)
}

// a slice returned by a driver.Valuer is written as a list. An error is reported when the SQL is generated.
func isSingleValuerResult(v driver.Value, err error) bool {
	return err != nil || !isList(v)
}

func isList(v any) bool {
	rv := reflect.Indirect(reflect.ValueOf(v))
	return rv.Kind() == reflect.Slice && rv.Type().Elem() != byteType
}

// checks a boolean operation normalizing the operation based on the RHS (e.g. "a" = true vs "a" IS TRUE
func checkBoolExpType(op BooleanOperation, lhs Expression, rhs interface{}, invert bool) BooleanExpression {
	isNull, isSingle := classifyValue(rhs)
	if isNull {
		// Normalize typed nulls (nil pointers, null driver.Valuers such as sql.NullInt32{}) to an untyped nil so
		// "a" = NULL (which never matches) becomes "a" IS NULL.
		rhs = nil
		op = IsOp
	} else {
		switch reflect.Indirect(reflect.ValueOf(rhs)).Kind() {
		case reflect.Bool:
			op = IsOp
		case reflect.Slice:
			// if its a slice that is a single value (bytes, JSON or a driver.Valuer) dont treat as an IN
			if !isSingle {
				op = InOp
			}
		case reflect.Struct:
			switch rhs.(type) {
			case SQLExpression:
				op = InOp
			case AppendableExpression:
				op = InOp
			case *regexp.Regexp:
				return checkLikeExp(LikeOp, lhs, rhs, invert)
			}
		default:
		}
	}
	if invert {
		op = operatorInversions[op]
	}
	return NewBooleanExpression(op, lhs, rhs)
}

// classifyValue returns whether the value is a SQL NULL (an untyped nil, a nil pointer, or a driver.Valuer that returns
// nil, e.g. a sql.NullString that is not valid) and whether it is a single value (see isSingleValue). A driver.Valuer is
// only called once for both.
func classifyValue(val interface{}) (isNull, isSingle bool) {
	if val == nil {
		return true, true
	}
	if rv := reflect.ValueOf(val); rv.Kind() == reflect.Ptr && rv.IsNil() {
		return true, true
	}
	// an unset json.RawMessage is written as NULL
	switch t := val.(type) {
	case json.RawMessage:
		return t == nil, true
	case *json.RawMessage:
		return *t == nil, true
	}
	if valuer, ok := val.(driver.Valuer); ok {
		v, err := valuer.Value()
		return err == nil && v == nil, isSingleValuerResult(v, err)
	}
	return false, !isList(val)
}
