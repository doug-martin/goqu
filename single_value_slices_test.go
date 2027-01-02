package goqu_test

import (
	"database/sql/driver"
	"errors"
	"strings"
	"testing"

	"github.com/doug-martin/goqu/v9"
	_ "github.com/doug-martin/goqu/v9/dialect/postgres"
	"github.com/stretchr/testify/require"
)

type (
	// a named byte slice without a driver.Valuer, such as net.IP
	token []byte
	// a slice with a driver.Valuer, such as pq.StringArray
	tags []string
	// a named slice that is a list
	statuses []string
	// a slice of a named byte is a list of enum values
	level  byte
	levels []uint8
	// a Valuer that returns a list
	ids []int64
	// Valuers that return bytes, NULL and an error
	blob   []int
	null   []string
	broken []string
	// a Valuer that counts its calls
	counted struct{ calls *int }
	counts  []counted
)

var errBroken = errors.New("broken value")

func (t tags) Value() (driver.Value, error) { return "{" + strings.Join(t, ",") + "}", nil }
func (i ids) Value() (driver.Value, error)  { return []int64(i), nil }
func (blob) Value() (driver.Value, error)   { return []byte("ab"), nil }
func (null) Value() (driver.Value, error)   { return nil, nil }
func (broken) Value() (driver.Value, error) { return nil, errBroken }

func (c counts) Value() (driver.Value, error) {
	*c[0].calls++
	return "x", nil
}

func TestSingleValueSlices(t *testing.T) {
	t.Parallel()

	col, tok := goqu.C("a"), token("ab")
	for _, tc := range []struct {
		where        goqu.Expression
		sql          string
		preparedSQL  string
		preparedArgs []any
	}{
		{col.Eq(tok), `("a" = 'ab')`, `("a" = $1)`, []any{[]byte("ab")}},
		{col.Eq(&tok), `("a" = 'ab')`, `("a" = $1)`, []any{[]byte("ab")}},
		{goqu.Ex{"a": tok}, `("a" = 'ab')`, `("a" = $1)`, []any{[]byte("ab")}},
		{col.Neq(tok), `("a" != 'ab')`, `("a" != $1)`, []any{[]byte("ab")}},
		{col.Gt(tok), `("a" > 'ab')`, `("a" > $1)`, []any{[]byte("ab")}},
		{col.In(tok), `("a" IN ('ab'))`, `("a" IN ($1))`, []any{[]byte("ab")}},
		{col.In([]token{tok, tok}), `("a" IN ('ab', 'ab'))`, `("a" IN ($1, $2))`, []any{[]byte("ab"), []byte("ab")}},
		{col.Eq(tags{"x", "y"}), `("a" = '{x,y}')`, `("a" = $1)`, []any{"{x,y}"}},
		{col.Neq(tags{"x", "y"}), `("a" != '{x,y}')`, `("a" != $1)`, []any{"{x,y}"}},
		{col.In(tags{"x"}), `("a" IN ('{x}'))`, `("a" IN ($1))`, []any{"{x}"}},
		{col.NotIn(tags{"x"}), `("a" NOT IN ('{x}'))`, `("a" NOT IN ($1))`, []any{"{x}"}},
		// Go cannot tell a named []uint8 from a named []byte, it is a single value too
		{col.In(levels{1, 2}), "(\"a\" IN ('\x01\x02'))", `("a" IN ($1))`, []any{[]byte{1, 2}}},
		// lists are still lists
		{col.Eq(statuses{"x", "y"}), `("a" IN ('x', 'y'))`, `("a" IN ($1, $2))`, []any{"x", "y"}},
		{col.In(statuses{"x", "y"}), `("a" IN ('x', 'y'))`, `("a" IN ($1, $2))`, []any{"x", "y"}},
		{col.In([]level{1, 2}), `("a" IN (1, 2))`, `("a" IN ($1, $2))`, []any{int64(1), int64(2)}},
		{col.In(ids{1, 2}), `("a" IN (1, 2))`, `("a" IN ($1, $2))`, []any{int64(1), int64(2)}},
		{col.Eq(ids{1, 2}), `("a" IN (1, 2))`, `("a" IN ($1, $2))`, []any{int64(1), int64(2)}},
		{col.Eq(blob{1}), `("a" = 'ab')`, `("a" = $1)`, []any{[]byte("ab")}},
		{col.In(blob{1}), `("a" IN ('ab'))`, `("a" IN ($1))`, []any{[]byte("ab")}},
		{col.Eq(null{"x"}), `("a" IS NULL)`, `("a" IS NULL)`, []any{}},
	} {
		ds := goqu.Dialect("postgres").From("t").Where(tc.where)
		sql, _, err := ds.ToSQL()
		require.NoError(t, err)
		require.Equal(t, `SELECT * FROM "t" WHERE `+tc.sql, sql)

		sql, args, err := ds.Prepared(true).ToSQL()
		require.NoError(t, err)
		require.Equal(t, `SELECT * FROM "t" WHERE `+tc.preparedSQL, sql)
		require.Equal(t, tc.preparedArgs, args)
	}

	sql, _, err := goqu.Dialect("postgres").Insert("t").Rows(goqu.Record{"a": tok}).ToSQL()
	require.NoError(t, err)
	require.Equal(t, `INSERT INTO "t" ("a") VALUES ('ab')`, sql)

	sql, _, err = goqu.Dialect("postgres").Update("t").Set(goqu.Record{"a": tok}).ToSQL()
	require.NoError(t, err)
	require.Equal(t, `UPDATE "t" SET "a"='ab'`, sql)
}

func TestSingleValueSlices_ValuerError(t *testing.T) {
	t.Parallel()

	for _, where := range []goqu.Expression{goqu.C("a").Eq(broken{"x"}), goqu.C("a").In(broken{"x"})} {
		_, _, err := goqu.Dialect("postgres").From("t").Where(where).ToSQL()
		require.ErrorIs(t, err, errBroken)
	}
}

func TestSingleValueSlices_ValuerCalls(t *testing.T) {
	t.Parallel()

	for _, build := range []func(any) goqu.Expression{
		func(v any) goqu.Expression { return goqu.C("a").Eq(v) },
		func(v any) goqu.Expression { return goqu.C("a").In(v) },
	} {
		calls := 0
		where := build(counts{{calls: &calls}})
		require.Equal(t, 1, calls)

		_, _, err := goqu.Dialect("postgres").From("t").Where(where).ToSQL()
		require.NoError(t, err)
		require.Equal(t, 2, calls)
	}
}
