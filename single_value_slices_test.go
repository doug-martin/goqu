package goqu_test

import (
	"database/sql/driver"
	"strings"
	"testing"

	"github.com/doug-martin/goqu/v9"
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
)

func (t tags) Value() (driver.Value, error) { return "{" + strings.Join(t, ",") + "}", nil }
func (i ids) Value() (driver.Value, error)  { return []int64(i), nil }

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
