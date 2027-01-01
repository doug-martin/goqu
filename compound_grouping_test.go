package goqu_test

import (
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/doug-martin/goqu/v9"
	_ "github.com/doug-martin/goqu/v9/dialect/postgres"
	_ "github.com/doug-martin/goqu/v9/dialect/sqlite3"
	"github.com/stretchr/testify/require"
)

func TestCompoundGrouping(t *testing.T) {
	t.Parallel()

	const pg, sqlite = "postgres", "sqlite3"
	from := func(dialect, table string) *goqu.SelectDataset { return goqu.Dialect(dialect).From(table) }

	for name, tc := range map[string]struct {
		build func(dialect string) *goqu.SelectDataset
		want  map[string]string
	}{
		"(a union b) intersect c": {
			build: func(d string) *goqu.SelectDataset {
				return from(d, "a").Union(from(d, "b")).Intersect(from(d, "c"))
			},
			want: map[string]string{
				pg:     `SELECT * FROM (SELECT * FROM "a" UNION (SELECT * FROM "b")) AS "t1" INTERSECT (SELECT * FROM "c")`,
				sqlite: "SELECT * FROM (SELECT * FROM `a` UNION SELECT * FROM `b`) AS `t1` INTERSECT SELECT * FROM `c`",
			},
		},
		"(a union all b) intersect all c": {
			build: func(d string) *goqu.SelectDataset {
				return from(d, "a").UnionAll(from(d, "b")).IntersectAll(from(d, "c"))
			},
			want: map[string]string{
				pg: `SELECT * FROM (SELECT * FROM "a" UNION ALL (SELECT * FROM "b")) AS "t1" INTERSECT ALL (SELECT * FROM "c")`,
			},
		},
		"a intersect b union c is evaluated from left to right": {
			build: func(d string) *goqu.SelectDataset {
				return from(d, "a").Intersect(from(d, "b")).Union(from(d, "c"))
			},
			want: map[string]string{
				pg:     `SELECT * FROM "a" INTERSECT (SELECT * FROM "b") UNION (SELECT * FROM "c")`,
				sqlite: "SELECT * FROM `a` INTERSECT SELECT * FROM `b` UNION SELECT * FROM `c`",
			},
		},
		"with q (a union b) intersect q": {
			build: func(d string) *goqu.SelectDataset {
				return from(d, "a").With("q", from(d, "c")).Union(from(d, "b")).Intersect(from(d, "q"))
			},
			want: map[string]string{
				pg: `WITH q AS (SELECT * FROM "c") SELECT * FROM (SELECT * FROM "a" UNION (SELECT * FROM "b")) AS "t1"` +
					` INTERSECT (SELECT * FROM "q")`,
				sqlite: "WITH q AS (SELECT * FROM `c`) SELECT * FROM (SELECT * FROM `a` UNION SELECT * FROM `b`) AS `t1`" +
					" INTERSECT SELECT * FROM `q`",
			},
		},
		"a union all (b union c)": {
			build: func(d string) *goqu.SelectDataset {
				return from(d, "a").UnionAll(from(d, "b").Union(from(d, "c")))
			},
			want: map[string]string{
				pg:     `SELECT * FROM "a" UNION ALL (SELECT * FROM "b" UNION (SELECT * FROM "c"))`,
				sqlite: "SELECT * FROM `a` UNION ALL SELECT * FROM (SELECT * FROM `b` UNION SELECT * FROM `c`) AS `t1`",
			},
		},
		"an explicit select is kept on the wrapped union": {
			build: func(d string) *goqu.SelectDataset {
				ab := func(t string) *goqu.SelectDataset { return from(d, t).Select("y", "x") }
				return ab("a").Union(ab("b")).Intersect(ab("c"))
			},
			want: map[string]string{
				pg: `SELECT * FROM (SELECT "y", "x" FROM "a" UNION (SELECT "y", "x" FROM "b")) AS "t1"` +
					` INTERSECT (SELECT "y", "x" FROM "c")`,
				sqlite: "SELECT * FROM (SELECT `y`, `x` FROM `a` UNION SELECT `y`, `x` FROM `b`) AS `t1`" +
					" INTERSECT SELECT `y`, `x` FROM `c`",
			},
		},
		"an alias stays on the outer query": {
			build: func(d string) *goqu.SelectDataset {
				return goqu.Dialect(d).From(from(d, "a").Union(from(d, "b")).As("u").Intersect(from(d, "c")))
			},
			want: map[string]string{
				pg: `SELECT * FROM (SELECT * FROM (SELECT * FROM "a" UNION (SELECT * FROM "b")) AS "t1"` +
					` INTERSECT (SELECT * FROM "c")) AS "u"`,
				sqlite: "SELECT * FROM (SELECT * FROM (SELECT * FROM `a` UNION SELECT * FROM `b`) AS `t1`" +
					" INTERSECT SELECT * FROM `c`) AS `u`",
			},
		},
		"a union all (b union all c) needs no grouping": {
			build: func(d string) *goqu.SelectDataset {
				return from(d, "a").UnionAll(from(d, "b").UnionAll(from(d, "c")))
			},
			want: map[string]string{
				pg:     `SELECT * FROM "a" UNION ALL (SELECT * FROM "b" UNION ALL (SELECT * FROM "c"))`,
				sqlite: "SELECT * FROM `a` UNION ALL SELECT * FROM `b` UNION ALL SELECT * FROM `c`",
			},
		},
		"a union (b union c) keeps its grouping": {
			build: func(d string) *goqu.SelectDataset {
				return from(d, "a").Union(from(d, "b").Union(from(d, "c")))
			},
			want: map[string]string{
				pg:     `SELECT * FROM "a" UNION (SELECT * FROM "b" UNION (SELECT * FROM "c"))`,
				sqlite: "SELECT * FROM `a` UNION SELECT * FROM (SELECT * FROM `b` UNION SELECT * FROM `c`) AS `t1`",
			},
		},
		"a union (with q ... select)": {
			build: func(d string) *goqu.SelectDataset {
				return from(d, "a").Union(from(d, "q").With("q", from(d, "b")))
			},
			want: map[string]string{
				pg:     `SELECT * FROM "a" UNION (WITH q AS (SELECT * FROM "b") SELECT * FROM "q")`,
				sqlite: "SELECT * FROM `a` UNION SELECT * FROM (WITH q AS (SELECT * FROM `b`) SELECT * FROM `q`) AS `t1`",
			},
		},
	} {
		for dialect, want := range tc.want {
			sql, _, err := tc.build(dialect).ToSQL()
			require.NoError(t, err, name)
			require.Equal(t, want, sql, name)
		}
	}
}

// The struct columns are passed down to the wrapped dataset, unless it chose its own or is no longer the only source.
func TestCompoundScanColumns(t *testing.T) {
	t.Parallel()

	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer db.Close()

	from := goqu.New("postgres", db).From
	wrapped := from("a").Offset(1).UnionAll(from("b"))
	for want, ds := range map[string]*goqu.SelectDataset{
		`SELECT "id" FROM \(SELECT "id" FROM "a" OFFSET 1\) AS "t1" UNION ALL`:              wrapped,
		`SELECT \* FROM \(SELECT "x" FROM "a" OFFSET 1\) AS "t1" UNION ALL`:                 from("a").Select("x").Offset(1).UnionAll(from("b")),
		`SELECT "id" FROM "c" UNION ALL \(SELECT \* FROM "b"\)`:                             wrapped.From("c"),
		`SELECT "id" FROM \(SELECT \* FROM "a" OFFSET 1\) AS "t1" CROSS JOIN "c" UNION ALL`: wrapped.CrossJoin(goqu.T("c")),
	} {
		mock.ExpectQuery(want).WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(1))
		var rows []struct {
			ID int `db:"id"`
		}
		require.NoError(t, ds.ScanStructs(&rows))
	}
	require.NoError(t, mock.ExpectationsWereMet())
}
