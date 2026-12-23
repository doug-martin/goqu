package goqu_test

import (
	"testing"

	"github.com/doug-martin/goqu/v9"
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
