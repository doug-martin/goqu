package goqu_test

import (
	"math"
	"testing"

	"github.com/doug-martin/goqu/v9"
	_ "github.com/doug-martin/goqu/v9/dialect/mysql"
	_ "github.com/doug-martin/goqu/v9/dialect/postgres"
	_ "github.com/doug-martin/goqu/v9/dialect/sqlite3"
	"github.com/stretchr/testify/require"
)

// A non-finite float used to be written as the bare words NaN, +Inf or -Inf, which SQL reads as column names.
func TestNonFiniteFloatLiteral(t *testing.T) {
	t.Parallel()

	for _, dialect := range []string{"default", "postgres", "mysql", "sqlite3"} {
		ds := goqu.Dialect(dialect)
		for _, f := range []float64{math.NaN(), math.Inf(1), math.Inf(-1)} {
			_, _, err := ds.From("t").Where(goqu.C("a").Eq(f)).ToSQL()
			require.Error(t, err, "dialect %s, value %v", dialect, f)
			require.Contains(t, err.Error(), "non-finite float", "dialect %s, value %v", dialect, f)

			_, _, err = ds.Insert("t").Rows(goqu.Record{"a": f}).ToSQL()
			require.Error(t, err, "dialect %s, value %v", dialect, f)

			sql, args, err := ds.From("t").Prepared(true).Where(goqu.C("a").Eq(f)).ToSQL()
			require.NoError(t, err)
			require.Len(t, args, 1)
			require.NotEmpty(t, sql)
		}
	}
}
