package goqu_test

import (
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/doug-martin/goqu/v9"
	_ "github.com/doug-martin/goqu/v9/dialect/postgres"
	_ "github.com/doug-martin/goqu/v9/dialect/sqlserver"
	"github.com/stretchr/testify/require"
)

func TestCompoundSingleRowScanLimit(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		dialect string
		limit   uint
		sql     string
	}{
		{"sqlserver", 0, `SELECT COUNT(*) FROM "a" UNION (SELECT COUNT(*) FROM "b")`},
		{"sqlserver", 5, `SELECT  TOP (1) * FROM (SELECT COUNT(*) FROM "a" UNION (SELECT COUNT(*) FROM "b")) AS "t1"`},
		{"postgres", 0, `SELECT COUNT(*) FROM "a" UNION (SELECT COUNT(*) FROM "b") LIMIT $1`},
	} {
		mDB, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
		require.NoError(t, err)
		mock.ExpectQuery(tc.sql).WillReturnRows(sqlmock.NewRows([]string{""}).AddRow(int64(1)))

		db := goqu.New(tc.dialect, mDB)
		ds := db.From("a").Select(goqu.COUNT("*")).
			Union(db.From("b").Select(goqu.COUNT("*"))).
			Limit(tc.limit).
			Prepared(tc.dialect == "postgres")

		var n int64
		found, err := ds.ScanVal(&n)
		require.NoError(t, err)
		require.True(t, found)
		require.Equal(t, int64(1), n)
		require.NoError(t, mock.ExpectationsWereMet())
	}
}
