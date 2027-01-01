package sqlite3_test

import (
	"database/sql"
	"fmt"
	"testing"
	"time"

	_ "github.com/mattn/go-sqlite3"

	"github.com/doug-martin/goqu/v9"
	"github.com/doug-martin/goqu/v9/dialect/mysql"
	"github.com/doug-martin/goqu/v9/dialect/sqlite3"
	"github.com/doug-martin/goqu/v9/exp"

	"github.com/stretchr/testify/suite"
)

const (
	dropTable   = "DROP TABLE IF EXISTS `entry`;"
	createTable = "CREATE  TABLE `entry` (" +
		"`id` INTEGER PRIMARY KEY," +
		"`int` INT NOT NULL ," +
		"`float` FLOAT NOT NULL ," +
		"`string` VARCHAR(255) NOT NULL ," +
		"`time` DATETIME NOT NULL ," +
		"`bool` TINYINT NOT NULL ," +
		"`bytes` BLOB NOT NULL" +
		");"
	insertDefaultRecords = "INSERT INTO `entry` (`int`, `float`, `string`, `time`, `bool`, `bytes`) VALUES" +
		"(0, 0.000000, '0.000000', '2015-02-22T18:19:55.000000000-00:00', 1,  '0.000000')," +
		"(1, 0.100000, '0.100000', '2015-02-22T19:19:55.000000000-00:00', 0, '0.100000')," +
		"(2, 0.200000, '0.200000', '2015-02-22T20:19:55.000000000-00:00', 1,  '0.200000')," +
		"(3, 0.300000, '0.300000', '2015-02-22T21:19:55.000000000-00:00', 0, '0.300000')," +
		"(4, 0.400000, '0.400000', '2015-02-22T22:19:55.000000000-00:00', 1,  '0.400000')," +
		"(5, 0.500000, '0.500000', '2015-02-22T23:19:55.000000000-00:00', 0, '0.500000')," +
		"(6, 0.600000, '0.600000', '2015-02-23T00:19:55.000000000-00:00', 1,  '0.600000')," +
		"(7, 0.700000, '0.700000', '2015-02-23T01:19:55.000000000-00:00', 0, '0.700000')," +
		"(8, 0.800000, '0.800000', '2015-02-23T02:19:55.000000000-00:00', 1,  '0.800000')," +
		"(9, 0.900000, '0.900000', '2015-02-23T03:19:55.000000000-00:00', 0, '0.900000');"
)

var dbURI = ":memory:"

type (
	sqlite3Suite struct {
		suite.Suite
		db *goqu.Database
	}
	entry struct {
		ID     uint32    `db:"id" goqu:"skipinsert,skipupdate"`
		Int    int       `db:"int"`
		Float  float64   `db:"float"`
		String string    `db:"string"`
		Time   time.Time `db:"time"`
		Bool   bool      `db:"bool"`
		Bytes  []byte    `db:"bytes"`
	}
	entryTestCase struct {
		ds    *goqu.SelectDataset
		len   int
		check func(entry entry, index int)
		err   string
	}
)

func (st *sqlite3Suite) SetupSuite() {
	db, err := sql.Open("sqlite3", dbURI)
	if err != nil {
		panic(err.Error())
	}
	st.db = goqu.New("sqlite3", db)
}

func (st *sqlite3Suite) assertSQL(cases ...sqlTestCase) {
	for i, c := range cases {
		actualSQL, actualArgs, err := c.ds.ToSQL()
		if c.err == "" {
			st.NoError(err, "test case %d failed", i)
		} else {
			st.EqualError(err, c.err, "test case %d failed", i)
		}
		st.Equal(c.sql, actualSQL, "test case %d failed", i)
		if c.isPrepared && c.args != nil || len(c.args) > 0 {
			st.Equal(c.args, actualArgs, "test case %d failed", i)
		} else {
			st.Empty(actualArgs, "test case %d failed", i)
		}
	}
}

func (st *sqlite3Suite) assertEntries(cases ...entryTestCase) {
	for i, c := range cases {
		var entries []entry
		err := c.ds.ScanStructs(&entries)
		if c.err == "" {
			st.NoError(err, "test case %d failed", i)
		} else {
			st.EqualError(err, c.err, "test case %d failed", i)
		}
		st.Len(entries, c.len)
		for index, entry := range entries {
			c.check(entry, index)
		}
	}
}

func (st *sqlite3Suite) SetupTest() {
	if _, err := st.db.Exec(dropTable); err != nil {
		panic(err)
	}
	if _, err := st.db.Exec(createTable); err != nil {
		panic(err)
	}
	if _, err := st.db.Exec(insertDefaultRecords); err != nil {
		panic(err)
	}
}

func (st *sqlite3Suite) TestSelectSQL() {
	ds := st.db.From("entry")
	st.assertSQL(
		sqlTestCase{ds: ds.Select("id", "float", "string", "time", "bool"), sql: "SELECT `id`, `float`, `string`, `time`, `bool` FROM `entry`"},
		sqlTestCase{ds: ds.Where(goqu.C("int").Eq(10)), sql: "SELECT * FROM `entry` WHERE (`int` = 10)"},
		sqlTestCase{
			ds:   ds.Prepared(true).Where(goqu.L("? = ?", goqu.C("int"), 10)),
			sql:  "SELECT * FROM `entry` WHERE `int` = ?",
			args: []interface{}{int64(10)},
		},
	)
}

func (st *sqlite3Suite) TestCompoundQueries() {
	ds1 := st.db.From("entry").Select("int").Where(goqu.C("int").Gt(0))
	ds2 := st.db.From("entry").Select("int").Where(goqu.C("int").Gt(5))

	var ids []int64
	err := ds1.Union(ds2).ScanVals(&ids)
	st.NoError(err)
	st.Equal([]int64{1, 2, 3, 4, 5, 6, 7, 8, 9}, ids)

	ids = ids[0:0]
	err = ds1.UnionAll(ds2).ScanVals(&ids)
	st.NoError(err)
	st.Equal([]int64{1, 2, 3, 4, 5, 6, 7, 8, 9, 6, 7, 8, 9}, ids)

	ids = ids[0:0]
	err = ds1.Intersect(ds2).ScanVals(&ids)
	st.NoError(err)
	st.Equal([]int64{6, 7, 8, 9}, ids)
}

func (st *sqlite3Suite) TestCompoundGrouping() {
	ints := func(vals ...interface{}) *goqu.SelectDataset {
		return st.db.From("entry").Select("int").Where(goqu.C("int").In(vals...))
	}
	var got []int
	st.NoError(ints(1).Union(ints(2)).Intersect(ints(2)).ScanVals(&got))
	st.Equal([]int{2}, got)

	got = nil
	st.NoError(ints(1).UnionAll(ints(1).Union(ints(1))).ScanVals(&got))
	st.Equal([]int{1, 1}, got)

	got = nil
	st.NoError(ints(1).With("q", ints(2, 3)).Union(ints(2)).Intersect(goqu.From("q")).ScanVals(&got))
	st.Equal([]int{2}, got)

	// the explicit column order differs from the order of the struct fields
	type row struct {
		Int int    `db:"int"`
		ID  uint32 `db:"id"`
	}
	cols := func(vals ...interface{}) *goqu.SelectDataset {
		return ints(vals...).Select("int", "id")
	}
	var rows []row
	st.NoError(cols(1).Union(cols(2)).Intersect(cols(2)).ScanStructs(&rows))
	st.Equal([]row{{Int: 2, ID: 3}}, rows)

	var one row
	found, err := cols(1).Union(cols(2)).Intersect(cols(2)).ScanStruct(&one)
	st.NoError(err)
	st.True(found)
	st.Equal(row{Int: 2, ID: 3}, one)

	// a subset of the struct fields
	rows = nil
	st.NoError(ints(1).Union(ints(2)).Intersect(ints(2)).ScanStructs(&rows))
	st.Equal([]row{{Int: 2}}, rows)

	// the first dataset has no explicit select, so the struct columns have to be selected from it
	type idRow struct {
		ID uint32 `db:"id"`
	}
	all := st.db.From("entry")
	id := func(n int) *goqu.SelectDataset { return all.Select("id").Where(goqu.C("int").Eq(n)) }
	var ids []idRow
	st.NoError(all.Union(id(1)).Intersect(id(2)).ScanStructs(&ids))
	st.Equal([]idRow{{ID: 3}}, ids)

	var first idRow
	found, err = all.Union(id(1)).Intersect(id(2)).Union(id(2)).Intersect(id(2)).ScanStruct(&first)
	st.NoError(err)
	st.True(found)
	st.Equal(idRow{ID: 3}, first)
}

func (st *sqlite3Suite) TestCompoundCollation() {
	// which rows a distinct compound removes depends on the collation, so it has to keep its grouping
	lower := st.db.Select(goqu.L("'a' COLLATE BINARY"))
	upper := st.db.Select(goqu.L("'A' COLLATE NOCASE"))
	var got []string
	st.NoError(lower.Union(upper.Union(lower)).ScanVals(&got))
	st.Equal([]string{"a"}, got)
}

func (st *sqlite3Suite) TestRecursiveCompound() {
	// sqlite only allows the recursive table in the top level selects of a recursive CTE
	step := func(limit int) *goqu.SelectDataset {
		return st.db.From("n").Select(goqu.L("x + 1")).Where(goqu.C("x").Lt(limit))
	}
	var got []int
	st.NoError(st.db.From("n").
		WithRecursive("n(x)", st.db.Select(goqu.L("1")).UnionAll(step(3).UnionAll(step(2)))).
		ScanVals(&got))
	st.ElementsMatch([]int{1, 2, 2, 3, 3}, got)
}

// A query with an order, limit or offset is wrapped in a subselect, which must not change what the compound can do.
func (st *sqlite3Suite) TestCompoundSubselect() {
	type row struct {
		Int int    `db:"int"`
		ID  uint32 `db:"id"`
	}
	type idRow struct {
		ID uint32 `db:"id"`
	}
	entry := st.db.From("entry")
	paged := func(ds *goqu.SelectDataset) *goqu.SelectDataset {
		return ds.Where(goqu.C("int").Lt(3)).Order(goqu.C("int").Asc()).Limit(10).Offset(2)
	}
	nine := entry.Where(goqu.C("int").Eq(9))

	// an explicit column order that differs from the order of the struct fields
	var rows []row
	st.NoError(paged(entry.Select("int", "id")).UnionAll(nine.Select("int", "id")).ScanStructs(&rows))
	st.ElementsMatch([]row{{Int: 2, ID: 3}, {Int: 9, ID: 10}}, rows)

	// the first query has no explicit select
	var ids []idRow
	st.NoError(paged(entry).UnionAll(nine.Select("id")).ScanStructs(&ids))
	st.ElementsMatch([]idRow{{ID: 3}, {ID: 10}}, ids)

	// a CTE of the first query can be used by the other one
	var ints []int
	cte := st.db.From("f").With("f", entry.Select("int").Where(goqu.C("int").In(1, 2)))
	first := cte.Select("int").Order(goqu.C("int").Asc()).Limit(10).Offset(1)
	st.NoError(first.UnionAll(st.db.From("f").Select("int")).ScanVals(&ints))
	st.ElementsMatch([]int{2, 1, 2}, ints)

	// an offset on a UNION does not change how a following INTERSECT is grouped
	union := entry.Select("id").Where(goqu.C("int").Eq(1)).Union(entry.Select("id").Where(goqu.C("int").Eq(2)))
	ids = nil
	st.NoError(union.Order(goqu.C("id").Asc()).Limit(10).Offset(1).
		Intersect(entry.Select("id").Where(goqu.C("int").Eq(2))).
		ScanStructs(&ids))
	st.Equal([]idRow{{ID: 3}}, ids)

	// the same when the first query of the UNION has no explicit select
	ids = nil
	st.NoError(entry.Union(entry.Select("id").Where(goqu.C("int").Eq(2))).Order(goqu.C("id").Asc()).Limit(10).Offset(1).
		Intersect(entry.Select("id").Where(goqu.C("int").Eq(2))).
		ScanStructs(&ids))
	st.Equal([]idRow{{ID: 3}}, ids)
}

func (st *sqlite3Suite) TestQuery() {
	ds := st.db.From("entry")
	floatVal := float64(0)
	baseDate, err := time.Parse(sqlite3.DialectOptions().TimeFormat, "2015-02-22T18:19:55.000000000-00:00")
	st.NoError(err)
	st.assertEntries(
		entryTestCase{ds: ds.Order(goqu.C("id").Asc()), len: 10, check: func(entry entry, index int) {
			f := fmt.Sprintf("%f", floatVal)
			st.EqualValues(index+1, entry.ID)
			st.Equal(index, entry.Int)
			st.Equal(f, fmt.Sprintf("%f", entry.Float))
			st.Equal(f, entry.String)
			st.Equal([]byte(f), entry.Bytes)
			st.Equal(index%2 == 0, entry.Bool)
			st.Equal(baseDate.Add(time.Duration(index)*time.Hour).Unix(), entry.Time.Unix())
			floatVal += float64(0.1)
		}},
		entryTestCase{ds: ds.Where(goqu.C("bool").IsTrue()).Order(goqu.C("id").Asc()), len: 5, check: func(entry entry, _ int) {
			st.True(entry.Bool)
		}},
		entryTestCase{ds: ds.Where(goqu.C("int").Gt(4)).Order(goqu.C("id").Asc()), len: 5, check: func(entry entry, _ int) {
			st.True(entry.Int > 4)
		}},
		entryTestCase{ds: ds.Where(goqu.C("int").Gte(5)).Order(goqu.C("id").Asc()), len: 5, check: func(entry entry, _ int) {
			st.True(entry.Int >= 5)
		}},
		entryTestCase{ds: ds.Where(goqu.C("int").Lt(5)).Order(goqu.C("id").Asc()), len: 5, check: func(entry entry, _ int) {
			st.True(entry.Int < 5)
		}},
		entryTestCase{ds: ds.Where(goqu.C("int").Lte(4)).Order(goqu.C("id").Asc()), len: 5, check: func(entry entry, _ int) {
			st.True(entry.Int <= 4)
		}},
		entryTestCase{ds: ds.Where(goqu.C("int").Between(goqu.Range(3, 6))).Order(goqu.C("id").Asc()), len: 4, check: func(entry entry, _ int) {
			st.True(entry.Int >= 3)
			st.True(entry.Int <= 6)
		}},
		entryTestCase{ds: ds.Where(goqu.C("string").Eq("0.100000")).Order(goqu.C("id").Asc()), len: 1, check: func(entry entry, _ int) {
			st.Equal(entry.String, "0.100000")
		}},
		entryTestCase{ds: ds.Where(goqu.C("string").Like("0.1%")).Order(goqu.C("id").Asc()), len: 1, check: func(entry entry, _ int) {
			st.Equal(entry.String, "0.100000")
		}},
		entryTestCase{ds: ds.Where(goqu.C("string").NotLike("0.1%")).Order(goqu.C("id").Asc()), len: 9, check: func(entry entry, _ int) {
			st.NotEqual(entry.String, "0.100000")
		}},
		entryTestCase{ds: ds.Where(goqu.C("string").IsNull()).Order(goqu.C("id").Asc()), len: 0, check: func(_ entry, _ int) {
			st.Fail("Should not have returned any records")
		}},
	)
}

func (st *sqlite3Suite) TestQuery_Prepared() {
	ds := st.db.From("entry").Prepared(true)
	floatVal := float64(0)
	baseDate, err := time.Parse(sqlite3.DialectOptions().TimeFormat, "2015-02-22T18:19:55.000000000-00:00")
	st.NoError(err)
	st.assertEntries(
		entryTestCase{ds: ds.Order(goqu.C("id").Asc()), len: 10, check: func(entry entry, index int) {
			f := fmt.Sprintf("%f", floatVal)
			st.EqualValues(index+1, entry.ID)
			st.Equal(index, entry.Int)
			st.Equal(f, fmt.Sprintf("%f", entry.Float))
			st.Equal(f, entry.String)
			st.Equal([]byte(f), entry.Bytes)
			st.Equal(index%2 == 0, entry.Bool)
			st.Equal(baseDate.Add(time.Duration(index)*time.Hour).Unix(), entry.Time.Unix())
			floatVal += float64(0.1)
		}},
		entryTestCase{ds: ds.Where(goqu.C("bool").IsTrue()).Order(goqu.C("id").Asc()), len: 5, check: func(entry entry, _ int) {
			st.True(entry.Bool)
		}},
		entryTestCase{ds: ds.Where(goqu.C("int").Gt(4)).Order(goqu.C("id").Asc()), len: 5, check: func(entry entry, _ int) {
			st.True(entry.Int > 4)
		}},
		entryTestCase{ds: ds.Where(goqu.C("int").Gte(5)).Order(goqu.C("id").Asc()), len: 5, check: func(entry entry, _ int) {
			st.True(entry.Int >= 5)
		}},
		entryTestCase{ds: ds.Where(goqu.C("int").Lt(5)).Order(goqu.C("id").Asc()), len: 5, check: func(entry entry, _ int) {
			st.True(entry.Int < 5)
		}},
		entryTestCase{ds: ds.Where(goqu.C("int").Lte(4)).Order(goqu.C("id").Asc()), len: 5, check: func(entry entry, _ int) {
			st.True(entry.Int <= 4)
		}},
		entryTestCase{ds: ds.Where(goqu.C("int").Between(goqu.Range(3, 6))).Order(goqu.C("id").Asc()), len: 4, check: func(entry entry, _ int) {
			st.True(entry.Int >= 3)
			st.True(entry.Int <= 6)
		}},
		entryTestCase{ds: ds.Where(goqu.C("string").Eq("0.100000")).Order(goqu.C("id").Asc()), len: 1, check: func(entry entry, _ int) {
			st.Equal(entry.String, "0.100000")
		}},
		entryTestCase{ds: ds.Where(goqu.C("string").Like("0.1%")).Order(goqu.C("id").Asc()), len: 1, check: func(entry entry, _ int) {
			st.Equal(entry.String, "0.100000")
		}},
		entryTestCase{ds: ds.Where(goqu.C("string").NotLike("0.1%")).Order(goqu.C("id").Asc()), len: 9, check: func(entry entry, _ int) {
			st.NotEqual(entry.String, "0.100000")
		}},
		entryTestCase{ds: ds.Where(goqu.C("string").IsNull()).Order(goqu.C("id").Asc()), len: 0, check: func(_ entry, _ int) {
			st.Fail("Should not have returned any records")
		}},
	)
}

func (st *sqlite3Suite) TestQuery_ValueExpressions() {
	type wrappedEntry struct {
		entry
		BoolValue bool `db:"bool_value"`
	}
	expectedDate, err := time.Parse("2006-01-02T15:04:05.000000000-00:00", "2015-02-22T19:19:55.000000000-00:00")
	st.NoError(err)
	ds := st.db.From("entry").Select(goqu.Star(), goqu.V(true).As("bool_value")).Where(goqu.Ex{"int": 1})
	var we wrappedEntry
	found, err := ds.ScanStruct(&we)
	st.NoError(err)
	st.True(found)
	st.Equal(we, wrappedEntry{
		entry{2, 1, 0.100000, "0.100000", expectedDate, false, []byte("0.100000")},
		true,
	})
}

func (st *sqlite3Suite) TestCollate() {
	// a collation is applied to an expression: case sensitive and insensitive comparison of the same values
	ds := st.db.From("entry")
	count, err := ds.Where(goqu.Collate(goqu.L("'abc'"), "BINARY").Eq("ABC")).Count()
	st.NoError(err)
	st.Equal(int64(0), count)
	count, err = ds.Where(goqu.Collate(goqu.L("'abc'"), "BINARY").Eq("abc")).Count()
	st.NoError(err)
	st.Equal(int64(10), count)
	count, err = ds.Where(goqu.Collate(goqu.L("'abc'"), "NOCASE").Eq("ABC")).Count()
	st.NoError(err)
	st.Equal(int64(10), count)

	// and in ORDER BY
	var last string
	found, err := ds.Select("string").Order(goqu.C("string").Collate("NOCASE").Desc()).ScanVal(&last)
	st.NoError(err)
	st.True(found)
	st.Equal("0.900000", last)
}

func (st *sqlite3Suite) TestCount() {
	ds := st.db.From("entry")
	count, err := ds.Count()
	st.NoError(err)
	st.Equal(int64(10), count)
	count, err = ds.Where(goqu.C("int").Gt(4)).Count()
	st.NoError(err)
	st.Equal(int64(5), count)
	count, err = ds.Where(goqu.C("int").Gte(4)).Count()
	st.NoError(err)
	st.Equal(int64(6), count)
	count, err = ds.Where(goqu.C("string").Like("0.1%")).Count()
	st.NoError(err)
	st.Equal(int64(1), count)
	count, err = ds.Where(goqu.C("string").IsNull()).Count()
	st.NoError(err)
	st.Equal(int64(0), count)
}

func (st *sqlite3Suite) TestInsert() {
	ds := st.db.From("entry")
	now := time.Now()
	e := entry{Int: 10, Float: 1.000000, String: "1.000000", Time: now, Bool: true, Bytes: []byte("1.000000")}
	_, err := ds.Insert().Rows(e).Executor().Exec()
	st.NoError(err)

	var insertedEntry entry
	found, err := ds.Where(goqu.C("int").Eq(10)).ScanStruct(&insertedEntry)
	st.NoError(err)
	st.True(found)
	st.True(insertedEntry.ID > 0)

	entries := []entry{
		{Int: 11, Float: 1.100000, String: "1.100000", Time: now, Bool: false, Bytes: []byte("1.100000")},
		{Int: 12, Float: 1.200000, String: "1.200000", Time: now, Bool: true, Bytes: []byte("1.200000")},
		{Int: 13, Float: 1.300000, String: "1.300000", Time: now, Bool: false, Bytes: []byte("1.300000")},
		{Int: 14, Float: 1.400000, String: "1.400000", Time: now, Bool: true, Bytes: []byte("1.400000")},
		{Int: 14, Float: 1.400000, String: `abc'd"e"f\\gh\n\ri\x00`, Time: now, Bool: true, Bytes: []byte("1.400000")},
	}
	_, err = ds.Insert().Rows(entries).Executor().Exec()
	st.NoError(err)

	var newEntries []entry
	st.NoError(ds.Where(goqu.C("int").In([]uint32{11, 12, 13, 14})).ScanStructs(&newEntries))
	for i, e := range newEntries {
		st.Equal(entries[i].Int, e.Int)
		st.Equal(entries[i].Float, e.Float)
		st.Equal(entries[i].String, e.String)
		st.Equal(entries[i].Time.UTC().Format(mysql.DialectOptions().TimeFormat), e.Time.Format(mysql.DialectOptions().TimeFormat))
		st.Equal(entries[i].Bool, e.Bool)
		st.Equal(entries[i].Bytes, e.Bytes)
	}

	_, err = ds.Insert().Rows(
		entry{Int: 15, Float: 1.500000, String: "1.500000", Time: now, Bool: false, Bytes: []byte("1.500000")},
		entry{Int: 16, Float: 1.600000, String: "1.600000", Time: now, Bool: true, Bytes: []byte("1.600000")},
		entry{Int: 17, Float: 1.700000, String: "1.700000", Time: now, Bool: false, Bytes: []byte("1.700000")},
		entry{Int: 18, Float: 1.800000, String: "1.800000", Time: now, Bool: true, Bytes: []byte("1.800000")},
		entry{Int: 18, Float: 1.800000, String: `abc'd"e"f\\gh\n\ri\x00`, Time: now, Bool: true, Bytes: []byte("1.800000")},
	).Executor().Exec()
	st.NoError(err)

	newEntries = newEntries[0:0]
	st.NoError(ds.Where(goqu.C("int").In([]uint32{15, 16, 17, 18})).ScanStructs(&newEntries))
	st.Len(newEntries, 5)
}

func (st *sqlite3Suite) TestInsert_returning() {
	ds := st.db.From("entry")
	now := time.Now()
	e := entry{Int: 10, Float: 1.000000, String: "1.000000", Time: now, Bool: true, Bytes: []byte("1.000000")}
	found, err := ds.Insert().Rows(e).Returning(goqu.Star()).Executor().ScanStruct(&e)
	st.NoError(err)
	st.True(found)
	st.Greater(e.ID, uint32(0))
}

func (st *sqlite3Suite) TestUpdate() {
	ds := st.db.From("entry")
	var e entry
	found, err := ds.Where(goqu.C("int").Eq(9)).Select("id").ScanStruct(&e)
	st.NoError(err)
	st.True(found)
	e.Int = 11
	_, err = ds.Where(goqu.C("id").Eq(e.ID)).Update().Set(e).Executor().Exec()
	st.NoError(err)

	count, err := ds.Where(goqu.C("int").Eq(11)).Count()
	st.NoError(err)
	st.Equal(int64(1), count)
}

func (st *sqlite3Suite) TestUpdateFrom() {
	_, err := st.db.Exec("CREATE TABLE entry_update (id INTEGER PRIMARY KEY, amount INTEGER NOT NULL)")
	st.Require().NoError(err)
	st.T().Cleanup(func() {
		_, err := st.db.Exec("DROP TABLE entry_update")
		st.NoError(err)
	})
	_, err = st.db.Exec("INSERT INTO entry_update (id, amount) VALUES (1, 10), (2, 20), (3, 30)")
	st.Require().NoError(err)

	for _, prepared := range []bool{false, true} {
		for _, tc := range []struct {
			name    string
			source  interface{}
			updated int64
			values  []int
		}{
			{
				name: "table", source: goqu.T("entry_update"), updated: 2,
				values: []int{11, 21, 2, 3, 4, 5, 6, 7, 8, 9},
			},
			{
				name: "subquery",
				source: st.db.From("entry_update").Select("id", "amount").
					Where(goqu.C("amount").Gt(15)).As("entry_update"),
				updated: 1,
				values:  []int{0, 21, 2, 3, 4, 5, 6, 7, 8, 9},
			},
		} {
			st.Run(fmt.Sprintf("%s/prepared=%t", tc.name, prepared), func() {
				_, err := st.db.Exec("UPDATE entry SET `int` = id - 1")
				st.Require().NoError(err)
				result, err := st.db.Update("entry").
					Set(goqu.Record{"int": goqu.L("? + ?", goqu.I("entry_update.amount"), 1)}).
					From(tc.source).
					Where(goqu.I("entry.id").Eq(goqu.I("entry_update.id")), goqu.I("entry_update.amount").Lt(25)).
					Prepared(prepared).Executor().Exec()
				st.Require().NoError(err)
				affected, err := result.RowsAffected()
				st.NoError(err)
				st.Equal(tc.updated, affected)

				var values []int
				st.NoError(st.db.From("entry").Select("int").Order(goqu.C("id").Asc()).ScanVals(&values))
				st.Equal(tc.values, values)
			})
		}
	}
}

func (st *sqlite3Suite) TestUpdateReturning() {
	ds := st.db.From("entry")
	var id uint32
	_, err := ds.
		Where(goqu.C("id").Eq(1)).
		Update().
		Set(goqu.Record{"int": 11}).
		Returning("id").
		Executor().ScanVal(&id)
	st.NoError(err)
	st.GreaterOrEqual(id, uint32(0))
}

func (st *sqlite3Suite) TestTruncate() {
	ds := st.db.From("entry")
	count, err := ds.Count()
	st.NoError(err)
	st.Equal(int64(10), count)

	_, err = ds.Truncate().Executor().Exec()
	st.NoError(err)

	count, err = ds.Count()
	st.NoError(err)
	st.Equal(int64(0), count)
}

func (st *sqlite3Suite) TestDelete() {
	ds := st.db.From("entry")
	var e entry
	found, err := ds.Where(goqu.C("int").Eq(9)).Select("id").ScanStruct(&e)
	st.NoError(err)
	st.True(found)
	_, err = ds.Where(goqu.C("id").Eq(e.ID)).Delete().Executor().Exec()
	st.NoError(err)

	count, err := ds.Count()
	st.NoError(err)
	st.Equal(int64(9), count)

	var id uint32
	found, err = ds.Where(goqu.C("id").Eq(e.ID)).ScanVal(&id)
	st.NoError(err)
	st.False(found)

	e = entry{}
	found, err = ds.Where(goqu.C("int").Eq(8)).Select("id").ScanStruct(&e)
	st.NoError(err)
	st.True(found)
	st.NotEqual(int64(0), e.ID)

	id = 0
	_, err = ds.Where(goqu.C("id").Eq(e.ID)).Delete().Returning("id").Executor().ScanVal(&id)
	st.NoError(err)
	st.GreaterOrEqual(id, uint32(0))
}

func (st *sqlite3Suite) TestInsert_OnConflictDoNothingTarget() {
	_, err := st.db.Exec("CREATE TABLE conflict_target (id INTEGER PRIMARY KEY, u INTEGER NOT NULL UNIQUE)")
	st.Require().NoError(err)
	ds := st.db.From("conflict_target")

	_, err = ds.Insert().Rows(goqu.Record{"id": 1, "u": 1}).Executor().Exec()
	st.Require().NoError(err)

	// violation of the targeted constraint is ignored
	_, err = ds.Insert().
		Rows(goqu.Record{"id": 1, "u": 2}).
		OnConflict(goqu.DoNothing().SetCols(exp.NewColumnListExpression("id"))).
		Executor().Exec()
	st.NoError(err)

	// violation of a different constraint is NOT ignored (no INSERT OR IGNORE)
	_, err = ds.Insert().
		Rows(goqu.Record{"id": 2, "u": 1}).
		OnConflict(goqu.DoNothing().SetCols(exp.NewColumnListExpression("id"))).
		Executor().Exec()
	st.Error(err)

	count, err := ds.Count()
	st.NoError(err)
	st.Equal(int64(1), count)
}

func (st *sqlite3Suite) TestInsert_OnConflict() {
	ds := st.db.From("entry")
	now := time.Now()

	// insert new record with ID = 11
	e := entry{Int: 11, Float: 1.100000, String: "1.100000", Time: now, Bool: false, Bytes: []byte("1.100000")}
	_, err := ds.Insert().Rows(e).OnConflict(goqu.DoNothing()).Executor().Exec()
	st.NoError(err)

	var entryActual entry
	_, err = ds.Where(goqu.C("id").Eq(11)).ScanStruct(&entryActual)
	st.NoError(err)
	st.Equal("1.100000", entryActual.String)

	// duplicate with ON CONFLICT DO NOTHING should not be actually inserted
	_, err = ds.Insert().Rows(
		goqu.Record{
			"id":     11,
			"int":    99999999,
			"float":  "0.99999999",
			"string": "99999999",
			"time":   now,
			"bool":   true,
			"bytes":  []byte("0.99999999"),
		},
	).OnConflict(goqu.DoNothing()).Executor().Exec()
	st.NoError(err)

	_, err = ds.Where(goqu.C("id").Eq(11)).ScanStruct(&entryActual)
	st.NoError(err)
	st.Equal("1.100000", entryActual.String)

	// duplicate with ON CONFLICT (id) DO NOTHING should not be actually inserted
	_, err = ds.Insert().Rows(
		goqu.Record{
			"id":     11,
			"int":    99999999,
			"float":  "99999999",
			"string": "99999999",
			"time":   now,
			"bool":   true,
			"bytes":  []byte("0.99999999"),
		},
	).OnConflict(goqu.DoNothing().SetCols(exp.NewColumnListExpression("id"))).Executor().Exec()
	st.NoError(err)

	_, err = ds.Where(goqu.C("id").Eq(11)).ScanStruct(&entryActual)
	st.NoError(err)
	st.Equal("1.100000", entryActual.String)

	// UPSERT record with ID primary key value conflict
	_, err = ds.Insert().Rows(
		goqu.Record{
			"id":     11,
			"int":    11,
			"float":  "1.100000",
			"string": "1.100000",
			"time":   now,
			"bool":   true,
			"bytes":  []byte("1.100000"),
		},
	).OnConflict(goqu.DoUpdate("id", goqu.Record{"string": "upsert"})).Executor().Exec()
	st.NoError(err)

	_, err = ds.Where(goqu.C("id").Eq(11)).ScanStruct(&entryActual)
	st.NoError(err)
	st.Equal("upsert", entryActual.String)

	// Test DoUpdate with WHERE clause
	entries := []entry{
		{Int: 8, Float: 6.100000, String: "6.100000", Time: now, Bytes: []byte("6.100000")},
		{Int: 9, Float: 7.200000, String: "7.200000", Time: now, Bytes: []byte("7.200000")},
	}
	_, err = ds.Insert().
		Rows(entries).
		OnConflict(goqu.DoUpdate("id", goqu.Record{"string": "upsert"}).Where(goqu.C("id").Eq(11))).
		Executor().Exec()
	st.NoError(err)

	// Verify the record with ID=11 was updated (DoUpdate worked)
	_, err = ds.Where(goqu.C("id").Eq(11)).ScanStruct(&entryActual)
	st.NoError(err)
	st.Equal("upsert", entryActual.String)
}

func (st *sqlite3Suite) TestInsert_OnConflictTargets() {
	_, err := st.db.Exec(`
		DROP TABLE IF EXISTS conflict_targets;
		CREATE TABLE conflict_targets (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			a INTEGER NOT NULL,
			b INTEGER NOT NULL,
			val TEXT NOT NULL,
			slug TEXT,
			kind TEXT,
			UNIQUE (a, b)
		);
		CREATE UNIQUE INDEX conflict_targets_slug_live ON conflict_targets (slug) WHERE kind = 'live'`)
	st.Require().NoError(err)

	ds := st.db.From("conflict_targets")
	for i, prepared := range []bool{false, true} {
		a := i + 1
		ins := ds.Prepared(prepared).Insert()
		_, err = ins.Rows(goqu.Record{"a": a, "b": 1, "val": "initial"}).Executor().Exec()
		st.Require().NoError(err)

		_, err = ins.Rows(goqu.Record{"a": a, "b": 1, "val": "ignored"}).
			OnConflict(goqu.DoNothing().TargetCols("a", "b")).Executor().Exec()
		st.NoError(err)

		_, err = ins.Rows(goqu.Record{"a": a, "b": 1, "val": "updated"}).
			OnConflict(goqu.DoUpdateSet(goqu.Record{"val": goqu.L("EXCLUDED.val")}).TargetCols("a", "b")).
			Executor().Exec()
		st.NoError(err)

		var got string
		_, err = ds.Select("val").Where(goqu.Ex{"a": a, "b": 1}).ScanVal(&got)
		st.NoError(err)
		st.Equal("updated", got)

		// Partial unique index predicate (SQLite rejects bind parameters in ON CONFLICT ... WHERE ...).
		slug := fmt.Sprintf("slug-%d", a)
		_, err = ins.Rows(goqu.Record{"a": a + 10, "b": 1, "val": "v1", "slug": slug, "kind": "live"}).
			Executor().Exec()
		st.Require().NoError(err)

		_, err = ins.Rows(goqu.Record{"a": a + 20, "b": 1, "val": "v2", "slug": slug, "kind": "live"}).
			OnConflict(goqu.DoNothing().TargetCols("slug").TargetWhere(goqu.C("kind").Eq("live"))).
			Executor().Exec()
		st.NoError(err)

		_, err = ins.Rows(goqu.Record{"a": a + 20, "b": 1, "val": "v3", "slug": slug, "kind": "live"}).
			OnConflict(goqu.DoUpdateSet(goqu.Record{"val": "v3"}).
				TargetCols("slug").TargetWhere(goqu.C("kind").Eq("live"))).
			Executor().Exec()
		st.NoError(err)

		_, err = ds.Select("val").Where(goqu.Ex{"slug": slug, "kind": "live"}).ScanVal(&got)
		st.NoError(err)
		st.Equal("v3", got)
	}
}

// A negative number after a minus sign used to start a "--" comment that removed the rest of the line.
func (st *sqlite3Suite) TestNegativeNumberAfterMinus() {
	for _, prepared := range []bool{false, true} {
		st.Run(fmt.Sprintf("prepared=%v", prepared), func() {
			st.SetupTest()
			ds := st.db.From("entry").Prepared(prepared)

			// the comment removed the WHERE clause, so every row was updated
			res, err := ds.Update().
				Set(goqu.Record{"int": goqu.L("int-?", -100)}).
				Where(goqu.C("id").Eq(1)).
				Executor().Exec()
			st.Require().NoError(err)
			affected, err := res.RowsAffected()
			st.Require().NoError(err)
			st.Equal(int64(1), affected)
			var got int
			_, err = ds.Select("int").Where(goqu.C("id").Eq(1)).ScanVal(&got)
			st.Require().NoError(err)
			st.Equal(100, got)

			// the comment removed the opening quote of the string, so the text after the newline ran as SQL
			var vals []string
			err = ds.Select("string").
				Where(goqu.L("(int-? > 0 AND string = ?)", -1, "x\n> 0) UNION SELECT name FROM sqlite_master --")).
				ScanVals(&vals)
			st.Require().NoError(err)
			st.Empty(vals)
		})
	}
}

func (st *sqlite3Suite) TestInterpolatedBytesWithNUL() {
	want := []byte("a\x00b")
	var got []byte
	found, err := st.db.Select(goqu.L("?", want)).ScanVal(&got)
	st.NoError(err)
	st.True(found)
	st.Equal(want, got)
}

func TestSqlite3Suite(t *testing.T) {
	suite.Run(t, new(sqlite3Suite))
}
