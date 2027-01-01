package sqlite3_test

import (
	"regexp"
	"testing"

	"github.com/doug-martin/goqu/v9"
	"github.com/doug-martin/goqu/v9/exp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/suite"
)

type (
	sqlite3DialectSuite struct {
		suite.Suite
	}
	sqlTestCase struct {
		ds         exp.SQLExpression
		sql        string
		err        string
		isPrepared bool
		args       []interface{}
	}
)

func (sds *sqlite3DialectSuite) GetDs(table string) *goqu.SelectDataset {
	return goqu.Dialect("sqlite3").From(table)
}

func (sds *sqlite3DialectSuite) assertSQL(cases ...sqlTestCase) {
	for i, c := range cases {
		actualSQL, actualArgs, err := c.ds.ToSQL()
		if c.err == "" {
			sds.NoError(err, "test case %d failed", i)
		} else {
			sds.EqualError(err, c.err, "test case %d failed", i)
		}
		sds.Equal(c.sql, actualSQL, "test case %d failed", i)
		if c.isPrepared && c.args != nil || len(c.args) > 0 {
			sds.Equal(c.args, actualArgs, "test case %d failed", i)
		} else {
			sds.Empty(actualArgs, "test case %d failed", i)
		}
	}
}

func (sds *sqlite3DialectSuite) TestIdentifiers() {
	ds := sds.GetDs("test")
	sds.assertSQL(
		sqlTestCase{ds: ds.Select(
			"a",
			goqu.I("a.b.c"),
			goqu.I("c.d"),
			goqu.C("test").As("test"),
		), sql: "SELECT `a`, `a`.`b`.`c`, `c`.`d`, `test` AS `test` FROM `test`"},
	)
}

func (sds *sqlite3DialectSuite) TestUpdateSQL_multipleTables() {
	ds := sds.GetDs("test").Update().
		Set(goqu.Record{"foo": "bar"}).
		From("test_2").
		Where(goqu.I("test.id").Eq(goqu.I("test_2.test_id")))
	subquery := sds.GetDs("test_2").Select("test_id").Where(goqu.C("foo").Eq("baz")).As("other")
	dsWithSubquery := sds.GetDs("test").Update().
		Set(goqu.Record{"foo": "bar"}).
		From(subquery).
		Where(goqu.I("test.id").Eq(goqu.I("other.test_id")), goqu.I("test.id").Gt(10))
	sds.assertSQL(
		sqlTestCase{
			ds:  ds,
			sql: "UPDATE `test` SET `foo`='bar' FROM `test_2` WHERE (`test`.`id` = `test_2`.`test_id`)",
		},
		sqlTestCase{
			ds:         ds.Prepared(true),
			sql:        "UPDATE `test` SET `foo`=? FROM `test_2` WHERE (`test`.`id` = `test_2`.`test_id`)",
			isPrepared: true,
			args:       []interface{}{"bar"},
		},
		sqlTestCase{
			ds: dsWithSubquery,
			sql: "UPDATE `test` SET `foo`='bar' FROM " +
				"(SELECT `test_id` FROM `test_2` WHERE (`foo` = 'baz')) AS `other` " +
				"WHERE ((`test`.`id` = `other`.`test_id`) AND (`test`.`id` > 10))",
		},
		sqlTestCase{
			ds: dsWithSubquery.Prepared(true),
			sql: "UPDATE `test` SET `foo`=? FROM " +
				"(SELECT `test_id` FROM `test_2` WHERE (`foo` = ?)) AS `other` " +
				"WHERE ((`test`.`id` = `other`.`test_id`) AND (`test`.`id` > ?))",
			isPrepared: true,
			args:       []interface{}{"bar", "baz", int64(10)},
		},
	)
}

func (sds *sqlite3DialectSuite) TestTruncate() {
	ds := goqu.Dialect("sqlite3").From("test")
	sds.assertSQL(
		sqlTestCase{ds: ds.Truncate(), sql: "DELETE FROM `test`"},
		// CASCADE and RESTRICT do not apply to DELETE and are dropped.
		sqlTestCase{ds: ds.Truncate().Cascade(), sql: "DELETE FROM `test`"},
		sqlTestCase{ds: ds.Truncate().Restrict(), sql: "DELETE FROM `test`"},
	)
}

func (sds *sqlite3DialectSuite) TestInsertFromSelectOnConflict() {
	ds := goqu.Dialect("sqlite3").Insert("a").OnConflict(goqu.DoNothing().TargetCols("id"))
	b := sds.GetDs("b")
	sds.assertSQL(
		// without a WHERE clause SQLite parses the ON of the ON CONFLICT clause as a join condition
		sqlTestCase{
			ds:  ds.FromQuery(b),
			sql: "INSERT INTO `a` SELECT * FROM (SELECT * FROM `b`) WHERE 1 ON CONFLICT  (`id`) DO NOTHING ",
		},
		sqlTestCase{
			ds:  ds.Cols("id").FromQuery(b.Select("id")),
			sql: "INSERT INTO `a` (`id`) SELECT * FROM (SELECT `id` FROM `b`) WHERE 1 ON CONFLICT  (`id`) DO NOTHING ",
		},
		sqlTestCase{
			ds:  ds.Rows(b.Where(goqu.C("id").Gt(1))),
			sql: "INSERT INTO `a` SELECT * FROM `b` WHERE (`id` > 1) ON CONFLICT  (`id`) DO NOTHING ",
		},
		sqlTestCase{
			ds: ds.FromQuery(b.Where(goqu.C("id").Gt(1)).Union(b)),
			sql: "INSERT INTO `a` SELECT * FROM (SELECT * FROM `b` WHERE (`id` > 1) UNION SELECT * FROM `b`) WHERE 1" +
				" ON CONFLICT  (`id`) DO NOTHING ",
		},
		sqlTestCase{
			ds:  ds.FromQuery(b.Order(goqu.C("id").Asc())),
			sql: "INSERT INTO `a` SELECT * FROM `b` ORDER BY `id` ASC ON CONFLICT  (`id`) DO NOTHING ",
		},
		sqlTestCase{ds: ds.ClearOnConflict().FromQuery(b), sql: "INSERT INTO `a` SELECT * FROM `b`"},
	)
}

func (sds *sqlite3DialectSuite) TestCompoundExpressions() {
	ds1 := sds.GetDs("test").Select("a")
	ds2 := sds.GetDs("test2").Select("b")
	sds.assertSQL(
		sqlTestCase{ds: ds1.Union(ds2), sql: "SELECT `a` FROM `test` UNION SELECT `b` FROM `test2`"},
		sqlTestCase{ds: ds1.UnionAll(ds2), sql: "SELECT `a` FROM `test` UNION ALL SELECT `b` FROM `test2`"},
		sqlTestCase{ds: ds1.Intersect(ds2), sql: "SELECT `a` FROM `test` INTERSECT SELECT `b` FROM `test2`"},
	)
}

func (sds *sqlite3DialectSuite) TestLiteralString() {
	ds := sds.GetDs("test")
	sds.assertSQL(
		sqlTestCase{ds: ds.Where(goqu.C("a").Eq("test")), sql: "SELECT * FROM `test` WHERE (`a` = 'test')"},
		sqlTestCase{ds: ds.Where(goqu.C("a").Eq("test'test")), sql: "SELECT * FROM `test` WHERE (`a` = 'test''test')"},
		sqlTestCase{ds: ds.Where(goqu.C("a").Eq(`test"test`)), sql: "SELECT * FROM `test` WHERE (`a` = 'test\"test')"},
		sqlTestCase{ds: ds.Where(goqu.C("a").Eq(`test\test`)), sql: "SELECT * FROM `test` WHERE (`a` = 'test\\test')"},
		sqlTestCase{ds: ds.Where(goqu.C("a").Eq("test\ntest")), sql: "SELECT * FROM `test` WHERE (`a` = 'test\ntest')"},
		sqlTestCase{ds: ds.Where(goqu.C("a").Eq("test\rtest")), sql: "SELECT * FROM `test` WHERE (`a` = 'test\rtest')"},
		sqlTestCase{ds: ds.Where(goqu.C("a").Eq("test\x00test")), sql: "SELECT * FROM `test` WHERE (`a` = 'test\x00test')"},
		sqlTestCase{ds: ds.Where(goqu.C("a").Eq("test\x1atest")), sql: "SELECT * FROM `test` WHERE (`a` = 'test\x1atest')"},
	)
}

func (sds *sqlite3DialectSuite) TestLiteralBytes() {
	ds := sds.GetDs("test")
	sds.assertSQL(
		sqlTestCase{ds: ds.Where(goqu.C("a").Eq([]byte("test"))), sql: "SELECT * FROM `test` WHERE (`a` = 'test')"},
		sqlTestCase{ds: ds.Where(goqu.C("a").Eq([]byte("test'test"))), sql: "SELECT * FROM `test` WHERE (`a` = 'test''test')"},
		sqlTestCase{ds: ds.Where(goqu.C("a").Eq([]byte(`test"test`))), sql: "SELECT * FROM `test` WHERE (`a` = 'test\"test')"},
		sqlTestCase{ds: ds.Where(goqu.C("a").Eq([]byte(`test\test`))), sql: "SELECT * FROM `test` WHERE (`a` = 'test\\test')"},
		sqlTestCase{ds: ds.Where(goqu.C("a").Eq([]byte("test\ntest"))), sql: "SELECT * FROM `test` WHERE (`a` = 'test\ntest')"},
		sqlTestCase{ds: ds.Where(goqu.C("a").Eq([]byte("test\rtest"))), sql: "SELECT * FROM `test` WHERE (`a` = 'test\rtest')"},
		sqlTestCase{ds: ds.Where(goqu.C("a").Eq([]byte("test\x00test"))), sql: "SELECT * FROM `test` WHERE (`a` = X'746573740074657374')"},
		sqlTestCase{ds: ds.Where(goqu.C("a").Eq([]byte("test\x1atest"))), sql: "SELECT * FROM `test` WHERE (`a` = 'test\x1atest')"},
	)
}

func (sds *sqlite3DialectSuite) TestBooleanOperations() {
	ds := sds.GetDs("test")
	sds.assertSQL(
		sqlTestCase{ds: ds.Where(goqu.C("a").Eq(true)), sql: "SELECT * FROM `test` WHERE (`a` IS 1)"},
		sqlTestCase{ds: ds.Where(goqu.C("a").Eq(false)), sql: "SELECT * FROM `test` WHERE (`a` IS 0)"},
		sqlTestCase{ds: ds.Where(goqu.C("a").Is(true)), sql: "SELECT * FROM `test` WHERE (`a` IS 1)"},
		sqlTestCase{ds: ds.Where(goqu.C("a").Is(false)), sql: "SELECT * FROM `test` WHERE (`a` IS 0)"},
		sqlTestCase{ds: ds.Where(goqu.C("a").IsTrue()), sql: "SELECT * FROM `test` WHERE (`a` IS 1)"},
		sqlTestCase{ds: ds.Where(goqu.C("a").IsFalse()), sql: "SELECT * FROM `test` WHERE (`a` IS 0)"},
		sqlTestCase{ds: ds.Where(goqu.C("a").Neq(true)), sql: "SELECT * FROM `test` WHERE (`a` IS NOT 1)"},
		sqlTestCase{ds: ds.Where(goqu.C("a").Neq(false)), sql: "SELECT * FROM `test` WHERE (`a` IS NOT 0)"},
		sqlTestCase{ds: ds.Where(goqu.C("a").IsNot(true)), sql: "SELECT * FROM `test` WHERE (`a` IS NOT 1)"},
		sqlTestCase{ds: ds.Where(goqu.C("a").IsNot(false)), sql: "SELECT * FROM `test` WHERE (`a` IS NOT 0)"},
		sqlTestCase{ds: ds.Where(goqu.C("a").IsNotTrue()), sql: "SELECT * FROM `test` WHERE (`a` IS NOT 1)"},
		sqlTestCase{ds: ds.Where(goqu.C("a").IsNotFalse()), sql: "SELECT * FROM `test` WHERE (`a` IS NOT 0)"},
		sqlTestCase{ds: ds.Where(goqu.C("a").Like("a%")), sql: "SELECT * FROM `test` WHERE (`a` LIKE 'a%')"},
		sqlTestCase{ds: ds.Where(goqu.C("a").NotLike("a%")), sql: "SELECT * FROM `test` WHERE (`a` NOT LIKE 'a%')"},
		sqlTestCase{ds: ds.Where(goqu.C("a").ILike("a%")), sql: "SELECT * FROM `test` WHERE (`a` LIKE 'a%')"},
		sqlTestCase{ds: ds.Where(goqu.C("a").NotILike("a%")), sql: "SELECT * FROM `test` WHERE (`a` NOT LIKE 'a%')"},
		sqlTestCase{ds: ds.Where(goqu.C("a").Like(regexp.MustCompile("[ab]"))), sql: "SELECT * FROM `test` WHERE (`a` REGEXP '[ab]')"},
		sqlTestCase{ds: ds.Where(goqu.C("a").NotLike(regexp.MustCompile("[ab]"))), sql: "SELECT * FROM `test` WHERE (`a` NOT REGEXP '[ab]')"},
		sqlTestCase{ds: ds.Where(goqu.C("a").ILike(regexp.MustCompile("[ab]"))), sql: "SELECT * FROM `test` WHERE (`a` REGEXP '[ab]')"},
		sqlTestCase{ds: ds.Where(goqu.C("a").NotILike(regexp.MustCompile("[ab]"))), sql: "SELECT * FROM `test` WHERE (`a` NOT REGEXP '[ab]')"},
	)
}

func (sds *sqlite3DialectSuite) TestBitwiseOperations() {
	col := goqu.C("a")
	ds := sds.GetDs("test")
	sds.assertSQL(
		sqlTestCase{ds: ds.Where(col.BitwiseInversion()), err: "goqu: bitwise operator 'Inversion' not supported"},
		sqlTestCase{ds: ds.Where(col.BitwiseAnd(1)), sql: "SELECT * FROM `test` WHERE (`a` & 1)"},
		sqlTestCase{ds: ds.Where(col.BitwiseOr(1)), sql: "SELECT * FROM `test` WHERE (`a` | 1)"},
		sqlTestCase{ds: ds.Where(col.BitwiseXor(1)), err: "goqu: bitwise operator 'XOR' not supported"},
		sqlTestCase{ds: ds.Where(col.BitwiseLeftShift(1)), sql: "SELECT * FROM `test` WHERE (`a` << 1)"},
		sqlTestCase{ds: ds.Where(col.BitwiseRightShift(1)), sql: "SELECT * FROM `test` WHERE (`a` >> 1)"},
	)
}

func (sds *sqlite3DialectSuite) TestForUpdate() {
	ds := sds.GetDs("test")
	sds.assertSQL(
		sqlTestCase{ds: ds.Where(goqu.C("a").Eq(1)).ForUpdate(goqu.Wait), sql: "SELECT * FROM `test` WHERE (`a` = 1)"},
		sqlTestCase{ds: ds.Where(goqu.C("a").Eq(1)).ForUpdate(goqu.NoWait), sql: "SELECT * FROM `test` WHERE (`a` = 1)"},
	)
}

func TestDatasetAdapterSuite(t *testing.T) {
	suite.Run(t, new(sqlite3DialectSuite))
}

func TestInsertOnConflictDoNothingTarget(t *testing.T) {
	ds := goqu.Dialect("sqlite3").Insert("test").
		Rows(goqu.Record{"a": "a"}).
		OnConflict(goqu.DoNothing().SetCols(exp.NewColumnListExpression("a")))
	sql, args, err := ds.ToSQL()
	assert.NoError(t, err)
	assert.Equal(t, "INSERT INTO `test` (`a`) VALUES ('a') ON CONFLICT  (`a`) DO NOTHING ", sql)
	assert.Empty(t, args)

	sql, args, err = ds.Prepared(true).ToSQL()
	assert.NoError(t, err)
	assert.Equal(t, "INSERT INTO `test` (`a`) VALUES (?) ON CONFLICT  (`a`) DO NOTHING ", sql)
	assert.Equal(t, []any{"a"}, args)

	// The sqlite3 dialect's conflict fragments carry their own spacing (" ON CONFLICT ", " DO NOTHING "), which is why
	// the SQL below has a double space and a trailing space. It is valid SQL and kept for output compatibility.
	upd := goqu.Record{"b": goqu.L("EXCLUDED.b")}
	ds2 := goqu.Dialect("sqlite3").Insert("test").Rows(goqu.Record{"a": 1, "b": 2})

	sql, _, err = ds2.OnConflict(goqu.DoNothing().TargetCols("a", "b").TargetWhere(goqu.C("c").IsNull())).ToSQL()
	assert.NoError(t, err)
	assert.Equal(t, "INSERT INTO `test` (`a`, `b`) VALUES (1, 2) ON CONFLICT  (`a`, `b`) WHERE (`c` IS NULL) DO NOTHING ", sql)

	sql, _, err = ds2.OnConflict(goqu.DoUpdateSet(upd).TargetCols("a", "b")).ToSQL()
	assert.NoError(t, err)
	assert.Equal(t, "INSERT INTO `test` (`a`, `b`) VALUES (1, 2) ON CONFLICT  (`a`, `b`) DO UPDATE SET `b`=EXCLUDED.b", sql)

	_, _, err = ds2.OnConflict(goqu.DoNothing().OnConstraint("k")).ToSQL()
	assert.EqualError(t, err, "goqu: dialect does not support ON CONFLICT ON CONSTRAINT [dialect=sqlite3]")

	_, _, err = ds2.OnConflict(goqu.DoUpdateSet(upd).OnConstraint("k")).ToSQL()
	assert.EqualError(t, err, "goqu: dialect does not support ON CONFLICT ON CONSTRAINT [dialect=sqlite3]")
}

func TestInsertDefaultValues(t *testing.T) {
	t.Parallel()

	sql, args, err := goqu.Dialect("sqlite3").Insert("test").Rows(goqu.Record{}).ToSQL()
	assert.NoError(t, err)
	assert.Empty(t, args)
	assert.Equal(t, "INSERT INTO `test` DEFAULT VALUES", sql)
}

func TestIdentifierEscapesBackticks(t *testing.T) {
	t.Parallel()

	sql, _, err := goqu.Dialect("sqlite3").From(goqu.T("a`b")).ToSQL()
	assert.NoError(t, err)
	assert.Equal(t, "SELECT * FROM `a``b`", sql)
}

func TestValuesTable(t *testing.T) {
	dialect := goqu.Dialect("sqlite3")

	sql, _, err := dialect.From(goqu.Values([]any{1, "a"}).As("t")).ToSQL()
	assert.NoError(t, err)
	assert.Equal(t, "SELECT * FROM (VALUES (1, 'a')) AS `t`", sql)

	_, _, err = dialect.From(goqu.Values([]any{1, "a"}).As("t", "id", "name")).ToSQL()
	assert.EqualError(t, err, "goqu: dialect does not support naming the columns of a VALUES table [dialect=sqlite3]")
}

func TestDeleteUsingNotSupported(t *testing.T) {
	_, _, err := goqu.Dialect("sqlite3").Delete("a").Using("b").ToSQL()
	assert.EqualError(t, err, "goqu: dialect does not support USING on DELETE [dialect=sqlite3]")
}

func TestTableHintsNotSupported(t *testing.T) {
	_, _, err := goqu.Dialect("sqlite3").From(goqu.Hinted("test", "NOLOCK")).ToSQL()
	assert.EqualError(t, err, "goqu: dialect does not support table hints [dialect=sqlite3]")
}
