package sqlgen

import (
	"fmt"
	"time"

	"github.com/doug-martin/goqu/v9/exp"
)

type (
	SQLFragmentType   int
	SQLDialectOptions struct {
		// Set to true if the dialect supports ORDER BY expressions in DELETE statements (DEFAULT=false)
		SupportsOrderByOnDelete bool
		// Set to true to return an error, instead of silently dropping the clause, when ORDER BY is used on a
		// DELETE and SupportsOrderByOnDelete is false (DEFAULT=false)
		ErrorOnUnsupportedOrderByOnDelete bool
		// Set to true if the dialect supports DELETE ... USING (DEFAULT=false). DeleteSQLOrder must also contain
		// DeleteUsingSQLFragment, otherwise the clause is rejected with an error instead of being dropped.
		SupportsDeleteUsing bool
		// The SQL USING fragment for DELETE statements (DEFAULT=[]byte(" USING"))
		DeleteUsingFragment []byte
		// Set to true if the dialect supports table hint for DELETE statements (DELETE t FROM t ...), DEFAULT=false
		SupportsDeleteTableHint bool
		// Set to true if the dialect supports ORDER BY expressions in UPDATE statements (DEFAULT=false)
		SupportsOrderByOnUpdate bool
		// Set to true if the dialect supports LIMIT expressions in DELETE statements (DEFAULT=false)
		SupportsLimitOnDelete bool
		// Set to true if the dialect supports LIMIT expressions in UPDATE statements (DEFAULT=false)
		SupportsLimitOnUpdate bool
		// Set to true if the dialect supports RETURN expressions (DEFAULT=true)
		SupportsReturn bool
		// Set to true if the dialect supports Conflict Target (DEFAULT=true)
		SupportsConflictTarget bool
		// Set to true if the dialect supports ON CONFLICT ON CONSTRAINT <name> (DEFAULT=true)
		SupportsConflictOnConstraint bool
		// Set to true if the dialect supports Conflict Target (DEFAULT=true)
		SupportsConflictUpdateWhere bool
		// Set to true if the dialect supports Insert Ignore syntax (DEFAULT=false)
		SupportsInsertIgnoreSyntax bool
		// Set to true if the dialect supports Common Table Expressions (DEFAULT=true)
		SupportsWithCTE bool
		// Set to true if the dialect supports recursive Common Table Expressions (DEFAULT=true)
		SupportsWithCTERecursive bool
		// Set to true if multiple tables are supported in UPDATE statement. (DEFAULT=true)
		SupportsMultipleUpdateTables bool
		// Set to true if DISTINCT ON is supported (DEFAULT=true)
		SupportsDistinctOn bool
		// Set to true if LATERAL queries are supported (DEFAULT=true)
		SupportsLateral bool
		// Set to true if the dialect supports QUALIFY expressions, e.g. Teradata, Snowflake, BigQuery (DEFAULT=false).
		// None of the built in dialects enable it: register your own dialect with it set to true.
		SupportsQualify bool
		// Set to false if the dialect does not require expressions to be wrapped in parens (DEFAULT=true)
		WrapCompoundsInParens bool

		// Set to true if an INSERT ... SELECT needs a WHERE clause before an ON CONFLICT clause (e.g. sqlite3, which parses
		// the ON as a join condition otherwise). A query that could end with its FROM clause is written as
		// SELECT * FROM (query) WHERE 1.
		// (DEFAULT=false)
		InsertSelectOnConflictNeedsWhere bool

		// Set to true if window function are supported in SELECT statement. (DEFAULT=true)
		SupportsWindowFunction bool

		// Set to true if the dialect requires join tables in UPDATE to be in a FROM clause (DEFAULT=true).
		UseFromClauseForMultipleUpdateTables bool

		// Surround LIMIT parameter with parentheses, like in MSSQL: SELECT TOP (10) ...
		SurroundLimitWithParentheses bool

		// The UPDATE fragment to use when generating sql. (DEFAULT=[]byte("UPDATE"))
		UpdateClause []byte
		// The INSERT fragment to use when generating sql. (DEFAULT=[]byte("INSERT INTO"))
		InsertClause []byte
		// The INSERT IGNORE INTO fragment to use when generating sql. (DEFAULT=[]byte("INSERT IGNORE INTO"))
		InsertIgnoreClause []byte
		// The SELECT fragment to use when generating sql. (DEFAULT=[]byte("SELECT"))
		SelectClause []byte
		// The DELETE fragment to use when generating sql. (DEFAULT=[]byte("DELETE"))
		DeleteClause []byte
		// The TRUNCATE fragment to use when generating sql. (DEFAULT=[]byte("TRUNCATE"))
		TruncateClause []byte
		// The WITH fragment to use when generating sql. (DEFAULT=[]byte("WITH "))
		WithFragment []byte
		// The RECURSIVE fragment to use when generating sql (after WITH). (DEFAULT=[]byte("RECURSIVE "))
		RecursiveFragment []byte
		// The CASCADE fragment to use when generating sql. (DEFAULT=[]byte(" CASCADE"))
		CascadeFragment []byte
		// The RESTRICT fragment to use when generating sql. (DEFAULT=[]byte(" RESTRICT"))
		RestrictFragment []byte
		// The SQL fragment to use when generating insert sql and using
		// DEFAULT VALUES (e.g. postgres="DEFAULT VALUES", mysql="", sqlite3=""). (DEFAULT=[]byte(" DEFAULT VALUES"))
		DefaultValuesFragment []byte
		// The SQL fragment to use when generating insert sql and listing columns using a VALUES clause
		// (DEFAULT=[]byte(" VALUES "))
		ValuesFragment []byte
		// The SQL fragment to use when generating truncate sql and using the IDENTITY clause
		// (DEFAULT=[]byte(" IDENTITY"))
		IdentityFragment []byte
		// The SQL fragment to use when generating update sql and using the SET clause (DEFAULT=[]byte(" SET "))
		SetFragment []byte
		// The SQL DISTINCT keyword (DEFAULT=[]byte(" DISTINCT "))
		DistinctFragment []byte
		// The SQL RETURNING clause (DEFAULT=[]byte(" RETURNING "))
		ReturningFragment []byte
		// The SQL FROM clause fragment (DEFAULT=[]byte(" FROM"))
		FromFragment []byte
		// The SQL USING join clause fragment (DEFAULT=[]byte(" USING "))
		UsingFragment []byte
		// The SQL ON join clause fragment (DEFAULT=[]byte(" ON "))
		OnFragment []byte
		// The SQL WHERE clause fragment (DEFAULT=[]byte(" WHERE "))
		WhereFragment []byte
		// The SQL GROUP BY clause fragment(DEFAULT=[]byte(" GROUP BY "))
		GroupByFragment []byte
		// The SQL HAVING clause fragment(DEFAULT=[]byte(" HAVING "))
		HavingFragment []byte
		// The SQL QUALIFY clause fragment(DEFAULT=[]byte(" QUALIFY "))
		QualifyFragment []byte
		// The SQL WINDOW clause fragment(DEFAULT=[]byte(" WINDOW "))
		WindowFragment []byte
		// The SQL WINDOW clause PARTITION BY fragment(DEFAULT=[]byte("PARTITION BY "))
		WindowPartitionByFragment []byte
		// The SQL WINDOW clause ORDER BY fragment(DEFAULT=[]byte("ORDER BY "))
		WindowOrderByFragment []byte
		// The SQL WINDOW clause OVER fragment(DEFAULT=[]byte(" OVER "))
		WindowOverFragment []byte
		// The SQL ORDER BY clause fragment(DEFAULT=[]byte(" ORDER BY "))
		OrderByFragment []byte
		// The SQL FETCH fragment(DEFAULT=[]byte(" "))
		FetchFragment []byte
		// When true the OrderWithOffsetFetchSQLFragment always renders OFFSET ... ROWS FETCH ... ROWS ONLY when a limit
		// is set, even when the offset is 0 and when there is no ORDER BY. This is for databases without a LIMIT
		// clause or TOP (e.g. Oracle 19c) where FETCH is the only way to limit rows. Set FetchFragment (e.g.
		// " FETCH NEXT ") as well, the default does not produce valid SQL for this. Do not combine it with
		// SelectWithLimitSQLFragment or LimitSQLFragment in SelectSQLOrder, the limit would be rendered twice.
		// When false OFFSET/FETCH only renders for an offset above 0 and needs an ORDER BY: an offset without one is an
		// error (ErrOffsetRequiresOrder), and a limit without an offset is not rendered (DEFAULT=false)
		AlwaysOffsetFetch bool
		// When true a slice used as a value in an INSERT or an UPDATE renders as an array literal (e.g. '{"a","b"}',
		// an empty slice as '{}' and a nil slice as NULL) instead of a list (e.g. ('a', 'b')). Slices in predicates (e.g.
		// IN) are unaffected, use goqu.Array there. []byte, json.RawMessage, driver.Valuers (e.g. pq.Array) and
		// expressions are never converted (DEFAULT=false)
		SliceAsArray bool
		// The SQL LIMIT BY clause fragment(DEFAULT=[]byte(" LIMIT "))
		LimitFragment []byte
		// The SQL OFFSET BY clause fragment(DEFAULT=[]byte(" OFFSET "))
		OffsetFragment []byte
		// The SQL FOR UPDATE fragment(DEFAULT=[]byte(" FOR UPDATE "))
		ForUpdateFragment []byte
		// The SQL FOR NO KEY UPDATE fragment(DEFAULT=[]byte(" FOR NO KEY UPDATE "))
		ForNoKeyUpdateFragment []byte
		// The SQL FOR SHARE fragment(DEFAULT=[]byte(" FOR SHARE "))
		ForShareFragment []byte
		// The SQL OF fragment(DEFAULT=[]byte("OF "))
		OfFragment []byte
		// The SQL FOR KEY SHARE fragment(DEFAULT=[]byte(" FOR KEY SHARE "))
		ForKeyShareFragment []byte
		// The SQL NOWAIT fragment(DEFAULT=[]byte("NOWAIT"))
		NowaitFragment []byte
		// The SQL SKIP LOCKED fragment(DEFAULT=[]byte("SKIP LOCKED"))
		SkipLockedFragment []byte
		// The SQL AS fragment when aliasing an Expression(DEFAULT=[]byte(" AS "))
		AsFragment []byte
		// The SQL LATERAL fragment used for LATERAL joins
		LateralFragment []byte
		// The quote rune to use when quoting identifiers(DEFAULT='"')
		QuoteRune rune
		// The NULL literal to use when interpolating nulls values (DEFAULT=[]byte("NULL"))
		Null []byte
		// The TRUE literal to use when interpolating bool true values (DEFAULT=[]byte("TRUE"))
		True []byte
		// The FALSE literal to use when interpolating bool false values (DEFAULT=[]byte("FALSE"))
		False []byte
		// The ASC fragment when specifying column order (DEFAULT=[]byte(" ASC"))
		AscFragment []byte
		// The DESC fragment when specifying column order (DEFAULT=[]byte(" DESC"))
		DescFragment []byte
		// The NULLS FIRST fragment when specifying column order (DEFAULT=[]byte(" NULLS FIRST"))
		NullsFirstFragment []byte
		// The NULLS LAST fragment when specifying column order (DEFAULT=[]byte(" NULLS LAST"))
		NullsLastFragment []byte
		// The AND keyword used when joining ExpressionLists (DEFAULT=[]byte(" AND "))
		AndFragment []byte
		// The OR keyword used when joining ExpressionLists (DEFAULT=[]byte(" OR "))
		OrFragment []byte
		// The UNION keyword used when creating compound statements (DEFAULT=[]byte(" UNION "))
		UnionFragment []byte
		// The UNION ALL keyword used when creating compound statements (DEFAULT=[]byte(" UNION ALL "))
		UnionAllFragment []byte
		// The INTERSECT keyword used when creating compound statements (DEFAULT=[]byte(" INTERSECT "))
		IntersectFragment []byte
		// The INTERSECT ALL keyword used when creating compound statements (DEFAULT=[]byte(" INTERSECT ALL "))
		IntersectAllFragment []byte
		// The CAST keyword to use when casting a value (DEFAULT=[]byte("CAST"))
		CastFragment []byte
		// The COLLATE keyword to use when applying a collation, including surrounding whitespace
		// (DEFAULT=[]byte(" COLLATE ")). Dialects not based on DefaultDialectOptions must set this.
		CollateFragment []byte
		// If true collation names are quoted with QuoteRune (e.g. "en_US"), as Postgres requires for case sensitive
		// names. If false the name is written as is, after being checked to be a simple, optionally schema qualified,
		// identifier (letters, digits and '_', not starting with a digit) (DEFAULT=false)
		QuoteCollation bool
		// The CASE keyword to use when when creating a CASE statement (DEFAULT=[]byte("CASE "))
		CaseFragment []byte
		// The WHEN keyword to use when when creating a CASE statement (DEFAULT=[]byte(" WHEN "))
		WhenFragment []byte
		// The THEN keyword to use when when creating a CASE statement (DEFAULT=[]byte(" THEN "))
		ThenFragment []byte
		// The ELSE keyword to use when when creating a CASE statement (DEFAULT=[]byte(" ELSE "))
		ElseFragment []byte
		// The End keyword to use when when creating a CASE statement (DEFAULT=[]byte(" END"))
		EndFragment []byte
		// The quote rune to use when quoting string literals (DEFAULT='\'')
		StringQuote rune
		// The text written before the hex digits of a binary literal when a byte slice that is not valid text is
		// interpolated, e.g. postgres="decode('", sqlserver="0x" (DEFAULT=[]byte("X'"))
		BinaryLiteralPrefix []byte
		// The text written after the hex digits of a binary literal, e.g. postgres="', 'hex')", sqlserver=""
		// (DEFAULT=[]byte("'"))
		BinaryLiteralSuffix []byte
		// Byte values that force a byte slice to be written as a binary literal even when it is valid UTF-8, e.g.
		// postgres and sqlserver={0} because NUL cannot be part of a text literal (DEFAULT=nil)
		BinaryLiteralBytes []byte
		// The text written before a string literal that contains non ASCII characters, e.g. sqlserver="N" so that
		// the value is a unicode (nvarchar) literal (DEFAULT=nil)
		UnicodeStringPrefix []byte
		// The operator to use when setting values in an update statement (DEFAULT='=')
		SetOperatorRune rune
		// The placeholder fragment to use when generating a non interpolated statement (DEFAULT=[]byte"?")
		PlaceHolderFragment []byte
		// Empty string (DEFAULT="")
		EmptyString string
		// Comma rune (DEFAULT=',')
		CommaRune rune
		// Space rune (DEFAULT=' ')
		SpaceRune rune
		// Left paren rune (DEFAULT='(')
		LeftParenRune rune
		// Right paren rune (DEFAULT=')')
		RightParenRune rune
		// Star rune (DEFAULT='*')
		StarRune rune
		// Period rune (DEFAULT='.')
		PeriodRune rune
		// Set to true to include positional argument numbers when creating a prepared statement (Default=false)
		IncludePlaceholderNum bool
		// The time format to use when serializing time.Time (DEFAULT=time.RFC3339Nano)
		TimeFormat string
		// A map used to look up BooleanOperations and their SQL equivalents
		// (Default= map[exp.BooleanOperation][]byte{
		// 		exp.EqOp:             []byte("="),
		// 		exp.NeqOp:            []byte("!="),
		// 		exp.GtOp:             []byte(">"),
		// 		exp.GteOp:            []byte(">="),
		// 		exp.LtOp:             []byte("<"),
		// 		exp.LteOp:            []byte("<="),
		// 		exp.InOp:             []byte("IN"),
		// 		exp.NotInOp:          []byte("NOT IN"),
		// 		exp.IsOp:             []byte("IS"),
		// 		exp.IsNotOp:          []byte("IS NOT"),
		// 		exp.LikeOp:           []byte("LIKE"),
		// 		exp.NotLikeOp:        []byte("NOT LIKE"),
		// 		exp.ILikeOp:          []byte("ILIKE"),
		// 		exp.NotILikeOp:       []byte("NOT ILIKE"),
		// 		exp.RegexpLikeOp:     []byte("~"),
		// 		exp.RegexpNotLikeOp:  []byte("!~"),
		// 		exp.RegexpILikeOp:    []byte("~*"),
		// 		exp.RegexpNotILikeOp: []byte("!~*"),
		// })
		BooleanOperatorLookup map[exp.BooleanOperation][]byte
		// A map used to look up BitwiseOperations and their SQL equivalents
		// (Default=map[exp.BitwiseOperation][]byte{
		// 		exp.BitwiseInversionOp:  []byte("~"),
		// 		exp.BitwiseOrOp:         []byte("|"),
		// 		exp.BitwiseAndOp:        []byte("&"),
		// 		exp.BitwiseXorOp:        []byte("#"),
		// 		exp.BitwiseLeftShiftOp:  []byte("<<"),
		// 		exp.BitwiseRightShiftOp: []byte(">>"),
		// }),
		BitwiseOperatorLookup map[exp.BitwiseOperation][]byte
		// A map used to look up RangeOperations and their SQL equivalents
		// (Default=map[exp.RangeOperation][]byte{
		// 		exp.BetweenOp:    []byte("BETWEEN"),
		// 		exp.NotBetweenOp: []byte("NOT BETWEEN"),
		// 	})
		RangeOperatorLookup map[exp.RangeOperation][]byte
		// A map used to look up JoinTypes and their SQL equivalents
		// (Default= map[exp.JoinType][]byte{
		// 		exp.InnerJoinType:        []byte(" INNER JOIN "),
		// 		exp.FullOuterJoinType:    []byte(" FULL OUTER JOIN "),
		// 		exp.RightOuterJoinType:   []byte(" RIGHT OUTER JOIN "),
		// 		exp.LeftOuterJoinType:    []byte(" LEFT OUTER JOIN "),
		// 		exp.FullJoinType:         []byte(" FULL JOIN "),
		// 		exp.RightJoinType:        []byte(" RIGHT JOIN "),
		// 		exp.LeftJoinType:         []byte(" LEFT JOIN "),
		// 		exp.NaturalJoinType:      []byte(" NATURAL JOIN "),
		// 		exp.NaturalLeftJoinType:  []byte(" NATURAL LEFT JOIN "),
		// 		exp.NaturalRightJoinType: []byte(" NATURAL RIGHT JOIN "),
		// 		exp.NaturalFullJoinType:  []byte(" NATURAL FULL JOIN "),
		// 		exp.CrossJoinType:        []byte(" CROSS JOIN "),
		// 	})
		JoinTypeLookup map[exp.JoinType][]byte
		// Whether or not boolean data type is supported
		BooleanDataTypeSupported bool
		// Whether or not to use literal TRUE or FALSE for IS statements (e.g. IS TRUE or IS 0)
		UseLiteralIsBools bool
		// When true a comparison with a boolean value is written with = and the not equal operator instead of IS and
		// IS NOT, for databases that do not support IS with a boolean (e.g. Trino). It is wrapped in COALESCE so a NULL
		// gives the same value as before ("a" IS TRUE is COALESCE(("a" = TRUE), FALSE), "a" IS NOT TRUE is
		// COALESCE(("a" != TRUE), TRUE)). IS NULL and IS NOT NULL are unchanged (DEFAULT=false)
		UseEqualsForBools bool
		// EscapedRunes is a map of a rune and the corresponding escape sequence in bytes. Used when escaping text
		// types.
		// (Default= map[rune][]byte{
		// 		'\'': []byte("''"),
		// 	})
		EscapedRunes map[rune][]byte

		// If true a VALUES list can be used as a table, e.g. FROM (VALUES (1, 'a')) AS t(id, name) (Default=true)
		SupportsValuesTable bool
		// If true a VALUES table can name its columns, AS t(id, name) (Default=true)
		SupportsValuesTableColumnAliases bool
		// The SQL fragment written before each row of a VALUES table, e.g. ROW for MySQL (Default=[]byte(""))
		ValuesTableRowFragment []byte

		// If true table hints can be written after a table source (see goqu.Hinted) (Default=false)
		SupportsTableHints bool
		// If true table hints are also allowed on an INSERT target, e.g. INSERT INTO "t" WITH (TABLOCK) (Default=false)
		SupportsInsertTableHints bool
		// If true the hints are written as one WITH (hint, hint) list, as SQL Server does, otherwise each hint is
		// written as its own clause separated by a space, as MySQL does (Default=false)
		TableHintsInParens bool

		// The SQL fragment to use for CONFLICT (Default=[]byte(" ON CONFLICT"))
		ConflictFragment []byte
		// The SQL fragment to use for a CONFLICT ON CONSTRAINT target, falling back to " ON CONSTRAINT " when empty
		// (Default=[]byte(" ON CONSTRAINT "))
		ConflictOnConstraintFragment []byte
		// The SQL fragment to use for CONFLICT DO NOTHING (Default=[]byte(" DO NOTHING"))
		ConflictDoNothingFragment []byte
		// The SQL fragment to use for CONFLICT DO UPDATE (Default=[]byte(" DO UPDATE SET"))
		ConflictDoUpdateFragment []byte

		// The order of SQL fragments when creating a SELECT statement
		// (Default=[]SQLFragmentType{
		// 		CommonTableSQLFragment,
		// 		SelectSQLFragment,
		// 		FromSQLFragment,
		// 		JoinSQLFragment,
		// 		WhereSQLFragment,
		// 		GroupBySQLFragment,
		// 		HavingSQLFragment,
		// 		QualifySQLFragment,
		// 		CompoundsSQLFragment,
		// 		OrderSQLFragment,
		// 		LimitSQLFragment,
		// 		OffsetSQLFragment,
		// 		ForSQLFragment,
		// 	})
		SelectSQLOrder []SQLFragmentType

		// The order of SQL fragments when creating an UPDATE statement
		// (Default=[]SQLFragmentType{
		// 		CommonTableSQLFragment,
		// 		UpdateBeginSQLFragment,
		// 		SourcesSQLFragment,
		// 		UpdateSQLFragment,
		// 		WhereSQLFragment,
		// 		OrderSQLFragment,
		// 		LimitSQLFragment,
		// 		ReturningSQLFragment,
		// 	})
		UpdateSQLOrder []SQLFragmentType

		// The order of SQL fragments when creating an INSERT statement
		// (Default=[]SQLFragmentType{
		// 		CommonTableSQLFragment,
		// 		InsertBeingSQLFragment,
		// 		SourcesSQLFragment,
		// 		InsertSQLFragment,
		// 		ReturningSQLFragment,
		// 	})
		InsertSQLOrder []SQLFragmentType

		// The order of SQL fragments when creating a DELETE statement
		// (Default=[]SQLFragmentType{
		// 		CommonTableSQLFragment,
		// 		DeleteBeginSQLFragment,
		// 		FromSQLFragment,
		// 		DeleteUsingSQLFragment,
		// 		WhereSQLFragment,
		// 		OrderSQLFragment,
		// 		LimitSQLFragment,
		// 		ReturningSQLFragment,
		// 	})
		DeleteSQLOrder []SQLFragmentType

		// The order of SQL fragments when creating a TRUNCATE statement
		// (Default=[]SQLFragmentType{
		// 		TruncateSQLFragment,
		// 	})
		TruncateSQLOrder []SQLFragmentType
	}
)

const (
	CommonTableSQLFragment = iota
	SelectSQLFragment
	SelectWithLimitSQLFragment
	FromSQLFragment
	JoinSQLFragment
	WhereSQLFragment
	GroupBySQLFragment
	HavingSQLFragment
	CompoundsSQLFragment
	OrderSQLFragment
	OrderWithOffsetFetchSQLFragment
	LimitSQLFragment
	OffsetSQLFragment
	ForSQLFragment
	UpdateBeginSQLFragment
	SourcesSQLFragment
	IntoSQLFragment
	UpdateSQLFragment
	UpdateFromSQLFragment
	ReturningSQLFragment
	InsertBeingSQLFragment
	InsertSQLFragment
	DeleteBeginSQLFragment
	TruncateSQLFragment
	WindowSQLFragment
	// New fragment types are appended here so the values of the existing ones do not change.
	QualifySQLFragment
	DeleteUsingSQLFragment
)

//nolint:gocyclo // simple type to string conversion
func (sf SQLFragmentType) String() string {
	switch sf {
	case CommonTableSQLFragment:
		return "CommonTableSQLFragment"
	case SelectSQLFragment:
		return "SelectSQLFragment"
	case FromSQLFragment:
		return "FromSQLFragment"
	case JoinSQLFragment:
		return "JoinSQLFragment"
	case WhereSQLFragment:
		return "WhereSQLFragment"
	case GroupBySQLFragment:
		return "GroupBySQLFragment"
	case HavingSQLFragment:
		return "HavingSQLFragment"
	case QualifySQLFragment:
		return "QualifySQLFragment"
	case CompoundsSQLFragment:
		return "CompoundsSQLFragment"
	case OrderSQLFragment:
		return "OrderSQLFragment"
	case LimitSQLFragment:
		return "LimitSQLFragment"
	case OffsetSQLFragment:
		return "OffsetSQLFragment"
	case ForSQLFragment:
		return "ForSQLFragment"
	case UpdateBeginSQLFragment:
		return "UpdateBeginSQLFragment"
	case SourcesSQLFragment:
		return "SourcesSQLFragment"
	case IntoSQLFragment:
		return "IntoSQLFragment"
	case UpdateSQLFragment:
		return "UpdateSQLFragment"
	case UpdateFromSQLFragment:
		return "UpdateFromSQLFragment"
	case ReturningSQLFragment:
		return "ReturningSQLFragment"
	case InsertBeingSQLFragment:
		return "InsertBeingSQLFragment"
	case DeleteBeginSQLFragment:
		return "DeleteBeginSQLFragment"
	case TruncateSQLFragment:
		return "TruncateSQLFragment"
	case WindowSQLFragment:
		return "WindowSQLFragment"
	case DeleteUsingSQLFragment:
		return "DeleteUsingSQLFragment"
	}
	return fmt.Sprintf("%d", sf)
}

//nolint:funlen
func DefaultDialectOptions() *SQLDialectOptions {
	return &SQLDialectOptions{
		SupportsOrderByOnDelete:      false,
		SupportsDeleteTableHint:      false,
		SupportsDeleteUsing:          false,
		DeleteUsingFragment:          []byte(" USING"),
		SupportsOrderByOnUpdate:      false,
		SupportsLimitOnDelete:        false,
		SupportsLimitOnUpdate:        false,
		SupportsReturn:               true,
		SupportsConflictUpdateWhere:  true,
		SupportsInsertIgnoreSyntax:   false,
		SupportsConflictTarget:       true,
		SupportsConflictOnConstraint: true,
		SupportsWithCTE:              true,
		SupportsWithCTERecursive:     true,
		SupportsDistinctOn:           true,
		WrapCompoundsInParens:        true,
		SupportsWindowFunction:       true,
		SupportsLateral:              true,
		SupportsQualify:              false,

		SupportsMultipleUpdateTables:         true,
		UseFromClauseForMultipleUpdateTables: true,

		UpdateClause:                     []byte("UPDATE"),
		InsertClause:                     []byte("INSERT INTO"),
		InsertIgnoreClause:               []byte("INSERT IGNORE INTO"),
		SelectClause:                     []byte("SELECT"),
		DeleteClause:                     []byte("DELETE"),
		TruncateClause:                   []byte("TRUNCATE"),
		WithFragment:                     []byte("WITH "),
		RecursiveFragment:                []byte("RECURSIVE "),
		CascadeFragment:                  []byte(" CASCADE"),
		RestrictFragment:                 []byte(" RESTRICT"),
		DefaultValuesFragment:            []byte(" DEFAULT VALUES"),
		ValuesFragment:                   []byte(" VALUES "),
		IdentityFragment:                 []byte(" IDENTITY"),
		SetFragment:                      []byte(" SET "),
		DistinctFragment:                 []byte("DISTINCT"),
		ReturningFragment:                []byte(" RETURNING "),
		FromFragment:                     []byte(" FROM"),
		UsingFragment:                    []byte(" USING "),
		OnFragment:                       []byte(" ON "),
		WhereFragment:                    []byte(" WHERE "),
		GroupByFragment:                  []byte(" GROUP BY "),
		HavingFragment:                   []byte(" HAVING "),
		WindowFragment:                   []byte(" WINDOW "),
		QualifyFragment:                  []byte(" QUALIFY "),
		WindowPartitionByFragment:        []byte("PARTITION BY "),
		WindowOrderByFragment:            []byte("ORDER BY "),
		WindowOverFragment:               []byte(" OVER "),
		OrderByFragment:                  []byte(" ORDER BY "),
		FetchFragment:                    []byte(" "),
		LimitFragment:                    []byte(" LIMIT "),
		OffsetFragment:                   []byte(" OFFSET "),
		ForUpdateFragment:                []byte(" FOR UPDATE "),
		ForNoKeyUpdateFragment:           []byte(" FOR NO KEY UPDATE "),
		ForShareFragment:                 []byte(" FOR SHARE "),
		ForKeyShareFragment:              []byte(" FOR KEY SHARE "),
		OfFragment:                       []byte("OF "),
		NowaitFragment:                   []byte("NOWAIT"),
		SkipLockedFragment:               []byte("SKIP LOCKED"),
		LateralFragment:                  []byte("LATERAL "),
		AsFragment:                       []byte(" AS "),
		AscFragment:                      []byte(" ASC"),
		DescFragment:                     []byte(" DESC"),
		NullsFirstFragment:               []byte(" NULLS FIRST"),
		NullsLastFragment:                []byte(" NULLS LAST"),
		AndFragment:                      []byte(" AND "),
		OrFragment:                       []byte(" OR "),
		UnionFragment:                    []byte(" UNION "),
		UnionAllFragment:                 []byte(" UNION ALL "),
		IntersectFragment:                []byte(" INTERSECT "),
		IntersectAllFragment:             []byte(" INTERSECT ALL "),
		SupportsTableHints:               false,
		SupportsInsertTableHints:         false,
		TableHintsInParens:               false,
		SupportsValuesTable:              true,
		SupportsValuesTableColumnAliases: true,
		ValuesTableRowFragment:           []byte(""),
		ConflictFragment:                 []byte(" ON CONFLICT"),
		ConflictOnConstraintFragment:     []byte(" ON CONSTRAINT "),
		ConflictDoUpdateFragment:         []byte(" DO UPDATE SET "),
		ConflictDoNothingFragment:        []byte(" DO NOTHING"),
		CastFragment:                     []byte("CAST"),
		CollateFragment:                  []byte(" COLLATE "),
		CaseFragment:                     []byte("CASE "),
		WhenFragment:                     []byte(" WHEN "),
		ThenFragment:                     []byte(" THEN "),
		ElseFragment:                     []byte(" ELSE "),
		EndFragment:                      []byte(" END"),
		Null:                             []byte("NULL"),
		True:                             []byte("TRUE"),
		False:                            []byte("FALSE"),

		PlaceHolderFragment: []byte("?"),
		QuoteRune:           '"',
		StringQuote:         '\'',
		BinaryLiteralPrefix: []byte("X'"),
		BinaryLiteralSuffix: []byte("'"),
		SetOperatorRune:     '=',
		CommaRune:           ',',
		SpaceRune:           ' ',
		LeftParenRune:       '(',
		RightParenRune:      ')',
		StarRune:            '*',
		PeriodRune:          '.',
		EmptyString:         "",

		BooleanOperatorLookup: map[exp.BooleanOperation][]byte{
			exp.EqOp:             []byte("="),
			exp.NeqOp:            []byte("!="),
			exp.GtOp:             []byte(">"),
			exp.GteOp:            []byte(">="),
			exp.LtOp:             []byte("<"),
			exp.LteOp:            []byte("<="),
			exp.InOp:             []byte("IN"),
			exp.NotInOp:          []byte("NOT IN"),
			exp.IsOp:             []byte("IS"),
			exp.IsNotOp:          []byte("IS NOT"),
			exp.LikeOp:           []byte("LIKE"),
			exp.NotLikeOp:        []byte("NOT LIKE"),
			exp.ILikeOp:          []byte("ILIKE"),
			exp.NotILikeOp:       []byte("NOT ILIKE"),
			exp.RegexpLikeOp:     []byte("~"),
			exp.RegexpNotLikeOp:  []byte("!~"),
			exp.RegexpILikeOp:    []byte("~*"),
			exp.RegexpNotILikeOp: []byte("!~*"),
		},
		BitwiseOperatorLookup: map[exp.BitwiseOperation][]byte{
			exp.BitwiseInversionOp:  []byte("~"),
			exp.BitwiseOrOp:         []byte("|"),
			exp.BitwiseAndOp:        []byte("&"),
			exp.BitwiseXorOp:        []byte("#"),
			exp.BitwiseLeftShiftOp:  []byte("<<"),
			exp.BitwiseRightShiftOp: []byte(">>"),
		},
		RangeOperatorLookup: map[exp.RangeOperation][]byte{
			exp.BetweenOp:    []byte("BETWEEN"),
			exp.NotBetweenOp: []byte("NOT BETWEEN"),
		},
		JoinTypeLookup: map[exp.JoinType][]byte{
			exp.InnerJoinType:        []byte(" INNER JOIN "),
			exp.FullOuterJoinType:    []byte(" FULL OUTER JOIN "),
			exp.RightOuterJoinType:   []byte(" RIGHT OUTER JOIN "),
			exp.LeftOuterJoinType:    []byte(" LEFT OUTER JOIN "),
			exp.FullJoinType:         []byte(" FULL JOIN "),
			exp.RightJoinType:        []byte(" RIGHT JOIN "),
			exp.LeftJoinType:         []byte(" LEFT JOIN "),
			exp.NaturalJoinType:      []byte(" NATURAL JOIN "),
			exp.NaturalLeftJoinType:  []byte(" NATURAL LEFT JOIN "),
			exp.NaturalRightJoinType: []byte(" NATURAL RIGHT JOIN "),
			exp.NaturalFullJoinType:  []byte(" NATURAL FULL JOIN "),
			exp.CrossJoinType:        []byte(" CROSS JOIN "),
			exp.CustomJoinType:       []byte(" "), // Users need to fill in the join statement themselves
		},

		TimeFormat: time.RFC3339Nano,

		BooleanDataTypeSupported: true,
		UseLiteralIsBools:        true,

		EscapedRunes: map[rune][]byte{
			'\'': []byte("''"),
		},

		SelectSQLOrder: []SQLFragmentType{
			CommonTableSQLFragment,
			SelectSQLFragment,
			FromSQLFragment,
			JoinSQLFragment,
			WhereSQLFragment,
			GroupBySQLFragment,
			HavingSQLFragment,
			QualifySQLFragment,
			WindowSQLFragment,
			CompoundsSQLFragment,
			OrderSQLFragment,
			LimitSQLFragment,
			OffsetSQLFragment,
			ForSQLFragment,
		},
		UpdateSQLOrder: []SQLFragmentType{
			CommonTableSQLFragment,
			UpdateBeginSQLFragment,
			SourcesSQLFragment,
			UpdateSQLFragment,
			UpdateFromSQLFragment,
			WhereSQLFragment,
			OrderSQLFragment,
			LimitSQLFragment,
			ReturningSQLFragment,
		},
		InsertSQLOrder: []SQLFragmentType{
			CommonTableSQLFragment,
			InsertBeingSQLFragment,
			IntoSQLFragment,
			InsertSQLFragment,
			ReturningSQLFragment,
		},
		DeleteSQLOrder: []SQLFragmentType{
			CommonTableSQLFragment,
			DeleteBeginSQLFragment,
			FromSQLFragment,
			DeleteUsingSQLFragment,
			WhereSQLFragment,
			OrderSQLFragment,
			LimitSQLFragment,
			ReturningSQLFragment,
		},
		TruncateSQLOrder: []SQLFragmentType{
			TruncateSQLFragment,
		},
	}
}
