package sqlgen

import (
	"github.com/doug-martin/goqu/v9/exp"
	"github.com/doug-martin/goqu/v9/internal/errors"
	"github.com/doug-martin/goqu/v9/internal/sb"
)

var ErrNoUpdatedValuesProvided = errors.New("no update values provided")

func ErrInvalidCollation(collation string) error {
	return errors.New("invalid collation name %q", collation)
}

func ErrCTENotSupported(dialect string) error {
	return errors.New("dialect does not support CTE WITH clause [dialect=%s]", dialect)
}

func ErrRecursiveCTENotSupported(dialect string) error {
	return errors.New("dialect does not support CTE WITH RECURSIVE clause [dialect=%s]", dialect)
}

// ErrOffsetRequiresOrder is set when a dialect that paginates with OFFSET/FETCH (e.g. sqlserver) is given an offset
// without an ORDER BY, which the database does not support.
func ErrOffsetRequiresOrder(dialect string) error {
	return errors.New("dialect requires an ORDER BY when using OFFSET [dialect=%s]", dialect)
}

// ErrFetchZeroNotSupported is set when a dialect that paginates with OFFSET/FETCH (e.g. sqlserver) is given an offset
// and a limit of 0, which the database does not support (FETCH requires at least one row).
func ErrFetchZeroNotSupported(dialect string) error {
	return errors.New("dialect does not support a limit of 0 with an OFFSET [dialect=%s]", dialect)
}

func ErrReturnNotSupported(dialect string) error {
	return errors.New("dialect does not support RETURNING clause [dialect=%s]", dialect)
}

func ErrConflictTargetNotSupported(dialect string) error {
	return errors.New("dialect does not support Conflict Target clause [dialect=%s]", dialect)
}

func ErrConflictOnConstraintNotSupported(dialect string) error {
	return errors.New("dialect does not support ON CONFLICT ON CONSTRAINT [dialect=%s]", dialect)
}

func ErrConflictTargetAmbiguous() error {
	return errors.New("conflict target cannot specify multiple targets")
}

func ErrConflictTargetWhereRequiresCols() error {
	return errors.New("conflict target WHERE requires target columns (see TargetCols or SetCols)")
}

func ErrConflictTargetWhereBindArgs() error {
	return errors.New("conflict target WHERE cannot contain bind parameters")
}

func ErrConflictTargetBindArgs() error {
	return errors.New("conflict target columns cannot contain bind parameters")
}

func ErrTableHintsNotSupported(dialect string) error {
	return errors.New("dialect does not support table hints [dialect=%s]", dialect)
}

func ErrInsertTableHintsNotSupported(dialect string) error {
	return errors.New("dialect does not support table hints on INSERT [dialect=%s]", dialect)
}

func ErrTruncateTableHintsNotSupported(dialect string) error {
	return errors.New("dialect does not support table hints on TRUNCATE [dialect=%s]", dialect)
}

func ErrTableHintsSourceNotTable(source exp.Expression) error {
	return errors.New("table hints can only be used on a table, not on %T", source)
}

func hasTableHints(val any) bool {
	for {
		if aliased, ok := val.(exp.AliasedExpression); ok {
			val = aliased.Aliased()
			continue
		}
		h, ok := val.(exp.HintedExpression)
		return ok && len(h.Hints()) > 0
	}
}

func ErrValuesTableNotSupported(dialect string) error {
	return errors.New("dialect does not support a VALUES table [dialect=%s]", dialect)
}

func ErrValuesTableColumnAliasesNotSupported(dialect string) error {
	return errors.New("dialect does not support naming the columns of a VALUES table [dialect=%s]", dialect)
}

var ErrValuesTableRowsRequired = errors.New("a VALUES table requires at least one row with at least one value")

func ErrNotSupportedFragment(sqlType string, f SQLFragmentType) error {
	return errors.New("unsupported %s SQL fragment %s", sqlType, f)
}

type (
	CommonSQLGenerator interface {
		Dialect() string
		DialectOptions() *SQLDialectOptions
		ExpressionSQLGenerator() ExpressionSQLGenerator
		ReturningSQL(b sb.SQLBuilder, returns exp.ColumnListExpression)
		ConflictTargetSQL(b sb.SQLBuilder, targets exp.ColumnListExpression)
		FromSQL(b sb.SQLBuilder, from exp.ColumnListExpression)
		SourcesSQL(b sb.SQLBuilder, from exp.ColumnListExpression)
		WhereSQL(b sb.SQLBuilder, where exp.ExpressionList)
		OrderSQL(b sb.SQLBuilder, order exp.ColumnListExpression)
		OrderWithOffsetFetchSQL(b sb.SQLBuilder, order exp.ColumnListExpression, offset uint, limit interface{})
		LimitSQL(b sb.SQLBuilder, limit interface{})
		UpdateExpressionSQL(b sb.SQLBuilder, updates ...exp.UpdateExpression)
	}
	commonSQLGenerator struct {
		dialect        string
		esg            ExpressionSQLGenerator
		dialectOptions *SQLDialectOptions
	}
)

func NewCommonSQLGenerator(dialect string, do *SQLDialectOptions) CommonSQLGenerator {
	return &commonSQLGenerator{dialect: dialect, esg: NewExpressionSQLGenerator(dialect, do), dialectOptions: do}
}

func (csg *commonSQLGenerator) Dialect() string {
	return csg.dialect
}

func (csg *commonSQLGenerator) DialectOptions() *SQLDialectOptions {
	return csg.dialectOptions
}

func (csg *commonSQLGenerator) ExpressionSQLGenerator() ExpressionSQLGenerator {
	return csg.esg
}

func (csg *commonSQLGenerator) ReturningSQL(b sb.SQLBuilder, returns exp.ColumnListExpression) {
	if returns != nil && len(returns.Columns()) > 0 {
		if csg.dialectOptions.SupportsReturn {
			b.Write(csg.dialectOptions.ReturningFragment)
			csg.esg.Generate(b, returns)
		} else {
			b.SetError(ErrReturnNotSupported(csg.dialect))
		}
	}
}

func (csg *commonSQLGenerator) ConflictTargetSQL(b sb.SQLBuilder, targets exp.ColumnListExpression) {
	if targets != nil && len(targets.Columns()) > 0 {
		if csg.dialectOptions.SupportsConflictTarget {
			b.WriteRunes(csg.dialectOptions.SpaceRune)
			b.WriteRunes(csg.dialectOptions.LeftParenRune)
			csg.esg.Generate(b, targets)
			b.WriteRunes(csg.dialectOptions.RightParenRune)
		} else {
			b.SetError(ErrConflictTargetNotSupported(csg.dialect))
		}
	}
}

// Adds the FROM clause and tables to an sql statement
func (csg *commonSQLGenerator) FromSQL(b sb.SQLBuilder, from exp.ColumnListExpression) {
	if from != nil && !from.IsEmpty() {
		b.Write(csg.dialectOptions.FromFragment)
		csg.SourcesSQL(b, from)
	}
}

// Adds the generates the SQL for a column list
func (csg *commonSQLGenerator) SourcesSQL(b sb.SQLBuilder, from exp.ColumnListExpression) {
	b.WriteRunes(csg.dialectOptions.SpaceRune)
	csg.esg.Generate(b, from)
}

// Generates the WHERE clause for an SQL statement
func (csg *commonSQLGenerator) WhereSQL(b sb.SQLBuilder, where exp.ExpressionList) {
	if where != nil && !where.IsEmpty() {
		b.Write(csg.dialectOptions.WhereFragment)
		csg.esg.Generate(b, where)
	}
}

// Generates the ORDER BY clause for an SQL statement
func (csg *commonSQLGenerator) OrderSQL(b sb.SQLBuilder, order exp.ColumnListExpression) {
	if order != nil && len(order.Columns()) > 0 {
		b.Write(csg.dialectOptions.OrderByFragment)
		csg.esg.Generate(b, order)
	}
}

func (csg *commonSQLGenerator) OrderWithOffsetFetchSQL(
	b sb.SQLBuilder,
	order exp.ColumnListExpression,
	offset uint,
	limit interface{},
) {
	always := csg.dialectOptions.AlwaysOffsetFetch
	// an empty order list (e.g. Order() with no arguments) is the same as no ORDER BY
	hasOrder := order != nil && len(order.Columns()) > 0
	if !hasOrder && !always {
		if offset > 0 {
			// the offset (and limit) cannot be rendered without an ORDER BY, silently dropping them returns all rows
			b.SetError(ErrOffsetRequiresOrder(csg.dialect))
		}
		return
	}

	// without AlwaysOffsetFetch the fragment is for dialects such as sqlserver, where FETCH needs at least one row
	if zero, ok := limit.(uint); ok && zero == 0 && offset > 0 && !always {
		b.SetError(ErrFetchZeroNotSupported(csg.dialect))
		return
	}

	if hasOrder {
		csg.OrderSQL(b, order)
	}
	// without AlwaysOffsetFetch only a positive offset is rendered (OFFSET 0 is the same as no offset)
	if offset > 0 || (always && limit != nil) {
		b.Write(csg.dialectOptions.OffsetFragment)
		csg.esg.Generate(b, offset)
		b.Write([]byte(" ROWS"))

		if limit != nil {
			b.Write(csg.dialectOptions.FetchFragment)
			csg.esg.Generate(b, limit)
			b.Write([]byte(" ROWS ONLY"))
		}
	}
}

// Generates the LIMIT clause for an SQL statement
func (csg *commonSQLGenerator) LimitSQL(b sb.SQLBuilder, limit interface{}) {
	if limit != nil {
		b.Write(csg.dialectOptions.LimitFragment)
		if csg.dialectOptions.SurroundLimitWithParentheses {
			b.WriteRunes(csg.dialectOptions.LeftParenRune)
		}
		if unlimited := csg.dialectOptions.UnlimitedLimitFragment; len(unlimited) > 0 && isLimitAll(limit) {
			b.Write(unlimited)
		} else {
			csg.esg.Generate(b, limit)
		}
		if csg.dialectOptions.SurroundLimitWithParentheses {
			b.WriteRunes(csg.dialectOptions.RightParenRune)
		}
	}
}

// limitAll is the limit set by the LimitAll method of the datasets
var limitAll = exp.NewLiteralExpression("ALL")

func isLimitAll(limit interface{}) bool {
	l, ok := limit.(exp.LiteralExpression)
	return ok && l.Literal() == limitAll.Literal() && len(l.Args()) == 0
}

func (csg *commonSQLGenerator) UpdateExpressionSQL(b sb.SQLBuilder, updates ...exp.UpdateExpression) {
	if len(updates) == 0 {
		b.SetError(ErrNoUpdatedValuesProvided)
		return
	}
	updateLen := len(updates)
	for i, update := range updates {
		csg.esg.Generate(b, update)
		if i < updateLen-1 {
			b.WriteRunes(csg.dialectOptions.CommaRune)
		}
	}
}
