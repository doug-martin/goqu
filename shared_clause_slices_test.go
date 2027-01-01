package goqu_test

import (
	"testing"

	"github.com/doug-martin/goqu/v9"
	"github.com/doug-martin/goqu/v9/exp"
	"github.com/stretchr/testify/require"
)

// Appending to a dataset must not change another dataset that was derived from the same one. The base datasets have
// three appended items, which leaves spare capacity in the slice for the fourth.
func TestDerivedDatasetsDoNotShareClauses(t *testing.T) {
	t.Parallel()

	sub := goqu.From("s")
	sel := goqu.From("t").With("a", sub).With("b", sub).With("c", sub)
	ins := goqu.Insert("t").With("a", sub).With("b", sub).With("c", sub)
	upd := goqu.Update("t").Set(goqu.Record{"x": 1}).With("a", sub).With("b", sub).With("c", sub)
	del := goqu.Delete("t").With("a", sub).With("b", sub).With("c", sub)
	compound := goqu.From("a").Union(goqu.From("b")).Union(goqu.From("c")).Union(goqu.From("d"))
	window := goqu.From("t").WindowAppend(goqu.W("a")).WindowAppend(goqu.W("b")).WindowAppend(goqu.W("c"))
	caseExp := goqu.Case().When("a", 1).When("b", 2).When("c", 3)

	for name, derive := range map[string]func(name string) exp.SQLExpression{
		"select with":     func(n string) exp.SQLExpression { return sel.With(n, sub) },
		"insert with":     func(n string) exp.SQLExpression { return ins.With(n, sub) },
		"update with":     func(n string) exp.SQLExpression { return upd.With(n, sub) },
		"delete with":     func(n string) exp.SQLExpression { return del.With(n, sub) },
		"select compound": func(n string) exp.SQLExpression { return compound.Union(goqu.From(n)) },
		"select window":   func(n string) exp.SQLExpression { return window.WindowAppend(goqu.W(n)) },
		"case when":       func(n string) exp.SQLExpression { return goqu.Select(caseExp.When(n, 4)) },
	} {
		first := derive("first")
		want, _, err := first.ToSQL()
		require.NoError(t, err, name)
		require.Contains(t, want, "first", name)

		derive("second")
		got, _, err := first.ToSQL()
		require.NoError(t, err, name)
		require.Equal(t, want, got, name)
	}
}
