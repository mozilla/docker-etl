"""The grouping rules on their own, from parsed SQL and without a resolver.
test_looker.py checks the same rules through whole queries."""

import pytest
import sqlglot
from sqlglot import exp

from metric_usage import grouping as G


def parse(sql):
    return sqlglot.parse_one(sql, read="bigquery")


@pytest.mark.parametrize(
    "column, kind",
    [
        ("d", G.KEY),
        ("UPPER(d)", G.KEY),
        ("SUM(x)", "sum"),
        ("COUNT(*)", "sum"),
        ("COUNTIF(x > 0)", "sum"),
        ("MIN(x)", "min"),
        ("MAX(x)", "max"),
        ("LOGICAL_OR(x)", "or"),
        # what passes() lets a sum through
        ("COALESCE(SUM(x), 0)", "sum"),
        ("SUM(x) / 28", "sum"),
        ("-SUM(x)", "sum"),
        ("CAST(SUM(x) AS NUMERIC)", "sum"),
        ("CAST(MAX(x) AS FLOAT64)", "max"),
        # rounding each group changes their sum
        ("CAST(SUM(x) AS INT64)", None),
        # scaling keeps a sum, not a minimum
        ("MIN(x) * 2", None),
        ("AVG(x)", None),
        ("SUM(x) / SUM(y)", None),
        ("COUNT(DISTINCT x)", None),
        ("SUM(DISTINCT x)", None),
        ("SUM(SUM(x)) OVER ()", None),
    ],
)
def test_column_kind(column, kind):
    select = parse(f"SELECT d, {column} AS n FROM t GROUP BY d")
    assert G.column_kind(select.expressions[1], select) == kind


@pytest.mark.parametrize(
    "sql, regroups",
    [
        ("SELECT d, SUM(x) AS n FROM t GROUP BY d", False),
        ("SELECT d, SUM(x) AS n FROM t GROUP BY ALL", False),
        ("SELECT d, x FROM t", False),
        # deduplicates, as DISTINCT does
        ("SELECT d, x FROM t GROUP BY d, x", True),
        ("SELECT DISTINCT d, SUM(x) AS n FROM t GROUP BY d", True),
        ("SELECT d, SUM(x) AS n FROM t GROUP BY d HAVING n > 0", True),
        ("SELECT d, SUM(x) AS n FROM t GROUP BY d QUALIFY n > 1", True),
        ("SELECT d, SUM(x) AS n FROM t GROUP BY d LIMIT 5", True),
        ("SELECT d, SUM(x) AS n FROM t GROUP BY ROLLUP(d)", True),
        # a window function is not the GROUP BY's aggregate
        ("SELECT d, SUM(x) OVER () AS n FROM t GROUP BY d, x", True),
    ],
)
def test_regroups(sql, regroups):
    assert G.regroups(parse(sql)) == regroups


@pytest.mark.parametrize(
    "kind, read, sees",
    [
        ("sum", "SUM(a.n)", False),
        ("sum", "COALESCE(SUM(a.n * 1), 0)", False),
        ("sum", "SUM(CAST(a.n AS NUMERIC))", False),
        ("sum", "SUM(CAST(a.n AS INT64))", True),
        ("sum", "SUM(a.n + 1)", True),
        ("sum", "AVG(a.n)", True),
        ("sum", "MAX(a.n)", True),
        ("sum", "a.n", True),
        ("sum", "SUM(a.n) OVER ()", True),
        ("min", "MIN(a.n)", False),
        ("min", "SUM(a.n)", True),
        (G.KEY, "a.n", False),
        (G.KEY, "MAX(a.n)", False),
        (G.KEY, "COUNT(DISTINCT a.n)", False),
        (G.KEY, "SUM(a.n)", True),
        (G.KEY, "COUNT(a.n)", True),
        # a column with no kind cannot be added back up
        (None, "SUM(a.n)", True),
    ],
)
def test_sees_grouping(kind, read, sees):
    reader = parse(f"SELECT {read} AS x FROM a")
    assert G.sees_grouping(kind, reader.find(exp.Column), reader) == sees


def test_sees_grouping_when_the_read_is_not_known():
    reader = parse("SELECT SUM(a.n) AS x FROM a")
    assert G.sees_grouping("sum", None, reader)
    assert G.sees_grouping("sum", reader.find(exp.Column), None)


@pytest.mark.parametrize(
    "sql, adds_up",
    [
        ("SELECT SUM(a.n) AS x FROM a", True),
        ("SELECT a.d, SUM(a.n) AS x FROM a GROUP BY 1", True),
        ("SELECT a.n FROM a", False),
        # these count the groups
        ("SELECT COUNT(*) AS x FROM a", False),
        ("SELECT SUM(a.n) AS x, COUNT(*) AS c FROM a", False),
    ],
)
def test_adds_up(sql, adds_up):
    assert G.adds_up(parse(sql)) == adds_up


def columns(sql, hidden_from=None):
    """SelectColumns of sql's SELECT list, with positions unknown from index
    hidden_from on, as after a star over a stored table."""
    select = parse(sql)
    cols = G.SelectColumns(select)
    for i, proj in enumerate(select.expressions):
        if i == hidden_from:
            cols.hide()
        cols.add(proj.alias_or_name.lower(), proj)
    return select, cols


GROUPED = "SELECT d, h, SUM(x) AS n FROM t GROUP BY d, h"


def test_position_names_its_column():
    _, cols = columns(GROUPED)
    assert cols.at(1, grouping=True) == {"d"}
    assert cols.at(3, grouping=False) == {"n"}
    assert cols.at(4, grouping=True) == set()
    assert cols.at(0, grouping=True) == set()


def test_position_past_a_hidden_one_may_be_any_key_of_a_group_by():
    _, cols = columns(GROUPED, hidden_from=1)
    assert cols.at(1, grouping=True) == {"d"}
    assert cols.at(2, grouping=True) == {"h"}
    assert cols.at(3, grouping=True) == {"h"}
    assert cols.at(2, grouping=False) == set()


def test_kinds_are_kept_only_with_a_group_by():
    _, cols = columns(GROUPED)
    assert cols.kinds == {"d": G.KEY, "h": G.KEY, "n": "sum"}
    _, cols = columns("SELECT d, x AS n FROM t")
    assert cols.kinds is None


def test_column_selected_twice_with_different_kinds_has_none():
    _, cols = columns("SELECT d, SUM(x) AS n, MAX(x) AS n FROM t GROUP BY d")
    assert cols.kinds == {"d": G.KEY, "n": None}


@pytest.mark.parametrize(
    "tail, grouping, named, rest",
    [
        ("GROUP BY d, 2, LOWER(z)", True, {"d", "h"}, ["LOWER(z)"]),
        # t.d is the table's column, not the SELECT's
        ("GROUP BY t.d, h", True, {"h"}, ["t.d"]),
        ("GROUP BY ALL", True, {"d", "h"}, []),
        ("GROUP BY ROLLUP(d)", True, set(), ["ROLLUP(d)"]),
        ("GROUP BY d, h ORDER BY n DESC, 1, z", False, {"n", "d"}, ["z"]),
    ],
)
def test_named_by(tail, grouping, named, rest):
    select, cols = columns(f"SELECT d, h, SUM(x) AS n FROM t {tail}")
    got, left = cols.named_by(select.args["group" if grouping else "order"], grouping)
    assert got == named
    # without spaces, as sqlglot writes ROLLUP (d)
    assert [n.sql("bigquery").replace(" ", "") for n in left] == rest


def test_mentioned_columns_are_the_unqualified_ones():
    _, cols = columns(GROUPED)
    assert cols.mentioned(parse("n > 0 AND t.d AND z = 1")) == {"n"}
