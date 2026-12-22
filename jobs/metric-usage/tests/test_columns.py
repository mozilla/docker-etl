"""Column lineage: where a metric ends up and whether the query named it."""

import pytest
from sqlglot import exp

from harness import resolve, table
from metric_usage import lineage as L

METRICS = table(
    "app_stable.metrics_v1",
    {
        "client_info.client_id": "client_id",
        "metrics.counter.a_count": "a.count",
        "metrics.counter.b_count": "b.count",
        "metrics.string.c_name": "c.name",
        "metrics.boolean.d_on": "d.on",
        "metrics.boolean.e_on": "e.on",
    },
)
TBL = "`moz-fx-data-shared-prod.app_stable.metrics_v1`"


def test_named_column_reaches_output():
    r = resolve(f"SELECT metrics.counter.a_count AS a FROM {TBL}", METRICS)
    assert r.carried("a") == {"a.count": (True, False, f"{METRICS[0]}:metrics.counter.a_count")}
    assert r.uses["a.count"].role == "output"
    assert r.uses["a.count"].named
    assert "b.count" not in r.uses


def test_where_only_is_a_filter():
    r = resolve(f"SELECT client_info.client_id FROM {TBL} " f"WHERE metrics.boolean.d_on", METRICS)
    assert r.uses["d.on"] == ("filter", True, False, f"{METRICS[0]}:metrics.boolean.d_on")
    assert r.uses["client_id"].role == "output"


def test_aggregate_is_transformed_and_named():
    r = resolve(f"SELECT SUM(metrics.counter.a_count) AS total FROM {TBL}", METRICS)
    assert r.carried("total")["a.count"].transformed
    assert r.uses["a.count"] == ("output", True, True, f"{METRICS[0]}:metrics.counter.a_count")


def test_star_forwards_every_column_in_bulk():
    r = resolve(f"SELECT * FROM {TBL}", METRICS)
    assert set(r.columns) >= {"metrics.counter.a_count", "metrics.string.c_name"}
    assert r.uses["a.count"].role == "output"
    assert not r.uses["a.count"].named
    assert r.stars == {METRICS[0]}


FLAT = table("app.flat_v1", {"a_count": "a.count", "c_name": "c.name"})
FLAT_TBL = "`moz-fx-data-shared-prod.app.flat_v1`"


def test_distinct_star_names_nothing():
    # DISTINCT compares every column without naming any
    r = resolve(f"SELECT DISTINCT * FROM {FLAT_TBL}", FLAT)
    assert not r.uses["c.name"].named
    assert not r.uses["a.count"].named
    r = resolve(f"WITH a AS (SELECT DISTINCT * FROM {FLAT_TBL}) SELECT a.c_name FROM a", FLAT)
    assert "a.count" not in r.uses


@pytest.mark.parametrize("by", ["GROUP BY c_name", "GROUP BY 1", "ORDER BY c_name"])
def test_star_column_a_clause_names_is_named(by):
    # the star's own touches are not named, and the clause names the column
    agg = ", SUM(a_count) AS n" if by.startswith("GROUP") else ""
    r = resolve(f"SELECT * EXCEPT (a_count){agg} FROM {FLAT_TBL} {by}", FLAT)
    assert r.uses["c.name"].named


def test_bulk_read_then_dropped_is_not_a_use():
    r = resolve(f"WITH t AS (SELECT * FROM {TBL}) SELECT client_info.client_id FROM t", METRICS)
    assert set(r.uses) == {"client_id"}


def test_whole_struct_keeps_paths_without_naming():
    r = resolve(f"SELECT metrics FROM {TBL}", METRICS)
    assert "metrics.counter.a_count" in r.columns
    assert not r.uses["a.count"].named


def test_struct_star_keeps_paths():
    r = resolve(f"SELECT metrics.counter.* FROM {TBL}", METRICS)
    assert set(r.columns) == {"a_count", "b_count"}


def test_star_except_drops_and_replace_rewrites():
    r = resolve(
        f"""
        WITH t AS (SELECT metrics.counter.a_count AS a, metrics.counter.b_count AS b,
                          metrics.string.c_name AS c FROM {TBL})
        SELECT * EXCEPT (b) REPLACE (UPPER(c) AS c) FROM t""",
        METRICS,
    )
    assert set(r.columns) == {"a", "c"}
    assert r.carried("c")["c.name"].transformed


def test_struct_constructor_keeps_fields():
    r = resolve(
        f"SELECT STRUCT(metrics.counter.a_count AS a, metrics.string.c_name AS c) AS s "
        f"FROM {TBL}",
        METRICS,
    )
    assert set(r.carried("s.a")) == {"a.count"}
    assert set(r.carried("s.c")) == {"c.name"}


def test_function_written_back_under_its_struct_keeps_the_struct():
    # glean_client_info_attribution(glean_baseline_client_info(client_info, ...)) AS
    # client_info once collapsed client_info into every metric in the ping
    r = resolve(f"SELECT some_udf(other_udf(metrics, 1), 2) AS metrics FROM {TBL}", METRICS)
    assert set(r.carried("metrics.counter.a_count")) == {"a.count"}


def test_implicit_alias_same_as_column():
    # FROM app.metrics aliases the table `metrics`, the same name as its column
    tid, shape = table("app.metrics", {"metrics.counter.a_count": "a.count"})
    r = resolve(
        "SELECT metrics.counter.a_count AS a FROM `moz-fx-data-shared-prod.app.metrics`",
        (tid, shape),
    )
    assert set(r.carried("a")) == {"a.count"}


def test_unnest_element_fields():
    tid, shape = table("app_stable.pings_v1", {"items.value": "item.value"})
    r = resolve(
        "SELECT i.value AS v FROM `moz-fx-data-shared-prod.app_stable.pings_v1`, "
        "UNNEST(items) AS i",
        (tid, shape),
    )
    assert set(r.carried("v")) == {"item.value"}
    assert r.uses["item.value"].named


# A labeled counter as stable_shapes() builds it: one leaf at the column, with
# nothing under it for the key and value of each element
LABELED = table(
    "app_stable.metrics_v1",
    {
        "metrics.labeled_counter.l_hits": "l.hits",
        "metrics.string_list.u_urls": "u.urls",
        "metrics.counter.a_count": "a.count",
    },
)


@pytest.mark.parametrize(
    "expr",
    [
        "(SELECT SUM(value) FROM UNNEST(metrics.labeled_counter.l_hits))",
        "(SELECT SUM(value) FROM UNNEST(metrics.labeled_counter.l_hits) WHERE key = 'k')",
        "(SELECT SUM(h.value) FROM UNNEST(metrics.labeled_counter.l_hits) AS h)",
        "(SELECT SUM(h.value) FROM UNNEST(metrics.labeled_counter.l_hits) AS h WHERE h.key = 'k')",
    ],
)
def test_unnest_element_fields_bare_or_aliased(expr):
    # an unaliased UNNEST of an array of structs gives its fields as bare
    # columns, so value is the element's, as h.value is with an alias
    r = resolve(f"SELECT {expr} AS hits FROM {TBL}", LABELED)
    assert set(r.carried("hits")) == {"l.hits"}
    assert r.carried("hits")["l.hits"].transformed
    assert r.uses["l.hits"].role == "output"


def test_other_bare_names_are_not_the_unnest_element():
    # a FROM table's columns that carry nothing are not in its shape, so only
    # key and value may be taken as the element's
    r = resolve(
        f"SELECT submission_date, value FROM {TBL}, UNNEST(metrics.labeled_counter.l_hits)",
        LABELED,
    )
    assert r.carried("submission_date") == {}
    assert set(r.carried("value")) == {"l.hits"}


def test_scalar_array_element_has_no_key():
    # a string_list's elements are strings, so a bare key is the FROM table's
    r = resolve(f"SELECT key FROM {TBL} CROSS JOIN UNNEST(metrics.string_list.u_urls)", LABELED)
    assert r.carried("key") == {}


@pytest.mark.parametrize(
    "array",
    [
        "SPLIT(CAST(metrics.counter.a_count AS STRING), ',')",
        "REGEXP_EXTRACT_ALL(CAST(metrics.counter.a_count AS STRING), r'\\d')",
        "GENERATE_ARRAY(0, metrics.counter.a_count)",
        "[metrics.counter.a_count, 1]",
    ],
)
@pytest.mark.parametrize("field", ["key", "value"])
def test_element_of_a_built_scalar_array_has_no_key_or_value(array, field):
    # the array only multiplies the rows, so a bare key or value is the FROM
    # table's, and the metric behind the array is a filter
    r = resolve(f"SELECT {field} FROM {TBL} CROSS JOIN UNNEST({array})", LABELED)
    assert r.carried(field) == {}
    assert r.uses["a.count"].role == "filter"


def test_a_source_with_the_column_beats_the_unnest_element():
    r = resolve(
        f"""
        WITH c AS (SELECT metrics.counter.a_count AS value FROM {TBL})
        SELECT value FROM {TBL} CROSS JOIN UNNEST(metrics.labeled_counter.l_hits) AS u, c""",
        LABELED,
    )
    assert set(r.carried("value")) == {"a.count"}


def test_unnest_bare_field_through_a_cte_reaches_output():
    r = resolve(
        f"""
        WITH base AS (
          SELECT (SELECT SUM(value) FROM UNNEST(metrics.labeled_counter.l_hits)) AS hits
          FROM {TBL})
        SELECT COUNTIF(hits > 0) AS with_hits, AVG(hits) AS mean_hits FROM base""",
        LABELED,
    )
    assert set(r.carried("with_hits")) == {"l.hits"}
    assert set(r.carried("mean_hits")) == {"l.hits"}
    assert r.uses["l.hits"].role == "output"


@pytest.mark.parametrize("second", ["STRUCT(metrics.counter.b_count)", "(metrics.counter.b_count)"])
def test_array_of_structs_lines_later_elements_up_by_position(second):
    # BigQuery names an array literal's struct fields after its first element,
    # so the second element's unnamed field is x too. Positions are not kept,
    # so every element reads as all of them (narrow() then cuts by name).
    r = resolve(
        f"""
        WITH packed AS (SELECT [STRUCT(metrics.counter.a_count AS x), {second}] AS arr FROM {TBL})
        SELECT arr[OFFSET(0)].x AS first, arr[OFFSET(1)].x AS second FROM packed""",
        METRICS,
    )
    assert set(r.carried("first")) == {"a.count", "b.count"}
    assert set(r.carried("second")) == {"a.count", "b.count"}


def test_unpivot_value_holds_the_unpivoted_columns():
    r = resolve(
        f"""
        WITH base AS (
          SELECT client_info.client_id, metrics.counter.a_count AS a, metrics.counter.b_count AS b
          FROM {TBL})
        SELECT client_id, metric, value FROM base UNPIVOT(value FOR metric IN (a, b))""",
        METRICS,
    )
    assert set(r.carried("value")) == {"a.count", "b.count"}
    assert set(r.carried("client_id")) == {"client_id"}
    assert r.carried("metric") == {}
    # which metric a row of value holds is data in metric, so a reader of
    # value uses them in bulk; this query names each in the IN list
    assert not any(c.named for c in r.carried("value").values())
    assert r.uses["a.count"] == ("output", True, False, f"{METRICS[0]}:metrics.counter.a_count")


def test_reader_of_an_unpivoted_column_uses_its_metrics_in_bulk():
    r = resolve(
        f"""
        WITH u AS (
          SELECT * FROM (
            SELECT metrics.counter.a_count AS a, metrics.counter.b_count AS b FROM {TBL})
          UNPIVOT(value FOR metric IN (a, b)))
        SELECT SUM(u.value) AS total FROM u WHERE u.metric = 'a'""",
        METRICS,
    )
    assert set(r.carried("total")) == {"a.count", "b.count"}
    assert not any(c.named for c in r.carried("total").values())


@pytest.mark.parametrize(
    "source",
    [
        "base UNPIVOT(value FOR metric IN (a AS 'A', b AS 'B')) AS u",
        "(SELECT metrics.counter.a_count AS a, metrics.counter.b_count AS b FROM {TBL}) "
        "UNPIVOT(value FOR metric IN (a, b)) AS u",
    ],
)
def test_unpivot_alias_reads_the_unpivoted_source(source):
    # sqlglot lists the alias u as a table named base, not the CTE
    r = resolve(
        f"""
        WITH base AS (SELECT metrics.counter.a_count AS a, metrics.counter.b_count AS b FROM {TBL})
        SELECT u.value FROM {source.format(TBL=TBL)}""",
        METRICS,
    )
    assert set(r.carried("value")) == {"a.count", "b.count"}


def test_unpivot_of_tuples_lines_values_up_by_position():
    r = resolve(
        f"""
        SELECT v1, v2 FROM (
          SELECT metrics.counter.a_count AS a, metrics.string.c_name AS c,
                 metrics.counter.b_count AS b, metrics.boolean.d_on AS d
          FROM {TBL})
        UNPIVOT((v1, v2) FOR k IN ((a, c) AS 'x', (b, d) AS 'y'))""",
        METRICS,
    )
    assert set(r.carried("v1")) == {"a.count", "b.count"}
    assert set(r.carried("v2")) == {"c.name", "d.on"}


PIVOT_BASE = f"""
WITH base AS (
  SELECT client_info.client_id, metrics.counter.a_count AS a, metrics.counter.b_count AS b,
         metrics.string.c_name AS k, [1] AS arr
  FROM {TBL})
"""


def test_only_the_unpivoted_reference_to_a_cte_is_unpivoted():
    # both references share the CTE's scope; x is the CTE as it is
    r = resolve(
        PIVOT_BASE + "SELECT x.a AS xa, u.value FROM base AS x "
        "JOIN base UNPIVOT(value FOR metric IN (a, b)) AS u USING (client_id)",
        METRICS,
    )
    assert set(r.carried("xa")) == {"a.count"}
    assert set(r.carried("value")) == {"a.count", "b.count"}
    assert r.uses["a.count"].role == "output"


def test_unpivoted_subquery_beside_an_unaliased_unnest():
    # both are unaliased sources to sqlglot; u is the subquery
    r = resolve(
        f"""
        SELECT u.value FROM (
          SELECT metrics.counter.a_count AS a, metrics.counter.b_count AS b, [1] AS arr FROM {TBL})
        UNPIVOT(value FOR metric IN (a, b)) AS u
        CROSS JOIN UNNEST(u.arr)""",
        METRICS,
    )
    assert set(r.carried("value")) == {"a.count", "b.count"}


@pytest.mark.parametrize(
    "pivot, column",
    [
        ("PIVOT(SUM(a) FOR k IN ('x', 'y')) AS p", "x"),
        ("PIVOT(SUM(a) AS s FOR k IN ('x' AS xx, 'y')) AS p", "s_xx"),
    ],
)
def test_pivot_columns_hold_the_aggregate_and_what_it_splits_on(pivot, column):
    r = resolve(
        PIVOT_BASE + f"SELECT p.{column} AS v, p.client_id AS cid FROM "
        f"(SELECT client_id, a, k FROM base) {pivot}",
        METRICS,
    )
    assert set(r.carried("v")) == {"a.count", "c.name"}
    assert r.carried("v")["a.count"].transformed
    assert set(r.carried("cid")) == {"client_id"}


COUNTS = table("app.flat_v1", {"a_count": "a.count", "b_count": "b.count", "c_name": "c.name"})


def test_unpivot_counts_with_no_column_of_it_read():
    # UNPIVOT drops NULL values, so a_count and b_count decide the rows
    r = resolve(
        f"SELECT COUNT(*) AS n FROM {FLAT_TBL} UNPIVOT(v FOR m IN (a_count, b_count))", COUNTS
    )
    assert {m: u.role for m, u in r.uses.items()} == {"a.count": "filter", "b.count": "filter"}


def test_star_through_an_unpivot_forwards_table_columns_as_bare():
    # as without the UNPIVOT, ORDER BY names the c_name a star forwards
    sql = f"SELECT * FROM {FLAT_TBL} {{}} ORDER BY c_name"
    plain = resolve(sql.format(""), COUNTS)
    pivoted = resolve(sql.format("UNPIVOT(v FOR m IN (a_count, b_count))"), COUNTS)
    assert plain.uses["c.name"].named
    assert pivoted.uses["c.name"].named


# BigQuery's PIVOT docs: the aggregate's alias and an underscore, if it has
# one, then the value's alias or name
@pytest.mark.parametrize(
    "agg, values, column",
    [
        ("SUM(a_count)", "(1, 2)", "_1"),
        ("SUM(a_count)", "(1 AS one, 2)", "one"),
        ("SUM(a_count)", "('x', 'y')", "x"),
        ("SUM(a_count)", "(-1, 2)", "minus_1"),
        ("SUM(a_count)", "(1.5, 2)", "_1_point_5"),
        ("SUM(a_count)", "(TRUE, FALSE)", "`TRUE`"),
        ("SUM(a_count)", "(NULL, 1)", "`NULL`"),
        ("SUM(a_count)", "(DATE '2013-11-25')", "_2013_11_25"),
        ("SUM(a_count) AS s", "(1, 2)", "s__1"),
        ("SUM(a_count) AS s", "(TRUE)", "s_TRUE"),
        ("SUM(a_count) AS s", "('x')", "s_x"),
    ],
)
def test_pivot_column_names_follow_bigquery(agg, values, column):
    r = resolve(
        f"SELECT p.{column} AS v FROM (SELECT a_count, 1 AS k FROM {FLAT_TBL}) "
        f"PIVOT({agg} FOR k IN {values}) AS p",
        COUNTS,
    )
    assert set(r.carried("v")) == {"a.count"}
    assert r.uses["a.count"].role == "output"


def test_from_subquery_beside_two_unaliased_unnests():
    # sqlglot cannot list sources that share the alias "", so selected() reads
    # the FROM items itself, and a FROM subquery is the Subquery node there
    r = resolve(
        f"""
        SELECT a AS v FROM (SELECT metrics.counter.a_count AS a, [1] AS x, [2] AS y FROM {TBL}) AS s
        CROSS JOIN UNNEST(x) CROSS JOIN UNNEST(y)""",
        METRICS,
    )
    assert set(r.carried("v")) == {"a.count"}
    assert r.uses["a.count"].role == "output"


def test_star_over_a_using_join_holds_every_sources_join_column():
    # addons_daily_v1: the first source's addon_id carries nothing, a later
    # one's carries the addons; USING makes them one column
    r = resolve(
        f"""
        WITH first AS (SELECT 'x' AS k, metrics.string.c_name AS c FROM {TBL}),
        later AS (SELECT CAST(metrics.counter.a_count AS STRING) AS k FROM {TBL})
        SELECT * FROM first JOIN later USING (k)""",
        METRICS,
    )
    assert set(r.carried("k")) == {"a.count"}
    assert set(r.carried("c")) == {"c.name"}


def test_each_pivot_aggregate_has_its_own_columns():
    r = resolve(
        f"SELECT p.s_x FROM (SELECT a_count, b_count, c_name AS k FROM {FLAT_TBL}) "
        "PIVOT(SUM(a_count) AS s, SUM(b_count) AS c FOR k IN ('x')) AS p",
        COUNTS,
    )
    assert set(r.carried("s_x")) == {"a.count", "c.name"}
    assert r.uses["b.count"].role == "filter"


def test_pivot_lists_every_aggregate_of_a_value_before_the_next_value():
    # BigQuery gives s_x, c_x, s_y, c_y, and a UNION lines columns up by position
    r = resolve(
        f"""
        SELECT 0 AS w1, 0 AS w2, 0 AS w3, 0 AS w4
        UNION ALL
        SELECT * FROM (SELECT a_count, b_count, 'x' AS k FROM {FLAT_TBL})
        PIVOT(SUM(a_count) AS s, SUM(b_count) AS c FOR k IN ('x', 'y'))""",
        COUNTS,
    )
    assert [set(r.carried(w)) for w in ("w1", "w2", "w3", "w4")] == [
        {"a.count"},
        {"b.count"},
        {"a.count"},
        {"b.count"},
    ]


@pytest.mark.parametrize(
    "pivot", ["", "UNPIVOT(v FOR m IN (a, b))", "PIVOT(SUM(a) FOR b IN (1, 2))"]
)
def test_column_named_for_its_table_is_the_column_under_a_pivot(pivot):
    # events is both the table's implicit alias and one of its columns
    tbl = table("app.events", {"events": "ev", "a": "a.count", "b": "b.count"})
    r = resolve(f"SELECT events FROM `moz-fx-data-shared-prod.app.events` {pivot}", tbl)
    assert set(r.columns) == {"events"}
    assert set(r.carried("events")) == {"ev"}
    assert r.uses["ev"].role == "output"
    assert r.uses["ev"].named


def test_pivot_aggregate_over_a_struct_field():
    # st is read by the aggregate, so it is not a grouping column
    r = resolve(
        f"SELECT * FROM (SELECT metrics, metrics.string.c_name AS k FROM {TBL}) "
        "PIVOT(SUM(metrics.counter.a_count) FOR k IN ('x'))",
        METRICS,
    )
    assert set(r.carried("x")) == {"a.count", "c.name"}
    assert not any(p.startswith("metrics.") for p in r.columns)


def test_each_pivot_of_a_chain_counts_what_it_reads():
    # sqlglot hangs both pivots on the one FROM item
    r = resolve(
        f"SELECT COUNT(*) AS n FROM {FLAT_TBL} UNPIVOT(v FOR m IN (a_count, b_count)) "
        "PIVOT(SUM(v) FOR c_name IN ('x'))",
        COUNTS,
    )
    assert {m: (u.role, u.named) for m, u in r.uses.items()} == {
        "a.count": ("filter", True),
        "b.count": ("filter", True),
        "c.name": ("filter", True),
    }


def test_unnest_alias_beside_a_pivot_names_its_column():
    r = resolve(
        f"SELECT * FROM (SELECT a_count, b_count, [1] AS arr FROM {FLAT_TBL}) "
        "UNPIVOT(v FOR m IN (a_count, b_count)) AS u CROSS JOIN UNNEST(u.arr) AS e",
        COUNTS,
    )
    assert "e" in r.out and "" not in r.out


def test_unpivot_of_parenthesized_single_columns():
    r = resolve(f"SELECT * FROM {FLAT_TBL} UNPIVOT((v) FOR m IN ((a_count), (b_count)))", COUNTS)
    assert set(r.carried("v")) == {"a.count", "b.count"}


@pytest.mark.parametrize("alias", ["AS u", ""])
def test_using_join_to_a_pivot_merges_the_join_column(alias):
    # selected() lists an aliased pivot under its alias (u), not the table's
    r = resolve(
        f"WITH first AS (SELECT 'x' AS c_name FROM {FLAT_TBL}) SELECT * FROM first "
        f"JOIN {FLAT_TBL} UNPIVOT(v FOR m IN (a_count, b_count)) {alias} USING (c_name)",
        COUNTS,
    )
    assert set(r.carried("c_name")) == {"c.name"}
    assert r.uses["c.name"].role == "output"


THREE = [
    table("app.a", {"id": "client_id", "k": "a.count"}),
    table("app.b", {"id": "client_id"}),
    table("app.c", {"id": "c.name", "z": "b.count"}),
]


@pytest.mark.parametrize("select", ["*", "a.k"])
def test_using_reaches_only_the_sources_of_its_join(select):
    # c joins later, ON its own columns; its id is not the USING column
    app = "`moz-fx-data-shared-prod.app"
    r = resolve(
        f"SELECT {select} FROM {app}.a` JOIN {app}.b` USING (id) JOIN {app}.c` ON a.k = c.z",
        *THREE,
    )
    assert "c.name" not in r.uses
    if select == "*":
        assert set(r.carried("id")) == {"client_id"}


def test_using_counts_its_sources_in_from_order():
    # sqlglot lists the UNNEST after the tables, which put c among the
    # sources of b's join
    app = "`moz-fx-data-shared-prod.app"
    r = resolve(
        f"SELECT a.k FROM {app}.a` CROSS JOIN UNNEST([1]) AS e "
        f"JOIN {app}.b` USING (id) JOIN {app}.c` ON a.k = c.z",
        *THREE,
    )
    assert "c.name" not in r.uses
    assert r.uses["client_id"].role == "filter"


def test_recursive_branch_reads_the_base_branchs_columns():
    # sqlglot gives a recursive CTE's reference to itself a scope of its own
    # over the base branch, and lists no sources for it
    r = resolve(
        f"WITH RECURSIVE r AS (SELECT a_count AS a, b_count AS b FROM {FLAT_TBL} "
        "UNION ALL SELECT b AS a, a AS b FROM r) SELECT a FROM r",
        COUNTS,
    )
    assert set(r.carried("a")) == {"a.count", "b.count"}


JOINED = [
    table("app.flat_v1", {"a_count": "a.count", "b_count": "b.count"}),
    table("app.t1", {"c_name": "c.name", "cid": "cid"}),
    table("app.t2", {"d_on": "d.on", "cid": "cid"}),
]
APP = "`moz-fx-data-shared-prod.app"


@pytest.mark.parametrize(
    "join",
    [f"({APP}.t1` JOIN {APP}.t2` USING (cid))", f"(({APP}.t1` JOIN {APP}.t2` USING (cid)))"],
)
def test_unpivot_beside_a_parenthesized_join_keeps_both(join):
    # the join's tables are listed one by one, and the UNPIVOT stays an UNPIVOT
    r = resolve(
        f"SELECT v, c_name, d_on FROM {APP}.flat_v1` UNPIVOT(v FOR m IN (a_count, b_count)) "
        f"CROSS JOIN {join}",
        *JOINED,
    )
    assert set(r.carried("v")) == {"a.count", "b.count"}
    assert set(r.carried("c_name")) == {"c.name"}
    assert set(r.carried("d_on")) == {"d.on"}
    assert r.uses["a.count"].role == "output"


def test_item_references_cannot_map_keeps_its_source_and_the_other_pivots(monkeypatch):
    # an item with no mapping is read as sqlglot lists its sources, without
    # dropping it (an unqualified c_name is found only among the SELECT's own
    # sources) or turning off the other items' pivots
    real = L.from_and_joins

    def odd_t(select):
        return [exp.Anonymous(this="odd") if n.alias_or_name == "t" else n for n in real(select)]

    monkeypatch.setattr(L, "from_and_joins", odd_t)
    r = resolve(
        f"SELECT p.x, c_name FROM (SELECT a_count, 'x' AS k FROM {FLAT_TBL}) "
        f"PIVOT(SUM(a_count) FOR k IN ('x')) AS p CROSS JOIN {FLAT_TBL} AS t",
        COUNTS,
    )
    assert set(r.carried("c_name")) == {"c.name"}
    assert set(r.carried("x")) == {"a.count"}


def test_union_lines_up_by_name_then_position():
    # a star only yields carried columns, so positions are a fallback: z lines
    # up with a by position because nothing in its branch is named a
    r = resolve(
        f"""
        SELECT metrics.counter.a_count AS a, metrics.counter.b_count AS b FROM {TBL}
        UNION ALL
        SELECT metrics.string.c_name AS z, metrics.boolean.d_on AS b FROM {TBL}""",
        METRICS,
    )
    assert set(r.carried("a")) == {"a.count", "c.name"}
    assert set(r.carried("b")) == {"b.count", "d.on"}


def test_union_keeps_columns_the_first_branch_lacks():
    # telemetry.events_v1's first branch stars over a table nothing builds
    r = resolve(
        f"""
        SELECT * FROM `moz-fx-data-shared-prod.elsewhere.t`
        UNION ALL
        SELECT metrics.counter.a_count AS a FROM {TBL}""",
        METRICS,
    )
    assert set(r.carried("a")) == {"a.count"}


def test_except_outputs_only_the_left_branch():
    r = resolve(
        f"""
        SELECT client_info.client_id AS id, metrics.counter.a_count AS a FROM {TBL}
        EXCEPT DISTINCT
        SELECT client_info.client_id, metrics.counter.b_count FROM {TBL}""",
        METRICS,
    )
    assert set(r.carried("id")) == {"client_id"}
    assert set(r.carried("a")) == {"a.count"}
    assert r.uses["b.count"].role == "filter"
    assert r.uses["b.count"].named


def test_view_over_intersect_in_a_cte():
    r = resolve(
        f"""
        CREATE OR REPLACE VIEW `moz-fx-data-shared-prod.app.both` AS
        WITH both_days AS (
          SELECT client_info.client_id AS id FROM {TBL} WHERE metrics.boolean.d_on
          INTERSECT DISTINCT
          SELECT client_info.client_id FROM {TBL} WHERE metrics.boolean.e_on
        )
        SELECT id FROM both_days""",
        METRICS,
    )
    assert set(r.carried("id")) == {"client_id"}
    assert r.uses["d.on"].role == "filter"
    assert r.uses["e.on"].role == "filter"


def test_join_using_reads_both_sides():
    other = table("app_stable.other_v1", {"client_id": "other.client_id"})
    mine = table("app_stable.mine_v1", {"client_id": "mine.client_id"})
    r = resolve(
        "SELECT 1 AS x FROM `moz-fx-data-shared-prod.app_stable.mine_v1` "
        "JOIN `moz-fx-data-shared-prod.app_stable.other_v1` USING (client_id)",
        other,
        mine,
    )
    assert {"other.client_id", "mine.client_id"} <= set(r.uses)


def test_group_by_prefers_select_alias():
    r = resolve(
        f"SELECT metrics.string.c_name AS a_count, COUNT(*) AS n FROM {TBL} " f"GROUP BY a_count",
        METRICS,
    )
    assert "a.count" not in r.uses


def test_unaliased_scalar_subquery_gets_positional_name():
    r = resolve(f"SELECT (SELECT MAX(metrics.counter.a_count) FROM {TBL}) FROM {TBL}", METRICS)
    assert set(r.carried("f0_")) == {"a.count"}


def test_if_over_structs_keeps_the_struct():
    # the incremental *_last_seen queries pick a whole row this way
    r = resolve(
        f"""
        WITH cur AS (SELECT metrics.counter AS c FROM {TBL}),
             prev AS (SELECT metrics.counter AS c FROM {TBL})
        SELECT IF(cur.c IS NOT NULL, cur.c, prev.c).* FROM cur JOIN prev ON TRUE""",
        METRICS,
    )
    assert set(r.carried("a_count")) == {"a.count"}
    assert set(r.carried("b_count")) == {"b.count"}


def test_array_agg_offset_keeps_the_struct():
    r = resolve(
        f"""
        SELECT ARRAY_AGG(STRUCT(metrics.counter.a_count AS a, metrics.string.c_name AS c)
                         ORDER BY metrics.counter.b_count LIMIT 1)[OFFSET(0)] AS pick
        FROM {TBL}""",
        METRICS,
    )
    assert set(r.carried("pick.a")) == {"a.count"}
    assert set(r.carried("pick.c")) == {"c.name"}


def test_whole_struct_consumed_names_nothing():
    # regexp_contains(to_json_string(metrics.boolean), ...) once named every boolean
    r = resolve(
        f"SELECT REGEXP_CONTAINS(TO_JSON_STRING(metrics.boolean), 'true') AS any_on " f"FROM {TBL}",
        METRICS,
    )
    assert set(r.carried("any_on")) == {"d.on", "e.on"}
    assert not r.uses["d.on"].named
    assert not r.uses["e.on"].named


def test_reading_a_many_metric_column_keeps_its_flags():
    t = resolve(
        f"SELECT REGEXP_CONTAINS(TO_JSON_STRING(metrics.boolean), 'true') AS any_on " f"FROM {TBL}",
        METRICS,
    ).shape_for("app_derived.flags_v1")
    r = resolve("SELECT any_on FROM `moz-fx-data-shared-prod.app_derived.flags_v1`", t)
    assert not r.uses["d.on"].named


def test_reading_a_one_metric_column_names_it():
    t = resolve(f"SELECT * FROM {TBL}", METRICS).shape_for("app.metrics_view")
    r = resolve(
        "SELECT metrics.counter.a_count AS a " "FROM `moz-fx-data-shared-prod.app.metrics_view`", t
    )
    assert r.uses["a.count"].named
    assert (
        r.carried("a")["a.count"].via
        == "moz-fx-data-shared-prod.app.metrics_view:metrics.counter.a_count"
    )


def test_metric_named_in_unreached_cte_still_counts():
    r = resolve(
        f"WITH unused AS (SELECT metrics.counter.a_count FROM {TBL}) " f"SELECT 1 AS x", METRICS
    )
    assert r.uses["a.count"] == ("filter", True, False, f"{METRICS[0]}:metrics.counter.a_count")


def test_unknown_table_carries_nothing():
    r = resolve("SELECT x FROM `moz-fx-data-shared-prod.elsewhere.t`", METRICS)
    assert r.columns == {}
    assert r.uses == {}


def test_names_compare_case_insensitively():
    # Table names stay case-sensitive, as dataset and table names are in
    # BigQuery. (A labelled SUM(DAU) miss in Redash was a from FROM typo
    # BigQuery rejects, not case.)
    tid, shape = table("app_derived.active_users_v1", {"dau": "usage.dau"})
    r = resolve(
        "SELECT SUM(DAU) AS Total FROM `moz-fx-data-shared-prod.app_derived.active_users_v1`",
        (tid, shape),
    )
    assert set(r.carried("total")) == {"usage.dau"}


PARTS = table(
    "app_derived.hist_v1",
    {
        "hist.sum": "h.hist",
        "hist.values": "h.hist",
        "pair.id": "p.one",
        "pair.version": "p.one",
    },
)
PARTS[1]["pair"]["id"][("p.two")] = (1, "x", False, True)
PARTS[1]["pair"]["version"][("p.two")] = (1, "x", False, True)
PARTS_TBL = "`moz-fx-data-shared-prod.app_derived.hist_v1`"


def test_one_metric_in_parts_used_whole_is_named():
    r = resolve(f"SELECT TO_JSON_STRING(hist) AS j, hist AS h FROM {PARTS_TBL}", PARTS)
    assert r.uses["h.hist"].named


def test_metrics_sharing_every_field_keep_their_flags():
    # bigquery-etl merges active_addons and theme into one addons array
    r = resolve(f"SELECT TO_JSON_STRING(pair) AS j FROM {PARTS_TBL}", PARTS)
    assert r.uses["p.one"].named and r.uses["p.two"].named


def test_one_field_struct_is_still_a_container():
    tid, shape = table("app_derived.one_v1", {"box.only": "o.only"})
    r = resolve(
        "SELECT TO_JSON_STRING(box) AS j FROM `moz-fx-data-shared-prod.app_derived.one_v1`",
        (tid, shape),
    )
    assert not r.uses["o.only"].named


def test_glean_type_container_with_one_metric_is_still_a_container():
    # firefox_crashes_v1 forwards metrics.datetime, whose only metric is
    # crash.time in two columns (the value and its raw string)
    tid, shape = table(
        "app.crash",
        {
            "metrics.datetime.crash_time": "crash.time",
            "metrics.datetime.raw_crash_time": "crash.time",
        },
    )
    r = resolve(
        "SELECT STRUCT(metrics.datetime AS datetime) AS metrics, "
        "TO_JSON_STRING(metrics.datetime) AS j FROM `moz-fx-data-shared-prod.app.crash`",
        (tid, shape),
    )
    assert not r.uses["crash.time"].named


def test_order_by_only_is_a_filter():
    r = resolve(
        f"SELECT client_info.client_id FROM {TBL} ORDER BY metrics.counter.a_count", METRICS
    )
    assert r.uses["a.count"].role == "filter"


def test_named_window_is_read():
    r = resolve(
        f"SELECT client_info.client_id, ROW_NUMBER() OVER w AS rn FROM {TBL} "
        "WINDOW w AS (PARTITION BY metrics.counter.b_count "
        "ORDER BY metrics.counter.a_count)",
        METRICS,
    )
    assert r.uses["a.count"].role == "filter"
    assert r.uses["b.count"].role == "filter"


def test_order_by_an_alias_reads_the_select():
    # a_count here is the SELECT's, which holds b.count, not the table's a_count
    r = resolve(f"SELECT metrics.counter.b_count AS a_count FROM {TBL} ORDER BY a_count", METRICS)
    assert "a.count" not in r.uses
