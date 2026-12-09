"""Looker: filter values on event identity columns name events. looker.py keeps
its shapes and event index in module globals, set here as _init would."""

import json

import pytest

from metric_usage import lineage as L
from metric_usage import looker
from harness import events, table

STREAM = table("app.events_stream")
STREAM[1]["event_category"] = L.Leaf(
    {("ident", "app", "category"): (1, "s:event_category", False, True)}
)
STREAM[1]["event_name"] = L.Leaf({("ident", "app", "name"): (1, "s:event_name", False, True)})
IDX, NAMES = events(
    "app", ("smart_window", "uri_load"), ("smart_window", "open_window"), ("other", "uri_load")
)
SQL = """
SELECT events_stream.event_category AS events_stream_event_category,
       events_stream.event_name AS events_stream_event_name,
       COUNT(*) AS events_stream_count
FROM `moz-fx-data-shared-prod.app.events_stream` AS events_stream
GROUP BY 1, 2"""


@pytest.fixture
def group(monkeypatch):
    monkeypatch.setattr(looker, "_SHAPES", dict([STREAM]))
    monkeypatch.setattr(looker, "_EVENTS", IDX)
    return looker.resolve_group(SQL)


def refs(group, filters):
    return {NAMES[m]: r for m, r in looker.query_refs({"filters": filters}, group).items()}


@pytest.mark.parametrize(
    "value, expected",
    [
        ("smart_window", [("smart_window", "eq")]),
        # the UI writes most values in double quotes, which once kept them
        ('"smart_window"', [("smart_window", "eq")]),
        ('"a,b",c', [("a,b", "eq"), ("c", "eq")]),
        ("foo^,bar", [("foo,bar", "eq")]),
        ("uri%", [("uri%", "like")]),
        ("-excluded, NULL, EMPTY, kept", [("kept", "eq")]),
        ("MiXeD", [("mixed", "eq")]),
    ],
)
def test_filter_values(value, expected):
    assert looker.filter_values(value) == expected


def test_group_records_identity_columns(group):
    named, idents, note = group
    assert note == "ok"
    assert set(idents) == {"events_stream_event_category", "events_stream_event_name"}


def test_filter_values_name_events(group):
    r = refs(
        group,
        {
            "events_stream.event_category": '"smart_window"',
            "events_stream.event_name": '"uri_load","open_window"',
        },
    )
    assert set(r) == {"smart_window.uri_load", "smart_window.open_window"}
    assert all(role == "filter" for role, *_ in r.values())


def test_name_alone_names_only_if_unique(group):
    assert set(refs(group, {"events_stream.event_name": "open_window"})) == {
        "smart_window.open_window"
    }
    assert refs(group, {"events_stream.event_name": "uri_load"}) == {}


def test_excluded_value_names_nothing(group):
    assert (
        refs(
            group,
            {
                "events_stream.event_category": "smart_window",
                "events_stream.event_name": "-uri_load",
            },
        )
        == {}
    )


def test_filter_on_other_field_is_ignored(group):
    assert refs(group, {"events_stream.count": "uri_load"}) == {}


# A derived table explore as Looker writes its SQL: the view's derived_table
# becomes a CTE that sums every feature column, and a tile selects one measure.
# Metric ids are ints, as resolve_group keeps only those.
USAGE = table(
    "app.feature_usage_events",
    {"bookmark_open_users": 0, "save_prompt_update_sum_cc": 1, "is_default": 2, "hits": 3},
)
USAGE_NAMES = {
    0: "bookmark.open",
    1: "credit_cards.save_prompt_update",
    2: "default.is_default",
    3: "hits",
}
USAGE_TBL = "`moz-fx-data-shared-prod.app.feature_usage_events`"
DERIVED = """
WITH feature_usage AS (
  SELECT
    submission_date,
    SUM(bookmark_open_users) AS bookmark_open_users,
    SUM(save_prompt_update_sum_cc) AS save_prompt_update_sum_cc
  FROM `moz-fx-data-shared-prod.app.feature_usage_events`
  {where}
  GROUP BY submission_date
)
SELECT
  feature_usage.submission_date AS feature_usage_submission_date,
  COALESCE(SUM(feature_usage.bookmark_open_users), 0) AS feature_usage_sum_bookmark_open_users
FROM feature_usage
{tile_where}
GROUP BY 1"""


def sql_refs(monkeypatch, sql, note="ok"):
    monkeypatch.setattr(looker, "_SHAPES", dict([USAGE]))
    monkeypatch.setattr(looker, "_EVENTS", IDX)
    named, _, got = looker.resolve_group(sql)
    assert got == note
    return {USAGE_NAMES[m]: role for m, (role, *_) in named.items()}


def derived_refs(monkeypatch, where="", tile_where=""):
    return sql_refs(monkeypatch, DERIVED.format(where=where, tile_where=tile_where))


def test_tile_is_credited_only_with_derived_columns_it_reads(monkeypatch):
    # The derived table names save_prompt_update_sum_cc, but this tile never
    # reads it. Unlike Redash text (test_metric_named_in_unreached_cte_still_counts),
    # a Looker tile does not own its explore's SQL, and the explore is credited
    # with every field it exposes already.
    assert derived_refs(monkeypatch) == {"bookmark.open": "output"}


def test_derived_column_in_a_tile_filter_is_a_filter(monkeypatch):
    refs = derived_refs(monkeypatch, tile_where="WHERE feature_usage.save_prompt_update_sum_cc > 0")
    assert refs == {"bookmark.open": "output", "credit_cards.save_prompt_update": "filter"}


def test_metric_shaping_the_derived_rows_is_a_filter(monkeypatch):
    # a WHERE inside the derived table decides every tile's rows
    refs = derived_refs(monkeypatch, where="WHERE is_default")
    assert refs["default.is_default"] == "filter"
    assert "credit_cards.save_prompt_update" not in refs


def test_chained_derived_tables_follow_what_is_read(monkeypatch):
    sql = f"""
    WITH a AS (SELECT bookmark_open_users AS b, save_prompt_update_sum_cc AS s FROM {USAGE_TBL}),
    c AS (SELECT b AS b2, s AS s2 FROM a)
    SELECT SUM(b2) AS total FROM c"""
    assert sql_refs(monkeypatch, sql) == {"bookmark.open": "output"}


def test_star_over_a_derived_table_reads_every_column(monkeypatch):
    sql = f"""
    WITH a AS (SELECT bookmark_open_users AS b, save_prompt_update_sum_cc AS s FROM {USAGE_TBL})
    SELECT * FROM a"""
    assert sql_refs(monkeypatch, sql) == {
        "bookmark.open": "output",
        "credit_cards.save_prompt_update": "output",
    }


def test_unpivot_of_a_derived_table_reads_what_it_unpivots(monkeypatch):
    # kpi.country_level_yoy_metrics: the CTE's dau, wau and mau become value
    # rows, so a tile reading value reads all of them, and one reading only
    # the metric name still depends on them (UNPIVOT drops NULL values)
    base = f"""
    WITH base AS (
      SELECT submission_date, SUM(bookmark_open_users) AS b, SUM(hits) AS h,
             SUM(save_prompt_update_sum_cc) AS s
      FROM {USAGE_TBL} GROUP BY ALL),
    m AS (SELECT * FROM base UNPIVOT(value FOR metric IN (b, h)))
    """
    both = {"bookmark.open": "output", "hits": "output"}
    assert (
        sql_refs(monkeypatch, base + "SELECT m.metric, SUM(m.value) AS v FROM m GROUP BY 1") == both
    )
    assert sql_refs(monkeypatch, base + "SELECT DISTINCT metric FROM m") == {
        "bookmark.open": "filter",
        "hits": "filter",
    }


def test_pivot_of_a_derived_table_reads_its_grouping_columns(monkeypatch):
    # PIVOT groups by the columns it does not aggregate or split on, as a
    # GROUP BY z would
    pivot = (
        f"SELECT p.x FROM (SELECT bookmark_open_users AS a, 'x' AS k, hits AS z "
        f"FROM {USAGE_TBL}) PIVOT(SUM(a) FOR k IN ('x')) AS p"
    )
    group = (
        f"SELECT SUM(a) AS x FROM (SELECT bookmark_open_users AS a, hits AS z "
        f"FROM {USAGE_TBL}) GROUP BY z"
    )
    for derived in (pivot, group):
        assert sql_refs(monkeypatch, f"WITH d AS ({derived}) SELECT d.x FROM d") == {
            "bookmark.open": "output",
            "hits": "filter",
        }


def test_join_using_reads_the_derived_column(monkeypatch):
    sql = f"""
    WITH a AS (SELECT bookmark_open_users AS b, save_prompt_update_sum_cc AS k FROM {USAGE_TBL}),
    d AS (SELECT 1 AS k)
    SELECT a.b FROM a JOIN d USING (k)"""
    assert sql_refs(monkeypatch, sql) == {
        "bookmark.open": "output",
        "credit_cards.save_prompt_update": "filter",
    }


# Each of these was found in review: a derived table's holds were lost or
# landed on the wrong reader.
WHERE_DEFAULT = (
    "SELECT bookmark_open_users AS b, save_prompt_update_sum_cc AS s "
    f"FROM {USAGE_TBL} WHERE is_default"
)
SCALAR = f"(SELECT COUNT(*) FROM {USAGE_TBL} WHERE is_default)"


@pytest.mark.parametrize("columns", ["a.s AS s2, a.b AS b2", "a.b AS b2, a.s AS s2"])
def test_upstream_rows_reach_a_reader_whatever_the_column_order(monkeypatch, columns):
    # a's WHERE once went to whichever of c's columns evaluated a first
    sql = (
        f"WITH a AS ({WHERE_DEFAULT}), c AS (SELECT {columns} FROM a) SELECT SUM(c.b2) AS x FROM c"
    )
    assert sql_refs(monkeypatch, sql) == {
        "bookmark.open": "output",
        "default.is_default": "filter",
    }


@pytest.mark.parametrize("read", ["a.n", "n"])
def test_column_with_an_empty_shape_is_still_read(monkeypatch, read):
    sql = f"WITH a AS (SELECT {SCALAR} AS n FROM {USAGE_TBL}) SELECT {read} FROM a"
    assert sql_refs(monkeypatch, sql) == {"default.is_default": "filter"}


def test_every_reader_of_a_column_gets_its_holds(monkeypatch):
    # x reads n first and is unread; y reads it second
    sql = (
        f"WITH a AS (SELECT {SCALAR} AS n FROM {USAGE_TBL}), "
        "c AS (SELECT n AS x, n AS y FROM a) SELECT y FROM c"
    )
    assert sql_refs(monkeypatch, sql) == {"default.is_default": "filter"}


def test_ordering_by_a_select_column_decides_rows(monkeypatch):
    inner = f"SELECT is_default AS d, bookmark_open_users AS n FROM {USAGE_TBL} ORDER BY d LIMIT 9"
    refs = sql_refs(monkeypatch, f"WITH a AS ({inner}) SELECT SUM(a.n) AS x FROM a")
    assert refs["default.is_default"] == "filter"


@pytest.mark.parametrize("group", ["d", "1"])
@pytest.mark.parametrize(
    "aggs",
    [
        "COUNT(*) AS n",
        "SUM(bookmark_open_users) AS n",
        "COUNTIF(bookmark_open_users > 0) AS n, MAX(bookmark_open_users) AS mx",
        # a window function is not the GROUP BY's aggregate
        "SUM(bookmark_open_users) AS n, SUM(SUM(bookmark_open_users)) OVER () AS total",
    ],
)
def test_grouping_that_sums_back_up_counts_only_when_read(monkeypatch, group, aggs):
    # metric_definitions_* derived tables group by every dimension; a tile
    # summing a measure gets the same totals whatever the dimensions are
    inner = f"SELECT is_default AS d, {aggs} FROM {USAGE_TBL} GROUP BY {group}"
    refs = sql_refs(monkeypatch, f"WITH a AS ({inner}) SELECT SUM(a.n) AS x FROM a")
    assert "default.is_default" not in refs
    refs = sql_refs(monkeypatch, f"WITH a AS ({inner}) SELECT a.d, SUM(a.n) AS x FROM a GROUP BY 1")
    assert refs["default.is_default"] == "output"


@pytest.mark.parametrize(
    "aggs",
    [
        "ANY_VALUE(bookmark_open_users) AS n",
        "AVG(bookmark_open_users) AS n",
        "COUNT(DISTINCT bookmark_open_users) AS n",
        "SUM(DISTINCT bookmark_open_users) AS n",
        "SUM(bookmark_open_users) / SUM(save_prompt_update_sum_cc) AS n",
        "SUM(bookmark_open_users) AS mx, ANY_VALUE(save_prompt_update_sum_cc) AS n",
    ],
)
def test_grouping_that_changes_a_readers_sums_decides_rows(monkeypatch, aggs):
    # SUM(ANY_VALUE(x)) over the groups depends on what they are
    inner = f"SELECT is_default AS d, {aggs} FROM {USAGE_TBL} GROUP BY d"
    refs = sql_refs(monkeypatch, f"WITH a AS ({inner}) SELECT SUM(a.n) AS x FROM a")
    assert refs["default.is_default"] == "filter"


def test_grouping_without_aggregates_decides_rows(monkeypatch):
    # GROUP BY as DISTINCT: deduplicated rows change any count over them
    inner = f"SELECT is_default AS d, bookmark_open_users AS n FROM {USAGE_TBL} GROUP BY d, n"
    refs = sql_refs(monkeypatch, f"WITH a AS ({inner}) SELECT COUNT(a.n) AS x FROM a")
    assert refs["default.is_default"] == "filter"


def test_only_the_column_read_decides_whether_its_grouping_counts(monkeypatch):
    # summing n over the groups gives its total whatever s is
    inner = (
        f"SELECT is_default AS d, SUM(bookmark_open_users) AS n, "
        f"ANY_VALUE(save_prompt_update_sum_cc) AS s FROM {USAGE_TBL} GROUP BY d"
    )
    refs = sql_refs(monkeypatch, f"WITH a AS ({inner}) SELECT SUM(a.n) AS x FROM a")
    assert "default.is_default" not in refs
    refs = sql_refs(monkeypatch, f"WITH a AS ({inner}) SELECT SUM(a.s) AS x FROM a")
    assert refs["default.is_default"] == "filter"


@pytest.mark.parametrize(
    "reader, counts",
    [
        ("SELECT SUM(a.n) AS x FROM a", False),
        ("SELECT AVG(a.n) AS x FROM a", True),
        ("SELECT COUNT(*) AS x FROM a", True),
    ],
)
def test_grouping_by_an_expression_not_selected(monkeypatch, reader, counts):
    inner = f"SELECT SUM(bookmark_open_users) AS n FROM {USAGE_TBL} GROUP BY is_default"
    refs = sql_refs(monkeypatch, f"WITH a AS ({inner}) {reader}")
    assert ("default.is_default" in refs) == counts


# Grouped by d and h; the readers below never read h, so it counts only where
# they could tell how the rows were grouped
GROUPED = (
    "SELECT is_default AS d, save_prompt_update_sum_cc AS h, "
    f"SUM(bookmark_open_users) AS n FROM {USAGE_TBL} GROUP BY d, h"
)
HIDDEN = "credit_cards.save_prompt_update"


@pytest.mark.parametrize(
    "reader",
    [
        # as Looker writes a sum measure
        "SELECT COALESCE(SUM(a.n * 1), 0) AS x FROM a",
        "SELECT SAFE_DIVIDE(SUM(a.n), 7) AS x FROM a",
        # a rolling average over the reader's own sums
        "SELECT AVG(COALESCE(SUM(a.n), 0)) OVER (ORDER BY 1) AS x FROM a",
        "SELECT SUM(a.n) AS x FROM a WHERE a.d",
        # a column named as the one it sums
        "SELECT SUM(a.n) AS n FROM a",
        "SELECT a.d, SUM(a.n) AS x FROM a GROUP BY 1",
        "SELECT COUNT(DISTINCT a.d) AS x, SUM(a.n) AS y FROM a",
        "SELECT MAX(a.d) AS x FROM a",
    ],
)
def test_reader_adding_the_groups_back_up_cannot_see_them(monkeypatch, reader):
    assert HIDDEN not in sql_refs(monkeypatch, f"WITH a AS ({GROUPED}) {reader}")


@pytest.mark.parametrize(
    "reader",
    [
        "SELECT COUNT(*) AS x FROM a",
        "SELECT AVG(a.n) AS x FROM a",
        "SELECT a.n FROM a",
        "SELECT SUM(DISTINCT a.n) AS x FROM a",
        "SELECT MAX(a.n) AS x FROM a",
        "SELECT SUM(a.n + 1) AS x FROM a",
        "SELECT SUM(a.n) OVER () AS x FROM a",
        "SELECT SUM(a.n) AS x FROM a WHERE a.n > 0",
        "SELECT COUNT(DISTINCT IF(a.n > 0, a.d, NULL)) AS x FROM a",
        "SELECT SUM(a.d) AS x FROM a",
        "SELECT a.* EXCEPT (h) FROM a",
        f"SELECT SUM(a.n) AS x FROM a CROSS JOIN {USAGE_TBL} t",
        "SELECT (SELECT SUM(a.n)) AS x FROM a",
    ],
)
def test_reader_that_can_see_the_groups_counts_them(monkeypatch, reader):
    refs = sql_refs(monkeypatch, f"WITH a AS ({GROUPED}) {reader}")
    assert refs[HIDDEN] == "filter"


@pytest.mark.parametrize("tail", ["HAVING SUM(x) > 10", "ORDER BY n LIMIT 10", "QUALIFY n > 1"])
def test_grouping_picking_rows_by_their_sums_counts(monkeypatch, tail):
    rows = f"SELECT is_default AS d, bookmark_open_users AS x FROM {USAGE_TBL}"
    inner = f"SELECT d, SUM(x) AS n FROM ({rows}) GROUP BY d {tail}"
    refs = sql_refs(monkeypatch, f"WITH a AS ({inner}) SELECT SUM(a.n) AS x FROM a")
    assert refs["default.is_default"] == "filter"


def test_window_column_counts_its_grouping_only_when_read(monkeypatch):
    inner = (
        f"SELECT is_default AS d, SUM(bookmark_open_users) AS n, "
        f"COUNT(*) OVER () AS groups FROM {USAGE_TBL} GROUP BY d"
    )
    assert "default.is_default" not in sql_refs(
        monkeypatch, f"WITH a AS ({inner}) SELECT SUM(a.n) AS x FROM a"
    )
    refs = sql_refs(monkeypatch, f"WITH a AS ({inner}) SELECT SUM(a.groups) AS x FROM a")
    assert refs["default.is_default"] == "filter"


def test_regrouping_reader_counts_only_its_own_grouping(monkeypatch):
    # b re-sums a, so how a split is_default under each hits cannot show; the
    # average over b's groups depends on what b groups by
    inner = (
        f"SELECT is_default AS d, hits AS h, SUM(bookmark_open_users) AS n "
        f"FROM {USAGE_TBL} GROUP BY d, h"
    )
    sql = f"""
    WITH a AS ({inner}), b AS (SELECT a.h, SUM(a.n) AS n FROM a GROUP BY 1)
    SELECT AVG(b.n) AS x FROM b"""
    refs = sql_refs(monkeypatch, sql)
    assert refs["hits"] == "filter"
    assert "default.is_default" not in refs


@pytest.mark.parametrize(
    "reader, counts",
    [("SELECT SUM(a.n) AS x FROM a", False), ("SELECT COUNT(*) AS x FROM a", True)],
)
def test_union_all_keeps_its_branches_grouping_apart(monkeypatch, reader, counts):
    # summing a UNION ALL's column sums each branch's
    sql = f"WITH a AS ({GROUPED} UNION ALL {GROUPED}) {reader}"
    assert (HIDDEN in sql_refs(monkeypatch, sql)) == counts


def test_union_all_of_differently_aggregated_branches_counts_grouping(monkeypatch):
    other = GROUPED.replace("SUM(bookmark_open_users)", "AVG(bookmark_open_users)")
    sql = f"WITH a AS ({GROUPED} UNION ALL {other}) SELECT SUM(a.n) AS x FROM a"
    assert sql_refs(monkeypatch, sql)[HIDDEN] == "filter"


def test_union_distinct_of_groupings_counts_them(monkeypatch):
    # deduplicating whole rows depends on every column, grouped or not
    sql = f"WITH a AS ({GROUPED} UNION DISTINCT {GROUPED}) SELECT SUM(a.n) AS x FROM a"
    assert sql_refs(monkeypatch, sql)[HIDDEN] == "filter"


@pytest.mark.parametrize(
    "reader, counts",
    [("SELECT SUM(n) AS x FROM tmp", False), ("SELECT AVG(n) AS x FROM tmp", True)],
)
def test_temp_table_keeps_its_grouping_apart(monkeypatch, reader, counts):
    sql = f"CREATE TEMP TABLE tmp AS {GROUPED}; {reader}"
    assert (HIDDEN in sql_refs(monkeypatch, sql)) == counts


def test_subquery_reading_a_grouped_column_sees_the_grouping(monkeypatch):
    # SUM over the groups of a constant counts them
    sql = f"WITH a AS ({GROUPED}) SELECT SUM((SELECT 1 WHERE a.d IS NOT NULL)) AS x FROM a"
    assert sql_refs(monkeypatch, sql)[HIDDEN] == "filter"


@pytest.mark.parametrize(
    "reader, counts",
    [
        ("SELECT SUM(a.n) AS x FROM a", False),
        ("SELECT AVG(a.n) AS x FROM a", True),
        ("SELECT COUNT(*) AS x FROM a", True),
    ],
)
def test_group_by_all_groups_by_every_key(monkeypatch, reader, counts):
    inner = GROUPED.replace("GROUP BY d, h", "GROUP BY ALL")
    assert (HIDDEN in sql_refs(monkeypatch, f"WITH a AS ({inner}) {reader}")) == counts


@pytest.mark.parametrize(
    "inner_n, reader, counts",
    [
        # Looker's sum measure over a NUMERIC cast
        ("SUM(bookmark_open_users)", "SUM(CAST(a.n AS NUMERIC))", False),
        ("SUM(bookmark_open_users)", "SUM(SAFE_CAST(a.n AS FLOAT64))", False),
        ("CAST(SUM(bookmark_open_users) AS NUMERIC)", "SUM(a.n)", False),
        # rounding each group before the sum
        ("SUM(bookmark_open_users)", "SUM(CAST(a.n AS INT64))", True),
        ("CAST(SUM(bookmark_open_users) AS INT64)", "SUM(a.n)", True),
        # '10' sorts before '9'
        ("MIN(bookmark_open_users)", "MIN(CAST(a.n AS STRING))", True),
    ],
)
def test_cast_passes_only_when_it_keeps_the_sum_and_order(monkeypatch, inner_n, reader, counts):
    inner = GROUPED.replace("SUM(bookmark_open_users)", inner_n)
    sql = f"WITH a AS ({inner}) SELECT {reader} AS x FROM a"
    assert (HIDDEN in sql_refs(monkeypatch, sql)) == counts


def test_window_function_with_ignore_nulls_is_not_the_groupings_aggregate():
    sql = "SELECT d, LAST_VALUE(v IGNORE NULLS) OVER (ORDER BY d) AS v FROM t GROUP BY d, v"
    select = L.parse_script(sql)[1]
    assert L.regroups(select)


@pytest.mark.parametrize("group", ["is_default", "1"])
def test_grouping_by_a_column_a_star_forwards_from_a_table(monkeypatch, group):
    inner = (
        f"SELECT * EXCEPT (bookmark_open_users, save_prompt_update_sum_cc, hits), "
        f"AVG(bookmark_open_users) AS n FROM {USAGE_TBL} GROUP BY {group}"
    )
    refs = sql_refs(monkeypatch, f"WITH a AS ({inner}) SELECT AVG(a.n) AS x FROM a")
    assert refs["default.is_default"] == "filter"
    refs = sql_refs(monkeypatch, f"WITH a AS ({inner}) SELECT SUM(a.n) AS x FROM a")
    assert refs["default.is_default"] == "filter"


def test_union_in_a_derived_table_is_held(monkeypatch):
    branch = f"SELECT bookmark_open_users AS b, save_prompt_update_sum_cc AS s FROM {USAGE_TBL}"
    sql = f"WITH a AS ({branch} UNION ALL {branch}) SELECT SUM(a.b) AS x FROM a"
    assert sql_refs(monkeypatch, sql) == {"bookmark.open": "output"}


def test_union_branch_columns_line_up_by_position(monkeypatch):
    sql = f"""
    WITH a AS (
      SELECT bookmark_open_users AS b FROM {USAGE_TBL}
      UNION ALL
      SELECT save_prompt_update_sum_cc AS other FROM {USAGE_TBL})
    SELECT SUM(a.b) AS x FROM a"""
    assert sql_refs(monkeypatch, sql) == {
        "bookmark.open": "output",
        "credit_cards.save_prompt_update": "output",
    }


@pytest.mark.parametrize(
    "outer",
    [
        "SELECT COUNT(*) AS n FROM a",
        f"SELECT 1 AS x FROM {USAGE_TBL} WHERE EXISTS (SELECT 1 FROM a)",
    ],
)
def test_reading_only_the_rows_counts_their_filters(monkeypatch, outer):
    refs = sql_refs(monkeypatch, f"WITH a AS ({WHERE_DEFAULT}) {outer}")
    assert refs == {"default.is_default": "filter"}


# Found in a second review: holds that leaked from unread scopes, were lost on
# recomputation, or missed a clause that names a SELECT column.
AB = f"SELECT bookmark_open_users AS b, save_prompt_update_sum_cc AS s FROM {USAGE_TBL}"


@pytest.mark.parametrize(
    "c",
    [
        "SELECT * EXCEPT (s) FROM a",
        f"SELECT * FROM ({AB})",
        "SELECT * FROM a UNION ALL SELECT * FROM a",
    ],
)
def test_star_forwards_each_column_hold_to_its_own_column(monkeypatch, c):
    refs = sql_refs(monkeypatch, f"WITH a AS ({AB}), c AS ({c}) SELECT c.b FROM c")
    assert refs == {"bookmark.open": "output"}


@pytest.mark.parametrize(
    "a",
    [
        f"SELECT {SCALAR} AS n FROM {USAGE_TBL}",
        f"SELECT 1 AS n FROM {USAGE_TBL} WHERE 1 IN (SELECT bookmark_open_users FROM {USAGE_TBL})",
        f"SELECT (SELECT MAX(x) FROM UNNEST(hits) x) AS m FROM {USAGE_TBL}",
    ],
)
def test_subquery_in_an_unread_cte_is_not_credited(monkeypatch, a):
    assert sql_refs(monkeypatch, f"WITH a AS ({a}) SELECT 1 AS x FROM {USAGE_TBL}") == {}


def test_recursive_cte_counts_everything_it_names(monkeypatch):
    sql = f"""
    WITH RECURSIVE r AS ({AB} UNION ALL SELECT r.b, r.s FROM r WHERE r.s < 3)
    SELECT r.b FROM r"""
    assert sql_refs(monkeypatch, sql) == {
        "bookmark.open": "output",
        "credit_cards.save_prompt_update": "filter",
    }


@pytest.mark.parametrize(
    "tail",
    [
        "GROUP BY d HAVING s > 0",
        "GROUP BY d QUALIFY ROW_NUMBER() OVER (ORDER BY s) = 1",
        "GROUP BY d ORDER BY s + 1 LIMIT 9",
    ],
)
def test_clause_naming_a_select_column_decides_rows(monkeypatch, tail):
    inner = (
        "SELECT is_default AS d, SUM(bookmark_open_users) AS b, "
        f"SUM(save_prompt_update_sum_cc) AS s FROM {USAGE_TBL} {tail}"
    )
    refs = sql_refs(monkeypatch, f"WITH a AS ({inner}) SELECT a.b FROM a")
    assert refs["credit_cards.save_prompt_update"] == "filter"


@pytest.mark.parametrize("group", ["ROLLUP(d)", "CUBE(d)", "GROUPING SETS ((d))"])
def test_grouping_sets_by_a_select_column_decide_rows(monkeypatch, group):
    # their subtotal rows change a reader's sums, even of SUMs
    inner = (
        f"SELECT is_default AS d, SUM(bookmark_open_users) AS b FROM {USAGE_TBL} GROUP BY {group}"
    )
    refs = sql_refs(monkeypatch, f"WITH a AS ({inner}) SELECT a.b FROM a")
    assert refs == {"bookmark.open": "output", "default.is_default": "filter"}


def test_position_after_a_star_over_a_table_is_unknown(monkeypatch):
    # ORDER BY 2 is the table's second column, which its shape cannot say
    inner = f"SELECT *, save_prompt_update_sum_cc AS s2 FROM {USAGE_TBL} ORDER BY 2 LIMIT 1"
    refs = sql_refs(monkeypatch, f"WITH a AS ({inner}) SELECT a.bookmark_open_users FROM a")
    assert "credit_cards.save_prompt_update" not in refs


def test_position_after_a_star_over_a_cte_is_known(monkeypatch):
    sql = f"""
    WITH a AS ({AB}), c AS (SELECT *, 1 AS one FROM a ORDER BY 2 LIMIT 1)
    SELECT c.b FROM c"""
    assert sql_refs(monkeypatch, sql) == {
        "bookmark.open": "output",
        "credit_cards.save_prompt_update": "filter",
    }


def test_distinct_decides_rows_by_every_column(monkeypatch):
    inner = AB.replace("SELECT", "SELECT DISTINCT", 1)
    refs = sql_refs(monkeypatch, f"WITH a AS ({inner}) SELECT COUNT(*) AS n FROM a")
    assert refs == {"bookmark.open": "filter", "credit_cards.save_prompt_update": "filter"}


def test_union_distinct_decides_rows_by_every_column(monkeypatch):
    sql = f"""
    WITH u AS ({AB} UNION DISTINCT SELECT bookmark_open_users, 0 FROM {USAGE_TBL})
    SELECT u.b FROM u"""
    refs = sql_refs(monkeypatch, sql)
    assert refs["credit_cards.save_prompt_update"] == "filter"


def test_temp_table_columns_count_only_when_read(monkeypatch):
    sql = f"CREATE TEMP TABLE tmp AS WITH a AS ({AB}) SELECT a.b, a.s FROM a; SELECT b FROM tmp"
    assert sql_refs(monkeypatch, sql) == {"bookmark.open": "output"}


def test_reading_a_struct_field_counts_only_that_field(monkeypatch):
    sql = f"""
    WITH a AS (
      SELECT STRUCT(bookmark_open_users AS x, save_prompt_update_sum_cc AS y) AS st
      FROM {USAGE_TBL})
    SELECT a.st.x FROM a"""
    assert sql_refs(monkeypatch, sql) == {"bookmark.open": "output"}


def test_unreadable_scope_counts_everything_held(monkeypatch):
    # a scope that raised may be what read a held column, so nothing is dropped
    real = L.Resolver.projection

    def projection(self, proj, scope):
        if proj.alias_or_name == "boom":
            raise RuntimeError("unreadable")
        return real(self, proj, scope)

    monkeypatch.setattr(L.Resolver, "projection", projection)
    sql = (
        f"WITH a AS ({WHERE_DEFAULT}), bad AS (SELECT a.s AS boom FROM a) "
        "SELECT SUM(a.b) AS x FROM a"
    )
    refs = sql_refs(monkeypatch, sql, note=L.partial_note(["RuntimeError"]))
    assert refs["credit_cards.save_prompt_update"] == "filter"


def test_unreadable_scope_counts_what_temp_tables_it_names_hold(monkeypatch):
    # what a temp table holds is shared across statements, so the failing
    # statement's own release does not reach it
    real = L.Resolver.projection

    def projection(self, proj, scope):
        if proj.alias_or_name == "boom":
            raise RuntimeError("unreadable")
        return real(self, proj, scope)

    monkeypatch.setattr(L.Resolver, "projection", projection)
    sql = (
        f"CREATE TEMP TABLE tmp AS {WHERE_DEFAULT}; "
        f"WITH bad AS (SELECT tmp.b AS boom FROM tmp) SELECT 1 AS x FROM {USAGE_TBL}"
    )
    refs = sql_refs(monkeypatch, sql, note=L.partial_note(["RuntimeError"]))
    assert refs == {
        "bookmark.open": "filter",
        "credit_cards.save_prompt_update": "filter",
        "default.is_default": "filter",
    }


def test_unreadable_scope_leaves_temp_tables_it_does_not_name(monkeypatch):
    real = L.Resolver.projection

    def projection(self, proj, scope):
        if proj.alias_or_name == "boom":
            raise RuntimeError("unreadable")
        return real(self, proj, scope)

    monkeypatch.setattr(L.Resolver, "projection", projection)
    sql = (
        f"CREATE TEMP TABLE tmp AS {WHERE_DEFAULT}; "
        f"WITH bad AS (SELECT 1 AS boom FROM {USAGE_TBL}) SELECT 1 AS x FROM {USAGE_TBL}"
    )
    assert sql_refs(monkeypatch, sql, note=L.partial_note(["RuntimeError"])) == {}


def test_sql_past_the_limit_is_not_sent_to_a_worker(monkeypatch, tmp_path):
    sent = []

    def pool_map(work, todo, **kwargs):
        for key, sql in todo:
            sent.append(key)
            yield key, ({}, {}, None), 0.0

    monkeypatch.setattr(looker, "MAX_SQL", 10)
    monkeypatch.setattr(looker, "API_CACHE", tmp_path)
    monkeypatch.setattr(looker, "snapshot", lambda: "test")
    monkeypatch.setattr(looker, "pool_map", pool_map)
    monkeypatch.setattr(L, "persistent_udfs", lambda: None)
    short, long = (json.dumps(["model", view, ["f"], None]) for view in ("short", "long"))
    out = looker.resolve_all([(short, "SELECT 1"), (long, "SELECT " + "x, " * 10 + "1")])
    assert sent == [short]
    assert out[long] == ({}, {}, "too long")
