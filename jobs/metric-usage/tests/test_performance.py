"""Queries that once stalled the resolver past Looker's 60 second limit. Each
takes milliseconds now, so the bound is loose."""

import time

from harness import resolve, table
from metric_usage import lineage as L

LIMIT = 5

COUNTERS = table("app_stable.metrics_v1", {f"metrics.counter.c{i}": f"c{i}" for i in range(60)})


def timed(sql, *tables):
    start = time.monotonic()
    r = resolve(sql, *tables)
    return r, time.monotonic() - start


def test_nested_case_is_linear():
    # each level of a CASE whose branches are not all structs evaluated every
    # child again (49 levels in report_bitrise_builds); 22 levels without the
    # fix is four million evaluations
    expr = "0"
    for i in range(22):
        expr = f"CASE WHEN metrics.counter.c{i} > 0 THEN {expr} ELSE {i} END"
    r, took = timed(
        f"SELECT {expr} AS x FROM `moz-fx-data-shared-prod.app_stable.metrics_v1`", COUNTERS
    )
    assert took < LIMIT
    assert len(r.carried("x")) == 22


def test_alias_fall_through_skips_unnests():
    # t.x where x carries nothing falls through to reading t as a column, and
    # that once evaluated every UNNEST in the FROM, each falling through again
    # (the client_counts exposure chunks have 60 LEFT JOIN UNNESTs). It takes
    # arrays that carry nothing: without the fix 8 joins took 6 seconds and 10
    # over 20.
    counts = table("app.client_counts", {"id": "client_id"})
    joins = "\n".join(f"LEFT JOIN UNNEST(client_counts.x{i}) AS u{i}" for i in range(12))
    r, took = timed(
        f"""
        SELECT client_counts.nothing AS n, client_counts.id AS id
        FROM `moz-fx-data-shared-prod.app.client_counts` AS client_counts
        {joins}""",
        counts,
    )
    assert took < LIMIT
    assert set(r.carried("id")) == {"client_id"}


def test_wide_unpivot_is_linear():
    # unpivoted() built the value column by copying it for every column, and
    # every lookup through the UNPIVOT read each column again; the use counter
    # aggregates unpivot about 3,000. Without the fix 16,000 took 8 seconds.
    cols = {f"c{i}": f"m{i}" for i in range(16000)}
    wide = table("app.wide_v1", cols)
    r, took = timed(
        "SELECT metric, value, value + 1 AS plus FROM `moz-fx-data-shared-prod.app.wide_v1` "
        f"UNPIVOT(value FOR metric IN ({', '.join(cols)}))",
        wide,
    )
    assert took < LIMIT
    assert len(r.carried("value")) == 16000


def test_unpivot_shape_is_built_once(monkeypatch):
    # every reference through the UNPIVOT once built its shape again. Counted
    # rather than timed: a query large enough to pass LIMIT without the fix
    # takes seconds with it.
    calls = []
    real = L.unpivoted

    def counted(s, pivot):
        calls.append(pivot)
        return real(s, pivot)

    monkeypatch.setattr(L, "unpivoted", counted)
    cols = {f"c{i}": f"m{i}" for i in range(20)}
    refs = ", ".join(f"MAX(IF(metric = '{c}', value, NULL)) AS x_{c}" for c in cols)
    r = resolve(
        f"SELECT {refs} FROM `moz-fx-data-shared-prod.app.wide_v1` "
        f"UNPIVOT(value FOR metric IN ({', '.join(cols)}))",
        table("app.wide_v1", cols),
    )
    assert len(calls) == 1
    assert len(r.carried("x_c0")) == 20
