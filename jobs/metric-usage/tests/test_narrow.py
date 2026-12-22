"""narrow(): a column fed by a positional pack of probes (clients_daily's
map_sum_aggregates[OFFSET(95)].map AS ..._sum) is cut down to the probe its
name says it holds."""

from harness import resolve, table
from metric_usage import lineage as L

LEAVES = {
    "a": "tab_open",
    "b": "tab_close",
    "c": "uri_count",
    "d": "total_uri_count",
    "e": "search_count",
    "f": "ad_click",
}


def pack(*mids):
    return L.Leaf({m: (1, "t:packed", True, True) for m in mids})


def big(leaves):
    """leaves padded to a pack's size with probes no column is named for."""
    pad = {f"pad{i}": f"zz{i}_unrelated" for i in range(L.PACK_MIN)}
    return {**pad, **leaves}


def test_column_named_for_one_probe_is_narrowed():
    cut, did = L.narrow(("tab_open_sum",), pack(*LEAVES), LEAVES)
    assert did
    assert set(cut) == {"a"}


def test_longest_name_wins():
    cut, did = L.narrow(("total_uri_count_sum",), pack(*LEAVES), LEAVES)
    assert set(cut) == {"d"}


def test_no_name_match_is_left_alone():
    cut, did = L.narrow(("something_else",), pack(*LEAVES), LEAVES)
    assert not did
    assert set(cut) == set(LEAVES)


def test_tie_is_left_alone():
    leaves = dict(LEAVES, g="tab_open")
    cut, did = L.narrow(("tab_open_sum",), pack(*leaves), leaves)
    assert not did


def test_small_combination_is_not_a_pack():
    # below NARROW_MIN it is more likely a real combination, such as COALESCE
    # of a scalar and its older histogram
    cut, did = L.narrow(("tab_open",), pack("a", "b", "c", "d"), LEAVES)
    assert not did
    assert set(cut) == {"a", "b", "c", "d"}


def test_packed_map_key_and_value_are_named_by_their_column():
    # map_sum_aggregates[OFFSET(14)].map AS scalar_parent_tab_open_sum gives
    # the column a key and a value, each with the whole pack
    for field in ("key", "value"):
        cut, did = L.narrow(("scalar_parent_tab_open_sum", field), pack(*LEAVES), LEAVES)
        assert did
        assert set(cut) == {"a"}


def test_column_missing_the_probes_first_words_is_narrowed_by_its_tail():
    # clients_daily_v6 names browser_search_content_urlbar's column
    # search_content_urlbar_sum, and browser_search_ad_clicks' ad_clicks
    # f, ad_click, would match ad_clicks whole, and a whole match comes first
    leaves = {k: v for k, v in LEAVES.items() if k != "f"}
    leaves.update(
        g="browser_search_content_urlbar",
        h="browser_search_content_urlbar_searchmode",
        i="browser_search_ad_clicks",
    )
    for column, want in (
        ("search_content_urlbar_sum", "g"),
        ("search_content_urlbar_searchmode_sum", "h"),
        ("ad_clicks", "i"),
    ):
        cut, did = L.narrow((column,), pack(*big(leaves)), big(leaves))
        assert did and set(cut) == {want}, column


def test_one_word_tail_is_not_enough():
    leaves = big(dict(LEAVES, g="browser_clicks"))
    cut, did = L.narrow(("clicks_sum",), pack(*leaves), leaves)
    assert not did


def test_tail_inside_a_longer_name_is_left_alone():
    # ad_clicks_count_all adds up every ad click probe
    leaves = {k: v for k, v in LEAVES.items() if k != "f"}
    leaves = big(dict(leaves, i="browser_search_ad_clicks"))
    cut, did = L.narrow(("ad_clicks_count_all",), pack(*leaves), leaves)
    assert not did


def test_small_sum_named_for_a_tail_is_left_alone():
    # unified_metrics' search_with_ads is search_with_ads_count_all, the sum
    # of every with-ads probe, not browser_search_with_ads alone
    leaves = {k: v for k, v in LEAVES.items() if k != "f"}
    leaves.update(g="browser_search_with_ads", h="browser_search_withads_urlbar")
    cut, did = L.narrow(("search_with_ads",), pack(*leaves), leaves)
    assert not did


def test_tail_with_a_word_other_than_sum_is_left_alone():
    # without e, search_count, which the name contains whole
    leaves = big({**{k: v for k, v in LEAVES.items() if k != "e"}, "g": "browser_search_count"})
    for column in ("search_count_all", "search_count_max"):
        cut, did = L.narrow((column,), pack(*leaves), leaves)
        assert not did, column


def test_columns_sharing_one_packed_struct_each_keep_their_own_cut():
    # every map_sum_aggregates[OFFSET(i)].map resolves to the same {key,
    # value} dict, and cutting it in place gave every column the last cut
    leaves = big({"a": "m0_thing", "b": "m1_thing", "c": "m2_thing"})
    shared = {"key": pack(*leaves), "value": pack(*leaves)}
    out = {f"scalar_parent_m{i}_thing_sum": shared for i in range(3)}
    assert L.narrow_outputs(out, leaves) == 6
    for i, m in enumerate("abc"):
        for field in ("key", "value"):
            assert set(out[f"scalar_parent_m{i}_thing_sum"][field]) == {m}


def test_unpivot_value_named_for_a_tail_keeps_every_metric():
    # an UNPIVOT's value column can hold as many metrics as a pack, but each
    # row is one of them, so load_count is not page_load_count alone
    leaves = big({"g": "page_load_count"})
    wide = table("app.wide_v1", {leaf: m for m, leaf in leaves.items()})
    r = resolve(
        "SELECT metric, load_count FROM `moz-fx-data-shared-prod.app.wide_v1` "
        f"UNPIVOT(load_count FOR metric IN ({', '.join(leaves.values())}))",
        wide,
    )
    assert L.narrow_outputs(r.out, leaves) == 0
    assert set(r.carried("load_count")) == set(leaves)

    # nor in a table built from that one
    sql = "SELECT SUM(load_count) AS load_count_sum FROM `moz-fx-data-shared-prod.app.long_v1`"
    r = resolve(sql, r.shape_for("app.long_v1"))
    assert L.narrow_outputs(r.out, leaves) == 0
    assert set(r.carried("load_count_sum")) == set(leaves)
