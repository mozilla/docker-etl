"""Window generation and the age refusal, which are pure functions of a run date."""

import datetime
import re
import sqlite3
import types

import pytest

from highwind import discovery, units
from highwind.metrics import CUMULATIVE_WEEKLY, DISJOINT_WEEKLY, Metric

AS_OF = datetime.date(2026, 8, 1)


def experiment(start_date, end_date=None):
    return discovery.Experiment(
        slug="a-slug",
        start_date=start_date,
        end_date=end_date,
        reference_branch="control",
        treatment_branches=("treatment-a", "treatment-b"),
        unit=units.resolve("firefox_desktop", "normandy_id"),
    )


def metric(*window_rules):
    return Metric(
        name="a-metric",
        source="clients_daily",
        reducer=None,
        window_rules=window_rules,
    )


def test_cumulative_windows_are_labelled_cumu_and_all_start_at_enrollment():
    windows = discovery.generate_windows(CUMULATIVE_WEEKLY, tenure_days=21)

    assert [window.label for window in windows] == ["cumu:1", "cumu:2", "cumu:3"]
    assert [(window.start, window.end) for window in windows] == [(0, 6), (0, 13), (0, 20)]
    assert [window.length for window in windows] == [7, 14, 21]


def test_disjoint_windows_are_labelled_week_and_partition_tenure():
    windows = discovery.generate_windows(DISJOINT_WEEKLY, tenure_days=21)

    assert [window.label for window in windows] == ["week:1", "week:2", "week:3"]
    assert [(window.start, window.end) for window in windows] == [(0, 6), (7, 13), (14, 20)]
    assert [window.length for window in windows] == [7, 7, 7]


def test_a_window_is_generated_only_once_a_unit_could_have_completed_it():
    assert discovery.generate_windows(CUMULATIVE_WEEKLY, tenure_days=6) == []
    assert [window.label for window in discovery.generate_windows(CUMULATIVE_WEEKLY, 7)] == [
        "cumu:1"
    ]
    assert [window.label for window in discovery.generate_windows(CUMULATIVE_WEEKLY, 13)] == [
        "cumu:1"
    ]
    assert [window.label for window in discovery.generate_windows(CUMULATIVE_WEEKLY, 14)] == [
        "cumu:1",
        "cumu:2",
    ]


def test_an_unrecognised_window_kind_is_refused_rather_than_guessed_at():
    with pytest.raises(ValueError):
        discovery.generate_windows({"kind": "rolling", "length": 7}, tenure_days=30)


def test_the_window_series_stops_at_the_horizon_however_long_the_experiment_ran():
    windows = discovery.windows_for(metric(CUMULATIVE_WEEKLY), tenure_days=10 * 365)

    assert len(windows) == discovery.MAX_WINDOW_DAYS // 7
    assert windows[-1].end < discovery.MAX_WINDOW_DAYS


def test_a_metric_declaring_both_families_gets_the_windows_of_each():
    windows = discovery.windows_for(
        metric(CUMULATIVE_WEEKLY, DISJOINT_WEEKLY), tenure_days=14
    )

    assert [window.label for window in windows] == ["cumu:1", "cumu:2", "week:1", "week:2"]


def test_tenure_is_counted_from_the_first_enrollment_to_the_run_date():
    assert experiment(AS_OF - datetime.timedelta(days=30)).tenure_days(AS_OF) == 30
    assert experiment(AS_OF).tenure_days(AS_OF) == 0


def test_a_recipe_is_too_old_from_the_age_limit_onwards():
    limit = discovery.MAX_EXPERIMENT_AGE_DAYS
    day_before = experiment(AS_OF - datetime.timedelta(days=limit - 1))
    on_the_limit = experiment(AS_OF - datetime.timedelta(days=limit))
    day_after = experiment(AS_OF - datetime.timedelta(days=limit + 1))

    assert day_before.too_old(AS_OF) is False
    assert on_the_limit.too_old(AS_OF) is True
    assert day_after.too_old(AS_OF) is True


def test_branches_lists_the_reference_first():
    assert experiment(AS_OF).branches == ("control", "treatment-a", "treatment-b")


def metric_config(name, friendly_name=None, description=None, bigger_is_better=None):
    return {
        "name": name,
        "friendly_name": friendly_name,
        "description": description,
        "bigger_is_better": bigger_is_better,
    }


def segment_config(name, friendly_name=None, description=None):
    return {
        "name": name,
        "friendly_name": friendly_name,
        "description": description,
    }


def mirror_row(**overrides):
    """One row of the mirror, in the shape `discover` reads."""
    return types.SimpleNamespace(
        **{
            "slug": "a-slug",
            "app_name": "firefox_desktop",
            "app_id": "firefox-desktop",
            "randomization_unit": "normandy_id",
            "start_date": AS_OF - datetime.timedelta(days=30),
            "end_date": None,
            "reference_branch": "control",
            "branch_slugs": ["control", "treatment"],
            "metric_configs": [],
            "segment_configs": [],
            **overrides,
        }
    )


class FakeClient:
    """Stands in for a BigQuery client returning a fixed mirror result."""

    def __init__(self, rows):
        self.rows = rows
        self.job_config = None

    def query(self, sql, job_config=None):
        self.job_config = job_config
        return types.SimpleNamespace(result=lambda: self.rows)


def query_parameter(client, name):
    return next(param for param in client.job_config.query_parameters if param.name == name)


def test_an_experiment_is_analysed_at_the_unit_its_own_recipe_randomized_on():
    experiments, skipped = discovery.discover(
        FakeClient(
            [
                mirror_row(slug="grouped", randomization_unit="group_id"),
                mirror_row(slug="by-client", randomization_unit="normandy_id"),
            ]
        ),
        AS_OF,
    )

    assert skipped == []
    assert {experiment.slug: experiment.unit.kind for experiment in experiments} == {
        "grouped": units.PROFILE_GROUP_ID,
        "by-client": units.CLIENT_ID,
    }


def test_an_experiment_carries_its_own_deduplicated_metric_names():
    experiments, _ = discovery.discover(
        FakeClient(
            [
                mirror_row(
                    metric_configs=[
                        metric_config("active_hours", friendly_name="Active hours"),
                        # `metric_config.metrics` holds one entry per metric, so a repeated name is
                        # not expected from the mirror; `metric_display` keys on name regardless, so
                        # a repeat still collapses to one entry rather than raising.
                        metric_config("active_hours", friendly_name="Active hours"),
                        metric_config("retained_dau", friendly_name="Retained (DAU)"),
                    ]
                )
            ]
        ),
        AS_OF,
    )

    (experiment,) = experiments
    assert experiment.metric_names == ("active_hours", "retained_dau")
    assert experiment.metrics["active_hours"].friendly_name == "Active hours"


def test_a_rollout_with_no_metric_config_carries_no_metrics():
    experiments, _ = discovery.discover(
        FakeClient([mirror_row(metric_configs=[])]), AS_OF
    )

    (experiment,) = experiments
    assert experiment.metric_names == ()


def test_an_experiment_carries_its_own_selected_segment_names():
    experiments, _ = discovery.discover(
        FakeClient(
            [
                mirror_row(
                    segment_configs=[
                        segment_config("regular_user", friendly_name="Regular user"),
                        segment_config("new_profile", friendly_name="New profile"),
                    ]
                )
            ]
        ),
        AS_OF,
    )

    (experiment,) = experiments
    assert experiment.segment_names == ("new_profile", "regular_user")
    assert experiment.segments["regular_user"].friendly_name == "Regular user"


def test_an_experiment_with_no_segment_config_carries_no_segments():
    experiments, _ = discovery.discover(
        FakeClient([mirror_row(segment_configs=[])]), AS_OF
    )

    (experiment,) = experiments
    assert experiment.segment_names == ()


def test_an_experiment_carries_its_own_dataset_from_the_mirrors_app_id():
    experiments, _ = discovery.discover(
        FakeClient(
            [
                mirror_row(
                    app_name="fenix",
                    randomization_unit="nimbus_id",
                    app_id="org.mozilla.firefox_beta",
                )
            ]
        ),
        AS_OF,
    )

    (experiment,) = experiments
    assert experiment.dataset == "org_mozilla_firefox_beta"


def test_a_desktop_experiment_carries_no_dataset():
    # Desktop ships one app id on every channel and no desktop source is templated on a channel
    # dataset, so desktop never looks one up, however its app id would resolve.
    experiments, _ = discovery.discover(FakeClient([mirror_row()]), AS_OF)

    (experiment,) = experiments
    assert experiment.dataset is None


@pytest.mark.parametrize(
    "app_id, dataset",
    [
        ("org.mozilla.firefox", "org_mozilla_firefox"),
        ("org.mozilla.firefox_beta", "org_mozilla_firefox_beta"),
        ("org.mozilla.fenix", "org_mozilla_fenix"),
        ("org.mozilla.ios.Firefox", "org_mozilla_ios_firefox"),
        ("org.mozilla.ios.FirefoxBeta", "org_mozilla_ios_firefoxbeta"),
        ("org.mozilla.ios.Fennec", "org_mozilla_ios_fennec"),
    ],
)
def test_channel_dataset_looks_up_a_known_mobile_app_id(app_id, dataset):
    assert discovery.channel_dataset(app_id) == dataset


def test_channel_dataset_refuses_an_unknown_app_id():
    assert discovery.channel_dataset("org.mozilla.unknown") is None


def test_a_randomization_unit_with_no_analysis_unit_is_skipped_not_defaulted():
    # The refusal is the point: analysing at a grain the recipe did not randomize on produces
    # intervals that look no different from correct ones.
    experiments, skipped = discovery.discover(
        FakeClient([mirror_row(randomization_unit="nimbus_id")]), AS_OF
    )

    assert experiments == []
    assert len(skipped) == 1
    slug, why, refused = skipped[0]
    assert slug == "a-slug"
    assert refused is None
    assert "firefox_desktop" in why
    assert "nimbus_id" in why


def test_an_experiment_with_no_app_id_is_skipped_not_defaulted():
    # The refusal is the point: defaulting an unknown channel to release would silently analyse a
    # beta or nightly recipe against the wrong data.
    experiments, skipped = discovery.discover(FakeClient([mirror_row(app_id=None)]), AS_OF)

    assert experiments == []
    assert len(skipped) == 1
    slug, why, refused = skipped[0]
    assert slug == "a-slug"
    assert refused is None
    assert "app_id" in why


def test_a_mobile_experiment_with_an_unknown_app_id_is_skipped_not_defaulted():
    # The refusal is the point: a mobile app id this job has no channel dataset constant for
    # must not fall back to anything, the same as a missing app id.
    experiments, skipped = discovery.discover(
        FakeClient(
            [
                mirror_row(
                    app_name="fenix",
                    randomization_unit="nimbus_id",
                    app_id="org.mozilla.unknown",
                )
            ]
        ),
        AS_OF,
    )

    assert experiments == []
    assert len(skipped) == 1
    slug, why, refused = skipped[0]
    assert slug == "a-slug"
    assert refused is None
    assert "org.mozilla.unknown" in why
    assert "channel dataset" in why


def end_date_clause():
    """The one clause of the discovery query that decides a recipe by its end date."""
    clauses = [
        line.strip().removeprefix("AND ").strip()
        for line in discovery.DISCOVERY_SQL.splitlines()
        if line.strip().startswith("AND ") and "end_date" in line
    ]
    assert len(clauses) == 1, f"expected one end_date clause, found {clauses}"
    return clauses[0]


def selected(end_date, as_of=AS_OF):
    """Whether the query selects a recipe with this end date on `as_of`.

    The decision belongs to the query rather than to `discover`, because filtering in Python would
    fetch every recipe the mirror holds only to drop it. So the clause is read back out of the query
    and evaluated, rather than restated here: a restatement can agree with itself while the query
    says something else. ISO dates order lexicographically, so the comparison means the same thing
    in sqlite as it does in BigQuery.
    """
    clause = end_date_clause().replace("@as_of", f"'{as_of.isoformat()}'")
    with sqlite3.connect(":memory:") as connection:
        rows = connection.execute(
            f"SELECT 1 FROM (SELECT ? AS end_date) WHERE {clause}",
            (end_date.isoformat() if end_date else None,),
        ).fetchall()
    return rows != []


def test_a_live_recipe_is_selected():
    assert selected(None) is True


def test_a_recipe_whose_end_date_is_still_ahead_is_selected():
    assert selected(AS_OF + datetime.timedelta(days=1)) is True
    assert selected(AS_OF + datetime.timedelta(days=30)) is True


def test_a_recipe_is_selected_on_the_run_date_it_ends_on():
    # The run this exists for. Windows mature against the run date, so the tier a recipe's units
    # completed on their last day under treatment is reportable only on a run whose as_of reached
    # the end date, and without this run the frozen result stops a tier short of it.
    assert selected(AS_OF) is True


def test_a_recipe_is_dropped_once_the_run_date_is_past_its_end_date():
    # A window here would reach past the treatment period for some of its units, so it is not a
    # contrast. One day past is enough to drop it, and it stays dropped.
    assert selected(AS_OF - datetime.timedelta(days=1)) is False
    assert selected(AS_OF - datetime.timedelta(days=30)) is False


NO_STATS_ROW = object()


def discovered(mirror_end_date, stats_end_date=NO_STATS_ROW, as_of=AS_OF):
    """Whether the query selects a recipe on `as_of`, and the end date it reads for it.

    `stats_end_date` is the v6 copy's end date for the recipe, or `NO_STATS_ROW` where the copy has
    no row for it. As with `selected`, the end date expression, the join that feeds it and the
    selection clause are read back out of the query and run against one-row tables named as the
    query names them, rather than restated here.
    """
    derived = re.search(
        r"(CASE\b.*?\bEND AS end_date)\s+(FROM `[^`]+` AS mirror\s+LEFT JOIN [^\n]+)",
        discovery.DISCOVERY_SQL,
        re.DOTALL,
    )
    assert derived, "expected the end date to be derived from a join on the mirror"
    expression, source = derived.groups()
    clause = end_date_clause().replace("@as_of", f"'{as_of.isoformat()}'")
    with sqlite3.connect(":memory:") as connection:
        connection.execute(f"CREATE TABLE `{discovery.MIRROR}` (normandy_slug, end_date)")
        connection.execute(f"CREATE TABLE `{discovery.EXPERIMENTS_STATS}` (slug, end_date)")
        connection.execute(
            f"INSERT INTO `{discovery.MIRROR}` VALUES ('a-slug', ?)",
            (mirror_end_date.isoformat() if mirror_end_date else None,),
        )
        if stats_end_date is not NO_STATS_ROW:
            connection.execute(
                f"INSERT INTO `{discovery.EXPERIMENTS_STATS}` VALUES ('a-slug', ?)",
                (stats_end_date.isoformat() if stats_end_date else None,),
            )
        rows = connection.execute(
            f"SELECT end_date FROM (SELECT {expression} {source}) WHERE {clause}"
        ).fetchall()
        (end_date,) = connection.execute(f"SELECT {expression} {source}").fetchone()
    return rows != [], datetime.date.fromisoformat(end_date) if end_date else None


def test_a_live_holdback_is_selected_when_the_mirror_reports_a_past_rerun_as_its_end_date():
    # v8, and so the mirror, reports a holdback with weekly reruns as ending on its latest rerun.
    # The v6 copy has no end date for it, so it is live: selected, and read with no end date, which
    # is what keeps it out of the ended experiment's final-run handling.
    last_rerun = AS_OF - datetime.timedelta(days=2)

    is_selected, end_date = discovered(last_rerun, stats_end_date=None)

    assert is_selected is True
    assert end_date is None
    experiments, skipped = discovery.discover(
        FakeClient([mirror_row(end_date=end_date)]), AS_OF
    )
    assert skipped == []
    assert experiments[0].end_date is None
    assert experiments[0].ended(AS_OF) is False


def test_an_experiment_that_has_ended_is_still_dropped_after_its_end_date():
    ended_on = AS_OF - datetime.timedelta(days=1)

    assert discovered(ended_on, stats_end_date=ended_on) == (False, ended_on)


def test_the_mirror_end_date_stands_where_the_v6_copy_has_one_of_its_own():
    # The v6 copy only ever cancels an end date. Where it has one, the mirror is authoritative.
    ended_on = AS_OF - datetime.timedelta(days=1)
    ending = AS_OF + datetime.timedelta(days=7)

    assert discovered(ended_on, stats_end_date=ending) == (False, ended_on)
    assert discovered(ending, stats_end_date=ended_on) == (True, ending)


def test_the_mirror_end_date_stands_for_a_recipe_the_v6_copy_has_no_row_for():
    ended_on = AS_OF - datetime.timedelta(days=1)

    assert discovered(ended_on) == (False, ended_on)
    assert discovered(None) == (True, None)


def test_a_slug_filter_reports_only_refusals_rather_than_every_recipe_it_passed_over():
    # The slugs were named by the caller, so the rest of the mirror is out of scope rather than
    # declined, and listing it would bury the refusals the list exists to surface.
    experiments, skipped = discovery.discover(
        FakeClient([mirror_row(slug="wanted"), mirror_row(slug="not-wanted")]),
        AS_OF,
        only_slugs=["wanted"],
    )

    assert [experiment.slug for experiment in experiments] == ["wanted"]
    assert skipped == []


def test_a_unit_this_app_does_not_declare_is_skipped_even_where_another_app_declares_it():
    experiments, skipped = discovery.discover(
        FakeClient([mirror_row(app_name="fenix", randomization_unit="group_id")]), AS_OF
    )

    assert experiments == []
    assert [why for _, why, _ in skipped if "fenix" in why and "group_id" in why]


def test_discover_queries_firefox_desktop_by_default():
    client = FakeClient([mirror_row()])

    discovery.discover(client, AS_OF)

    assert query_parameter(client, "app_name").value == "firefox_desktop"


def test_discover_queries_the_app_it_is_given():
    client = FakeClient([mirror_row()])

    discovery.discover(client, AS_OF, app="fenix")

    assert query_parameter(client, "app_name").value == "fenix"


def test_a_recipe_refused_for_its_age_carries_the_experiment_its_blob_is_built_from():
    start = AS_OF - datetime.timedelta(days=discovery.MAX_EXPERIMENT_AGE_DAYS)
    experiments, skipped = discovery.discover(
        FakeClient([mirror_row(start_date=start)]), AS_OF
    )

    assert experiments == []
    slug, why, refused = skipped[0]
    assert slug == "a-slug"
    assert "limit" in why
    assert refused.slug == "a-slug"
    assert refused.start_date == start


def test_a_day_one_experiment_reports_the_first_window_of_each_rule_as_upcoming():
    windows = discovery.reported_windows(
        metric(DISJOINT_WEEKLY, CUMULATIVE_WEEKLY), experiment(AS_OF), AS_OF
    )

    assert [(window.kind, window.start, window.end) for window in windows] == [
        ("cumulative", 0, 6),
        ("disjoint", 0, 6),
    ]
    assert not any(
        discovery.has_matured(experiment(AS_OF), window, AS_OF) for window in windows
    )


def test_a_running_experiment_reports_its_matured_windows_and_the_next_one():
    running = experiment(AS_OF - datetime.timedelta(days=15))

    windows = discovery.reported_windows(metric(CUMULATIVE_WEEKLY), running, AS_OF)

    assert [window.end for window in windows] == [6, 13, 20]
    assert [discovery.has_matured(running, window, AS_OF) for window in windows] == [
        True,
        True,
        False,
    ]


def test_an_ended_experiment_reports_no_upcoming_window():
    ended = experiment(AS_OF - datetime.timedelta(days=15), end_date=AS_OF)

    windows = discovery.reported_windows(metric(CUMULATIVE_WEEKLY), ended, AS_OF)

    assert ended.ended(AS_OF) is True
    assert [window.end for window in windows] == [6, 13]


def test_an_end_date_still_ahead_is_not_an_ended_experiment():
    running = experiment(AS_OF - datetime.timedelta(days=15), end_date=AS_OF.replace(day=2))

    assert running.ended(AS_OF) is False


def test_no_upcoming_window_is_reported_past_the_horizon():
    old = experiment(AS_OF - datetime.timedelta(days=300))

    windows = discovery.reported_windows(metric(CUMULATIVE_WEEKLY), old, AS_OF)

    assert len(windows) == discovery.MAX_WINDOW_DAYS // 7
    assert all(discovery.has_matured(old, window, AS_OF) for window in windows)


def test_a_window_matures_the_day_after_its_last_day_since_the_start():
    started = experiment(datetime.date(2026, 7, 1))
    first, second = discovery.generate_windows(CUMULATIVE_WEEKLY, tenure_days=14)

    assert discovery.matures_on(started, first) == datetime.date(2026, 7, 8)
    assert discovery.matures_on(started, second) == datetime.date(2026, 7, 15)
