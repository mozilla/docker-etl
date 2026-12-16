"""Resolving a recipe's analysis unit, and refusing to invent one."""

import pytest
from metric_config_parser.aggregation_plan import AggregationSource

from highwind import units

CLIENTS_DAILY = AggregationSource(
    data_source="clients_daily",
    from_expression="mozdata.telemetry.clients_daily",
    client_id_column="client_id",
    group_id_column="profile_group_id",
    analysis_units=("client_id", "profile_group_id"),
    submission_date_column="submission_date",
    columns=("active_hours_sum",),
)


def test_a_group_randomized_desktop_recipe_is_analysed_at_the_profile_group():
    unit = units.resolve("firefox_desktop", "group_id")

    assert unit.kind == units.PROFILE_GROUP_ID
    assert unit.enrollment_column == "profile_group_id"
    assert unit.source_column(CLIENTS_DAILY) == "profile_group_id"


def test_the_desktop_client_units_all_resolve_to_the_same_unit():
    normandy = units.resolve("firefox_desktop", "normandy_id")

    assert normandy.kind == units.CLIENT_ID
    assert normandy == units.resolve("firefox_desktop", "client_id")


def test_the_enrollment_and_source_columns_differ_for_a_client_randomized_recipe():
    # The enrollment scan and the metric tables name a client differently, and joining one against
    # the other matches nothing while still producing a cohort, so every metric would sum to zero.
    unit = units.resolve("firefox_desktop", "normandy_id")

    assert unit.enrollment_column == "legacy_telemetry_client_id"
    assert unit.source_column(CLIENTS_DAILY) == "client_id"


def test_only_the_client_unit_matches_the_clustered_sample_column():
    # sample_id on the source tables is hashed from the client id, so it selects whole units only
    # when the unit IS the client.
    assert units.resolve("firefox_desktop", "normandy_id").clustered_sample_id is True
    assert units.resolve("firefox_desktop", "group_id").clustered_sample_id is False


def test_an_unknown_randomization_unit_resolves_to_nothing_rather_than_a_default():
    assert units.resolve("firefox_desktop", "nimbus_id") is None
    assert units.resolve("firefox_desktop", "user_id") is None
    assert units.resolve("firefox_desktop", None) is None


def test_a_unit_known_for_another_app_is_not_borrowed_for_this_one():
    # The pair is the key: the same name need not mean the same column on another app, so an app
    # with no entry resolves to nothing even for a unit desktop knows.
    assert units.resolve("fenix", "group_id") is None
    assert units.resolve("firefox_ios", "normandy_id") is None


@pytest.mark.parametrize("app", ["fenix", "firefox_ios"])
def test_a_mobile_recipe_is_analysed_at_the_glean_client_id(app):
    # Mobile has no profile groups, so every recipe randomizes on nimbus_id and is analysed at the
    # Glean client id, read off the same column name on both the enrollment event and every source.
    unit = units.resolve(app, "nimbus_id")

    assert unit.kind == units.CLIENT_ID
    assert unit.enrollment_column == "client_id"
    assert unit.source_column(CLIENTS_DAILY) == "client_id"
    assert unit.clustered_sample_id is True


def test_mobile_has_no_other_randomization_unit():
    assert units.resolve("fenix", "normandy_id") is None
    assert units.resolve("fenix", "group_id") is None
    assert units.resolve("firefox_ios", "normandy_id") is None
    assert units.resolve("firefox_ios", "group_id") is None


@pytest.mark.parametrize(
    "app,table",
    [
        ("firefox_desktop", "mozdata.firefox_desktop.events_stream"),
        ("fenix", "mozdata.fenix.events_stream"),
        ("firefox_ios", "mozdata.firefox_ios.events_stream"),
    ],
)
def test_enrollment_table_resolves_one_table_per_app(app, table):
    assert units.enrollment_table(app) == table


def test_an_app_with_no_enrollment_table_is_refused_rather_than_defaulted():
    with pytest.raises(ValueError, match="no enrollment table known"):
        units.enrollment_table("focus_android")


def test_no_unit_column_is_also_a_metric_column():
    # The source CTE selects the unit column aliased to unit_id and then the metric columns, so a
    # column named by both would be selected twice under two names.
    for unit in set(units.ANALYSIS_UNITS.values()):
        column = unit.source_column(CLIENTS_DAILY)
        assert column
        assert unit.enrollment_column
        assert column not in CLIENTS_DAILY.columns


def test_every_analysis_unit_app_has_an_enrollment_table():
    # Adding an app needs a row in both dicts (the module docstring says so), but nothing enforces
    # the pairing: an app added to ANALYSIS_UNITS alone would pass every other test and only fail
    # at run time, inside assignment_query, the first time that app is actually run.
    assert {app for app, _ in units.ANALYSIS_UNITS} <= set(units.ENROLLMENT_TABLES)
