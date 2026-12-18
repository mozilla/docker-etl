"""The unit an experiment is analysed at, read from the recipe rather than assumed.

A recipe assigns whole units to branches, so the analysis has to aggregate to that same unit.
Aggregating finer than assignment leaves the rows inside one assigned unit correlated with each
other, which understates every standard error computed from them and reports intervals narrower than
the data supports. So the unit is a property of the recipe, and the recipe declares it.

What the declared name MEANS is a property of the application: the same name need not resolve to the
same column across apps, and the tables it has to be read from differ per app too. So resolution is
keyed on the (app, randomization unit) pair. Adding an app is a row here (plus, if it reads
enrollment from a table of its own, a row in `ENROLLMENT_TABLES` below, and, for a mobile app, one
row per channel in `CHANNEL_DATASETS`) rather than a change to the SQL generation.

A pair with no row is refused. A default would pick a grain, produce intervals from it, and give no
sign the grain was wrong, which is the failure this module exists to prevent.
"""

from dataclasses import dataclass

CLIENT_ID = "client_id"
PROFILE_GROUP_ID = "profile_group_id"


@dataclass(frozen=True)
class AnalysisUnit:
    """One analysis unit, and the enrollment-side column it is read from.

    `enrollment_column` is separate from a source's own id column because the two sides of the join
    record the same physical unit under different column names, and one of those names is reused for
    a different id. On desktop, enrollment events are read from Glean's `events_stream`, where
    `client_id` is the Glean client id and the legacy telemetry id sits beside it in
    `legacy_telemetry_client_id`. The metric-hub sources are legacy tables, whose own `client_id`
    column holds that same legacy telemetry id. So both ids mean the legacy one: it is called
    `legacy_telemetry_client_id` on the enrollment side and `client_id` on a source.

    Joining `events_stream.client_id` to a source's `client_id` would therefore compare a Glean id
    against a legacy one. That matches nothing while still producing a full cohort, so every metric
    would silently sum to zero rather than fail, which is the failure the two columns exist to make
    impossible to write by accident.

    A source's own id column is resolved per source through `source_column` rather than carried
    here, because metric-hub names it per data source (`client_id_column`/`group_id_column` on the
    resolved `AggregationSource`) rather than once per app.

    `clustered_sample_id` is whether the source tables' clustered `sample_id` column is hashed from
    THIS unit. It decides how a sampled run may be restricted, so it is per unit rather than assumed
    of every unit or of every app.
    """

    kind: str
    enrollment_column: str
    clustered_sample_id: bool

    def source_column(self, source):
        """The column `source` (a metric-hub `AggregationSource`) records this unit's id in.

        A profile-group unit reads the source's group id column, a client unit its client id
        column; both are carried on every `AggregationSource` the aggregation plan resolves.
        """
        if self.kind == PROFILE_GROUP_ID:
            return source.group_id_column
        return source.client_id_column


# Keyed on the mirror's `app_name` and the recipe's `bucketConfig.randomizationUnit`, which is the
# pair the mirror reports for every recipe. Desktop randomizes on `normandy_id` by default and on
# `group_id` where a recipe opts into it; `client_id` is accepted as the same physical unit as
# `normandy_id`, since both identify one client and neither is recorded under its own name.
ANALYSIS_UNITS = {
    ("firefox_desktop", "group_id"): AnalysisUnit(
        kind=PROFILE_GROUP_ID,
        enrollment_column=PROFILE_GROUP_ID,
        clustered_sample_id=False,
    ),
    ("firefox_desktop", "normandy_id"): AnalysisUnit(
        kind=CLIENT_ID,
        enrollment_column="legacy_telemetry_client_id",
        clustered_sample_id=True,
    ),
    ("firefox_desktop", "client_id"): AnalysisUnit(
        kind=CLIENT_ID,
        enrollment_column="legacy_telemetry_client_id",
        clustered_sample_id=True,
    ),
    # Mobile has no profile groups, so every recipe randomizes on `nimbus_id` and is analysed at
    # the Glean client id. Unlike desktop's legacy client unit, the enrollment side and the
    # metric-hub sources agree on the same id under the same name: `events_stream`'s own `client_id`
    # column is that Glean id, and every mobile guardrail source's `client_id_column` reads it too.
    ("fenix", "nimbus_id"): AnalysisUnit(
        kind=CLIENT_ID,
        enrollment_column=CLIENT_ID,
        clustered_sample_id=True,
    ),
    ("firefox_ios", "nimbus_id"): AnalysisUnit(
        kind=CLIENT_ID,
        enrollment_column=CLIENT_ID,
        clustered_sample_id=True,
    ),
}


def resolve(app_name, randomization_unit):
    """The analysis unit for one recipe, or None when the pair is not one this job knows."""
    return ANALYSIS_UNITS.get((app_name, randomization_unit))


# The `events_stream` table one app's enrollment events are read from. Keyed on the app alone,
# unlike `ANALYSIS_UNITS`: the randomization unit changes which of the enrollment event's ids
# resolves a recipe, not which ping carries the event.
ENROLLMENT_TABLES = {
    "firefox_desktop": "mozdata.firefox_desktop.events_stream",
    "fenix": "mozdata.fenix.events_stream",
    "firefox_ios": "mozdata.firefox_ios.events_stream",
}


def enrollment_table(app_name):
    """The `events_stream` table one app's enrollment events are read from.

    `app_name` is always one `ANALYSIS_UNITS` also has a unit for: `sql_generation.Run` only ever
    carries experiments whose unit already resolved through `resolve()`, so a lookup miss here is a
    gap between the two tables rather than a recipe this job declined to analyse.
    """
    try:
        return ENROLLMENT_TABLES[app_name]
    except KeyError:
        raise ValueError(f"no enrollment table known for app {app_name!r}") from None


# The BigQuery dataset holding one mobile app id's own channel data. Keyed on the app id itself
# (what the mirror's `app_id` column reports for a recipe) rather than on (app, channel), since the
# app id already names the channel: Experimenter assigns one app id per channel through each app's
# own `channel_app_id` (`APPLICATION_CONFIG_FENIX` / `APPLICATION_CONFIG_IOS` in
# experimenter/experimenter/experiments/constants.py), and these values are copied from there.
#
# Desktop has no row here: every desktop channel ships the same `firefox-desktop` app id, and no
# desktop source is templated on a channel dataset (`sql_generation.is_channel_templated`), so
# desktop never looks a dataset up through this mapping at all.
CHANNEL_DATASETS = {
    "org.mozilla.firefox": "org_mozilla_firefox",
    "org.mozilla.firefox_beta": "org_mozilla_firefox_beta",
    "org.mozilla.fenix": "org_mozilla_fenix",
    "org.mozilla.ios.Firefox": "org_mozilla_ios_firefox",
    "org.mozilla.ios.FirefoxBeta": "org_mozilla_ios_firefoxbeta",
    "org.mozilla.ios.Fennec": "org_mozilla_ios_fennec",
}
