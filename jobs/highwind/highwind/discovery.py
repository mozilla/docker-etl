"""Which experiments to analyse, and which windows each metric gets, on a given run date.

Both are pure functions of the v8 mirror, with its end dates corrected from a copy of v6, plus the
run date, so neither needs the Experimenter API and neither depends on anything the aggregation
does. That is what lets the rest of the job be tested against a fixed list of slugs.
"""

import datetime
from dataclasses import dataclass, field

from google.cloud import bigquery

from . import units

MIRROR = "moz-fx-data-experiments.monitoring.experimenter_experiments_v1"

# A daily copy of the Experimenter v6 API, which carries an experiment's real end date. The mirror
# is built from v8, and v8 reports a holdback with weekly reruns as ending on its latest rerun while
# the experiment is still live, so on its own the mirror would drop a live holdback from every run
# between one rerun and the next. This table is read only to cancel such an end date: where it has
# the experiment and no end date, the experiment is live, and in every other case the mirror's end
# date stands.
EXPERIMENTS_STATS = "moz-fx-data-shared-prod.telemetry_dev_cycle_external.experiments_stats_v1"

# The furthest into a unit's own tenure any window reaches. Windows are declared as a rule rather
# than as bounds so the series never terminates, but "never terminates" and "runs for two years" are
# different things: a handful of recipes are left live long after anyone reads them, and the rule
# keeps generating weekly windows for as long as they run. The far ones are also the emptiest,
# since a window near the end of a long experiment has only the units that enrolled in its first
# few days, so the tail costs the most cells and carries the least data. Capping the horizon says
# the interesting result is a unit's first six months, which is also what the analysis windows
# people read are.
MAX_WINDOW_DAYS = 180

# Recipes older than this are not analysed at all. Windows are anchored to each unit's own
# enrollment, so an experiment's scan reaches back to its start no matter how short the windows
# are, and a recipe left live for years is therefore unboundedly expensive. Past a year the ones
# that remain are overwhelmingly abandoned rather than long-running: forgotten configuration whose
# results nobody has read in months. Long-running experiments that DO matter, the multi-month
# holdbacks, sit comfortably inside a year. This is a deliberate refusal, so it is reported as a
# skip rather than silently dropped.
MAX_EXPERIMENT_AGE_DAYS = 365

# The app a run analyses when none is given. Experiments only: rollouts have no randomized control
# to compare against until the synthetic-control work lands, and Jetstream skips them today, so
# including them would be new analysis rather than a port.
DEFAULT_APP_NAME = "firefox_desktop"

ALL_ENROLLED = "all_enrolled"
ALL_ENROLLED_NAME = "All enrolled"

DISCOVERY_SQL = f"""
SELECT
  normandy_slug AS slug,
  app_name,
  app_id,
  randomization_unit,
  start_date,
  end_date,
  reference_branch,
  ARRAY(SELECT branch.slug FROM UNNEST(branches) AS branch) AS branch_slugs,
  -- The experiment's own resolved Jetstream metric set (guardrails, outcomes and custom configs
  -- alike), already computed for the mirror and `as_of`-matched to Jetstream. NULL for a rollout,
  -- which `UNNEST` turns into zero rows rather than an error, and which this query excludes anyway.
  ARRAY(
    SELECT AS STRUCT
      metric.name,
      metric.friendly_name,
      metric.description,
      metric.bigger_is_better
    FROM UNNEST(metric_config.metrics) AS metric
  ) AS metric_configs,
  -- The experiment's own selected shared segments, resolved the same way its metrics are:
  -- `segments.py` maps a name onto metric-hub's `nimbus/` segment definitions, and a name with
  -- none (an inline-only segment) is reported unresolved rather than computed.
  ARRAY(
    SELECT AS STRUCT
      segment.name,
      segment.friendly_name,
      segment.description
    FROM UNNEST(metric_config.segments) AS segment
  ) AS segment_configs
FROM (
  SELECT
    mirror.* EXCEPT (end_date),
    CASE
      WHEN stats.slug IS NOT NULL AND stats.end_date IS NULL THEN NULL
      ELSE mirror.end_date
    END AS end_date
  FROM `{MIRROR}` AS mirror
  LEFT JOIN `{EXPERIMENTS_STATS}` AS stats ON stats.slug = mirror.normandy_slug
)
WHERE app_name = @app_name
  AND NOT is_rollout
  AND normandy_slug IS NOT NULL
  AND start_date IS NOT NULL
  AND start_date <= @as_of
  -- Selected for as long as the run date has not passed the end date, which gives an experiment one
  -- last run on the end date itself and drops it from every run after that. The last run is the one
  -- that matters: a window matures against the run date, so it is only there that the final window
  -- its units completed becomes reportable, and that window is the last one every unit in it spent
  -- entirely under treatment. Anything reaching past the end date is not a contrast, which is why
  -- the bound is the end date and not a tail beyond it.
  AND (end_date IS NULL OR end_date >= @as_of)
-- Shortest first, which is what makes `limit` select the cheapest experiments to analyse rather
-- than an arbitrary set. Duration is the cost proxy: it sets how far back the shared scan reaches.
ORDER BY DATE_DIFF(@as_of, start_date, DAY) ASC
"""


@dataclass(frozen=True)
class MetricDisplay:
    """The display text the mirror carried for one of an experiment's metrics.

    Read off the mirror's own resolved Jetstream metric set rather than hard-coded, so the text
    matches whatever metric-hub says for the experiment that was actually analysed.
    """

    friendly_name: str | None
    description: str | None
    bigger_is_better: bool | None


@dataclass(frozen=True)
class SegmentDisplay:
    """The display text the mirror carried for one of an experiment's selected segments.

    Mirrors `MetricDisplay`: read off the mirror's own `metric_config.segments` rather than
    hard-coded, so the text matches whatever metric-hub says for the experiment that selected it.
    """

    friendly_name: str | None
    description: str | None


def channel_dataset(app_id):
    """The BigQuery dataset holding one mobile `app_id`'s own channel, e.g.
    `org.mozilla.firefox_beta` -> `org_mozilla_firefox_beta`, or `None` if `app_id` is not one of
    the ids `units.CHANNEL_DATASETS` has a channel dataset for.

    Looked up against an explicit, literal mapping rather than derived from `app_id` by a general
    transform: a transform would produce some dataset name for any app id, known or not, and give
    no sign that an id outside this job's small known set had been guessed at rather than
    resolved. This is also how metric-hub names the channel dataset a templated mobile source's
    `{dataset}` placeholder renders against (`sql_generation.build_queries`).
    """
    return units.CHANNEL_DATASETS.get(app_id)


@dataclass(frozen=True)
class Experiment:
    """One recipe to analyse, with everything the SQL needs and nothing it does not."""

    slug: str
    start_date: datetime.date
    end_date: datetime.date | None
    reference_branch: str
    treatment_branches: tuple[str, ...]
    unit: units.AnalysisUnit
    # The experiment's own metric names, deduplicated, keyed to their display text. Resolving a
    # name against metric-hub's `nimbus/` definitions is `metrics.py`'s job, not discovery's: this
    # is only ever what the mirror's own resolved Jetstream metric set names.
    metrics: dict[str, MetricDisplay] = field(default_factory=dict)
    # The experiment's own selected segment names, keyed to their display text the same way
    # `metrics` is. `all_enrolled` is never in here: every experiment gets it regardless of what
    # it selected, so it is never read off the mirror. Resolving a name against metric-hub's
    # `nimbus/` segment definitions is `segments.py`'s job, not discovery's.
    segments: dict[str, SegmentDisplay] = field(default_factory=dict)
    # This experiment's own channel dataset, looked up from the mirror's own `app_id`
    # (`channel_dataset`). Read by `sql_generation.build_queries` to split a templated mobile
    # source into one query per dataset; a desktop recipe's sources are never templated and
    # ignore it, so a desktop `Experiment` always carries `None` here. `None` too on an
    # `Experiment` built without one, which is every test that is not itself about channel
    # datasets.
    dataset: str | None = None

    @property
    def branches(self):
        """Return every branch, reference first."""
        return (self.reference_branch, *self.treatment_branches)

    @property
    def metric_names(self):
        """Return the experiment's own metric names, sorted for a deterministic order."""
        return tuple(sorted(self.metrics))

    @property
    def segment_names(self):
        """Return the experiment's own selected segment names, sorted for a deterministic order."""
        return tuple(sorted(self.segments))

    def ended(self, as_of):
        return self.end_date is not None and self.end_date <= as_of

    def too_old(self, as_of):
        """Whether this recipe is past the age at which it is worth analysing at all."""
        return self.tenure_days(as_of) >= MAX_EXPERIMENT_AGE_DAYS

    def tenure_days(self, as_of):
        """Calendar days from first enrollment to the last date with complete data.

        Every window this experiment can report is bounded by this value: a window can only be
        reported once some unit has lived through it, and no unit can have lived longer than the
        experiment itself has run.
        """
        return (as_of - self.start_date).days


def metric_display(metric_configs):
    """Turn the mirror's per-experiment metric rows into a name-keyed display map.

    `metric_config.metrics` holds one entry per metric (see `DISCOVERY_SQL`), so this is a
    straight rekey rather than a dedup. Each element is a repeated RECORD, which the BigQuery
    client returns as a plain dict rather than a `Row`, so it is read by key.
    """
    return {
        metric["name"]: MetricDisplay(
            friendly_name=metric["friendly_name"],
            description=metric["description"],
            bigger_is_better=metric["bigger_is_better"],
        )
        for metric in metric_configs
    }


def segment_display(segment_configs):
    """Turn the mirror's per-experiment segment rows into a name-keyed display map.

    `metric_config.segments` holds one entry per selected segment (see `DISCOVERY_SQL`), the same
    repeated-RECORD shape as `metric_config.metrics`, read by key for the same reason.
    """
    return {
        segment["name"]: SegmentDisplay(
            friendly_name=segment["friendly_name"],
            description=segment["description"],
        )
        for segment in segment_configs
    }


def discover(client, as_of, app=DEFAULT_APP_NAME, limit=None, only_slugs=None):
    """Experiments to analyse on `as_of` for one app, read from the mirror.

    `reference_branch` is occasionally absent in the mirror, and a comparison needs one, so those
    are skipped rather than guessed at: picking a reference silently would invert the sign of every
    result for that experiment.

    A recipe whose (app, randomization unit) pair has no analysis unit is skipped for the same
    reason. A recipe whose mirror row carries no `app_id` is skipped too: its channel dataset
    would be unknown, and defaulting it to release would silently analyse a beta or nightly
    recipe against the wrong data. A mobile recipe whose `app_id` has no row in
    `units.CHANNEL_DATASETS` is skipped for the same reason; desktop never makes this check, since
    no desktop source needs a channel dataset at all. All four refusals are reported, so the run's
    count still accounts for every recipe read.
    """
    job_config = bigquery.QueryJobConfig(
        query_parameters=[
            bigquery.ScalarQueryParameter("app_name", "STRING", app),
            bigquery.ScalarQueryParameter("as_of", "DATE", as_of),
        ]
    )
    experiments, skipped = [], []
    for row in client.query(DISCOVERY_SQL, job_config=job_config).result():
        # Not reported as skipped, and that is the point of the `skipped` list rather than an
        # exception to it: the caller named the slugs it wants, so every other recipe in the mirror
        # is out of scope rather than declined, and listing them all would bury the refusals below.
        if only_slugs and row.slug not in only_slugs:
            continue
        others = tuple(
            branch for branch in row.branch_slugs if branch != row.reference_branch
        )
        if not row.reference_branch or not others:
            skipped.append(
                (row.slug, f"reference={row.reference_branch!r} others={others}", None)
            )
            continue
        unit = units.resolve(row.app_name, row.randomization_unit)
        if unit is None:
            skipped.append(
                (
                    row.slug,
                    f"{row.app_name} randomizes on {row.randomization_unit!r}, which has no "
                    f"analysis unit here",
                    None,
                )
            )
            continue
        if row.app_id is None:
            skipped.append((row.slug, "no app_id, so its channel dataset is unknown", None))
            continue
        if row.app_name == DEFAULT_APP_NAME:
            dataset = None
        else:
            dataset = channel_dataset(row.app_id)
            if dataset is None:
                skipped.append(
                    (row.slug, f"app_id {row.app_id!r} has no known channel dataset", None)
                )
                continue
        experiment = Experiment(
            slug=row.slug,
            start_date=row.start_date,
            end_date=row.end_date,
            reference_branch=row.reference_branch,
            treatment_branches=others,
            unit=unit,
            metrics=metric_display(row.metric_configs),
            segments=segment_display(row.segment_configs),
            dataset=dataset,
        )
        if experiment.too_old(as_of):
            skipped.append(
                (
                    row.slug,
                    f"{experiment.tenure_days(as_of)}d old, past the "
                    f"{MAX_EXPERIMENT_AGE_DAYS}d limit",
                    experiment,
                )
            )
            continue
        experiments.append(experiment)
    return (experiments[:limit] if limit else experiments), skipped


# ------------------------------------------------------------------------ windows ----


@dataclass(frozen=True)
class Window:
    """One concrete analysis window, in days since a unit's own anchor date.

    `start` and `end` are inclusive tenure day offsets. `label` is stable across runs so a window
    keeps its identity as the series grows.
    """

    label: str
    start: int
    end: int
    kind: str

    @property
    def length(self):
        """Return the window's length in days, both ends inclusive."""
        return self.end - self.start + 1


def generate_windows(rule, tenure_days):
    """Concrete windows for one metric's window rule, stopping once a window would need more than
    `tenure_days` to complete.

    Windows are declared as a length and a kind rather than as enumerated bounds, because enumerated
    bounds terminate the series: a metric declaring four weekly windows goes quiet after week four
    even though the experiment runs for months. Generating from a rule means the series extends for
    as long as the experiment does.

    Only windows some unit could have completed are generated, so there is no window here that could
    not be computed. A window needs `end + 1` days of tenure to be complete.
    """
    windows, index = [], 1
    while True:
        window = window_at(rule, index)
        if window.end + 1 > tenure_days:
            return windows
        windows.append(window)
        index += 1
        if index > 1000:  # a runaway guard, not a real limit
            raise RuntimeError(f"window generation did not terminate for rule {rule}")


def window_at(rule, index):
    length, kind = rule["length"], rule["kind"]
    if kind == "disjoint":
        start, end = (index - 1) * length, index * length - 1
    elif kind == "cumulative":
        start, end = 0, index * length - 1
    else:
        raise ValueError(
            f"unknown window kind {kind!r}; expected disjoint or cumulative"
        )
    prefix = "week" if kind == "disjoint" else "cumu"
    return Window(label=f"{prefix}:{index}", start=start, end=end, kind=kind)


def windows_for(metric, tenure_days):
    """Every window a metric declares, in a stable order, out to the horizon."""
    reach = min(tenure_days, MAX_WINDOW_DAYS)
    return [
        window
        for rule in metric.window_rules
        for window in generate_windows(rule, reach)
    ]


def reported_windows(metric, experiment, as_of):
    tenure = experiment.tenure_days(as_of)
    windows = []
    for rule in metric.window_rules:
        matured = generate_windows(rule, min(tenure, MAX_WINDOW_DAYS))
        upcoming = window_at(rule, len(matured) + 1)
        windows.extend(matured)
        if not experiment.ended(as_of) and upcoming.end + 1 <= MAX_WINDOW_DAYS:
            windows.append(upcoming)
    return sorted(
        windows,
        key=lambda window: (window.kind != "cumulative", window.start, window.end),
    )


def matures_on(experiment, window):
    return experiment.start_date + datetime.timedelta(days=window.end + 1)


def has_matured(experiment, window, as_of):
    return window.end + 1 <= experiment.tenure_days(as_of)
