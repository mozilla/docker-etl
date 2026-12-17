"""SECTION 2: SQL GENERATION.

One query per (source table, analysis unit) for the WHOLE RUN, not per experiment, or one query per
(source table, analysis unit, channel dataset) where the source is templated on the experiment's
own channel (`build_queries`'s `is_channel_templated`). Each returns per-branch sufficient
statistics in long format, one row per (slug, branch, window, metric), so the result's width is
fixed no matter how many experiments, metrics or windows a run covers.

Each source is read once per unit, over the union of that unit's experiments' date ranges, and
grouped by slug. Those ranges overlap almost entirely, so reading per experiment would read the same
calendar day once per experiment covering it. One consequence worth knowing: the SCAN is set by the
longest experiment's range rather than by how many experiments there are, so an experiment inside
that range adds little to it. The join below still grows with the cohort.

Splitting by unit rather than resolving the join key inside one query is what keeps every join a
plain equality on a single column. The alternative, one scan whose join key is chosen per row,
turns the largest join in the job into one over an expression, which is the shape that costs a
planner its hash join. A run covering both units pays for two passes over each source instead; a
run whose experiments all randomize the same way is one query per source as before.

Window membership is arithmetic rather than a join. Every window is built out of one grid of
disjoint buckets, and a source row's bucket is `DIV(tenure_day, bucket_length)`, so the row is read
once no matter how many windows an experiment has. Each source query is six CTEs, of which three
do the aggregation:

    cohort           the run's assignment table, one row per (slug, unit)
    experiment_meta  per-slug facts, currently how many buckets each experiment has matured
    source_rows      the single scan, bounded to the columns this source's metrics name

    A  bucket_totals   one pass over source rows, grouped to (slug, unit, bucket), one raw
                       aggregate per metric. Metrics are columns here, bounded by the metric set,
                       and the output is smaller than its own input.
       unit_buckets    every (slug, unit, bucket) a unit has matured, whether or not it reported.
                       This is what makes `n` the cohort rather than the reporting subset of it.
    B  unit_windows    each cumulative window as a running total across buckets, which is a window
                       function over a units-by-buckets table rather than a second pass over
                       source rows. Thresholds are applied here, once, to the combined value.
    C  the rollup      unpivot metrics to rows and aggregate to branch, so the output schema stays
                       independent of the metric set.

Nothing per-unit leaves BigQuery. The per-unit stages are intermediate CTEs inside the same query
that aggregates them away.
"""

import datetime
import math
import textwrap

from . import discovery, metrics, segments, units
from .metrics import WinsorizeMode, winsorize_mode

# The bucket a unit's pre-enrollment rows land in. The covariate is one fixed window rather than
# one per analysis window, so it is a single extra bucket that sorts before every other and is
# read back out of the same pass.
PRE_BUCKET = -1

# How many quantile boundaries a QUANTILE-mode metric's reference-branch threshold is read off.
# `APPROX_QUANTILES(x, N)` returns N+1 evenly-spaced boundaries regardless of which one a metric
# needs, so one resolution serves every metric: a metric's own offset is
# `round(quantile * QUANTILE_RESOLUTION)`, computed once per metric at SQL-build time because the
# quantile is a property of the metric, not of the data. 2000 places every offset within 0.05
# percentage points of the quantile asked for, comfortably finer than any quantile this job
# expects to see.
QUANTILE_RESOLUTION = 2000

# Granularity of the branch-balancing hash. A unit is kept when its hash modulo this falls under
# the branch's retention rate times this, so it sets how finely a rate can be expressed: one part
# per million is far below the sampling error on any branch large enough to need balancing.
BALANCE_RESOLUTION = 1_000_000

# How many times the smallest branch the largest is allowed to be. Chosen at the knee of the
# precision-versus-units curve for a 90/10 split: 4:1 discards about half the units for ~6% wider
# intervals, where 1:1 discards 80% for 34%. Above ~6:1 there is little left to save, below ~3:1
# the interval cost climbs steeply.
MAX_BRANCH_RATIO = 4

# Sample of the analysed population, as a percentage, or None for all of it, carried on `Run`.
#
# Both sides of the join have to be sampled on the SAME id, or they select two populations that
# barely intersect, and because the join preserves unmatched units at zero the result is a quietly
# deflated metric rather than an error. So the sample is always a hash of the analysis unit itself,
# via `udf.safe_sample_id`, which is the function behind the tables' own `sample_id` column and was
# verified to reproduce it on every row of a test partition. It returns NULL for anything that is
# not a 36-byte uuid, which every unit here is, and a unit that was not would select no rows at all.
#
# Where the unit IS the legacy client id, the source side can be written as the bare `sample_id`
# column instead. That selects exactly the same clients and prunes storage rather than reading and
# discarding, so the scan falls roughly in proportion to the sample. (It is the second clustering
# key behind `normalized_channel` on two of the three, which weakens the pruning for a predicate on
# `sample_id` alone.) Where the unit is anything else, that column is a hash of the wrong id: it
# would keep some members of a unit and drop others, so a sampled run would aggregate partial units
# and report wrong numbers rather than a smaller correct sample. Those runs hash the unit on both
# sides and give up the pruning, which is the right trade because `--sample-percent` is a
# development lever, and `is_partial_run` and `writes_blobs` already keep its numbers out of both
# the tables and the published blobs.


def sample_clause(column, sample_percent, prefix="AND "):
    """Restrict to a sample of units, keyed on the analysis unit's own id.

    Qualified, because the UDF is defined once in the shared-prod project and this job's client
    defaults to a different one.
    """
    if sample_percent is None:
        return ""
    return f"{prefix}mozdata.udf.safe_sample_id({column}) < {sample_percent}"


# ------------------------------------------------------------------------------- the run ----


class Run:
    """Everything the shared queries need to know about the experiments in one run.

    Holds the bucket grid, which is shared: the bucket LENGTH is
    shared by every experiment because every window rule is weekly, and the only thing that differs
    per experiment is how many buckets it has matured, which rides along as a per-slug column.
    """

    def __init__(
        self,
        experiments,
        windows_by_slug,
        as_of,
        covariate_days,
        sample_percent=None,
        segments_by_slug=None,
        app=discovery.DEFAULT_APP_NAME,
    ):
        """Derive the run's bucket grid from the windows its experiments declare."""
        self.as_of = as_of
        self.covariate_days = covariate_days
        self.sample_percent = sample_percent
        self.app = app
        # Only experiments with at least one matured window take part in the shared queries. A
        # younger one contributes no rows and would only widen the scan.
        self.experiments = [
            experiment
            for experiment in experiments
            if windows_by_slug.get(experiment.slug)
        ]
        self.windows_by_slug = windows_by_slug
        # Each experiment's own resolved segment NAMES (never `all_enrolled`, which every
        # experiment gets regardless of what resolved here; see `segments.py`). Absent for an
        # experiment that resolved none.
        self.segments_by_slug = segments_by_slug or {}
        every_window = [
            window
            for experiment in self.experiments
            for window in windows_by_slug[experiment.slug]
        ]
        self.length = bucket_length(every_window) if every_window else 7
        self.buckets_by_slug = {
            experiment.slug: max(
                (window.end + 1) // self.length
                for window in windows_by_slug[experiment.slug]
            )
            for experiment in self.experiments
        }

    @property
    def slugs(self):
        """Return the slugs taking part in this run's shared queries."""
        return [experiment.slug for experiment in self.experiments]

    @property
    def units(self):
        """Return the analysis units this run's experiments randomized on, in a stable order."""
        return sorted(
            {experiment.unit for experiment in self.experiments},
            key=lambda unit: unit.kind,
        )

    def by_unit(self):
        """Split into one sub-run per analysis unit, each covering only that unit's experiments.

        The source queries are built from these rather than from the whole run, so each reads only
        the range its own experiments need: a run whose group-randomized experiments are all recent
        does not scan back to the oldest client-randomized one to serve them.
        """
        return {
            unit: Run(
                [
                    experiment
                    for experiment in self.experiments
                    if experiment.unit == unit
                ],
                self.windows_by_slug,
                self.as_of,
                self.covariate_days,
                self.sample_percent,
                self.segments_by_slug,
                self.app,
            )
            for unit in self.units
        }

    def by_dataset(self):
        """Split into one sub-run per experiment dataset, each covering only that dataset's
        experiments.

        Used to bound a templated source's query to one channel at a time: a beta or nightly
        experiment's own dataset (`discovery.Experiment.dataset`), never the release dataset its
        source's `from_expression` renders by default. A non-templated source never calls this,
        so a run whose experiments carry no useful dataset split (desktop, or a single channel)
        pays nothing extra.
        """
        return {
            dataset: Run(
                [experiment for experiment in self.experiments if experiment.dataset == dataset],
                self.windows_by_slug,
                self.as_of,
                self.covariate_days,
                self.sample_percent,
                self.segments_by_slug,
                self.app,
            )
            for dataset in sorted({experiment.dataset for experiment in self.experiments})
        }

    def selecting(self, metric_names):
        """Return a sub-run covering only the experiments that select one of `metric_names`.

        Used to bound a source query to the experiments that actually read it: a source only
        one recent experiment selects would otherwise be read, and joined, over the whole
        unit's run, back to the start of its oldest experiment regardless of whether that
        experiment reads this source at all.
        """
        return Run(
            [
                experiment
                for experiment in self.experiments
                if set(experiment.metric_names) & metric_names
            ],
            self.windows_by_slug,
            self.as_of,
            self.covariate_days,
            self.sample_percent,
            self.segments_by_slug,
            self.app,
        )

    @property
    def needs_segments(self):
        """Whether any experiment in this run resolved a segment beyond `all_enrolled`.

        Scoped to THIS run's own experiments, so a per-(source, unit) sub-run built by `by_unit()`
        answers for only the experiments it covers: one sub-run can need the segment join while
        another, sharing the same overall run, does not. A sub-run where this is false is a DARK
        RUN: every unit's `segments` array is the bare `['all_enrolled']` literal, so its SQL and
        its grouping are exactly what they were before shared segments existed.
        """
        return any(self.segments_by_slug.get(slug) for slug in self.slugs)

    def earliest_start(self):
        """Return the start date of the run's oldest experiment."""
        return min(experiment.start_date for experiment in self.experiments)

    def first_source_date(self):
        """Return the oldest submission_date any experiment in the run needs.

        The union bound: one experiment's covariate reaches furthest back, and reading from there
        once serves every experiment.
        """
        return self.earliest_start() - datetime.timedelta(days=self.covariate_days)

    def experiment_meta_cte(self):
        """Per-slug facts the shared queries join against: how many buckets each has matured.

        A literal rather than a table because it is one short row per experiment, derived from the
        mirror and the run date, and inlining it lets BigQuery treat it as a broadcast side of the
        join instead of another scan.
        """
        rows = ",\n            ".join(
            f"STRUCT('{slug}' AS slug, {count} AS matured_buckets)"
            for slug, count in sorted(self.buckets_by_slug.items())
        )
        return f"SELECT * FROM UNNEST([\n            {rows}])"

    def matured_buckets(self):
        """How many whole buckets a unit has completed, capped at its experiment's horizon.

        The cap is what makes the window horizon save anything. Without it a long-tenured unit
        still generates every bucket it ever matured, and the ones past the horizon carry no
        window label, so they are built, joined, sorted and only then discarded. It also bounds the
        source rows each unit contributes, since stage A reaches only this far.
        """
        elapsed = (
            f"DIV(DATE_DIFF(DATE '{self.as_of}', cohort.enrollment_date, DAY), "
            f"{self.length})"
        )
        return f"LEAST({elapsed}, experiment_meta.matured_buckets)"


def bucket_length(windows):
    """Determine the disjoint bucket length every window in this run is built from.

    Validated rather than assumed. A cumulative window is summed from whole buckets, so its length
    has to be an exact multiple of the bucket length or there is no grid to sum it over, and a
    disjoint window has to BE one bucket or it cannot be read off a single row. Both current rules
    are 7 days so this holds trivially, but it is a real constraint on the window vocabulary and a
    silently wrong answer if a future rule breaks it.
    """
    disjoint = {window.length for window in windows if window.kind == "disjoint"}
    if len(disjoint) > 1:
        raise ValueError(
            f"disjoint windows must all share one length to form a bucket grid, got "
            f"{sorted(disjoint)}"
        )
    length = (
        disjoint.pop() if disjoint else math.gcd(*[window.length for window in windows])
    )
    for window in windows:
        if window.kind == "disjoint" and window.length != length:
            raise ValueError(
                f"disjoint window {window.label} is {window.length} days, but the bucket grid is "
                f"{length}; a disjoint window must be exactly one bucket"
            )
        if window.kind == "cumulative" and window.start != 0:
            raise ValueError(
                f"cumulative window {window.label} starts at {window.start}, not 0"
            )
        if window.start % length or (window.end + 1) % length:
            raise ValueError(
                f"window {window.label} [{window.start},{window.end}] does not land on the "
                f"{length}-day bucket grid; cumulative window lengths must be exact multiples of "
                f"the disjoint length"
            )
    return length


# ------------------------------------------------------------------------------ the cohort ----


def cohort_query(run):
    """Every unit's slug, branch and first enrollment date, for every experiment at once.

    One pass over `events_stream` for the whole run rather than one per experiment. Enrollment
    events for all slugs sit in the same partitions, so extracting them together and partitioning by
    slug afterwards costs one scan rather than one per experiment. That holds across analysis units
    too: the enrollment event carries every id the run could key on, so which one a slug uses is
    resolved after the scan rather than by scanning again.

    Read from `events_stream` rather than `enrollment_status` in `nimbus_targeting_context`. The
    targeting-context ping carries an events array and fires on every Nimbus evaluation, so scanning
    it over an experiment's lifetime costs two orders of magnitude more, and this proof of concept
    only analyses experiments. Rollouts will need `enrollment_status`, since it is the only source
    that records a rollout's assignment, and that cost has to be paid then rather than avoided.

    A unit is taken at its FIRST enrollment in each experiment, so a client that re-enrols is
    anchored once. Units seen on more than one branch of the same experiment are dropped rather than
    resolved: a contradictory assignment is a data problem, and picking a branch would silently bias
    the comparison it feeds. A unit in several DIFFERENT experiments is kept in each, which is why
    the grouping is by (slug, unit) rather than by unit.

    Lopsided branches are then capped rather than equalised, per slug. A holdback splits 90/10 or
    worse, so the large branch carries most of the units the aggregation has to move while adding
    little to the precision of the contrast, whose standard error goes as sqrt(1/n_ref + 1/n_treat)
    and is dominated by the smaller branch. But "adds little" is not "adds nothing", and equalising
    is the expensive way to find that out: on a 90/10 split, cutting the large branch to 1:1
    discards 80% of the units and widens the interval by 34%, whereas capping at 4:1 discards about
    half for roughly 6%. The knee of that curve is the point of the cap.

    The sampling is a hash of the unit id, so it is deterministic across runs and nested as the rate
    moves, which stops the cohort churning from day to day and the results jittering for reasons
    unrelated to the data. It is a no-op on any experiment already inside the ratio.
    """
    return textwrap.dedent(f"""
        WITH valid_branch AS (
        {_indent(branch_lookup(run), 10)}
        ),
        assigned AS (
        {_indent(assignment_query(run), 10)}
        ),
        branch_sizes AS (
          SELECT slug, branch, COUNT(*) AS units FROM assigned GROUP BY slug, branch
        ),
        smallest_branch AS (
          SELECT slug, MIN(units) AS smallest FROM branch_sizes GROUP BY slug
        )
        SELECT
          assignment.slug,
          assignment.unit_kind,
          assignment.unit_id,
          assignment.branch,
          assignment.enrollment_date
        FROM assigned AS assignment
        JOIN branch_sizes AS branch_size USING (slug, branch)
        JOIN smallest_branch AS smallest USING (slug)
        WHERE MOD(ABS(FARM_FINGERPRINT(assignment.unit_id)), {BALANCE_RESOLUTION})
              < {BALANCE_RESOLUTION}
                * LEAST(1.0, {MAX_BRANCH_RATIO} * smallest.smallest / branch_size.units)
    """).strip()


def branch_units_query(cohort_table):
    return textwrap.dedent(f"""
        SELECT slug, branch, COUNT(*) AS units
        FROM `{cohort_table}`
        GROUP BY slug, branch
    """).strip()


def branch_lookup(run):
    """List the (slug, branch, unit kind) triples this run recognises.

    Inlined so the enrollment scan can discard an event naming a branch the mirror does not list,
    which happens when a recipe is edited after launch, without a second pass to find out. The unit
    rides along on the same rows, so the join that validates the branch is also the join that says
    which of the event's ids this slug is analysed on.
    """
    rows = ",\n    ".join(
        f"STRUCT('{experiment.slug}' AS slug, '{branch}' AS branch, "
        f"'{experiment.unit.kind}' AS unit_kind)"
        for experiment in run.experiments
        for branch in experiment.branches
    )
    return f"SELECT * FROM UNNEST([\n    {rows}])"


def assignment_query(run):
    """Each unit's branch and first enrollment date per slug, before any balancing.

    The enrollment event carries an id per unit the run could key on, and the resolved one is
    selected per slug (`units.AnalysisUnit.enrollment_column`). Which id matters: a source table
    reads a different column name than the enrollment event does for some units (desktop's client
    unit joins `events_stream.legacy_telemetry_client_id` to a source's own `client_id`), so
    carrying the wrong one through would match nothing while still producing a full cohort, and
    every metric would silently sum to zero rather than fail.

    Read from `run.app`'s own `events_stream` table (`units.enrollment_table`), since every app's
    enrollment events live in its own Glean namespace.
    """
    slugs = ", ".join(f"'{slug}'" for slug in run.slugs)
    columns = {unit.enrollment_column for unit in run.units}
    id_columns = ",\n      ".join(sorted(columns))
    return textwrap.dedent(f"""
        SELECT
          slug,
          unit_kind,
          unit_id,
          ANY_VALUE(branch_slug) AS branch,
          MIN(enrollment_date) AS enrollment_date
        FROM (
          SELECT
            event.slug,
            valid.unit_kind,
            {enrollment_unit_id(run)} AS unit_id,
            event.branch_slug,
            event.enrollment_date
          FROM (
            SELECT
              JSON_VALUE(event_extra, '$.experiment') AS slug,
              {id_columns},
              JSON_VALUE(event_extra, '$.branch') AS branch_slug,
              DATE(submission_timestamp) AS enrollment_date
            FROM `{units.enrollment_table(run.app)}`
            WHERE DATE(submission_timestamp)
                  BETWEEN '{run.earliest_start()}' AND '{run.as_of}'
              AND event_category = 'nimbus_events'
              AND event_name = 'enrollment'
              AND JSON_VALUE(event_extra, '$.experiment') IN ({slugs})
          ) AS event
          JOIN valid_branch AS valid
            ON valid.slug = event.slug AND valid.branch = event.branch_slug
        )
        WHERE unit_id IS NOT NULL
          {sample_clause("unit_id", run.sample_percent, prefix="AND ")}
        GROUP BY slug, unit_kind, unit_id
        HAVING COUNT(DISTINCT branch_slug) = 1
    """).strip()


def enrollment_unit_id(run):
    """Pick each slug's own id out of the enrollment event, by the unit it randomized on.

    One expression rather than one scan per unit: the ids sit in the same row, so choosing between
    them is free, whereas reading the enrollment partitions again is not. The choice is safe here
    for the same reason it would not be on a source join, which is where the cohort's single
    resolved column is what keeps every join an equality.
    """
    run_units = run.units
    if len(run_units) == 1:
        return f"event.{run_units[0].enrollment_column}"
    cases = " ".join(
        f"WHEN '{unit.kind}' THEN event.{unit.enrollment_column}" for unit in run_units
    )
    return f"CASE valid.unit_kind {cases} END"


# ----------------------------------------------------------------------- the source queries ----


def build_queries(
    run, resolved_metrics, resolved_ratios, sources, cohort_table, unit_segments_table=None
):
    """One SQL string per (source table, analysis unit) that has something to compute, or per
    (source table, analysis unit, dataset) where the source is templated on the experiment's
    channel.

    Keyed by unit, because a run whose experiments randomize on different units reads each source
    once per unit and the two are separate queries with separate costs. Scoped to each unit's own
    experiments: a source whose metrics only ever appear at a different unit contributes no group
    for this one, so that (source, unit) pair is skipped rather than scanned for metrics nothing
    there reads. Scoped further still to the experiments that actually select one of this
    source's metrics or ratios (`Run.selecting`), so a source only one recent experiment reads is
    not read or joined back to the start of an older experiment sharing its unit that never
    selected it. `sources` is the aggregation plan's resolved source definitions, keyed by the
    same source names as `resolved_metrics`' own `.source` field.

    A mobile Glean source is templated on its channel's dataset (`is_channel_templated`): its
    `from_expression` reads whatever dataset the plan resolved it for by default (release), which
    would read the wrong tables for a beta or nightly experiment. Such a source is split one more
    time, by `Run.by_dataset`, into one query per dataset among the experiments selecting it here,
    each rendered against its own dataset (`build_source_query`'s own `dataset` argument). A
    source with no template is never split, so its query and the unit it is scoped to are exactly
    what they were before channel datasets existed.

    A resolved ratio's numerator and denominator are added to the source's own metrics even when no
    experiment asked for either by name, since `unit_windows_cte` has to compute their per-unit
    window values for `ratio_rollup_select` to read, whether or not either is also reported as its
    own metric. `resolved_ratios` is the whole run's own resolved ratios (`metrics.
    split_resolved_ratios`), keyed by name the same way `resolved_metrics` is; a ratio is scoped to
    this (source, unit) pair by its numerator's source, which `split_resolved_ratios` already
    requires to match the denominator's. `Run.selecting` is passed the ratio's own name alongside
    its component names, since an experiment's `metric_names` carries the ratio's name, never
    either component's.
    """
    queries = {}
    for unit, unit_run in run.by_unit().items():
        names = {
            name for experiment in unit_run.experiments for name in experiment.metric_names
        }
        ratio_names = {name for name in names if name in resolved_ratios}
        component_names = {
            component
            for name in ratio_names
            for component in (
                resolved_ratios[name].numerator.name,
                resolved_ratios[name].denominator.name,
            )
        }
        unit_metrics = {
            name: metric
            for name, metric in resolved_metrics.items()
            if name in names or name in component_names
        }
        unit_ratios = [resolved_ratios[name] for name in ratio_names]
        for source, source_metrics in metrics.group_by_source(unit_metrics).items():
            source_ratios = [
                ratio for ratio in unit_ratios if ratio.numerator.source == source
            ]
            source_names = {metric.name for metric in source_metrics} | {
                ratio.name for ratio in source_ratios
            }
            source_definition = sources[source]
            selecting_run = unit_run.selecting(source_names)
            datasets = (
                selecting_run.by_dataset()
                if is_channel_templated(source_definition)
                else {None: selecting_run}
            )
            for dataset, dataset_run in datasets.items():
                key = f"{source}/{unit.kind}"
                if dataset is not None:
                    key = f"{key}/{dataset}"
                queries[key] = build_source_query(
                    dataset_run,
                    source,
                    source_metrics,
                    source_ratios,
                    source_definition,
                    cohort_table,
                    unit,
                    unit_segments_table,
                    dataset,
                )
    return queries


def is_channel_templated(source_definition):
    """Whether `source_definition`'s SQL depends on which dataset it reads, i.e. a mobile Glean
    source templated on the experiment's own channel (`discovery.Experiment.dataset`).

    Checked on the raw `from_expression_template` rather than the already-rendered
    `from_expression`, since the rendered form is only ever the default channel's dataset baked in
    and gives no sign a template exists at all. A desktop source carries a template too (metric-
    config-parser sets it to the same unrendered expression unconditionally), but one with no
    `{dataset}` placeholder in it renders identically for every dataset, so it is never split.
    """
    template = source_definition.from_expression_template
    return template is not None and "{dataset}" in template


def build_source_query(
    run,
    source,
    metrics,
    ratios,
    source_definition,
    cohort_table,
    unit,
    unit_segments_table=None,
    dataset=None,
):
    """Build the full query for one source: cohort, per-slug facts, rows, stages, rollup.

    `reference_quantiles` is appended as one more CTE only when this source has a QUANTILE-mode
    metric to compute a threshold for; a source whose metrics are all OFF or FIXED adds no CTE
    and `rollup_select` emits exactly the SQL it always has, which is what keeps an unwinsorized
    metric's query byte-identical to before this threshold existed. `unit_segments` is appended the
    same way, only when `run.needs_segments` is true for this unit's own sub-run; otherwise this is
    a dark run (see `Run.needs_segments`) and `unit_windows_cte` builds every row's `segments` array
    as the bare literal `['all_enrolled']` with no join at all. `ratios` is this source's own
    resolved ratios, which `source_rollup` unions in beside the ordinary metric rollup only when it
    is non-empty, the same way the two CTEs above stay out of a query that does not need them.
    `dataset` is this query's own channel, passed through to `source_cte` unchanged; `None` for the
    ordinary single-query path (`build_queries`), which is what keeps a non-templated source's SQL
    exactly what it was before channel datasets existed.
    """
    quantiles = reference_quantiles_cte(metrics, run)
    quantiles_block = (
        f""",
        reference_quantiles AS (
        {_indent(quantiles)}
        )"""
        if quantiles is not None
        else ""
    )
    needs_segments = run.needs_segments
    segments_block = (
        f""",
        unit_segments AS (
        {_indent(unit_segments_cte(unit_segments_table))}
        )"""
        if needs_segments
        else ""
    )
    return textwrap.dedent(f"""
        WITH cohort AS (
        {_indent(cohort_source(cohort_table, unit))}
        ),
        experiment_meta AS (
        {_indent(run.experiment_meta_cte())}
        ),
        source_rows AS (
        {_indent(source_cte(source_definition, run, unit, dataset))}
        ),
        bucket_totals AS (
        {_indent(bucket_totals_cte(metrics, run))}
        ),
        unit_buckets AS (
        {_indent(unit_buckets_cte(run))}
        ){segments_block},
        unit_windows AS (
        {_indent(unit_windows_cte(metrics, needs_segments))}
        ){quantiles_block}
        {source_rollup(metrics, ratios, run)}
    """).strip()


def reference_branch_cte(run):
    """List each slug's reference branch, one row per experiment.

    Inlined like `branch_lookup`, so `reference_quantiles_cte` can restrict to the reference
    branch's own rows with a join rather than a scan: it is one short row per experiment, and
    BigQuery can broadcast it instead of materialising anything for it.
    """
    rows = ",\n    ".join(
        f"STRUCT('{experiment.slug}' AS slug, '{experiment.reference_branch}' AS branch)"
        for experiment in run.experiments
    )
    return f"SELECT * FROM UNNEST([\n    {rows}])"


def reference_quantiles_cte(metrics, run):
    """STAGE B.5: the reference branch's quantile of each QUANTILE-mode metric, per slug and
    bucket, or None when this source has no QUANTILE-mode metric to compute one for.

    Grouped on `bucket` rather than on a window label string, because a bucket already determines
    every window label a row carries (see `unit_windows_cte`), in whichever family a metric uses.
    `COUNT(*)` within that grouping is the number of reference-branch units that matured this
    bucket; since every metric's raw value is COALESCEd to its `no_rows` default, it is the same
    count for every metric at a given bucket, so it is read once rather than once per metric, and
    `rollup_select` reads it back as `reference_n` to decide whether the reference branch has
    enough units for the clip to touch at least one of them.

    Restricted to the reference branch via a join rather than a literal branch name, because a
    run covers many experiments, each with its own reference branch.

    Metrics stay columns here, as in `bucket_totals_cte`: the quantile itself is a per-metric
    aggregate over the UNCLIPPED raw window value (`unit_windows.{metric}__{kind}`, read before
    any clip is applied, which is what keeps the threshold computed from the distribution it is
    meant to describe rather than from itself), not something that needs to travel as a row. The
    covariate's own quantile is read the same way, off `{metric}__pre`, at the same grouping: the
    population behind it is exactly the set of reference units that matured THIS bucket, matching
    the population `rollup_select` sums `pre_sum` over for that same window.
    """
    quantile_metrics = _quantile_mode_metrics(metrics)
    if not quantile_metrics:
        return None
    columns = []
    for metric in quantile_metrics:
        quantile = winsorize_mode(metric).value
        offset = round(quantile * QUANTILE_RESOLUTION)
        for rule in metric.window_rules:
            kind = rule["kind"]
            columns.append(
                f"APPROX_QUANTILES(unit_windows.{metric.name}__{kind}, {QUANTILE_RESOLUTION})"
                f"[OFFSET({offset})] AS {metric.name}__{kind}__post_winsorize_quantile"
            )
        columns.append(
            f"APPROX_QUANTILES(unit_windows.{metric.name}__pre, {QUANTILE_RESOLUTION})"
            f"[OFFSET({offset})] AS {metric.name}__covariate_quantile"
        )
    column_list = ",\n  ".join(columns)
    return textwrap.dedent(f"""
        SELECT
          unit_windows.slug,
          unit_windows.bucket,
          COUNT(*) AS reference_n,
          {column_list}
        FROM unit_windows
        JOIN (
        {_indent(reference_branch_cte(run))}
        ) AS reference_branch
          ON reference_branch.slug = unit_windows.slug
         AND reference_branch.branch = unit_windows.branch
        WHERE unit_windows.bucket >= 0
        GROUP BY unit_windows.slug, unit_windows.bucket
    """).strip()


def cohort_source(cohort_table, unit):
    """Where the source queries read the cohort from, restricted to one analysis unit.

    The cohort holds every experiment in the run, and `unit_id` means a different thing in the rows
    of each unit, so a source query reads only the rows whose ids its join key can match.

    When only validating the SQL the cohort table has deliberately not been created, so
    referencing it would fail validation for a reason that says nothing about the query being
    validated. An empty literal of the same shape lets BigQuery check everything downstream of it
    instead.
    """
    if cohort_table is None:
        return (
            "SELECT * FROM UNNEST(ARRAY<STRUCT<slug STRING, unit_id STRING, branch STRING, "
            "enrollment_date DATE>>[])"
        )
    return (
        f"SELECT slug, unit_id, branch, enrollment_date FROM `{cohort_table}`\n"
        f"WHERE unit_kind = '{unit.kind}'"
    )


def unit_segments_source(unit_segments_table):
    """Where a source query reads this run's resolved, non-`all_enrolled` segment memberships from.

    Not scoped by unit kind, unlike `cohort_source`: a (slug, unit_id) pair already identifies
    exactly one experiment, and an experiment reads exactly one unit kind, so there is nothing a
    kind filter would exclude that the slug/unit_id join below does not already.

    Deliberately not scoped to THIS query's own experiments either: `unit_segments_table` holds
    every segment membership the whole run resolved, and the LEFT JOIN this feeds
    (`unit_windows_cte`) matches on `(slug, unit_id)`, so a slug this query does not cover simply
    never matches. Scoping here would only add a filter the join already enforces.
    """
    if unit_segments_table is None:
        return "SELECT * FROM UNNEST(ARRAY<STRUCT<slug STRING, unit_id STRING, segment STRING>>[])"
    return f"SELECT slug, unit_id, segment FROM `{unit_segments_table}`"


def unit_segments_cte(unit_segments_table):
    """One row per (slug, unit_id) a resolved segment matched, carrying every segment it matched.

    `all_enrolled` is added where this is consumed (`unit_windows_cte`), not here: this CTE only
    ever holds the extra, resolved memberships, so a unit matching none of them is simply absent
    rather than filtered out of anything.
    """
    return textwrap.dedent(f"""
        SELECT slug, unit_id, ARRAY_AGG(segment) AS extra_segments
        FROM (
        {_indent(unit_segments_source(unit_segments_table))}
        )
        GROUP BY slug, unit_id
    """).strip()


def _slug_list(slugs):
    return ", ".join(f"'{slug}'" for slug in sorted(slugs))


def enrollment_bounds(experiments, as_of):
    """The earliest and latest dates any of `experiments`' units could have enrolled, capped at
    `as_of`, from each experiment's declared start/end date rather than its real enrollments.

    Only a fallback for `segment_source_query`, used where the real dates are not available (see
    `cohort_enrollment_bounds_query`): a still-live experiment's declared end date can run well
    past its last real enrollment, so this bound is wider than it needs to be whenever the cohort
    itself is available instead.
    """
    earliest = min(experiment.start_date for experiment in experiments)
    latest = max(
        as_of if experiment.end_date is None else min(experiment.end_date, as_of)
        for experiment in experiments
    )
    return earliest, latest


def cohort_enrollment_bounds_query(cohort_table, slugs):
    """Each of `slugs`' own earliest and latest enrollment date, read off the materialized cohort.

    The real population a segment source's window should cover: an experiment's declared end date
    says nothing about when its units actually enrolled, and the cohort already holds the answer
    for every slug the run assigned.
    """
    return textwrap.dedent(f"""
        SELECT slug, MIN(enrollment_date) AS earliest, MAX(enrollment_date) AS latest
        FROM `{cohort_table}`
        WHERE slug IN ({_slug_list(slugs)})
        GROUP BY slug
    """).strip()


def segment_source_query(
    run, source_segments, source_definition, cohort_table, unit, enrollment_bounds_by_slug=None
):
    """One query per (segment source, analysis unit): the cohort units each of
    `source_segments` is TRUE for, one row per membership.

    Follows mozanalysis's `SegmentDataSource.build_query` shape and its `e`/`ds` aliases, since
    shared segments' `select_expression`s reference `e.` and `ds.` columns directly. Each segment is
    guarded by `e.slug IN (...)` so experiments that selected different segments share one join.
    The static `submission_date` bound beside the per-unit one is what satisfies partition-filter
    requirements such as `clients_last_seen`'s, scoped to only the experiments selecting a segment
    from this source so it does not read days no selecting unit's window could ever reach into.

    `enrollment_bounds_by_slug` (`analysis.cohort_enrollment_bounds_by_slug`) gives the real bound,
    each selecting slug's own (earliest, latest) enrollment date off the materialized cohort; a
    slug missing from it, or `None` under `--validate-sql` where the cohort is never materialized,
    falls back to `enrollment_bounds`'s wider declared start/end date instead.
    """
    eligible = {
        segment.name: [
            experiment.slug
            for experiment in run.experiments
            if segment.name in run.segments_by_slug.get(experiment.slug, ())
        ]
        for segment in source_segments
    }
    selecting_slugs = {slug for slugs in eligible.values() for slug in slugs}
    selecting_experiments = [
        experiment for experiment in run.experiments if experiment.slug in selecting_slugs
    ]
    known_bounds = [
        enrollment_bounds_by_slug[slug]
        for slug in selecting_slugs
        if enrollment_bounds_by_slug and slug in enrollment_bounds_by_slug
    ]
    if known_bounds:
        earliest_start = min(bounds[0] for bounds in known_bounds)
        latest_enrollment = min(max(bounds[1] for bounds in known_bounds), run.as_of)
    else:
        earliest_start, latest_enrollment = enrollment_bounds(selecting_experiments, run.as_of)
    flags = ",\n            ".join(
        f"IF(e.slug IN ({_slug_list(eligible[segment.name])}), "
        f"{segment.select_expression}, FALSE) AS {segment.name}"
        for segment in source_segments
    )
    structs = ",\n              ".join(
        f"STRUCT('{segment.name}' AS name, flagged.{segment.name} AS member)"
        for segment in source_segments
    )
    submission_date = source_definition.submission_date_column
    return textwrap.dedent(f"""
        SELECT slug, unit_id, matched.name AS segment
        FROM (
          SELECT
            e.slug AS slug,
            e.unit_id AS unit_id,
            {flags}
          FROM (
          {_indent(cohort_source(cohort_table, unit), 10)}
          ) AS e
          LEFT JOIN {source_definition.from_expression} AS ds
            ON ds.{unit.source_column(source_definition)} = e.unit_id
           AND ds.{submission_date} BETWEEN
                 DATE_ADD(DATE '{earliest_start}',
                          INTERVAL {source_definition.window_start} DAY)
                 AND DATE_ADD(DATE '{latest_enrollment}',
                              INTERVAL {source_definition.window_end} DAY)
           AND ds.{submission_date} BETWEEN
                 DATE_ADD(e.enrollment_date, INTERVAL {source_definition.window_start} DAY)
                 AND DATE_ADD(e.enrollment_date, INTERVAL {source_definition.window_end} DAY)
                 {source_sample(run, unit, source_definition)}
          GROUP BY e.slug, e.unit_id
        ) AS flagged,
        UNNEST([
              {structs}
        ]) AS matched
        WHERE matched.member
    """).strip()


def segment_source_queries(
    run, resolved_segments, segment_sources, cohort_table, enrollment_bounds_by_slug=None
):
    """One query per (segment source, analysis unit) pair that has at least one experiment
    selecting a segment from it, keyed by that pair.

    Unlike `build_queries`'s metric source queries, which are only ever read, these are
    materialized (`sql_running.materialize_unit_segments`), one BigQuery job per pair, so a bad
    `select_expression` in one source costs only the segments it defines rather than dropping every
    segment the run resolved. Empty when no experiment in the run resolved any segment.
    """
    queries = {}
    for unit, unit_run in run.by_unit().items():
        names = {
            name
            for experiment in unit_run.experiments
            for name in run.segments_by_slug.get(experiment.slug, ())
        }
        if not names:
            continue
        unit_segments = [resolved_segments[name] for name in names]
        for source, source_segments in segments.group_by_source(unit_segments).items():
            queries[(source, unit.kind)] = segment_source_query(
                unit_run, source_segments, segment_sources[source], cohort_table, unit,
                enrollment_bounds_by_slug,
            )
    return queries


def segment_units_query(cohort_table, unit_segments_table):
    """Each run's resolved, non-`all_enrolled` segments' own unit counts, per slug and branch.

    Mirrors `branch_units_query`'s plain cohort count, joined to the same segment memberships
    `unit_segments_cte` reads, so a `HighwindSegment`'s own `branches[].units` has a real count to
    report instead of the metric-shaped cell counts, which are per (metric, window) rather than a
    property of the segment alone.
    """
    return textwrap.dedent(f"""
        SELECT cohort.slug, cohort.branch, seg.segment, COUNT(*) AS units
        FROM `{cohort_table}` AS cohort
        JOIN `{unit_segments_table}` AS seg
          ON seg.slug = cohort.slug AND seg.unit_id = cohort.unit_id
        GROUP BY cohort.slug, cohort.branch, seg.segment
    """).strip()


def source_cte(source_definition, run, unit, dataset=None):
    """Select the source rows for one unit, over the union of its experiments' date ranges.

    One scan serving every experiment analysed at this unit. It starts `covariate_days` before the
    EARLIEST of their enrollments, because the covariate window precedes assignment, and ends at the
    run date. The range reaches back to the oldest of those experiments' starts however short the
    windows are, because windows are anchored to each unit's own enrollment rather than to the
    calendar: a unit that enrolled on day one needs its own first week, which is months ago. That is
    why an old recipe is expensive no matter how the window horizon is set, and why age is handled
    by declining to analyse it.

    `source_definition.from_expression` is used verbatim rather than backtick-quoted, because
    metric-hub's own data source can be a parenthesised subquery rather than a bare table name: the
    active-users source's `is_desktop` restriction is baked into its `from_expression` by metric-hub
    itself, so Highwind applies no restriction of its own here. `dataset` renders a source
    templated on the experiment's own channel (`AggregationSource.from_expr_for`, scoped by
    `build_queries`'s `is_channel_templated`) for that one dataset instead; `None` reads
    `from_expression` unchanged, which is what keeps a non-templated source's generated SQL
    exactly what it was before channel datasets existed.

    Column selection is explicit, so the scan is the columns this source's metrics name plus the
    submission date column every source declares, deduplicated against each other.
    """
    submission_date_column = source_definition.submission_date_column
    extra_columns = sorted(set(source_definition.columns) - {submission_date_column})
    separator = ",\n  "
    extra = f"{separator}{separator.join(extra_columns)}" if extra_columns else ""
    from_expression = (
        source_definition.from_expr_for(dataset)
        if dataset is not None
        else source_definition.from_expression
    )
    return textwrap.dedent(f"""
        SELECT
          {unit.source_column(source_definition)} AS unit_id,
          {submission_date_column} AS submission_date{extra}
        FROM {from_expression}
        WHERE {submission_date_column}
          BETWEEN DATE '{run.first_source_date()}'
              AND DATE '{run.as_of}'{source_sample(run, unit, source_definition)}
    """).strip()


def source_sample(run, unit, source_definition):
    """Restrict a source scan to the run's sample, in whichever form this unit allows.

    The bare clustered column where the unit is the id it is hashed from, since only that form lets
    BigQuery skip the blocks rather than read and discard them. A hash of the unit otherwise, which
    reads every block but keeps whole units together.
    """
    if run.sample_percent is None:
        return ""
    if unit.clustered_sample_id:
        return f"\n  AND sample_id < {run.sample_percent}"
    return sample_clause(
        unit.source_column(source_definition), run.sample_percent, prefix="\n  AND "
    )


# ---------------------------------------------------------------------------- the stages ----


def bucket_totals_cte(metrics, run):
    """STAGE A: one row per (slug, unit, bucket), carrying one RAW aggregate per metric.

    The only stage that reads source rows, and it reads each of them once: a row's bucket is
    arithmetic on its tenure day, so nothing is replicated per window. Metrics are columns here
    rather than rows, which is safe because the metric set bounds them and they never multiply by
    the window count.

    Raw means before any threshold. A 0/1 metric carries its underlying SUM, COUNTIF or MIN through
    this stage so the threshold can be applied once to the combined value in stage B.

    The covariate rides along as one extra bucket rather than a second pass, so the pre-enrollment
    window costs nothing beyond the rows it reads.

    LEFT JOIN, and the direction is load-bearing rather than stylistic. The predicate on
    `source_rows.submission_date` below already discards units with no matching row, so this returns
    exactly what an inner join would; measured on one source, both forms produce identical output.
    But an inner join lets BigQuery reorder the two sides, and it was measured choosing a plan that
    read orders of magnitude more records than this one, at several times the slot cost. Writing it
    as an outer join drove the planner to hash-join from the cohort instead. Treat that as an
    observation rather than a guarantee: BigQuery can rewrite an outer join to an inner one when a
    predicate rejects the null-extended rows, as this one does, so the plan is not pinned by the
    syntax.
    """
    aggregates = ",\n  ".join(
        f"{metric.reducer.bucket_aggregate} AS {metric.name}__raw" for metric in metrics
    )
    tenure_day = "DATE_DIFF(source_rows.submission_date, cohort.enrollment_date, DAY)"
    return textwrap.dedent(f"""
        SELECT
          cohort.slug,
          cohort.unit_id,
          IF(tenure_day < 0, {PRE_BUCKET}, DIV(tenure_day, {run.length})) AS bucket,
          {aggregates}
        FROM cohort
        JOIN experiment_meta
          ON experiment_meta.slug = cohort.slug
        LEFT JOIN source_rows
          ON source_rows.unit_id = cohort.unit_id
        , UNNEST([{tenure_day}]) AS tenure_day
        WHERE tenure_day BETWEEN -{run.covariate_days}
                    AND {run.matured_buckets()} * {run.length} - 1
        GROUP BY cohort.slug, cohort.unit_id, bucket
    """).strip()


def unit_buckets_cte(run):
    """Every (slug, unit, bucket) a unit has matured, whether or not it reported anything.

    Generated from the cohort rather than from the source rows so a unit that reported nothing still
    appears, with its metric values 0, and so counts in `n`, which is what makes the denominator
    the cohort rather than the reporting subset of it.

    A unit younger than one bucket gets only the covariate row, because `matured_buckets` is 0 for
    it and the array then runs from the covariate bucket to -1. The rollup drops that row with
    `bucket >= 0`, which is where the maturity gate actually bites: a unit enters a window exactly
    once, when it completes it.
    """
    return textwrap.dedent(f"""
        SELECT
          cohort.slug,
          cohort.unit_id,
          cohort.branch,
          bucket
        FROM cohort
        JOIN experiment_meta
          ON experiment_meta.slug = cohort.slug
        CROSS JOIN UNNEST(GENERATE_ARRAY({PRE_BUCKET}, {run.matured_buckets()} - 1)) AS bucket
    """).strip()


def unit_windows_cte(metrics, needs_segments=False):
    """STAGE B: each bucket's row carries the value of every window that ends on it.

    A cumulative window is the running total to this bucket, which is a window function over a
    units-by-buckets table rather than a second pass over source rows. The table is smaller than the
    source rows it came from, so the whole window series costs one sort.

    The window LABEL is arithmetic on the bucket index rather than a lookup, which is what lets one
    query serve experiments of different ages: the window ending on bucket b is always the (b+1)th
    of its family. Experiments differ only in how many buckets they reach, and that is already
    enforced upstream by `matured_buckets`.

    The metric's threshold is applied HERE, to the combined raw value, and only here. The covariate
    is the pre bucket's raw value read across the partition, so it is one value per unit rather than
    one per unit per window.

    `segments` is an array literal every unit carries, read back by `rollup_select`'s own UNNEST to
    key its breakdown. `all_enrolled` is always in it; when `needs_segments` is false (a dark run,
    see `Run.needs_segments`) that is the whole array, a bare literal with no join at all. When
    true, the array also carries whatever `unit_segments` resolved for this (slug, unit_id), joined
    in alongside `bucket_totals` rather than replacing it. `grid.unit_id` is exposed in the SELECT
    for that join, which is also the only reason this query needs it: nothing downstream of
    `rollup_select`'s own GROUP BY reads a unit's identity.
    """
    kinds = sorted({rule["kind"] for metric in metrics for rule in metric.window_rules})
    labels = "".join(
        f"  IF(grid.bucket >= 0, CONCAT('{_PREFIX[kind]}:', grid.bucket + 1), NULL)"
        f" AS {kind}_window,\n"
        for kind in kinds
    )
    values = ",\n  ".join(
        [
            *(
                f"{window_value(metric, kind)} AS {metric.name}__{kind}"
                for metric in metrics
                for kind in sorted({rule["kind"] for rule in metric.window_rules})
            ),
            *(f"{covariate_value(metric)} AS {metric.name}__pre" for metric in metrics),
        ]
    )
    segments_join = (
        "\n        LEFT JOIN unit_segments\n"
        "          ON unit_segments.slug = grid.slug AND unit_segments.unit_id = grid.unit_id"
        if needs_segments
        else ""
    )
    segments_value = (
        f"ARRAY_CONCAT(['{discovery.ALL_ENROLLED}'], COALESCE(unit_segments.extra_segments, []))"
        if needs_segments
        else f"['{discovery.ALL_ENROLLED}']"
    )
    return textwrap.dedent(f"""
        SELECT
          grid.slug,
          grid.unit_id,
          grid.branch,
          grid.bucket,
        {labels}  {values},
          {segments_value} AS segments
        FROM unit_buckets AS grid
        LEFT JOIN bucket_totals AS bucket_total
          ON bucket_total.slug = grid.slug
         AND bucket_total.unit_id = grid.unit_id
         AND bucket_total.bucket = grid.bucket{segments_join}
        WINDOW
          unit_to_date AS (PARTITION BY grid.slug, grid.unit_id ORDER BY grid.bucket
                           ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW),
          unit_all AS (PARTITION BY grid.slug, grid.unit_id)
    """).strip()


# The label a window of each family carries. Kept beside the arithmetic that builds it, since the
# two have to agree with `discovery.generate_windows` for a cell to be found by the statistics.
_PREFIX = {"cumulative": "cumu", "disjoint": "week"}


def window_value(metric, kind):
    """One unit's value for the window of `kind` ending on this bucket.

    Cumulative combines every bucket to date, excluding the covariate bucket, which sorts first and
    would otherwise be counted as post-enrollment data. Disjoint is the bucket itself.
    """
    reducer = metric.reducer
    if kind == "cumulative":
        combined = (
            f"{reducer.combine}"
            f"(IF(grid.bucket >= 0, bucket_total.{metric.name}__raw, NULL))"
            f" OVER unit_to_date"
        )
    else:
        combined = f"bucket_total.{metric.name}__raw"
    return reducer.finalize_sql(f"COALESCE({combined}, {reducer.no_rows})")


def covariate_value(metric):
    """One unit's pre-enrollment value, read off the covariate bucket across the partition."""
    reducer = metric.reducer
    combined = (
        f"MAX(IF(grid.bucket = {PRE_BUCKET}, bucket_total.{metric.name}__raw, NULL))"
        f" OVER unit_all"
    )
    return reducer.finalize_sql(f"COALESCE({combined}, {reducer.no_rows})")


def _quantile_mode_metrics(metrics):
    """The metrics in `metrics` that winsorize against a reference-branch quantile.

    Shared between `reference_quantiles_cte` (which computes the quantiles) and `rollup_select`
    (which joins to them), so the two agree on which metrics need the join without the two lists
    being able to drift apart.
    """
    return [metric for metric in metrics if winsorize_mode(metric).mode == WinsorizeMode.QUANTILE]


def _clip_fields(metric, kind, run):
    """How one metric's (kind) window is clipped: the post/pre values the struct carries, the
    mode and thresholds recorded alongside them, and whether a unit's own value was reduced.

    OFF (including every yes/no metric) leaves `post`/`pre` exactly the bare column reference
    `rollup_select` always read, which is what keeps an unwinsorized metric's generated SQL
    byte-identical to before winsorization existed. FIXED scales the metric's per-week threshold
    by how many bucket-lengths the window spans, known at SQL-build time from the bucket index
    (`unit_windows.bucket + 1` buckets for a cumulative window ending there, one bucket for a
    disjoint window) and, for the covariate, from the fixed covariate window's own length.
    QUANTILE reads its threshold off `reference_quantiles` (aliased `rq`, joined by slug and
    bucket in `rollup_select`), treating a bucket the reference branch had too few units to clip
    the same way as a NULL threshold: `rq.reference_n` is NULL when no reference-branch unit
    matured this bucket at all, and `rq.reference_n * (1 - quantile) < 1` when some did but not
    enough units sit in the upper tail the quantile cuts off.
    """
    raw_post = f"{metric.name}__{kind}"
    raw_pre = f"{metric.name}__pre"
    setting = winsorize_mode(metric)
    if setting.mode == WinsorizeMode.OFF:
        return dict(
            post=raw_post,
            pre=raw_pre,
            mode="'off'",
            post_winsorize_threshold="CAST(NULL AS FLOAT64)",
            pre_winsorize_threshold="CAST(NULL AS FLOAT64)",
            was_clipped="0",
        )
    if setting.mode == WinsorizeMode.FIXED:
        weeks = "(unit_windows.bucket + 1)" if kind == "cumulative" else "1"
        post_winsorize_threshold = f"{setting.value} * {weeks}"
        pre_winsorize_threshold = f"{setting.value * (run.covariate_days / run.length)}"
        return dict(
            post=f"LEAST({raw_post}, {post_winsorize_threshold})",
            pre=f"LEAST({raw_pre}, {pre_winsorize_threshold})",
            mode="'fixed'",
            post_winsorize_threshold=f"CAST({post_winsorize_threshold} AS FLOAT64)",
            pre_winsorize_threshold=f"CAST({pre_winsorize_threshold} AS FLOAT64)",
            was_clipped=f"IF({raw_post} > {post_winsorize_threshold}, 1, 0)",
        )
    too_few = f"(rq.reference_n IS NULL OR rq.reference_n * (1 - {setting.value}) < 1)"
    post_winsorize_quantile = f"rq.{metric.name}__{kind}__post_winsorize_quantile"
    covariate_quantile = f"rq.{metric.name}__covariate_quantile"
    post_winsorize_threshold = f"IF({too_few}, NULL, {post_winsorize_quantile})"
    pre_winsorize_threshold = f"IF({too_few}, NULL, {covariate_quantile})"
    post = f"LEAST({raw_post}, {post_winsorize_threshold})"
    pre = f"LEAST({raw_pre}, {pre_winsorize_threshold})"
    return dict(
        post=f"IF({post_winsorize_threshold} IS NULL, {raw_post}, {post})",
        pre=f"IF({pre_winsorize_threshold} IS NULL, {raw_pre}, {pre})",
        mode=f"IF({too_few}, '{WinsorizeMode.TOO_FEW_UNITS.value}', 'quantile')",
        post_winsorize_threshold=post_winsorize_threshold,
        pre_winsorize_threshold=pre_winsorize_threshold,
        was_clipped=(
            f"IF({post_winsorize_threshold} IS NOT NULL "
            f"AND {raw_post} > {post_winsorize_threshold}, 1, 0)"
        ),
    )


def _struct_entry(metric, rule, run):
    """One metric_row struct literal: its identity, clipped values, and winsorize bookkeeping."""
    fields = _clip_fields(metric, rule["kind"], run)
    return (
        f"STRUCT('{metric.name}' AS metric, {rule['kind']}_window AS window_label, "
        f"{fields['post']} AS post, {fields['pre']} AS pre, "
        f"{fields['mode']} AS winsorize_mode, "
        f"{fields['post_winsorize_threshold']} AS post_winsorize_threshold, "
        f"{fields['pre_winsorize_threshold']} AS pre_winsorize_threshold, "
        f"{fields['was_clipped']} AS was_clipped)"
    )


def rollup_select(metrics, run):
    """STAGE C: per-branch sufficient statistics, one row per (slug, branch, segment, window,
    metric).

    The six aggregates are everything a covariate-adjusted mean comparison needs, which is the
    reason no per-unit row has to travel. Metrics are unpivoted through a struct array so the metric
    name becomes a row key, which is what makes the schema independent of the metric set. The array
    is applied to the units-by-buckets table rather than to source rows, so it multiplies the small
    table and not the large one.

    `post` and `pre` are clipped per metric by `_clip_fields`, at whichever threshold its mode
    resolves to; the four extra struct fields it also returns ride along the same unpivot and are
    read back here as the sufficient statistics' own winsorize columns, `ANY_VALUE` because a
    metric's mode and thresholds are the same for every unit in its (slug, branch, window) group.

    The reference-branch join (`rq`) is added, and `slug`/`branch`/`bucket` qualified to
    `unit_windows`, only when some metric needs it: a query with no QUANTILE-mode metric has no
    `reference_quantiles` CTE to join (see `build_source_query`), and leaving the qualification
    off in that case is what keeps that query's SQL exactly what it was before winsorization.

    A NULL label is a bucket that completes no window of that metric's kind, and the covariate
    bucket is every metric's NULL, so the filter drops both.

    `segment` unpivots `unit_windows.segments` the same way `metric_row` unpivots the metric
    struct, and joins the two arrays as a second CROSS JOIN rather than folding segment into the
    metric struct: the breakdown is a property of the unit, not of the metric, so every metric in
    this source shares the same segment array per unit. On a dark run (see `Run.needs_segments`),
    where a unit's `segments` is the bare `['all_enrolled']` literal `unit_windows_cte` emits, this
    UNNEST produces exactly the one row per group it always has, with `all_enrolled` as the only
    value the new column ever takes.
    """
    needs_quantiles = bool(_quantile_mode_metrics(metrics))
    prefix = "unit_windows." if needs_quantiles else ""
    join_clause = (
        f"\nLEFT JOIN reference_quantiles AS rq\n"
        f"  ON rq.slug = {prefix}slug AND rq.bucket = {prefix}bucket"
        if needs_quantiles
        else ""
    )
    structs = ",\n         ".join(
        _struct_entry(metric, rule, run) for metric in metrics for rule in metric.window_rules
    )
    return textwrap.dedent(f"""
        SELECT
          {prefix}slug,
          {prefix}branch,
          segment,
          metric_row.window_label,
          metric_row.metric,
          COUNT(*) AS n,
          SUM(metric_row.post) AS sum,
          SUM(POW(metric_row.post, 2)) AS sum_squares,
          SUM(metric_row.pre) AS pre_sum,
          SUM(POW(metric_row.pre, 2)) AS pre_sum_squares,
          SUM(CAST(metric_row.post AS FLOAT64) * metric_row.pre) AS sum_x_pre,
          ANY_VALUE(metric_row.winsorize_mode) AS winsorize_mode,
          ANY_VALUE(metric_row.post_winsorize_threshold) AS post_winsorize_threshold,
          ANY_VALUE(metric_row.pre_winsorize_threshold) AS pre_winsorize_threshold,
          SAFE_DIVIDE(SUM(metric_row.was_clipped), COUNT(*)) AS clipped_share
        FROM unit_windows{join_clause},
             UNNEST([{structs}]) AS metric_row,
             UNNEST(unit_windows.segments) AS segment
        WHERE {prefix}bucket >= 0
          AND metric_row.window_label IS NOT NULL
        GROUP BY {prefix}slug, {prefix}branch, segment, metric_row.window_label, metric_row.metric
    """).strip()


def _ratio_struct_entry(ratio, rule):
    """One ratio_row struct literal: its identity and its four raw, unclipped component values.

    Always the bare `unit_windows` columns `unit_windows_cte` already computed for the numerator
    and denominator as ordinary metrics, never the winsorized form `_clip_fields` would produce:
    a ratio is never winsorized (see `Ratio`), regardless of either component's own winsorize
    setting as a standalone metric.
    """
    kind = rule["kind"]
    return (
        f"STRUCT('{ratio.name}' AS metric, {kind}_window AS window_label, "
        f"{ratio.numerator.name}__{kind} AS m_post, {ratio.denominator.name}__{kind} AS d_post, "
        f"{ratio.numerator.name}__pre AS m_pre, {ratio.denominator.name}__pre AS d_pre)"
    )


def ratio_rollup_select(ratios, run):
    """STAGE C, for ratios: the fifteen per-branch sufficient statistics
    `gbstats_compute.adjusted_ratio` fits into `RegressionAdjustedRatioStatistic`, one row per
    (slug, branch, segment, window, ratio).

    Shaped to union onto `rollup_select`'s own output (`source_rollup`): reads `unit_windows`
    directly rather than through the `rq`/prefix machinery `rollup_select` needs, since a ratio is
    never winsorized and so never joins `reference_quantiles`.
    """
    structs = ",\n         ".join(
        _ratio_struct_entry(ratio, rule) for ratio in ratios for rule in ratio.window_rules
    )
    return textwrap.dedent(f"""
        SELECT
          slug,
          branch,
          segment,
          metric_row.window_label,
          metric_row.metric,
          COUNT(*) AS n,
          SUM(metric_row.m_post) AS sum_m,
          SUM(POW(metric_row.m_post, 2)) AS sum_m_squares,
          SUM(metric_row.d_post) AS sum_d,
          SUM(POW(metric_row.d_post, 2)) AS sum_d_squares,
          SUM(CAST(metric_row.m_post AS FLOAT64) * metric_row.d_post) AS sum_m_d,
          SUM(metric_row.m_pre) AS pre_sum_m,
          SUM(POW(metric_row.m_pre, 2)) AS pre_sum_m_squares,
          SUM(metric_row.d_pre) AS pre_sum_d,
          SUM(POW(metric_row.d_pre, 2)) AS pre_sum_d_squares,
          SUM(CAST(metric_row.m_pre AS FLOAT64) * metric_row.d_pre) AS pre_sum_m_d,
          SUM(CAST(metric_row.m_post AS FLOAT64) * metric_row.m_pre) AS sum_m_post_m_pre,
          SUM(CAST(metric_row.d_post AS FLOAT64) * metric_row.d_pre) AS sum_d_post_d_pre,
          SUM(CAST(metric_row.m_post AS FLOAT64) * metric_row.d_pre) AS sum_m_post_d_pre,
          SUM(CAST(metric_row.m_pre AS FLOAT64) * metric_row.d_post) AS sum_m_pre_d_post
        FROM unit_windows,
             UNNEST([{structs}]) AS metric_row,
             UNNEST(unit_windows.segments) AS segment
        WHERE bucket >= 0
          AND metric_row.window_label IS NOT NULL
        GROUP BY slug, branch, segment, metric_row.window_label, metric_row.metric
    """).strip()


def source_rollup(metrics, ratios, run):
    """The final SELECT for one source: the ordinary per-metric rollup alone, or that rollup
    unioned with the ratio rollup when this source has a resolved ratio to compute.

    `rollup_select`'s own SQL is returned unchanged when there is no ratio, which is what keeps a
    source with no ratio metric byte-identical to before ratios existed. Only when `ratios` is
    non-empty does either side get wrapped, each padded with the other's columns as typed NULL
    literals so the two sides of the `UNION ALL` line up; a ratio row always carries
    `winsorize_mode = 'off'` with both thresholds NULL, since a ratio is never winsorized.
    """
    base = rollup_select(metrics, run)
    if not ratios:
        return base
    return textwrap.dedent(f"""
        SELECT
          base.slug, base.branch, base.segment, base.window_label, base.metric, base.n,
          base.sum, base.sum_squares, base.pre_sum, base.pre_sum_squares, base.sum_x_pre,
          base.winsorize_mode, base.post_winsorize_threshold, base.pre_winsorize_threshold,
          base.clipped_share,
          CAST(NULL AS FLOAT64) AS sum_m, CAST(NULL AS FLOAT64) AS sum_m_squares,
          CAST(NULL AS FLOAT64) AS sum_d, CAST(NULL AS FLOAT64) AS sum_d_squares,
          CAST(NULL AS FLOAT64) AS sum_m_d,
          CAST(NULL AS FLOAT64) AS pre_sum_m, CAST(NULL AS FLOAT64) AS pre_sum_m_squares,
          CAST(NULL AS FLOAT64) AS pre_sum_d, CAST(NULL AS FLOAT64) AS pre_sum_d_squares,
          CAST(NULL AS FLOAT64) AS pre_sum_m_d,
          CAST(NULL AS FLOAT64) AS sum_m_post_m_pre, CAST(NULL AS FLOAT64) AS sum_d_post_d_pre,
          CAST(NULL AS FLOAT64) AS sum_m_post_d_pre, CAST(NULL AS FLOAT64) AS sum_m_pre_d_post
        FROM (
        {_indent(base)}
        ) AS base
        UNION ALL
        SELECT
          ratio_rollup.slug, ratio_rollup.branch, ratio_rollup.segment,
          ratio_rollup.window_label, ratio_rollup.metric, ratio_rollup.n,
          CAST(NULL AS FLOAT64) AS sum, CAST(NULL AS FLOAT64) AS sum_squares,
          CAST(NULL AS FLOAT64) AS pre_sum, CAST(NULL AS FLOAT64) AS pre_sum_squares,
          CAST(NULL AS FLOAT64) AS sum_x_pre,
          'off' AS winsorize_mode, CAST(NULL AS FLOAT64) AS post_winsorize_threshold,
          CAST(NULL AS FLOAT64) AS pre_winsorize_threshold, CAST(NULL AS FLOAT64) AS clipped_share,
          ratio_rollup.sum_m, ratio_rollup.sum_m_squares, ratio_rollup.sum_d,
          ratio_rollup.sum_d_squares, ratio_rollup.sum_m_d,
          ratio_rollup.pre_sum_m, ratio_rollup.pre_sum_m_squares, ratio_rollup.pre_sum_d,
          ratio_rollup.pre_sum_d_squares, ratio_rollup.pre_sum_m_d,
          ratio_rollup.sum_m_post_m_pre, ratio_rollup.sum_d_post_d_pre,
          ratio_rollup.sum_m_post_d_pre, ratio_rollup.sum_m_pre_d_post
        FROM (
        {_indent(ratio_rollup_select(ratios, run))}
        ) AS ratio_rollup
    """).strip()


def _indent(block, spaces=2):
    return textwrap.indent(block, " " * spaces)
