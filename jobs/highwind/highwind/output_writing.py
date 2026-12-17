"""SECTION 5: OUTPUT WRITING.

Two destinations, for two different readers. BigQuery keeps the corpus queryable across experiments,
which is what makes cross-experiment context and meta-analysis possible and lets a result be
inspected without opening a blob. GCS is the seam Experimenter reads, matching where the enrollment
funnel already writes from this same Airflow.

A third table holds what the run logged. A cell that failed is already queryable, because the
results grid is written whole and carries a state and an error, but an experiment that failed before
producing any cell has no row to carry one, and neither has a refused recipe or a run-level event.
Those reach stdout, which under Airflow is the account nobody reads.
"""

import datetime
import importlib.metadata
import logging
import math
import pathlib
import traceback
import uuid
from dataclasses import dataclass

from gbstats.models.statistics import RatioStatistic
from google.api_core.exceptions import Conflict, PreconditionFailed
from google.cloud import bigquery
from mozilla_nimbus_schemas.highwind import (
    HighwindAnalysis,
    HighwindAnalysisUnit,
    HighwindBranchValue,
    HighwindCellState,
    HighwindComparison,
    HighwindDirection,
    HighwindError,
    HighwindInterval,
    HighwindLogLevel,
    HighwindMetadata,
    HighwindMetricResult,
    HighwindSegment,
    HighwindSegmentBranch,
    HighwindSegmentResult,
    HighwindWindow,
    HighwindWindowKind,
    HighwindWindowResult,
    HighwindWinsorizeMode,
)

from . import discovery, gbstats_compute
from .metrics import Ratio, WinsorizeMode

# The job's own winsorize_mode strings (sql_generation.py's _clip_fields, carried through
# sql_running.sufficient_stats) onto the blob schema's enum. Not a 1:1 name match: the job's
# TOO_FEW_UNITS reads "skipped_too_few", self-explanatory in highwind_sufficient_stats_v1, where
# the blob schema's shorter enum value is SKIPPED; and the job's own QUANTILE mode maps onto the
# schema's FRACTION, the schema's name for the same reference-branch-quantile clipping.
WINSORIZE_MODE_BY_JOB_VALUE = {
    WinsorizeMode.QUANTILE.value: HighwindWinsorizeMode.FRACTION,
    WinsorizeMode.FIXED.value: HighwindWinsorizeMode.FIXED,
    WinsorizeMode.OFF.value: HighwindWinsorizeMode.OFF,
    WinsorizeMode.TOO_FEW_UNITS.value: HighwindWinsorizeMode.SKIPPED,
}

# Production targets, the defaults an `Outputs` takes when nothing overrides them. Their own
# dataset, so this job's artifacts are separable from the production analysis tables around them.
RESULTS_TABLE = "moz-fx-data-experiments.highwind_poc.highwind_statistics_v1"
SUFFICIENT_STATS_TABLE = (
    "moz-fx-data-experiments.highwind_poc.highwind_sufficient_stats_v1"
)
LOG_TABLE = "moz-fx-data-experiments.highwind_poc.highwind_logs_v1"
BLOB_PREFIX = "gs://mozanalysis/highwind"
PIPELINE_VERSION = "poc-1"
# The schemas package version a blob was written against, so Experimenter can tell which release's
# shapes to expect.
SCHEMA_VERSION = importlib.metadata.version("mozilla-nimbus-schemas")

# What every log row is attributed to. Jetstream's log handler carries the same column so one table
# can hold several producers' logs, and it is kept here for the same reason the column names below
# are: adopting that handler in place of this one should be a swap rather than a migration.
LOG_SOURCE = "highwind"

# The column every table is partitioned on, and the run date every row carries.
PARTITION_FIELD = "as_of_date"

# The column every table is clustered on. Reading one experiment's results is the common query, so
# clustering on the slug lets it prune blocks rather than scan the whole partition. It matters more
# as the corpus grows, since a partition holds every experiment analysed that day.
CLUSTERING_FIELDS = ["experiment_slug"]

# How long one run's staging table lives. `replace_rows_for_app` drops it itself once its merge
# finishes, so this is a backstop for a run that dies before that drop runs, the same role
# `sql_running.SCRATCH_TABLE_LIFETIME` plays for the cohort and unit-segments tables.
STAGING_TABLE_LIFETIME = datetime.timedelta(days=1)

# The results table, one row per (slug, metric, window, comparison). The descriptions are the
# documentation of these columns, so they are carried into the table itself rather than kept here.
RESULTS_SCHEMA = [
    bigquery.SchemaField(
        "as_of_date",
        "DATE",
        description="Run date the analysis was computed for. Partition column.",
    ),
    bigquery.SchemaField(
        "app",
        "STRING",
        description=(
            "App the experiment this row belongs to was analysed for, e.g. firefox_desktop, "
            "fenix, firefox_ios. NULL for every row written before apps shared this table; "
            "all of those are firefox_desktop's own, left untagged."
        ),
    ),
    bigquery.SchemaField(
        "experiment_slug", "STRING", description="Experiment slug."
    ),
    bigquery.SchemaField(
        "metric",
        "STRING",
        description="Metric name, resolved against metric-hub's nimbus/ definitions.",
    ),
    bigquery.SchemaField(
        "window",
        "STRING",
        description=(
            "Window label, relative to each unit's own enrollment rather than the calendar. "
            "cumu:N is the cumulative window covering a unit's first N weeks; week:N is the Nth "
            "disjoint week."
        ),
    ),
    bigquery.SchemaField(
        "window_kind", "STRING", description="cumulative or disjoint."
    ),
    bigquery.SchemaField(
        "window_start",
        "INT64",
        description=(
            "First tenure day the window covers, inclusive, counted from the unit's enrollment."
        ),
    ),
    bigquery.SchemaField(
        "window_end",
        "INT64",
        description="Last tenure day the window covers, inclusive.",
    ),
    bigquery.SchemaField(
        "branch",
        "STRING",
        description="Treatment branch this row compares against the reference.",
    ),
    bigquery.SchemaField(
        "reference_branch",
        "STRING",
        description="Branch the comparison is made against, from the Experimenter mirror.",
    ),
    bigquery.SchemaField(
        "segment",
        "STRING",
        description=(
            "Which population this row is computed over: all_enrolled for every analysed unit, "
            "or a shared segment the experiment selected, resolved against metric-hub's nimbus/ "
            "segment definitions. Nullable only because the column was added after rows without "
            "it already existed; every row this job writes carries one."
        ),
    ),
    bigquery.SchemaField(
        "state",
        "STRING",
        description=(
            "What the cell is, and whether waiting will help. error, computation raised and "
            "needs a fix; not_started, the window has not matured; insufficient_data, matured "
            "but below the minimum units or no interval could be produced; forming, an interval "
            "that still includes zero; confident, an interval that excludes zero. Every declared "
            "cell gets a row in one of these states, including cells that produced nothing, so "
            "that a failed run is visible as errors rather than as absent rows."
        ),
    ),
    bigquery.SchemaField(
        "point",
        "FLOAT64",
        description=(
            "Relative difference against the reference branch, as a percentage. NULL unless the "
            "cell produced an estimate."
        ),
    ),
    bigquery.SchemaField(
        "lower",
        "FLOAT64",
        description=(
            "Lower bound of the always-valid confidence interval, as a percentage."
        ),
    ),
    bigquery.SchemaField(
        "upper",
        "FLOAT64",
        description=(
            "Upper bound of the always-valid confidence interval, as a percentage."
        ),
    ),
    bigquery.SchemaField(
        "theta",
        "FLOAT64",
        description=(
            "CUPED coefficient, cov(pre, post) / var(pre), pooled across the two branches being "
            "compared so the adjustment is identical on each side of the contrast. Zero when the "
            "covariate had no variance, which disables the adjustment rather than dividing by "
            "zero."
        ),
    ),
    bigquery.SchemaField(
        "n_reference",
        "INT64",
        description=(
            "Analysis units of the reference branch that had matured this window. After branch "
            "balancing: where one branch is more than a few times the size of the smallest, it is "
            "down-sampled on a hash of the analysis unit, so this is the analysed population "
            "rather than the enrolled one and will not match an enrollment count for a lopsided "
            "experiment."
        ),
    ),
    bigquery.SchemaField(
        "n_treatment",
        "INT64",
        description=(
            "Analysis units of the treatment branch that had matured this window, after the same "
            "balancing described on n_reference."
        ),
    ),
    bigquery.SchemaField(
        "error",
        "STRING",
        description=(
            "Exception that produced an error state, truncated. NULL in every other state."
        ),
    ),
    bigquery.SchemaField(
        "pipeline_version",
        "STRING",
        description=(
            "Version of the analysis that produced the row, for provenance across changes."
        ),
    ),
]

# The aggregates the results above were computed from, one row per (slug, metric, window, branch).
SUFFICIENT_STATS_SCHEMA = [
    bigquery.SchemaField(
        "as_of_date",
        "DATE",
        description="Run date the aggregates were computed for. Partition column.",
    ),
    bigquery.SchemaField(
        "app",
        "STRING",
        description=(
            "App these aggregates were computed for. Joins to highwind_statistics_v1.app. NULL "
            "for every row written before apps shared this table; all of those are "
            "firefox_desktop's own, left untagged."
        ),
    ),
    bigquery.SchemaField(
        "experiment_slug", "STRING", description="Experiment slug."
    ),
    bigquery.SchemaField(
        "metric",
        "STRING",
        description="Metric name, resolved against metric-hub's nimbus/ definitions.",
    ),
    bigquery.SchemaField(
        "window",
        "STRING",
        description=(
            "Window label, relative to each unit's own enrollment rather than the calendar. "
            "cumu:N is the cumulative window covering a unit's first N weeks; week:N is the Nth "
            "disjoint week. Joins to highwind_statistics_v1.window."
        ),
    ),
    bigquery.SchemaField(
        "branch", "STRING", description="Branch these aggregates are for."
    ),
    bigquery.SchemaField(
        "segment",
        "STRING",
        description=(
            "Which population these aggregates are computed over: all_enrolled for every analysed "
            "unit, or a shared segment the experiment selected. Joins to "
            "highwind_statistics_v1.segment. Nullable only because the column was added after "
            "rows without it already existed; every row this job writes carries one."
        ),
    ),
    bigquery.SchemaField(
        "n",
        "INT64",
        description=(
            "Analysis units of this branch that had matured this window. After branch balancing, "
            "so on a lopsided experiment this is the analysed population rather than the "
            "enrolled one."
        ),
    ),
    bigquery.SchemaField(
        "sum",
        "FLOAT64",
        description=(
            "Sum of the metric over those units, each unit reduced to one value for the window."
        ),
    ),
    bigquery.SchemaField(
        "sum_squares",
        "FLOAT64",
        description=(
            "Sum of squares of the same per-unit values, which supplies the variance."
        ),
    ),
    bigquery.SchemaField(
        "pre_sum",
        "FLOAT64",
        description=(
            "Sum of the covariate, the same metric measured over a fixed pre-enrollment window. "
            "Always pre-enrollment regardless of which window the row is for."
        ),
    ),
    bigquery.SchemaField(
        "pre_sum_squares",
        "FLOAT64",
        description="Sum of squares of the covariate, which supplies its variance.",
    ),
    bigquery.SchemaField(
        "sum_x_pre",
        "FLOAT64",
        description=(
            "Sum of products of the post-enrollment value and the covariate, which supplies "
            "their covariance. Together with the four sums above this is what the CUPED "
            "coefficient is fitted from."
        ),
    ),
    bigquery.SchemaField(
        "winsorize_mode",
        "STRING",
        description=(
            "How this metric and window were winsorized. off, every value summed above is "
            "exactly the unclipped one; quantile, sum and pre_sum were clipped at a quantile of "
            "the reference branch's own window and covariate values; fixed, at a fixed value "
            "scaled to the window's length; skipped_too_few, a quantile was set but the "
            "reference branch had too few matured units for it to clip at least one of them, so "
            "nothing was clipped this window despite the metric's mode being quantile."
        ),
    ),
    bigquery.SchemaField(
        "post_winsorize_threshold",
        "FLOAT64",
        description=(
            "The value sum/sum_squares/sum_x_pre clipped post-enrollment values at, shared by "
            "every branch of this metric and window. NULL when winsorize_mode is off or "
            "skipped_too_few."
        ),
    ),
    bigquery.SchemaField(
        "pre_winsorize_threshold",
        "FLOAT64",
        description=(
            "The value pre_sum/pre_sum_squares/sum_x_pre clipped the covariate at, shared by "
            "every branch of this metric and window. NULL when winsorize_mode is off or "
            "skipped_too_few."
        ),
    ),
    bigquery.SchemaField(
        "clipped_share",
        "FLOAT64",
        description=(
            "Share of this branch's own matured units whose post-enrollment value exceeded "
            "post_winsorize_threshold and so was reduced to it. 0 when winsorize_mode is off or "
            "skipped_too_few."
        ),
    ),
    bigquery.SchemaField(
        "sum_m",
        "FLOAT64",
        description=(
            "A ratio metric's numerator, summed over this window. NULL for a non-ratio metric."
        ),
    ),
    bigquery.SchemaField(
        "sum_m_squares",
        "FLOAT64",
        description="Sum of squares of the same per-unit numerator values.",
    ),
    bigquery.SchemaField(
        "sum_d",
        "FLOAT64",
        description="A ratio metric's denominator, summed over this window.",
    ),
    bigquery.SchemaField(
        "sum_d_squares",
        "FLOAT64",
        description="Sum of squares of the same per-unit denominator values.",
    ),
    bigquery.SchemaField(
        "sum_m_d",
        "FLOAT64",
        description="Sum of products of the per-unit numerator and denominator values.",
    ),
    bigquery.SchemaField(
        "pre_sum_m",
        "FLOAT64",
        description="The numerator's own covariate, summed over the pre-enrollment window.",
    ),
    bigquery.SchemaField(
        "pre_sum_m_squares",
        "FLOAT64",
        description="Sum of squares of the numerator's covariate.",
    ),
    bigquery.SchemaField(
        "pre_sum_d",
        "FLOAT64",
        description="The denominator's own covariate, summed over the pre-enrollment window.",
    ),
    bigquery.SchemaField(
        "pre_sum_d_squares",
        "FLOAT64",
        description="Sum of squares of the denominator's covariate.",
    ),
    bigquery.SchemaField(
        "pre_sum_m_d",
        "FLOAT64",
        description="Sum of products of the numerator's and denominator's covariates.",
    ),
    bigquery.SchemaField(
        "sum_m_post_m_pre",
        "FLOAT64",
        description="Sum of products of the numerator's post-enrollment value and its covariate.",
    ),
    bigquery.SchemaField(
        "sum_d_post_d_pre",
        "FLOAT64",
        description=(
            "Sum of products of the denominator's post-enrollment value and its covariate."
        ),
    ),
    bigquery.SchemaField(
        "sum_m_post_d_pre",
        "FLOAT64",
        description=(
            "Sum of products of the numerator's post-enrollment value and the denominator's "
            "covariate."
        ),
    ),
    bigquery.SchemaField(
        "sum_m_pre_d_post",
        "FLOAT64",
        description=(
            "Sum of products of the numerator's covariate and the denominator's post-enrollment "
            "value."
        ),
    ),
]

# One row per log record the run emitted. The columns after the first three are the ones
# Jetstream's own BigQuery log handler writes, names included, so that adopting that handler here
# later is a swap rather than a rewrite of everything reading this table.
LOG_SCHEMA = [
    bigquery.SchemaField(
        "as_of_date",
        "DATE",
        description="Run date the record was logged for. Partition column.",
    ),
    bigquery.SchemaField(
        "run_started_at",
        "TIMESTAMP",
        description=(
            "When the run that logged this record began, in UTC. Constant across every row one "
            "run writes, and the only thing separating one attempt at a date from another, since "
            "this table is appended to rather than replaced. Group by it to read a single "
            "attempt, and take the greatest value in a date to read the most recent one."
        ),
    ),
    bigquery.SchemaField(
        "experiment_slug",
        "STRING",
        description=(
            "Experiment the record is about, NULL for a record about the run as a whole. "
            "Jetstream's column of this concept is named experiment; it is named for the slug "
            "here to match the two tables beside it, which is also what lets it be the clustering "
            "column they cluster on."
        ),
    ),
    bigquery.SchemaField(
        "timestamp", "TIMESTAMP", description="When the record was logged, in UTC."
    ),
    bigquery.SchemaField(
        "log_level",
        "STRING",
        description=(
            "INFO for progress and for what the run consumed, WARNING for a recipe the run "
            "refused to analyse and for a result that ran but does not look like an analysis, "
            "ERROR for a failure."
        ),
    ),
    bigquery.SchemaField("message", "STRING", description="The record's message."),
    bigquery.SchemaField(
        "exception",
        "STRING",
        description=(
            "Formatted traceback of the exception the record carries, NULL when it carries none. "
            "The traceback rather than the exception's text, because the line that raised is the "
            "diagnosis and the message does not carry it."
        ),
    ),
    bigquery.SchemaField(
        "exception_type",
        "STRING",
        description="Class name of that exception, which is what an error rate groups by.",
    ),
    bigquery.SchemaField(
        "filename", "STRING", description="File the record was logged from."
    ),
    bigquery.SchemaField(
        "func_name", "STRING", description="Function the record was logged from."
    ),
    bigquery.SchemaField(
        "source",
        "STRING",
        description=(
            "Which producer wrote the row, so one table can hold more than this job's logs."
        ),
    ),
    bigquery.SchemaField(
        "metric",
        "STRING",
        description="Metric the record is about, NULL when it is about none.",
    ),
    bigquery.SchemaField(
        "statistic",
        "STRING",
        description="Statistic the record is about, NULL when it is about none.",
    ),
    bigquery.SchemaField(
        "analysis_basis",
        "STRING",
        description=(
            "Always NULL. Carried by the handler this schema follows and unimplemented here, "
            "since this job analyses on enrollment alone; declared so that implementing it is a "
            "value to fill rather than a column to add."
        ),
    ),
    bigquery.SchemaField(
        "segment",
        "STRING",
        description=(
            "Always NULL, for the same reason as analysis_basis: this job analyses no segments."
        ),
    ),
    bigquery.SchemaField(
        "analysis_period",
        "STRING",
        description=(
            "Always NULL, for the same reason again. The window is this job's equivalent, and it "
            "is a property of a cell, which the results table already carries one of per row."
        ),
    ),
]


@dataclass(frozen=True)
class Outputs:
    """Where one run's outputs go.

    An argument rather than module state, so a writer's behaviour is a function of what it was
    called with. A local run overrides the tables and sends blobs to a directory instead of GCS.
    """

    results_table: str = RESULTS_TABLE
    sufficient_stats_table: str = SUFFICIENT_STATS_TABLE
    log_table: str = LOG_TABLE
    blob_prefix: str = BLOB_PREFIX
    # Set for a local run: blobs go to this directory instead of to GCS.
    local_blob_dir: str | None = None


def write_blob(storage, analysis, outputs):
    metadata = analysis.metadata
    name = blob_name(metadata.experiment_slug)
    if outputs.local_blob_dir:
        path = pathlib.Path(outputs.local_blob_dir) / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(analysis.model_dump_json(indent=2))
        return str(path)
    blob = blob_for(storage, metadata.experiment_slug, outputs.blob_prefix)
    blob.metadata = {
        "as_of_date": metadata.as_of_date.isoformat(),
        "generated_at": metadata.generated_at.isoformat(),
        "pipeline_version": metadata.pipeline_version,
    }
    blob.upload_from_string(analysis.model_dump_json(), content_type="application/json")
    return f"{outputs.blob_prefix}/{name}"


def build_analysis(
    experiment,
    as_of,
    metrics,
    results,
    cells,
    units,
    extra_segment_units,
    segment_names,
    problems,
):
    """Build one experiment's full analysis, one `HighwindSegmentResult` per `segment_names` entry.

    `segment_names` is the experiment's own full segment set, `all_enrolled` first, as
    `analysis.experiment_segment_names` builds it: every metric is broken down by the same set,
    since a segment is a population split, not a property of any one metric. `units` is the whole
    cohort's per-branch unit count (for `all_enrolled`); `extra_segment_units` is the same, one
    level deeper, for whatever else resolved.
    """
    results_by_cell = {
        (result["metric"], result["window"], result["segment"], result["branch"]): result
        for result in results
    }
    return HighwindAnalysis(
        metadata=build_metadata(experiment, as_of),
        segments=[
            build_segment(experiment, name, units, extra_segment_units)
            for name in segment_names
        ],
        metrics=[
            build_metric(experiment, as_of, metric, results_by_cell, cells, segment_names)
            for metric in metrics
        ],
        errors=[build_error(experiment, problem) for problem in problems],
    )


def build_refusal(experiment, as_of, problems):
    return HighwindAnalysis(
        metadata=build_metadata(experiment, as_of),
        segments=[],
        metrics=[],
        errors=[build_error(experiment, problem) for problem in problems],
    )


def build_metadata(experiment, as_of):
    return HighwindMetadata(
        schema_version=SCHEMA_VERSION,
        experiment_slug=experiment.slug,
        as_of_date=as_of,
        generated_at=datetime.datetime.now(datetime.timezone.utc),
        pipeline_version=PIPELINE_VERSION,
        start_date=experiment.start_date,
        end_date=experiment.end_date,
        analysis_unit=HighwindAnalysisUnit(experiment.unit.kind),
        reference_branch=experiment.reference_branch,
        branches=list(experiment.branches),
    )


def build_segment(experiment, name, units, extra_segment_units):
    """One top-level `HighwindSegment`: its display text and its own per-branch unit count.

    `all_enrolled` needs no resolution and no display text of its own; its units are the whole
    cohort's, already counted in `units`. Any other name is one this experiment itself selected
    (`discovery.py`'s `metric_config.segments`), so its display text comes from there, and its
    units from `extra_segment_units`, which `analysis.segment_branch_units` counts the same way
    `units` counts the cohort, one level deeper per segment.
    """
    if name == discovery.ALL_ENROLLED:
        friendly_name = discovery.ALL_ENROLLED_NAME
        description = None
        branch_units = units
    else:
        display = experiment.segments.get(name)
        friendly_name = (display.friendly_name if display else None) or name
        description = display.description if display else None
        branch_units = extra_segment_units.get(name, {})
    return HighwindSegment(
        slug=name,
        friendly_name=friendly_name,
        description=description,
        branches=[
            HighwindSegmentBranch(branch=branch, units=branch_units.get(branch, 0))
            for branch in experiment.branches
        ],
    )


def build_metric(experiment, as_of, metric, results_by_cell, cells, segment_names):
    return HighwindMetricResult(
        slug=metric.name,
        friendly_name=metric.friendly_name or metric.name,
        description=metric.description,
        segments=[
            build_segment_result(experiment, as_of, metric, results_by_cell, cells, name)
            for name in segment_names
        ],
    )


def build_segment_result(experiment, as_of, metric, results_by_cell, cells, segment):
    windows = []
    for window in discovery.reported_windows(metric, experiment, as_of):
        comparisons = build_comparisons(
            experiment, as_of, metric, window, results_by_cell, cells, segment
        )
        branches = build_branches(experiment, metric, window, cells, comparisons, segment)
        windows.append(
            build_window_result(
                experiment, metric, window, branches, comparisons, cells, segment
            )
        )
    return HighwindSegmentResult(segment=segment, windows=windows)


def build_window_result(experiment, metric, window, branches, comparisons, cells, segment):
    winsorize = winsorize_cell(experiment, metric, window, cells, segment) or {}
    return HighwindWindowResult(
        window=schema_window(experiment, window),
        # Required by the schema; always False.
        is_summary=False,
        branches=branches,
        comparisons=comparisons,
        winsorize_mode=winsorize_mode_schema(winsorize.get("winsorize_mode")),
        post_winsorize_threshold=winsorize.get("post_winsorize_threshold"),
        pre_winsorize_threshold=winsorize.get("pre_winsorize_threshold"),
    )


def winsorize_cell(experiment, metric, window, cells, segment):
    """This (metric, window, segment)'s own sufficient-stats cell, for whichever branch has one.

    The mode and both thresholds are the same on every branch's cell for a window: they are
    derived once from the reference branch and applied to every arm (see
    `sql_generation.rollup_select`), so any one branch's cell for the segment carries the
    window's own answer. None when no branch has a cell yet, which is a window that has not
    matured for this experiment.
    """
    for branch in experiment.branches:
        cell = cells.get((metric.name, window.label, segment, branch))
        if cell is not None:
            return cell
    return None


def winsorize_mode_schema(mode):
    """Map one of the job's own winsorize_mode strings onto the blob schema's enum.

    None, for a cell with nothing to report (no branch has matured this window yet) or no
    `winsorize_mode` entry at all. Otherwise `mode` is a column read back from
    `highwind_sufficient_stats_v1`'s own cells, a closed set the job itself produces, so an
    unrecognised non-None value is a genuine inconsistency between the two rather than a thing a
    blob build should carry through silently.
    """
    if mode is None:
        return None
    try:
        return WINSORIZE_MODE_BY_JOB_VALUE[mode]
    except KeyError:
        raise ValueError(f"unknown winsorize mode {mode!r}") from None


def build_branches(experiment, metric, window, cells, comparisons, segment):
    means = branch_means(experiment, metric, window, cells, segment)
    return [
        HighwindBranchValue(
            branch=branch,
            n=cell_units(cells, metric, window, branch, segment),
            value=empty_interval() if errored(experiment, branch, comparisons) else means[branch],
            clipped_share=cells.get((metric.name, window.label, segment, branch), {}).get(
                "clipped_share"
            ),
        )
        for branch in experiment.branches
    ]


def branch_means(experiment, metric, window, cells, segment):
    """Each branch's own CUPED-adjusted point estimate, recentred by the pooled covariate so a
    branch with no real shift from the others displays close to its own raw value.

    A ratio's covariate is itself a ratio (`pre_sum_m / pre_sum_d`), so its pooled recentring term
    is the pooled ratio of those two sums rather than a single pooled mean; `branch_mean_ratio`
    reads it the same way `branch_mean` reads `pooled_pre_mean`.
    """
    reported = [
        cells[(metric.name, window.label, segment, branch)]
        for branch in experiment.branches
        if (metric.name, window.label, segment, branch) in cells
    ]
    is_ratio = isinstance(metric, Ratio)
    try:
        theta = gbstats_compute.window_theta(experiment, metric, window, cells, segment)
        if is_ratio:
            pre_d_total = sum(cell["pre_sum_d"] for cell in reported)
            pooled_pre = (
                0.0
                if gbstats_compute.near_zero(pre_d_total)
                else sum(cell["pre_sum_m"] for cell in reported) / pre_d_total
            )
        else:
            pooled_pre = sum(cell["pre_sum"] for cell in reported) / sum(
                cell["n"] for cell in reported
            )
    except Exception:
        return {branch: empty_interval() for branch in experiment.branches}
    return {
        branch: (
            branch_mean_ratio(
                cells.get((metric.name, window.label, segment, branch)), theta, pooled_pre
            )
            if is_ratio
            else branch_mean(
                cells.get((metric.name, window.label, segment, branch)), theta, pooled_pre
            )
        )
        for branch in experiment.branches
    }


def branch_mean(cell, theta, pooled_pre_mean):
    if cell is None or cell["n"] < gbstats_compute.MIN_UNITS:
        return empty_interval()
    try:
        mean = cell["sum"] / cell["n"] - theta * (cell["pre_sum"] / cell["n"] - pooled_pre_mean)
        halfwidth = gbstats_compute.mean_halfwidth(cell, theta)
    except Exception:
        return empty_interval()
    if not (math.isfinite(mean) and math.isfinite(halfwidth)):
        return empty_interval()
    return HighwindInterval(point=mean, lower=mean - halfwidth, upper=mean + halfwidth)


def branch_mean_ratio(cell, theta, pooled_pre_ratio):
    """`branch_mean`'s ratio counterpart: this branch's own CUPED-adjusted ratio, recentred by the
    pooled ratio of the covariate's numerator and denominator rather than a single pooled mean.

    `adjusted_ratio` falls back to a plain, unadjusted `RatioStatistic` when `theta` carries no
    adjustment to apply, which has no `mean_post`/`mean_pre` of its own to recentre: its `mean` is
    the unadjusted one already.
    """
    if cell is None or cell["n"] < gbstats_compute.MIN_UNITS:
        return empty_interval()
    try:
        statistic = gbstats_compute.adjusted_ratio(cell, theta)
        mean = (
            statistic.mean
            if isinstance(statistic, RatioStatistic)
            else statistic.mean_post - theta * (statistic.mean_pre - pooled_pre_ratio)
        )
        halfwidth = gbstats_compute.ratio_halfwidth(cell, theta)
    except Exception:
        return empty_interval()
    if not (math.isfinite(mean) and math.isfinite(halfwidth)):
        return empty_interval()
    return HighwindInterval(point=mean, lower=mean - halfwidth, upper=mean + halfwidth)


def empty_interval():
    return HighwindInterval(point=None, lower=None, upper=None)


def interval_of(values):
    return HighwindInterval(
        point=values.get("point"), lower=values.get("lower"), upper=values.get("upper")
    )


def errored(experiment, branch, comparisons):
    involved = [
        comparison
        for comparison in comparisons
        if branch in (comparison.branch, experiment.reference_branch)
    ]
    return all(comparison.state == HighwindCellState.ERROR for comparison in involved)


def cell_units(cells, metric, window, branch, segment):
    return cells.get((metric.name, window.label, segment, branch), {}).get("n", 0)


def build_comparisons(experiment, as_of, metric, window, results_by_cell, cells, segment):
    if not discovery.has_matured(experiment, window, as_of):
        return [
            HighwindComparison(
                branch=treatment,
                reference_branch=experiment.reference_branch,
                state=HighwindCellState.NOT_STARTED,
                direction=HighwindDirection.NEUTRAL,
                relative=empty_interval(),
                absolute=empty_interval(),
                n_reference=0,
                n_treatment=0,
                error=None,
            )
            for treatment in experiment.treatment_branches
        ]
    return [
        build_comparison(
            experiment,
            metric,
            window,
            treatment,
            results_by_cell.get((metric.name, window.label, segment, treatment)),
            cells,
            segment,
        )
        for treatment in experiment.treatment_branches
    ]


def build_comparison(experiment, metric, window, treatment, result, cells, segment):
    if result is None:
        return HighwindComparison(
            branch=treatment,
            reference_branch=experiment.reference_branch,
            state=HighwindCellState.ERROR,
            direction=HighwindDirection.NEUTRAL,
            relative=empty_interval(),
            absolute=empty_interval(),
            n_reference=None,
            n_treatment=None,
            error="no result was recorded for this cell",
        )
    state = HighwindCellState(result["state"])
    n_reference, n_treatment = result.get("n_reference"), result.get("n_treatment")
    if state == HighwindCellState.NOT_STARTED:
        state = HighwindCellState.INSUFFICIENT_DATA
        n_reference = cell_units(cells, metric, window, experiment.reference_branch, segment)
        n_treatment = cell_units(cells, metric, window, treatment, segment)
    return HighwindComparison(
        branch=treatment,
        reference_branch=experiment.reference_branch,
        state=state,
        direction=direction_of(state, result.get("point")),
        relative=interval_of(result),
        absolute=interval_of(result.get("absolute") or {}),
        n_reference=n_reference,
        n_treatment=n_treatment,
        error=result.get("error"),
    )


def direction_of(state, relative_shift):
    if state != HighwindCellState.CONFIDENT or relative_shift is None:
        return HighwindDirection.NEUTRAL
    if relative_shift > 0:
        return HighwindDirection.POSITIVE
    if relative_shift < 0:
        return HighwindDirection.NEGATIVE
    return HighwindDirection.NEUTRAL


def schema_window(experiment, window):
    return HighwindWindow(
        kind=HighwindWindowKind(window.kind),
        start_day=window.start,
        end_day=window.end,
        matures_on=discovery.matures_on(experiment, window),
    )


def build_error(experiment, problem):
    window = problem["window"]
    return HighwindError(
        timestamp=problem["timestamp"],
        log_level=HighwindLogLevel(problem["log_level"]),
        message=problem["message"],
        exception_type=problem["exception_type"],
        exception=problem["exception"],
        filename=problem["filename"],
        func_name=problem["func_name"],
        metric=problem["metric"],
        segment=problem["segment"],
        window=None if window is None else schema_window(experiment, window),
    )


def write_tables(client, as_of, app, results_by_slug, cells_by_slug, outputs):
    """Both BigQuery tables for the whole run, in one replace each.

    Once per run rather than once per experiment, and that is what makes a rerun safe. Every
    experiment's rows land in the same daily partition, so a per-experiment write can only append,
    and appending means a retried or backfilled run duplicates every row it already wrote. Airflow
    retries as a matter of course, so this would not be a rare case. Writing the run's rows together
    lets the replace below be scoped to this run once rather than once per experiment.

    Several apps' runs now share these tables, one per app per day, so the replace is scoped to
    this run's own `app` as well as its own date: see `replace_rows_for_app`.
    """
    ensure_table(client, outputs.results_table, RESULTS_SCHEMA)
    ensure_table(client, outputs.sufficient_stats_table, SUFFICIENT_STATS_SCHEMA)
    results_rows = [
        dict(
            table_columns(result),
            experiment_slug=slug,
            as_of_date=as_of.isoformat(),
            pipeline_version=PIPELINE_VERSION,
            app=app,
        )
        for slug, results in results_by_slug.items()
        for result in results
    ]
    stats_rows = [
        dict(
            stats,
            experiment_slug=slug,
            as_of_date=as_of.isoformat(),
            metric=metric,
            window=window,
            segment=segment,
            branch=branch,
            app=app,
        )
        for slug, cells in cells_by_slug.items()
        for (metric, window, segment, branch), stats in cells.items()
    ]
    replace_rows_for_app(client, outputs.results_table, RESULTS_SCHEMA, results_rows, as_of, app)
    replace_rows_for_app(
        client, outputs.sufficient_stats_table, SUFFICIENT_STATS_SCHEMA, stats_rows, as_of, app
    )
    return len(results_rows), len(stats_rows)


def table_columns(result):
    return {key: value for key, value in result.items() if key != "absolute"}


class RunLog(logging.Handler):
    """Collect the records a run logs, so the run can write them as one load job at the end.

    A handler rather than a collector passed down through the analysis, so that anything which logs
    is recorded without having been handed somewhere to record it. That matters for the failures
    this table exists for, which are caught in places that have no reason to know a table is being
    written.

    A record becomes a row on arrival rather than at the write, because it holds the live traceback
    of whatever raised and the write can come long after that frame is gone. Nothing flushes on a
    capacity, unlike the buffering handler this is otherwise shaped like: one run's records are one
    attempt, and a flush part way through would split that attempt across two loads with no way to
    tell it was ever one.

    The start time is taken here, once, rather than per record, because it identifies the attempt
    rather than the record. Every row this handler makes carries the same value.
    """

    def __init__(self, as_of, source=LOG_SOURCE):
        super().__init__(level=logging.INFO)
        self.as_of = as_of
        self.source = source
        self.run_started_at = datetime.datetime.now(datetime.timezone.utc)
        self.rows = []
        self.problems = []

    def emit(self, record):
        try:
            row = log_row(record, self.as_of, self.run_started_at, self.source)
            self.rows.append(row)
            if record.levelno >= logging.WARNING:
                self.problems.append(problem_of(record, row))
        # A handler that raises reports the fault at the site of the log rather than at the site of
        # the fault, so a record this cannot represent would read as a bug in whatever logged it.
        except Exception:
            self.handleError(record)

    def problems_for(self, slug):
        return [
            problem
            for problem in self.problems
            if problem["experiment_slug"] in (slug, None)
        ]


def problem_of(record, row):
    fields = vars(record)
    return dict(
        experiment_slug=row["experiment_slug"],
        timestamp=datetime.datetime.fromtimestamp(record.created, datetime.timezone.utc),
        log_level=(
            HighwindLogLevel.ERROR
            if record.levelno >= logging.ERROR
            else HighwindLogLevel.WARNING
        ),
        message=row["message"],
        exception_type=row["exception_type"],
        exception=row["exception"],
        filename=row["filename"],
        func_name=row["func_name"],
        metric=row["metric"],
        segment=fields.get("segment"),
        window=fields.get("window"),
    )


def log_row(record, as_of, run_started_at, source):
    """One log record as a row of the log table.

    What a record is about beyond its message, the experiment and the metric, arrives as logging's
    `extra` and so lands in the record's own namespace, which is where these are read from. Most
    records carry none of it, which is why each is optional rather than an argument.
    """
    fields = vars(record)
    exception_type, formatted = exception_columns(record.exc_info)
    return dict(
        as_of_date=as_of.isoformat(),
        run_started_at=run_started_at.isoformat(),
        experiment_slug=fields.get("experiment_slug"),
        timestamp=datetime.datetime.fromtimestamp(
            record.created, datetime.timezone.utc
        ).isoformat(),
        log_level=record.levelname,
        message=record.getMessage(),
        exception=formatted,
        exception_type=exception_type,
        filename=record.filename,
        func_name=record.funcName,
        source=source,
        metric=fields.get("metric"),
        statistic=fields.get("statistic"),
        # Declared and unfilled, so that implementing either is a value to write rather than a
        # column to add and a reader to change. See their descriptions in LOG_SCHEMA.
        analysis_basis=None,
        segment=None,
        analysis_period=None,
    )


def exception_columns(exc_info):
    """The exception a record carries, as its class name and its formatted traceback.

    The absent case is tested on the exception rather than on the tuple, because logging leaves a
    record's `exc_info` a tuple of Nones when it is asked to log an exception with nothing in
    flight, and that tuple is as truthy as a real one.
    """
    if not exc_info or exc_info[0] is None:
        return None, None
    return exc_info[0].__name__, "".join(traceback.format_exception(*exc_info))


def write_log_table(client, rows, outputs):
    """Append what the run logged to the log table.

    Appended rather than replacing the date's partition, which is the one place this job differs
    from the tables above. Those hold results, so a rerun's output supersedes the attempt it
    retried and replacing is what makes the rerun idempotent. This holds the account of what
    happened, and the attempt that failed is usually the reason a rerun exists at all, so replacing
    would delete the explanation on the way to producing the fix. Every attempt at a date is kept
    and `run_started_at` is what separates them.

    The cost of keeping them is that a date accumulates rows across attempts, so anything reading
    this table for the state of a date has to pick an attempt rather than assume there is one.
    """
    ensure_table(client, outputs.log_table, LOG_SCHEMA)
    append_rows(client, outputs.log_table, LOG_SCHEMA, rows)
    return len(rows)


def ensure_table(client, table, schema):
    """Create `table` if it is not there yet, and widen its live schema to match `schema` if it
    already exists with fewer columns.

    The job declares its own destinations because nothing else does. Declaring the schema here
    rather than inferring it also means a column's type and description are properties of the
    code that fills them. The widening step matters because `create_table(..., exists_ok=True)` is
    a no-op against a table that already exists, so a live table otherwise keeps whatever columns
    its first `CREATE TABLE` declared; `replace_rows_for_app`'s merge statement is plain DML,
    which BigQuery never widens the way a load job's `ALLOW_FIELD_ADDITION` does, so a column this
    job has since added (such as `app`) has to be added here before that statement can reference
    it.
    """
    definition = bigquery.Table(table, schema=schema)
    definition.time_partitioning = bigquery.TimePartitioning(field=PARTITION_FIELD)
    definition.clustering_fields = CLUSTERING_FIELDS
    client.create_table(definition, exists_ok=True)
    widen_table_schema(client, table, schema)


def widen_table_schema(client, table, schema):
    """Add to `table` whichever of `schema`'s fields it does not already have.

    Only ever adds fields, and only ever nullable ones (every field this job has added has been
    nullable): narrowing or retyping a live column would mean deciding what happens to the data
    already in it, which this job has never needed to do.

    `update_table` sends the `Table` object's own etag as a precondition, so two runs widening the
    same table at once can have one lose with `Conflict` or `PreconditionFailed`: a benign race,
    since both were trying to add the same fields. The loser re-reads the table and succeeds
    quietly if every field it wanted is there now (the winner added them), and only re-raises if
    one is still missing, which means the conflict was about something else.
    """
    live = client.get_table(table)
    present = {field.name for field in live.schema}
    missing = [field for field in schema if field.name not in present]
    if not missing:
        return
    live.schema = list(live.schema) + missing
    try:
        client.update_table(live, ["schema"])
    except (Conflict, PreconditionFailed):
        refreshed_present = {field.name for field in client.get_table(table).schema}
        if any(field.name not in refreshed_present for field in missing):
            raise


def append_rows(client, table, schema, rows):
    """Add `rows` to `table`, leaving what is already there alone.

    No partition decorator on the target: the rows carry their own `as_of_date` and BigQuery files
    each one into the partition that column names, where a decorator would instead assert that
    every row belongs to one date.

    The schema is passed explicitly and inference switched off for the same reason as below, and
    with an added one: an appending load that inferred its schema would reconcile it against the
    live table on every run, so a column absent from one attempt's records is a schema change
    rather than an empty column.
    """
    if not rows:
        return
    config = bigquery.LoadJobConfig(
        write_disposition=bigquery.WriteDisposition.WRITE_APPEND,
        autodetect=False,
        schema=schema,
    )
    client.load_table_from_json(rows, table, job_config=config).result()


def replace_rows_for_app(client, table, schema, rows, as_of, app):
    """Replace this run's own (`as_of`, `app`) rows in `table`, and no other run's.

    Several apps now write the same daily partition, each on its own schedule, so a run can no
    longer safely replace the whole partition the way a single-app `WRITE_TRUNCATE` load once did:
    whichever app's run finished last would delete every other app's rows for the date along with
    its own. This loads the run's rows into a scratch staging table, then runs one standalone
    `MERGE` statement (`run_replace_merge`) that deletes and reinserts only this (`as_of`,
    `app`)'s own rows.

    A standalone mutating DML statement rather than a multi-statement `BEGIN`/`COMMIT`
    transaction, deliberately: BigQuery allows only one live multi-statement transaction against a
    table at a time and aborts a second one outright rather than queuing it, which three apps
    finishing their runs close together would trigger routinely. A standalone statement queues
    instead (up to 20 deep per table), and `MERGE` is already atomic on its own, so this still
    happens or doesn't happen as a whole.

    A run with no rows leaves `table` untouched rather than emptying it, the same guarantee the
    old partition replace made: a day can be simply too young to have matured any window.
    """
    if not rows:
        return
    staging = staging_table_name(table, as_of)
    load_staging_table(client, staging, schema, rows)
    try:
        run_replace_merge(client, table, schema, staging, as_of, app)
    finally:
        client.delete_table(staging, not_found_ok=True)


def staging_table_name(table, as_of):
    """Name one run's own staging table for `table`, uniquely to the run.

    Two runs of one date can overlap (a different app, or a retry), and each materializes its own
    staging table rather than sharing one, so a unique name per call is what keeps them from
    truncating each other out from under the statement about to read one of them. Same uniqueness
    scheme as `sql_running.cohort_table_name` (a per-call random suffix), though the dataset it
    names the table in comes from `table` itself rather than a fixed constant, so it always lands
    beside whichever table it is staging for.
    """
    dataset = table.rsplit(".", 1)[0]
    date_part = as_of.isoformat().replace("-", "_")
    return f"{dataset}.highwind_staging_{date_part}_{uuid.uuid4().hex[:8]}"


def load_staging_table(client, staging, schema, rows):
    """Create a fresh staging table under a short expiry, then load `rows` into it.

    The expiry is set on the table definition itself, before the load runs, rather than added
    afterwards: a pod killed any time after this point, mid-load or between the load finishing and
    the caller's own drop, still leaves a table that expires in a day rather than one with no
    expiry at all.
    """
    definition = bigquery.Table(staging, schema=schema)
    definition.expires = datetime.datetime.now(datetime.timezone.utc) + STAGING_TABLE_LIFETIME
    client.create_table(definition)
    config = bigquery.LoadJobConfig(
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        autodetect=False,
        schema=schema,
    )
    client.load_table_from_json(rows, staging, job_config=config).result()


def run_replace_merge(client, table, schema, staging, as_of, app):
    """Insert `staging`'s rows into `table` and delete this run's own (`as_of`, `app`) rows that
    aren't among them, in one standalone `MERGE` statement.

    `ON FALSE` as the merge condition means every `staging` row counts as `NOT MATCHED` (so each
    is inserted) and every `table` row counts as `NOT MATCHED BY SOURCE` (so the `WHEN NOT MATCHED
    BY SOURCE` clause's own condition alone decides what gets deleted); BigQuery's own docs name
    this the way to express an atomic delete-plus-insert in `MERGE`. Columns are named rather than
    selected by position, because a column BigQuery added to the live table by appending it
    (`widen_table_schema`) is not necessarily in the same position as the one the code declares.

    The delete's condition carries the partition column (`T.as_of_date = @as_of_date`) directly in
    the `WHEN NOT MATCHED BY SOURCE` clause alongside the app predicate, which BigQuery's docs on
    updating partitioned tables confirm is what lets it prune to one partition instead of scanning
    the whole table: pruning needs both the constant-false merge condition and the partition filter
    living in the `WHEN` clause itself, not just anywhere in the statement.
    """
    columns = ", ".join(f"`{field.name}`" for field in schema)
    values = ", ".join(f"S.`{field.name}`" for field in schema)
    sql = (
        f"MERGE `{table}` T\n"
        f"USING `{staging}` S\n"
        "ON FALSE\n"
        f"WHEN NOT MATCHED THEN INSERT ({columns}) VALUES ({values})\n"
        "WHEN NOT MATCHED BY SOURCE AND T.as_of_date = @as_of_date "
        f"AND {delete_predicate(app)} THEN DELETE"
    )
    job_config = bigquery.QueryJobConfig(
        query_parameters=[
            bigquery.ScalarQueryParameter("as_of_date", "DATE", as_of),
            bigquery.ScalarQueryParameter("app", "STRING", app),
        ]
    )
    client.query(sql, job_config=job_config).result()


def delete_predicate(app):
    """The app half of `run_replace_merge`'s delete condition, against the `T` alias.

    Every row written before this job tagged rows with their own app is firefox_desktop's,
    written with `app` left NULL, so firefox_desktop's own delete must also catch those untagged
    rows or they would survive every rerun; any other app's rows have always carried their own
    tag.
    """
    if app == discovery.DEFAULT_APP_NAME:
        return "(T.app = @app OR T.app IS NULL)"
    return "T.app = @app"


def blob_name(slug):
    """The object name one experiment's results are written under.

    Underscores rather than the hyphens a slug carries, matching the naming of the other artifacts
    this bucket holds. The name is otherwise the slug itself, since it is the key the ingest looks
    an experiment up by.
    """
    return f"{slug.replace('-', '_')}.json"


def blob_for(storage, slug, blob_prefix):
    """Resolve one experiment's blob from a gs:// prefix, with or without a path component."""
    bucket_name, _, prefix = blob_prefix.removeprefix("gs://").partition("/")
    name = blob_name(slug)
    key = f"{prefix}/{name}" if prefix else name
    return storage.bucket(bucket_name).blob(key)


def state_counts(results):
    """How many cells landed in each state, which is the operational-health signal per run."""
    counts = {}
    for result in results:
        counts[result["state"]] = counts.get(result["state"], 0) + 1
    return counts
