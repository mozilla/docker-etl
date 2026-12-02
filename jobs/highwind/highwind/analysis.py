"""The Highwind daily analysis, top down.

Reading order is this file, then the modules it calls into:

    discovery.py        which experiments, and which windows each metric gets
    units.py            the unit each experiment is analysed at
    metrics.py          SECTION 1: metric definitions
    segments.py         SECTION 1B: segment definitions
    sql_generation.py   SECTION 2: SQL generation
    sql_running.py      SECTION 3: SQL running
    gbstats_compute.py  SECTION 4: gbstats compute
    output_writing.py   SECTION 5: output writing

The entry point is main.py, which parses the arguments Airflow passes and calls `run_daily_job`
here.

The job analyses one app's experiments per run, chosen by `--app` (default `firefox_desktop`), and
recomputes every result on each run. Each experiment's metrics are the list the Experimenter mirror
resolves for it (`discovery.py`), computed from their metric-hub `nimbus/` definitions
(`metrics.py`). Every experiment also gets its own selected shared segments the same way
(`segments.py`), broken down alongside `all_enrolled`, which every experiment gets regardless of
what else resolved.
"""

import contextlib
import logging
from concurrent.futures import ThreadPoolExecutor, as_completed

from google.cloud import storage  # type: ignore
from google.cloud import bigquery

from . import discovery, gbstats_compute, segments
from . import output_writing, sql_generation, sql_running
from .metrics import (
    build_aggregation_plan,
    load_metric_hub,
    metrics_for_experiment,
    ratios_for_experiment,
    split_resolved_metrics,
    split_resolved_ratios,
)

logger = logging.getLogger(__name__)

# The logger a run's log table collects from: this package's rather than the root logger, so the
# table holds what this job said and not what the clients it calls said.
PACKAGE_LOGGER = __name__.partition(".")[0]

# The covariate window: days before a unit's enrollment used to predict its post-enrollment value.
# Fixed rather than matched to each window's length, so one pre-period serves every window of a
# metric.
COVARIATE_DAYS = 28

# The project the queries run and bill in. Every table they read is named by its own project, so
# this selects who pays rather than what is read, and this job's consumption is attributable to the
# project that owns its results.
DEFAULT_BILLING_PROJECT = "moz-fx-data-experiments"


def run_daily_job(
    as_of,
    app=discovery.DEFAULT_APP_NAME,
    only_slugs=None,
    limit=None,
    validate_only=False,
    workers=8,
    sample_percent=None,
    outputs=None,
    billing_project=DEFAULT_BILLING_PROJECT,
):
    """Analyse every discoverable experiment for one app, for one run date.

    The expensive part is a handful of queries for the whole run rather than a handful per
    experiment: one cohort scan, then one per source per analysis unit, each grouped by slug. Every
    experiment's date range overlaps almost every other's, so a per-experiment scan would read the
    same calendar day once per experiment covering it.

    The cost of sharing them is failure isolation on the query step: a source query that fails fails
    every experiment rather than one. That is a fair description of reality, since a broken source
    query IS broken for everyone, and it is the case `systemic_failure` exists to catch. Isolation
    still holds for the per-experiment statistics below, which is where experiment-specific faults
    arise.

    The whole run happens inside its log, which is written whether or not the run reaches the end of
    this function. A run that dies partway is the one its log is worth most for, and under Airflow
    the only other account of it is a stdout nobody queries.
    """
    outputs = outputs or output_writing.Outputs()
    write_tables = writes_tables(validate_only, only_slugs, limit, sample_percent, outputs)
    write_blobs = writes_blobs(validate_only, sample_percent, outputs)
    client = bigquery.Client(project=billing_project)
    storage_client = storage.Client()
    with collecting_run_log(as_of, client, outputs, write_tables) as run_log:
        experiments, skipped = discovery.discover(
            client, as_of, app=app, limit=limit, only_slugs=only_slugs
        )
        report_selection(experiments, skipped, as_of, app)
        if write_blobs:
            publish_refusals(storage_client, as_of, skipped, run_log, outputs, workers)
        if not experiments:
            return []

        configs = load_metric_hub()
        (
            metrics_by_slug, ratios_by_slug, resolved_metrics, resolved_ratios, sources,
        ) = resolve_run_metrics(experiments, configs, app)
        segment_names_by_slug, resolved_segments, segment_sources = resolve_run_segments(
            experiments, configs, app
        )
        windows_by_slug = {
            experiment.slug: run_windows(
                experiment,
                as_of,
                (*metrics_by_slug[experiment.slug], *ratios_by_slug[experiment.slug]),
            )
            for experiment in experiments
        }
        run = sql_generation.Run(
            experiments,
            windows_by_slug,
            as_of,
            COVARIATE_DAYS,
            segments_by_slug=segment_names_by_slug,
            sample_percent=sample_percent,
        )

        (
            cells_by_slug, units_by_slug, extra_segment_units_by_slug, segment_names_by_slug,
            timings, failure, source_failures,
        ) = gather_sufficient_statistics(
            client, run, resolved_metrics, sources, resolved_segments, segment_sources,
            segment_names_by_slug, as_of, validate_only, resolved_ratios,
        )

        # No lock: `as_completed` yields in this thread, so the accumulation below is
        # single-threaded.
        summaries, results_by_slug, done = [], {}, 0
        with ThreadPoolExecutor(max_workers=workers) as pool:
            futures = [
                pool.submit(
                    analyze_experiment,
                    experiment,
                    windows_by_slug[experiment.slug],
                    metrics_by_slug[experiment.slug],
                    cells_by_slug.get(experiment.slug, {}),
                    failure,
                    experiment_segment_names(experiment, segment_names_by_slug),
                    segment_failures_for_experiment(
                        experiment, segment_names_by_slug, resolved_segments, source_failures
                    ),
                    ratios_by_slug[experiment.slug],
                )
                for experiment in experiments
            ]
            for future in as_completed(futures):
                summary, results = future.result()
                summaries.append(summary)
                results_by_slug[summary["slug"]] = results
                done += 1
                report_progress(summary, done, len(experiments))

        if is_partial_run(only_slugs, limit, sample_percent):
            # A partial run is not the day's complete output, and the write replaces the whole
            # partition, so letting it through would overwrite the full run's rows. A filter drops
            # experiments the partition should still hold; a sample keeps every experiment but
            # computes each from a fraction of its cohort, which is the more dangerous of the two
            # because the rows it writes look complete.
            blobs = "blobs written" if write_blobs else "blobs skipped"
            logger.info(
                f"partial run ({len(experiments)} experiments): {blobs}, tables skipped "
                f"so the {as_of} partition keeps the full run's rows"
            )
        elif outputs.local_blob_dir:
            # Blobs went to a directory, so there is nowhere for the tables to be part of the same
            # output. Writing them would put a local run's numbers in the production partition.
            logger.info(
                f"local run: blobs written to {outputs.local_blob_dir}, tables skipped"
            )
        elif write_tables:
            # After the loop, not inside it. Every experiment's rows share one daily partition, so a
            # per-experiment write could only append, and appending makes a retried run double its
            # own output. Writing the run together lets the load replace the partition instead.
            written = output_writing.write_tables(
                client, as_of, results_by_slug, cells_by_slug, outputs
            )
            logger.info(
                f"wrote {written[0]:,} statistics rows and {written[1]:,} "
                f"sufficient-statistics rows for {as_of}"
            )
        report_run(summaries, timings)
        if not validate_only:
            report_anomalies(summaries)
        # Logged as well as returned, because the exit code it produces is not a thing anyone can
        # query afterwards for the reason the run ended.
        if systemic_failure(summaries):
            logger.error("no experiment produced a result: the run failed as a whole")
        if write_blobs:
            publish_analyses(
                storage_client,
                as_of,
                experiments,
                metrics_by_slug,
                results_by_slug,
                cells_by_slug,
                units_by_slug,
                extra_segment_units_by_slug,
                segment_names_by_slug,
                run_log,
                outputs,
                workers,
                ratios_by_slug,
            )
        return summaries


def experiment_segment_names(experiment, segment_names_by_slug):
    """One experiment's full segment set, `all_enrolled` first, for gbstats and the analysis
    results alike."""
    return (discovery.ALL_ENROLLED, *segment_names_by_slug.get(experiment.slug, ()))


def publish_analyses(
    storage_client,
    as_of,
    experiments,
    metrics_by_slug,
    results_by_slug,
    cells_by_slug,
    units_by_slug,
    extra_segment_units_by_slug,
    segment_names_by_slug,
    run_log,
    outputs,
    workers,
    ratios_by_slug=None,
):
    """`ratios_by_slug` defaults to none resolved, which is every run until a parser with
    `AggregationPlan.ratios` is installed; a resolved ratio is published as one more entry in its
    experiment's `metrics` list, alongside its ordinary metrics (see `HighwindMetricResult`, which
    carries nothing ratio-specific)."""
    ratios_by_slug = ratios_by_slug or {}
    with ThreadPoolExecutor(max_workers=workers) as pool:
        for experiment in experiments:
            pool.submit(
                publish_blob,
                storage_client,
                experiment,
                outputs,
                output_writing.build_analysis,
                experiment,
                as_of,
                (
                    *metrics_by_slug[experiment.slug],
                    *ratios_by_slug.get(experiment.slug, ()),
                ),
                results_by_slug.get(experiment.slug, []),
                cells_by_slug.get(experiment.slug, {}),
                units_by_slug.get(experiment.slug, {}),
                extra_segment_units_by_slug.get(experiment.slug, {}),
                experiment_segment_names(experiment, segment_names_by_slug),
                run_log.problems_for(experiment.slug),
            )


def publish_refusals(storage_client, as_of, skipped, run_log, outputs, workers):
    with ThreadPoolExecutor(max_workers=workers) as pool:
        for _, _, experiment in skipped:
            if experiment is not None:
                pool.submit(
                    publish_blob,
                    storage_client,
                    experiment,
                    outputs,
                    output_writing.build_refusal,
                    experiment,
                    as_of,
                    run_log.problems_for(experiment.slug),
                )


def publish_blob(storage_client, experiment, outputs, build, *arguments):
    try:
        output_writing.write_blob(storage_client, build(*arguments), outputs)
    except Exception:
        logger.exception(
            f"could not write {experiment.slug}'s blob",
            extra={"experiment_slug": experiment.slug},
        )


@contextlib.contextmanager
def collecting_run_log(as_of, client, outputs, write_tables):
    """Collect everything the block logs, and write it whether or not the block finishes.

    A context manager rather than a `try` in the caller, so that the behaviour this table exists
    for, a run that died recording why, is a property of something exercisable without a run. A run
    that fails before logging anything of its own, a crash inside discovery for instance, would
    otherwise leave the table with no row at all for the date: the `except` below logs the failure
    itself, so the buffer `finally` flushes always has at least that one row, and re-raises so the
    process still exits non-zero.
    """
    run_log = start_run_log(as_of)
    try:
        yield run_log
    except Exception:
        logger.exception("the run failed and did not finish")
        raise
    finally:
        finish_run_log(run_log, client, outputs, write_tables)


def start_run_log(as_of):
    """Attach a handler collecting this run's log records, and return it.

    The level is set here rather than inherited from whatever configured stdout, because what the
    log table holds should not depend on how loud the terminal was asked to be.
    """
    package_logger = logging.getLogger(PACKAGE_LOGGER)
    package_logger.setLevel(logging.INFO)
    run_log = output_writing.RunLog(as_of)
    package_logger.addHandler(run_log)
    return run_log


def finish_run_log(run_log, client, outputs, write_tables):
    """Write the run's log, and detach it whether or not that write happens.

    Detached before the write rather than after it, so that a write which fails and says so does
    not append its own complaint to the records it is failing to write.
    """
    logging.getLogger(PACKAGE_LOGGER).removeHandler(run_log)
    if not write_tables:
        return 0
    try:
        return output_writing.write_log_table(client, run_log.rows, outputs)
    # Raising would replace whatever ended the run with a failure to record it, which is the one
    # error worth less than the error it would hide.
    except Exception:
        logger.exception(f"could not write the run log to {outputs.log_table}")
        return 0


def writes_tables(validate_only, only_slugs, limit, sample_percent, outputs):
    """Whether this run may write the tables, its log among them.

    One rule for all three, rather than a rule of the log's own. A partial run's rows do not belong
    in a partition the full run's rows belong in, a local run has nowhere for the tables to be part
    of the same output, and a validation run executes nothing to have results of; in each case a log
    describing that run does not belong in the day's partition either, since it would replace the
    log of the run whose rows are there.
    """
    if validate_only or outputs.local_blob_dir:
        return False
    return not is_partial_run(only_slugs, limit, sample_percent)


def is_partial_run(only_slugs, limit, sample_percent):
    """Whether this run covers less than the whole day, and so must not replace the partition.

    Three ways to be partial, and the sample is the one worth naming: a filter drops experiments the
    partition should still hold, which is visibly incomplete, while a sample keeps every experiment
    and computes each from a fraction of its cohort, so the rows it writes look complete and are
    not.
    """
    return bool(only_slugs or limit or sample_percent)


def writes_blobs(validate_only, sample_percent, outputs):
    """Whether this run may write the per-experiment blobs Experimenter reads.

    A blob is named by its experiment alone, so writing one replaces that experiment's published
    answer. A filtered run's experiments are each computed from their whole cohort, so its blobs
    are correct for the experiments it covered and are written. A sampled run's are not: every one
    of its numbers comes from a fraction of a cohort, and the name it would be published under
    carries no sign of that, so a sampled run publishes nothing. Directed at a local directory a
    sample is inspectable rather than published, which is how its output is read.
    """
    if validate_only:
        return False
    return sample_percent is None or outputs.local_blob_dir is not None


def resolve_run_metrics(experiments, configs, app=discovery.DEFAULT_APP_NAME):
    """Resolve the whole run's metrics and ratios from metric-hub, once, from every experiment's
    own names.

    Returns each experiment's own metric list and own ratio list (for `run_windows`, the
    statistics and the analysis results), the resolved metrics and ratios by name (for
    `sql_generation.build_queries`, which scopes them to each analysis unit's own experiments and
    groups them by source there), and the plan's source definitions (for the SQL itself). A name
    that does not resolve, whether metric-hub has no `nimbus/` definition for it, its windows are
    not ones Highwind can express, or (for a ratio) its numerator and denominator read different
    sources or declare different windows, is reported against every experiment that asked for it
    rather than failing the run or that experiment.
    """
    requested = {name for experiment in experiments for name in experiment.metric_names}
    plan = build_aggregation_plan(configs, requested, app)
    resolved_metrics, unresolved_metrics = split_resolved_metrics(plan)
    resolved_ratios, unresolved_ratios = split_resolved_ratios(
        plan, resolved_metrics, unresolved_metrics
    )
    ratio_names = {*resolved_ratios, *unresolved_ratios}
    metrics_by_slug, ratios_by_slug = {}, {}
    for experiment in experiments:
        exp_metrics, metric_problems = metrics_for_experiment(
            experiment, resolved_metrics, unresolved_metrics, ratio_names
        )
        exp_ratios, ratio_problems = ratios_for_experiment(
            experiment, resolved_ratios, unresolved_ratios
        )
        metrics_by_slug[experiment.slug] = exp_metrics
        ratios_by_slug[experiment.slug] = exp_ratios
        for problem in (*metric_problems, *ratio_problems):
            logger.warning(
                f"{experiment.slug}: metric {problem.name!r} not computed: {problem.reason}",
                extra={"experiment_slug": experiment.slug, "metric": problem.name},
            )
    return metrics_by_slug, ratios_by_slug, resolved_metrics, resolved_ratios, plan.sources


def resolve_run_segments(experiments, configs, app=discovery.DEFAULT_APP_NAME):
    """Resolve the whole run's segments from metric-hub, once, from every experiment's own names.

    Mirrors `resolve_run_metrics`. Returns each experiment's own resolved segment NAMES (never
    `all_enrolled`, which every experiment gets regardless of what resolved here), the resolved
    segments by name, and the resolved segment sources. A name that does not resolve, because it
    is an inline-only segment metric-hub has no `nimbus/` definition for, is reported against
    every experiment that selected it rather than failing the run or that experiment.
    """
    requested = {name for experiment in experiments for name in experiment.segment_names}
    sources, resolved_segments, unresolved_segments = segments.build_segment_plan(
        configs, requested, app
    )
    segment_names_by_slug = {}
    for experiment in experiments:
        exp_segments, problems = segments.segments_for_experiment(
            experiment, resolved_segments, unresolved_segments
        )
        segment_names_by_slug[experiment.slug] = tuple(
            sorted(segment.name for segment in exp_segments)
        )
        for problem in problems:
            logger.warning(
                f"{experiment.slug}: segment {problem.name!r} not computed: {problem.reason}",
                extra={"experiment_slug": experiment.slug, "segment": problem.name},
            )
    return segment_names_by_slug, resolved_segments, sources


def gather_sufficient_statistics(
    client, run, resolved_metrics, sources, resolved_segments, segment_sources,
    segment_names_by_slug, as_of, validate_only, resolved_ratios=None,
):
    """Run the shared scan: cohort once, each resolved segment source's own flags once, then one
    query per (source, unit) pair with something to compute, split by slug.

    Returns the cells keyed by slug, each experiment's segment units, `segment_names_by_slug`
    unchanged (a segment whose source failed still carries its name; its own failure shows on its
    cells instead, via the last item), the timings, whatever made the whole shared scan fail
    (`None` on a normal run, recorded as an error grid on every experiment), and the segment
    sources that failed to materialize, by (source, analysis unit). `resolved_ratios` defaults to
    none resolved, which is every run until a parser with `AggregationPlan.ratios` is installed.
    """
    resolved_ratios = resolved_ratios or {}
    if not run.experiments:
        return {}, {}, {}, segment_names_by_slug, [], None, {}
    try:
        cohort_table, cohort_timing = sql_running.materialize_cohort(
            client, sql_generation.cohort_query(run), as_of, validate_only
        )
        unit_segments_table, unit_segments_timings, source_failures = unit_segments_table_or_none(
            client, run, resolved_segments, segment_sources, cohort_table, as_of, validate_only
        )
        queries = sql_generation.build_queries(
            run, resolved_metrics, resolved_ratios, sources, cohort_table, unit_segments_table
        )
        cells_by_slug, timings = sql_running.run_queries(
            client, queries, validate_only=validate_only
        )
        units_by_slug = branch_units(client, cohort_table)
        extra_segment_units_by_slug = segment_branch_units(
            client, cohort_table, unit_segments_table
        )
        all_timings = [cohort_timing, *unit_segments_timings, *timings]
        return (
            cells_by_slug, units_by_slug, extra_segment_units_by_slug,
            segment_names_by_slug, all_timings, None, source_failures,
        )
    # Recorded against every experiment rather than raised, so a source failure becomes an error
    # grid instead of an exception that ends the run having written nothing.
    except Exception as error:
        # Logged once here rather than once per experiment: every experiment's grid records it, and
        # the reason it happened is a property of the run.
        logger.exception("the shared scan failed, so every experiment records an error grid")
        return {}, {}, {}, segment_names_by_slug, [], error, {}


def unit_segments_table_or_none(
    client, run, resolved_segments, segment_sources, cohort_table, as_of, validate_only
):
    """Materialize the run's resolved segment memberships, one segment source's own query at a
    time, and report which ones failed.

    Each source runs as its own BigQuery job (`sql_running.materialize_unit_segments`), so a broken
    `select_expression` in one source costs only the segments it defines: every other source's
    segments, and `all_enrolled`, are unaffected. Returns the table holding whichever sources
    succeeded (`None` if none did), the timings, and the failed sources by (source, analysis
    unit), which `segment_failures_for_experiment` turns into each experiment's own per-segment
    errors.
    """
    enrollment_bounds_by_slug = cohort_enrollment_bounds_by_slug(client, run, cohort_table)
    queries = sql_generation.segment_source_queries(
        run, resolved_segments, segment_sources, cohort_table, enrollment_bounds_by_slug
    )
    table, timings, failures = sql_running.materialize_unit_segments(
        client, queries, as_of, validate_only
    )
    for (source, unit_kind), error in failures.items():
        logger.error(
            f"segment source {source!r} for {unit_kind} failed, so its segments record an "
            f"error instead of a membership: {error}",
            exc_info=error,
        )
    return table, timings, failures


def cohort_enrollment_bounds_by_slug(client, run, cohort_table):
    """Each segment-selecting slug's own earliest and latest enrollment date, read off the
    materialized cohort.

    Caught on its own, like `branch_units`: a broken bounds query must not cost every segment its
    membership. `None` when there is nothing to read it from (nothing selects a segment, or the
    cohort was never materialized, which is always true under `--validate-sql`); either way,
    `sql_generation.segment_source_query` falls back to each experiment's own declared start/end
    date instead.
    """
    slugs = {
        experiment.slug
        for experiment in run.experiments
        if run.segments_by_slug.get(experiment.slug)
    }
    if cohort_table is None or not slugs:
        return None
    try:
        sql = sql_generation.cohort_enrollment_bounds_query(cohort_table, slugs)
        return sql_running.cohort_enrollment_bounds(client, sql)
    except Exception:
        logger.exception(
            "the cohort enrollment bounds query failed, so segment sources fall back to each "
            "experiment's declared start/end date"
        )
        return None


def segment_failures_for_experiment(
    experiment, segment_names_by_slug, resolved_segments, source_failures
):
    """This experiment's own selected segments whose data source failed to materialize, mapped to
    that failure.

    `source_failures` is keyed by (source, analysis unit), so a segment whose source failed at a
    different unit than this experiment's own is not included here.
    """
    return {
        name: source_failures[(resolved_segments[name].source, experiment.unit.kind)]
        for name in segment_names_by_slug.get(experiment.slug, ())
        if (resolved_segments[name].source, experiment.unit.kind) in source_failures
    }


def branch_units(client, cohort_table):
    """Count the units each branch enrolled, or none at all if the count fails.

    Caught on its own rather than by the shared scan's handler. The counts are display-only
    metadata, so their failure must not cost every experiment the statistics already computed.
    """
    if cohort_table is None:
        return {}
    try:
        return sql_running.count_branch_units(
            client, sql_generation.branch_units_query(cohort_table)
        )
    except Exception:
        logger.exception(
            "the branch unit count failed, so branch units are reported as zero for this run"
        )
        return {}


def segment_branch_units(client, cohort_table, unit_segments_table):
    """Count the units each branch has in each resolved, non-`all_enrolled` segment.

    Mirrors `branch_units`: caught on its own, since these counts are the same kind of
    display-only metadata, just one level deeper (per segment rather than the whole cohort). `None`
    whenever no segment resolved this run.
    """
    if cohort_table is None or unit_segments_table is None:
        return {}
    try:
        return sql_running.count_segment_branch_units(
            client, sql_generation.segment_units_query(cohort_table, unit_segments_table)
        )
    except Exception:
        logger.exception(
            "the segment unit count failed, so extra segments report zero units for this run"
        )
        return {}


def report_progress(summary, done, total):
    """One line per finished experiment.

    Flags on the summary's error as well as on error cells. An experiment that failed before
    producing any cells has an error but no error cells, so keying only on cell states reports the
    worst case as `ok`.
    """
    flag = "ERROR" if (summary["states"].get("error") or summary["error"]) else "ok   "
    reason = f"  {summary['error']}" if summary["error"] else ""
    # Progress rather than a failure, at whatever the outcome, so that a query for this run's
    # failures returns them and not a line per experiment analysed. The failures themselves are
    # logged where they are caught, with the traceback this line has no room for.
    logger.info(
        f"[{done:3d}/{total}] {flag} {summary['slug'][:52]:52s} "
        f"{summary['cells']:5d} cells{reason}",
        extra={"experiment_slug": summary["slug"]},
    )


def analyze_experiment(
    experiment, windows, metrics, cells, shared_failure,
    segment_names=(discovery.ALL_ENROLLED,), segment_failures=None, ratios=(),
):
    """One experiment's statistics, from cells the shared scan already produced.

    Wrapped so a failure is recorded against this experiment's cells and the loop continues. The
    unit of isolation is the experiment because that is the unit a user reads: one experiment whose
    statistics blow up should not cost the others their results. `metrics` and `ratios` are this
    experiment's own resolved lists, not the run's full sets: two experiments can ask for different
    metrics. `ratios` defaults to none, which is every experiment until a parser with
    `AggregationPlan.ratios` is installed. `segment_names` is this experiment's own full segment
    set, `all_enrolled` first, the same way. `segment_failures` maps one of those names to the error
    its own data source hit, so that segment's cells record it instead of reading as `not_started`.
    """
    try:
        if shared_failure is not None:
            return failed_summary(
                experiment, windows, (*metrics, *ratios), segment_names, shared_failure
            )
        if not windows:
            # Younger than the shortest window, so no unit has completed one and there is nothing
            # to compute. Its cells are all `not_started` by construction.
            return experiment_summary(experiment, []), []
        results = gbstats_compute.compute_statistics(
            experiment, (*metrics, *ratios), windows, cells, segments=segment_names,
            segment_failures=segment_failures,
        )
        return experiment_summary(experiment, results), results
    # The whole point is to record it, not to raise.
    except Exception as error:
        # An experiment that failed here may produce no row at all, and a row is the only thing the
        # results table can carry an error on, so this is the one place the failure is recorded.
        logger.exception(
            f"{experiment.slug} failed", extra={"experiment_slug": experiment.slug}
        )
        try:
            return failed_summary(
                experiment, windows, (*metrics, *ratios), segment_names, error
            )
        except Exception as while_recording:
            # A failure while recording a failure must not propagate: it would come back out of
            # future.result() and cost every other experiment its results, which is exactly the
            # isolation this design claims to have.
            logger.exception(
                f"{experiment.slug} failed while recording a failure",
                extra={"experiment_slug": experiment.slug},
            )
            return (
                experiment_summary(
                    experiment,
                    [],
                    error=f"{error} (recording it also failed: {while_recording})",
                ),
                [],
            )


def failed_summary(experiment, windows, metrics, segment_names, error):
    """Record a query-level failure across every cell this experiment expected to produce.

    Without this the error rate cannot see an outage: an experiment that produced nothing would
    write no rows and so contribute nothing to the denominator, making total failure look like
    perfect health. `metrics` already carries both the experiment's metrics and its ratios, combined
    by the caller (`analyze_experiment`).
    """
    results = gbstats_compute.compute_statistics(
        experiment, metrics, windows, cells={}, failure=error, segments=segment_names
    )
    return experiment_summary(experiment, results, error=error), results


def run_windows(experiment, as_of, metrics):
    """List every distinct window any of the experiment's own metrics declares.

    `metrics` is that experiment's own resolved list. Only windows that end within the
    experiment's tenure as of `as_of` are listed, because no unit can have completed a later
    window.
    """
    tenure = experiment.tenure_days(as_of)
    seen, windows = set(), []
    for metric in metrics:
        for window in discovery.windows_for(metric, tenure):
            if window.label not in seen:
                seen.add(window.label)
                windows.append(window)
    return windows


def experiment_summary(experiment, results, error=None):
    """Summarise what this experiment produced, for the run report and the health measurement.

    Carries no scan consumption: the scan is shared across the run, so bytes and slot-hours are
    properties of the run and are reported there.
    """
    return dict(
        slug=experiment.slug,
        cells=len(results),
        states=output_writing.state_counts(results),
        error=None if error is None else f"{type(error).__name__}: {error}"[:200],
    )


def report_selection(experiments, skipped, as_of, app=discovery.DEFAULT_APP_NAME):
    """Report which experiments the run will analyse, and why the others were skipped.

    A skip is a warning rather than progress: it is the run declining to analyse a recipe that is
    live, which someone reading the corpus later has to be able to find the reason for.
    """
    logger.info(
        f"{app} as_of {as_of}: {len(experiments)} experiments to analyse, {len(skipped)} skipped"
    )
    for slug, why, _ in skipped:
        logger.warning(f"skipped {slug}: {why}", extra={"experiment_slug": slug})


def report_run(summaries, timings):
    """Report the per-run operational summary: what it consumed and how many cells failed.

    Bytes scanned and slot-hours are consumption rather than a price, since the slots are a shared
    reservation. Both are properties of the run and not of an experiment: one pass over each source
    serves all of them, so there is no per-experiment byte count to report.
    """
    cells = sum(summary["cells"] for summary in summaries)
    errors = sum(summary["states"].get("error", 0) for summary in summaries)
    failed = sum(1 for summary in summaries if summary["error"])
    logger.info(
        f"{len(summaries)} experiments ({failed} failed outright), {cells:,} cells, "
        f"{sum(timing['gigabytes_scanned'] for timing in timings) / 1000:.2f} TB scanned, "
        f"{sum(timing['slot_hours'] or 0 for timing in timings):.1f} slot-hours "
        f"over {len(timings)} queries"
    )
    for timing in timings:
        logger.info(
            f"{timing['source']:30s} {timing['wall_seconds']:8.1f}s "
            f"{timing['gigabytes_scanned'] / 1000:7.2f} TB "
            f"{timing['slot_hours'] if timing['slot_hours'] is not None else '-'} slot-h "
            f"{timing['rows']:,} rows"
        )
    logger.info(
        f"error rate {errors / cells:.2%} ({errors:,} of {cells:,} cells)"
        if cells
        else "no cells produced"
    )


def systemic_failure(summaries):
    """Report whether the run failed as a whole, rather than losing individual experiments.

    Keyed on cell STATE, not on how many cells there are. A failing experiment still produces a
    full grid, every cell of it an error, precisely so the failure is visible in the output rather
    than absent from it; counting cells therefore cannot distinguish a total outage from a good run.

    Per-experiment isolation means one bad experiment must not fail the run, so this asks whether
    ANY experiment produced a cell in a state other than error. A quiet day on which every
    experiment is simply too young to have matured a window produces no cells and no errors, and is
    not a failure.
    """
    if not summaries:
        return False
    produced = any(
        count
        for summary in summaries
        for state, count in summary["states"].items()
        if state != gbstats_compute.ERROR
    )
    failed = any(
        summary["error"] or summary["states"].get(gbstats_compute.ERROR)
        for summary in summaries
    )
    return failed and not produced


def report_anomalies(summaries):
    """Results that ran without erroring but do not look like an analysis.

    Worth reporting separately because the failure that cost us most in this prototype produced no
    error at all: an identifier mismatch made every metric sum to zero across a full cohort, and the
    run reported perfect health. A clean error rate is not evidence the numbers mean anything.
    """
    suspicious = []
    for summary in summaries:
        states = summary["states"]
        if summary["error"]:
            suspicious.append((summary["slug"], f"failed: {summary['error'][:90]}"))
            continue
        if summary["cells"]:
            if states.get("not_started", 0) == summary["cells"]:
                suspicious.append(
                    (summary["slug"], "every cell not_started: cohort or join empty")
                )
            elif states.get("insufficient_data", 0) == summary["cells"]:
                suspicious.append((summary["slug"], "every cell insufficient_data"))
    if suspicious:
        logger.info(f"{len(suspicious)} experiments to look at:")
        for slug, why in suspicious:
            logger.warning(f"{slug}: {why}", extra={"experiment_slug": slug})
