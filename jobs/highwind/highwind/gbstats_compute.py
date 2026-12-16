"""SECTION 4: GBSTATS COMPUTE.

Turns per-branch sufficient statistics into one result per (metric, window, comparison), each in
exactly one state.

Every cell in the expected grid gets a result, including cells nothing was computed for. That is
load-bearing rather than tidy: without it, an experiment whose queries failed writes no rows and
therefore reports a zero error rate, so the worst failure would be the most invisible.
"""

import logging
import math

from gbstats.frequentist.tests import (
    SequentialConfig,
    SequentialTwoSidedTTest,
    sequential_interval_halfwidth,
)
from gbstats.messages import (
    BASELINE_VARIATION_ZERO_MESSAGE,
    ZERO_NEGATIVE_VARIANCE_MESSAGE,
)
from gbstats.models.statistics import (
    RatioStatistic,
    RegressionAdjustedRatioStatistic,
    RegressionAdjustedStatistic,
    SampleMeanStatistic,
)

from . import discovery
from .metrics import Ratio

logger = logging.getLogger(__name__)

# A window's estimator needs at least this many matured units per branch to be attempted. Purely
# mechanical: a variance wants more than one observation, and below that the estimator divides by
# zero rather than returning a wide interval.
MIN_UNITS = 2

# The grid the sequential tuning parameter is quantised onto, as a ratio between adjacent points.
# See `tuning_parameter` for why it is quantised at all.
TUNING_GRID = 10

ZERO_TOLERANCE = 1e-8


def near_zero(value):
    """Whether `value` is close enough to zero to treat as zero rather than requiring an exact
    match: a pre-period variance, a fitted theta, or a pre-period denominator this close to zero
    is indistinguishable from zero given the rounding a BigQuery sum of many rows can carry, and
    matches the tolerance gbstats' own `create_theta_adjusted_statistics` applies to a ratio's
    fitted theta before deciding whether to fall back to an unadjusted estimate.
    """
    return abs(value) < ZERO_TOLERANCE


ERROR = "error"
NOT_STARTED = "not_started"
INSUFFICIENT_DATA = "insufficient_data"
FORMING = "forming"
CONFIDENT = "confident"

# The messages gbstats attaches when the data cannot yet support an estimate: a metric with no
# variance, or a reference branch whose mean is zero. Both are conditions of the data rather than
# failures, and more matured units may clear them, so these cells are insufficient_data. Every
# other gbstats message is a failure and the cell is an error.
UNESTIMABLE_MESSAGES = frozenset(
    {ZERO_NEGATIVE_VARIANCE_MESSAGE, BASELINE_VARIATION_ZERO_MESSAGE}
)


class GbstatsError(Exception):
    """gbstats declined a comparison with a message that no later run will clear.

    gbstats reports these by returning a zero interval with a message rather than by raising, so
    the message is raised here to reach the same error path as any other failure.
    """


class UnadjustableBranchesError(Exception):
    """A ratio's pooled theta carries a real adjustment, but one or more reporting branches has
    no pre-enrollment denominator to adjust against.

    `RegressionAdjustedRatioStatistic.mean` and `.variance` collapse to zero for such a branch at
    any theta (see `adjusted_ratio`), so adjusting the other branches while that one collapses
    would compare an adjusted estimate against one that is not on the same basis. Raised rather
    than left to surface as a degenerate interval, so every cell in the window reads as the
    precondition failure it is instead of a number that looks like an answer.
    """


def compute_statistics(
    experiment, metrics, windows, cells, failure=None, segments=(discovery.ALL_ENROLLED,),
    segment_failures=None,
):
    """One result per (metric, window, segment, treatment branch), covering the whole expected grid.

    `segments` is the experiment's own segment set, `all_enrolled` first: every declared segment
    gets the full grid of cells, the same full-grid invariant that already applies to metrics and
    windows, so a segment's query failing is as visible as a metric's.

    `failure` short-circuits every cell to `error`, which is how a query-level failure is recorded
    against the experiment's declared cells rather than vanishing. `segment_failures` does the same
    thing one level narrower: a segment name mapped to the error its own data source hit, read
    instead of `failure` for just that segment's cells when no run-wide failure already covers them.
    """
    segment_failures = segment_failures or {}
    results = []
    for metric in metrics:
        for window in windows_for_metric(metric, windows):
            for segment in segments:
                segment_failure = failure or segment_failures.get(segment)
                try:
                    theta = window_theta(experiment, metric, window, cells, segment)
                    cell_failure = segment_failure
                except Exception as error:
                    logger.exception(
                        f"{experiment.slug} {metric.name} {window.label} {segment} theta failed",
                        extra={
                            "experiment_slug": experiment.slug,
                            "metric": metric.name,
                            "segment": segment,
                            "window": window,
                        },
                    )
                    theta = None
                    cell_failure = segment_failure or f"{type(error).__name__}: {error}"[:500]
                for treatment in experiment.treatment_branches:
                    results.append(
                        compute_cell(
                            experiment, metric, window, segment, treatment, cells, theta,
                            cell_failure,
                        )
                    )
    return results


def window_theta(experiment, metric, window, cells, segment=discovery.ALL_ENROLLED):
    """Fit one CUPED slope for a (metric, window, segment), pooled over every branch that reported.

    One theta per group rather than one per contrast. Every branch's adjusted mean is then shifted
    by the same coefficient, so the contrasts of an experiment with three or more branches stay
    differences of one quantity and can be read against each other; a slope fitted per pair makes
    each comparison a different adjusted metric under one metric's name. Pooling also fits the slope
    on the whole cohort rather than on a fraction of it, and keeps it independent of which pair is
    being read, which is what stops the adjustment being a function of the contrast it is meant to
    sharpen.

    A ratio's slope is fitted the same way, pooled over branches, but from
    `pooled_theta_ratio`'s delta-method quantities rather than `pooled_theta`'s raw sums: a ratio's
    covariate is itself a ratio, so there is no single pre-period scalar to pool directly.

    A ratio whose pooled theta carries a real adjustment but whose reporting branches do not all
    have a covariate to adjust raises `UnadjustableBranchesError` rather than returning a theta
    that some of those branches cannot use; `compute_statistics` turns that into an `error` cell
    for the whole window, the same way it already does for a theta that failed to fit at all.
    """
    reported = [
        (branch, cells[(metric.name, window.label, segment, branch)])
        for branch in experiment.branches
        if (metric.name, window.label, segment, branch) in cells
    ]
    if isinstance(metric, Ratio):
        theta = pooled_theta_ratio([cell for _, cell in reported])
        if not near_zero(theta):
            unadjustable = [
                branch for branch, cell in reported if near_zero(cell["pre_sum_d"])
            ]
            if unadjustable:
                raise UnadjustableBranchesError(
                    "covariate adjustment not possible for branch(es) "
                    f"{', '.join(unadjustable)}: no pre-enrollment denominator"
                )
        return theta
    return pooled_theta([cell for _, cell in reported])


def compute_cell(experiment, metric, window, segment, branch, cells, theta, failure):
    """One cell: its state, and its interval when it has one."""
    identity = dict(
        metric=metric.name,
        segment=segment,
        window=window.label,
        window_kind=window.kind,
        window_start=window.start,
        window_end=window.end,
        branch=branch,
        reference_branch=experiment.reference_branch,
    )
    if failure:
        return dict(identity, state=ERROR, error=str(failure)[:500])

    reference = cells.get((metric.name, window.label, segment, experiment.reference_branch))
    treatment = cells.get((metric.name, window.label, segment, branch))
    if reference is None or treatment is None:
        return dict(identity, state=NOT_STARTED)
    if min(reference["n"], treatment["n"]) < MIN_UNITS:
        return dict(
            identity,
            state=INSUFFICIENT_DATA,
            n_reference=reference["n"],
            n_treatment=treatment["n"],
        )

    try:
        interval = (
            sequential_interval_ratio(reference, treatment, theta)
            if isinstance(metric, Ratio)
            else sequential_interval(reference, treatment, theta)
        )
    except Exception as error:  # the state IS the error classification
        logger.exception(
            f"{experiment.slug} {metric.name} {window.label} {branch} failed",
            extra={
                "experiment_slug": experiment.slug,
                "metric": metric.name,
                "segment": segment,
                "window": window,
            },
        )
        return dict(
            identity, state=ERROR, error=f"{type(error).__name__}: {error}"[:500]
        )
    if interval["point"] is None:
        return dict(
            identity,
            state=INSUFFICIENT_DATA,
            n_reference=reference["n"],
            n_treatment=treatment["n"],
        )
    state = CONFIDENT if excludes_zero(interval) else FORMING
    return dict(
        identity,
        state=state,
        n_reference=reference["n"],
        n_treatment=treatment["n"],
        **interval,
    )


def sequential_interval(reference, treatment, theta):
    """Compute the always-valid relative interval for one comparison, as percentages.

    The group's one theta is applied to both branches, so the covariate adjustment is identical on
    each side of the contrast and cannot move the difference it is meant to sharpen.

    Every bound is None when the data cannot yet support an estimate, and a gbstats message outside
    `UNESTIMABLE_MESSAGES` raises `GbstatsError`.
    """
    reference_statistic = adjusted(reference, theta)
    treatment_statistic = adjusted(treatment, theta)
    return finalize_interval(reference_statistic, treatment_statistic, theta)


def sequential_interval_ratio(reference, treatment, theta):
    """`sequential_interval`'s ratio counterpart: the same always-valid relative interval, built
    from `RegressionAdjustedRatioStatistic` instead of `RegressionAdjustedStatistic` (or, when
    `theta` has no adjustment to apply, the plain `RatioStatistic` `adjusted_ratio` falls back to).

    gbstats' sequential test does not special-case a ratio (see `finalize_interval`): everything
    ratio-specific is in how the statistic itself is built (`adjusted_ratio`) and in its own
    delta-method `variance`.
    """
    reference_statistic = adjusted_ratio(reference, theta)
    treatment_statistic = adjusted_ratio(treatment, theta)
    return finalize_interval(reference_statistic, treatment_statistic, theta)


def finalize_interval(reference_statistic, treatment_statistic, theta):
    """Run the sequential test on one pair of already-adjusted statistics and shape its result.

    Shared by `sequential_interval` and `sequential_interval_ratio`: once the two statistics are
    built, gbstats' own test and result shape are generic over a mean or a ratio alike (see
    `gbstats.models.tests.create_theta_adjusted_statistics`, which has its own branch for each).
    """
    result = build_t_test(reference_statistic, treatment_statistic).compute_result()
    if result.errorMessage and result.errorMessage not in UNESTIMABLE_MESSAGES:
        raise GbstatsError(result.errorMessage)
    if result.errorMessage or result.expected is None or result.ci is None:
        return dict(
            point=None,
            lower=None,
            upper=None,
            theta=theta,
            absolute=dict(point=None, lower=None, upper=None),
        )
    denominator = relative_denominator(reference_statistic)
    return dict(
        point=result.expected * 100,
        lower=result.ci[0] * 100,
        upper=result.ci[1] * 100,
        theta=theta,
        absolute=dict(
            point=result.expected * denominator,
            lower=result.ci[0] * denominator,
            upper=result.ci[1] * denominator,
        ),
    )


def relative_denominator(reference_statistic):
    """The reference branch's own unadjusted mean, scaling the relative effect back to the
    metric's absolute units.

    A plain `RatioStatistic` (`adjusted_ratio`'s no-adjustment fallback) has no `unadjusted_mean`
    of its own, because it carries no adjustment to strip away in the first place: its `mean` is
    the unadjusted one.
    """
    if isinstance(reference_statistic, RatioStatistic):
        return abs(reference_statistic.mean)
    return abs(reference_statistic.unadjusted_mean)


def mean_halfwidth(cell, theta):
    statistic = adjusted(cell, theta)
    if statistic.variance < 0:
        return math.nan
    return sequential_interval_halfwidth(
        statistic.variance,
        statistic.n,
        tuning_parameter(statistic.n),
        SequentialConfig().alpha,
    )


def ratio_halfwidth(cell, theta):
    """`mean_halfwidth`'s ratio counterpart, from the delta-method variance of a ratio statistic."""
    statistic = adjusted_ratio(cell, theta)
    if statistic.variance < 0:
        return math.nan
    return sequential_interval_halfwidth(
        statistic.variance,
        statistic.n,
        tuning_parameter(statistic.n),
        SequentialConfig().alpha,
    )


def build_t_test(reference_statistic, treatment_statistic):
    """Construct the sequential test for one pair of branches.

    gbstats takes a list of pairs and would compare several in one test. Each is built on its own
    here so the tuning parameter can be set from that pair's own combined unit count: a test
    covering several pairs would have to share one parameter across pairs of different sizes, and
    the width penalty for a mistuned parameter is steep. See `tuning_parameter`.
    """
    return SequentialTwoSidedTTest(
        [(reference_statistic, treatment_statistic)],
        SequentialConfig(
            difference_type="relative",
            sequential_tuning_parameter=tuning_parameter(
                reference_statistic.n + treatment_statistic.n
            ),
        ),
    )


def tuning_parameter(units_in_test):
    """Where on the unit scale the confidence sequence is made narrowest, from the units it has.

    An mSPRT is narrowest near one chosen sample size and wider away from it. gbstats reduces this
    number to a mixture variance and only ever uses it multiplied by its own unit count, which is
    the two branches summed rather than either branch alone, so the parameter belongs on that same
    scale: setting it to the summed count puts the sequence within a fraction of a percent of its
    narrowest, while a per-branch count leaves a small avoidable premium and the library default
    leaves a large one at the cohort sizes analysed here.

    Quantised onto a coarse grid rather than taken at the count itself, and the reason is the
    guarantee rather than the width. An always-valid interval is honest at every look because one
    confidence sequence is fixed ahead of the data; re-deriving the parameter from each run's own
    count would instead read, at every look, the narrowest member of a whole family of sequences,
    and that lower envelope is covered by none of them. Since the width is minimised exactly at the
    count, reading it that way is the least conservative choice available rather than an incidental
    one. On a grid the parameter is fixed for a (metric, window) from run to run apart from an
    occasional crossing while the cohort is still growing, and stops moving altogether once
    enrolment closes, in exchange for at most a few percent of width against exact tuning.

    A single fixed constant would be stricter still, and is rejected because the penalty is sharply
    asymmetric: a parameter far above the unit count widens the interval by orders of magnitude,
    where one far below it widens by tens of percent. A grid that tracks the count is never more
    than half a grid step out in either direction, which no constant can promise across the range of
    cohort sizes here.

    Productionising should replace this with the recipe's design-time expected unit count, which is
    fixed before any data is read and removes the residual entirely.
    """
    return TUNING_GRID ** round(math.log(max(units_in_test, 1), TUNING_GRID))


def pooled_theta(branches):
    """Fit the CUPED slope, cov(pre, post) / var(pre), pooled over the branches passed in.

    Falls back to no adjustment when the pooled pre-period variance is at or below zero, rather
    than dividing by zero or by a sliver of rounding noise either side of it.
    """
    n = sum(branch["n"] for branch in branches)
    if n < 2:
        return 0.0
    sum_post = sum(branch["sum"] for branch in branches)
    sum_pre = sum(branch["pre_sum"] for branch in branches)
    pre_variance = (
        sum(branch["pre_sum_squares"] for branch in branches) - sum_pre * sum_pre / n
    ) / (n - 1)
    if pre_variance < 0 or near_zero(pre_variance):
        return 0.0
    covariance = (
        sum(branch["sum_x_pre"] for branch in branches) - sum_pre * sum_post / n
    ) / (n - 1)
    return covariance / pre_variance


def pooled_theta_ratio(branches):
    """`pooled_theta`'s ratio analogue: sums the per-branch `covariance`/`var_pre` terms gbstats'
    own two-branch `compute_theta_regression_adjusted_ratio` computes at `theta=1`, over every
    reporting branch rather than just a pair, matching gbstats' formula exactly at N=2.

    Falls back to no adjustment when the pooled pre-period variance is at or below zero, rather
    than dividing by zero or by a sliver of rounding noise either side of it.
    """
    if sum(branch["n"] for branch in branches) < 2:
        return 0.0
    statistics = [adjusted_ratio(branch, theta=1) for branch in branches]
    var_pre_total = sum(statistic.var_pre for statistic in statistics)
    if var_pre_total < 0 or near_zero(var_pre_total):
        return 0.0
    covariance_total = sum(statistic.covariance for statistic in statistics)
    return -covariance_total / var_pre_total


def adjusted(cell, theta):
    """One branch's sufficient statistics as a CUPED-adjusted sample mean.

    gbstats forms the adjusted mean and variance from these six numbers alone; nothing per-unit is
    needed, which is the property the whole pipeline is built around.
    """
    return RegressionAdjustedStatistic(
        n=cell["n"],
        post_statistic=SampleMeanStatistic(
            n=cell["n"], sum=cell["sum"], sum_squares=cell["sum_squares"]
        ),
        pre_statistic=SampleMeanStatistic(
            n=cell["n"], sum=cell["pre_sum"], sum_squares=cell["pre_sum_squares"]
        ),
        post_pre_sum_of_products=cell["sum_x_pre"],
        theta=theta,
    )


def adjusted_ratio(cell, theta):
    """One branch's ratio sufficient statistics as a CUPED-adjusted ratio statistic, or as a plain
    `unadjusted_ratio` when `theta` carries no adjustment to apply.

    The fifteen numbers `sql_generation.ratio_rollup_select` computes are exactly what
    `RegressionAdjustedRatioStatistic` needs: a `SampleMeanStatistic` for each of the numerator's
    and denominator's post- and pre-period sums, and the six cross products of post/pre and
    numerator/denominator that its delta-method variance and `theta` fit are built from.

    `RegressionAdjustedRatioStatistic.mean` and `.variance` collapse to zero whenever either
    period's denominator sum is zero, even at `theta=0`, which both discards this branch's real
    post-period ratio and reports a confident-looking zero-width interval around it rather than
    reading as the missing data it is. Falling back to the unadjusted statistic below `theta`'s
    own tolerance avoids that: gbstats' own `create_theta_adjusted_statistics` reverts to the same
    plain statistic for a ratio whose fitted theta is this close to zero, for the same reason.
    """
    if near_zero(theta):
        return unadjusted_ratio(cell)
    return RegressionAdjustedRatioStatistic(
        n=cell["n"],
        m_statistic_post=SampleMeanStatistic(
            n=cell["n"], sum=cell["sum_m"], sum_squares=cell["sum_m_squares"]
        ),
        d_statistic_post=SampleMeanStatistic(
            n=cell["n"], sum=cell["sum_d"], sum_squares=cell["sum_d_squares"]
        ),
        m_statistic_pre=SampleMeanStatistic(
            n=cell["n"], sum=cell["pre_sum_m"], sum_squares=cell["pre_sum_m_squares"]
        ),
        d_statistic_pre=SampleMeanStatistic(
            n=cell["n"], sum=cell["pre_sum_d"], sum_squares=cell["pre_sum_d_squares"]
        ),
        m_post_m_pre_sum_of_products=cell["sum_m_post_m_pre"],
        d_post_d_pre_sum_of_products=cell["sum_d_post_d_pre"],
        m_pre_d_pre_sum_of_products=cell["pre_sum_m_d"],
        m_post_d_post_sum_of_products=cell["sum_m_d"],
        m_post_d_pre_sum_of_products=cell["sum_m_post_d_pre"],
        m_pre_d_post_sum_of_products=cell["sum_m_pre_d_post"],
        theta=theta,
    )


def unadjusted_ratio(cell):
    """One branch's ratio statistic with no covariate adjustment, built from its post-period sums
    alone: the fallback `adjusted_ratio` uses when `theta` carries no adjustment to apply."""
    return RatioStatistic(
        n=cell["n"],
        m_statistic=SampleMeanStatistic(
            n=cell["n"], sum=cell["sum_m"], sum_squares=cell["sum_m_squares"]
        ),
        d_statistic=SampleMeanStatistic(
            n=cell["n"], sum=cell["sum_d"], sum_squares=cell["sum_d_squares"]
        ),
        m_d_sum_of_products=cell["sum_m_d"],
    )


def excludes_zero(interval):
    """Report whether the interval lies wholly above or wholly below zero."""
    return interval["lower"] > 0 or interval["upper"] < 0


def windows_for_metric(metric, windows):
    """Select the windows this metric declares, out of the run's full window set."""
    kinds = {rule["kind"] for rule in metric.window_rules}
    return [window for window in windows if window.kind in kinds]
