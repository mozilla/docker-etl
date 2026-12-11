"""SECTION 1: METRIC DEFINITIONS.

Metrics and the data sources they read come from metric-hub's `nimbus/` definitions, resolved
through metric-config-parser's `aggregation_plan()`. Each experiment names its own metric set (see
`discovery.py`, which reads it off the Experimenter mirror's already-resolved `metric_config`), and
this module turns the union of every experiment's names, for one run, into the reducers and window
rules `sql_generation.py` composes into one shared scan per source.

A metric-hub metric's aggregation shape (which source it reads, how a unit's rows reduce to one
number) does not depend on which experiment asked for it, so it is resolved once per run. A metric's
windows are declared the same way: metric-hub's `cumulative_window` and `incremental_window` are day
counts, carried over as Highwind's own cumulative and disjoint window rules. Only a *repeating*
family has a Highwind equivalent (see `sql_generation.py`'s window-rule docstring), so a metric
whose `repeat_windows` is false, or that declares neither window, has no window rule Highwind can
build and is reported unresolved rather than silently dropped or mis-rendered. The same holds for
a window that does not fit Highwind's own bucket grid (`BUCKET_LENGTH`): an `incremental_window`
must be exactly one bucket and a `cumulative_window` an exact multiple of one, or there is no grid
to read it off, and reporting it here is what keeps one metric's misfit window from failing the
whole run (see `sql_generation.bucket_length`).
"""

from dataclasses import dataclass
from enum import Enum
from urllib.parse import urljoin

from metric_config_parser.aggregation_plan import aggregation_plan
from metric_config_parser.config import ConfigCollection

from .discovery import DEFAULT_APP_NAME

# The reason reported for a name with no `nimbus/` definition for this app at all, distinct from a
# name that has a definition but windows Highwind cannot express (`window_rules`'s own reasons).
NO_NIMBUS_DEFINITION_REASON = "no nimbus/ definition for this app"

CUMULATIVE = "cumulative"
DISJOINT = "disjoint"

# The upper-tail quantile (cut point) of the reference branch's distribution a metric is clipped
# at when it sets neither `winsorize_quantile` nor `winsorize_threshold`. 1 means off: a metric
# that sets neither field is not clipped. A metric opts into clipping with an explicit
# `winsorize_quantile` or `winsorize_threshold`.
DEFAULT_WINSORIZE_QUANTILE = 1


class WinsorizeMode(Enum):
    """How a metric's window is clipped: not at all, at a reference-branch quantile, or at a
    fixed per-week value. `TOO_FEW_UNITS` is a QUANTILE window the reference branch could not
    support (see `sql_generation.reference_quantiles_cte`), resolved at query time rather than
    here, so it never comes out of `winsorize_mode` below."""

    OFF = "off"
    QUANTILE = "quantile"
    FIXED = "fixed"
    TOO_FEW_UNITS = "skipped_too_few"


@dataclass(frozen=True)
class Winsorize:
    """One metric's resolved winsorize setting: a mode, and the one value that mode uses.

    `value` is the quantile QUANTILE clips at, or the per-week threshold FIXED scales; it is
    unused (and left None) for OFF.
    """

    mode: WinsorizeMode
    value: float | None = None


# Highwind's own bucket grid (see `sql_generation.py`'s `Run` and `bucket_length`): every window a
# run builds is read off buckets this many days long, no matter which metrics the run happens to
# carry. Fixed here, at resolution time, rather than derived from the windows a run's metrics
# declare, so a metric whose window does not fit it is reported unresolved instead of changing the
# grid every other metric in the run is read against.
BUCKET_LENGTH = 7

# The only lengths metric-hub's desktop guardrails declare today. Kept as named fixtures because
# every window rule built from the plan is one of these two shapes; nothing downstream depends on
# the names themselves.
CUMULATIVE_WEEKLY = {"kind": CUMULATIVE, "length": BUCKET_LENGTH}
DISJOINT_WEEKLY = {"kind": DISJOINT, "length": BUCKET_LENGTH}


@dataclass(frozen=True)
class Metric:
    """One metric: which metric-hub source it reads, how it reduces a unit's rows, its windows,
    the display text the experiment that asked for it carried in the mirror, and its winsorize
    setting.

    Args:
        name (str): The metric's name, as metric-hub and the Experimenter mirror know it.
        source (str): Name of the metric-hub data source this metric reads from; the key
            `sql_generation.py` groups metrics by to build one query per source.
        reducer (object): How one unit's rows become one number: a `BucketedAggregation`
            (`metric_config_parser/aggregation.py`) resolved from metric-hub's own aggregation.
        window_rules (tuple): The window rules (e.g. `CUMULATIVE_WEEKLY`, `DISJOINT_WEEKLY`, or a
            metric-hub-declared length) this metric's windows are generated from.
        friendly_name (str, optional): Display name the mirror carried for this metric, for the
            experiment that asked for it. Defaults to None (no experiment-specific display text).
        description (str, optional): Display description, from the same source as
            `friendly_name`. Defaults to None.
        winsorize_quantile (float, optional): The upper-tail quantile (cut point) of the
            reference branch's distribution to clip at, e.g. 0.995 keeps everything at or below
            the reference branch's own 99.5th percentile. Read straight off metric-hub's
            `nimbus/` metric definitions through metric-config-parser's `AggregationMetric`
            (`metric_config_parser/aggregation_plan.py`). Defaults to None here, meaning "not
            set" on a `Metric` built directly, which `winsorize_mode` reads as the job's own
            default (off). A metric sets at most one of `winsorize_quantile` and
            `winsorize_threshold` (setting both is a `winsorize_mode` `ValueError`); there is no
            separate mode field, since `winsorize_mode` infers quantile, fixed or off entirely
            from which one (if either) is set.
        winsorize_threshold (float, optional): A fixed per-week value to clip at, the other half
            of the same field pair described above (see `winsorize_quantile`). Defaults to None,
            meaning "not set".
        is_yes_no (bool, optional): Whether this metric's per-unit value is always 0 or 1. Read
            straight off metric-config-parser's `AggregationMetric.is_binary`, resolved once in
            `split_resolved_metrics` rather than read again from the reducer wherever it is
            needed. Defaults to False.
    """

    name: str
    source: str
    reducer: object
    window_rules: tuple
    friendly_name: str | None = None
    description: str | None = None
    winsorize_quantile: float | None = None
    winsorize_threshold: float | None = None
    is_yes_no: bool = False


@dataclass(frozen=True)
class Ratio:
    """One ratio metric: its numerator and denominator, each an ordinary resolved `Metric` this
    run also computes a sum for, and the window rules the two share.

    A ratio has no reducer, source or winsorize setting of its own: `numerator.source` is the
    source its per-unit values are read from (the two are required to match; see
    `split_resolved_ratios`), and a ratio's own window is never clipped (see
    `sql_generation.ratio_rollup_select`), regardless of either component's own winsorize
    setting as a standalone metric.

    Args:
        name (str): The ratio's name, as metric-hub and the Experimenter mirror know it.
        numerator (Metric): The resolved metric summed as the ratio's numerator.
        denominator (Metric): The resolved metric summed as the ratio's denominator.
        window_rules (tuple): The window rules this ratio reports, shared by both components.
        friendly_name (str, optional): Display name the mirror carried for this ratio, for the
            experiment that asked for it. Defaults to None.
        description (str, optional): Display description, from the same source as
            `friendly_name`. Defaults to None.
    """

    name: str
    numerator: Metric
    denominator: Metric
    window_rules: tuple
    friendly_name: str | None = None
    description: str | None = None


@dataclass(frozen=True)
class UnresolvedMetric:
    """A metric name an experiment asked for that this run could not compute, and why."""

    name: str
    reason: str


def load_metric_hub():
    """Load metric-hub's own `nimbus/` definitions, once per run.

    A nimbus metric can declare a data source that only exists in a Jetstream outcome (metric-hub's
    `jetstream/outcomes/<app>/<outcome>.toml`), so this loads metric-hub's root and its `jetstream/`
    subtree together. `ConfigCollection.from_github_repos` clones each one with validation deferred,
    merges them in order, and validates nimbus definitions once on the merge, rather than on each
    half on its own: a nimbus config whose only unresolved reference is a Jetstream-only data source
    would otherwise be dropped by the root's own validation before the merge ever supplies it. The
    caller does this once for the whole run rather than once per experiment.
    """
    jetstream_url = urljoin(f"{ConfigCollection.repo_url}/", "tree/main/jetstream/")
    return ConfigCollection.from_github_repos([ConfigCollection.repo_url, jetstream_url])


def build_aggregation_plan(configs, metric_names, app=DEFAULT_APP_NAME):
    """Resolve one run's metric names against metric-hub's `nimbus/` definitions for this app."""
    return aggregation_plan(configs, app, sorted(set(metric_names)))


def window_rules(aggregation_metric):
    """The window rules Highwind can build from a plan metric's window fields, or why not.

    Returns `(rules, None)` when the metric has at least one window family, repeats it, and that
    family fits Highwind's bucket grid, or `(None, reason)` otherwise. A metric with neither
    `cumulative_window` nor `incremental_window` set has nothing for Highwind to compute a window
    over at all; one that sets `repeat_windows` false declares a single window that stops, which
    none of Highwind's window rules can express, since every rule it has ever supported extends for
    as long as the experiment runs (see `sql_generation.py`'s `Run` docstring). An
    `incremental_window` that is not exactly one `BUCKET_LENGTH`, or a `cumulative_window` that is
    not an exact multiple of one, has no grid to read off: a disjoint window must BE one bucket and
    a cumulative one is summed from whole buckets (see `sql_generation.bucket_length`'s own
    backstop validation). Mapping any of these cases onto a repeating rule would compute windows
    the metric never declared, or on a grid that does not fit.
    """
    no_window = (
        aggregation_metric.cumulative_window is None
        and aggregation_metric.incremental_window is None
    )
    if no_window:
        return None, "no window declared"
    if not aggregation_metric.repeat_windows:
        return None, (
            "repeat_windows is false; Highwind's window rules always repeat and cannot "
            "express a one-off window"
        )
    incremental = aggregation_metric.incremental_window
    if incremental is not None and incremental != BUCKET_LENGTH:
        return None, (
            f"incremental_window is {incremental} days, not {BUCKET_LENGTH}; a disjoint window "
            f"must be exactly one bucket on Highwind's {BUCKET_LENGTH}-day grid"
        )
    cumulative = aggregation_metric.cumulative_window
    if cumulative is not None and cumulative % BUCKET_LENGTH:
        return None, (
            f"cumulative_window is {cumulative} days, not a multiple of Highwind's "
            f"{BUCKET_LENGTH}-day bucket grid"
        )
    rules = []
    if cumulative is not None:
        rules.append({"kind": CUMULATIVE, "length": cumulative})
    if incremental is not None:
        rules.append({"kind": DISJOINT, "length": incremental})
    return tuple(rules), None


def split_resolved_metrics(plan):
    """Split one run's plan into the metrics Highwind can compute and the ones it cannot, with why.

    A name fails to resolve two ways: no `nimbus/` definition at all (`plan.missing`), or a
    definition whose windows Highwind has no rule for (`window_rules` above). Both are reported by
    name and reason rather than raised, so neither one metric nor an unrelated experiment is lost
    over it.
    """
    resolved, unresolved = {}, {}
    for name in plan.missing:
        unresolved[name] = NO_NIMBUS_DEFINITION_REASON
    for name, aggregation_metric in plan.metrics.items():
        rules, reason = window_rules(aggregation_metric)
        if rules is None:
            unresolved[name] = reason
            continue
        resolved[name] = Metric(
            name=name,
            source=aggregation_metric.data_source,
            reducer=aggregation_metric.aggregation,
            window_rules=rules,
            winsorize_quantile=aggregation_metric.winsorize_quantile,
            winsorize_threshold=aggregation_metric.winsorize_threshold,
            is_yes_no=aggregation_metric.is_binary,
        )
    return resolved, unresolved


def _window_rule_set(rules):
    """A window-rule tuple as an order-independent set, for comparing two metrics' own rules."""
    return frozenset(frozenset(rule.items()) for rule in rules)


def split_resolved_ratios(plan, resolved_metrics, unresolved_metrics):
    """Split one run's plan ratios into the ones Highwind can compute and the ones it cannot.

    The parser already resolved and committed each ratio's numerator and denominator as ordinary
    plan metrics (see `aggregation_plan()`), so this only has to look the two up in
    `resolved_metrics` (built by `split_resolved_metrics` from the same plan) and check the two
    extra things Highwind's own SQL needs that the parser does not enforce: the components must
    read the same metric-hub source, since a ratio's cross products are computed from one query's
    own per-unit rows (`sql_generation.ratio_rollup_select`) rather than a join across two, and
    they must declare the same windows, since a ratio has no window declaration of its own to fall
    back on. A component that Highwind itself could not resolve (`window_rules` rejected its own
    windows) fails the ratio the same way a missing component does.
    """
    resolved, unresolved = {}, {}
    for name, ratio in plan.ratios.items():
        numerator = resolved_metrics.get(ratio.numerator)
        denominator = resolved_metrics.get(ratio.denominator)
        if numerator is None:
            reason = unresolved_metrics.get(
                ratio.numerator, NO_NIMBUS_DEFINITION_REASON
            )
            unresolved[name] = f"numerator '{ratio.numerator}' not computed: {reason}"
            continue
        if denominator is None:
            reason = unresolved_metrics.get(
                ratio.denominator, NO_NIMBUS_DEFINITION_REASON
            )
            unresolved[name] = f"denominator '{ratio.denominator}' not computed: {reason}"
            continue
        if numerator.source != denominator.source:
            unresolved[name] = (
                f"numerator '{ratio.numerator}' reads source '{numerator.source}' but "
                f"denominator '{ratio.denominator}' reads '{denominator.source}'; a ratio's "
                f"numerator and denominator must read the same metric-hub source"
            )
            continue
        if _window_rule_set(numerator.window_rules) != _window_rule_set(denominator.window_rules):
            unresolved[name] = (
                f"numerator '{ratio.numerator}' and denominator '{ratio.denominator}' declare "
                f"different windows"
            )
            continue
        resolved[name] = Ratio(
            name=name,
            numerator=numerator,
            denominator=denominator,
            window_rules=numerator.window_rules,
        )
    return resolved, unresolved


def winsorize_mode(metric):
    """Resolve one metric's `winsorize_quantile`/`winsorize_threshold` into a mode and value.

    `winsorize_quantile` is the cut point, not the tail share, so its range is `(0, 1]` and a
    quantile of 1 means off (nothing is above the 100th percentile). `winsorize_threshold` has no
    such off value: metric-hub (EXP-8004) requires a fixed threshold to be strictly positive, so
    quantile 1 is the only way to turn winsorization off. A yes/no metric is never clipped
    regardless of its fields, since clipping a 0/1 value changes nothing.
    """
    if metric.is_yes_no:
        return Winsorize(WinsorizeMode.OFF)
    quantile = metric.winsorize_quantile
    threshold = metric.winsorize_threshold
    if quantile is not None and threshold is not None:
        raise ValueError(
            f"metric '{metric.name}' sets both winsorize_quantile and winsorize_threshold"
        )
    if quantile is not None and not 0 < quantile <= 1:
        raise ValueError(
            f"metric '{metric.name}' has winsorize_quantile {quantile}, which must be in "
            f"(0, 1]: 1 means off, and a quantile at or below 0 is not a point on the "
            f"distribution"
        )
    if threshold is not None and threshold <= 0:
        raise ValueError(
            f"metric '{metric.name}' has winsorize_threshold {threshold}, which must be > 0: "
            f"winsorize_quantile = 1 is how a metric turns winsorization off"
        )
    if quantile is None and threshold is None:
        quantile = DEFAULT_WINSORIZE_QUANTILE
    if quantile == 1:
        return Winsorize(WinsorizeMode.OFF)
    if quantile is not None:
        return Winsorize(WinsorizeMode.QUANTILE, quantile)
    return Winsorize(WinsorizeMode.FIXED, threshold)


def group_by_source(resolved_metrics):
    """Group resolved metrics by the metric-hub source they read.

    Grouped because one query per source is what makes adding a metric to an already-scanned table
    nearly free, which is the property the cost model rests on (see `sql_generation.py`).
    """
    by_source = {}
    for metric in resolved_metrics.values():
        by_source.setdefault(metric.source, []).append(metric)
    return by_source


def metrics_for_experiment(experiment, resolved_metrics, unresolved_metrics, ratio_names=()):
    """One experiment's own metric list, with its own display text, and the names it could not get.

    A metric's aggregation shape is the same for every experiment that reads it, so
    `resolved_metrics` is resolved once for the whole run; this keeps only the names the experiment
    itself asked for and attaches the friendly name and description the mirror carried for THAT
    experiment, which can differ from another experiment's text for a metric of the same name.

    `ratio_names` is every name this run attempted to resolve as a ratio (`resolved_ratios` and
    `unresolved_ratios` together, from `split_resolved_ratios`), skipped here rather than reported:
    a ratio's own name is deliberately absent from both `resolved_metrics` and `unresolved_metrics`
    (the parser resolves it into `plan.ratios` instead, never `plan.metrics`), so without this list
    every ratio, resolved or not, would default to `NO_NIMBUS_DEFINITION_REASON` here on top of
    whatever `ratios_for_experiment` already reports for it.
    """
    chosen, problems = [], []
    for name in experiment.metric_names:
        if name in ratio_names:
            continue
        metric = resolved_metrics.get(name)
        if metric is None:
            reason = unresolved_metrics.get(name, NO_NIMBUS_DEFINITION_REASON)
            problems.append(UnresolvedMetric(name=name, reason=reason))
            continue
        display = experiment.metrics.get(name)
        chosen.append(
            Metric(
                name=metric.name,
                source=metric.source,
                reducer=metric.reducer,
                window_rules=metric.window_rules,
                friendly_name=display.friendly_name if display else None,
                description=display.description if display else None,
                winsorize_quantile=metric.winsorize_quantile,
                winsorize_threshold=metric.winsorize_threshold,
                is_yes_no=metric.is_yes_no,
            )
        )
    return chosen, problems


def ratios_for_experiment(experiment, resolved_ratios, unresolved_ratios):
    """One experiment's own ratio list, with its own display text, and the names it could not get.

    Mirrors `metrics_for_experiment`, restricted to the names this run resolved or failed to
    resolve as a ratio (`resolved_ratios`/`unresolved_ratios`, from `split_resolved_ratios`): a
    name in `experiment.metric_names` that is neither is an ordinary metric name, already reported
    by `metrics_for_experiment`, and is silently skipped here rather than reported twice.
    """
    chosen, problems = [], []
    for name in experiment.metric_names:
        ratio = resolved_ratios.get(name)
        if ratio is not None:
            display = experiment.metrics.get(name)
            chosen.append(
                Ratio(
                    name=ratio.name,
                    numerator=ratio.numerator,
                    denominator=ratio.denominator,
                    window_rules=ratio.window_rules,
                    friendly_name=display.friendly_name if display else None,
                    description=display.description if display else None,
                )
            )
        elif name in unresolved_ratios:
            problems.append(UnresolvedMetric(name=name, reason=unresolved_ratios[name]))
    return chosen, problems
