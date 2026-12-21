import argparse
import logging
import re
from collections import defaultdict
from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal
from typing import Optional, cast

from google.cloud import bigquery

from ..base import Context, EtlJob
from ..bqhelpers import BigQuery, Json, TableSchema
from ..projectdata import Project
from .bugzilla import parse_user_story

FIXED_STATES = {"RESOLVED", "VERIFIED"}
MIN_CHANGE_DATE = datetime(2024, 1, 1, tzinfo=UTC)


@dataclass
class BugFieldChange:
    field_name: str
    added: str
    removed: str


@dataclass
class BugChange:
    who: str
    change_time: datetime
    changes: list[BugFieldChange]


@dataclass
class BugData:
    number: int
    status: str
    resolution: str
    product: str
    component: str
    creator: str
    creation_time: datetime
    resolved_time: Optional[datetime]
    keywords: Sequence[str]
    url: str
    user_story: str


@dataclass
class BugState:
    status: str
    product: str
    component: str
    keywords: list[str]
    url: str
    user_story: str
    change_idx: Optional[int]


@dataclass
class ScoreChange:
    who: str
    change_time: datetime
    old_score: Decimal
    new_score: Decimal
    score_delta: Decimal
    reasons: list[str]


@dataclass(frozen=True)
class ChangeKey:
    who: str
    change_time: datetime


def get_last_recorded_date(client: BigQuery, table: TableSchema) -> datetime:
    query = f"SELECT MAX(change_time) as change_time FROM `{table}`"
    result = list(client.query(query))

    if result:
        return result[0]["change_time"]
    return MIN_CHANGE_DATE


def get_bug_changes(
    project: Project, client: BigQuery, last_change_time: datetime
) -> Mapping[int, list[BugChange]]:
    rv: dict[int, list[BugChange]] = {}

    query = f"""
SELECT number, who, change_time, changes
FROM `{project["webcompat_knowledge_base"]["bugs_history"]}`
WHERE change_time > @last_change_time
ORDER BY change_time ASC
"""

    query_parameters = [
        bigquery.ScalarQueryParameter("last_change_time", "TIMESTAMP", last_change_time)
    ]

    bug_changes = client.query(query, parameters=query_parameters)
    for row in bug_changes:
        bug_id = row.number
        if bug_id not in rv:
            rv[bug_id] = []
        changes = [
            BugFieldChange(change["field_name"], change["added"], change["removed"])
            for change in row.changes
        ]
        rv[bug_id].append(BugChange(row.who, row.change_time, changes))

    logging.info(f"Got {bug_changes.num_results} changes for {len(rv)} bugs")
    return rv


def get_recorded_changes(
    client: BigQuery, table: TableSchema, bugs: Iterator[int]
) -> Mapping[int, set[ChangeKey]]:
    query = f"""
SELECT number, who, change_time
FROM `{table}`
WHERE number IN UNNEST(@bugs)
"""

    rv = defaultdict(set)

    query_parameters = [bigquery.ArrayQueryParameter("bugs", "INT64", list(bugs))]
    for row in client.query(query, parameters=query_parameters):
        rv[row.number].add(ChangeKey(row.who, row.change_time))

    return rv


def get_last_recorded_scores(
    client: BigQuery, table: TableSchema, bugs: Iterator[int]
) -> Mapping[int, Decimal]:
    """Get the most recently recorded score for each bug."""
    query = f"""
SELECT number, ARRAY_AGG(new_score ORDER BY change_time DESC LIMIT 1)[OFFSET(0)] AS new_score
FROM `{table}`
WHERE number IN UNNEST(@bugs)
GROUP BY number
"""
    query_parameters = [bigquery.ArrayQueryParameter("bugs", "INT64", list(bugs))]
    return {
        row.number: row.new_score
        for row in client.query(query, parameters=query_parameters)
    }


def get_bugs(
    project: Project,
    client: BigQuery,
    last_change_time: Optional[datetime],
    bugs: Iterator[int],
) -> Mapping[int, BugData]:
    rv: dict[int, BugData] = {}

    query = f"""
SELECT number, status, resolution, product, component, creator, creation_time, resolved_time, keywords, url, user_story_raw
FROM `{project["webcompat_knowledge_base"]["bugzilla_bugs"]}`
WHERE number IN UNNEST(@bugs) OR (@last_change_time IS NOT NULL AND creation_time > @last_change_time)
"""
    query_parameters = [
        bigquery.ScalarQueryParameter(
            "last_change_time", "TIMESTAMP", last_change_time
        ),
        bigquery.ArrayQueryParameter("bugs", "INT64", list(bugs)),
    ]
    job = client.query(query, parameters=query_parameters)

    for row in job:
        rv[row.number] = BugData(
            row.number,
            row.status,
            row.resolution,
            row.product,
            row.component,
            row.creator,
            row.creation_time,
            row.resolved_time,
            row.keywords,
            row.url,
            row.user_story_raw,
        )
    msg = f"Processing a total of {len(rv)} bugs"
    if last_change_time is not None:
        msg += f", including bugs opened since {last_change_time.isoformat()}"
    logging.info(msg)
    return rv


def is_webcompat_bug(product: str, component: str, keywords: Sequence[str]) -> bool:
    return (product == "Web Compatibility" and component == "Site Reports") or (
        product != "Web Compatibility" and "webcompat:site-report" in keywords
    )


header_pattern = re.compile(r"^@@ -(\d+),?(\d+)? \+(\d+),?(\d+)? @@$")


def reverse_apply_diff(input_str: str, diff: str) -> str:
    """Apply a diff in reverse to get the original string"""

    input_lines = input_str.splitlines(True)
    input_idx = 0
    diff_lines = diff.splitlines(True)
    diff_idx = 0
    output_lines = []
    while diff_idx < len(diff_lines):
        m = header_pattern.match(diff_lines[diff_idx])
        if m is None:
            raise ValueError(f"Bad user story diff (missing header line):\n{diff}")
        start_line_number = int(m.group(3))
        end_line_number = int(m.group(4)) if m.group(4) else None
        start_idx = max(start_line_number - 1, 0)
        if start_idx < input_idx or (
            end_line_number is not None and end_line_number > len(input_lines)
        ):
            raise ValueError(f"Bad user story diff (index out of bounds):\n{diff}")
        output_lines.extend(input_lines[input_idx:start_idx])
        diff_idx += 1
        input_idx = start_idx
        while diff_idx < len(diff_lines) and diff_lines[diff_idx][0] != "@":
            change_char = diff_lines[diff_idx][0]
            data = diff_lines[diff_idx][1:]
            if change_char == "+":
                input_idx += 1
            elif change_char == " ":
                if input_lines[input_idx].strip() != data.strip():
                    raise ValueError(
                        f"Bad user story diff (patch doesn't match):\n{diff}\nInput line {input_idx} expected {data} got {input_lines[input_idx]}"
                    )
                output_lines.append(data)
                input_idx += 1
            else:
                output_lines.append(data)
            diff_idx += 1

    output_lines.extend(input_lines[input_idx:])
    return "".join(output_lines)


def fixup_user_story(user_story: str) -> str:
    lines = user_story.splitlines(True)
    output_lines = []
    fixup_re = re.compile(r"(.*)- (.*)", re.DOTALL)
    for line in lines:
        m = fixup_re.match(line)
        if m:
            fixed_line = f"{m.group(1)}-{m.group(2)}"
            logging.info(f"Fixup user_story replacing {line} with {fixed_line}")
            line = fixed_line
        output_lines.append(line)

    return "".join(output_lines)


def bugs_historic_states(
    bug_data: Mapping[int, BugData],
    changes_by_bug: Mapping[int, list[BugChange]],
) -> Mapping[int, list[BugState]]:
    """Create a per bug list of historic states of that bug

    The first item in the list is the current state, subsequent items
    are prior states, in chronological order."""
    rv: dict[int, list[BugState]] = {}
    for bug_id, bug in bug_data.items():
        # Initial state corrsponding to what the bug looks like now
        states = [
            BugState(
                bug.status,
                bug.product,
                bug.component,
                list(bug.keywords),
                bug.url,
                bug.user_story,
                change_idx=None,
            )
        ]

        bug_changes = changes_by_bug.get(bug_id, [])
        prev_changes = None
        for count, change in enumerate(reversed(bug_changes)):
            index = len(bug_changes) - count - 1
            if prev_changes is not None and prev_changes == change.changes:
                # Sometimes we seem to get duplicate changes we should skip
                continue

            current = states[-1]
            current.change_idx = index
            # Duplicate the current state
            prev = BugState(
                current.status,
                current.product,
                current.component,
                current.keywords[:],
                current.url,
                current.user_story,
                change_idx=None,
            )
            # Apply the delta from current to previous state
            for field_change in change.changes:
                if field_change.field_name == "keywords":
                    for keyword in field_change.added.split(", "):
                        if keyword:
                            try:
                                prev.keywords.remove(keyword)
                            except ValueError:
                                # Occasionally keywords change case
                                for prev_keyword in prev.keywords:
                                    if prev_keyword.lower() == keyword.lower():
                                        prev.keywords.remove(prev_keyword)
                                        logging.warning(
                                            f"Didn't find keyword {keyword}, using {prev_keyword}"
                                        )
                                        break
                                else:
                                    logging.error(
                                        f"Keyword {keyword} not found, had {', '.join(prev.keywords)}"
                                    )
                                    raise
                    for keyword in field_change.removed.split(", "):
                        if keyword:
                            prev.keywords.append(keyword)
                elif field_change.field_name in {
                    "status",
                    "product",
                    "component",
                    "url",
                }:
                    current_value = getattr(prev, field_change.field_name)
                    if current_value != field_change.added:
                        # Products and components can be renamed after the change
                        if field_change.field_name not in {"product", "component"}:
                            raise ValueError(
                                f"Bug {bug_id}: expected {field_change.field_name} {field_change.added}, got {current_value}"
                            )
                        logging.warning(
                            f"Bug {bug_id}: expected {field_change.field_name} {field_change.added}, got {current_value}"
                        )
                    setattr(prev, field_change.field_name, field_change.removed)
                elif field_change.field_name == "cf_user_story":
                    try:
                        prev.user_story = reverse_apply_diff(
                            prev.user_story, field_change.added
                        )
                    except ValueError:
                        # If the patch doesn't apply, try undoing a known issue where bugzilla inserts a space after
                        # a hyphen in some cases
                        fixed_user_story = fixup_user_story(prev.user_story)
                        if fixed_user_story == prev.user_story:
                            logging.warning(
                                "Fixup of bad user_story failed, got identical output"
                            )
                            raise
                        prev.user_story = reverse_apply_diff(
                            fixed_user_story, field_change.added
                        )
                else:
                    continue
            prev_changes = change.changes
            states.append(prev)

        rv[bug_id] = states

    return rv


def get_current_scores(project: Project, client: BigQuery) -> Mapping[int, Decimal]:
    rv: dict[int, Decimal] = {}
    query = f"""SELECT number, CAST(IFNULL(triage_score, 0) as NUMERIC) AS score
FROM {project["webcompat_knowledge_base"]["scored_site_reports"]}"""

    for row in client.query(query):
        rv[row.number] = row.score
    return rv


def compute_historic_scores(
    project: Project,
    client: BigQuery,
    historic_states: Mapping[int, list[BugState]],
    current_scores: Mapping[int, Decimal],
) -> Mapping[int, list[Decimal]]:
    """Compute the webcompat scores corresponding to different states of bugs."""

    rv: dict[int, list[Decimal]] = {}

    schema = [
        bigquery.SchemaField("number", "INTEGER", mode="REQUIRED"),
        bigquery.SchemaField("index", "INTEGER", mode="REQUIRED"),
        bigquery.SchemaField("keywords", "STRING", mode="REPEATED"),
        bigquery.SchemaField("url", "STRING", mode="REQUIRED"),
        bigquery.SchemaField("user_story", "JSON", mode="REQUIRED"),
    ]

    rows: list[Mapping[str, Json]] = []
    for bug_id, states in historic_states.items():
        rv[bug_id] = [Decimal(0)] * len(states)
        for i, state in enumerate(states):
            is_open = state.status not in FIXED_STATES
            if is_open and is_webcompat_bug(
                state.product, state.component, state.keywords
            ):
                rows.append(
                    {
                        "number": bug_id,
                        "index": i,
                        "keywords": cast(Sequence[str], state.keywords),
                        "url": state.url,
                        "user_story": parse_user_story(state.user_story),
                    }
                )

    score_no_rank = project["webcompat_knowledge_base"][
        "WEBCOMPAT_METRIC_SCORE_NO_SITE_RANK"
    ].routine()
    rank_modifier = project["webcompat_knowledge_base"][
        "WEBCOMPAT_METRIC_SCORE_SITE_RANK_MODIFIER"
    ].routine()
    rank_yyyymm = project["webcompat_knowledge_base"][
        "WEBCOMPAT_METRIC_YYYYMM"
    ].routine()
    extract_array = project["webcompat_knowledge_base"]["EXTRACT_ARRAY"].routine()
    with client.temporary_table(schema, rows) as tmp_table:
        score_query = f"""
WITH overrides AS (
  SELECT number,
         index,
         url,
         keywords,
         user_story,
         `{extract_array}`(user_story, "$.site-rank-override") AS site_rank_override
  FROM `{tmp_table.name}`
)
SELECT number,
       index,
       url,
       keywords,
       user_story,
       CAST(`{score_no_rank}`(keywords, user_story) * `{rank_modifier}`(url, `{rank_yyyymm}`(), site_rank_override) AS NUMERIC) as score
FROM overrides
"""

        bugs_with_webcompat_states = set()
        scores = tmp_table.query(score_query)
        for row in scores:
            bugs_with_webcompat_states.add(row.number)
            logging.debug(
                f"Bug {row.number}: {row.url} {row.keywords}, {row.user_story!r} SCORE: {row.score}"
            )
            rv[row.number][row.index] = Decimal(row.score)

    for bug_id, computed_scores in rv.items():
        current_score = float(current_scores.get(bug_id, 0))
        if computed_scores[0] != current_score and states[0].status not in FIXED_STATES:
            history_logging = "\n".join(
                f"    {score}: {state}"
                for score, state in zip(computed_scores, historic_states[bug_id])
            )
            logging.warning(f"""Bug {bug_id}, current score is {current_score} but computed {computed_scores[0]}
  STATES:
{history_logging}
""")

    logging.info(
        f"Got {scores.num_results} historic scores for {len(bugs_with_webcompat_states)} bugs"
    )
    return rv


def get_change_reasons(
    changes: Sequence[BugFieldChange], prev_state: BugState, state: BugState
) -> list[str]:
    reasons = set()
    was_webcompat = is_webcompat_bug(
        prev_state.product, prev_state.component, prev_state.keywords
    )
    is_webcompat = is_webcompat_bug(state.product, state.component, state.keywords)
    if is_webcompat and not was_webcompat:
        reasons.add("site-report-added")
    elif was_webcompat and not is_webcompat:
        reasons.add("site-report-removed")
    for change in changes:
        if change.field_name == "url":
            reasons.add("url-updated")
        elif change.field_name == "cf_user_story":
            reasons.add("triage")
        elif change.field_name == "keywords":
            if "webcompat:sitepatch-applied" in change.added:
                reasons.add("intervention-added")
            elif "webcompat:sitepatch-applied" in change.removed:
                reasons.add("intervention-removed")
        elif change.field_name == "status":
            if change.added in FIXED_STATES and change.removed not in FIXED_STATES:
                reasons.add("resolved")
            elif change.removed in FIXED_STATES and change.added not in FIXED_STATES:
                reasons.add("reopened")

    rv = list(reasons)
    rv.sort()
    return rv


def compute_score_changes(
    changes_by_bug: Mapping[int, list[BugChange]],
    bug_data: Mapping[int, BugData],
    recorded_changes: Mapping[int, set[ChangeKey]],
    historic_states: Mapping[int, list[BugState]],
    historic_scores: Mapping[int, list[Decimal]],
    last_change_time: Optional[datetime],
) -> Mapping[int, list[ScoreChange]]:
    rv: dict[int, list[ScoreChange]] = {}

    for bug_id, states in historic_states.items():
        rv[bug_id] = []

        scores = historic_scores[bug_id]
        changes = changes_by_bug.get(bug_id)
        bug = bug_data[bug_id]
        newly_created = (
            last_change_time is not None and bug.creation_time > last_change_time
        )
        if newly_created:
            assert bug_id not in recorded_changes

        assert len(states) == len(scores)

        prev_score = Decimal(0)
        prev_state = None
        # Iterate through states and scores from oldest to newest
        for state, score in zip(reversed(states), reversed(scores)):
            if state.change_idx is None:
                # This happens on the first iteration when the state represents
                # the state before any of the current changes were applied.
                if newly_created:
                    score_change = ScoreChange(
                        who=bug.creator,
                        change_time=bug.creation_time,
                        old_score=Decimal(0),
                        new_score=score,
                        score_delta=score,
                        reasons=["created"],
                    )
                else:
                    score_change = None
            else:
                assert changes is not None
                assert prev_state is not None
                score_delta = score - prev_score
                change = changes[state.change_idx]
                reasons = get_change_reasons(change.changes, prev_state, state)
                if not reasons and score_delta > 0:
                    logging.warning(
                        f"No change reason for {bug_id} with change {change.changes}"
                    )

                score_change = ScoreChange(
                    who=change.who,
                    change_time=change.change_time,
                    old_score=prev_score,
                    new_score=score,
                    score_delta=score_delta,
                    reasons=reasons,
                )

            prev_score = score
            prev_state = state

            if score_change is not None and score_change.score_delta != 0:
                change_key = ChangeKey(score_change.who, score_change.change_time)
                if change_key in recorded_changes.get(bug_id, set()):
                    logging.warning(
                        f"Already recorded a change for bug {bug_id} from {change_key.who} at {change_key.change_time}, skipping"
                    )
                else:
                    rv[bug_id].append(score_change)

        if len(rv[bug_id]) == 0 and any(
            is_webcompat_bug(state.product, state.component, state.keywords)
            for state in states
        ):
            logging.debug(f"""No score changes for WebCompat bug {bug_id}:
  STATES:  {states}
  CHANGES: {changes}
  SCORES:  {scores}
""")

    changed_bugs = {key: len(value) for key, value in rv.items() if len(value)}
    logging.info(
        f"Got {sum(changed_bugs.values())} score changes in {len(changed_bugs)} bugs"
    )

    return rv


def compute_removed_bug_score_changes(
    changes_by_bug: Mapping[int, list[BugChange]],
    bug_data: Mapping[int, BugData],
    last_scores: Mapping[int, Decimal],
    recorded_changes: Mapping[int, set[ChangeKey]],
) -> Mapping[int, list[ScoreChange]]:
    """Compute score changes for bugs that have been removed from the bugs table.

    These bugs no longer match the import filters, so they're no longer site
    reports. We don't have their current state, so we can't replay their history,
    but we know their score has gone to 0. Attribute that to their latest change,
    which is what caused them to be removed."""
    rv: dict[int, list[ScoreChange]] = {}
    for bug_id, changes in changes_by_bug.items():
        if bug_id in bug_data or not changes:
            continue
        last_score = last_scores.get(bug_id, Decimal(0))
        if last_score == 0:
            continue
        change = changes[-1]
        if ChangeKey(change.who, change.change_time) in recorded_changes.get(
            bug_id, set()
        ):
            logging.warning(
                f"Already recorded a change for removed bug {bug_id} from {change.who} at {change.change_time}, skipping"
            )
            continue
        logging.info(f"Bug {bug_id} is no longer imported, removing score {last_score}")
        rv[bug_id] = [
            ScoreChange(
                who=change.who,
                change_time=change.change_time,
                old_score=last_score,
                new_score=Decimal(0),
                score_delta=-last_score,
                reasons=["site-report-removed"],
            )
        ]
    return rv


def insert_score_changes(
    client: BigQuery,
    score_changes: Mapping[int, Sequence[ScoreChange]],
    changes_table: TableSchema,
    overwrite: bool = False,
) -> None:
    rows: list[dict[str, Json]] = []
    for bug_id, changes in score_changes.items():
        for change in changes:
            rows.append(
                {
                    "number": bug_id,
                    "who": change.who,
                    "change_time": change.change_time.isoformat(),
                    "old_score": str(change.old_score),
                    "new_score": str(change.new_score),
                    "score_delta": str(change.score_delta),
                    "reasons": change.reasons,
                }
            )
    client.write_table(changes_table, changes_table.schema, rows, overwrite=overwrite)


def update_metric_changes(project: Project, client: BigQuery, recreate: bool) -> None:
    changes_table = project["webcompat_knowledge_base"][
        "webcompat_topline_metric_changes"
    ].table()
    last_recorded_date = (
        get_last_recorded_date(client, changes_table)
        if not recreate
        else MIN_CHANGE_DATE
    )
    logging.info(f"Last change time {last_recorded_date}")
    changes_by_bug = get_bug_changes(project, client, last_recorded_date)
    if not changes_by_bug:
        logging.info("No bug changes found")
        return
    current_bug_data = get_bugs(
        project, client, last_recorded_date, iter(changes_by_bug.keys())
    )
    recorded_changes = (
        get_recorded_changes(client, changes_table, iter(changes_by_bug.keys()))
        if not recreate
        else {}
    )
    historic_states = bugs_historic_states(current_bug_data, changes_by_bug)
    current_scores = get_current_scores(project, client)
    historic_scores = compute_historic_scores(
        project, client, historic_states, current_scores
    )
    score_changes = compute_score_changes(
        changes_by_bug,
        current_bug_data,
        recorded_changes,
        historic_states,
        historic_scores,
        last_recorded_date,
    )
    # When recreating, removed bugs never get a score, so there's nothing to remove
    if not recreate:
        removed_bug_ids = changes_by_bug.keys() - current_bug_data.keys()
        last_scores = (
            get_last_recorded_scores(client, changes_table, iter(removed_bug_ids))
            if removed_bug_ids
            else {}
        )
        score_changes = {
            **score_changes,
            **compute_removed_bug_score_changes(
                changes_by_bug, current_bug_data, last_scores, recorded_changes
            ),
        }
    insert_score_changes(client, score_changes, changes_table, overwrite=recreate)


class MetricChangesJob(EtlJob):
    name = "metric-changes"

    def default_dataset(self, context: Context) -> str:
        return "webcompat_knowledge_base"

    @classmethod
    def add_arguments(cls, parser: argparse.ArgumentParser) -> None:
        group = parser.add_argument_group(
            title="Metric Changes", description="Metric changes arguments"
        )
        group.add_argument(
            "--metric-changes-recreate",
            action="store_true",
            dest="recreate_metric_changes",
            help="Delete and recreate changes table from scratch",
        )

    def main(self, context: Context) -> None:
        update_metric_changes(
            context.project, context.bq_client, context.args.recreate_metric_changes
        )
