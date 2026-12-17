import argparse
import html
import itertools
import logging
import os
from abc import ABC, abstractmethod
from collections import defaultdict
from collections.abc import Callable, Iterable, Mapping, MutableMapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import (
    Annotated,
    Literal,
    Optional,
    Self,
)
from uuid import UUID

import filetype
import httpx
from bugdantic import bugzilla, userstory
from google.cloud import bigquery
from pydantic import BaseModel, Field, RootModel

from ..base import Context, EtlJob
from ..bqhelpers import BigQuery
from ..hackbot import (
    ArtifactRef,
    BaseSummary,
    CreateRequest,
    ErrorSummary,
    Hackbot,
    HackbotAgentResult,
    HackbotConfig,
    Json,
    RunAction,
    RunDoc,
    RunSummary,
)
from ..projectdata import Project


class RunInfo(BaseModel):
    agent: str
    task_name: str
    source_key: str
    source_time: Optional[datetime]
    updated: bool


@dataclass(frozen=True)
class RunKey:
    agent: str
    task_name: str
    source_key: str
    run_key: str


class AttachmentData(BaseModel):
    file_name: str
    content_type: Optional[str]
    url: str


class NewBugInfo(BaseModel):
    number: int
    title: str
    url: str
    keywords: list[str]
    whiteboard: str
    user_story: str
    creation_time: datetime
    # Runs scheduled before this field existed don't have it in request_data
    source_time: Optional[datetime] = None
    comments: list[str] = []
    attachments: list[AttachmentData] = []


class BugLiveState(BaseModel):
    id: int
    groups: list[str] = []
    keywords: list[str] = []
    resolution: str = ""
    whiteboard: str = ""


class ScheduledRun(BaseModel):
    run_id: UUID
    agent: str
    task_name: str
    source_key: str
    run_key: str
    source_time: datetime
    requested_at: datetime
    request_data: Json
    extra_data: Mapping[str, Json]

    def full_key(self) -> RunKey:
        return RunKey(
            agent=self.agent,
            task_name=self.task_name,
            source_key=self.source_key,
            run_key=self.run_key,
        )

    def to_json(self) -> Mapping[str, Json]:
        rv = self.model_dump(mode="json")
        rv["source_time"] = self.source_time.replace(tzinfo=None).isoformat()
        rv["requested_at"] = self.requested_at.replace(tzinfo=None).isoformat()
        return rv


class CompleteRun(BaseModel):
    run_id: UUID
    status: str
    created_at: datetime
    completed_at: datetime
    execution_name: Optional[str]
    results_prefix: str
    summary: Optional[RunSummary]
    artifacts: list[ArtifactRef]
    error: Optional[str]
    action_count: int = 0

    @classmethod
    def from_rundoc(cls, src: RunDoc) -> Self:
        return cls(
            run_id=src.run_id,
            status=src.status,
            created_at=src.created_at,
            completed_at=src.updated_at,
            execution_name=src.execution_name,
            results_prefix=src.results_prefix,
            summary=src.summary,
            artifacts=src.artifacts[:],
            error=src.error,
            # Only store count here as actions are fetched separately
            action_count=len(src.summary.actions) if src.summary else 0,
        )

    def to_json(self) -> Mapping[str, Json]:
        rv = self.model_dump(mode="json", exclude={"summary": {"actions"}})
        rv["created_at"] = self.created_at.replace(tzinfo=None).isoformat()
        rv["completed_at"] = self.completed_at.replace(tzinfo=None).isoformat()
        return rv


class RunNeedingActions(BaseModel):
    run_id: UUID
    action_count: int


class ActionRecord(RunAction):
    run_id: UUID

    def to_json(self) -> Mapping[str, Json]:
        rv = self.model_dump(mode="json")
        if self.applied_at is not None:
            rv["applied_at"] = self.applied_at.replace(tzinfo=None).isoformat()
        return rv


class TestPlanResult(BaseModel):
    is_webcompat: bool
    affects_platforms: list[str]
    affects_os: Optional[Literal["all"] | list[str]]
    affects_channels: list[str]


class ReproductionResult(BaseModel):
    reproduced: bool
    failure_reason: Optional[str]


class ReproResult(BaseModel):
    reproduced: bool
    summary: str
    steps: str
    failure_reason: Optional[str] = None
    screenshot_url: Optional[str] = None
    script_url: Optional[str] = None
    plan_result: Optional[TestPlanResult] = None
    reproductions: list[tuple[str, ReproductionResult]] = []
    chrome_mask_fixed: Optional[bool] = None


class AutowebcompatRequest(CreateRequest):
    """hackbot parameters shared by all agents."""

    model: Optional[str] = None
    max_turns: Optional[int] = None
    effort: Optional[str] = None
    runner: Optional[str] = None


class AutowebcompatReproRequest(AutowebcompatRequest):
    bug_data: str
    bug_id: Optional[int] = None
    agent: str = "autowebcompat-repro"


class AutowebcompatDiagnosisRequest(AutowebcompatRequest):
    bug_id: int
    agent: str = "autowebcompat-diagnosis"


class AutowebcompatInterventionRequest(AutowebcompatRequest):
    bug_id: int
    agent: str = "autowebcompat-intervention"


class WebcompatReproResult(HackbotAgentResult):
    result: Optional[ReproResult] = None


class ReproResultSummary(BaseSummary):
    findings: WebcompatReproResult


ReproSummary = RootModel[
    Annotated[ReproResultSummary | ErrorSummary, Field(discriminator="status")]
]


class DiagnosisResult(BaseModel):
    reproduced: bool
    failure_reason: Optional[str] = None
    root_cause: Optional[str] = None
    evidence: Optional[str] = None
    testcase_url: Optional[str] = None


class WebcompatDiagnosisResult(HackbotAgentResult):
    result: Optional[DiagnosisResult] = None
    start_time: Optional[datetime] = None
    end_time: Optional[datetime] = None


class DiagnosisResultSummary(BaseSummary):
    findings: WebcompatDiagnosisResult


DiagnosisSummary = RootModel[
    Annotated[DiagnosisResultSummary | ErrorSummary, Field(discriminator="status")]
]


class BugRef(BaseModel):
    """Request data for agents that only need the bug number."""

    number: int
    source_time: datetime


class DiagnosisBugInfo(BugRef):
    pass


class InterventionBugInfo(BugRef):
    pass


class InterventionResult(BaseModel):
    wrote_intervention: bool
    fixed_with_intervention: bool
    build_succeeded: bool
    failure_reason: Optional[str] = None
    summary: str


class WebcompatInterventionResult(HackbotAgentResult):
    result: Optional[InterventionResult] = None
    start_time: Optional[datetime] = None
    end_time: Optional[datetime] = None


class InterventionResultSummary(BaseSummary):
    findings: WebcompatInterventionResult


InterventionSummary = RootModel[
    Annotated[InterventionResultSummary | ErrorSummary, Field(discriminator="status")]
]


class PostedComment(BaseModel):
    """A comment posted to a bug by autowebcompat"""

    comment_id: int
    bug_number: int
    run_id: UUID

    def to_json(self) -> Mapping[str, Json]:
        return self.model_dump(mode="json")


class BigQueryService:
    # Don't schedule anything from backlogs/revisit runs while this many runs are still in flight
    max_queue_length = 2
    # and add at most batch_size per run
    batch_size = 3
    # Runs in flight longer than this value are assumed stuck and don't count
    # towards in flight limit
    queue_max_age_hours = 6

    def __init__(
        self, project: Project, bq_client: BigQuery, bz_client: bugzilla.Bugzilla
    ):
        self.project = project
        self.bq_client = bq_client
        self.bz_client = bz_client
        self.run_info_table = project["autowebcompat"]["import_runs"].table()
        self.scheduled_table = project["autowebcompat"]["hackbot_scheduled"].table()
        self.completed_table = project["autowebcompat"]["hackbot_completed"].table()
        self.comment_table = project["autowebcompat"]["bugzilla_comments"].table()
        self.actions_table = project["autowebcompat"]["hackbot_actions"].table()

    def get_source_times(
        self,
    ) -> Mapping[tuple[str, str], Mapping[str, Optional[datetime]]]:
        rv: dict[tuple[str, str], dict[str, datetime]] = defaultdict(dict)
        rows = list(
            self.bq_client.query(f"""
    SELECT agent, task_name, source_key, MAX(source_time) AS source_time
    FROM `{self.run_info_table}`
    JOIN UNNEST(run_info) AS run_info
    GROUP BY agent, task_name, source_key
    """)
        )
        for item in rows:
            rv[(item.agent, item.task_name)][item.source_key] = item.source_time
        return rv

    def get_pending(self) -> list[UUID]:
        rows = self.bq_client.query(f"""
    SELECT run_id FROM `{self.scheduled_table}`
    EXCEPT DISTINCT
    SELECT run_id FROM `{self.completed_table}`
    """)
        return [UUID(item.run_id) for item in rows]

    def get_scheduled_by_uuid(
        self, run_uuids: Iterable[UUID]
    ) -> Mapping[UUID, ScheduledRun]:
        rows = self.bq_client.query(
            f"""
    SELECT * FROM `{self.scheduled_table}`
    WHERE run_id IN UNNEST(@run_ids)
    """,
            parameters=[
                bigquery.ArrayQueryParameter(
                    "run_ids", "STRING", [str(item) for item in run_uuids]
                )
            ],
        )
        return {
            UUID(row.run_id): ScheduledRun.model_validate(dict(row.items()))
            for row in rows
        }

    def get_scheduled_by_key(
        self,
        keys: Iterable[RunKey],
    ) -> set[RunKey]:
        query = f"""
    SELECT agent, task_name, source_key, run_key
    FROM `{self.scheduled_table}`
    JOIN UNNEST(@keys) AS key USING(agent, task_name, source_key, run_key)
    LEFT JOIN `{self.completed_table}` AS completed_runs USING(run_id)
    WHERE completed_runs.run_id IS NULL
    """
        rows = self.bq_client.query(
            query,
            parameters=[
                bigquery.ArrayQueryParameter(
                    "keys",
                    "RECORD",
                    [
                        bigquery.StructQueryParameter(
                            None,
                            bigquery.ScalarQueryParameter("agent", "STRING", key.agent),
                            bigquery.ScalarQueryParameter(
                                "task_name", "STRING", key.task_name
                            ),
                            bigquery.ScalarQueryParameter(
                                "source_key", "STRING", key.source_key
                            ),
                            bigquery.ScalarQueryParameter(
                                "run_key", "STRING", key.run_key
                            ),
                        )
                        for key in keys
                    ],
                ),
            ],
        )
        return {
            RunKey(item.agent, item.task_name, item.source_key, item.run_key)
            for item in rows
        }

    def get_new_bugs(
        self,
        created_since: Optional[datetime],
    ) -> Mapping[int, NewBugInfo]:
        bugs_query = f"""
    SELECT
      number, title, url, keywords, whiteboard, user_story_raw as user_story, creation_time,
      CAST(IFNULL(last_change_time, creation_time) AS DATETIME) AS source_time
    FROM `{self.project["webcompat_knowledge_base"]["site_reports"]}` as bugs
    WHERE
      resolution = "" AND
      whiteboard NOT LIKE "%[autowebcompat:processed]%" AND
      number NOT IN (
        SELECT CAST(JSON_VALUE(extra_data, "$.bug_id") AS INT64)
        FROM `{self.scheduled_table}`
        WHERE
          agent = @agent AND
          source_key = "bugzilla:creation" AND
          JSON_VALUE(extra_data, "$.bug_id") IS NOT NULL
      ) AND
      (
        (@created_since IS NOT NULL AND CAST(creation_time AS DATETIME) > @created_since) OR
        (
          @created_since IS NULL AND
          CAST(creation_time AS DATETIME) >= DATETIME_SUB(CURRENT_DATETIME(), INTERVAL 1 WEEK)
        )
      )
    """
        bug_rows = self.bq_client.query(
            bugs_query,
            parameters=[
                bigquery.ScalarQueryParameter("agent", "STRING", ReproTask.agent),
                bigquery.ScalarQueryParameter(
                    "created_since", "DATETIME", created_since
                ),
            ],
        )
        return self.add_bugzilla_data(
            {
                row.number: NewBugInfo.model_validate(dict(row.items()))
                for row in bug_rows
            }
        )

    def available_slots(self, also_queued: str = "0") -> str:
        return f"""available_slots AS (
      SELECT LEAST(
        {self.batch_size},
        {self.max_queue_length}
          - (
            SELECT COUNT(*)
            FROM `{self.scheduled_table}` AS scheduled
            LEFT JOIN `{self.completed_table}` AS completed USING(run_id)
            WHERE
              completed.run_id IS NULL AND
              scheduled.requested_at >
                DATETIME_SUB(CURRENT_DATETIME(), INTERVAL {self.queue_max_age_hours} HOUR)
          )
          - ({also_queued})
      ) AS slots
    )"""

    def get_backlog_bugs(
        self,
        latest_new_bugs_repro_run: Optional[datetime],
    ) -> Mapping[int, NewBugInfo]:
        """Bugs to reproduce from the backlog, highest impact score first."""
        exclude_agents = [ReproTask.agent, DiagnosisTask.agent]

        bugs_query = f"""
    WITH {self.available_slots()}
    SELECT
      number, title, url, keywords, whiteboard, user_story_raw as user_story, creation_time,
      CAST(IFNULL(last_change_time, creation_time) AS DATETIME) AS source_time
    FROM `{self.project["webcompat_knowledge_base"]["scored_site_reports"]}` as bugs
    WHERE
      resolution = "" AND
      whiteboard NOT LIKE "%[autowebcompat:processed]%" AND
      (
        "webcompat:platform-bug" NOT IN UNNEST(keywords) OR
        "webcompat:needs-sitepatch" IN UNNEST(keywords)
      ) AND
      "webcompat:sitepatch-applied" NOT IN UNNEST(keywords) AND
      "mozilla-employee-confidential" NOT IN UNNEST(access_groups) AND
      CAST(creation_time AS DATETIME) <= IFNULL(
        @latest_new_bugs_repro_run, DATETIME_SUB(CURRENT_DATETIME(), INTERVAL 1 WEEK)
      ) AND
      -- Bugs that agents have scheduled to reproduce or diagnose are excluded,
      -- whether the runs completed or are still in flight
      number NOT IN (
        SELECT CAST(JSON_VALUE(extra_data, "$.bug_id") AS INT64)
        FROM `{self.scheduled_table}`
        WHERE
          agent IN UNNEST(@exclude_agents) AND
          STARTS_WITH(source_key, "bugzilla:") AND
          JSON_VALUE(extra_data, "$.bug_id") IS NOT NULL
      )
    QUALIFY
      ROW_NUMBER() OVER (ORDER BY score DESC, number ASC) <=
        (SELECT slots FROM available_slots)
    ORDER BY score DESC, number ASC
    """
        bug_rows = self.bq_client.query(
            bugs_query,
            parameters=[
                bigquery.ArrayQueryParameter(
                    "exclude_agents", "STRING", exclude_agents
                ),
                bigquery.ScalarQueryParameter(
                    "latest_new_bugs_repro_run", "DATETIME", latest_new_bugs_repro_run
                ),
            ],
        )
        return self.add_bugzilla_data(
            {
                row.number: NewBugInfo.model_validate(dict(row.items()))
                for row in bug_rows
            }
        )

    def get_revisit_bugs(self) -> Mapping[int, NewBugInfo]:
        """Bugs whose latest repro succeeded over a month ago, to check they
        still reproduce."""

        bugs_query = f"""
    WITH {self.available_slots()},
    bug_runs AS (
      SELECT
        CAST(JSON_VALUE(scheduled.extra_data, "$.bug_id") AS INT64) AS number,
        scheduled.agent,
        completed.completed_at,
        completed.run_id IS NOT NULL AS is_complete,
        IFNULL(
          completed.summary.status = "ok" AND
            JSON_VALUE(completed.summary.findings, "$.result.reproduced") = "true",
          FALSE
        ) AS reproduced
      FROM `{self.scheduled_table}` AS scheduled
      LEFT JOIN `{self.completed_table}` AS completed USING(run_id)
      WHERE JSON_VALUE(scheduled.extra_data, "$.bug_id") IS NOT NULL
    ),
    -- Each bug's most recent completed repro, and whether it reproduced
    latest_repro AS (
      SELECT number, reproduced, completed_at AS last_repro_date
      FROM bug_runs
      WHERE agent = @repro_agent AND is_complete
      QUALIFY ROW_NUMBER() OVER (PARTITION BY number ORDER BY completed_at DESC) = 1
    ),
    in_flight_bugs AS (
      SELECT DISTINCT number FROM bug_runs WHERE NOT is_complete
    )
    SELECT
      number, title, url, keywords, whiteboard, user_story_raw AS user_story, creation_time,
      CAST(IFNULL(last_change_time, creation_time) AS DATETIME) AS source_time
    FROM `{self.project["webcompat_knowledge_base"]["scored_site_reports"]}`
    JOIN latest_repro USING(number)
    LEFT JOIN in_flight_bugs USING(number)
    WHERE
      resolution = "" AND
      "mozilla-employee-confidential" NOT IN UNNEST(access_groups) AND
      "webcompat:sitepatch-applied" NOT IN UNNEST(keywords) AND
      "webcompat:needs-sitepatch" NOT IN UNNEST(keywords) AND
      latest_repro.reproduced AND
      last_repro_date < DATETIME_SUB(CURRENT_DATETIME(), INTERVAL 1 MONTH) AND
      in_flight_bugs.number IS NULL
    QUALIFY
      ROW_NUMBER() OVER (
        ORDER BY IFNULL(is_core, FALSE) DESC, last_repro_date ASC, number ASC
      ) <= (SELECT slots FROM available_slots)
    """
        bug_rows = self.bq_client.query(
            bugs_query,
            parameters=[
                bigquery.ScalarQueryParameter("repro_agent", "STRING", ReproTask.agent),
            ],
        )
        return self.filter_repro_ready(
            self.add_bugzilla_data(
                {
                    row.number: NewBugInfo.model_validate(dict(row.items()))
                    for row in bug_rows
                }
            )
        )

    def get_repro_retry_bugs(self) -> Mapping[int, NewBugInfo]:
        bugs_query = f"""
    WITH {self.available_slots()},
    bug_runs AS (
      SELECT
        CAST(JSON_VALUE(scheduled.extra_data, "$.bug_id") AS INT64) AS number,
        scheduled.agent,
        scheduled.task_name,
        scheduled.requested_at,
        completed.run_id IS NOT NULL AS is_complete,
        JSON_VALUE(completed.summary.findings, "$.result.failure_reason") AS failure_reason
      FROM `{self.scheduled_table}` AS scheduled
      LEFT JOIN `{self.completed_table}` AS completed USING(run_id)
      WHERE JSON_VALUE(scheduled.extra_data, "$.bug_id") IS NOT NULL
    ),
    latest_repro AS (
      SELECT number, task_name, failure_reason
      FROM bug_runs
      WHERE agent = @repro_agent
      QUALIFY ROW_NUMBER() OVER (PARTITION BY number ORDER BY requested_at DESC) = 1
    ),
    in_flight_bugs AS (
      SELECT DISTINCT number FROM bug_runs WHERE NOT is_complete
    )
    SELECT
      number, title, url, keywords, whiteboard, user_story_raw AS user_story, creation_time,
      CAST(IFNULL(last_change_time, creation_time) AS DATETIME) AS source_time
    FROM `{self.project["webcompat_knowledge_base"]["scored_site_reports"]}`
    JOIN latest_repro USING(number)
    LEFT JOIN in_flight_bugs USING(number)
    WHERE
      resolution = "" AND
      "mozilla-employee-confidential" NOT IN UNNEST(access_groups) AND
      "webcompat:sitepatch-applied" NOT IN UNNEST(keywords) AND
      "webcompat:needs-sitepatch" NOT IN UNNEST(keywords) AND
      latest_repro.failure_reason = "unsupported_android" AND
      latest_repro.task_name != @retry_task AND
      in_flight_bugs.number IS NULL
    QUALIFY
      ROW_NUMBER() OVER (ORDER BY score DESC, number ASC) <=
        (SELECT slots FROM available_slots)
    """
        bug_rows = self.bq_client.query(
            bugs_query,
            parameters=[
                bigquery.ScalarQueryParameter("repro_agent", "STRING", ReproTask.agent),
                bigquery.ScalarQueryParameter(
                    "retry_task", "STRING", RetryFailedReproTask.task_name
                ),
            ],
        )
        return self.filter_repro_ready(
            self.add_bugzilla_data(
                {
                    row.number: NewBugInfo.model_validate(dict(row.items()))
                    for row in bug_rows
                }
            )
        )

    def filter_repro_ready(
        self, bugs: Mapping[int, NewBugInfo]
    ) -> Mapping[int, NewBugInfo]:

        def ready(bug: BugLiveState) -> bool:
            if {"webcompat:needs-sitepatch", "webcompat:sitepatch-applied"} & set(
                bug.keywords
            ):
                logging.info(f"Bug {bug.id} has a sitepatch keyword, skipping")
                return False

            requested = [
                token
                for token in (
                    ReproTask.whiteboard_request_token,
                    DiagnosisTask.whiteboard_request_token,
                    InterventionTask.whiteboard_request_token,
                )
                if token in bug.whiteboard
            ]
            if requested:
                logging.info(f"Bug {bug.id} has {', '.join(requested)}, skipping")
                return False
            return True

        return self.filter_live(bugs, ready)

    def add_bugzilla_data(
        self, bugs: dict[int, NewBugInfo]
    ) -> Mapping[int, NewBugInfo]:
        """Fill in comments and attachments from live Bugzilla data, dropping
        any moco-confidential bugs."""
        bug_ids = list(bugs.keys())
        if not bug_ids:
            return bugs
        fields = ["id", "groups", "comments", "attachments", "cf_user_story"]
        try:
            results = list(self.bz_client.bugs(bug_ids, include_fields=fields))
        except Exception as e:
            # Bugzilla fails the whole request if it can't load the content of
            # deleted attachments. Fetch the bugs one at a time so we only lose
            # the attachments of the bug that's actually broken.
            logging.warning(f"Fetching bugs failed, trying one at a time: {e}")
            without_attachments = [item for item in fields if item != "attachments"]
            results = []
            for bug_id in bug_ids:
                try:
                    results.extend(self.bz_client.bugs([bug_id], include_fields=fields))
                except Exception:
                    logging.warning(
                        f"Fetching bug {bug_id} failed, trying without attachments"
                    )
                    try:
                        results.extend(
                            self.bz_client.bugs(
                                [bug_id], include_fields=without_attachments
                            )
                        )
                    except Exception as bug_error:
                        logging.error(f"Skipping bug {bug_id}: {bug_error}")
                        del bugs[bug_id]

        for result in results:
            assert result.id is not None
            # Do not include moco-confidential bugs
            if result.groups and "mozilla-employee-confidential" in result.groups:
                del bugs[result.id]
                continue

            bug = bugs[result.id]
            if result.comments:
                bug.comments = [
                    item.text for item in result.comments if item.text is not None
                ]
            if result.attachments:
                bug.attachments = [
                    AttachmentData(
                        file_name=attachment.file_name,
                        content_type=attachment.content_type,
                        url=f"https://bugzilla.mozilla.org/attachment.cgi?id={attachment.id}",
                    )
                    for attachment in result.attachments
                    if attachment.file_name is not None
                ]

        return bugs

    def get_bugs_with_whiteboard_token(
        self, whiteboard_token: str, include_extra_data: bool = True
    ) -> Mapping[int, NewBugInfo]:
        """Bugs with a specific token on the whiteboard"""
        query = f"""
    SELECT
      number, title, url, keywords, whiteboard, user_story_raw as user_story, creation_time,
      CAST(IFNULL(last_change_time, creation_time) AS DATETIME) AS source_time
    FROM `{self.project["webcompat_knowledge_base"]["site_reports"]}`
    WHERE
      resolution = "" AND
      whiteboard LIKE @token_pattern
    """
        rows = self.bq_client.query(
            query,
            parameters=[
                bigquery.ScalarQueryParameter(
                    "token_pattern", "STRING", f"%{whiteboard_token}%"
                )
            ],
        )
        bugs = {
            row.number: NewBugInfo.model_validate(dict(row.items())) for row in rows
        }
        if not bugs:
            return {}

        if include_extra_data:
            self.add_bugzilla_data(bugs)

        # site_reports is only as fresh as the last Bugzilla import, so confirm
        # against live data that the token is still there before dispatching:
        # a previous run may already have consumed it. Also drop bugs Bugzilla
        # doesn't return, or that are moco-confidential.
        def has_token(bug: BugLiveState) -> bool:
            if whiteboard_token in bug.whiteboard:
                return True
            logging.info(f"Bug {bug.id} no longer has {whiteboard_token}, skipping")
            return False

        return self.filter_live(bugs, has_token)

    def get_sitepatch_bugs(
        self,
    ) -> tuple[Mapping[int, NewBugInfo], Mapping[int, NewBugInfo]]:
        """needs-sitepatch bugs ready for an intervention, as (new, backlog).

        New bugs got the keyword in the last day and are all returned. Backlog
        bugs that got it earlier are queued."""

        query = f"""
    WITH
    keyword_added AS (
      SELECT number, CAST(MAX(change_time) AS DATETIME) AS added_time
      FROM `{self.project["webcompat_knowledge_base"]["bugs_history"]}`
      JOIN UNNEST(changes) AS change
      WHERE
        change.field_name = "keywords" AND
        @keyword IN (
          SELECT TRIM(keyword) FROM UNNEST(SPLIT(change.added, ",")) AS keyword
        )
      GROUP BY number
    ),
    bug_runs AS (
      SELECT
        CAST(JSON_VALUE(scheduled.extra_data, "$.bug_id") AS INT64) AS number,
        scheduled.agent,
        scheduled.requested_at,
        completed.run_id IS NOT NULL AS is_complete,
        IFNULL(
          completed.summary.status = "ok" AND
            JSON_VALUE(completed.summary.findings, "$.result.reproduced") = "true" AND
            JSON_VALUE(completed.summary.findings, "$.result.script_url") IS NOT NULL,
          FALSE
        ) AS reproduced_with_script
      FROM `{self.scheduled_table}` AS scheduled
      LEFT JOIN `{self.completed_table}` AS completed USING(run_id)
      WHERE JSON_VALUE(scheduled.extra_data, "$.bug_id") IS NOT NULL
    ),
    -- Outcome of each bug's most recent completed repro
    latest_repro AS (
      SELECT number, reproduced_with_script
      FROM bug_runs
      WHERE agent = @repro_agent AND is_complete
      QUALIFY ROW_NUMBER() OVER (PARTITION BY number ORDER BY requested_at DESC) = 1
    ),
    -- Exclude bugs that had an intervention, or have a repro or diagnosis in flight
    excluded AS (
      SELECT DISTINCT number
      FROM bug_runs
      WHERE
        agent = @intervention_agent OR
        (agent IN (@repro_agent, @diagnosis_agent) AND NOT is_complete)
    ),
    candidates AS (
      SELECT
        number, title, url, keywords, whiteboard, user_story_raw AS user_story,
        creation_time, keyword_added.added_time AS source_time, score,
        IFNULL(is_core, FALSE) AS is_core,
        keyword_added.added_time <=
          DATETIME_SUB(CURRENT_DATETIME(), INTERVAL 1 DAY) AS is_backlog
      FROM `{self.project["webcompat_knowledge_base"]["scored_site_reports"]}`
      JOIN keyword_added USING(number)
      JOIN latest_repro USING(number)
      LEFT JOIN excluded USING(number)
      WHERE
        resolution = "" AND
        @keyword IN UNNEST(keywords) AND
        "mozilla-employee-confidential" NOT IN UNNEST(access_groups) AND
        latest_repro.reproduced_with_script AND
        excluded.number IS NULL
    ),
    -- Backlog bugs only get the slots left after this run's new bugs
    {self.available_slots("SELECT COUNT(*) FROM candidates WHERE NOT is_backlog")}
    SELECT * FROM candidates WHERE NOT is_backlog
    UNION ALL
    (
      SELECT * FROM candidates
      WHERE is_backlog
      QUALIFY ROW_NUMBER() OVER (ORDER BY is_core DESC, score DESC, number ASC) <=
        (SELECT slots FROM available_slots)
    )
    """
        rows = list(
            self.bq_client.query(
                query,
                parameters=[
                    bigquery.ScalarQueryParameter(
                        "keyword", "STRING", "webcompat:needs-sitepatch"
                    ),
                    bigquery.ScalarQueryParameter(
                        "repro_agent", "STRING", ReproTask.agent
                    ),
                    bigquery.ScalarQueryParameter(
                        "diagnosis_agent", "STRING", DiagnosisTask.agent
                    ),
                    bigquery.ScalarQueryParameter(
                        "intervention_agent", "STRING", InterventionTask.agent
                    ),
                ],
            )
        )

        def has_keyword(bug: BugLiveState) -> bool:
            if "webcompat:needs-sitepatch" in bug.keywords:
                return True
            logging.info(
                f"Bug {bug.id} no longer has webcompat:needs-sitepatch, skipping"
            )
            return False

        live = self.filter_live(
            {row.number: NewBugInfo.model_validate(dict(row.items())) for row in rows},
            has_keyword,
        )
        new = {
            row.number: live[row.number]
            for row in rows
            if not row.is_backlog and row.number in live
        }
        backlog = {
            row.number: live[row.number]
            for row in rows
            if row.is_backlog and row.number in live
        }
        return new, backlog

    def filter_live(
        self,
        bugs: Mapping[int, NewBugInfo],
        is_ready: Callable[[BugLiveState], bool],
    ) -> dict[int, NewBugInfo]:
        if not bugs:
            return {}
        rv = {}
        for bug in self.bz_client.bugs_as(list(bugs.keys()), BugLiveState):
            if "mozilla-employee-confidential" in bug.groups:
                continue
            if bug.resolution:
                logging.info(f"Bug {bug.id} is resolved, skipping")
                continue
            if not is_ready(bug):
                continue
            rv[bug.id] = bugs[bug.id]
        return rv

    def insert_new_runs(self, new_runs: Iterable[ScheduledRun]) -> None:
        rows = [item.to_json() for item in new_runs]
        self.bq_client.insert_rows(self.scheduled_table, rows)

    def insert_complete_runs(self, complete_runs: Iterable[RunDoc]) -> None:
        rows = [CompleteRun.from_rundoc(item).to_json() for item in complete_runs]
        self.bq_client.insert_rows(self.completed_table, rows)

    def get_runs_needing_actions(self) -> list[RunNeedingActions]:
        """Runs that recorded actions, which haven't been stored yet.

        Hackbot applies a run's actions after the run completes, so we fetch them
        separately, and only store them once they've all been recorded and applied
        (or failed), so stored actions are final. Runs that aren't done yet, or whose
        fetch failed, are fetched again on the next job run, until they're done.
        """
        rows = self.bq_client.query(f"""
    SELECT completed.run_id, completed.action_count
    FROM `{self.completed_table}` AS completed
    LEFT JOIN `{self.actions_table}` AS actions USING(run_id)
    WHERE
      completed.status = "succeeded" AND
      completed.action_count > 0 AND
      actions.run_id IS NULL
    """)
        return [RunNeedingActions.model_validate(dict(row.items())) for row in rows]

    def insert_run_actions(self, run_actions: Iterable[ActionRecord]) -> None:
        rows = [item.to_json() for item in run_actions]
        self.bq_client.insert_rows(self.actions_table, rows)

    def insert_comment_records(self, posted_comments: Iterable[PostedComment]) -> None:
        rows = [item.to_json() for item in posted_comments]
        self.bq_client.insert_rows(self.comment_table, rows)

    def record_update(self, run_infos: Iterable[RunInfo]) -> None:
        self.bq_client.insert_query(
            self.run_info_table,
            columns=[item.name for item in self.run_info_table.fields],
            query="SELECT CURRENT_DATETIME() as run_at, @run_infos AS run_info",
            parameters=[
                bigquery.ArrayQueryParameter(
                    "run_infos",
                    "RECORD",
                    [
                        bigquery.StructQueryParameter(
                            None,
                            bigquery.ScalarQueryParameter(
                                "agent", "STRING", run_info.agent
                            ),
                            bigquery.ScalarQueryParameter(
                                "task_name", "STRING", run_info.task_name
                            ),
                            bigquery.ScalarQueryParameter(
                                "source_key", "STRING", run_info.source_key
                            ),
                            bigquery.ScalarQueryParameter(
                                "source_time", "DATETIME", run_info.source_time
                            ),
                        )
                        for run_info in run_infos
                    ],
                ),
            ],
        )


def poll_pending(
    hackbot_client: Hackbot, run_uuids: list[UUID]
) -> tuple[Mapping[UUID, RunDoc], list[UUID]]:
    complete_runs = {}
    failed = []
    for run_uuid in run_uuids:
        try:
            run_data, complete = hackbot_client.poll_run(run_uuid)
        except Exception as e:
            logging.error(f"Checking pending run failed: {e}")
            failed.append(run_uuid)
        else:
            if complete:
                complete_runs[run_data.run_id] = run_data
    return complete_runs, failed


def fetch_actions(
    hackbot_client: Hackbot, runs: Iterable[RunNeedingActions]
) -> list[ActionRecord]:
    rv: list[ActionRecord] = []
    for run in runs:
        try:
            actions = hackbot_client.get_run_actions(run.run_id)
        except Exception as e:
            # Nothing is stored, so it's retried on the next run
            logging.warning(f"Fetching actions of run {run.run_id} failed: {e}")
            continue
        done = len(actions) == run.action_count and all(
            action.status != "pending" for action in actions
        )
        if not done:
            logging.info(f"Actions of run {run.run_id} not applied yet")
            continue
        rv.extend(
            ActionRecord(run_id=run.run_id, **action.model_dump()) for action in actions
        )
    return rv


class BugUpdate:
    def __init__(self, bug: bugzilla.Bug):
        assert bug.id is not None
        self.bug = bug
        self.bug_id: int = bug.id
        self._whiteboard_tokens: dict[str, bool] = {}
        self._user_story: dict[str, Optional[str]] = {}
        self._attachments: list[bugzilla.AttachmentCreate] = []
        self._comment: Optional[bugzilla.CommentCreate] = None
        self.run_id: Optional[UUID] = None

    def get_updates(
        self,
    ) -> tuple[
        Optional[bugzilla.BugUpdate],
        Optional[bugzilla.CommentCreate],
        list[bugzilla.AttachmentCreate],
    ]:
        update: bugzilla.BugUpdate | None = bugzilla.BugUpdate(ids=[self.bug_id])
        assert update is not None
        self._update_whiteboard(update)
        self._update_user_story(update)
        update_fields = update.model_dump(exclude_none=True).keys() - {
            "ids",
            "id_or_alias",
        }
        if not update_fields:
            update = None
        return update, self._comment, self._attachments

    def add_whiteboard(self, tokens: list[str]) -> None:
        for token in tokens:
            self._whiteboard_tokens[token] = True

    def remove_whiteboard(self, tokens: list[str]) -> None:
        for token in tokens:
            self._whiteboard_tokens[token] = False

    def set_user_story(self, key_values: Mapping[str, Optional[str]]) -> None:
        self._user_story.update(key_values)

    def set_comment(self, comment: str) -> None:
        if self._comment is not None:
            raise ValueError("Tried to add multiple comments to a bug")
        self._comment = bugzilla.CommentCreate(comment=comment)

    def add_attachment(
        self,
        data: bytes | str,
        file_name: str,
        summary: str,
        comment: Optional[str],
        content_type: str,
    ) -> None:
        self._attachments.append(
            bugzilla.AttachmentCreate.from_raw_data(
                ids=[self.bug_id],
                data=data,
                file_name=file_name,
                summary=summary,
                comment=comment,
                content_type=content_type,
            )
        )

    def _update_whiteboard(self, update: bugzilla.BugUpdate) -> None:
        for token, add in self._whiteboard_tokens.items():
            current_whiteboard = (
                update.whiteboard
                if update.whiteboard is not None
                else self.bug.whiteboard
            )
            assert current_whiteboard is not None
            if add and token not in current_whiteboard:
                update.whiteboard = current_whiteboard + token
            elif not add and token in current_whiteboard:
                update.whiteboard = current_whiteboard.replace(token, "")

    def _update_user_story(self, update: bugzilla.BugUpdate) -> None:
        current_user_story = (
            update.cf_user_story
            if update.cf_user_story is not None
            else self.bug.cf_user_story
        )
        if current_user_story is not None:
            current_fields = userstory.parse_as_dict(current_user_story)
        else:
            current_fields = {}
        changes = []
        for key, value in self._user_story.items():
            if key in current_fields:
                current_value = current_fields[key]
                if value is None:
                    if isinstance(current_value, str):
                        changes.append(
                            userstory.UserStoryChange.delete(key, current_value)
                        )
                    elif isinstance(current_value, list):
                        for val in current_value:
                            changes.append(userstory.UserStoryChange.delete(key, val))
                elif isinstance(current_value, list):
                    if value not in current_value:
                        changes.append(userstory.UserStoryChange.append(key, value))
                else:
                    changes.append(
                        userstory.UserStoryChange.replace(key, current_value, value)
                    )
            else:
                if value is not None:
                    changes.append(userstory.UserStoryChange.append(key, value))

        new_value = userstory.update(current_user_story or "", changes)
        if new_value is not None:
            update.cf_user_story = new_value


class Updater(ABC):
    """Base class for updating a specific data source based on hackbot tasks.

    For example specific subclasses might implementing updates for different
    bug trackers, or just for writing results to the console."""

    @abstractmethod
    def fetch_data(self) -> None:
        """Fetch any data required to perform updates
        e.g. the latest state of bugs that might be updated"""
        ...

    @abstractmethod
    def update(self) -> None:
        """Perform the update"""
        ...

    def record_updates(self, bq_service: BigQueryService) -> None:
        """Store a record of the updates that were performed"""


class BugzillaUpdater(Updater):
    def __init__(self, client: bugzilla.Bugzilla):
        self.client = client
        self.include_fields = {"id"}
        self.bug_ids: set[int] = set()
        self.bug_updates: dict[int, BugUpdate] = {}
        self.posted_comments: list[PostedComment] = []

    def add_include_fields(self, fields: Iterable[str]) -> None:
        self.include_fields |= set(fields)

    def add_bug_ids(self, bug_ids: Iterable[int]) -> None:
        self.bug_ids |= set(bug_ids)

    def fetch_data(self) -> None:
        for bug in self.client.bugs(
            bug_ids=list(self.bug_ids), include_fields=list(self.include_fields)
        ):
            assert bug.id is not None
            self.bug_updates[bug.id] = BugUpdate(bug)

    def update(self) -> None:
        for bug_id, bug_update in self.bug_updates.items():
            try:
                update, comment, attachments = bug_update.get_updates()
                if comment is not None:
                    assert bug_update.run_id is not None
                    comment_id = self.client.add_comment(bug_id, comment)
                    if comment_id is not None:
                        self.posted_comments.append(
                            PostedComment(
                                comment_id=comment_id,
                                bug_number=bug_id,
                                run_id=bug_update.run_id,
                            )
                        )
                if update:
                    self.client.update_bugs(update)
                for attachment in attachments:
                    self.client.create_attachment(attachment)
            except Exception as e:
                logging.error(f"Error posting hackbot result for {bug_id}: {e}")

    def record_updates(self, bq_service: BigQueryService) -> None:
        if self.posted_comments:
            bq_service.insert_comment_records(self.posted_comments)


def try_get_file(url: str, allowed_types: Optional[set[str]] = None) -> Optional[bytes]:
    try:
        resp = httpx.get(url, follow_redirects=True)
    except Exception:
        return None
    if resp.status_code != 200:
        return None
    data = resp.content
    if allowed_types:
        kind = filetype.guess(data)
        if kind is None or kind.mime not in allowed_types:
            return None
    return data


def format_user_story_value(value: str | list[str]) -> str:
    if isinstance(value, list):
        return ",".join(value)
    return value


@dataclass
class ScheduleRequest:
    source_key: str
    run_key: str
    request_data: BaseModel
    source_time: datetime
    extra_data: Optional[BaseModel] = None

    def full_key(self, agent: str, task_name: str) -> RunKey:
        return RunKey(
            agent=agent,
            task_name=task_name,
            source_key=self.source_key,
            run_key=self.run_key,
        )


class HackbotTask(ABC):
    """A base class for tasks that we want to run on hackbot e.g. reproducing an issue,
    diagnosing a bug.

    Each task run has a source_key identifying the data source and why the task was scheduled.
    It also has a run_key identifying the specific run of the task. The combination
    (agent, task_name, source_key, run_key) must be unique for any runnng task.
    """

    agent: str
    task_name: str

    def __init__(
        self,
        hackbot_client: Hackbot,
        bq_service: BigQueryService,
        source_times: Mapping[str, Optional[datetime]],
    ):
        self.hackbot_client = hackbot_client
        self.bq_service = bq_service
        self.source_times = source_times
        self.run_info: Optional[RunInfo] = None
        self.completed_runs: dict[UUID, tuple[ScheduledRun, RunDoc]] = {}
        self.scheduled: dict[str, list[ScheduledRun]] = defaultdict(list)

    def has_updates(self) -> bool:
        return bool(self.scheduled or self.completed_runs)

    def run_matches(self, run: ScheduledRun) -> bool:
        return (run.agent, run.task_name) == (self.agent, self.task_name)

    def take_completed_runs(
        self, complete_runs: MutableMapping[UUID, tuple[ScheduledRun, RunDoc]]
    ) -> None:
        for run_uuid, (scheduled_run, run_doc) in complete_runs.items():
            if self.run_matches(scheduled_run):
                self.completed_runs[run_uuid] = (scheduled_run, run_doc)
        for run_uuid in self.completed_runs:
            del complete_runs[run_uuid]

    def schedule(
        self, requests: Iterable[ScheduleRequest]
    ) -> Mapping[str, Sequence[ScheduledRun]]:
        scheduled_run_keys = self.bq_service.get_scheduled_by_key(
            [request.full_key(self.agent, self.task_name) for request in requests],
        )

        for request in requests:
            if (
                RunKey(self.agent, self.task_name, request.source_key, request.run_key)
                in scheduled_run_keys
            ):
                logging.info(
                    f"Already got a scheduled run for agent {self.agent}, task {self.task_name}, source {request.source_key}, run id {request.run_key}"
                )
                continue

            requested_at = datetime.now(tz=UTC)
            logging.info(
                f"Scheduling run with agent {self.agent}, task {self.task_name}, source {request.source_key}, run id {request.run_key}"
            )
            run_ref = self.hackbot_client.create_run(self.get_request_data(request))
            scheduled_run = ScheduledRun(
                run_id=run_ref.run_id,
                agent=self.agent,
                task_name=self.task_name,
                source_key=request.source_key,
                run_key=request.run_key,
                source_time=request.source_time,
                requested_at=requested_at,
                request_data=request.request_data.model_dump(mode="json"),
                extra_data=request.extra_data.model_dump(mode="json")
                if request.extra_data
                else {},
            )

            self.scheduled[request.source_key].append(scheduled_run)

        return self.scheduled

    def new_run_info(self) -> Mapping[str, RunInfo]:
        rv = {}
        for source_key, source_time in self.source_times.items():
            rv[source_key] = RunInfo(
                agent=self.agent,
                task_name=self.task_name,
                source_key=source_key,
                source_time=source_time,
                updated=False,
            )
        for source_key, runs in self.scheduled.items():
            rv[source_key] = RunInfo(
                agent=self.agent,
                task_name=self.task_name,
                source_key=source_key,
                source_time=max(run.source_time for run in runs),
                updated=True,
            )
        return rv

    @staticmethod
    def key(*args: str) -> str:
        return ":".join(args)

    @abstractmethod
    def get_request_data(self, request: ScheduleRequest) -> CreateRequest:
        """Convert a ScheduleRequest object into the appropriate CreateRequest subclass
        for the agent"""
        ...

    @abstractmethod
    def create_new(self) -> Mapping[str, Sequence[ScheduledRun]]:
        """Scheudle new tasks based on BigQuery data (e.g. newly created bugs)"""
        ...

    @abstractmethod
    def configure_updater(self, updater: Updater) -> None:
        """Configure the updater so that it will fetch any data needed when populating the updates
        for this task"""
        ...

    @abstractmethod
    def populate_updates(self, updater: Updater) -> None:
        """Populate each updater with the updates that result from running this task"""
        ...


class BugExtraData(BaseModel):
    bug_id: int


class ReproTask(HackbotTask):
    agent: str = "autowebcompat-repro"
    task_name: str = "repro"
    whiteboard_request_token = "[autowebcompat:reproduce]"
    whiteboard_progress_token = "[autowebcompat:reproduction-in-progress]"
    user_story_fields = (
        "autowebcompat-repro-status",
        "autowebcompat-repro-reason",
        "autowebcompat-repro-chrome-mask-fixed",
        "autowebcompat-repro-channels",
        "autowebcompat-repro-report-os",
    )

    def requests_diagnosis(self, keywords: list[str]) -> bool:
        """Whether a successful reproduction should also request a diagnosis."""
        return True

    def get_request_data(self, request: ScheduleRequest) -> AutowebcompatReproRequest:
        return AutowebcompatReproRequest(
            agent=self.agent,
            bug_data=request.request_data.model_dump_json(),
            runner="android",
        )

    def create_new(
        self,
    ) -> Mapping[str, Sequence[ScheduledRun]]:
        all_bugs: dict[str, Mapping[int, NewBugInfo]] = {}

        source_key_new = self.key("bugzilla", "creation")
        created_since = self.source_times.get(source_key_new)
        all_bugs[source_key_new] = self.bq_service.get_new_bugs(created_since)
        logging.info(
            f"Found {len(all_bugs[source_key_new])} new bugs that require reproduction"
        )

        # Bugs with the explicit flag set that we aren't already scheduling
        source_key_triggered = self.key("bugzilla", "reproduce-flag")
        all_bugs[source_key_triggered] = {
            number: bug
            for number, bug in self.bq_service.get_bugs_with_whiteboard_token(
                self.whiteboard_request_token
            ).items()
            if number not in all_bugs[source_key_new]
        }
        logging.info(
            f"Found {len(all_bugs[source_key_triggered])} bugs that request additional reproduction"
        )

        if not any(all_bugs.values()):
            return {}

        requests = []
        for source_key, bugs in all_bugs.items():
            for bug_number, bug_info in bugs.items():
                requests.append(
                    ScheduleRequest(
                        source_key=source_key,
                        run_key=self.key(str(bug_number)),
                        source_time=bug_info.creation_time,
                        request_data=bug_info,
                        extra_data=BugExtraData(bug_id=bug_number),
                    )
                )

        return self.schedule(requests)

    def configure_updater(self, updater: Updater) -> None:
        if isinstance(updater, BugzillaUpdater):
            bugzilla_scheduled = itertools.chain.from_iterable(
                value
                for key, value in self.scheduled.items()
                if key.startswith("bugzilla:")
            )
            updater.add_include_fields(["whiteboard", "cf_user_story"])
            updater.add_bug_ids(
                BugExtraData.model_validate(item.extra_data).bug_id
                for item in bugzilla_scheduled
            )
            updater.add_bug_ids(
                int(item.run_key) for item, _ in self.completed_runs.values()
            )

    def populate_updates(self, updater: Updater) -> None:
        if isinstance(updater, BugzillaUpdater):
            bugzilla_scheduled = itertools.chain.from_iterable(
                value
                for key, value in self.scheduled.items()
                if key.startswith("bugzilla:")
            )
            for scheduled in bugzilla_scheduled:
                bug_id = BugExtraData.model_validate(scheduled.extra_data).bug_id
                assert isinstance(bug_id, int)
                processed_token = "[autowebcompat:processed]"
                bug_update = updater.bug_updates[bug_id]
                bug_update.remove_whiteboard([self.whiteboard_request_token])
                bug_update.add_whiteboard(
                    [processed_token, self.whiteboard_progress_token]
                )

            run_inputs = {
                run_id: NewBugInfo.model_validate(scheduled_run.request_data)
                for run_id, (scheduled_run, _) in self.completed_runs.items()
            }
            run_outputs = {
                run_id: ReproSummary.model_validate(run_doc.summary.model_dump()).root
                for run_id, (_, run_doc) in self.completed_runs.items()
                if run_doc.summary is not None
            }

            error_fields = {
                "autowebcompat-repro-status": "failed",
                "autowebcompat-repro-reason": "error",
            }

            for uuid, output in run_outputs.items():
                bug_info = run_inputs[uuid]
                bug_update = updater.bug_updates[bug_info.number]

                require_whiteboard = []
                require_user_story: dict[str, Optional[str]] = {
                    item: None for item in self.user_story_fields
                }

                bug_update.remove_whiteboard(
                    [
                        self.whiteboard_progress_token,
                        "[autowebcompat:repro-failed]",
                        "[autowebcompat:repro-success]",
                    ],
                )

                if isinstance(output, ErrorSummary):
                    require_whiteboard.append("[autowebcompat:repro-failed]")
                    require_user_story.update(error_fields)
                else:
                    result = output.findings.result
                    if result is None:
                        require_whiteboard.append("[autowebcompat:repro-failed]")
                        require_user_story.update(error_fields)
                    elif result.reproduced:
                        require_whiteboard.append("[autowebcompat:repro-success]")
                        require_user_story["autowebcompat-repro-status"] = "success"
                        if self.requests_diagnosis(bug_info.keywords):
                            require_whiteboard.append(
                                DiagnosisTask.whiteboard_request_token
                            )
                        if result.chrome_mask_fixed is not None:
                            require_user_story[
                                "autowebcompat-repro-chrome-mask-fixed"
                            ] = "true" if result.chrome_mask_fixed else "false"
                        repro_channels = []
                        for channel, reproduction in result.reproductions:
                            if reproduction.reproduced:
                                repro_channels.append(channel)
                        if repro_channels:
                            require_user_story["autowebcompat-repro-channels"] = (
                                ",".join(repro_channels)
                            )
                        # Prefer the Puppeteer script over the prose steps, if
                        # it doesn't exist, fallback to steps
                        script_attached = False
                        if result.script_url:
                            if not result.script_url.startswith("https://"):
                                script_url = self.hackbot_client.get_artifact_url(
                                    uuid, result.script_url
                                )
                            else:
                                script_url = result.script_url
                            data = try_get_file(script_url)
                            if data:
                                bug_update.add_attachment(
                                    data=data,
                                    file_name="autowebcompat-repro-script.mjs",
                                    summary="Reproduction script generated by autowebcompat bot",
                                    comment=html.escape(result.summary),
                                    content_type="text/javascript",
                                )
                                script_attached = True
                            else:
                                logging.warning(
                                    "Failed to get script data from %s",
                                    result.script_url,
                                )
                        if not script_attached and result.steps:
                            bug_update.add_attachment(
                                data=result.steps,
                                file_name="autowebcompat-repro-steps.txt",
                                summary="Reproduction steps generated by autowebcompat bot",
                                comment=html.escape(result.summary),
                                content_type="text/markdown",
                            )
                        if result.screenshot_url:
                            if not result.screenshot_url.startswith("https://"):
                                # This is an artifact name not a URL
                                screenshot_url = self.hackbot_client.get_artifact_url(
                                    uuid, result.screenshot_url
                                )
                            else:
                                screenshot_url = result.screenshot_url
                            data = try_get_file(screenshot_url, {"image/png"})
                            if data is not None:
                                bug_update.add_attachment(
                                    data=data,
                                    file_name="autowebcompat-repro-screenshot.png",
                                    summary="Screenshot generated by autowebcompat bot",
                                    comment=None,
                                    content_type="image/png",
                                )
                            else:
                                logging.warning(
                                    "Failed to get screenshot data from %s",
                                    result.screenshot_url,
                                )
                    else:
                        require_user_story["autowebcompat-repro-status"] = "failed"
                        require_whiteboard.append("[autowebcompat:repro-failed]")
                        if result.failure_reason:
                            reason = result.failure_reason
                        else:
                            reason = "unknown"
                        require_user_story["autowebcompat-repro-reason"] = reason

                    if (
                        result is not None
                        and result.plan_result is not None
                        and result.plan_result.affects_os is not None
                    ):
                        report_os = format_user_story_value(
                            result.plan_result.affects_os
                        )
                        if report_os:
                            require_user_story["autowebcompat-repro-report-os"] = (
                                report_os
                            )

                bug_update.add_whiteboard(require_whiteboard)
                bug_update.set_user_story(require_user_story)
        else:
            raise TypeError(
                f"Don't know how to update for task {self} and updater type {updater}"
            )


class BacklogReproTask(ReproTask):
    agent: str = "autowebcompat-repro"
    task_name: str = "repro-backlog"

    def requests_diagnosis(self, keywords: list[str]) -> bool:
        return "webcompat:needs-diagnosis" in keywords

    def create_new(self) -> Mapping[str, Sequence[ScheduledRun]]:
        source_key = self.key("bugzilla", "backlog")
        latest_new_bugs_repro_run = (
            self.bq_service.get_source_times()
            .get((ReproTask.agent, ReproTask.task_name), {})
            .get(ReproTask.key("bugzilla", "creation"))
        )
        backlog_bugs = self.bq_service.get_backlog_bugs(latest_new_bugs_repro_run)
        if not backlog_bugs:
            logging.info("Not scheduling any backlog bugs for reproduction")
            return {}

        logging.info(
            f"Found {len(backlog_bugs)} backlog bugs that require reproduction: "
            f"{', '.join(str(number) for number in backlog_bugs)}"
        )

        requests = [
            ScheduleRequest(
                source_key=source_key,
                run_key=self.key(str(bug_number)),
                source_time=bug_info.creation_time,
                request_data=bug_info,
                extra_data=BugExtraData(bug_id=bug_number),
            )
            for bug_number, bug_info in backlog_bugs.items()
        ]

        return self.schedule(requests)


class RevisitReproTask(ReproTask):
    agent: str = "autowebcompat-repro"
    task_name: str = "repro-revisit"
    retriage_token = "[autowebcompat:retriage-candidate]"

    def create_new(self) -> Mapping[str, Sequence[ScheduledRun]]:
        revisit_bugs = self.bq_service.get_revisit_bugs()
        if not revisit_bugs:
            logging.info("Not scheduling any bugs for revisiting reproduction")
            return {}

        logging.info(
            f"Found {len(revisit_bugs)} bugs to revisit reproduction: "
            f"{', '.join(str(number) for number in revisit_bugs)}"
        )

        requests = [
            ScheduleRequest(
                source_key=self.key("bugzilla", "revisit"),
                run_key=self.key(str(bug_number)),
                source_time=bug_info.creation_time,
                request_data=bug_info,
                extra_data=BugExtraData(bug_id=bug_number),
            )
            for bug_number, bug_info in revisit_bugs.items()
        ]

        return self.schedule(requests)

    def populate_updates(self, updater: Updater) -> None:
        if not isinstance(updater, BugzillaUpdater):
            raise TypeError(
                f"Don't know how to update for task {self} and updater type {updater}"
            )

        for scheduled_run, run_doc in self.completed_runs.values():
            bug_info = NewBugInfo.model_validate(scheduled_run.request_data)
            output = (
                ReproSummary.model_validate(run_doc.summary.model_dump()).root
                if run_doc.summary is not None
                else None
            )
            result = (
                output.findings.result
                if output is not None and not isinstance(output, ErrorSummary)
                else None
            )
            if result is None:
                logging.warning(f"Revisit of bug {bug_info.number} gave no result")
                continue

            if not result.reproduced and result.failure_reason == "not_reproducible":
                updater.bug_updates[bug_info.number].add_whiteboard(
                    [self.retriage_token]
                )


class RetryFailedReproTask(ReproTask):
    agent: str = "autowebcompat-repro"
    task_name: str = "repro-retry"

    def requests_diagnosis(self, keywords: list[str]) -> bool:
        return "webcompat:needs-diagnosis" in keywords

    def create_new(self) -> Mapping[str, Sequence[ScheduledRun]]:
        retry_bugs = self.bq_service.get_repro_retry_bugs()
        if not retry_bugs:
            logging.info("Not scheduling any bugs for repro retry")
            return {}

        logging.info(
            f"Found {len(retry_bugs)} bugs to retry reproduction: "
            f"{', '.join(str(number) for number in retry_bugs)}"
        )

        requests = [
            ScheduleRequest(
                source_key=self.key("bugzilla", "retry"),
                run_key=self.key(str(bug_number)),
                source_time=bug_info.creation_time,
                request_data=bug_info,
                extra_data=BugExtraData(bug_id=bug_number),
            )
            for bug_number, bug_info in retry_bugs.items()
        ]

        return self.schedule(requests)


class DiagnosisTask(HackbotTask):
    """Diagnose a bug's root cause, on request via a whiteboard token.

    Unlike ReproTask this isn't driven by a timestamp watermark: a run is
    requested by adding DIAGNOSE_REQUEST_TOKEN to a bug's whiteboard, and the
    token is removed when the run is scheduled. The import_runs watermark is
    still recorded for consistency with other tasks, but isn't read back."""

    agent: str = "autowebcompat-diagnosis"
    task_name: str = "diagnosis"

    whiteboard_request_token = "[autowebcompat:diagnose]"
    whiteboard_progress_token = "[autowebcompat:diagnosis-in-progress]"

    user_story_fields = (
        "autowebcompat-diagnosis-status",
        "autowebcompat-diagnosis-reason",
    )

    def get_request_data(
        self, request: ScheduleRequest
    ) -> AutowebcompatDiagnosisRequest:
        bug_info = DiagnosisBugInfo.model_validate(request.request_data.model_dump())
        return AutowebcompatDiagnosisRequest(
            agent=self.agent, bug_id=bug_info.number, runner="android"
        )

    def create_new(self) -> Mapping[str, Sequence[ScheduledRun]]:
        source_key = self.key("bugzilla", "diagnose-flag")
        requested_bugs = self.bq_service.get_bugs_with_whiteboard_token(
            self.whiteboard_request_token, include_extra_data=False
        )
        logging.info(f"Found {len(requested_bugs)} bugs that requested diagnosis")

        if not requested_bugs:
            return {}

        requested_info = {
            id: DiagnosisBugInfo(
                number=bug_info.number,
                source_time=bug_info.source_time or bug_info.creation_time,
            )
            for id, bug_info in requested_bugs.items()
        }

        requests = [
            ScheduleRequest(
                source_key=source_key,
                run_key=self.key(str(bug_number)),
                source_time=bug_info.source_time,
                request_data=bug_info,
                extra_data=BugExtraData(bug_id=bug_number),
            )
            for bug_number, bug_info in requested_info.items()
        ]

        return self.schedule(requests)

    def scheduled_bug_ids(self) -> Iterable[int]:
        bugzilla_scheduled = itertools.chain.from_iterable(
            value
            for key, value in self.scheduled.items()
            if key.startswith("bugzilla:")
        )
        return [
            BugExtraData.model_validate(item.extra_data).bug_id
            for item in bugzilla_scheduled
        ]

    def configure_updater(self, updater: Updater) -> None:
        if isinstance(updater, BugzillaUpdater):
            updater.add_include_fields(["whiteboard", "cf_user_story"])
            updater.add_bug_ids(self.scheduled_bug_ids())
            updater.add_bug_ids(
                int(item.run_key) for item, _ in self.completed_runs.values()
            )

    def populate_updates(self, updater: Updater) -> None:
        if isinstance(updater, BugzillaUpdater):
            # Consume the request token so the bug isn't picked up again on the
            # next tick. Re-adding it requests a fresh run.
            for bug_id in self.scheduled_bug_ids():
                bug_update = updater.bug_updates[bug_id]
                bug_update.remove_whiteboard([self.whiteboard_request_token])
                bug_update.add_whiteboard([self.whiteboard_progress_token])

            run_outputs = {
                run_id: (
                    int(scheduled_run.run_key),
                    DiagnosisSummary.model_validate(run_doc.summary.model_dump()).root,
                )
                for run_id, (scheduled_run, run_doc) in self.completed_runs.items()
                if run_doc.summary is not None
            }

            error_fields = {
                "autowebcompat-diagnosis-status": "failed",
                "autowebcompat-diagnosis-reason": "error",
            }

            for uuid, (bug_number, output) in run_outputs.items():
                bug_update = updater.bug_updates[bug_number]

                require_user_story: dict[str, str | None] = {
                    item: None for item in self.user_story_fields
                }
                bug_update.remove_whiteboard([self.whiteboard_progress_token])
                if isinstance(output, ErrorSummary):
                    require_user_story.update(error_fields)
                else:
                    result = output.findings.result
                    if result is None:
                        require_user_story.update(error_fields)
                    elif result.reproduced and result.root_cause:
                        require_user_story["autowebcompat-diagnosis-status"] = "success"

                        comment_parts = [
                            "Root cause analysis generated by autowebcompat bot:",
                            "",
                            result.root_cause,
                        ]

                        if result.evidence:
                            comment_parts += [
                                "",
                                "<details><summary>Evidence:</summary>",
                                "",
                                result.evidence,
                                "</details>",
                            ]

                        comment_parts += [
                            "",
                            "---",
                            "",
                            "If you'd like to provide feedback on diagnosis, please use the 👍 or 👎 reaction.",
                        ]

                        bug_update.set_comment("\n".join(comment_parts))

                        bug_update.run_id = uuid

                        if result.testcase_url:
                            if not result.testcase_url.startswith("https://"):
                                # This is an artifact name not a URL
                                testcase_url = self.hackbot_client.get_artifact_url(
                                    uuid, result.testcase_url
                                )
                            else:
                                testcase_url = result.testcase_url
                            data = try_get_file(testcase_url)
                            if data is not None:
                                bug_update.add_attachment(
                                    data=data,
                                    file_name="autowebcompat-diagnosis-testcase.html",
                                    summary="Reduced testcase generated by autowebcompat bot",
                                    comment=None,
                                    content_type="text/html",
                                )
                            else:
                                logging.warning(
                                    "Failed to get testcase data from %s",
                                    result.testcase_url,
                                )
                    else:
                        require_user_story["autowebcompat-diagnosis-status"] = "failed"
                        require_user_story["autowebcompat-diagnosis-reason"] = (
                            result.failure_reason
                            if result.failure_reason
                            else "no_root_cause"
                            if result.reproduced
                            else "no_repro"
                        )

                bug_update.set_user_story(require_user_story)
        else:
            raise TypeError(
                f"Don't know how to update for task {self} and updater type {updater}"
            )


class InterventionTask(HackbotTask):
    agent: str = "autowebcompat-intervention"
    task_name: str = "intervention"

    whiteboard_request_token = "[autowebcompat:intervention]"
    whiteboard_progress_token = "[autowebcompat:intervention-in-progress]"

    def get_request_data(
        self, request: ScheduleRequest
    ) -> AutowebcompatInterventionRequest:
        bug_info = InterventionBugInfo.model_validate(request.request_data.model_dump())
        return AutowebcompatInterventionRequest(
            agent=self.agent, bug_id=bug_info.number
        )

    def create_new(self) -> Mapping[str, Sequence[ScheduledRun]]:
        all_bugs: dict[str, Mapping[int, InterventionBugInfo]] = {}

        requested_bugs = self.bq_service.get_bugs_with_whiteboard_token(
            self.whiteboard_request_token, include_extra_data=False
        )
        logging.info(f"Found {len(requested_bugs)} bugs that requested intervention")
        all_bugs[self.key("bugzilla", "intervention-flag")] = {
            number: InterventionBugInfo(
                number=number,
                source_time=bug_info.source_time or bug_info.creation_time,
            )
            for number, bug_info in requested_bugs.items()
        }

        # All bugs that got needs-sitepatch in the last day, and a batch of
        # older ones
        new_sitepatch, backlog_sitepatch = self.bq_service.get_sitepatch_bugs()
        for name, sitepatch_bugs in [
            ("needs-sitepatch", new_sitepatch),
            ("needs-sitepatch-backlog", backlog_sitepatch),
        ]:
            ready = {
                number: InterventionBugInfo(
                    number=number, source_time=bug.source_time or bug.creation_time
                )
                for number, bug in sitepatch_bugs.items()
                if number not in requested_bugs
            }
            logging.info(f"Found {len(ready)} {name} bugs ready for intervention")
            all_bugs[self.key("bugzilla", name)] = ready

        if not any(all_bugs.values()):
            return {}

        requests = []
        for source_key, bugs in all_bugs.items():
            for bug_number, bug_info in bugs.items():
                requests.append(
                    ScheduleRequest(
                        source_key=source_key,
                        run_key=self.key(str(bug_number)),
                        source_time=bug_info.source_time,
                        request_data=bug_info,
                        extra_data=BugExtraData(bug_id=bug_number),
                    )
                )

        return self.schedule(requests)

    def scheduled_bug_ids(self) -> Iterable[int]:
        bugzilla_scheduled = itertools.chain.from_iterable(
            value
            for key, value in self.scheduled.items()
            if key.startswith("bugzilla:")
        )
        return [
            BugExtraData.model_validate(item.extra_data).bug_id
            for item in bugzilla_scheduled
        ]

    def configure_updater(self, updater: Updater) -> None:
        if isinstance(updater, BugzillaUpdater):
            updater.add_include_fields(["whiteboard", "cf_user_story"])
            updater.add_bug_ids(self.scheduled_bug_ids())
            updater.add_bug_ids(
                int(item.run_key) for item, _ in self.completed_runs.values()
            )

    def populate_updates(self, updater: Updater) -> None:
        if not isinstance(updater, BugzillaUpdater):
            raise TypeError(
                f"Don't know how to update for task {self} and updater type {updater}"
            )

        for bug_id in self.scheduled_bug_ids():
            bug_update = updater.bug_updates[bug_id]
            bug_update.remove_whiteboard([self.whiteboard_request_token])
            bug_update.add_whiteboard([self.whiteboard_progress_token])

        for scheduled_run, run_doc in self.completed_runs.values():
            bug_update = updater.bug_updates[int(scheduled_run.run_key)]
            bug_update.remove_whiteboard([self.whiteboard_progress_token])

            output = (
                InterventionSummary.model_validate(run_doc.summary.model_dump()).root
                if run_doc.summary is not None
                else None
            )
            status = "failed"
            reason: Optional[str] = "error"
            if (
                isinstance(output, InterventionResultSummary)
                and output.findings.result is not None
            ):
                result = output.findings.result
                if result.fixed_with_intervention and result.failure_reason is None:
                    status, reason = "success", None
                else:
                    reason = result.failure_reason or "other"

            bug_update.set_user_story(
                {
                    "autowebcompat-intervention-status": status,
                    "autowebcompat-intervention-reason": reason,
                }
            )


def run(
    project: Project,
    bq_client: BigQuery,
    bz_client: bugzilla.Bugzilla,
    hackbot_client: Hackbot,
    check_pending: bool,
    updaters: Sequence[Updater],
    tasks: Sequence[type[HackbotTask]],
) -> bool:
    bq_service = BigQueryService(project, bq_client, bz_client)
    source_times = bq_service.get_source_times()

    if check_pending:
        pending_runs = bq_service.get_pending()
        complete_runs, poll_failed = poll_pending(hackbot_client, pending_runs)
    else:
        complete_runs = {}
        poll_failed = []

    complete_runs_scheduled = bq_service.get_scheduled_by_uuid(
        list(complete_runs.keys())
    )

    complete_runs_remaining = {
        run_id: (complete_runs_scheduled[run_id], run_doc)
        for run_id, run_doc in complete_runs.items()
    }

    new_runs: dict[str, Sequence[ScheduledRun]] = {}

    task_runners = []

    for task_cls in tasks:
        task_runner = task_cls(
            hackbot_client,
            bq_service,
            source_times.get((task_cls.agent, task_cls.task_name), {}),
        )
        task_runners.append(task_runner)
        task_runner.take_completed_runs(complete_runs_remaining)

        scheduled = task_runner.create_new()
        new_runs.update(scheduled)

        for updater in updaters:
            task_runner.configure_updater(updater)

    for updater in updaters:
        updater.fetch_data()
        for task_runner in task_runners:
            if task_runner.has_updates():
                task_runner.populate_updates(updater)
        updater.update()
        updater.record_updates(bq_service)

    bq_service.insert_new_runs(itertools.chain.from_iterable(new_runs.values()))
    bq_service.insert_complete_runs(complete_runs.values())
    if check_pending:
        bq_service.insert_run_actions(
            fetch_actions(hackbot_client, bq_service.get_runs_needing_actions())
        )
    if new_runs or complete_runs:
        bq_service.record_update(
            itertools.chain.from_iterable(
                item.new_run_info().values() for item in task_runners
            )
        )

    return not poll_failed


class AutowebcompatJob(EtlJob):
    name = "autowebcompat"

    @classmethod
    def add_arguments(cls, parser: argparse.ArgumentParser) -> None:
        group = parser.add_argument_group(
            title="Autowebcompat", description="Autowebcompat arguments"
        )
        group.add_argument(
            "--hackbot-api-key",
            help="Hackbot API key",
            default=os.environ.get("HACKBOT_API_KEY"),
        )
        group.add_argument(
            "--hackbot-url",
            help="Hackbot url",
            default=os.environ.get("HACKBOT_URL"),
        )
        group.add_argument(
            "--autowebcompat-no-check-pending",
            help="Don't check pending runs in hackbot",
            dest="autowebcompat_check_pending",
            action="store_false",
            default=True,
        )

    def default_dataset(self, context: Context) -> str:
        return "autowebcompat"

    def main(self, context: Context) -> bool:
        bz_config = bugzilla.BugzillaConfig(
            "https://bugzilla.mozilla.org",
            context.args.bugzilla_api_key,
            allow_writes=context.config.write,
        )
        bz_client = bugzilla.Bugzilla(bz_config)
        if not context.args.hackbot_url:
            raise ValueError("Hackbot URL required")

        hackbot_client = Hackbot(
            HackbotConfig(
                context.args.hackbot_url,
                context.args.hackbot_api_key,
                allow_writes=context.config.write,
            )
        )

        return run(
            context.project,
            context.bq_client,
            bz_client,
            hackbot_client,
            context.args.autowebcompat_check_pending,
            updaters=[BugzillaUpdater(bz_client)],
            tasks=[
                ReproTask,
                BacklogReproTask,
                DiagnosisTask,
                InterventionTask,
                RevisitReproTask,
                RetryFailedReproTask,
            ],
        )
