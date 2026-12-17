"""Where a run's rows and blobs go, and that the columns written are the columns declared."""

import datetime
import json
import logging
import pathlib

import pytest
from google.api_core.exceptions import Conflict, PreconditionFailed
from mozilla_nimbus_schemas.highwind import HighwindAnalysis, HighwindWinsorizeMode

from gbstats.frequentist.tests import sequential_interval_halfwidth

from highwind import discovery, gbstats_compute, output_writing, units
from highwind.discovery import Experiment
from highwind.metrics import CUMULATIVE_WEEKLY, DISJOINT_WEEKLY, Metric, Ratio

AS_OF = datetime.date(2026, 8, 1)

EXPERIMENT = Experiment(
    slug="an-experiment",
    start_date=datetime.date(2026, 7, 1),
    end_date=None,
    reference_branch="control",
    treatment_branches=("treatment",),
    unit=units.resolve("firefox_desktop", "normandy_id"),
)

CONFIDENT_CELL = dict(
    metric="active_hours",
    segment="all_enrolled",
    window="cumu:1",
    window_kind="cumulative",
    window_start=0,
    window_end=6,
    branch="treatment",
    reference_branch="control",
    state="confident",
    n_reference=400,
    n_treatment=400,
    point=10.0,
    lower=4.0,
    upper=16.0,
    theta=0.5,
)

# The state that makes an inferred schema unusable: no point, lower, upper or theta at all.
ERROR_CELL = dict(
    metric="active_hours",
    segment="all_enrolled",
    window="cumu:2",
    window_kind="cumulative",
    window_start=0,
    window_end=13,
    branch="treatment",
    reference_branch="control",
    state="error",
    error="RuntimeError: boom",
)

AGGREGATES = dict(
    n=400,
    sum=400.0,
    sum_squares=800.0,
    pre_sum=400.0,
    pre_sum_squares=800.0,
    sum_x_pre=600.0,
)


class FakeLoadJob:
    def result(self):
        return None


class FakeTable:
    def __init__(self, name, schema):
        self.name = name
        self.schema = list(schema)
        self.expires = None


class RecordingClient:
    """Records what would have been created, loaded, queried and dropped, in place of a BigQuery
    client. `self.tables` stands in for the live tables BigQuery would otherwise hold: seeded by
    `existing_schemas` for the schema-widening tests, and kept up to date by every call below the
    same way the real service would be."""

    def __init__(self, existing_schemas=None):
        self.tables = {name: list(schema) for name, schema in (existing_schemas or {}).items()}
        self.created = []
        self.loads = []
        self.queries = []
        self.updated = []
        self.deleted = []

    def create_table(self, table, exists_ok=False):
        self.created.append((table, exists_ok))
        name = f"{table.project}.{table.dataset_id}.{table.table_id}"
        self.tables.setdefault(name, list(table.schema))
        return table

    def get_table(self, name):
        return FakeTable(name, self.tables.get(name, []))

    def update_table(self, table, fields):
        self.updated.append((table, list(fields)))
        self.tables[table.name] = list(table.schema)
        return table

    def load_table_from_json(self, rows, target, job_config=None):
        self.loads.append((target, rows, job_config))
        self.tables.setdefault(target, list(job_config.schema))
        return FakeLoadJob()

    def query(self, sql, job_config=None):
        self.queries.append((sql, job_config))
        return FakeLoadJob()

    def delete_table(self, table, not_found_ok=True):
        self.deleted.append(table)
        self.tables.pop(table, None)


def query_parameter(job_config, name):
    return next(param for param in job_config.query_parameters if param.name == name)


class FakeBlob:
    def __init__(self, bucket_name, key):
        self.bucket_name = bucket_name
        self.key = key


class FakeBucket:
    def __init__(self, name):
        self.name = name

    def blob(self, key):
        return FakeBlob(self.name, key)


class FakeStorage:
    def bucket(self, name):
        return FakeBucket(name)


def run_log_of(emit, as_of=AS_OF):
    """The run log, and its rows, for whatever `emit` logs through a logger of its own."""
    run_log = output_writing.RunLog(as_of)
    logger = logging.getLogger(__name__)
    logger.setLevel(logging.INFO)
    logger.addHandler(run_log)
    try:
        emit(logger)
    finally:
        logger.removeHandler(run_log)
    return run_log, run_log.rows


def log_rows_of(emit, as_of=AS_OF):
    """The rows a run log makes of whatever `emit` logs through a logger of its own."""
    return run_log_of(emit, as_of)[1]


def write_one_run(client, outputs=None, app=discovery.DEFAULT_APP_NAME):
    return output_writing.write_tables(
        client,
        AS_OF,
        app,
        {"an-experiment": [CONFIDENT_CELL, ERROR_CELL]},
        {"an-experiment": {("active_hours", "cumu:1", "all_enrolled", "control"): AGGREGATES}},
        outputs or output_writing.Outputs(),
    )


def test_state_counts_tallies_the_states_a_run_produced():
    results = [{"state": "confident"}, {"state": "forming"}, {"state": "confident"}]

    assert output_writing.state_counts(results) == {"confident": 2, "forming": 1}


def test_state_counts_of_nothing_is_empty():
    assert output_writing.state_counts([]) == {}


def test_a_prefix_with_a_path_component_becomes_a_bucket_and_a_key():
    blob = output_writing.blob_for(FakeStorage(), "an-experiment", "gs://mozanalysis/highwind")

    assert blob.bucket_name == "mozanalysis"
    assert blob.key == "highwind/an_experiment.json"


def test_a_bare_bucket_prefix_puts_the_blob_at_the_root():
    blob = output_writing.blob_for(FakeStorage(), "an-experiment", "gs://mozanalysis")

    assert blob.bucket_name == "mozanalysis"
    assert blob.key == "an_experiment.json"


def test_a_nested_prefix_keeps_every_path_component():
    blob = output_writing.blob_for(FakeStorage(), "an-experiment", "gs://a-bucket/one/two")

    assert blob.bucket_name == "a-bucket"
    assert blob.key == "one/two/an_experiment.json"


def test_an_object_is_named_with_underscores_wherever_its_slug_has_hyphens():
    # The slug is the key the ingest looks an experiment up by, so only the separator changes.
    assert output_writing.blob_name("new-tab-tab-groups-promo-151") == (
        "new_tab_tab_groups_promo_151.json"
    )
    assert output_writing.blob_name("already_underscored") == "already_underscored.json"


def partitioned_creates(client):
    """The `created` calls for the two output tables, not the staging tables `load_staging_table`
    also creates (which carry no partitioning of their own)."""
    return [(table, exists_ok) for table, exists_ok in client.created if table.time_partitioning]


def test_each_table_is_created_partitioned_on_the_run_date_before_anything_is_loaded():
    client = RecordingClient()

    write_one_run(client)

    assert [table.time_partitioning.field for table, _ in partitioned_creates(client)] == [
        output_writing.PARTITION_FIELD,
        output_writing.PARTITION_FIELD,
    ]
    assert all(exists_ok for _, exists_ok in partitioned_creates(client))


def test_each_table_is_clustered_so_one_experiment_can_be_read_without_the_partition():
    client = RecordingClient()

    write_one_run(client)

    assert [table.clustering_fields for table, _ in partitioned_creates(client)] == [
        output_writing.CLUSTERING_FIELDS,
        output_writing.CLUSTERING_FIELDS,
    ]


def test_a_run_loads_its_rows_into_a_fresh_staging_table_per_table_written():
    client = RecordingClient()

    written = write_one_run(client)

    assert written == (2, 1)
    assert len(client.loads) == 2
    assert all(config.write_disposition == "WRITE_TRUNCATE" for _, _, config in client.loads)
    results_target, stats_target = (target for target, _, _ in client.loads)
    assert results_target.startswith(f"{output_writing.RESULTS_TABLE.rsplit('.', 1)[0]}.")
    assert stats_target.startswith(f"{output_writing.SUFFICIENT_STATS_TABLE.rsplit('.', 1)[0]}.")
    assert results_target != stats_target


def test_a_staging_table_gets_a_short_expiry_before_any_row_is_loaded():
    client = RecordingClient()

    write_one_run(client)

    staging_creates = [table for table, _ in client.created if not table.time_partitioning]
    assert len(staging_creates) == 2
    for table in staging_creates:
        assert table.expires > datetime.datetime.now(datetime.timezone.utc)
    staged_targets = [target for target, _, _ in client.loads]
    assert [table.table_id for table in staging_creates] == [
        target.rsplit(".", 1)[1] for target in staged_targets
    ]


def test_two_runs_of_one_date_write_to_staging_tables_of_their_own():
    first = output_writing.staging_table_name(output_writing.RESULTS_TABLE, AS_OF)
    second = output_writing.staging_table_name(output_writing.RESULTS_TABLE, AS_OF)

    assert first != second
    dataset = output_writing.RESULTS_TABLE.rsplit(".", 1)[0]
    assert first.startswith(f"{dataset}.highwind_staging_2026_08_01_")


def test_each_tables_replace_is_one_standalone_merge_with_an_insert_and_a_delete():
    client = RecordingClient()

    write_one_run(client)

    assert len(client.queries) == 2
    for sql, _ in client.queries:
        assert sql.startswith("MERGE ")
        assert "BEGIN TRANSACTION" not in sql
        assert "COMMIT TRANSACTION" not in sql
        assert sql.count("ON FALSE") == 1
        assert sql.count("WHEN NOT MATCHED THEN INSERT") == 1
        assert sql.count("WHEN NOT MATCHED BY SOURCE") == 1
        assert sql.rstrip().endswith("THEN DELETE")


def test_the_merge_quotes_every_column_so_reserved_words_like_window_are_valid():
    client = RecordingClient()

    write_one_run(client)

    stats_sql = next(
        sql for sql, _ in client.queries if output_writing.SUFFICIENT_STATS_TABLE in sql
    )
    assert "`window`" in stats_sql
    assert "S.`window`" in stats_sql
    assert ", window," not in stats_sql


def test_the_delete_is_scoped_to_this_runs_own_date_and_pruned_to_its_partition():
    client = RecordingClient()

    write_one_run(client)

    for sql, config in client.queries:
        assert "WHEN NOT MATCHED BY SOURCE AND T.as_of_date = @as_of_date AND" in sql
        assert query_parameter(config, "as_of_date").value == AS_OF


def test_a_desktop_runs_delete_also_matches_rows_left_untagged_before_app_existed():
    client = RecordingClient()

    write_one_run(client, app="firefox_desktop")

    sql, config = client.queries[0]
    assert "(T.app = @app OR T.app IS NULL)" in sql
    assert query_parameter(config, "app").value == "firefox_desktop"


def test_another_apps_delete_does_not_match_untagged_rows():
    client = RecordingClient()

    write_one_run(client, app="fenix")

    sql, config = client.queries[0]
    assert "T.app = @app" in sql
    assert "OR T.app IS NULL" not in sql
    assert query_parameter(config, "app").value == "fenix"


def test_two_apps_on_the_same_date_each_issue_their_own_apps_delete():
    desktop_client, fenix_client = RecordingClient(), RecordingClient()

    write_one_run(desktop_client, app="firefox_desktop")
    write_one_run(fenix_client, app="fenix")

    desktop_sql, _ = desktop_client.queries[0]
    fenix_sql, _ = fenix_client.queries[0]
    assert "OR T.app IS NULL" in desktop_sql
    assert "OR T.app IS NULL" not in fenix_sql


def test_the_staging_table_is_dropped_after_each_tables_merge():
    client = RecordingClient()

    write_one_run(client)

    loaded_targets = [target for target, _, _ in client.loads]
    assert client.deleted == loaded_targets


class FailingMergeClient(RecordingClient):
    def query(self, sql, job_config=None):
        self.queries.append((sql, job_config))
        raise RuntimeError("the merge failed")


def test_the_staging_table_is_still_dropped_when_the_merge_fails():
    client = FailingMergeClient()

    with pytest.raises(RuntimeError):
        write_one_run(client)

    assert client.deleted == [client.loads[0][0]]


def test_the_schema_is_declared_rather_than_inferred_from_the_rows():
    client = RecordingClient()

    write_one_run(client)

    for _, rows, config in client.loads:
        assert config.autodetect is False
        declared = {field.name for field in config.schema}
        for row in rows:
            assert set(row) <= declared

    # An error cell carries no interval at all, so which columns the rows contain varies with the
    # day's mix of states while the declared schema does not.
    results_rows, results_config = client.loads[0][1], client.loads[0][2]
    assert {"point", "lower", "upper", "theta"} <= {
        field.name for field in results_config.schema
    }
    assert not any("point" in row for row in results_rows if row["state"] == "error")


def test_every_row_carries_the_run_date_the_slug_the_pipeline_version_and_the_app():
    client = RecordingClient()

    write_one_run(client, app="fenix")
    results_rows = client.loads[0][1]
    stats_rows = client.loads[1][1]

    assert all(row["as_of_date"] == "2026-08-01" for row in results_rows + stats_rows)
    assert all(
        row["experiment_slug"] == "an-experiment"
        for row in results_rows + stats_rows
    )
    assert all(
        row["pipeline_version"] == output_writing.PIPELINE_VERSION for row in results_rows
    )
    assert all(row["app"] == "fenix" for row in results_rows + stats_rows)


def test_ensure_table_widens_a_live_table_missing_a_field():
    narrow_schema = [field for field in output_writing.RESULTS_SCHEMA if field.name != "app"]
    client = RecordingClient(existing_schemas={output_writing.RESULTS_TABLE: narrow_schema})

    output_writing.ensure_table(client, output_writing.RESULTS_TABLE, output_writing.RESULTS_SCHEMA)

    [(table, fields)] = client.updated
    assert fields == ["schema"]
    assert {field.name for field in table.schema} == {
        field.name for field in output_writing.RESULTS_SCHEMA
    }


def test_ensure_table_is_a_no_op_when_the_live_table_already_has_every_field():
    client = RecordingClient(
        existing_schemas={output_writing.RESULTS_TABLE: output_writing.RESULTS_SCHEMA}
    )

    output_writing.ensure_table(client, output_writing.RESULTS_TABLE, output_writing.RESULTS_SCHEMA)

    assert client.updated == []


class RaceClient(RecordingClient):
    """Raises `exception` from the first `update_table` call, as a concurrent widen would, and
    optionally reflects that concurrent call's own success in `self.tables` the way the live
    service would."""

    def __init__(self, exception, resolved_by_the_race=False, existing_schemas=None):
        super().__init__(existing_schemas=existing_schemas)
        self.exception = exception
        self.resolved_by_the_race = resolved_by_the_race
        self.update_table_calls = 0

    def update_table(self, table, fields):
        self.update_table_calls += 1
        if self.update_table_calls == 1:
            if self.resolved_by_the_race:
                self.tables[table.name] = list(table.schema)
            raise self.exception
        return super().update_table(table, fields)


def test_widen_table_schema_tolerates_a_precondition_failure_once_a_concurrent_widen_won():
    narrow_schema = [field for field in output_writing.RESULTS_SCHEMA if field.name != "app"]
    client = RaceClient(
        PreconditionFailed("stale etag"),
        resolved_by_the_race=True,
        existing_schemas={output_writing.RESULTS_TABLE: narrow_schema},
    )

    output_writing.widen_table_schema(
        client, output_writing.RESULTS_TABLE, output_writing.RESULTS_SCHEMA
    )

    assert client.update_table_calls == 1
    assert {field.name for field in client.tables[output_writing.RESULTS_TABLE]} == {
        field.name for field in output_writing.RESULTS_SCHEMA
    }


def test_widen_table_schema_tolerates_a_conflict_the_same_way():
    narrow_schema = [field for field in output_writing.RESULTS_SCHEMA if field.name != "app"]
    client = RaceClient(
        Conflict("concurrent update"),
        resolved_by_the_race=True,
        existing_schemas={output_writing.RESULTS_TABLE: narrow_schema},
    )

    output_writing.widen_table_schema(
        client, output_writing.RESULTS_TABLE, output_writing.RESULTS_SCHEMA
    )

    assert client.update_table_calls == 1


def test_widen_table_schema_reraises_when_the_field_is_still_missing_after_the_conflict():
    narrow_schema = [field for field in output_writing.RESULTS_SCHEMA if field.name != "app"]
    client = RaceClient(
        Conflict("some other writer"),
        resolved_by_the_race=False,
        existing_schemas={output_writing.RESULTS_TABLE: narrow_schema},
    )

    with pytest.raises(Conflict):
        output_writing.widen_table_schema(
            client, output_writing.RESULTS_TABLE, output_writing.RESULTS_SCHEMA
        )


def test_the_aggregates_are_keyed_out_to_columns_the_statistics_can_be_joined_on():
    client = RecordingClient()

    write_one_run(client)
    stats_row = client.loads[1][1][0]

    assert stats_row["metric"] == "active_hours"
    assert stats_row["window"] == "cumu:1"
    assert stats_row["branch"] == "control"


def test_the_sufficient_stats_schema_declares_the_winsorize_columns():
    declared = {field.name for field in output_writing.SUFFICIENT_STATS_SCHEMA}

    assert {
        "winsorize_mode",
        "post_winsorize_threshold",
        "pre_winsorize_threshold",
        "clipped_share",
    } <= declared


def test_a_clipped_cells_winsorize_columns_flow_through_to_the_written_row():
    client = RecordingClient()
    clipped_aggregates = dict(
        AGGREGATES,
        winsorize_mode="quantile",
        post_winsorize_threshold=500.0,
        pre_winsorize_threshold=2000.0,
        clipped_share=0.01,
    )

    output_writing.write_tables(
        client,
        AS_OF,
        discovery.DEFAULT_APP_NAME,
        {"an-experiment": [CONFIDENT_CELL]},
        {
            "an-experiment": {
                ("active_hours", "cumu:1", "all_enrolled", "control"): clipped_aggregates
            }
        },
        output_writing.Outputs(),
    )
    stats_row = client.loads[1][1][0]

    assert stats_row["winsorize_mode"] == "quantile"
    assert stats_row["post_winsorize_threshold"] == 500.0
    assert stats_row["pre_winsorize_threshold"] == 2000.0
    assert stats_row["clipped_share"] == 0.01
    assert {key: stats_row[key] for key in AGGREGATES} == AGGREGATES


def test_a_run_with_no_rows_leaves_the_table_untouched():
    client = RecordingClient()

    written = output_writing.write_tables(
        client, AS_OF, discovery.DEFAULT_APP_NAME, {}, {}, output_writing.Outputs()
    )

    assert written == (0, 0)
    assert client.loads == []
    assert client.queries == []
    assert client.deleted == []


def test_a_logged_record_becomes_a_row_of_exactly_the_columns_declared():
    rows = log_rows_of(lambda logger: logger.info("the run started"))

    assert len(rows) == 1
    assert set(rows[0]) == {field.name for field in output_writing.LOG_SCHEMA}
    assert rows[0]["as_of_date"] == "2026-08-01"
    assert rows[0]["log_level"] == "INFO"
    assert rows[0]["message"] == "the run started"
    assert rows[0]["source"] == output_writing.LOG_SOURCE
    assert rows[0]["exception"] is None
    assert rows[0]["exception_type"] is None


def test_a_failure_is_recorded_with_its_type_and_the_traceback_of_the_line_that_raised():
    def emit(logger):
        try:
            raise RuntimeError("the query failed")
        except RuntimeError:
            logger.exception("an experiment failed")

    rows = log_rows_of(emit)

    assert rows[0]["log_level"] == "ERROR"
    assert rows[0]["exception_type"] == "RuntimeError"
    assert "the query failed" in rows[0]["exception"]
    assert 'raise RuntimeError("the query failed")' in rows[0]["exception"]


def test_a_record_asked_for_an_exception_with_none_in_flight_carries_none():
    rows = log_rows_of(lambda logger: logger.error("nothing raised", exc_info=True))

    assert rows[0]["exception"] is None
    assert rows[0]["exception_type"] is None


def test_what_a_record_is_about_becomes_the_columns_it_can_be_looked_up_by():
    rows = log_rows_of(
        lambda logger: logger.warning(
            "worth a look",
            extra={"experiment_slug": "an-experiment", "metric": "active_hours"},
        )
    )

    assert rows[0]["experiment_slug"] == "an-experiment"
    assert rows[0]["metric"] == "active_hours"
    assert rows[0]["log_level"] == "WARNING"


def test_the_columns_this_job_does_not_fill_yet_are_declared_and_left_empty():
    # Declared so that analysing on another basis, or in segments, is a value to write rather than
    # a column to add and every reader of the table to change.
    rows = log_rows_of(lambda logger: logger.info("the run started"))

    assert rows[0]["analysis_basis"] is None
    assert rows[0]["segment"] is None
    assert rows[0]["analysis_period"] is None


def test_a_runs_whole_log_is_one_appending_load_carrying_its_own_dates():
    # Appended, and to the table rather than to a partition decorator, so the rows land in the
    # partition their own as_of_date names.
    def emit(logger):
        logger.info("the run started")
        logger.warning("a recipe was skipped")
        logger.error("an experiment failed")

    client = RecordingClient()
    rows = log_rows_of(emit)

    written = output_writing.write_log_table(client, rows, output_writing.Outputs())

    assert written == 3
    assert [target for target, _, _ in client.loads] == [output_writing.LOG_TABLE]
    _, loaded, config = client.loads[0]
    assert len(loaded) == 3
    assert {row["as_of_date"] for row in loaded} == {AS_OF.isoformat()}
    assert config.write_disposition == "WRITE_APPEND"
    assert config.autodetect is False


def test_rerunning_a_date_keeps_the_earlier_attempts_log_rather_than_replacing_it():
    # The failed attempt is usually why the rerun exists, so replacing the date's partition would
    # delete the explanation on the way to producing the fix.
    client = RecordingClient()
    first = log_rows_of(lambda logger: logger.error("the first attempt died"))
    second = log_rows_of(lambda logger: logger.info("the rerun succeeded"))

    output_writing.write_log_table(client, first, output_writing.Outputs())
    output_writing.write_log_table(client, second, output_writing.Outputs())

    dispositions = {config.write_disposition for _, _, config in client.loads}
    assert dispositions == {"WRITE_APPEND"}
    assert all(target == output_writing.LOG_TABLE for target, _, _ in client.loads)
    assert [row["message"] for _, loaded, _ in client.loads for row in loaded] == [
        "the first attempt died",
        "the rerun succeeded",
    ]


def test_every_row_a_run_logs_carries_that_runs_own_start_time():
    # The only thing separating one attempt at a date from another, now that both are kept. Read
    # off each handler rather than compared between two wall clock readings, so the test does not
    # depend on two runs being constructed far enough apart to differ.
    def emit(logger):
        logger.info("the run started")
        logger.info("the run finished")

    first, first_rows = run_log_of(emit)
    second, second_rows = run_log_of(emit)

    assert {row["run_started_at"] for row in first_rows} == {
        first.run_started_at.isoformat()
    }
    assert {row["run_started_at"] for row in second_rows} == {
        second.run_started_at.isoformat()
    }
    assert first.run_started_at.tzinfo == datetime.timezone.utc


def test_the_log_table_is_partitioned_and_clustered_like_the_tables_it_sits_beside():
    client = RecordingClient()
    rows = log_rows_of(lambda logger: logger.info("the run started"))

    output_writing.write_log_table(client, rows, output_writing.Outputs())
    table, exists_ok = client.created[0]

    assert table.time_partitioning.field == output_writing.PARTITION_FIELD
    assert table.clustering_fields == output_writing.CLUSTERING_FIELDS
    assert exists_ok


CUMULATIVE_METRIC = Metric(
    name="active_hours",
    source="clients_daily",
    reducer=None,
    window_rules=(CUMULATIVE_WEEKLY,),
    friendly_name="Active hours",
    description="Time with user input.",
)

DISJOINT_METRIC = Metric(
    name="retained",
    source="clients_daily",
    reducer=None,
    window_rules=(DISJOINT_WEEKLY,),
    friendly_name="Retained",
)

THREE_ARMS = Experiment(
    slug="three-arms",
    start_date=datetime.date(2026, 7, 1),
    end_date=None,
    reference_branch="control",
    treatment_branches=("treatment-a", "treatment-b"),
    unit=units.resolve("firefox_desktop", "group_id"),
)


class UploadingBlob:
    def __init__(self, key, uploads):
        self.key = key
        self.uploads = uploads
        self.metadata = None

    def upload_from_string(self, data, content_type=None):
        self.uploads.append((self.key, self.metadata, data, content_type))


class UploadingBucket:
    def __init__(self, uploads):
        self.uploads = uploads

    def blob(self, key):
        return UploadingBlob(key, self.uploads)


class UploadingStorage:
    def __init__(self):
        self.uploads = []

    def bucket(self, name):
        return UploadingBucket(self.uploads)


def result(metric, index, kind, state, branch="treatment", segment=discovery.ALL_ENROLLED, **extra):
    window = discovery.window_at({"kind": kind, "length": 7}, index)
    return dict(
        metric=metric,
        segment=segment,
        window=window.label,
        window_kind=window.kind,
        window_start=window.start,
        window_end=window.end,
        branch=branch,
        reference_branch="control",
        state=state,
        **extra,
    )


def aggregates(n):
    return dict(AGGREGATES, n=n)


def build(
    experiment=EXPERIMENT,
    as_of=AS_OF,
    metrics=None,
    results=(),
    cells=None,
    units=None,
    extra_segment_units=None,
    segment_names=(discovery.ALL_ENROLLED,),
    problems=(),
):
    return output_writing.build_analysis(
        experiment,
        as_of,
        metrics or [CUMULATIVE_METRIC, DISJOINT_METRIC],
        list(results),
        cells or {},
        units or {},
        extra_segment_units or {},
        segment_names,
        list(problems),
    )


def unit_cell(n, mean):
    return dict(
        n=n,
        sum=n * mean,
        sum_squares=n * (mean * mean + 1.0),
        pre_sum=float(n),
        pre_sum_squares=float(n),
        sum_x_pre=n * mean,
    )


def covariate_cell():
    return dict(
        n=4, sum=8.0, sum_squares=20.0, pre_sum=4.0, pre_sum_squares=6.0, sum_x_pre=10.0
    )


def values_of(window):
    return [(branch.branch, branch.value.point) for branch in window.branches]


def is_empty(interval):
    return (interval.point, interval.lower, interval.upper) == (None, None, None)


def windows_of(analysis, metric_slug):
    metric = next(metric for metric in analysis.metrics if metric.slug == metric_slug)
    assert [segment.segment for segment in metric.segments] == ["all_enrolled"]
    return metric.segments[0].windows


def spans(windows):
    return [
        (window.window.kind.value, window.window.start_day, window.window.end_day)
        for window in windows
    ]


def test_the_blob_round_trips_through_the_published_schema():
    analysis = build(
        results=[result("active_hours", 1, "cumulative", "confident", point=5.0, lower=1.0,
                        upper=9.0, n_reference=40, n_treatment=41, theta=0.1)],
        cells={("active_hours", "cumu:1", "all_enrolled", "control"): aggregates(40)},
    )

    assert HighwindAnalysis.model_validate_json(analysis.model_dump_json()) == analysis


def winsorized_cell(
    n, mode, post_winsorize_threshold=None, pre_winsorize_threshold=None, clipped_share=None
):
    return dict(
        aggregates(n),
        winsorize_mode=mode,
        post_winsorize_threshold=post_winsorize_threshold,
        pre_winsorize_threshold=pre_winsorize_threshold,
        clipped_share=clipped_share,
    )


def test_a_quantile_metrics_window_carries_its_thresholds_and_clipped_share():
    # The job's own mode is "quantile", but it maps onto the published schema's unchanged
    # FRACTION label (see output_writing.WINSORIZE_MODE_BY_JOB_VALUE).
    analysis = build(
        results=[result("active_hours", 1, "cumulative", "confident", point=5.0, lower=1.0,
                        upper=9.0, n_reference=40, n_treatment=41, theta=0.1)],
        cells={
            ("active_hours", "cumu:1", "all_enrolled", "control"): winsorized_cell(
                40, "quantile", post_winsorize_threshold=500.0, pre_winsorize_threshold=2000.0,
                clipped_share=0.01,
            ),
            ("active_hours", "cumu:1", "all_enrolled", "treatment"): winsorized_cell(
                41, "quantile", post_winsorize_threshold=500.0, pre_winsorize_threshold=2000.0,
                clipped_share=0.02,
            ),
        },
    )
    window = windows_of(analysis, "active_hours")[0]

    assert window.winsorize_mode == HighwindWinsorizeMode.FRACTION
    assert window.post_winsorize_threshold == 500.0
    assert window.pre_winsorize_threshold == 2000.0
    assert {branch.branch: branch.clipped_share for branch in window.branches} == {
        "control": 0.01,
        "treatment": 0.02,
    }


def test_an_off_metrics_window_carries_mode_off_and_null_thresholds():
    analysis = build(
        results=[result("active_hours", 1, "cumulative", "confident", point=5.0, lower=1.0,
                        upper=9.0, n_reference=40, n_treatment=41, theta=0.1)],
        cells={
            ("active_hours", "cumu:1", "all_enrolled", "control"): winsorized_cell(
                40, "off", clipped_share=0.0
            ),
            ("active_hours", "cumu:1", "all_enrolled", "treatment"): winsorized_cell(
                41, "off", clipped_share=0.0
            ),
        },
    )
    window = windows_of(analysis, "active_hours")[0]

    assert window.winsorize_mode == HighwindWinsorizeMode.OFF
    assert window.post_winsorize_threshold is None
    assert window.pre_winsorize_threshold is None


def test_a_too_few_units_window_is_mapped_to_skipped():
    analysis = build(
        results=[result("active_hours", 1, "cumulative", "confident", point=5.0, lower=1.0,
                        upper=9.0, n_reference=40, n_treatment=41, theta=0.1)],
        cells={
            ("active_hours", "cumu:1", "all_enrolled", "control"): winsorized_cell(
                40, "skipped_too_few"
            ),
            ("active_hours", "cumu:1", "all_enrolled", "treatment"): winsorized_cell(
                41, "skipped_too_few"
            ),
        },
    )
    window = windows_of(analysis, "active_hours")[0]

    assert window.winsorize_mode == HighwindWinsorizeMode.SKIPPED


def test_an_unrecognised_winsorize_mode_is_refused():
    with pytest.raises(ValueError, match="bogus-mode"):
        output_writing.winsorize_mode_schema("bogus-mode")


def test_a_cell_with_no_winsorize_fields_leaves_the_window_fields_unset():
    analysis = build(
        results=[result("active_hours", 1, "cumulative", "confident", point=5.0, lower=1.0,
                        upper=9.0, n_reference=40, n_treatment=41, theta=0.1)],
        cells={("active_hours", "cumu:1", "all_enrolled", "control"): aggregates(40)},
    )
    window = windows_of(analysis, "active_hours")[0]

    assert window.winsorize_mode is None
    assert window.post_winsorize_threshold is None
    assert window.pre_winsorize_threshold is None
    assert all(branch.clipped_share is None for branch in window.branches)


def test_a_full_blob_with_winsorize_fields_validates_against_the_published_schema():
    # --validate-sql never writes a blob, so this is the only place a QUANTILE-mode blob is
    # actually built and checked against the published models before it reaches Experimenter.
    analysis = build(
        results=[result("active_hours", 1, "cumulative", "confident", point=5.0, lower=1.0,
                        upper=9.0, n_reference=40, n_treatment=41, theta=0.1)],
        cells={
            ("active_hours", "cumu:1", "all_enrolled", "control"): winsorized_cell(
                40, "quantile", post_winsorize_threshold=500.0, pre_winsorize_threshold=2000.0,
                clipped_share=0.01,
            ),
            ("active_hours", "cumu:1", "all_enrolled", "treatment"): winsorized_cell(
                41, "quantile", post_winsorize_threshold=500.0, pre_winsorize_threshold=2000.0,
                clipped_share=0.02,
            ),
        },
    )

    assert HighwindAnalysis.model_validate_json(analysis.model_dump_json()) == analysis


def test_a_blob_with_a_resolved_segment_round_trips_and_carries_both(caplog):
    segmented = Experiment(
        slug="an-experiment",
        start_date=datetime.date(2026, 7, 1),
        end_date=None,
        reference_branch="control",
        treatment_branches=("treatment",),
        unit=units.resolve("firefox_desktop", "normandy_id"),
        segments={
            "regular_user": discovery.SegmentDisplay(
                friendly_name="Regular user", description="Active on 14+ of 28 days."
            )
        },
    )
    analysis = build(
        experiment=segmented,
        metrics=[CUMULATIVE_METRIC],
        segment_names=("all_enrolled", "regular_user"),
        extra_segment_units={"regular_user": {"control": 30, "treatment": 28}},
        results=[
            result(
                "active_hours", 1, "cumulative", "confident", segment="all_enrolled", point=5.0,
                lower=1.0, upper=9.0, n_reference=40, n_treatment=41, theta=0.1,
            ),
            result(
                "active_hours", 1, "cumulative", "forming", segment="regular_user", point=2.0,
                lower=-1.0, upper=5.0, n_reference=30, n_treatment=28, theta=0.1,
            ),
        ],
        cells={
            ("active_hours", "cumu:1", "all_enrolled", "control"): aggregates(40),
            ("active_hours", "cumu:1", "regular_user", "control"): aggregates(30),
        },
    )

    assert HighwindAnalysis.model_validate_json(analysis.model_dump_json()) == analysis
    assert [segment.slug for segment in analysis.segments] == ["all_enrolled", "regular_user"]
    regular_user_segment = analysis.segments[1]
    assert regular_user_segment.friendly_name == "Regular user"
    assert regular_user_segment.description == "Active on 14+ of 28 days."
    assert [(branch.branch, branch.units) for branch in regular_user_segment.branches] == [
        ("control", 30),
        ("treatment", 28),
    ]
    [metric] = analysis.metrics
    assert [segment.segment for segment in metric.segments] == ["all_enrolled", "regular_user"]
    all_enrolled_point = metric.segments[0].windows[0].comparisons[0].relative.point
    regular_user_point = metric.segments[1].windows[0].comparisons[0].relative.point
    assert all_enrolled_point == pytest.approx(5.0)
    assert regular_user_point == pytest.approx(2.0)


def test_each_segments_window_reads_its_own_winsorize_cell():
    segmented = Experiment(
        slug="an-experiment",
        start_date=datetime.date(2026, 7, 1),
        end_date=None,
        reference_branch="control",
        treatment_branches=("treatment",),
        unit=units.resolve("firefox_desktop", "normandy_id"),
        segments={
            "regular_user": discovery.SegmentDisplay(
                friendly_name="Regular user", description="Active on 14+ of 28 days."
            )
        },
    )
    analysis = build(
        experiment=segmented,
        metrics=[CUMULATIVE_METRIC],
        segment_names=("all_enrolled", "regular_user"),
        extra_segment_units={"regular_user": {"control": 30, "treatment": 28}},
        results=[
            result(
                "active_hours", 1, "cumulative", "confident", segment="all_enrolled", point=5.0,
                lower=1.0, upper=9.0, n_reference=40, n_treatment=41, theta=0.1,
            ),
            result(
                "active_hours", 1, "cumulative", "forming", segment="regular_user", point=2.0,
                lower=-1.0, upper=5.0, n_reference=30, n_treatment=28, theta=0.1,
            ),
        ],
        cells={
            ("active_hours", "cumu:1", "all_enrolled", "control"): winsorized_cell(
                40, "quantile", post_winsorize_threshold=500.0, pre_winsorize_threshold=2000.0,
                clipped_share=0.01,
            ),
            ("active_hours", "cumu:1", "regular_user", "control"): winsorized_cell(
                30, "off", clipped_share=0.0
            ),
        },
    )
    [metric] = analysis.metrics
    all_enrolled_window = metric.segments[0].windows[0]
    regular_user_window = metric.segments[1].windows[0]

    assert all_enrolled_window.winsorize_mode == HighwindWinsorizeMode.FRACTION
    assert all_enrolled_window.post_winsorize_threshold == 500.0
    assert all_enrolled_window.pre_winsorize_threshold == 2000.0
    assert regular_user_window.winsorize_mode == HighwindWinsorizeMode.OFF
    assert regular_user_window.post_winsorize_threshold is None
    assert regular_user_window.pre_winsorize_threshold is None


def test_the_metadata_describes_the_experiment_reference_branch_first():
    analysis = build(experiment=THREE_ARMS)

    assert analysis.metadata.schema_version == output_writing.SCHEMA_VERSION
    assert analysis.metadata.experiment_slug == "three-arms"
    assert analysis.metadata.as_of_date == AS_OF
    assert analysis.metadata.pipeline_version == output_writing.PIPELINE_VERSION
    assert analysis.metadata.start_date == datetime.date(2026, 7, 1)
    assert analysis.metadata.end_date is None
    assert analysis.metadata.analysis_unit.value == "profile_group_id"
    assert analysis.metadata.reference_branch == "control"
    assert analysis.metadata.branches == ["control", "treatment-a", "treatment-b"]
    assert analysis.metadata.generated_at.tzinfo is not None


def test_there_is_one_all_enrolled_segment_counting_units_per_branch_reference_first():
    analysis = build(
        experiment=THREE_ARMS,
        cells={("active_hours", "cumu:1", "all_enrolled", "control"): aggregates(7)},
        units={"treatment-a": 48, "control": 50, "another-slugs-branch": 9},
    )

    [segment] = analysis.segments
    assert segment.slug == "all_enrolled"
    assert segment.friendly_name == "All enrolled"
    assert [(branch.branch, branch.units) for branch in segment.branches] == [
        ("control", 50),
        ("treatment-a", 48),
        ("treatment-b", 0),
    ]


def test_metrics_keep_their_display_order_and_names():
    analysis = build()

    described = [
        (metric.slug, metric.friendly_name, metric.description) for metric in analysis.metrics
    ]
    assert described == [
        ("active_hours", "Active hours", "Time with user input."),
        ("retained", "Retained", None),
    ]


def test_a_day_one_experiment_gets_one_not_started_window_per_rule_per_metric():
    day_one = Experiment(
        slug="day-one",
        start_date=AS_OF,
        end_date=None,
        reference_branch="control",
        treatment_branches=("treatment-a", "treatment-b"),
        unit=units.resolve("firefox_desktop", "normandy_id"),
    )

    analysis = build(experiment=day_one)

    for metric_slug, kind in (("active_hours", "cumulative"), ("retained", "disjoint")):
        [window] = windows_of(analysis, metric_slug)
        assert (window.window.kind.value, window.window.start_day, window.window.end_day) == (
            kind,
            0,
            6,
        )
        assert window.window.matures_on == datetime.date(2026, 8, 8)
        assert window.is_summary is False
        assert [(branch.branch, branch.n, is_empty(branch.value))
                for branch in window.branches] == [
            ("control", 0, True),
            ("treatment-a", 0, True),
            ("treatment-b", 0, True),
        ]
        assert [comparison.branch for comparison in window.comparisons] == [
            "treatment-a",
            "treatment-b",
        ]
        for comparison in window.comparisons:
            assert comparison.reference_branch == "control"
            assert comparison.state.value == "not_started"
            assert comparison.direction.value == "neutral"
            assert (comparison.n_reference, comparison.n_treatment) == (0, 0)
            assert is_empty(comparison.relative)
            assert is_empty(comparison.absolute)
            assert comparison.error is None


def test_matured_windows_come_first_then_the_next_one_as_not_started():
    analysis = build()

    cumulative = windows_of(analysis, "active_hours")
    assert spans(cumulative) == [
        ("cumulative", 0, 6),
        ("cumulative", 0, 13),
        ("cumulative", 0, 20),
        ("cumulative", 0, 27),
        ("cumulative", 0, 34),
    ]
    assert [window.comparisons[0].state.value for window in cumulative] == [
        "error",
        "error",
        "error",
        "error",
        "not_started",
    ]
    assert cumulative[-1].window.matures_on == datetime.date(2026, 8, 5)
    assert spans(windows_of(analysis, "retained"))[-1] == ("disjoint", 28, 34)


def test_an_ended_experiment_reports_no_window_that_has_not_matured():
    ended = Experiment(
        slug="ended",
        start_date=datetime.date(2026, 7, 1),
        end_date=AS_OF,
        reference_branch="control",
        treatment_branches=("treatment",),
        unit=units.resolve("firefox_desktop", "normandy_id"),
    )

    analysis = build(experiment=ended)

    assert analysis.metadata.end_date == AS_OF
    assert spans(windows_of(analysis, "active_hours"))[-1] == ("cumulative", 0, 27)
    assert all(
        window.comparisons[0].state.value != "not_started"
        for metric in analysis.metrics
        for window in metric.segments[0].windows
    )


def test_no_window_is_ever_marked_summary():
    analysis = build(
        results=[
            result("active_hours", 1, "cumulative", "forming", point=1.0, lower=-1.0, upper=3.0),
            result("active_hours", 2, "cumulative", "confident", point=2.0, lower=1.0, upper=3.0),
            result("active_hours", 3, "cumulative", "confident", point=-2.0, lower=-3.0,
                   upper=-1.0),
            result("active_hours", 4, "cumulative", "insufficient_data", n_reference=1,
                   n_treatment=1),
            result("retained", 1, "disjoint", "forming", point=1.0, lower=-1.0, upper=3.0),
            result("retained", 2, "disjoint", "insufficient_data"),
        ]
    )

    for metric in analysis.metrics:
        for segment in metric.segments:
            assert not any(window.is_summary for window in segment.windows)


def test_every_matured_window_is_reported_as_its_own_result():
    analysis = build(
        results=[
            result("active_hours", 1, "cumulative", "forming", point=1.0, lower=-1.0, upper=3.0),
            result("active_hours", 2, "cumulative", "confident", point=2.0, lower=1.0, upper=3.0),
            result("active_hours", 3, "cumulative", "confident", point=-2.0, lower=-3.0,
                   upper=-1.0),
            result("active_hours", 4, "cumulative", "insufficient_data", n_reference=1,
                   n_treatment=1),
        ]
    )

    windows = windows_of(analysis, "active_hours")
    assert [window.comparisons[0].state.value for window in windows] == [
        "forming",
        "confident",
        "confident",
        "insufficient_data",
        "not_started",
    ]
    relative = windows[1].comparisons[0].relative
    assert (relative.point, relative.lower, relative.upper) == (2.0, 1.0, 3.0)
    assert is_empty(windows[1].comparisons[0].absolute)


def test_a_matured_window_with_no_data_is_insufficient_rather_than_not_started():
    analysis = build(
        results=[result("active_hours", 1, "cumulative", "not_started")],
        cells={("active_hours", "cumu:1", "all_enrolled", "control"): aggregates(12)},
    )

    [comparison] = windows_of(analysis, "active_hours")[0].comparisons
    assert comparison.state.value == "insufficient_data"
    assert (comparison.n_reference, comparison.n_treatment) == (12, 0)


def test_each_branch_carries_its_units_for_the_window():
    analysis = build(
        experiment=THREE_ARMS,
        cells={
            ("active_hours", "cumu:1", "all_enrolled", "control"): aggregates(50),
            ("active_hours", "cumu:1", "all_enrolled", "treatment-b"): aggregates(47),
        },
    )

    branches = windows_of(analysis, "active_hours")[0].branches
    assert [(branch.branch, branch.n) for branch in branches] == [
        ("control", 50),
        ("treatment-a", 0),
        ("treatment-b", 47),
    ]
    assert all(is_empty(branch.value) for branch in branches)


def test_a_branch_value_is_its_mean_when_the_covariate_carries_no_adjustment():
    analysis = build(
        experiment=THREE_ARMS,
        results=[
            result("active_hours", 1, "cumulative", "forming", branch=branch, point=1.0,
                   lower=-1.0, upper=3.0)
            for branch in ("treatment-a", "treatment-b")
        ],
        cells={
            ("active_hours", "cumu:1", "all_enrolled", "control"): unit_cell(100, 2.0),
            ("active_hours", "cumu:1", "all_enrolled", "treatment-a"): unit_cell(100, 3.0),
            ("active_hours", "cumu:1", "all_enrolled", "treatment-b"): unit_cell(1, 5.0),
        },
    )

    assert values_of(windows_of(analysis, "active_hours")[0]) == [
        ("control", 2.0),
        ("treatment-a", 3.0),
        ("treatment-b", None),
    ]


def test_a_branch_values_recentring_cancels_out_when_both_branches_share_a_cell():
    # Both branches share the exact same cell, so whatever theta is fitted, the recentring by the
    # pooled pre-period mean must cancel it out and leave each branch at its own raw mean. It does
    # not on its own show that a difference between branches is adjusted for; see
    # test_a_branch_value_is_adjusted_by_the_windows_pooled_covariate_slope for that.
    analysis = build(
        results=[result("active_hours", 1, "cumulative", "forming", point=0.0, lower=-1.0,
                        upper=1.0)],
        cells={
            ("active_hours", "cumu:1", "all_enrolled", "control"): covariate_cell(),
            ("active_hours", "cumu:1", "all_enrolled", "treatment"): covariate_cell(),
        },
    )

    [(_, reference), (_, treatment)] = values_of(windows_of(analysis, "active_hours")[0])
    assert reference == pytest.approx(2.0)
    assert treatment == pytest.approx(2.0)


def test_a_branch_value_is_adjusted_by_the_windows_pooled_covariate_slope():
    control = dict(
        n=4, sum=14.0, sum_squares=54.0, pre_sum=6.0, pre_sum_squares=10.0, sum_x_pre=23.0
    )
    treatment = dict(
        n=4, sum=38.0, sum_squares=374.0, pre_sum=15.0, pre_sum_squares=59.0, sum_x_pre=147.0
    )
    analysis = build(
        results=[result("active_hours", 1, "cumulative", "forming", point=0.0, lower=-1.0,
                        upper=1.0)],
        cells={
            ("active_hours", "cumu:1", "all_enrolled", "control"): control,
            ("active_hours", "cumu:1", "all_enrolled", "treatment"): treatment,
        },
    )

    n = control["n"] + treatment["n"]
    sum_post = control["sum"] + treatment["sum"]
    sum_pre = control["pre_sum"] + treatment["pre_sum"]
    pre_variance = (
        control["pre_sum_squares"] + treatment["pre_sum_squares"] - sum_pre * sum_pre / n
    ) / (n - 1)
    covariance = (
        control["sum_x_pre"] + treatment["sum_x_pre"] - sum_pre * sum_post / n
    ) / (n - 1)
    theta = covariance / pre_variance
    pooled_pre_mean = sum_pre / n

    def adjusted(cell):
        return cell["sum"] / cell["n"] - theta * (cell["pre_sum"] / cell["n"] - pooled_pre_mean)

    [(_, reference_value), (_, treatment_value)] = values_of(
        windows_of(analysis, "active_hours")[0]
    )
    assert reference_value == pytest.approx(adjusted(control))
    assert treatment_value == pytest.approx(adjusted(treatment))
    assert reference_value != pytest.approx(control["sum"] / control["n"])
    assert treatment_value != pytest.approx(treatment["sum"] / treatment["n"])


def test_a_branch_value_stays_on_the_metrics_scale_when_the_pre_periods_differ():
    shifted = dict(
        n=4, sum=12.0, sum_squares=38.0, pre_sum=8.0, pre_sum_squares=18.0, sum_x_pre=26.0
    )
    baseline = dict(
        n=4, sum=8.0, sum_squares=18.0, pre_sum=4.0, pre_sum_squares=6.0, sum_x_pre=10.0
    )
    analysis = build(
        results=[result("active_hours", 1, "cumulative", "forming", point=0.0, lower=-1.0,
                        upper=1.0)],
        cells={
            ("active_hours", "cumu:1", "all_enrolled", "control"): baseline,
            ("active_hours", "cumu:1", "all_enrolled", "treatment"): shifted,
        },
    )

    [(_, reference), (_, treatment)] = values_of(windows_of(analysis, "active_hours")[0])
    assert reference == pytest.approx(2.5)
    assert treatment == pytest.approx(2.5)


def test_an_errored_comparison_leaves_its_branch_without_a_value():
    cells = {
        ("active_hours", "cumu:1", "all_enrolled", branch): unit_cell(100, mean)
        for branch, mean in (("control", 2.0), ("treatment-a", 3.0), ("treatment-b", 4.0))
    }
    three = build(
        experiment=THREE_ARMS,
        results=[
            result("active_hours", 1, "cumulative", "error", branch="treatment-a", error="boom"),
            result("active_hours", 1, "cumulative", "forming", branch="treatment-b", point=1.0,
                   lower=-1.0, upper=3.0),
        ],
        cells=cells,
    )
    two = build(
        results=[result("active_hours", 1, "cumulative", "error", error="boom")],
        cells={
            ("active_hours", "cumu:1", "all_enrolled", "control"): unit_cell(100, 2.0),
            ("active_hours", "cumu:1", "all_enrolled", "treatment"): unit_cell(100, 3.0),
        },
    )

    assert values_of(windows_of(three, "active_hours")[0]) == [
        ("control", 2.0),
        ("treatment-a", None),
        ("treatment-b", 4.0),
    ]
    assert values_of(windows_of(two, "active_hours")[0]) == [
        ("control", None),
        ("treatment", None),
    ]


RATIO_METRIC = Ratio(
    name="ad_click_rate",
    numerator=Metric(name="ad_clicks", source="newtab", reducer=None, window_rules=()),
    denominator=Metric(name="search_count", source="newtab", reducer=None, window_rules=()),
    window_rules=(CUMULATIVE_WEEKLY,),
    friendly_name="Ad click rate",
)


def ratio_cell_from_records(records, winsorize_mode="off"):
    """One branch's ratio sufficient-stats cell, summed from explicit per-unit
    (m_post, d_post, m_pre, d_pre) tuples, the same shape `sql_generation.ratio_rollup_select`
    produces."""
    return dict(
        n=len(records),
        sum_m=sum(m_post for m_post, d_post, m_pre, d_pre in records),
        sum_m_squares=sum(m_post**2 for m_post, d_post, m_pre, d_pre in records),
        sum_d=sum(d_post for m_post, d_post, m_pre, d_pre in records),
        sum_d_squares=sum(d_post**2 for m_post, d_post, m_pre, d_pre in records),
        sum_m_d=sum(m_post * d_post for m_post, d_post, m_pre, d_pre in records),
        pre_sum_m=sum(m_pre for m_post, d_post, m_pre, d_pre in records),
        pre_sum_m_squares=sum(m_pre**2 for m_post, d_post, m_pre, d_pre in records),
        pre_sum_d=sum(d_pre for m_post, d_post, m_pre, d_pre in records),
        pre_sum_d_squares=sum(d_pre**2 for m_post, d_post, m_pre, d_pre in records),
        pre_sum_m_d=sum(m_pre * d_pre for m_post, d_post, m_pre, d_pre in records),
        sum_m_post_m_pre=sum(m_post * m_pre for m_post, d_post, m_pre, d_pre in records),
        sum_d_post_d_pre=sum(d_post * d_pre for m_post, d_post, m_pre, d_pre in records),
        sum_m_post_d_pre=sum(m_post * d_pre for m_post, d_post, m_pre, d_pre in records),
        sum_m_pre_d_post=sum(m_pre * d_post for m_post, d_post, m_pre, d_pre in records),
        winsorize_mode=winsorize_mode,
        post_winsorize_threshold=None,
        pre_winsorize_threshold=None,
        clipped_share=None,
    )


# Constant pre values across units: no pre-period variance, so theta is always zero regardless of
# the post-period records, the same trick `unit_cell` uses for the plain-mean tests above.
NO_COVARIATE_RECORDS = [(2, 10, 1, 1), (3, 11, 1, 1), (1, 9, 1, 1), (4, 12, 1, 1)]

# No pre-period rows at all, rather than pre-period rows with no variance: every `_pre` sum is
# zero, the shape a covariate that was never available (no preenrollment data) takes.
NO_PRE_DATA_RECORDS = [(2, 10, 0, 0), (3, 11, 0, 0), (1, 9, 0, 0), (4, 12, 0, 0)]

VARYING_COVARIATE_RECORDS = [
    (2, 10, 1, 9), (3, 11, 2, 10), (1, 9, 0, 8), (4, 12, 3, 11), (2, 9, 1, 8),
    (5, 13, 2, 11), (0, 8, 0, 7), (3, 10, 1, 9), (4, 11, 3, 10), (1, 9, 1, 8),
]


def test_a_ratio_branch_value_is_its_ratio_of_sums_when_the_covariate_carries_no_adjustment():
    analysis = build(
        experiment=THREE_ARMS,
        metrics=[RATIO_METRIC],
        results=[
            result("ad_click_rate", 1, "cumulative", "forming", branch=branch, point=1.0,
                   lower=-1.0, upper=3.0)
            for branch in ("treatment-a", "treatment-b")
        ],
        cells={
            ("ad_click_rate", "cumu:1", "all_enrolled", "control"): ratio_cell_from_records(
                NO_COVARIATE_RECORDS
            ),
            ("ad_click_rate", "cumu:1", "all_enrolled", "treatment-a"): ratio_cell_from_records(
                NO_COVARIATE_RECORDS
            ),
        },
    )

    sums = [m_post for m_post, d_post, m_pre, d_pre in NO_COVARIATE_RECORDS]
    denominators = [d_post for m_post, d_post, m_pre, d_pre in NO_COVARIATE_RECORDS]
    expected = sum(sums) / sum(denominators)
    values = values_of(windows_of(analysis, "ad_click_rate")[0])
    assert values[0] == ("control", pytest.approx(expected))
    assert values[1] == ("treatment-a", pytest.approx(expected))
    assert values[2] == ("treatment-b", None)


def test_a_ratio_branch_value_is_its_ratio_of_sums_when_the_covariate_is_entirely_unavailable():
    analysis = build(
        experiment=THREE_ARMS,
        metrics=[RATIO_METRIC],
        results=[
            result("ad_click_rate", 1, "cumulative", "forming", branch=branch, point=1.0,
                   lower=-1.0, upper=3.0)
            for branch in ("treatment-a", "treatment-b")
        ],
        cells={
            ("ad_click_rate", "cumu:1", "all_enrolled", "control"): ratio_cell_from_records(
                NO_PRE_DATA_RECORDS
            ),
            ("ad_click_rate", "cumu:1", "all_enrolled", "treatment-a"): ratio_cell_from_records(
                NO_PRE_DATA_RECORDS
            ),
        },
    )

    sums = [m_post for m_post, d_post, m_pre, d_pre in NO_PRE_DATA_RECORDS]
    denominators = [d_post for m_post, d_post, m_pre, d_pre in NO_PRE_DATA_RECORDS]
    expected = sum(sums) / sum(denominators)
    values = values_of(windows_of(analysis, "ad_click_rate")[0])
    assert values[0] == ("control", pytest.approx(expected))
    assert values[1] == ("treatment-a", pytest.approx(expected))
    assert values[2] == ("treatment-b", None)


def test_a_ratio_branch_value_is_empty_for_every_branch_when_one_cannot_be_adjusted():
    # The reference branch has real pre-period data (VARYING_COVARIATE_RECORDS), so the window's
    # pooled theta is non-zero, but treatment-a's own pre-period denominator sum is zero. The
    # comparisons this run actually computed (via compute_statistics, not a hand-built result)
    # must come back as errors for every branch, and the branch values display path must leave
    # every branch empty rather than showing an adjusted control recentred against a collapsed
    # treatment-a.
    cells = {
        ("ad_click_rate", "cumu:1", "all_enrolled", "control"): ratio_cell_from_records(
            VARYING_COVARIATE_RECORDS
        ),
        ("ad_click_rate", "cumu:1", "all_enrolled", "treatment-a"): ratio_cell_from_records(
            NO_PRE_DATA_RECORDS
        ),
    }
    window = discovery.window_at({"kind": "cumulative", "length": 7}, 1)
    results = gbstats_compute.compute_statistics(THREE_ARMS, [RATIO_METRIC], [window], cells)

    analysis = build(experiment=THREE_ARMS, metrics=[RATIO_METRIC], results=results, cells=cells)

    comparisons = windows_of(analysis, "ad_click_rate")[0].comparisons
    assert all(comparison.state.value == "error" for comparison in comparisons)
    assert values_of(windows_of(analysis, "ad_click_rate")[0]) == [
        ("control", None),
        ("treatment-a", None),
        ("treatment-b", None),
    ]


def test_a_ratio_branch_values_recentring_cancels_out_when_both_branches_share_a_cell():
    # Both branches share the exact same cell, so whatever theta is fitted, the recentring by the
    # pooled pre-period ratio must cancel it out and leave each branch at its own raw ratio. It
    # does not on its own show that a difference between branches is adjusted for; see
    # test_a_ratio_branch_value_is_adjusted_by_the_windows_pooled_covariate_slope for that.
    cell = ratio_cell_from_records(VARYING_COVARIATE_RECORDS)
    analysis = build(
        metrics=[RATIO_METRIC],
        results=[result("ad_click_rate", 1, "cumulative", "forming", point=0.0, lower=-1.0,
                        upper=1.0)],
        cells={
            ("ad_click_rate", "cumu:1", "all_enrolled", "control"): cell,
            ("ad_click_rate", "cumu:1", "all_enrolled", "treatment"): cell,
        },
    )

    sums = [m_post for m_post, d_post, m_pre, d_pre in VARYING_COVARIATE_RECORDS]
    denominators = [d_post for m_post, d_post, m_pre, d_pre in VARYING_COVARIATE_RECORDS]
    expected = sum(sums) / sum(denominators)
    [(_, reference), (_, treatment)] = values_of(windows_of(analysis, "ad_click_rate")[0])
    assert reference == pytest.approx(expected)
    assert treatment == pytest.approx(expected)


def test_a_ratio_branch_value_is_adjusted_by_the_windows_pooled_covariate_slope():
    control = ratio_cell_from_records(VARYING_COVARIATE_RECORDS[:5])
    treatment = ratio_cell_from_records(VARYING_COVARIATE_RECORDS[5:])
    analysis = build(
        metrics=[RATIO_METRIC],
        results=[result("ad_click_rate", 1, "cumulative", "forming", point=0.0, lower=-1.0,
                        upper=1.0)],
        cells={
            ("ad_click_rate", "cumu:1", "all_enrolled", "control"): control,
            ("ad_click_rate", "cumu:1", "all_enrolled", "treatment"): treatment,
        },
    )

    raw_control = sum(m_post for m_post, d_post, m_pre, d_pre in VARYING_COVARIATE_RECORDS[:5])
    raw_control /= sum(d_post for m_post, d_post, m_pre, d_pre in VARYING_COVARIATE_RECORDS[:5])
    raw_treatment = sum(m_post for m_post, d_post, m_pre, d_pre in VARYING_COVARIATE_RECORDS[5:])
    raw_treatment /= sum(d_post for m_post, d_post, m_pre, d_pre in VARYING_COVARIATE_RECORDS[5:])
    [(_, reference), (_, treatment_value)] = values_of(windows_of(analysis, "ad_click_rate")[0])
    assert reference == pytest.approx(0.23691618949072032)
    assert treatment_value == pytest.approx(0.25324384289968194)
    assert reference != pytest.approx(raw_control)
    assert treatment_value != pytest.approx(raw_treatment)


def test_a_ratio_window_records_winsorization_as_off():
    analysis = build(
        metrics=[RATIO_METRIC],
        results=[result("ad_click_rate", 1, "cumulative", "forming", point=0.0, lower=-1.0,
                        upper=1.0)],
        cells={
            ("ad_click_rate", "cumu:1", "all_enrolled", "control"): ratio_cell_from_records(
                NO_COVARIATE_RECORDS
            ),
            ("ad_click_rate", "cumu:1", "all_enrolled", "treatment"): ratio_cell_from_records(
                NO_COVARIATE_RECORDS
            ),
        },
    )

    window = windows_of(analysis, "ad_click_rate")[0]
    assert window.winsorize_mode == HighwindWinsorizeMode.OFF
    assert window.post_winsorize_threshold is None
    assert window.pre_winsorize_threshold is None


def test_build_analysis_reports_a_ratio_metric_like_any_other():
    analysis = build(
        metrics=[RATIO_METRIC],
        results=[result("ad_click_rate", 1, "cumulative", "forming", point=2.0, lower=-1.0,
                        upper=5.0)],
        cells={
            ("ad_click_rate", "cumu:1", "all_enrolled", "control"): ratio_cell_from_records(
                NO_COVARIATE_RECORDS
            ),
            ("ad_click_rate", "cumu:1", "all_enrolled", "treatment"): ratio_cell_from_records(
                NO_COVARIATE_RECORDS
            ),
        },
    )

    assert [metric.slug for metric in analysis.metrics] == ["ad_click_rate"]
    assert analysis.metrics[0].friendly_name == "Ad click rate"
    comparisons = windows_of(analysis, "ad_click_rate")[0].comparisons
    assert comparisons[0].relative.point == 2.0


def test_build_analysis_reports_an_ordinary_metric_and_a_ratio_together():
    # The real case once a ratio ships: an experiment's own metrics list mixes its ordinary
    # guardrails with a ratio, built in one build_analysis call. Each must come out with its own
    # friendly name and its own branch values, with no cross-talk between the two.
    analysis = build(
        experiment=THREE_ARMS,
        metrics=[CUMULATIVE_METRIC, RATIO_METRIC],
        results=[
            result("active_hours", 1, "cumulative", "forming", branch=branch, point=1.0,
                   lower=-1.0, upper=3.0)
            for branch in ("treatment-a", "treatment-b")
        ]
        + [
            result("ad_click_rate", 1, "cumulative", "forming", branch=branch, point=2.0,
                   lower=-1.0, upper=5.0)
            for branch in ("treatment-a", "treatment-b")
        ],
        cells={
            ("active_hours", "cumu:1", "all_enrolled", "control"): unit_cell(100, 2.0),
            ("active_hours", "cumu:1", "all_enrolled", "treatment-a"): unit_cell(100, 3.0),
            ("ad_click_rate", "cumu:1", "all_enrolled", "control"): ratio_cell_from_records(
                NO_COVARIATE_RECORDS
            ),
            ("ad_click_rate", "cumu:1", "all_enrolled", "treatment-a"): ratio_cell_from_records(
                NO_COVARIATE_RECORDS
            ),
        },
    )

    assert {metric.slug for metric in analysis.metrics} == {"active_hours", "ad_click_rate"}
    by_slug = {metric.slug: metric for metric in analysis.metrics}
    assert by_slug["active_hours"].friendly_name == "Active hours"
    assert by_slug["ad_click_rate"].friendly_name == "Ad click rate"
    assert values_of(windows_of(analysis, "active_hours")[0]) == [
        ("control", 2.0),
        ("treatment-a", 3.0),
        ("treatment-b", None),
    ]
    sums = [m_post for m_post, d_post, m_pre, d_pre in NO_COVARIATE_RECORDS]
    denominators = [d_post for m_post, d_post, m_pre, d_pre in NO_COVARIATE_RECORDS]
    expected_ratio = sum(sums) / sum(denominators)
    ratio_values = values_of(windows_of(analysis, "ad_click_rate")[0])
    assert ratio_values[0] == ("control", pytest.approx(expected_ratio))
    assert ratio_values[1] == ("treatment-a", pytest.approx(expected_ratio))


def test_a_window_that_has_not_matured_has_no_branch_values():
    analysis = build()

    assert values_of(windows_of(analysis, "active_hours")[-1]) == [
        ("control", None),
        ("treatment", None),
    ]


def test_an_error_cell_carries_its_reason_and_its_log_record_names_the_window():
    def emit(logger):
        try:
            raise ZeroDivisionError("division by zero")
        except ZeroDivisionError:
            logger.exception(
                "an-experiment active_hours cumu:2 treatment failed",
                extra={
                    "experiment_slug": "an-experiment",
                    "metric": "active_hours",
                    "segment": "all_enrolled",
                    "window": discovery.window_at(CUMULATIVE_WEEKLY, 2),
                },
            )
        logger.info("progress is not an error")

    run_log, _ = run_log_of(emit)
    analysis = build(
        results=[ERROR_CELL], problems=run_log.problems_for("an-experiment")
    )

    comparison = windows_of(analysis, "active_hours")[1].comparisons[0]
    assert comparison.state.value == "error"
    assert comparison.error == "RuntimeError: boom"
    assert comparison.direction.value == "neutral"
    [error] = analysis.errors
    assert error.log_level.value == "ERROR"
    assert error.exception_type == "ZeroDivisionError"
    assert "division by zero" in error.exception
    assert error.metric == "active_hours"
    assert error.segment == "all_enrolled"
    assert (error.window.kind.value, error.window.start_day, error.window.end_day) == (
        "cumulative",
        0,
        13,
    )
    assert error.window.matures_on == datetime.date(2026, 7, 15)
    assert error.filename == "test_output_writing.py"
    assert error.func_name == "emit"


def test_the_run_log_keeps_warnings_about_this_experiment_and_the_run_but_no_other():
    def emit(logger):
        logger.warning("about this one", extra={"experiment_slug": "an-experiment"})
        logger.warning("about another", extra={"experiment_slug": "another"})
        logger.error("about the run")
        logger.info("progress", extra={"experiment_slug": "an-experiment"})

    run_log, _ = run_log_of(emit)

    messages = [
        (problem["message"], problem["log_level"].value)
        for problem in run_log.problems_for("an-experiment")
    ]
    assert messages == [("about this one", "WARNING"), ("about the run", "ERROR")]


def test_a_refused_experiment_gets_its_metadata_and_errors_and_nothing_else():
    run_log, _ = run_log_of(
        lambda logger: logger.warning(
            "skipped an-experiment: 400d old", extra={"experiment_slug": "an-experiment"}
        )
    )

    analysis = output_writing.build_refusal(
        EXPERIMENT, AS_OF, run_log.problems_for("an-experiment")
    )

    assert analysis.metadata.experiment_slug == "an-experiment"
    assert analysis.segments == []
    assert analysis.metrics == []
    assert [(error.message, error.window, error.metric) for error in analysis.errors] == [
        ("skipped an-experiment: 400d old", None, None)
    ]
    assert HighwindAnalysis.model_validate_json(analysis.model_dump_json()) == analysis


def test_a_local_run_writes_the_experiments_json_to_a_directory(tmp_path):
    outputs = output_writing.Outputs(local_blob_dir=str(tmp_path / "out"))
    analysis = build(results=[CONFIDENT_CELL, ERROR_CELL])

    path = output_writing.write_blob(None, analysis, outputs)
    text = pathlib.Path(path).read_text()

    assert pathlib.Path(path).name == "an_experiment.json"
    assert HighwindAnalysis.model_validate_json(text) == analysis
    assert set(json.loads(text)) == {"metadata", "segments", "metrics", "errors"}


def test_a_published_blob_carries_its_provenance_as_object_metadata():
    storage = UploadingStorage()
    analysis = build()

    path = output_writing.write_blob(storage, analysis, output_writing.Outputs())

    [(key, metadata, data, content_type)] = storage.uploads
    assert path == "gs://mozanalysis/highwind/an_experiment.json"
    assert key == "highwind/an_experiment.json"
    assert content_type == "application/json"
    assert metadata == {
        "as_of_date": "2026-08-01",
        "generated_at": analysis.metadata.generated_at.isoformat(),
        "pipeline_version": output_writing.PIPELINE_VERSION,
    }
    assert HighwindAnalysis.model_validate_json(data) == analysis


def test_a_comparison_carries_the_absolute_interval_beside_the_relative_one():
    analysis = build(
        results=[
            result(
                "active_hours", 1, "cumulative", "confident", point=10.0, lower=4.0,
                upper=16.0, n_reference=400, n_treatment=400,
                absolute=dict(point=0.2, lower=0.08, upper=0.32),
            )
        ]
    )

    comparison = windows_of(analysis, "active_hours")[0].comparisons[0]
    assert (comparison.relative.point, comparison.relative.lower, comparison.relative.upper) == (
        10.0,
        4.0,
        16.0,
    )
    assert (comparison.absolute.point, comparison.absolute.lower, comparison.absolute.upper) == (
        0.2,
        0.08,
        0.32,
    )
    assert comparison.direction.value == "positive"
    assert HighwindAnalysis.model_validate_json(analysis.model_dump_json()) == analysis


def test_the_absolute_interval_stays_out_of_the_statistics_table():
    client = RecordingClient()
    cell = dict(CONFIDENT_CELL, absolute=dict(point=0.2, lower=0.08, upper=0.32))

    output_writing.write_tables(
        client, AS_OF, discovery.DEFAULT_APP_NAME, {"an-experiment": [cell]}, {},
        output_writing.Outputs(),
    )

    [row] = client.loads[0][1]
    assert "absolute" not in row
    assert row["point"] == 10.0


def branch_interval(n):
    analysis = build(
        results=[result("active_hours", 1, "cumulative", "forming", point=1.0, lower=-1.0,
                        upper=3.0)],
        cells={
            ("active_hours", "cumu:1", "all_enrolled", "control"): unit_cell(n, 2.0),
            ("active_hours", "cumu:1", "all_enrolled", "treatment"): unit_cell(n, 3.0),
        },
    )
    return windows_of(analysis, "active_hours")[0].branches[0].value


def test_a_branch_interval_is_the_always_valid_halfwidth_around_its_value():
    interval = branch_interval(100)

    expected = sequential_interval_halfwidth(
        100 / 99, 100, gbstats_compute.tuning_parameter(100), 0.05
    )
    assert interval.lower < interval.point < interval.upper
    assert interval.point == pytest.approx(2.0)
    assert interval.upper - interval.point == pytest.approx(expected)
    assert interval.point - interval.lower == pytest.approx(expected)


def test_a_branch_interval_narrows_as_its_units_grow():
    small, large = branch_interval(100), branch_interval(10000)

    assert large.upper - large.lower < small.upper - small.lower
    assert large.lower < large.point < large.upper


def test_a_comparison_without_a_relative_interval_has_no_absolute_interval():
    analysis = build(
        results=[result("active_hours", 1, "cumulative", "insufficient_data", n_reference=1,
                        n_treatment=1)]
    )

    comparison = windows_of(analysis, "active_hours")[0].comparisons[0]
    assert comparison.state.value == "insufficient_data"
    assert is_empty(comparison.relative)
    assert is_empty(comparison.absolute)
