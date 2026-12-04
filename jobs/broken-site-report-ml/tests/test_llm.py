import subprocess
import sys
from pathlib import Path
from unittest import TestCase
from unittest.mock import Mock, patch

from click.testing import CliRunner

from broken_site_report_ml import main as job

MAIN_PY = Path(__file__).resolve().parents[1] / "broken_site_report_ml" / "main.py"

# If the request changes, bump LLM_PROMPT_VERSION and add its fingerprint here.
REQUEST_FINGERPRINTS = {
    "v1": "bee30d3dfccec6f17d967073bd5e79558db6e0817c4dfdc13ef5271796162c5c",
}

DATASET = "test_dataset"
PREDICTIONS_TABLE = f"{DATASET}.llm_predictions"
RUNS_TABLE = f"{DATASET}.llm_classification_runs"


def dashboard_score(label, probability):
    """How WebCompatManager's transform_ml_label reads a prediction row."""
    if label == "valid":
        return probability
    if label == "invalid":
        return 1 - probability
    return None


def gemini_result(uuid, category="valid_vague", status="", age_minutes=10):
    return {
        "uuid": uuid,
        "category": category,
        "status": status,
        "age_minutes": age_minutes,
    }


def failed_result(uuid, age_minutes=10):
    return gemini_result(uuid, None, "RESOURCE_EXHAUSTED: quota", age_minutes)


class TestLlmConfig(TestCase):
    def test_request_matches_prompt_version(self):
        self.assertEqual(
            job.llm_request_fingerprint(),
            REQUEST_FINGERPRINTS[job.LLM_PROMPT_VERSION],
        )

    def test_every_category_has_a_score(self):
        categories = {name for name, _ in job.LLM_CATEGORIES}
        self.assertEqual(set(job.LLM_SCORES), categories | {job.LLM_UNCLASSIFIED})

    def test_output_schema_lists_exactly_the_categories(self):
        for name, _ in job.LLM_CATEGORIES:
            self.assertIn(f"'{name}'", job.LLM_OUTPUT_SCHEMA)
        self.assertNotIn(job.LLM_UNCLASSIFIED, job.LLM_OUTPUT_SCHEMA)

    def test_scores_as_the_dashboard_reads_them(self):
        expected = {
            "valid_specific": 0.96,
            "valid_vague": 0.56,
            job.LLM_UNCLASSIFIED: 0.51,
            "invalid_unrelated": 0.08,
            "invalid_meaningless": 0.01,
            "invalid_spam_abuse": 0.01,
        }
        for category, score in expected.items():
            label, probability = job.LLM_SCORES[category]
            self.assertIn(label, ("valid", "invalid"))
            self.assertTrue(0 < probability < 1)
            self.assertAlmostEqual(dashboard_score(label, probability), score)

    def test_scores_sit_on_the_intended_side_of_each_threshold(self):
        # (clustered: > 0.03, on spikes page: > 0.10, counts as valid: > 0.5,
        #  may form a cluster alone: >= 0.60)
        expected = {
            "valid_specific": (True, True, True, True),
            "valid_vague": (True, True, True, False),
            job.LLM_UNCLASSIFIED: (True, True, True, False),
            "invalid_unrelated": (True, False, False, False),
            "invalid_meaningless": (False, False, False, False),
            "invalid_spam_abuse": (False, False, False, False),
        }
        for category, sides in expected.items():
            score = dashboard_score(*job.LLM_SCORES[category])
            self.assertEqual(
                (score > 0.03, score > 0.10, score > 0.5, score >= 0.60),
                sides,
                category,
            )
            for threshold in (0.03, 0.10, 0.5, 0.60):
                self.assertGreater(abs(score - threshold), 0.005, category)
            # The dashboard's slider moves in steps of 0.05 and compares with ">".
            self.assertGreater(abs(score * 20 - round(score * 20)), 0.05, category)


class TestLlmResults(TestCase):
    def test_split_llm_results(self):
        ok = gemini_result("a", "valid_specific")
        ok_null_status = gemini_result("b", "invalid_unrelated", status=None)
        error = failed_result("c")
        no_category = gemini_result("d", None)
        unknown_category = gemini_result("e", "something_else")
        not_from_gemini = gemini_result("f", job.LLM_UNCLASSIFIED)

        classified, failed = job.split_llm_results(
            [ok, ok_null_status, error, no_category, unknown_category, not_from_gemini]
        )

        self.assertEqual(classified, [ok, ok_null_status])
        self.assertEqual(
            failed, [error, no_category, unknown_category, not_from_gemini]
        )

    def test_prediction_row_matches_schema_and_holds_no_text(self):
        row = job.llm_prediction_row("a", "invalid_unrelated", "2026-01-01T00:00:00")

        self.assertEqual(set(row), {field.name for field in job.LLM_PREDICTIONS_SCHEMA})
        self.assertEqual(row["report_uuid"], "a")
        self.assertEqual((row["label"], row["probability"]), ("invalid", 0.92))
        self.assertEqual(row["model"], job.LLM_ENDPOINT)
        self.assertEqual(row["prompt_version"], job.LLM_PROMPT_VERSION)


class TestLlmQuery(TestCase):
    def test_get_llm_classifications(self):
        mock_client = Mock()
        rows = [gemini_result("a")]
        mock_client.query.return_value.result.return_value = rows

        result = job.get_llm_classifications(mock_client, DATASET, 20)

        self.assertEqual(result, rows)
        mock_client.query.assert_called_once()
        query = mock_client.query.call_args.args[0]
        job_config = mock_client.query.call_args.kwargs["job_config"]

        self.assertIn("user_reports_live", query)
        self.assertIn(f"`{PREDICTIONS_TABLE}`", query)
        self.assertIn("AI.GENERATE", query)
        self.assertIn(f"'{job.LLM_ENDPOINT}'", query)
        # The prompt is passed as a parameter, not pasted into the SQL.
        self.assertNotIn("Report broken site", query)
        parameters = {p.name: p.value for p in job_config.query_parameters}
        self.assertEqual(
            parameters,
            {
                "prompt_prefix": job.LLM_PROMPT_PREFIX,
                "prompt_suffix": job.LLM_PROMPT_SUFFIX,
                "max_reports": 20,
            },
        )
        self.assertFalse(job_config.use_query_cache)
        # The client library hands the timeout back as a string.
        self.assertEqual(int(job_config.job_timeout_ms), job.LLM_QUERY_TIMEOUT_MS)


class TestLlmWrites(TestCase):
    def test_ensure_llm_tables(self):
        mock_client = Mock()
        mock_client.project = "test-project"

        job.ensure_llm_tables(mock_client, DATASET)

        created = {
            str(call.args[0].reference): call.kwargs
            for call in mock_client.create_table.call_args_list
        }
        self.assertEqual(
            created,
            {
                f"test-project.{PREDICTIONS_TABLE}": {"exists_ok": True},
                f"test-project.{RUNS_TABLE}": {"exists_ok": True},
            },
        )

    def test_append_rows_skips_an_empty_list(self):
        mock_client = Mock()

        job.append_rows(mock_client, PREDICTIONS_TABLE, job.LLM_PREDICTIONS_SCHEMA, [])

        mock_client.load_table_from_json.assert_not_called()

    def test_append_rows_uses_a_load_job_into_an_existing_table(self):
        mock_client = Mock()
        rows = [job.llm_prediction_row("a", "valid_vague", "2026-01-01T00:00:00")]

        job.append_rows(
            mock_client, PREDICTIONS_TABLE, job.LLM_PREDICTIONS_SCHEMA, rows
        )

        mock_client.load_table_from_json.assert_called_once()
        call = mock_client.load_table_from_json.call_args
        self.assertEqual(call.args, (rows, PREDICTIONS_TABLE))
        job_config = call.kwargs["job_config"]
        self.assertEqual(job_config.write_disposition, "WRITE_APPEND")
        self.assertEqual(job_config.create_disposition, "CREATE_NEVER")
        mock_client.load_table_from_json.return_value.result.assert_called_once()
        mock_client.insert_rows_json.assert_not_called()

    def test_append_rows_raises_when_the_load_fails(self):
        mock_client = Mock()
        load_job = mock_client.load_table_from_json.return_value
        load_job.result.side_effect = RuntimeError("load failed")
        rows = [job.llm_prediction_row("a", "valid_vague", "2026-01-01T00:00:00")]

        with self.assertRaises(RuntimeError):
            job.append_rows(
                mock_client, PREDICTIONS_TABLE, job.LLM_PREDICTIONS_SCHEMA, rows
            )


@patch("broken_site_report_ml.main.append_rows")
@patch("broken_site_report_ml.main.get_llm_classifications")
@patch("broken_site_report_ml.main.ensure_llm_tables", Mock())
class TestClassifyWithLlm(TestCase):
    def written(self, mock_append_rows):
        """Rows passed to append_rows, by table."""
        written = {PREDICTIONS_TABLE: [], RUNS_TABLE: []}
        for call in mock_append_rows.call_args_list:
            written[call.args[1]] += call.args[3]
        return written

    def assert_run(self, run, is_ok, selected, classified, failed):
        self.assertEqual(
            (run["is_ok"], run["selected"], run["classified"], run["failed"]),
            (is_ok, selected, classified, failed),
        )

    def test_saves_classifications_and_records_the_run(self, mock_get, mock_append):
        mock_get.return_value = [
            gemini_result("a", "valid_specific"),
            gemini_result("b", "invalid_meaningless"),
        ]

        job.classify_with_llm(Mock(), DATASET, 20)

        mock_get.assert_called_once()
        self.assertEqual(mock_get.call_args.args[1:], (DATASET, 20))
        written = self.written(mock_append)
        self.assertEqual(
            [
                (r["report_uuid"], r["category"], r["label"], r["probability"])
                for r in written[PREDICTIONS_TABLE]
            ],
            [
                ("a", "valid_specific", "valid", 0.96),
                ("b", "invalid_meaningless", "invalid", 0.99),
            ],
        )
        self.assertEqual(len(written[RUNS_TABLE]), 1)
        self.assert_run(written[RUNS_TABLE][0], True, 2, 2, 0)
        self.assertIsNone(written[RUNS_TABLE][0]["error"])

    def test_records_a_run_when_there_is_nothing_to_do(self, mock_get, mock_append):
        mock_get.return_value = []

        job.classify_with_llm(Mock(), DATASET, 20)

        written = self.written(mock_append)
        self.assertEqual(written[PREDICTIONS_TABLE], [])
        self.assert_run(written[RUNS_TABLE][0], True, 0, 0, 0)

    def test_failed_reports_are_left_for_the_next_run(self, mock_get, mock_append):
        mock_get.return_value = [
            gemini_result("a"),
            gemini_result("b"),
            failed_result("c"),
            gemini_result("d", "not_a_category"),
        ]

        job.classify_with_llm(Mock(), DATASET, 20)

        written = self.written(mock_append)
        self.assertEqual(
            [r["report_uuid"] for r in written[PREDICTIONS_TABLE]], ["a", "b"]
        )
        self.assert_run(written[RUNS_TABLE][0], True, 4, 2, 2)

    def test_old_failures_become_unclassified_in_a_healthy_run(
        self, mock_get, mock_append
    ):
        old = job.LLM_FAIL_OPEN_AFTER_MINUTES
        mock_get.return_value = [
            gemini_result("a"),
            failed_result("old", age_minutes=old),
            gemini_result("b"),
            failed_result("young", age_minutes=old - 1),
        ]

        job.classify_with_llm(Mock(), DATASET, 20)

        rows = {
            r["report_uuid"]: r for r in self.written(mock_append)[PREDICTIONS_TABLE]
        }
        self.assertEqual(set(rows), {"a", "b", "old"})
        self.assertEqual(rows["old"]["category"], job.LLM_UNCLASSIFIED)
        self.assertEqual(
            (rows["old"]["label"], rows["old"]["probability"]), ("valid", 0.51)
        )

    def test_an_outage_does_not_mark_reports_unclassified(self, mock_get, mock_append):
        old = job.LLM_FAIL_OPEN_AFTER_MINUTES
        mock_get.return_value = [
            gemini_result("a"),
            failed_result("b", age_minutes=old),
            failed_result("c", age_minutes=old),
        ]

        with self.assertRaises(job.LlmUnhealthyRun):
            job.classify_with_llm(Mock(), DATASET, 20)

        written = self.written(mock_append)
        self.assertEqual([r["report_uuid"] for r in written[PREDICTIONS_TABLE]], ["a"])
        self.assert_run(written[RUNS_TABLE][0], False, 3, 1, 2)
        self.assertIn("2 of 3", written[RUNS_TABLE][0]["error"])

    def test_a_small_run_is_not_judged_unhealthy(self, mock_get, mock_append):
        mock_get.return_value = [failed_result("a"), failed_result("b")]

        job.classify_with_llm(Mock(), DATASET, 20)

        written = self.written(mock_append)
        self.assertEqual(written[PREDICTIONS_TABLE], [])
        self.assert_run(written[RUNS_TABLE][0], True, 2, 0, 2)

    def test_a_failed_query_is_recorded_and_raised(self, mock_get, mock_append):
        mock_get.side_effect = RuntimeError("permission denied")

        with self.assertRaisesRegex(RuntimeError, "permission denied"):
            job.classify_with_llm(Mock(), DATASET, 20)

        written = self.written(mock_append)
        self.assertEqual(written[PREDICTIONS_TABLE], [])
        self.assert_run(written[RUNS_TABLE][0], False, 0, 0, 0)
        self.assertEqual(written[RUNS_TABLE][0]["error"], "permission denied")

    def test_a_failed_write_is_recorded_and_raised(self, mock_get, mock_append):
        mock_get.return_value = [gemini_result("a")]

        def fail_predictions(client, table, schema, rows):
            if table == PREDICTIONS_TABLE:
                raise RuntimeError("load failed")

        mock_append.side_effect = fail_predictions

        with self.assertRaisesRegex(RuntimeError, "load failed"):
            job.classify_with_llm(Mock(), DATASET, 20)

        run_calls = [c for c in mock_append.call_args_list if c.args[1] == RUNS_TABLE]
        self.assert_run(run_calls[0].args[3][0], False, 1, 1, 0)

    def test_the_first_error_wins_when_recording_fails_too(self, mock_get, mock_append):
        mock_get.side_effect = RuntimeError("permission denied")
        mock_append.side_effect = RuntimeError("cannot record")

        with self.assertRaisesRegex(RuntimeError, "permission denied"):
            job.classify_with_llm(Mock(), DATASET, 20)


class TestShadowMode(TestCase):
    @patch("broken_site_report_ml.main.classify_with_llm")
    def test_run_llm_shadow_never_raises(self, mock_classify_with_llm):
        mock_classify_with_llm.side_effect = RuntimeError("permission denied")
        mock_client = Mock()

        job.run_llm_shadow(mock_client, DATASET, 20)

        mock_classify_with_llm.assert_called_once_with(mock_client, DATASET, 20)

    @patch("broken_site_report_ml.main.classify_with_bugbug")
    @patch("broken_site_report_ml.main.select_and_translate")
    def test_bugbug_pipeline_stops_when_there_are_no_reports(
        self, mock_select_and_translate, mock_classify_with_bugbug
    ):
        mock_select_and_translate.return_value = ([], "2023-11-20T00:00:00")

        job.run_bugbug_pipeline(Mock(), DATASET)

        mock_classify_with_bugbug.assert_not_called()

    @patch("broken_site_report_ml.main.classify_with_bugbug")
    @patch("broken_site_report_ml.main.select_and_translate")
    def test_bugbug_pipeline_classifies_the_selected_reports(
        self, mock_select_and_translate, mock_classify_with_bugbug
    ):
        reports = [{"uuid": "a", "body": "test", "title": "https://example.com"}]
        mock_select_and_translate.return_value = (reports, "2023-11-20T00:00:00")
        mock_client = Mock()

        job.run_bugbug_pipeline(mock_client, DATASET)

        mock_classify_with_bugbug.assert_called_once_with(mock_client, DATASET, reports)


@patch("broken_site_report_ml.main.classify_with_llm")
@patch("broken_site_report_ml.main.run_bugbug_pipeline")
@patch("broken_site_report_ml.main.bigquery.Client")
class TestMainCommand(TestCase):
    # The arguments the Airflow DAG passes.
    AIRFLOW_ARGS = ["--bq_project_id", "test-project", "--bq_dataset_id", DATASET]

    def invoke(self, args):
        return CliRunner().invoke(job.main, args)

    def test_airflow_command_runs_bugbug_then_gemini(
        self, mock_bq_client, mock_bugbug, mock_llm
    ):
        steps = Mock()
        steps.attach_mock(mock_bugbug, "bugbug")
        steps.attach_mock(mock_llm, "llm")

        result = self.invoke(self.AIRFLOW_ARGS)

        self.assertEqual(result.exit_code, 0, result.output)
        mock_bq_client.assert_called_once_with(project="test-project")
        client = mock_bq_client.return_value
        self.assertEqual([call[0] for call in steps.mock_calls], ["bugbug", "llm"])
        mock_bugbug.assert_called_once_with(client, DATASET)
        mock_llm.assert_called_once_with(client, DATASET, job.LLM_DEFAULT_MAX_REPORTS)

    def test_gemini_still_runs_when_bugbug_fails(
        self, mock_bq_client, mock_bugbug, mock_llm
    ):
        mock_bugbug.side_effect = RuntimeError("bugbug timed out")

        result = self.invoke(self.AIRFLOW_ARGS)

        mock_llm.assert_called_once()
        self.assertNotEqual(result.exit_code, 0)
        self.assertIsInstance(result.exception, RuntimeError)
        self.assertEqual(str(result.exception), "bugbug timed out")

    def test_a_gemini_failure_does_not_fail_the_job(
        self, mock_bq_client, mock_bugbug, mock_llm
    ):
        mock_llm.side_effect = RuntimeError("permission denied")

        result = self.invoke(self.AIRFLOW_ARGS)

        mock_bugbug.assert_called_once()
        self.assertEqual(result.exit_code, 0, result.output)

    def test_llm_only_skips_bugbug_and_lets_errors_through(
        self, mock_bq_client, mock_bugbug, mock_llm
    ):
        mock_llm.side_effect = RuntimeError("permission denied")

        result = self.invoke(
            self.AIRFLOW_ARGS + ["--llm_only", "--llm_max_reports", "20"]
        )

        mock_bugbug.assert_not_called()
        mock_llm.assert_called_once_with(mock_bq_client.return_value, DATASET, 20)
        self.assertNotEqual(result.exit_code, 0)
        self.assertEqual(str(result.exception), "permission denied")


class TestScript(TestCase):
    def test_main_py_starts_as_a_script(self):
        # Airflow runs `python broken_site_report_ml/main.py`, not the package.
        result = subprocess.run(
            [sys.executable, str(MAIN_PY), "--help"],
            capture_output=True,
            text=True,
        )

        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("--llm_only", result.stdout)
