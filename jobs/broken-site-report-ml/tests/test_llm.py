from unittest import TestCase
from unittest.mock import Mock, patch

from click.testing import CliRunner

from broken_site_report_ml import main as job

# If the request changes, bump LLM_PROMPT_VERSION and add its fingerprint here.
REQUEST_FINGERPRINTS = {
    "v1": "bee30d3dfccec6f17d967073bd5e79558db6e0817c4dfdc13ef5271796162c5c",
    "v2": "0dc6c0a6de1978e14547cdf0f05f6c0a24f8a0f353b5ebd63f5b67c2cbd74bdc",
}

DATASET = "test_dataset"
PREDICTIONS_TABLE = f"{DATASET}.llm_predictions"
RUNS_TABLE = f"{DATASET}.llm_classification_runs"


def gemini_result(
    uuid, category="valid_vague", status="", age_minutes=10, harmful_site=False
):
    return {
        "uuid": uuid,
        "category": category,
        "harmful_site": harmful_site,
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
        self.assertEqual(
            set(job.LLM_SCORES),
            categories | {job.LLM_HARMFUL_SITE, job.LLM_UNCLASSIFIED},
        )

    def test_scores_sit_on_the_intended_side_of_each_dashboard_threshold(self):
        # (clustered: > 0.03, on spikes page: > 0.10, counts as valid: > 0.5,
        #  may form a cluster alone: >= 0.60)
        expected = {
            "valid_specific": (True, True, True, True),
            "valid_vague": (True, True, True, False),
            job.LLM_UNCLASSIFIED: (True, True, True, False),
            "invalid_unrelated": (True, False, False, False),
            job.LLM_HARMFUL_SITE: (False, False, False, False),
            "invalid_meaningless": (False, False, False, False),
            "invalid_spam_abuse": (False, False, False, False),
        }
        for category, sides in expected.items():
            label, probability = job.LLM_SCORES[category]
            # The dashboard reads ("invalid", p) as a valid-probability of 1 - p.
            score = probability if label == "valid" else 1 - probability
            self.assertEqual(
                (score > 0.03, score > 0.10, score > 0.5, score >= 0.60),
                sides,
                category,
            )


class TestSplitLlmResults(TestCase):
    def test_split_llm_results(self):
        ok = gemini_result("a", "valid_specific")
        ok_null_status = gemini_result("b", "invalid_unrelated", status=None)
        error = failed_result("c")
        no_category = gemini_result("d", None)
        unknown_category = gemini_result("e", "something_else")

        classified, failed = job.split_llm_results(
            [ok, ok_null_status, error, no_category, unknown_category]
        )

        self.assertEqual(classified, [ok, ok_null_status])
        self.assertEqual(failed, [error, no_category, unknown_category])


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
        self.assert_run(written[RUNS_TABLE][0], True, 2, 2, 0)

    def test_harmful_site_answer_only_renames_invalid_unrelated(
        self, mock_get, mock_append
    ):
        mock_get.return_value = [
            gemini_result("a", "invalid_unrelated", harmful_site=True),
            gemini_result("b", "invalid_unrelated"),
            gemini_result("c", "valid_specific", harmful_site=True),
        ]

        job.classify_with_llm(Mock(), DATASET, 20)

        self.assertEqual(
            [r["category"] for r in self.written(mock_append)[PREDICTIONS_TABLE]],
            [job.LLM_HARMFUL_SITE, "invalid_unrelated", "valid_specific"],
        )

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
        ]

        job.classify_with_llm(Mock(), DATASET, 20)

        written = self.written(mock_append)
        self.assertEqual(
            [r["report_uuid"] for r in written[PREDICTIONS_TABLE]], ["a", "b"]
        )
        self.assert_run(written[RUNS_TABLE][0], True, 3, 2, 1)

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

    def test_a_failed_query_is_recorded_and_raised(self, mock_get, mock_append):
        mock_get.side_effect = RuntimeError("permission denied")

        with self.assertRaisesRegex(RuntimeError, "permission denied"):
            job.classify_with_llm(Mock(), DATASET, 20)

        written = self.written(mock_append)
        self.assertEqual(written[PREDICTIONS_TABLE], [])
        self.assert_run(written[RUNS_TABLE][0], False, 0, 0, 0)
        self.assertEqual(written[RUNS_TABLE][0]["error"], "permission denied")


REPORTS = [{"uuid": "a"}]


@patch("broken_site_report_ml.main.classify_with_bugbug")
@patch("broken_site_report_ml.main.classify_with_llm")
@patch(
    "broken_site_report_ml.main.select_and_translate",
    return_value=(REPORTS, "2026-01-01T00:00:00"),
)
@patch("broken_site_report_ml.main.bigquery.Client")
class TestMainCommand(TestCase):
    # The arguments the Airflow DAG passes.
    AIRFLOW_ARGS = ["--bq_project_id", "test-project", "--bq_dataset_id", DATASET]

    def invoke(self, args):
        return CliRunner().invoke(job.main, args)

    def test_airflow_command_runs_translation_then_gemini_then_bugbug(
        self, mock_bq_client, mock_translate, mock_llm, mock_bugbug
    ):
        steps = Mock()
        steps.attach_mock(mock_translate, "translate")
        steps.attach_mock(mock_llm, "llm")
        steps.attach_mock(mock_bugbug, "bugbug")

        result = self.invoke(self.AIRFLOW_ARGS)

        self.assertEqual(result.exit_code, 0, result.output)
        self.assertEqual(
            [call[0] for call in steps.mock_calls], ["translate", "llm", "bugbug"]
        )
        client = mock_bq_client.return_value
        mock_llm.assert_called_once_with(client, DATASET, job.LLM_DEFAULT_MAX_REPORTS)
        mock_bugbug.assert_called_once_with(client, DATASET, REPORTS)

    def test_a_gemini_failure_fails_the_job_after_bugbug_has_run(
        self, mock_bq_client, mock_translate, mock_llm, mock_bugbug
    ):
        mock_llm.side_effect = RuntimeError("permission denied")

        result = self.invoke(self.AIRFLOW_ARGS)

        mock_bugbug.assert_called_once()
        self.assertNotEqual(result.exit_code, 0)
        self.assertEqual(str(result.exception), "permission denied")

    def test_nothing_is_classified_when_translation_fails(
        self, mock_bq_client, mock_translate, mock_llm, mock_bugbug
    ):
        mock_translate.side_effect = RuntimeError("translation failed")

        result = self.invoke(self.AIRFLOW_ARGS)

        mock_llm.assert_not_called()
        mock_bugbug.assert_not_called()
        self.assertNotEqual(result.exit_code, 0)

    def test_llm_only_skips_translation_and_bugbug(
        self, mock_bq_client, mock_translate, mock_llm, mock_bugbug
    ):
        result = self.invoke(
            self.AIRFLOW_ARGS + ["--llm_only", "--llm_max_reports", "20"]
        )

        self.assertEqual(result.exit_code, 0, result.output)
        mock_translate.assert_not_called()
        mock_bugbug.assert_not_called()
        mock_llm.assert_called_once_with(mock_bq_client.return_value, DATASET, 20)
