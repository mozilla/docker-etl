from unittest import TestCase
from unittest.mock import Mock, patch

from google.cloud.bigquery import Row

from broken_site_report_ml import main as job

DATASET = "test_dataset"
TRANSLATION_SCHEMA = {"uuid": 0, "language_code": 1, "translated_text": 2, "status": 3}


@patch("broken_site_report_ml.main.save_translations")
@patch("broken_site_report_ml.main.translate_by_uuid")
@patch("broken_site_report_ml.main.get_reports_to_translate")
class TestTranslateNewReports(TestCase):
    def test_saves_only_successful_translations(
        self, mock_select, mock_translate, mock_save
    ):
        mock_select.return_value = ["a", "b"]
        mock_translate.return_value = [
            Row(("a", "es", "browser not supported", ""), TRANSLATION_SCHEMA),
            Row(("b", None, None, "INVALID_ARGUMENT: too long"), TRANSLATION_SCHEMA),
        ]

        job.translate_new_reports(Mock(), DATASET)

        saved = mock_save.call_args.args[2]
        self.assertEqual(list(saved), ["a"])
        self.assertEqual(saved["a"]["translated_text"], "browser not supported")
