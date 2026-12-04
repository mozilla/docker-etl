# Python Template Job

This job does the following:

1. Translates incoming broken sites reports to English with ML.TRANSLATE.
2. Classifies translated reports as valid/invalid using [bugbug](https://github.com/mozilla/bugbug).
3. Stores translation and classification results in BQ.
4. Classifies the same reports with Gemini (BigQuery `AI.GENERATE`) in shadow mode
   and stores the results in their own tables. Nothing reads them yet.

## Gemini classification (shadow mode)

After the bugbug step, the job asks Gemini to sort every commented report from
the last 30 days that has no row in `llm_predictions` into one category, newest
first, up to `--llm_max_reports` (default 500) per run.

- `llm_predictions` has one row per report: `report_uuid`, `label`, `probability`,
  `category`, `model`, `prompt_version`, `created_at`. `label` and `probability`
  have the same meaning as in `bugbug_predictions`. No report text is stored.
- `llm_classification_runs` has one row per run, including runs with nothing to
  do: `run_at`, `is_ok`, `selected`, `classified`, `failed`, `model`,
  `prompt_version`, `error`.
- Each category maps to a fixed label and probability (`LLM_SCORES` in `main.py`).
- A report Gemini cannot classify is retried on later runs. After 6 hours it gets
  the `unclassified` category, unless Gemini is failing for most reports.
- In shadow mode a failure of this step is logged and recorded, and does not fail
  the job.
- The identity that runs the job needs the "Agent Platform User" role to call
  Gemini from BigQuery.

The prompt, the answer schema, the model and the comment length limit were
evaluated together. `tests/test_llm.py` pins them to `LLM_PROMPT_VERSION`; change
them together.

To run only this step against a staging dataset:

```sh
python3 broken_site_report_ml/main.py --bq_project_id=<your_project_id> --bq_dataset_id=<your_staging_dataset_id> --llm_only --llm_max_reports=20
```

### Note: 
If a job run fails, but the most recent run is successful, it does not need to be triaged.

## Usage

This script is intended to be run in a docker container.
Build the docker image with:

```sh
docker build -t broken-site-report-ml .
```

To run locally, install dependencies with:

```sh
pip install -r requirements.txt
```

And then run the script after authentication with gcloud:

```sh   
gcloud auth application-default login
python3 broken_site_report_ml/main.py --bq_project_id=<your_project_id> --bq_dataset_id=<your_dataset_id>
```

## Development

Run tests with:

```sh
pytest
```

`flake8` and `black` are included for code linting and formatting:

```sh
pytest --black --flake8
```

or

```sh
flake8 broken_site_report/ tests/
black --diff broken_site_report/ tests/
```
