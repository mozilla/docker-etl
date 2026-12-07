# Python Template Job

This job does the following:

1. Translates incoming broken sites reports to English with ML.TRANSLATE.
2. Classifies translated reports as valid/invalid using [bugbug](https://github.com/mozilla/bugbug).
3. Stores translation and classification results in BQ.
4. Classifies the same reports with Gemini (BigQuery `AI.GENERATE`) in shadow mode
   and stores the results in `llm_predictions`. Nothing reads them yet.

## Gemini classification (shadow mode)

Runs after the bugbug step and never fails the job. The identity that runs the
job needs the "Agent Platform User" role to call Gemini from BigQuery.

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
