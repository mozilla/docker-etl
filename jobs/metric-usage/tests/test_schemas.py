"""Every column the job loads has a description. bigquery-etl's schema.yaml for
these tables is generated from the same schemas and requires one. summary.py's
tables get theirs from its COLUMNS dicts, and write_query() logs any column
missing there."""

import pytest

from metric_usage import adhoc, common, inventory, lineage

SCHEMAS = {
    "metrics": inventory.schema,
    "carries": lineage.carries_schema,
    "refs": common.ref_schema,
    "artifacts": common.artifact_schema,
    "adhoc_jobs": adhoc.history_schema,
    "resolved_adhoc": common.resolved_schema,
}


def undescribed(fields, prefix=""):
    for f in fields:
        if not f.description:
            yield prefix + f.name
        yield from undescribed(f.fields, f"{prefix}{f.name}.")


@pytest.mark.parametrize("name", SCHEMAS)
def test_schema_described(name):
    assert list(undescribed(SCHEMAS[name]())) == []
