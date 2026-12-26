import json
from datetime import datetime
from pathlib import Path

import pytest

from antismash_models import SyncJob

FIXTURE = json.loads((Path(__file__).parents[2] / "testdata" / "job.json").read_text())


def cases(want):
    return [pytest.param(case, id=case["name"]) for case in FIXTURE["cases"] if want(case)]


def parse_object(obj):
    return obj | {field: datetime.fromisoformat(obj[field]) for field in ("added", "last_changed")}


def job_for(db, case):
    return SyncJob(db, case["key"].removeprefix("job:"))


@pytest.mark.parametrize("case", cases(lambda c: c["direction"] in ("both", "encode")))
def test_encode(sync_db, case):
    job = job_for(sync_db, case)
    obj = parse_object(case["object"])
    # setting the state updates last_changed, so it has to come first
    job.state = obj.pop("state")
    for field, value in obj.items():
        setattr(job, field, value)

    job.commit()

    assert sync_db.hgetall(case["key"]) == case["hash"]


@pytest.mark.parametrize(
    "case", cases(lambda c: c["direction"] in ("both", "decode") and not c.get("error")))
def test_decode(sync_db, case):
    sync_db.hset(case["key"], mapping=case["hash"])

    job = job_for(sync_db, case).fetch()

    unset = dict.fromkeys(SyncJob.PROPERTIES + SyncJob.ATTRIBUTES)
    want = unset | parse_object(case["object"])
    assert {field: getattr(job, field) for field in want} == want


@pytest.mark.parametrize("case", cases(lambda c: c.get("error")))
def test_decode_error(sync_db, case):
    sync_db.hset(case["key"], mapping=case["hash"])

    with pytest.raises(ValueError):
        job_for(sync_db, case).fetch()
