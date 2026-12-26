import json
from pathlib import Path

import pytest

from antismash_models import SyncControl

FIXTURE = json.loads((Path(__file__).parents[2] / "testdata" / "control.json").read_text())
KEY = FIXTURE["key"]
NAME = KEY.removeprefix("control:")


def cases(want):
    return [pytest.param(case, id=case["name"]) for case in FIXTURE["cases"] if want(case)]


@pytest.mark.parametrize("case", cases(lambda c: c["direction"] == "both"))
def test_encode(sync_db, case):
    control = SyncControl(sync_db, NAME, 0)
    for field, value in case["object"].items():
        setattr(control, field, value)

    control.commit()

    assert sync_db.hgetall(KEY) == case["hash"]
    assert 0 < sync_db.ttl(KEY) <= FIXTURE["ttl_seconds"]


@pytest.mark.parametrize("case", cases(lambda c: not c.get("error")))
def test_decode(sync_db, case):
    sync_db.hset(KEY, mapping=case["hash"])

    control = SyncControl(sync_db, NAME, 0).fetch()

    assert {field: getattr(control, field) for field in case["object"]} == case["object"]


@pytest.mark.parametrize("case", cases(lambda c: c.get("error")))
def test_decode_error(sync_db, case):
    sync_db.hset(KEY, mapping=case["hash"])

    with pytest.raises(ValueError):
        SyncControl(sync_db, NAME, 0).fetch()
