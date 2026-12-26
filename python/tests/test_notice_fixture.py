import json
from datetime import datetime
from pathlib import Path

import pytest

from antismash_models import SyncNotice

FIXTURE = json.loads((Path(__file__).parents[2] / "testdata" / "notice.json").read_text())
KEY = FIXTURE["key"]
NOTICE_ID = KEY.removeprefix("notice:")


def cases(want):
    return [pytest.param(case, id=case["name"]) for case in FIXTURE["cases"] if want(case)]


def parse_object(obj):
    dates = {field: datetime.fromisoformat(obj[field]) for field in ("show_from", "show_until")}
    return obj | dates


@pytest.mark.parametrize("case", cases(lambda c: c["direction"] in ("both", "encode")))
def test_encode(sync_db, case):
    notice = SyncNotice(sync_db, NOTICE_ID)
    for field, value in parse_object(case["object"]).items():
        setattr(notice, field, value)

    notice.commit()

    assert sync_db.hgetall(KEY) == case["hash"]


@pytest.mark.parametrize(
    "case", cases(lambda c: c["direction"] in ("both", "decode") and not c.get("error")))
def test_decode(sync_db, case):
    sync_db.hset(KEY, mapping=case["hash"])

    notice = SyncNotice(sync_db, NOTICE_ID).fetch()

    want = parse_object(case["object"])
    assert {field: getattr(notice, field) for field in want} == want


@pytest.mark.parametrize("case", cases(lambda c: c.get("error")))
def test_decode_error(sync_db, case):
    sync_db.hset(KEY, mapping=case["hash"])

    with pytest.raises(ValueError):
        SyncNotice(sync_db, NOTICE_ID).fetch()
