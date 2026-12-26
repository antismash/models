import pytest

from antismash_models.job import AsyncJob, SyncJob
from antismash_models.queue import AsyncQueue, SyncQueue

TEST_QUEUE_NAME = "jobs:test"
TEST_JOB_NAME = "fake"


@pytest.mark.asyncio
async def test_async_push(async_db):
    queue = AsyncQueue(async_db, TEST_QUEUE_NAME)
    first = AsyncJob(async_db, "first")
    first.email = "alice@example.org"
    await queue.push(first)

    second = AsyncJob(async_db, "second")
    second.email = "bob@example.org"
    await queue.push(second)

    assert await queue.peek() == "first"
    assert (await AsyncJob(async_db, "first").fetch()).email == "alice@example.org"


def test_sync_push(sync_db):
    queue = SyncQueue(sync_db, TEST_QUEUE_NAME)
    first = SyncJob(sync_db, "first")
    first.email = "alice@example.org"
    queue.push(first)

    second = SyncJob(sync_db, "second")
    second.email = "bob@example.org"
    queue.push(second)

    assert queue.peek() == "first"
    assert SyncJob(sync_db, "first").fetch().email == "alice@example.org"


@pytest.mark.asyncio
async def test_async_move(async_db):
    source = AsyncQueue(async_db, "jobs:source")
    target = AsyncQueue(async_db, "jobs:target")
    job = AsyncJob(async_db, "moving")
    await source.push(job)
    await source.push(AsyncJob(async_db, "staying"))
    await target.push(AsyncJob(async_db, "earlier"))

    job.state = "queued"
    await source.move(job, target)

    assert await source.job_ids() == ["staying"]
    assert await target.job_ids() == ["moving", "earlier"]
    assert (await AsyncJob(async_db, "moving").fetch()).state == "queued"


def test_sync_move(sync_db):
    source = SyncQueue(sync_db, "jobs:source")
    target = SyncQueue(sync_db, "jobs:target")
    job = SyncJob(sync_db, "moving")
    source.push(job)
    source.push(SyncJob(sync_db, "staying"))
    target.push(SyncJob(sync_db, "earlier"))

    job.state = "queued"
    source.move(job, target)

    assert source.job_ids() == ["staying"]
    assert target.job_ids() == ["moving", "earlier"]
    assert SyncJob(sync_db, "moving").fetch().state == "queued"


@pytest.mark.asyncio
async def test_async_remove(async_db):
    queue = AsyncQueue(async_db, TEST_QUEUE_NAME)
    await async_db.lpush(TEST_QUEUE_NAME, "no-such-job")

    assert await queue.remove("no-such-job") is True
    assert await queue.length() == 0
    assert await queue.remove("no-such-job") is False


def test_sync_remove(sync_db):
    queue = SyncQueue(sync_db, TEST_QUEUE_NAME)
    sync_db.lpush(TEST_QUEUE_NAME, "no-such-job")

    assert queue.remove("no-such-job") is True
    assert queue.length() == 0
    assert queue.remove("no-such-job") is False


@pytest.mark.asyncio
async def test_async_peek(async_db):
    queue = AsyncQueue(async_db, TEST_QUEUE_NAME)
    job = AsyncJob(async_db, TEST_JOB_NAME)

    assert await queue.peek() is None

    await queue.push(job)
    assert await queue.peek() == TEST_JOB_NAME


def test_sync_peek(sync_db):
    queue = SyncQueue(sync_db, TEST_QUEUE_NAME)
    job = SyncJob(sync_db, TEST_JOB_NAME)

    assert queue.peek() is None

    queue.push(job)
    assert queue.peek() == TEST_JOB_NAME


@pytest.mark.asyncio
async def test_async_length(async_db):
    queue = AsyncQueue(async_db, TEST_QUEUE_NAME)
    job = AsyncJob(async_db, TEST_JOB_NAME)

    assert await queue.length() == 0

    await queue.push(job)
    assert await queue.length() == 1


def test_sync_length(sync_db):
    queue = SyncQueue(sync_db, TEST_QUEUE_NAME)
    job = SyncJob(sync_db, TEST_JOB_NAME)

    assert queue.length() == 0

    queue.push(job)
    assert queue.length() == 1


@pytest.mark.asyncio
async def test_async_job_ids(async_db):
    queue = AsyncQueue(async_db, TEST_QUEUE_NAME)
    job = AsyncJob(async_db, TEST_JOB_NAME)
    second_job = AsyncJob(async_db, "second")

    assert await queue.job_ids() == []

    await queue.push(job)
    await queue.push(second_job)
    assert await queue.job_ids() == ["second", TEST_JOB_NAME]


def test_sync_job_ids(sync_db):
    queue = SyncQueue(sync_db, TEST_QUEUE_NAME)
    job = SyncJob(sync_db, TEST_JOB_NAME)
    second_job = SyncJob(sync_db, "second")

    assert queue.job_ids() == []

    queue.push(job)
    queue.push(second_job)
    assert queue.job_ids() == ["second", TEST_JOB_NAME]
