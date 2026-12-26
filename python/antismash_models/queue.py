"""antiSMASH job queue"""
from __future__ import annotations

from typing import Generic, cast

from .base import (
    AsyncDB,
    SyncDB,
    TDataBase,
)
from .job import (
    AsyncJob,
    SyncJob,
)


class BaseQueue(Generic[TDataBase]):
    """A queue of Job IDs"""

    __slots__ = ("_db", "_name")

    def __init__(self, db: TDataBase, name: str) -> None:
        """
        :param db: Database connection to use
        :param name: Full Redis key of the queue, e.g. "jobs:queued"
        """
        self._db = db
        self._name = name

    @property
    def name(self) -> str:
        return self._name


class AsyncQueue(BaseQueue[AsyncDB]):
    """An async job queue"""

    __slots__ = ()

    async def push(self, job: AsyncJob) -> None:
        """Save the job and add it to a queue, atomically.

        Caller must ensure that the job isn't already on a queue.
        """
        async with self._db.pipeline(transaction=True) as pipe:
            await job.commit(pipe)
            pipe.lpush(self._name, job.job_id)
            await pipe.execute()

    async def move(self, job: AsyncJob, target: AsyncQueue) -> None:
        """Save the job and move it from this queue to the target, atomically.

        Caller must own the queue. If the job is no longer on it, it still gets added to the target.
        """
        async with self._db.pipeline(transaction=True) as pipe:
            await job.commit(pipe)
            pipe.lrem(self._name, -1, job.job_id)
            pipe.lpush(target.name, job.job_id)
            await pipe.execute()

    async def remove(self, job_id: str) -> bool:
        """Remove a job ID from the queue, without touching the job itself."""
        res = await self._db.lrem(self._name, -1, job_id)
        return res > 0

    async def peek(self) -> str | None:
        """Get the ID of the next job, or None if queue is empty"""
        return cast(str | None, await self._db.lindex(self._name, -1))

    async def length(self) -> int:
        """Get the length of the queue"""
        return await self._db.llen(self._name)

    async def job_ids(self) -> list[str]:
        """IDs of all the jobs in the queue, newest first"""
        return cast(list[str], await self._db.lrange(self._name, 0, -1))


class SyncQueue(BaseQueue[SyncDB]):
    """A synchronous job queue"""

    __slots__ = ()

    def push(self, job: SyncJob) -> None:
        """Save the job and add it to a queue, atomically.

        Caller must ensure that the job isn't already on a queue.
        """
        with self._db.pipeline(transaction=True) as pipe:
            job.commit(pipe)
            pipe.lpush(self._name, job.job_id)
            pipe.execute()

    def move(self, job: SyncJob, target: SyncQueue) -> None:
        """Save the job and move it from this queue to the target, atomically.

        Caller must own the queue. If the job is no longer on it, it still gets added to the target.
        """
        with self._db.pipeline(transaction=True) as pipe:
            job.commit(pipe)
            pipe.lrem(self._name, -1, job.job_id)
            pipe.lpush(target.name, job.job_id)
            pipe.execute()

    def remove(self, job_id: str) -> bool:
        """Remove a job ID from the queue, without touching the job itself."""
        res = self._db.lrem(self._name, -1, job_id)
        return res > 0

    def peek(self) -> str | None:
        """Get the ID of the next job, or None if queue is empty"""
        return cast(str | None, self._db.lindex(self._name, -1))

    def length(self) -> int:
        """Get the length of the queue"""
        return self._db.llen(self._name)

    def job_ids(self) -> list[str]:
        """IDs of all the jobs in the queue, newest first"""
        return cast(list[str], self._db.lrange(self._name, 0, -1))
