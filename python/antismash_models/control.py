"""antiSMASH worker control abstraction"""
from __future__ import annotations

from .base import (
    AsyncDB,
    AsyncDBMixin,
    BaseMapper,
    SyncDB,
    SyncDBMixin,
    TDataBase,
)

CONTROL_TIMEOUT = 300


class BaseControl(BaseMapper[TDataBase]):
    """Dispatcher management object"""

    ATTRIBUTES = (
        'max_jobs',
        'name',
        'running',
        'running_jobs',
        'status',
        'stop_scheduled',
        'version',
    )

    INTERNAL = (
        '_db',
        '_key',
    )

    # Meh, needs to be repeated if we want to allow subclasses to have restricted attributes
    __slots__ = ATTRIBUTES + INTERNAL

    BOOL_ARGS = frozenset((
        'running',
        'stop_scheduled'
    ))

    INT_ARGS = frozenset((
        'max_jobs',
        'running_jobs',
    ))

    def __init__(self, db: TDataBase, name: str, max_jobs: int, version: str = "unknown") -> None:
        super().__init__(db, f"control:{name}")
        self.name = name
        self.stop_scheduled: bool = False
        self.running: bool = True
        self.status: str = 'running'
        self.max_jobs: int = max_jobs
        self.running_jobs: int = 0
        self.version: str = version


class AsyncControl(AsyncDBMixin, BaseControl[AsyncDB]):
    """Control object using fetch/commit co-routines"""
    __slots__ = ()

    async def commit(self) -> int:
        """Commit the object to the database while bumping the keepalive timer."""
        ret = await super().commit()
        await self.alive()
        return ret

    async def alive(self) -> bool:
        """Keep the object alive in the database."""
        return await self._db.expire(self._key, CONTROL_TIMEOUT)


class SyncControl(SyncDBMixin, BaseControl[SyncDB]):
    """Control object using sync fetch/commit functions"""
    __slots__ = ()

    def commit(self) -> int:
        """Commit the object to the database while bumping the keepalive timer."""
        ret = super().commit()
        self.alive()
        return ret

    def alive(self) -> bool:
        """Keep the object alive in the database."""
        return self._db.expire(self._key, CONTROL_TIMEOUT)
