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

    async def commit(self, connection: AsyncDB | None = None) -> None:
        """Commit the object to the database while bumping the keepalive timer."""
        await super().commit(connection)
        await self.alive(connection)

    async def alive(self, connection: AsyncDB | None = None) -> None:
        """Keep the object alive in the database."""
        db = self._db if connection is None else connection
        await db.expire(self._key, CONTROL_TIMEOUT)


class SyncControl(SyncDBMixin, BaseControl[SyncDB]):
    """Control object using sync fetch/commit functions"""
    __slots__ = ()

    def commit(self, connection: SyncDB | None = None) -> None:
        """Commit the object to the database while bumping the keepalive timer."""
        super().commit(connection)
        self.alive(connection)

    def alive(self, connection: SyncDB | None = None) -> None:
        """Keep the object alive in the database."""
        db = self._db if connection is None else connection
        db.expire(self._key, CONTROL_TIMEOUT)
