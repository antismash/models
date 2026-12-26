"""antiSMASH notice abstraction"""
from __future__ import annotations

from datetime import datetime, timedelta

from .base import AsyncDB, AsyncDBMixin, BaseMapper, SyncDB, SyncDBMixin, TDataBase
from .utils import now


class BaseNotice(BaseMapper[TDataBase]):
    """Notice object"""

    PROPERTIES = (
        'category',
    )

    ATTRIBUTES = (
        'added',
        'show_from',
        'show_until',
        'teaser',
        'text',
    )

    INTERNAL = (
        '_db',
        '_id',
        '_key',
    )

    # Meh, needs to be repeated if we want to allow subclasses to have restricted attributes
    __slots__ = ATTRIBUTES + INTERNAL + tuple([f"_{p}" for p in PROPERTIES])

    DATE_ARGS = frozenset((
        'show_from',
        'show_until'
    ))

    VALID_CATEGORIES = frozenset((
        'error',
        'info',
        'warning',
    ))

    def __init__(self, db: TDataBase, notice_id: str, *, category: str = "info",
                 teaser: str = "placeholder", text: str = "placeholder",
                 show_from: datetime | None = None,
                 show_until: datetime | None = None):
        super().__init__(db, f"notice:{notice_id}")
        self._id: str = notice_id
        self.category = category

        # by default, show new notices immediately
        self.show_from: datetime = show_from if show_from else now()
        # by default, show notices for a week
        self.show_until: datetime = show_until if show_until else self.show_from + timedelta(days=7)

        self.teaser: str = teaser
        self.text: str = text

    @property
    def notice_id(self) -> str:
        return self._id

    @property
    def category(self) -> str:
        return self._category

    @category.setter
    def category(self, val: str) -> None:
        if val not in self.VALID_CATEGORIES:
            raise ValueError(f"Invalid category {val!r}")
        self._category = val


class AsyncNotice(AsyncDBMixin, BaseNotice[AsyncDB]):
    """Notice object using fetch/commit co-routines"""
    __slots__ = ()

    async def commit(self, connection: AsyncDB | None = None) -> None:
        """Commit the notice to the database and set an expiration"""
        await super().commit(connection)
        td = self.show_until - now()
        db = self._db if connection is None else connection
        await db.expire(self._key, int(td.total_seconds()))


class SyncNotice(SyncDBMixin, BaseNotice[SyncDB]):
    """Notice object using sync fetch/commit functions"""
    __slots__ = ()

    def commit(self, connection: SyncDB | None = None) -> None:
        """Commit the notice to the database and set an expiration"""
        super().commit(connection)
        td = self.show_until - now()
        db = self._db if connection is None else connection
        db.expire(self._key, int(td.total_seconds()))
