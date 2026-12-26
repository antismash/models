"""Base Redis<->Python object mapper"""
from __future__ import annotations

import json
from datetime import UTC, datetime
from typing import Any, ClassVar, Generic, Self, TypeVar

from redis import Redis as SyncDB
from redis.asyncio import Redis as AsyncDB

TDataBase = TypeVar("TDataBase", bound=SyncDB | AsyncDB)


class BaseMapper(Generic[TDataBase]):
    """Base object mapper class"""

    ATTRIBUTES: tuple[str, ...] = ()
    PROPERTIES: tuple[str, ...] = ()
    INTERNAL: tuple[str, ...] = ('_db', '_key')

    __slots__: tuple[str, ...] = ATTRIBUTES + INTERNAL + tuple([f"_{p}" for p in PROPERTIES])

    BOOL_ARGS: frozenset[str] = frozenset()
    INT_ARGS: frozenset[str] = frozenset()
    FLOAT_ARGS: frozenset[str] = frozenset()
    DATE_ARGS: frozenset[str] = frozenset()
    LIST_ARGS: frozenset[str] = frozenset()

    # Redis fields that were renamed, mapping the old field name to the current one.
    # Reading falls back to the old field if the current one is missing, so jobs stored
    # under the old name stay readable. Writing only uses the current name.
    RENAMED_FIELDS: ClassVar[dict[str, str]] = {}

    def __init__(self, db: TDataBase, key: str) -> None:
        self._db: TDataBase = db
        self._key: str = key

        for attribute in self.ATTRIBUTES:
            setattr(self, attribute, None)

    def to_dict(self) -> dict[str, Any]:
        ret: dict[str, Any] = {}

        args: tuple[str, ...] = self.PROPERTIES + self.ATTRIBUTES

        for arg in args:
            if getattr(self, arg) is not None:
                arg_val = getattr(self, arg)

                # redis can't handle bool or datetime types, int and float are fine
                if arg in self.BOOL_ARGS:
                    arg_val = str(arg_val)
                elif arg in self.DATE_ARGS:

                    if arg_val.tzinfo is None:
                        arg_val = arg_val.replace(tzinfo=UTC)
                    else:
                        arg_val = arg_val.astimezone(UTC)

                    arg_val = arg_val.strftime("%Y-%m-%d %H:%M:%S.%f")
                elif arg in self.LIST_ARGS:
                    arg_val = json.dumps(arg_val)

                ret[arg] = arg_val

        return ret

    def _redis_fields(self) -> tuple[str, ...]:
        """All fields to read from the Redis hash"""
        return self.PROPERTIES + self.ATTRIBUTES + tuple(self.RENAMED_FIELDS)

    def _parse(self, args, values) -> None:
        data = dict(zip(args, values))
        for old, current in self.RENAMED_FIELDS.items():
            old_val = data.pop(old, None)
            if data.get(current) is None and old_val is not None:
                data[current] = old_val

        for arg, val in data.items():

            # Don't touch values that are unset
            if val is None and getattr(self, arg) is None:
                continue

            if val is None:
                # avoid type conversion for None values
                # this allows 'unsetting' values that used to be set
                # only create an empty list for list args
                if arg in self.LIST_ARGS:
                    val = []
            elif arg in self.BOOL_ARGS:
                val = (val != 'False')
            elif arg in self.INT_ARGS:
                val = int(val)
            elif arg in self.FLOAT_ARGS:
                val = float(val)
            elif arg in self.DATE_ARGS:
                # We're not totally fixated on sub-second resolution
                try:
                    val = datetime.strptime(val, "%Y-%m-%d %H:%M:%S.%f")
                except ValueError:
                    val = datetime.strptime(val, "%Y-%m-%d %H:%M:%S")

                val = val.replace(tzinfo=UTC)
            elif arg in self.LIST_ARGS:
                val = json.loads(val)

            setattr(self, arg, val)

    def _copy_fields(self) -> dict[str, Any]:
        return self.to_dict()

    @classmethod
    def fromExisting(cls, new_id: str, existing: Self) -> Self:
        """"Create a copy from an existing object, with a new ID

        :param new_id: New key to use
        :param existing: Existing object to copy values from
        :return: New mapper object
        """
        if not isinstance(existing, cls):
            raise TypeError(f"Can't copy from type {existing.__class__!r}")
        args, values = zip(*existing._copy_fields().items())
        new = cls(existing._db, new_id)
        new._parse(args, values)
        return new


class AsyncDBMixin(BaseMapper[AsyncDB]):
    """Mixin for async Redis/Valkey database connectivity."""

    __slots__ = ()

    async def fetch(self) -> Self:
        args = self._redis_fields()

        exists = await self._db.exists(self._key)
        if exists == 0:
            raise ValueError(
                f"No {self.__class__.__name__} with ID {self._key} in database, can't fetch")

        values = await self._db.hmget(self._key, *args)

        self._parse(args, values)
        return self

    async def commit(self, connection: AsyncDB | None = None) -> None:
        """Save the object, optionally as part of a caller's connection"""
        db = self._db if connection is None else connection
        await db.hset(self._key, mapping=dict(self.to_dict().items()))  # for mypy

    async def delete(self) -> int:
        return await self._db.delete(self._key)


class SyncDBMixin(BaseMapper[SyncDB]):
    """Mixin for sync Redis/Valkey database connectivity"""
    __slots__ = ()

    def fetch(self) -> Self:
        args = self._redis_fields()

        exists = self._db.exists(self._key)
        if exists == 0:
            raise ValueError(
                f"No {self.__class__.__name__} with ID {self._key} in database, can't fetch")

        values = self._db.hmget(self._key, *args)

        self._parse(args, values)
        return self

    def commit(self, connection: SyncDB | None = None) -> None:
        """Save the object, optionally as part of a caller's connection"""
        db = self._db if connection is None else connection
        db.hset(self._key, mapping=dict(self.to_dict().items()))  # make mypy happy

    def delete(self) -> int:
        return self._db.delete(self._key)
