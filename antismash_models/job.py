"""antiSMASH job abstraction"""
from __future__ import annotations

import string
from datetime import datetime
from typing import Any, ClassVar
from warnings import warn

from ._job_fields import JobFields
from .base import AsyncDB, AsyncDBMixin, BaseMapper, SyncDB, SyncDBMixin, TDataBase
from .parameters import PARAMETERS, SchemaError, names_of_type
from .utils import now

# antiSMASH parameters implemented as hand-written properties of BaseJob (custom validation),
# all other parameters from the schema become plain attributes
_CUSTOM_PARAMETERS = (
    'genefinding_tool',
    'hmmdetection_strictness',
    'sideload_simple',
)

# Infrastructure fields, i.e. everything that isn't an antiSMASH parameter
_INFRA_PROPERTIES = (
    'molecule_type',
    'state',
    'status',
)

_INFRA_ATTRIBUTES = (
    'added',
    'dispatcher',
    'download',
    'email',
    'filename',
    'gff3',
    'ip_addr',
    'jobtype',
    'last_changed',
    'needs_download',
    'original_id',
    'sideloads',
    'target_queues',
    'trace',
)


def _job_attributes() -> tuple[str, ...]:
    """Derive the plain job attributes from the schema, checking it fits the job model"""
    missing = set(_CUSTOM_PARAMETERS) - PARAMETERS.keys()
    if missing:
        raise SchemaError(f"Custom job parameters missing from schema: {sorted(missing)}")

    infra = set(_INFRA_PROPERTIES) | set(_INFRA_ATTRIBUTES)
    clash = infra & (PARAMETERS.keys() | {old for p in PARAMETERS.values() for old in p.former_names})
    if clash:
        raise SchemaError(f"Schema redefines infrastructure fields: {sorted(clash)}")

    plain = PARAMETERS.keys() - set(_CUSTOM_PARAMETERS)
    return tuple(sorted(set(_INFRA_ATTRIBUTES) | plain))


class BaseJob(BaseMapper[TDataBase], JobFields):
    """An antiSMASH job as represented in the Redis DB"""
    VALID_TAXA: frozenset[str] = frozenset(("bacteria", "fungi", "plant"))

    PROPERTIES = tuple(sorted(_INFRA_PROPERTIES + _CUSTOM_PARAMETERS))

    INTERNAL = (
        '_db',
        '_id',
        '_key',
        '_taxon',
        '_legacy',
    )

    ATTRIBUTES = _job_attributes()

    # Meh, needs to be repeated if we want to allow subclasses to have restricted attributes
    __slots__ = ATTRIBUTES + INTERNAL + tuple([f"_{p}" for p in PROPERTIES])

    BOOL_ARGS = frozenset({'needs_download'} | names_of_type('bool'))

    INT_ARGS = names_of_type('int')

    FLOAT_ARGS = names_of_type('float')

    DATE_ARGS = frozenset((
        'added',
        'last_changed',
    ))

    LIST_ARGS = frozenset((
        'sideloads',
        'target_queues',
        'trace',
    ))

    VALID_STATES = frozenset((
        'created',
        'downloading',
        'validating',
        'waiting',
        'queued',
        'running',
        'done',
        'failed',
        'removed',
    ))

    STRICTNESS_LEVELS: ClassVar[set[str | None]] = set(
        PARAMETERS['hmmdetection_strictness'].values or ()
    )
    if PARAMETERS['hmmdetection_strictness'].nullable:
        STRICTNESS_LEVELS.add(None)

    # every value any antiSMASH version allowed, so stored jobs stay readable
    GENEFINDING_TOOLS = frozenset(PARAMETERS['genefinding_tool'].values or ())

    RENAMED_FIELDS: ClassVar[dict[str, str]] = {
        old: param.name for param in PARAMETERS.values() for old in param.former_names
    }

    SAFE_ACCESSION_CHARS = string.ascii_letters + string.digits + "._-"

    # type annotations for the infra attributes
    added: datetime
    dispatcher: str | None
    download: str | None
    email: str | None
    filename: str | None
    gff3: str | None
    ip_addr: str | None
    jobtype: str | None
    last_changed: datetime
    needs_download: bool | None
    original_id: str | None
    sideloads: list[str]
    target_queues: list[str]
    trace: list[str]

    def __init__(self, db: TDataBase, job_id: str) -> None:
        super().__init__(db, f"job:{job_id}")
        self._id: str = job_id

        # taxon is the first element of the ID
        self._taxon: str = self._id.split('-')[0]
        self._legacy: bool = False

        # unless this is a legacy job id
        if not self.is_valid_taxon(self._taxon) and job_id.count('-') == 4:
            self._taxon = 'bacteria'
            self._legacy = True

        # storage for properties
        self._state: str = 'created'
        self._molecule_type: str = 'nucl'
        self._genefinding_tool: str = 'none'
        self._hmmdetection_strictness: str | None = None
        self._sideload_simple: str | None = None
        self._status: str = 'pending'

        # Regular attributes that differ from None
        self.added = now()
        self.last_changed = now()

        # Initialise list type attributes to [] instead of None
        for attr in self.LIST_ARGS:
            setattr(self, attr, [])

    @property
    def job_id(self) -> str:
        return self._id

    # No setter, job_id is a read-only property

    @property
    def taxon(self) -> str:
        return self._taxon

    # No setter, taxon is a read-only property

    @property
    def state(self) -> str:
        if self._legacy:
            state = self.status.split(' ')[0].rstrip(':')
            if state in self.VALID_STATES:
                return state
            return "created"
        return self._state

    @state.setter
    def state(self, value: str | None) -> None:
        if value is None:
            self._legacy = True
            return

        if value not in self.VALID_STATES:
            raise ValueError(f"Invalid state {value}")

        self._state = value
        self.changed()

    @property
    def status(self) -> str:
        return self._status

    @status.setter
    def status(self, value: str) -> None:
        self._status = value

    @property
    def molecule_type(self) -> str:
        return self._molecule_type

    @molecule_type.setter
    def molecule_type(self, value: str | None) -> None:
        if value is None:
            value = 'nucl'

        if value == 'nucleotide':
            value = 'nucl'

        if value not in {'nucl', 'prot'}:
            raise ValueError(f"Invalid molecule_type {value}")

        self._molecule_type = value

    @property
    def genefinding_tool(self) -> str:
        return self._genefinding_tool

    @genefinding_tool.setter
    def genefinding_tool(self, value: str) -> None:
        if self._legacy and value == 'prodigal_m':
            value = 'prodigal-m'
        if value not in self.GENEFINDING_TOOLS:
            raise ValueError(f"Invalid genefinding method {value}")
        self._genefinding_tool = value

    # Old names of genefinding_tool, kept for code that hasn't been migrated yet
    @property
    def genefinder(self) -> str:
        warn("Job.genefinder deprecated, please use Job.genefinding_tool instead", DeprecationWarning)
        return self.genefinding_tool

    @genefinder.setter
    def genefinder(self, value: str) -> None:
        warn("Job.genefinder deprecated, please use Job.genefinding_tool instead", DeprecationWarning)
        self.genefinding_tool = value

    @property
    def genefinding(self) -> str:
        warn("Job.genefinding deprecated, please use Job.genefinding_tool instead", DeprecationWarning)
        return self.genefinding_tool

    @genefinding.setter
    def genefinding(self, value: str) -> None:
        warn("Job.genefinding deprecated, please use Job.genefinding_tool instead", DeprecationWarning)
        self.genefinding_tool = value

    @property
    def hmmdetection_strictness(self) -> str | None:
        return self._hmmdetection_strictness

    @hmmdetection_strictness.setter
    def hmmdetection_strictness(self, value: str) -> None:
        if value not in BaseJob.STRICTNESS_LEVELS:
            raise ValueError(f"Invalid strictnes level {value}")

        self._hmmdetection_strictness = value

    @property
    def sideload(self) -> str | None:
        warn("Job.sideload deprecated, please use Job.sideloads list instead", DeprecationWarning)
        if self.sideloads:
            return self.sideloads[0]
        return None

    @sideload.setter
    def sideload(self, value: str) -> None:
        warn("Job.sideload deprecated, please use Job.sideloads list instead", DeprecationWarning)
        if self.sideloads:
            self.sideloads[0] = value
        else:
            self.sideloads.append(value)

    @property
    def sideload_simple(self) -> str | None:
        return self._sideload_simple

    @sideload_simple.setter
    def sideload_simple(self, value: str) -> None:
        # validate format is correct: ACCESSION:START-END
        parts = value.split(":")
        if len(parts) != 2:
            raise ValueError(f"Invalid sideload_simple value {value}")

        acc, coords = parts
        for ch in acc:
            if ch not in self.SAFE_ACCESSION_CHARS:
                raise ValueError(f"Invalid sideload_simple accession {acc}")

        if acc[0] == "-":
            raise ValueError("Accession can't start with '-' for sideload_simple")

        parts = coords.split("-")
        if len(parts) != 2:
            raise ValueError(f"Invalid sideload_simple coordinates {coords}")

        for p in parts:
            for ch in p:
                if ch not in string.digits:
                    raise ValueError(f"Invalid sideload_simple coordinates {coords}")

        self._sideload_simple = value

    @staticmethod
    def is_valid_taxon(taxon: str) -> bool:
        """
        Check if taxon string is one of 'bacterial', 'fungal' or 'plant'
        """
        return taxon in BaseJob.VALID_TAXA

    def changed(self) -> None:
        """Update the job's last changed timestamp"""
        self.last_changed = now()

    def to_dict(self, extra_info=False) -> dict[str, Any]:
        ret: dict[str, Any] = super().to_dict()

        if extra_info:
            ret['job_id'] = self.job_id
            ret['taxon'] = self.taxon

        return ret

    def __str__(self) -> str:
        return f"Job(id: {self._id}, state: {self.state})"

    def _copy_fields(self) -> dict[str, Any]:
        fields = super()._copy_fields()
        fields['original_id'] = self.job_id
        return fields


class AsyncJob(AsyncDBMixin, BaseJob[AsyncDB]):
    """Job using fetch/commit as co-routines"""
    __slots__ = ()


class SyncJob(SyncDBMixin, BaseJob[SyncDB]):
    """Job using sync fetch/commit functions"""
    __slots__ = ()
