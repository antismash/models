"""Loader for the antiSMASH parameter schema in parameters.toml"""
from __future__ import annotations

import tomllib
from collections.abc import Mapping
from dataclasses import dataclass
from importlib.resources import files
from types import MappingProxyType
from typing import Any

SCHEMA_VERSION = 1
TYPES = frozenset({"bool", "int", "float", "string", "enum"})
_KEYS = frozenset({"type", "values", "nullable", "description", "introduced", "removed", "former_names"})


class SchemaError(ValueError):
    """Raised when the parameter schema is malformed"""


@dataclass(frozen=True)
class Parameter:
    """A single antiSMASH parameter as described in the schema"""
    name: str
    type: str
    description: str = ""
    values: tuple[str, ...] | None = None
    nullable: bool = False
    introduced: int | None = None
    removed: int | None = None
    # enum only: lists of allowed values, keyed by the first major version they apply to
    values_by_version: Mapping[int, tuple[str, ...]] | None = None
    # previous names of this parameter's Redis field, newest first
    former_names: tuple[str, ...] = ()

    def supported_in(self, major_version: int) -> bool:
        """Whether the given antiSMASH major version supports this parameter"""
        if self.introduced is not None and major_version < self.introduced:
            return False
        return not (self.removed is not None and major_version >= self.removed)

    def values_for(self, major_version: int) -> tuple[str, ...] | None:
        """The allowed values of an enum parameter for the given antiSMASH major version

        Returns None if the parameter isn't an enum or isn't supported by that version.
        """
        if not self.values_by_version or not self.supported_in(major_version):
            return None
        versions = sorted(self.values_by_version)
        applicable = [v for v in versions if v <= major_version]
        # the first list also covers all older versions
        return self.values_by_version[applicable[-1] if applicable else versions[0]]


def parse_schema(data: Mapping[str, Any]) -> dict[str, Parameter]:  # noqa: max-complexity=29
    """Validate a parsed schema document and turn it into Parameter objects"""
    version = data.get("schema_version")
    if type(version) is not int or version != SCHEMA_VERSION:
        raise SchemaError(f"Unsupported schema_version {version!r}, expected {SCHEMA_VERSION}")

    unknown_top = set(data) - {"schema_version", "parameters"}
    if unknown_top:
        raise SchemaError(f"Unknown top-level keys: {sorted(unknown_top)}")

    raw = data.get("parameters")
    if not isinstance(raw, dict) or not raw:
        raise SchemaError("Schema needs a non-empty [parameters] table")

    params: dict[str, Parameter] = {}
    for name, spec in raw.items():
        if not name.isidentifier() or name.startswith("_"):
            raise SchemaError(f"Invalid parameter name {name!r}")
        if not isinstance(spec, dict):
            raise SchemaError(f"Parameter {name!r} must be a table")

        unknown = set(spec) - _KEYS
        if unknown:
            raise SchemaError(f"Parameter {name!r} has unknown keys: {sorted(unknown)}")

        type_ = spec.get("type")
        if not isinstance(type_, str) or type_ not in TYPES:
            raise SchemaError(f"Parameter {name!r} has invalid type {type_!r}")

        values = spec.get("values")
        nullable = spec.get("nullable", False)
        values_by_version: dict[int, tuple[str, ...]] | None = None
        if type_ == "enum":
            if isinstance(values, list):
                values_by_version = {0: _parse_value_list(name, values)}
            elif isinstance(values, dict) and values:
                values_by_version = {}
                for key, value_list in values.items():
                    if not key.isdigit() or int(key) < 1:
                        raise SchemaError(f"Enum parameter {name!r}: invalid version {key!r} in values")
                    values_by_version[int(key)] = _parse_value_list(name, value_list)
            else:
                raise SchemaError(f"Enum parameter {name!r} needs values: a list, or a table of lists by version")
            # all values ever allowed, in order of first appearance
            values = tuple(dict.fromkeys(v for _, vs in sorted(values_by_version.items()) for v in vs))
        else:
            if values is not None:
                raise SchemaError(f"Only enum parameters may have values, not {name!r}")
            if "nullable" in spec:
                raise SchemaError(f"Only enum parameters may be nullable, not {name!r}")
        if not isinstance(nullable, bool):
            raise SchemaError(f"Parameter {name!r}: nullable must be true or false")

        description = spec.get("description", "")
        if not isinstance(description, str):
            raise SchemaError(f"Parameter {name!r}: description must be a string")

        introduced = spec.get("introduced")
        removed = spec.get("removed")
        for key, version in (("introduced", introduced), ("removed", removed)):
            # bool is a subclass of int, so exclude it explicitly
            if version is not None and (not isinstance(version, int) or isinstance(version, bool) or version < 1):
                raise SchemaError(f"Parameter {name!r}: {key} must be a positive major version number")
        if introduced is not None and removed is not None and removed <= introduced:
            raise SchemaError(f"Parameter {name!r}: removed ({removed}) must be after introduced ({introduced})")

        if values_by_version is not None:
            if 0 in values_by_version:
                # a plain list applies to every supported version
                values_by_version = {introduced or 1: values_by_version[0]}
            first = min(values_by_version)
            if introduced is not None and first != introduced:
                raise SchemaError(f"Enum parameter {name!r}: first values version ({first}) "
                                  f"must match introduced ({introduced})")
            if removed is not None and max(values_by_version) >= removed:
                raise SchemaError(f"Enum parameter {name!r}: values listed for version "
                                  f"{max(values_by_version)}, but removed in {removed}")

        former_names = spec.get("former_names", [])
        if not isinstance(former_names, list) or not all(
                isinstance(n, str) and n.isidentifier() and not n.startswith("_") for n in former_names):
            raise SchemaError(f"Parameter {name!r}: former_names must be a list of valid parameter names")

        params[name] = Parameter(name=name, type=type_, description=description,
                                 values=values, nullable=nullable,
                                 introduced=introduced, removed=removed,
                                 values_by_version=(MappingProxyType(values_by_version)
                                                    if values_by_version is not None else None),
                                 former_names=tuple(former_names))

    # A Redis field name may only ever mean one thing
    seen: dict[str, str] = {}
    for param in params.values():
        for field in (param.name, *param.former_names):
            if field in seen:
                raise SchemaError(f"Field name {field!r} used by both {seen[field]!r} and {param.name!r}")
            seen[field] = param.name

    return params


def _parse_value_list(name: str, values: Any) -> tuple[str, ...]:
    if not isinstance(values, list) or not values or not all(isinstance(v, str) for v in values):
        raise SchemaError(f"Enum parameter {name!r} needs non-empty lists of string values")
    if len(set(values)) != len(values):
        raise SchemaError(f"Enum parameter {name!r} has duplicate values")
    return tuple(values)


def load_parameters() -> dict[str, Parameter]:
    """Load the parameter schema shipped with this package"""
    text = files(__package__).joinpath("parameters.toml").read_text(encoding="utf-8")
    return parse_schema(tomllib.loads(text))


PARAMETERS: dict[str, Parameter] = load_parameters()


def parameters_for_version(major_version: int) -> dict[str, Parameter]:
    """All parameters supported by the given antiSMASH major version"""
    return {name: param for name, param in PARAMETERS.items() if param.supported_in(major_version)}


def names_of_type(type_: str) -> frozenset[str]:
    """Names of all parameters of the given type"""
    if type_ not in TYPES:
        raise ValueError(f"Unknown parameter type {type_!r}")
    return frozenset(name for name, param in PARAMETERS.items() if param.type == type_)
