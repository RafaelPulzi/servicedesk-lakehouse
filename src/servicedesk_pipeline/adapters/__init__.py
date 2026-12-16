"""Fronteira de origem: o contrato de adaptador e os adaptadores do projeto."""
from .base import (
    CAPABILITIES,
    CAPABILITY_FULL_EXPORT,
    CAPABILITY_INCREMENTAL,
    REQUIRED_FIELDS,
    AdapterCapabilityError,
    AdapterError,
    Export,
    SourceAdapter,
    UnknownAdapterError,
    require_capability,
    resolve_adapter,
)

__all__ = [
    "CAPABILITIES",
    "CAPABILITY_FULL_EXPORT",
    "CAPABILITY_INCREMENTAL",
    "REQUIRED_FIELDS",
    "AdapterCapabilityError",
    "AdapterError",
    "Export",
    "SourceAdapter",
    "UnknownAdapterError",
    "require_capability",
    "resolve_adapter",
]
