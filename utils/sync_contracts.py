"""Shared synchronization mode and execution result contracts (ARCH-25).

Pure standard-library value objects used across sync domains so pre-steps
(such as instrument-master governance) remain strictly separated from main
data-ingestion counters.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Dict, List, Mapping, Optional


class SyncMode(str, Enum):
    """Canonical synchronization mode shared across sync domains."""

    INCREMENTAL = "incremental"
    BACKFILL = "backfill"
    RECONCILE = "reconcile"
    REBUILD = "rebuild"
    AUDIT = "audit"

    @classmethod
    def parse(cls, value: Any) -> "SyncMode":
        """Strictly parse a value into a ``SyncMode`` or raise ``ValueError``."""
        if isinstance(value, cls):
            return value
        if not isinstance(value, str):
            raise ValueError(
                f"Invalid SyncMode {value!r}; expected one of "
                f"{[mode.value for mode in cls]}"
            )
        normalized = value.strip().lower()
        try:
            return cls(normalized)
        except ValueError as exc:
            raise ValueError(
                f"Invalid SyncMode {value!r}; expected one of "
                f"{[mode.value for mode in cls]}"
            ) from exc


def _coerce_counts(raw: Optional[Mapping[str, Any]]) -> Dict[str, int]:
    if not raw:
        return {}
    return {str(key): int(val or 0) for key, val in raw.items()}


@dataclass
class SubStepResult:
    """Structured result for an explicit prerequisite or child step."""

    name: str
    status: str
    reason: str = ""
    counts: Dict[str, int] = field(default_factory=dict)
    warnings: List[str] = field(default_factory=list)
    errors: List[str] = field(default_factory=list)
    details: Dict[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        self.name = str(self.name)
        self.status = str(self.status)
        self.reason = str(self.reason or "")
        self.counts = _coerce_counts(self.counts)
        self.warnings = [str(item) for item in self.warnings]
        self.errors = [str(item) for item in self.errors]
        self.details = dict(self.details)

    def to_dict(self) -> Dict[str, Any]:
        """Serialize this sub-step result to a JSON-compatible dictionary."""
        return {
            "name": self.name,
            "status": self.status,
            "reason": self.reason,
            "counts": dict(self.counts),
            "warnings": list(self.warnings),
            "errors": list(self.errors),
            "details": dict(self.details),
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> "SubStepResult":
        """Deserialize a sub-step result from a dictionary."""
        if not isinstance(data, Mapping):
            raise ValueError("SubStepResult payload must be a mapping")
        return cls(
            name=str(data.get("name") or ""),
            status=str(data.get("status") or "unknown"),
            reason=str(data.get("reason") or ""),
            counts=_coerce_counts(data.get("counts")),
            warnings=[str(item) for item in (data.get("warnings") or [])],
            errors=[str(item) for item in (data.get("errors") or [])],
            details=dict(data.get("details") or {}),
        )


@dataclass
class ExecutionResult:
    """Structured execution contract for sync jobs.

    ``pre_steps`` keep prerequisite counts (e.g., master-data governance)
    strictly isolated from main job ``counts``.
    """

    job_name: str
    mode: SyncMode
    status: str
    counts: Dict[str, int] = field(default_factory=dict)
    pre_steps: Dict[str, SubStepResult] = field(default_factory=dict)
    warnings: List[str] = field(default_factory=list)
    errors: List[str] = field(default_factory=list)
    started_at: Optional[str] = None
    finished_at: Optional[str] = None
    elapsed_sec: Optional[float] = None
    metadata: Dict[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        self.job_name = str(self.job_name)
        self.mode = SyncMode.parse(self.mode)
        self.status = str(self.status)
        self.counts = _coerce_counts(self.counts)
        normalized_pre_steps: Dict[str, SubStepResult] = {}
        for key, step in self.pre_steps.items():
            if isinstance(step, SubStepResult):
                normalized_pre_steps[str(key)] = step
            elif isinstance(step, Mapping):
                parsed = SubStepResult.from_dict(step)
                normalized_pre_steps[str(key)] = parsed
            else:
                raise ValueError(
                    f"pre_steps[{key!r}] must be a SubStepResult or mapping"
                )
        self.pre_steps = normalized_pre_steps
        self.warnings = [str(item) for item in self.warnings]
        self.errors = [str(item) for item in self.errors]
        self.metadata = dict(self.metadata)

    def add_pre_step(self, step: SubStepResult) -> None:
        """Attach an explicit pre-step without mutating main job counts."""
        if not isinstance(step, SubStepResult):
            raise TypeError("step must be a SubStepResult instance")
        self.pre_steps[step.name] = step

    def to_dict(self) -> Dict[str, Any]:
        """Serialize this execution result to a JSON-compatible dictionary."""
        return {
            "job_name": self.job_name,
            "mode": self.mode.value,
            "status": self.status,
            "counts": dict(self.counts),
            "pre_steps": {
                name: step.to_dict() for name, step in self.pre_steps.items()
            },
            "warnings": list(self.warnings),
            "errors": list(self.errors),
            "started_at": self.started_at,
            "finished_at": self.finished_at,
            "elapsed_sec": self.elapsed_sec,
            "metadata": dict(self.metadata),
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> "ExecutionResult":
        """Deserialize an execution result from a dictionary."""
        if not isinstance(data, Mapping):
            raise ValueError("ExecutionResult payload must be a mapping")
        raw_pre_steps = data.get("pre_steps") or {}
        if not isinstance(raw_pre_steps, Mapping):
            raise ValueError("ExecutionResult.pre_steps must be a mapping")
        pre_steps: Dict[str, SubStepResult] = {}
        for key, step_data in raw_pre_steps.items():
            if isinstance(step_data, SubStepResult):
                pre_steps[str(key)] = step_data
            else:
                payload = dict(step_data) if isinstance(step_data, Mapping) else {}
                if not payload.get("name"):
                    payload["name"] = str(key)
                pre_steps[str(key)] = SubStepResult.from_dict(payload)
        elapsed_raw = data.get("elapsed_sec")
        return cls(
            job_name=str(data.get("job_name") or ""),
            mode=SyncMode.parse(data.get("mode")),
            status=str(data.get("status") or "unknown"),
            counts=_coerce_counts(data.get("counts")),
            pre_steps=pre_steps,
            warnings=[str(item) for item in (data.get("warnings") or [])],
            errors=[str(item) for item in (data.get("errors") or [])],
            started_at=data.get("started_at"),
            finished_at=data.get("finished_at"),
            elapsed_sec=float(elapsed_raw) if elapsed_raw is not None else None,
            metadata=dict(data.get("metadata") or {}),
        )
