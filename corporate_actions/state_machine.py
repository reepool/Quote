"""Explicit five-stage state machine for corporate-action governance.

Enforces the legal progression:
``OBSERVATION -> RESOLUTION -> REVIEW -> CANONICAL_PROMOTION -> FACTOR_REBUILD -> FACTOR_READ``

Plus explicit safe self-loops and review/re-observation loops:
- ``RESOLUTION -> OBSERVATION`` (re-observe upstream evidence)
- ``REVIEW -> RESOLUTION`` (send back for re-resolution / re-triage)
- ``CANONICAL_PROMOTION -> REVIEW`` (hold promotion back for review)
- ``FACTOR_READ -> OBSERVATION`` (trigger a fresh cycle on new event)

Illegal skips (such as ``OBSERVATION -> CANONICAL_PROMOTION``,
``OBSERVATION -> FACTOR_REBUILD``, or ``RESOLUTION -> FACTOR_REBUILD``
without review and canonical promotion) raise ``IllegalStageTransitionError``.
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Callable, Dict, FrozenSet, List, Mapping, Optional, Tuple, Union

from corporate_actions.models import CorporateActionStage, StageTransitionRecord

StageLike = Union[CorporateActionStage, str]

ALLOWED_TRANSITIONS: Dict[CorporateActionStage, FrozenSet[CorporateActionStage]] = {
    CorporateActionStage.OBSERVATION: frozenset(
        {
            CorporateActionStage.OBSERVATION,
            CorporateActionStage.RESOLUTION,
        }
    ),
    CorporateActionStage.RESOLUTION: frozenset(
        {
            CorporateActionStage.OBSERVATION,
            CorporateActionStage.RESOLUTION,
            CorporateActionStage.REVIEW,
        }
    ),
    CorporateActionStage.REVIEW: frozenset(
        {
            CorporateActionStage.RESOLUTION,
            CorporateActionStage.REVIEW,
            CorporateActionStage.CANONICAL_PROMOTION,
        }
    ),
    CorporateActionStage.CANONICAL_PROMOTION: frozenset(
        {
            CorporateActionStage.REVIEW,
            CorporateActionStage.CANONICAL_PROMOTION,
            CorporateActionStage.FACTOR_REBUILD,
        }
    ),
    CorporateActionStage.FACTOR_REBUILD: frozenset(
        {
            CorporateActionStage.FACTOR_REBUILD,
            CorporateActionStage.FACTOR_READ,
        }
    ),
    CorporateActionStage.FACTOR_READ: frozenset(
        {
            CorporateActionStage.FACTOR_READ,
            CorporateActionStage.OBSERVATION,
        }
    ),
}


def coerce_stage(value: StageLike) -> CorporateActionStage:
    """Parse a stage enum or string into ``CorporateActionStage``."""
    if isinstance(value, CorporateActionStage):
        return value
    if isinstance(value, str):
        normalized = value.strip().lower()
        for stage in CorporateActionStage:
            if stage.value == normalized or stage.name.lower() == normalized:
                return stage
    raise ValueError(f"Unknown CorporateActionStage: {value!r}")


class IllegalStageTransitionError(ValueError):
    """Raised when a corporate-action lifecycle transition violates invariants."""

    def __init__(
        self,
        from_stage: CorporateActionStage,
        to_stage: CorporateActionStage,
        *,
        candidate_key: Optional[str] = None,
        reason: Optional[str] = None,
    ) -> None:
        self.from_stage = from_stage
        self.to_stage = to_stage
        self.candidate_key = candidate_key
        self.reason = reason or (
            f"Illegal corporate-action transition: {from_stage.value} -> {to_stage.value}"
        )
        detail = self.reason
        if candidate_key:
            detail = f"{detail} (candidate_key={candidate_key})"
        super().__init__(detail)


def _default_utc_timestamp() -> str:
    return datetime.now(timezone.utc).isoformat()


class CorporateActionStateMachine:
    """Validates and records deterministic corporate-action stage transitions."""

    def __init__(
        self,
        *,
        allowed_transitions: Optional[
            Mapping[CorporateActionStage, FrozenSet[CorporateActionStage]]
        ] = None,
        clock: Optional[Callable[[], str]] = None,
    ) -> None:
        self._allowed: Dict[CorporateActionStage, FrozenSet[CorporateActionStage]] = (
            dict(allowed_transitions)
            if allowed_transitions is not None
            else dict(ALLOWED_TRANSITIONS)
        )
        self._clock: Callable[[], str] = clock or _default_utc_timestamp
        self._history: List[StageTransitionRecord] = []

    @property
    def allowed_transitions(
        self,
    ) -> Dict[CorporateActionStage, FrozenSet[CorporateActionStage]]:
        """Return a copy of the legal transition mapping."""
        return dict(self._allowed)

    @property
    def history(self) -> Tuple[StageTransitionRecord, ...]:
        """Return recorded transitions in deterministic sequence order."""
        return tuple(self._history)

    def is_transition_allowed(
        self,
        from_stage: StageLike,
        to_stage: StageLike,
    ) -> bool:
        """Return True when ``from_stage -> to_stage`` is structurally permitted."""
        src = coerce_stage(from_stage)
        dst = coerce_stage(to_stage)
        return dst in self._allowed.get(src, frozenset())

    def validate_transition(
        self,
        from_stage: StageLike,
        to_stage: StageLike,
        *,
        candidate_key: Optional[str] = None,
        approved: Optional[bool] = None,
        promoted: Optional[bool] = None,
        reason: Optional[str] = None,
        metadata: Optional[Mapping[str, Any]] = None,
    ) -> StageTransitionRecord:
        """Validate a transition and return a transition record without storing it."""
        src = coerce_stage(from_stage)
        dst = coerce_stage(to_stage)

        allowed_targets = self._allowed.get(src, frozenset())
        if dst not in allowed_targets:
            raise IllegalStageTransitionError(
                src,
                dst,
                candidate_key=candidate_key,
                reason=(
                    f"Illegal corporate-action transition: {src.value} -> {dst.value} "
                    f"(allowed from {src.value}: {sorted(s.value for s in allowed_targets)})"
                ),
            )

        if (
            src == CorporateActionStage.REVIEW
            and dst == CorporateActionStage.CANONICAL_PROMOTION
            and approved is False
        ):
            raise IllegalStageTransitionError(
                src,
                dst,
                candidate_key=candidate_key,
                reason=(
                    "Cannot promote candidate from review to canonical_promotion "
                    "without review approval"
                ),
            )

        if (
            src == CorporateActionStage.CANONICAL_PROMOTION
            and dst == CorporateActionStage.FACTOR_REBUILD
            and promoted is False
        ):
            raise IllegalStageTransitionError(
                src,
                dst,
                candidate_key=candidate_key,
                reason=(
                    "Cannot enter factor_rebuild from canonical_promotion "
                    "before canonical promotion succeeds"
                ),
            )

        return StageTransitionRecord(
            seq=len(self._history) + 1,
            from_stage=src,
            to_stage=dst,
            timestamp=self._clock(),
            candidate_key=candidate_key,
            approved=approved,
            promoted=promoted,
            reason=reason,
            metadata=dict(metadata or {}),
        )

    def assert_can_promote(
        self,
        from_stage: StageLike,
        *,
        candidate_key: Optional[str] = None,
        approved: bool = False,
        reason: Optional[str] = None,
        metadata: Optional[Mapping[str, Any]] = None,
    ) -> StageTransitionRecord:
        """Assert that a candidate is reviewed and explicitly approved for promotion."""
        src = coerce_stage(from_stage)
        if src != CorporateActionStage.REVIEW:
            raise IllegalStageTransitionError(
                src,
                CorporateActionStage.CANONICAL_PROMOTION,
                candidate_key=candidate_key,
                reason=(
                    f"Canonical promotion requires stage 'review', got '{src.value}'"
                ),
            )
        if approved is not True:
            raise IllegalStageTransitionError(
                src,
                CorporateActionStage.CANONICAL_PROMOTION,
                candidate_key=candidate_key,
                reason="Canonical promotion requires explicit review approval (approved=True)",
            )
        return self.validate_transition(
            src,
            CorporateActionStage.CANONICAL_PROMOTION,
            candidate_key=candidate_key,
            approved=True,
            reason=reason,
            metadata=metadata,
        )

    def assert_can_rebuild_canonical_factors(
        self,
        from_stage: StageLike,
        *,
        candidate_key: Optional[str] = None,
        promoted: bool = False,
        reason: Optional[str] = None,
        metadata: Optional[Mapping[str, Any]] = None,
    ) -> StageTransitionRecord:
        """Assert that canonical factor rebuild is preceded by promotion."""
        src = coerce_stage(from_stage)
        if src != CorporateActionStage.CANONICAL_PROMOTION:
            raise IllegalStageTransitionError(
                src,
                CorporateActionStage.FACTOR_REBUILD,
                candidate_key=candidate_key,
                reason=(
                    "Canonical factor rebuild requires stage "
                    f"'canonical_promotion', got '{src.value}'"
                ),
            )
        if promoted is not True:
            raise IllegalStageTransitionError(
                src,
                CorporateActionStage.FACTOR_REBUILD,
                candidate_key=candidate_key,
                reason=(
                    "Canonical factor rebuild requires promoted=True"
                ),
            )
        return self.validate_transition(
            src,
            CorporateActionStage.FACTOR_REBUILD,
            candidate_key=candidate_key,
            promoted=True,
            reason=reason,
            metadata=metadata,
        )

    def record_transition(
        self,
        from_stage: StageLike,
        to_stage: StageLike,
        *,
        candidate_key: Optional[str] = None,
        approved: Optional[bool] = None,
        promoted: Optional[bool] = None,
        reason: Optional[str] = None,
        metadata: Optional[Mapping[str, Any]] = None,
    ) -> StageTransitionRecord:
        """Validate a transition and append it to the deterministic audit trail."""
        record = self.validate_transition(
            from_stage,
            to_stage,
            candidate_key=candidate_key,
            approved=approved,
            promoted=promoted,
            reason=reason,
            metadata=metadata,
        )
        self._history.append(record)
        return record

    def audit_trail(
        self,
        *,
        candidate_key: Optional[str] = None,
    ) -> List[Dict[str, Any]]:
        """Return JSON-serializable transition audit entries in sequence order."""
        entries = self._history
        if candidate_key is not None:
            entries = [
                record for record in entries if record.candidate_key == candidate_key
            ]
        return [record.as_dict() for record in entries]

    def clear_history(self) -> None:
        """Clear recorded transition history (primarily for isolated tests)."""
        self._history.clear()
