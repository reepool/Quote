"""Frozen operator decisions for CNInfo announcements that are not XDXR."""

from __future__ import annotations

from hashlib import sha256
import json
from pathlib import Path
from typing import Any, Dict, Mapping, Sequence
import unicodedata

from config.schemas.policies import CorporateActionRulesPolicy


_RULES_CONFIG_PATH = (
    Path(__file__).resolve().parents[1] / "config" / "corporate_action_rules.json"
)


def _load_corporate_action_rules(
    config_path: Path = _RULES_CONFIG_PATH,
) -> CorporateActionRulesPolicy:
    """Load and validate frozen CNInfo non-XDXR operator decisions from JSON."""
    payload = json.loads(config_path.read_text(encoding="utf-8"))
    return CorporateActionRulesPolicy.model_validate(payload)


_LOADED_RULES = _load_corporate_action_rules()
POLICY_VERSION: str = _LOADED_RULES.policy_version
REVIEWER: str = _LOADED_RULES.reviewer
EXPECTED_DECISION_COUNT: int = _LOADED_RULES.expected_decision_count
EXPECTED_MANIFEST_HASH: str = _LOADED_RULES.expected_manifest_hash
FROZEN_DECISIONS: tuple[Dict[str, str], ...] = tuple(
    item.model_dump() for item in _LOADED_RULES.frozen_decisions
)


def normalize_announcement_title(value: Any) -> str:
    """Normalize title identity without weakening its semantic content."""
    normalized = unicodedata.normalize("NFKC", str(value or "")).strip()
    return "".join(normalized.split())


def decision_manifest_hash(
    decisions: Sequence[Mapping[str, Any]] = FROZEN_DECISIONS,
) -> str:
    """Return a stable hash for the complete frozen decision manifest."""
    payload = json.dumps(
        [dict(item) for item in decisions],
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    )
    return sha256(payload.encode("utf-8")).hexdigest()


def validate_decision_manifest(
    decisions: Sequence[Mapping[str, Any]] = FROZEN_DECISIONS,
) -> str:
    """Reject incomplete, duplicate, or modified operator decisions."""
    if len(decisions) != EXPECTED_DECISION_COUNT:
        raise RuntimeError("CNInfo non-XDXR decision count drifted")
    identities = {
        (
            str(item.get("announcement_key") or "").strip(),
            str(item.get("instrument_id") or "").strip(),
        )
        for item in decisions
    }
    if len(identities) != EXPECTED_DECISION_COUNT or any(
        not announcement_key or not instrument_id
        for announcement_key, instrument_id in identities
    ):
        raise RuntimeError("CNInfo non-XDXR decision identity drifted")
    manifest_hash = decision_manifest_hash(decisions)
    if manifest_hash != EXPECTED_MANIFEST_HASH:
        raise RuntimeError("CNInfo non-XDXR decision manifest drifted")
    return manifest_hash


def resolve_non_xdxr_announcement_decision(
    *,
    announcement_key: Any,
    instrument_id: Any,
    title: Any,
) -> Dict[str, Any]:
    """Resolve one exact decision while keeping identity drift conservative."""
    validate_decision_manifest()
    normalized_key = str(announcement_key or "").strip()
    normalized_instrument = str(instrument_id or "").strip()
    normalized_title = normalize_announcement_title(title)
    decision = next(
        (
            dict(item)
            for item in FROZEN_DECISIONS
            if str(item.get("announcement_key") or "").strip()
            == normalized_key
        ),
        None,
    )
    if decision is None:
        return {
            "matched": False,
            "decision_found": False,
            "reason": "no_operator_decision",
            "mismatches": [],
            "policy_version": POLICY_VERSION,
            "decision": None,
        }
    mismatches = []
    if str(decision["instrument_id"]) != normalized_instrument:
        mismatches.append("instrument_id")
    if normalize_announcement_title(
        decision["expected_title"]
    ) != normalized_title:
        mismatches.append("title")
    if mismatches:
        return {
            "matched": False,
            "decision_found": True,
            "reason": "operator_decision_identity_mismatch",
            "mismatches": mismatches,
            "policy_version": POLICY_VERSION,
            "decision": decision,
        }
    return {
        "matched": True,
        "decision_found": True,
        "reason": "operator_verified_non_xdxr",
        "mismatches": [],
        "policy_version": POLICY_VERSION,
        "decision": decision,
    }
