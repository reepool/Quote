"""Shared lightweight helpers for financial research workflows and CLIs."""

from __future__ import annotations

from datetime import date, datetime
from typing import Any, Dict, List, Optional


def parse_exchanges(raw: Optional[str]) -> Optional[List[str]]:
    """Parse comma-separated exchanges into an uppercase list."""
    if raw is None:
        return None
    exchanges = [part.strip().upper() for part in raw.split(",") if part.strip()]
    return exchanges or None


def json_ready(value: Any) -> Any:
    """Convert dates and nested structures into JSON-serializable values."""
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, dict):
        return {str(key): json_ready(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [json_ready(item) for item in value]
    return value


def normalize_report_periods(report_periods: List[str]) -> List[str]:
    """Normalize report-period aliases such as 2024Q1 to quarter-end dates."""
    normalized: List[str] = []
    for value in report_periods:
        text = str(value).strip()
        if len(text) == 6 and text[4].upper() == "Q":
            year = int(text[:4])
            quarter = int(text[5])
            month, day = {
                1: (3, 31),
                2: (6, 30),
                3: (9, 30),
                4: (12, 31),
            }[quarter]
            normalized.append(f"{year:04d}-{month:02d}-{day:02d}")
            continue
        if len(text) >= 10 and text[4] == "-" and text[7] == "-":
            normalized.append(text[:10])
            continue
        normalized.append(text)
    return sorted(set(normalized))


def enable_official_source_config(
    research_config: Any,
    source_name: str,
) -> Dict[str, Any]:
    """Temporarily enable one official structured source in an in-memory config."""
    normalized_source = str(source_name or "").strip().lower()
    if not normalized_source:
        raise ValueError("Official source name is required")
    if normalized_source not in research_config.sources:
        raise ValueError(
            f"Missing research source config for official source: {normalized_source}"
        )

    module_cfg = research_config.modules.setdefault("financial_statements", {})
    official_cfg = module_cfg.setdefault("official_structured_sources", {})
    source_cfg = research_config.sources[normalized_source]
    source_financial_cfg = source_cfg.setdefault("financial_statements", {})

    source_enabled_before = source_cfg.get("enabled")
    source_financial_enabled_before = source_financial_cfg.get("enabled")
    official_enabled_before = official_cfg.get("enabled")

    source_cfg["enabled"] = True
    source_financial_cfg["enabled"] = True
    official_cfg["enabled"] = True

    official_candidate_states: List[Dict[str, Any]] = []
    for candidate in official_cfg.get("candidates", []):
        if not isinstance(candidate, dict):
            continue
        if str(candidate.get("source") or "").strip().lower() != normalized_source:
            continue
        state = {
            "source": normalized_source,
            "enabled_before": candidate.get("enabled"),
        }
        candidate["enabled"] = True
        state["enabled_after"] = candidate.get("enabled")
        official_candidate_states.append(state)

    endpoint_candidate_states: List[Dict[str, Any]] = []
    for candidate in source_financial_cfg.get("endpoint_candidates", []):
        if not isinstance(candidate, dict):
            continue
        state = {
            "key": str(candidate.get("key") or candidate.get("url") or ""),
            "kind": str(candidate.get("kind") or candidate.get("artifact_kind") or ""),
            "enabled_before": candidate.get("enabled"),
        }
        candidate["enabled"] = True
        state["enabled_after"] = candidate.get("enabled")
        endpoint_candidate_states.append(state)

    return {
        "source_enabled_before": source_enabled_before,
        "source_enabled_after": source_cfg.get("enabled"),
        "source_financial_statements_enabled_before": source_financial_enabled_before,
        "source_financial_statements_enabled_after": source_financial_cfg.get("enabled"),
        "official_structured_sources_enabled_before": official_enabled_before,
        "official_structured_sources_enabled_after": official_cfg.get("enabled"),
        "official_candidate_states": official_candidate_states,
        "endpoint_candidate_states": endpoint_candidate_states,
    }
