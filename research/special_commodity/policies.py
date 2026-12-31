"""Configured commodity policy event provider and persistence service."""

from __future__ import annotations

import json

from datetime import date
from typing import Any, Dict, List, Mapping, Optional, Sequence

from utils.config_manager import ResearchConfig

from .common import _coerce_bool, _parse_date, _special_cfg, logger
from .models import CommodityPolicyEvent
from .repository import SpecialCommodityStorageManager
from .universe import SpecialCommodityMasterDataService


class ConfiguredPolicyEventProvider:
    """Provider for reviewed policy events with shared governance validation."""

    def __init__(self, module_cfg: Mapping[str, Any]):
        self.module_cfg = dict(module_cfg or {})

    def fetch(self) -> tuple[List[CommodityPolicyEvent], List[Dict[str, Any]]]:
        configured = [
            CommodityPolicyEvent.from_dict(item)
            for item in self.module_cfg.get("policy_events", [])
            if isinstance(item, Mapping)
        ]
        return self.validate(configured)

    def validate(
        self,
        candidate_events: Sequence[CommodityPolicyEvent],
    ) -> tuple[List[CommodityPolicyEvent], List[Dict[str, Any]]]:
        events: List[CommodityPolicyEvent] = []
        blockers: List[Dict[str, Any]] = []
        commodity_ids = {
            str(item.get("commodity_id") or "")
            for item in self.module_cfg.get("commodities", [])
            if isinstance(item, Mapping)
        }
        source_profiles = self.module_cfg.get("source_profiles") or {}
        for event in candidate_events:
            reasons: List[str] = []
            if event.commodity_id not in commodity_ids:
                reasons.append("unknown_commodity_id")
            if event.source_profile not in source_profiles:
                reasons.append("unknown_source_profile")
            effective_start = _parse_date(event.effective_start)
            effective_end = _parse_date(event.effective_end)
            if effective_start is None:
                reasons.append("invalid_effective_start")
            if effective_end is not None and effective_start is not None and effective_end < effective_start:
                reasons.append("effective_end_before_start")
            if not event.currency:
                reasons.append("missing_currency")
            if not event.unit:
                reasons.append("missing_unit")
            values = [event.value_low, event.value_high, event.value_mid]
            if all(value is None for value in values):
                reasons.append("missing_policy_value")
            if (
                event.value_low is not None
                and event.value_high is not None
                and event.value_low > event.value_high
            ):
                reasons.append("policy_range_inverted")
            if not event.source_url.startswith(("https://", "http://", "manual://")):
                reasons.append("invalid_evidence_url")
            if reasons:
                blockers.append(
                    {
                        "reason": "invalid_configured_policy_event",
                        "event_id": event.event_id,
                        "validation_errors": reasons,
                    }
                )
                continue
            events.append(event)
        return events, blockers

class SpecialCommodityPolicyEventService:
    def __init__(self, storage: SpecialCommodityStorageManager, module_cfg: Mapping[str, Any]):
        self.storage = storage
        self.module_cfg = dict(module_cfg or {})

    def sync(self, *, dry_run: bool = False) -> Dict[str, Any]:
        if not _coerce_bool(self.module_cfg.get("enabled"), False):
            return {"status": "disabled", "reason": "special_commodity_market_data_disabled"}
        logger.info("[SpecialCommodityPolicyEvent] started dry_run=%s", dry_run)
        SpecialCommodityMasterDataService(self.storage, self.module_cfg).sync()
        events, blockers = ConfiguredPolicyEventProvider(self.module_cfg).fetch()
        if blockers:
            logger.error(
                "[SpecialCommodityPolicyEvent] blocked dry_run=%s valid_events=%s blockers=%s",
                dry_run,
                len(events),
                len(blockers),
            )
            return {
                "status": "blocked",
                "dry_run": dry_run,
                "policy_events": len(events),
                "inserted": 0,
                "changed": 0,
                "unchanged": 0,
                "would_write": 0,
                "changelog_written": 0,
                "blockers": blockers,
            }
        counts = self.storage.upsert_policy_events(events, dry_run=dry_run)
        promotion = self.promote_approved_candidates(dry_run=dry_run)
        if promotion.get("status") == "blocked":
            blockers.extend(promotion.get("blockers") or [])
        combined_counts = {
            key: int(counts.get(key, 0) or 0) + int(promotion.get(key, 0) or 0)
            for key in (
                "inserted",
                "changed",
                "unchanged",
                "would_write",
                "changelog_written",
            )
        }
        event_summaries = [
            {
                "event_id": event.event_id,
                "commodity_id": event.commodity_id,
                "policy_type": event.policy_type,
                "effective_start": event.effective_start,
                "effective_end": event.effective_end,
                "currency": event.currency,
                "unit": event.unit,
                "value_low": event.value_low,
                "value_high": event.value_high,
                "value_mid": event.value_mid,
                "source_profile": event.source_profile,
                "value_semantics": event.metadata.get("value_semantics"),
            }
            for event in events
        ]
        logger.info(
            "[SpecialCommodityPolicyEvent] done status=success dry_run=%s events=%s inserted=%s changed=%s unchanged=%s would_write=%s",
            dry_run,
            len(events),
            combined_counts.get("inserted", 0),
            combined_counts.get("changed", 0),
            combined_counts.get("unchanged", 0),
            combined_counts.get("would_write", 0),
        )
        return {
            "status": "blocked" if blockers else "success",
            "dry_run": dry_run,
            "policy_events": len(events) + int(promotion.get("policy_events", 0) or 0),
            "candidate_already_represented": int(
                promotion.get("already_represented", 0) or 0
            ),
            "event_summaries": event_summaries,
            "candidate_promotion": promotion,
            "blockers": blockers,
            **combined_counts,
        }

    def promote_approved_candidates(self, *, dry_run: bool = False) -> Dict[str, Any]:
        rows = self.storage.read_policy_candidates(review_status="approved")
        candidate_events: List[CommodityPolicyEvent] = []
        already_represented = 0
        for row in rows:
            metadata = json.loads(row.get("metadata_json") or "{}")
            candidate_event = CommodityPolicyEvent(
                event_id="DISCOVERED." + str(row["candidate_id"]),
                commodity_id=str(row.get("commodity_id") or ""),
                policy_type=str(row.get("policy_type") or "policy_document"),
                effective_start=str(row.get("effective_start") or ""),
                effective_end=row.get("effective_end"),
                currency=str(row.get("currency") or ""),
                unit=str(row.get("unit") or ""),
                value_low=row.get("value_low"),
                value_high=row.get("value_high"),
                value_mid=row.get("value_mid"),
                source_profile="ndrc_official_policy_event",
                source_url=str(metadata.get("source_url") or ""),
                quality_flag="official_policy_document",
                metadata={
                    **metadata,
                    "candidate_id": row["candidate_id"],
                    "document_id": row["document_id"],
                    "promotion_semantics": "approved_candidate_not_transaction_price",
                },
            )
            existing_events = self.storage.read_policy_events(
                commodity_id=candidate_event.commodity_id
            )
            semantic_key = (
                candidate_event.policy_type,
                candidate_event.effective_start,
                candidate_event.effective_end,
                candidate_event.currency,
                candidate_event.unit,
                candidate_event.value_low,
                candidate_event.value_high,
                candidate_event.value_mid,
            )
            if any(
                (
                    event.get("policy_type"),
                    event.get("effective_start"),
                    event.get("effective_end"),
                    event.get("currency"),
                    event.get("unit"),
                    event.get("value_low"),
                    event.get("value_high"),
                    event.get("value_mid"),
                )
                == semantic_key
                for event in existing_events
            ):
                already_represented += 1
                continue
            candidate_events.append(candidate_event)
        events, blockers = ConfiguredPolicyEventProvider(self.module_cfg).validate(candidate_events)
        counts = self.storage.upsert_policy_events(events, dry_run=dry_run) if not blockers else {
            "inserted": 0,
            "changed": 0,
            "unchanged": 0,
            "would_write": 0,
            "changelog_written": 0,
        }
        return {
            "status": "blocked" if blockers else "success",
            "dry_run": dry_run,
            "approved_candidates": len(rows),
            "policy_events": len(events),
            "already_represented": already_represented,
            "blockers": blockers,
            **counts,
        }
