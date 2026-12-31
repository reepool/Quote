"""NDRC policy document discovery adapter, registry, and service."""

from __future__ import annotations

import re
import hashlib
from pathlib import Path
from datetime import date
from typing import Any, Dict, List, Mapping, Optional, Sequence
from urllib.parse import urljoin
from urllib.parse import urlsplit

from utils.config_manager import ResearchConfig
from utils.date_utils import get_shanghai_time
from utils.http_transport import tls_config_from_source_config

from .common import (
    NDRC_POLICY_DISCOVERY_VERSION,
    _coerce_bool,
    _hash_payload,
    _html_to_text,
    _redact_url,
    _request_with_retry,
    _special_cfg,
    logger,
    resolve_facade_override,
)
from .models import CommodityDocumentDiscoveryAdapter
from .policies import SpecialCommodityPolicyEventService
from .repository import SpecialCommodityStorageManager


class NdrcPolicyDiscoveryAdapter:
    """Discover and version NDRC policy documents without auto-interpreting ambiguity."""

    _HREF_RE = re.compile(r"(?i)href=[\"']([^\"']+)[\"']")
    _DATE_RE = re.compile(r"(20\d{2})[年./-](\d{1,2})[月./-](\d{1,2})日?")
    _DOCUMENT_NUMBER_RE = re.compile(
        r"(?:发改|发改办)[^\s，。；]{0,12}[〔\[]\s*(20\d{2})\s*[〕\]]\s*\d+号"
    )
    _PRICE_RANGE_RE = re.compile(
        r"(?:合理区间|价格区间)[^。；]{0,120}?(\d{2,5}(?:\.\d+)?)\s*[-—～至到]\s*(\d{2,5}(?:\.\d+)?)\s*元(?:/吨|每吨)?"
    )
    _PRICE_RANGE_BEFORE_SEMANTICS_RE = re.compile(
        r"(?:每吨)?\s*(\d{2,5}(?:\.\d+)?)\s*[-—～至到]\s*(\d{2,5}(?:\.\d+)?)\s*元[^。；]{0,80}?(?:合理区间|较为合理)"
    )

    def __init__(self, source_cfg: Mapping[str, Any]):
        self.cfg = dict(source_cfg or {})
        self.catalog_urls = [str(item) for item in self.cfg.get("catalog_urls", []) if item]
        self.keywords = [str(item) for item in self.cfg.get("keywords", []) if item]
        self.timeout = float(self.cfg.get("timeout_seconds") or 30)
        self.headers = {"User-Agent": str(self.cfg.get("user_agent") or "QuoteSystem/PolicyDiscovery")}
        self.tls_config = tls_config_from_source_config("ndrc_policy_discovery", self.cfg)

    def _expanded_catalog_urls(self) -> List[str]:
        pages = max(1, int(self.cfg.get("max_catalog_pages") or 1))
        expanded: List[str] = []
        for url in self.catalog_urls:
            if "{page}" in url:
                expanded.extend(url.format(page=page) for page in range(1, pages + 1))
            else:
                expanded.append(url)
        return list(dict.fromkeys(expanded))

    def discover(
        self,
        *,
        start_date: Optional[str],
        end_date: Optional[str],
        checkpoint: Optional[Mapping[str, Any]] = None,
    ) -> Mapping[str, Any]:
        catalog_urls = self._expanded_catalog_urls()
        if not catalog_urls:
            return {"documents": [], "candidates": [], "warnings": [], "blockers": [{"reason": "missing_policy_catalog_urls"}]}
        candidate_urls: set[str] = set()
        warnings: List[Dict[str, Any]] = []
        for index, catalog_url in enumerate(catalog_urls, start=1):
            logger.info(
                "[CommodityPolicyDiscovery] catalog progress adapter=ndrc index=%s/%s url=%s",
                index,
                len(catalog_urls),
                _redact_url(catalog_url),
            )
            try:
                response = resolve_facade_override("_request_with_retry", _request_with_retry)(
                    catalog_url,
                    headers=self.headers,
                    timeout=self.timeout,
                    tls_config=self.tls_config,
                    retry_cfg=self.cfg.get("request_retry"),
                    log_context=f"ndrc_catalog:{index}",
                )
            except Exception as exc:
                warnings.append({"reason": "policy_catalog_request_failed", "url": _redact_url(catalog_url), "error": str(exc)})
                continue
            for href in self._HREF_RE.findall(response.text or ""):
                url = urljoin(response.url or catalog_url, href)
                if "ndrc.gov.cn" not in url:
                    continue
                if not re.search(r"\.html?(?:\?|$)|iteminfo\.jsp", url, re.I):
                    continue
                candidate_urls.add(url)
        configured_documents = [str(item) for item in self.cfg.get("document_urls", []) if item]
        candidate_urls.update(configured_documents)
        documents: List[Dict[str, Any]] = []
        candidates: List[Dict[str, Any]] = []
        for index, url in enumerate(sorted(candidate_urls), start=1):
            logger.info(
                "[CommodityPolicyDiscovery] document progress adapter=ndrc index=%s/%s documents=%s candidates=%s url=%s",
                index,
                len(candidate_urls),
                len(documents),
                len(candidates),
                _redact_url(url),
            )
            try:
                response = resolve_facade_override("_request_with_retry", _request_with_retry)(
                    url,
                    headers=self.headers,
                    timeout=self.timeout,
                    tls_config=self.tls_config,
                    retry_cfg=self.cfg.get("request_retry"),
                    log_context=f"ndrc_document:{index}",
                )
            except Exception as exc:
                warnings.append({"reason": "policy_document_request_failed", "url": _redact_url(url), "error": str(exc)})
                continue
            response_content = getattr(response, "content", None)
            if response_content is None:
                response_content = str(getattr(response, "text", "") or "").encode("utf-8")
            raw_bytes = bytes(response_content)
            raw = self._decode_response_text(response, raw_bytes)
            text = _html_to_text(raw)
            if self.keywords and not any(keyword in text for keyword in self.keywords):
                if url in configured_documents:
                    warnings.append({"reason": "configured_policy_document_keyword_miss", "url": _redact_url(url)})
                continue
            content_hash = hashlib.sha256(raw_bytes).hexdigest()
            title_match = re.search(r"(?is)<title[^>]*>(.*?)</title>", raw)
            title = _html_to_text(title_match.group(1)) if title_match else text[:120]
            date_match = self._DATE_RE.search(text)
            published_date = None
            if date_match:
                published_date = f"{int(date_match.group(1)):04d}-{int(date_match.group(2)):02d}-{int(date_match.group(3)):02d}"
            if start_date and published_date and published_date < start_date:
                continue
            if end_date and published_date and published_date > end_date:
                continue
            number_match = self._DOCUMENT_NUMBER_RE.search(text)
            document_number = number_match.group(0) if number_match else ""
            document_id = "NDRC." + _hash_payload({"url": url, "content_hash": content_hash})[:24]
            document = {
                "document_id": document_id,
                "source_profile": "ndrc_official_policy_discovery",
                "source_url": url,
                "document_number": document_number,
                "title": title,
                "published_date": published_date,
                "retrieved_at": resolve_facade_override("get_shanghai_time", get_shanghai_time)().isoformat(),
                "content_hash": content_hash,
                "content_type": response.headers.get("Content-Type", "text/html"),
                "content_text": text,
                "parser_version": NDRC_POLICY_DISCOVERY_VERSION,
                "metadata": {"catalog_discovery": url not in configured_documents},
            }
            documents.append(document)
            documents.extend(
                self._fetch_attachments(
                    parent=document,
                    raw_html=raw,
                    base_url=str(getattr(response, "url", None) or url),
                )
            )
            candidate = self._parse_candidate(document, text)
            if candidate:
                candidates.append(candidate)
        configured_found = {str(item.get("source_url")) for item in documents}
        missing_configured = [url for url in configured_documents if url not in configured_found]
        blockers = []
        if missing_configured:
            blockers.append(
                {
                    "reason": "configured_policy_documents_unresolved",
                    "count": len(missing_configured),
                    "urls": [_redact_url(url) for url in missing_configured[:10]],
                }
            )
        elif not documents and warnings:
            blockers.append({"reason": "all_policy_sources_failed"})
        return {
            "documents": documents,
            "candidates": candidates,
            "warnings": warnings,
            "blockers": blockers,
            "checkpoint": {"catalogs_scanned": len(catalog_urls), "documents_scanned": len(candidate_urls)},
        }

    @staticmethod
    def _decode_response_text(response: Any, raw_bytes: bytes) -> str:
        content_prefix = raw_bytes[:2048].lower()
        if b"charset=\"utf-8\"" in content_prefix or b"charset=utf-8" in content_prefix:
            return raw_bytes.decode("utf-8", errors="replace")
        encoding = str(getattr(response, "encoding", None) or "utf-8")
        return raw_bytes.decode(encoding, errors="replace")

    def _fetch_attachments(
        self,
        *,
        parent: Mapping[str, Any],
        raw_html: str,
        base_url: str,
    ) -> List[Dict[str, Any]]:
        attachment_urls = []
        for href in self._HREF_RE.findall(raw_html or ""):
            url = urljoin(base_url, href)
            if re.search(r"\.(?:pdf|docx?|xlsx?)(?:\?|$)", url, re.I):
                attachment_urls.append(url)
        results: List[Dict[str, Any]] = []
        for index, url in enumerate(dict.fromkeys(attachment_urls), start=1):
            logger.info(
                "[CommodityPolicyDiscovery] attachment progress parent=%s index=%s/%s url=%s",
                parent["document_id"],
                index,
                len(set(attachment_urls)),
                _redact_url(url),
            )
            try:
                response = resolve_facade_override("_request_with_retry", _request_with_retry)(
                    url,
                    headers=self.headers,
                    timeout=self.timeout,
                    tls_config=self.tls_config,
                    retry_cfg=self.cfg.get("request_retry"),
                    log_context=f"ndrc_attachment:{parent['document_id']}:{index}",
                )
            except Exception as exc:
                logger.warning(
                    "[CommodityPolicyDiscovery] attachment failed parent=%s url=%s error=%s",
                    parent["document_id"],
                    _redact_url(url),
                    exc,
                )
                continue
            content = bytes(response.content or b"")
            content_hash = hashlib.sha256(content).hexdigest()
            results.append(
                {
                    "document_id": "NDRC.ATTACHMENT." + _hash_payload({"url": url, "content_hash": content_hash})[:20],
                    "source_profile": "ndrc_official_policy_discovery",
                    "source_url": url,
                    "document_number": str(parent.get("document_number") or ""),
                    "title": Path(urlsplit(url).path).name or "policy attachment",
                    "published_date": parent.get("published_date"),
                    "retrieved_at": resolve_facade_override("get_shanghai_time", get_shanghai_time)().isoformat(),
                    "content_hash": content_hash,
                    "content_type": response.headers.get("Content-Type", "application/octet-stream"),
                    "content_text": "",
                    "parser_version": NDRC_POLICY_DISCOVERY_VERSION,
                    "metadata": {
                        "parent_document_id": parent["document_id"],
                        "attachment": True,
                        "byte_length": len(content),
                    },
                }
            )
        return results

    def _parse_candidate(self, document: Mapping[str, Any], text: str) -> Optional[Dict[str, Any]]:
        title = str(document.get("title") or "")
        title_policy_semantics = (
            "煤" in title
            and any(keyword in title for keyword in ("中长期", "价格", "合同", "机制", "通知", "意见", "办法"))
        )
        if not title_policy_semantics:
            return None
        if "煤" not in text or not any(keyword in text for keyword in ("中长期", "价格", "合同")):
            return None
        range_match = self._PRICE_RANGE_RE.search(text) or self._PRICE_RANGE_BEFORE_SEMANTICS_RE.search(text)
        effective_match = re.search(r"自\s*(20\d{2})年(\d{1,2})月(\d{1,2})日\s*起", text)
        effective_start = None
        if effective_match:
            effective_start = f"{int(effective_match.group(1)):04d}-{int(effective_match.group(2)):02d}-{int(effective_match.group(3)):02d}"
        confidence = 0.45
        if document.get("document_number"):
            confidence += 0.15
        if range_match:
            confidence += 0.2
        if effective_start:
            confidence += 0.2
        complete = bool(range_match and effective_start and "5500" in text and "秦皇岛" in text)
        value_low = float(range_match.group(1)) if range_match else None
        value_high = float(range_match.group(2)) if range_match else None
        candidate_id = "NDRC.CANDIDATE." + _hash_payload(
            {"document_id": document["document_id"], "policy_type": "coal_long_term_policy"}
        )[:20]
        referenced_numbers = sorted(
            {
                match.group(0)
                for match in self._DOCUMENT_NUMBER_RE.finditer(text)
                if match.group(0) != document.get("document_number")
            }
        )
        supersession_terms = [term for term in ("废止", "停止执行", "替代", "同时失效") if term in text]
        return {
            "candidate_id": candidate_id,
            "document_id": document["document_id"],
            "commodity_id": "CN.COAL.THERMAL.QHD_5500.LONG_TERM_POLICY" if complete else None,
            "policy_type": "long_term_transaction_reasonable_range" if range_match else "coal_policy_document",
            "review_status": "ready_for_promotion" if complete and confidence >= 0.95 else "pending_review",
            "confidence": min(confidence, 1.0),
            "effective_start": effective_start,
            "currency": "CNY" if range_match else "",
            "unit": "CNY/ton" if range_match else "",
            "value_low": value_low,
            "value_high": value_high,
            "value_mid": None,
            "field_lineage": {
                "document_number": "official_text",
                "effective_start": "official_text" if effective_start else "unresolved",
                "value_range": "official_text" if range_match else "unresolved",
                "commodity_id": "rule:qhd_5500" if complete else "unresolved",
            },
            "metadata": {
                "title": document.get("title"),
                "source_url": document.get("source_url"),
                "not_observed_transaction_price": True,
                "parser_version": NDRC_POLICY_DISCOVERY_VERSION,
                "referenced_document_numbers": referenced_numbers,
                "supersession_terms": supersession_terms,
            },
        }

class CommodityDocumentDiscoveryRegistry:
    def __init__(self, module_cfg: Mapping[str, Any]):
        self.module_cfg = dict(module_cfg or {})

    def resolve(self, adapter_id: str) -> Optional[CommodityDocumentDiscoveryAdapter]:
        cfg = dict((self.module_cfg.get("policy_discovery") or {}).get(adapter_id) or {})
        if adapter_id == "ndrc" and _coerce_bool(cfg.get("enabled"), False):
            return NdrcPolicyDiscoveryAdapter(cfg)
        return None

class SpecialCommodityPolicyDiscoveryService:
    def __init__(self, storage: SpecialCommodityStorageManager, module_cfg: Mapping[str, Any]):
        self.storage = storage
        self.module_cfg = dict(module_cfg or {})

    def run(
        self,
        *,
        adapter_id: str = "ndrc",
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        dry_run: bool = True,
    ) -> Dict[str, Any]:
        self.storage.initialize()
        adapter = CommodityDocumentDiscoveryRegistry(self.module_cfg).resolve(adapter_id)
        if adapter is None:
            return {"status": "blocked", "reason": "missing_policy_discovery_adapter", "adapter_id": adapter_id}
        logger.info(
            "[CommodityPolicyDiscovery] started adapter=%s start=%s end=%s dry_run=%s",
            adapter_id,
            start_date,
            end_date,
            dry_run,
        )
        discovered = dict(adapter.discover(start_date=start_date, end_date=end_date, checkpoint=None))
        documents = list(discovered.get("documents") or [])
        candidates = list(discovered.get("candidates") or [])
        blockers = list(discovered.get("blockers") or [])
        warnings = list(discovered.get("warnings") or [])
        document_write = self.storage.upsert_source_documents(documents, dry_run=dry_run)
        candidate_write = self.storage.upsert_policy_candidates(candidates, dry_run=dry_run)
        event_reconciliation: Dict[str, Any] = {}
        if not dry_run:
            event_reconciliation = SpecialCommodityPolicyEventService(
                self.storage,
                self.module_cfg,
            ).sync(dry_run=False)
        documents_by_id = {str(item.get("document_id")): item for item in documents}
        persisted_by_id = {
            str(item["candidate_id"]): item for item in self.storage.read_policy_candidates()
        }
        review_actions: List[Dict[str, Any]] = []
        terminal_reviewed = 0
        effective_statuses: List[str] = []
        for item in candidates:
            candidate_id = str(item.get("candidate_id") or "")
            persisted = persisted_by_id.get(candidate_id)
            review_status = str(
                (persisted or {}).get("review_status")
                or item.get("review_status")
                or "pending_review"
            )
            effective_statuses.append(review_status)
            if review_status in {"approved", "rejected"}:
                terminal_reviewed += 1
                continue
            document = documents_by_id.get(str(item.get("document_id") or ""), {})
            value_text = "N/A"
            if item.get("value_low") is not None and item.get("value_high") is not None:
                value_text = f"{item.get('value_low')}-{item.get('value_high')} {item.get('unit') or ''}".strip()
            elif item.get("value_mid") is not None:
                value_text = f"{item.get('value_mid')} {item.get('unit') or ''}".strip()
            review_actions.append(
                {
                    "candidate_id": candidate_id,
                    "review_code": candidate_id.rsplit(".", 1)[-1][:8],
                    "document_number": document.get("document_number") or "",
                    "title": document.get("title") or "",
                    "policy_type": item.get("policy_type"),
                    "effective_start": item.get("effective_start"),
                    "value": value_text,
                    "review_status": review_status,
                }
            )
        status = "blocked" if blockers else ("warning" if warnings else "success")
        result = {
            "status": status,
            "adapter_id": adapter_id,
            "dry_run": dry_run,
            "start_date": start_date,
            "end_date": end_date,
            "documents": len(documents),
            "candidates": len(candidates),
            "ready_for_promotion": sum(status == "ready_for_promotion" for status in effective_statuses),
            "pending_review": sum(status == "pending_review" for status in effective_statuses),
            "terminal_reviewed": terminal_reviewed,
            "review_actions": review_actions,
            "document_write": document_write,
            "candidate_write": candidate_write,
            "event_reconciliation": event_reconciliation,
            "warnings": warnings,
            "blockers": blockers,
            "checkpoint": discovered.get("checkpoint", {}),
        }
        logger.info(
            "[CommodityPolicyDiscovery] done adapter=%s status=%s documents=%s candidates=%s ready=%s pending=%s warnings=%s blockers=%s",
            adapter_id,
            status,
            len(documents),
            len(candidates),
            result["ready_for_promotion"],
            result["pending_review"],
            len(warnings),
            len(blockers),
        )
        return result
