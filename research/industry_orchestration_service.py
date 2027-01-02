"""Industry, index-analysis, and risk-free-rate orchestration service.

Migrates the industry sync, official mapping refresh, gap-fill sync,
index-analysis sync/backfill, and risk-free-rate sync orchestration methods
from ``data_manager.py`` without importing ``data_manager`` or runtime entrypoints.
"""

from __future__ import annotations

import asyncio
from calendar import monthrange
from datetime import date, timedelta
from typing import Any, Callable, Dict, List, Mapping, Optional


class _RebuildManagerProxy:
    """Minimal adapter passed to ``rebuild_official_industry_standard``."""

    def __init__(self, service: "IndustryOrchestrationService") -> None:
        self._service = service

    @property
    def research_config(self) -> Any:
        return self._service.research_config

    @property
    def research_storage(self) -> Any:
        return self._service.research_storage

    async def run_industry_standard_sync(self, **kwargs: Any) -> Dict[str, Any]:
        return await self._service._call_run_industry_standard_sync(**kwargs)

    async def get_research_industry_standard_readiness(self) -> Dict[str, Any]:
        hook = self._service._require_hook("get_research_industry_standard_readiness")
        return await hook()


class IndustryOrchestrationService:
    """Orchestrates industry taxonomy, index analysis, and risk-free-rate syncs."""

    def __init__(
        self,
        db_ops: Any = None,
        research_storage_provider: Optional[Callable[[], Any]] = None,
        research_config: Any = None,
        hooks: Optional[Mapping[str, Callable[..., Any]]] = None,
    ) -> None:
        self.db_ops = db_ops
        self._research_storage_provider = research_storage_provider
        self.research_config = research_config
        self.hooks: Dict[str, Callable[..., Any]] = dict(hooks or {})

    @property
    def research_storage(self) -> Any:
        if callable(self._research_storage_provider):
            return self._research_storage_provider()
        return None

    def _require_hook(self, name: str) -> Callable[..., Any]:
        hook = self.hooks.get(name)
        if callable(hook):
            return hook
        raise RuntimeError(
            f"IndustryOrchestrationService missing required hook: {name}"
        )

    def _require_research_storage(self) -> Any:
        hook = self.hooks.get("_require_research_storage")
        if callable(hook):
            return hook()
        if not self.research_config.enabled:
            raise RuntimeError("research_config.enabled is false")
        storage = self.research_storage
        if storage is None:
            raise RuntimeError("research storage is not initialized")
        return storage

    async def _ensure_research_job_instrument_master_governance(
        self,
        *,
        exchanges: Optional[List[str]],
        job_name: str,
        job_type: str = "current",
    ) -> Dict[str, Any]:
        hook = self._require_hook("_ensure_research_job_instrument_master_governance")
        return await hook(exchanges=exchanges, job_name=job_name, job_type=job_type)

    def _attach_instrument_master_governance(
        self,
        result: Dict[str, Any],
        governance: Optional[Dict[str, Any]],
    ) -> Dict[str, Any]:
        hook = self.hooks.get("_attach_instrument_master_governance")
        if callable(hook):
            return hook(result, governance)
        if isinstance(result, dict) and governance is not None:
            result["instrument_master_governance"] = governance
        return result

    async def _call_run_industry_standard_sync(self, **kwargs: Any) -> Dict[str, Any]:
        hook = self.hooks.get("run_industry_standard_sync")
        if callable(hook):
            return await hook(**kwargs)
        return await self.run_industry_standard_sync(**kwargs)

    async def _call_run_industry_index_analysis_backfill(
        self, **kwargs: Any
    ) -> Dict[str, Any]:
        hook = self.hooks.get("run_industry_index_analysis_backfill")
        if callable(hook):
            return await hook(**kwargs)
        return await self.run_industry_index_analysis_backfill(**kwargs)

    async def run_industry_shadow_sync(
        self,
        *,
        exchanges: Optional[List[str]] = None,
        limit_per_exchange: Optional[int] = None,
        budget_mode: Optional[str] = None,
        allow_paid_proxy: Optional[bool] = None,
    ) -> Dict[str, Any]:
        """运行 industry 影子同步。

        该方法只写入 research.db，不影响现有行情库。
        """
        if not self.research_config.enabled:
            return {
                "status": "disabled",
                "reason": "research_config.enabled is false",
            }

        storage = self.research_storage
        if storage is None:
            return {
                "status": "unavailable",
                "reason": "research storage is not initialized",
            }

        industry_config = self.research_config.modules.get("industry", {})
        if not industry_config.get("enabled", False):
            return {
                "status": "disabled",
                "reason": "research industry module is disabled",
            }

        from research.industry_sync import IndustryShadowSyncService

        governance = await self._ensure_research_job_instrument_master_governance(
            exchanges=exchanges,
            job_name="industry_shadow_sync",
        )
        service = IndustryShadowSyncService(
            db_ops=self.db_ops,
            storage=storage,
            research_config=self.research_config,
        )
        result = await service.sync(
            exchanges=exchanges,
            limit_per_exchange=limit_per_exchange,
            budget_mode=budget_mode,
            allow_paid_proxy=allow_paid_proxy,
        )
        return self._attach_instrument_master_governance(result, governance)

    async def run_industry_standard_sync(
        self,
        *,
        exchanges: Optional[List[str]] = None,
        limit_per_exchange: Optional[int] = None,
        instrument_ids_by_exchange: Optional[Dict[str, List[str]]] = None,
        budget_mode: Optional[str] = None,
        allow_paid_proxy: Optional[bool] = None,
        force_component_refresh: bool = False,
    ) -> Dict[str, Any]:
        """运行 strict Shenwan 行业标准层同步。"""
        if not self.research_config.enabled:
            return {
                "status": "disabled",
                "reason": "research_config.enabled is false",
            }

        storage = self.research_storage
        if storage is None:
            return {
                "status": "unavailable",
                "reason": "research storage is not initialized",
            }

        industry_config = self.research_config.modules.get("industry", {})
        if not industry_config.get("enabled", False):
            return {
                "status": "disabled",
                "reason": "research industry module is disabled",
            }

        standard_cfg = industry_config.get("standard", {})
        if not standard_cfg.get("enabled", True):
            return {
                "status": "disabled",
                "reason": "research industry standard layer is disabled",
            }

        from research.industry_standard_sync import IndustryStandardSyncService

        governance = await self._ensure_research_job_instrument_master_governance(
            exchanges=exchanges,
            job_name="industry_standard_sync",
        )
        service = IndustryStandardSyncService(
            db_ops=self.db_ops,
            storage=storage,
            research_config=self.research_config,
        )
        result = await service.sync(
            exchanges=exchanges,
            limit_per_exchange=limit_per_exchange,
            instrument_ids_by_exchange=instrument_ids_by_exchange,
            budget_mode=budget_mode,
            allow_paid_proxy=allow_paid_proxy,
            force_component_refresh=force_component_refresh,
        )
        return self._attach_instrument_master_governance(result, governance)

    async def rebuild_official_industry_standard(
        self,
        *,
        exchanges: Optional[List[str]] = None,
        limit_per_exchange: Optional[int] = None,
        budget_mode: Optional[str] = None,
        allow_paid_proxy: Optional[bool] = None,
        drop_existing: bool = True,
        drop_source_files: bool = False,
        force_refresh: bool = True,
    ) -> Dict[str, Any]:
        """Run a controlled full rebuild of strict Shenwan official rows."""
        if not self.research_config.enabled:
            return {
                "status": "disabled",
                "reason": "research_config.enabled is false",
            }

        if self.research_storage is None:
            return {
                "status": "unavailable",
                "reason": "research storage is not initialized",
            }

        industry_config = self.research_config.modules.get("industry", {})
        if not industry_config.get("enabled", False):
            return {
                "status": "disabled",
                "reason": "research industry module is disabled",
            }

        standard_cfg = industry_config.get("standard", {})
        if not standard_cfg.get("enabled", True):
            return {
                "status": "disabled",
                "reason": "research industry standard layer is disabled",
            }

        from research.industry_standard_operations import (
            rebuild_official_industry_standard,
        )

        manager_provider = self.hooks.get("rebuild_official_industry_standard_manager")
        manager = (
            manager_provider()
            if callable(manager_provider)
            else _RebuildManagerProxy(self)
        )
        return await rebuild_official_industry_standard(
            manager,
            exchanges=exchanges,
            limit_per_exchange=limit_per_exchange,
            budget_mode=budget_mode,
            allow_paid_proxy=allow_paid_proxy,
            drop_existing=drop_existing,
            drop_source_files=drop_source_files,
            force_refresh=force_refresh,
        )

    async def run_industry_index_analysis_sync(
        self,
        *,
        index_types: Optional[List[str]] = None,
        limit_per_type: Optional[int] = None,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        latest_date: Optional[str] = None,
    ) -> Dict[str, Any]:
        """运行申万行业指数分析指标同步，不写股票行业归属。"""
        if not self.research_config.enabled:
            return {
                "status": "disabled",
                "reason": "research_config.enabled is false",
            }

        storage = self.research_storage
        if storage is None:
            return {
                "status": "unavailable",
                "reason": "research storage is not initialized",
            }

        index_cfg = self.research_config.sources.get("swsresearch", {}).get(
            "index_analysis",
            {},
        )
        if not index_cfg.get("enabled", False):
            return {
                "status": "disabled",
                "reason": "swsresearch.index_analysis.enabled is false",
            }

        from research.industry_index_analysis_sync import (
            IndustryIndexAnalysisSyncService,
        )

        service = IndustryIndexAnalysisSyncService(
            storage=storage,
            research_config=self.research_config,
        )
        return await service.sync_latest(
            index_types=index_types,
            limit_per_type=limit_per_type,
            start_date=start_date,
            end_date=end_date,
            latest_date=latest_date,
        )

    async def run_industry_index_analysis_backfill(
        self,
        *,
        start_date: str,
        end_date: str,
        index_types: Optional[List[str]] = None,
        limit_per_type: Optional[int] = None,
        source: str = "akshare",
        mode: str = "direct",
        chunk_frequency: Optional[str] = None,
        split_index_types: bool = True,
        stop_on_error: bool = False,
    ) -> Dict[str, Any]:
        """运行申万行业指数分析历史回补，不写股票行业归属。"""
        if not self.research_config.enabled:
            return {
                "status": "disabled",
                "reason": "research_config.enabled is false",
            }

        storage = self.research_storage
        if storage is None:
            return {
                "status": "unavailable",
                "reason": "research storage is not initialized",
            }

        index_cfg = self.research_config.sources.get(source, {}).get(
            "index_analysis",
            {},
        )
        if not index_cfg and source == "akshare":
            index_cfg = self.research_config.sources.get("swsresearch", {}).get(
                "index_analysis",
                {},
            )
        if not index_cfg.get("enabled", False):
            return {
                "status": "disabled",
                "reason": f"{source}.index_analysis.enabled is false",
            }

        if chunk_frequency and chunk_frequency != "none":
            chunk_hook = self.hooks.get(
                "_run_industry_index_analysis_backfill_chunked"
            )
            chunk_runner = (
                chunk_hook
                if callable(chunk_hook)
                else self._run_industry_index_analysis_backfill_chunked
            )
            return await chunk_runner(
                start_date=start_date,
                end_date=end_date,
                index_types=index_types,
                limit_per_type=limit_per_type,
                source=source,
                mode=mode,
                chunk_frequency=chunk_frequency,
                split_index_types=split_index_types,
                stop_on_error=stop_on_error,
                index_cfg=index_cfg,
            )

        from research.industry_index_analysis_sync import (
            IndustryIndexAnalysisSyncService,
        )

        service = IndustryIndexAnalysisSyncService(
            storage=storage,
            research_config=self.research_config,
        )
        return await service.sync_history(
            index_types=index_types,
            limit_per_type=limit_per_type,
            start_date=start_date,
            end_date=end_date,
            source=source,
            mode=mode,
        )

    async def _run_industry_index_analysis_backfill_chunked(
        self,
        *,
        start_date: str,
        end_date: str,
        index_types: Optional[List[str]],
        limit_per_type: Optional[int],
        source: str,
        mode: str,
        chunk_frequency: str,
        split_index_types: bool,
        stop_on_error: bool,
        index_cfg: Dict[str, Any],
    ) -> Dict[str, Any]:
        """Run Shenwan index-analysis backfill in bounded date/type chunks."""
        start = self._parse_backfill_date(start_date)
        end = self._parse_backfill_date(end_date)
        if start > end:
            raise ValueError("start_date must be earlier than or equal to end_date")

        target_types = list(
            index_types
            or index_cfg.get("supported_index_types")
            or ["市场表征", "一级行业", "二级行业", "三级行业", "风格指数"]
        )
        chunks: List[Dict[str, Any]] = []
        failures: List[Dict[str, Any]] = []
        rows_written = 0

        for chunk_start, chunk_end in self._iter_backfill_date_chunks(
            start,
            end,
            chunk_frequency,
        ):
            type_groups = (
                [[index_type] for index_type in target_types]
                if split_index_types
                else [target_types]
            )
            for type_group in type_groups:
                result = await self._call_run_industry_index_analysis_backfill(
                    start_date=chunk_start.isoformat(),
                    end_date=chunk_end.isoformat(),
                    index_types=type_group,
                    limit_per_type=limit_per_type,
                    source=source,
                    mode=mode,
                    chunk_frequency=None,
                )
                chunk_result = {
                    "start_date": chunk_start.isoformat(),
                    "end_date": chunk_end.isoformat(),
                    "index_types": type_group,
                    "status": result.get("status"),
                    "rows_written": int(result.get("rows_written") or 0),
                    "reason": result.get("reason"),
                    "coverage": result.get("coverage"),
                }
                chunks.append(chunk_result)
                rows_written += chunk_result["rows_written"]
                if result.get("status") != "success":
                    failures.append(chunk_result)
                    if stop_on_error:
                        return self._build_index_analysis_chunked_result(
                            start=start,
                            end=end,
                            chunk_frequency=chunk_frequency,
                            split_index_types=split_index_types,
                            source=source,
                            mode=mode,
                            rows_written=rows_written,
                            chunks=chunks,
                            failures=failures,
                        )

        return self._build_index_analysis_chunked_result(
            start=start,
            end=end,
            chunk_frequency=chunk_frequency,
            split_index_types=split_index_types,
            source=source,
            mode=mode,
            rows_written=rows_written,
            chunks=chunks,
            failures=failures,
        )

    @staticmethod
    def _parse_backfill_date(value: str) -> date:
        normalized = str(value).strip()
        if len(normalized) == 8 and normalized.isdigit():
            normalized = f"{normalized[:4]}-{normalized[4:6]}-{normalized[6:]}"
        return date.fromisoformat(normalized)

    @staticmethod
    def _iter_backfill_date_chunks(
        start: date,
        end: date,
        frequency: str,
    ):
        current = start
        while current <= end:
            if frequency == "day":
                chunk_end = current
            elif frequency == "month":
                chunk_end = date(
                    current.year,
                    current.month,
                    monthrange(current.year, current.month)[1],
                )
            elif frequency == "quarter":
                quarter_end_month = ((current.month - 1) // 3 + 1) * 3
                chunk_end = date(
                    current.year,
                    quarter_end_month,
                    monthrange(current.year, quarter_end_month)[1],
                )
            elif frequency == "year":
                chunk_end = date(current.year, 12, 31)
            else:
                raise ValueError(
                    "chunk_frequency must be one of day, month, quarter, year, none"
                )

            if chunk_end > end:
                chunk_end = end
            yield current, chunk_end
            current = chunk_end + timedelta(days=1)

    @staticmethod
    def _build_index_analysis_chunked_result(
        *,
        start: date,
        end: date,
        chunk_frequency: str,
        split_index_types: bool,
        source: str,
        mode: str,
        rows_written: int,
        chunks: List[Dict[str, Any]],
        failures: List[Dict[str, Any]],
    ) -> Dict[str, Any]:
        return {
            "status": "success" if not failures else "partial_success",
            "operation": "history_backfill_chunked",
            "source": source,
            "mode": mode,
            "start_date": start.isoformat(),
            "end_date": end.isoformat(),
            "chunk_frequency": chunk_frequency,
            "split_index_types": split_index_types,
            "chunks_total": len(chunks),
            "chunks_failed": len(failures),
            "rows_written": rows_written,
            "failures": failures,
            "chunks": chunks,
        }

    async def run_industry_official_mapping_refresh(
        self,
        *,
        exchanges: Optional[List[str]] = None,
        budget_mode: Optional[str] = None,
        allow_paid_proxy: Optional[bool] = None,
    ) -> Dict[str, Any]:
        """刷新 strict Shenwan 官方行业码映射缓存。"""
        if not self.research_config.enabled:
            return {
                "status": "disabled",
                "reason": "research_config.enabled is false",
            }

        storage = self.research_storage
        if storage is None:
            return {
                "status": "unavailable",
                "reason": "research storage is not initialized",
            }

        industry_config = self.research_config.modules.get("industry", {})
        if not industry_config.get("enabled", False):
            return {
                "status": "disabled",
                "reason": "research industry module is disabled",
            }

        standard_cfg = industry_config.get("standard", {})
        if not standard_cfg.get("enabled", True):
            return {
                "status": "disabled",
                "reason": "research industry standard layer is disabled",
            }

        from research.industry_standard_sync import IndustryStandardSyncService

        service = IndustryStandardSyncService(
            db_ops=self.db_ops,
            storage=storage,
            research_config=self.research_config,
        )
        return await service.refresh_official_mapping_cache(
            exchanges=exchanges,
            budget_mode=budget_mode,
            allow_paid_proxy=allow_paid_proxy,
        )

    async def run_industry_standard_gap_fill_sync(
        self,
        *,
        exchanges: Optional[List[str]] = None,
        taxonomy_system: Optional[str] = None,
        taxonomy_version: Optional[str] = None,
        missing_limit_per_exchange: Optional[int] = None,
        budget_mode: Optional[str] = None,
        allow_paid_proxy: Optional[bool] = None,
    ) -> Dict[str, Any]:
        """Detect authoritative-membership gaps and run a targeted strict Shenwan sync."""
        coverage_gaps_fn = self._require_hook(
            "get_research_industry_standard_coverage_gaps"
        )
        coverage_before = await coverage_gaps_fn(
            exchanges=exchanges,
            taxonomy_system=taxonomy_system,
            taxonomy_version=taxonomy_version,
            missing_limit_per_exchange=missing_limit_per_exchange,
            include_missing_instrument_ids=True,
        )
        instrument_ids_by_exchange = {
            exchange: instrument_ids
            for exchange, instrument_ids in (
                coverage_before.get("targeted_missing_instrument_ids_by_exchange") or {}
            ).items()
            if instrument_ids
        }
        targeted_exchanges = list(instrument_ids_by_exchange)
        targeted_instrument_count = sum(
            len(instrument_ids) for instrument_ids in instrument_ids_by_exchange.values()
        )

        if targeted_instrument_count == 0:
            return {
                "status": "skipped",
                "reason": "no_missing_authoritative_memberships",
                "requested": {
                    "exchanges": exchanges,
                    "taxonomy_system": taxonomy_system,
                    "taxonomy_version": taxonomy_version,
                    "missing_limit_per_exchange": missing_limit_per_exchange,
                    "budget_mode": budget_mode,
                    "allow_paid_proxy": allow_paid_proxy,
                },
                "coverage_before": coverage_before,
                "coverage_after": coverage_before,
                "targeted_exchanges": [],
                "targeted_instrument_count": 0,
                "targeted_missing_instrument_ids_by_exchange": {},
                "sync": {
                    "status": "skipped",
                    "reason": "no_missing_authoritative_memberships",
                },
            }

        sync_result = await self._call_run_industry_standard_sync(
            exchanges=targeted_exchanges,
            instrument_ids_by_exchange=instrument_ids_by_exchange,
            budget_mode=budget_mode,
            allow_paid_proxy=allow_paid_proxy,
        )
        coverage_after = await coverage_gaps_fn(
            exchanges=exchanges,
            taxonomy_system=taxonomy_system,
            taxonomy_version=taxonomy_version,
            missing_limit_per_exchange=missing_limit_per_exchange,
            include_missing_instrument_ids=True,
        )
        missing_before = int(
            coverage_before.get("missing_authoritative_membership_count", 0)
        )
        missing_after = int(
            coverage_after.get("missing_authoritative_membership_count", 0)
        )
        repaired_instrument_count = max(missing_before - missing_after, 0)

        sync_status = str(sync_result.get("status", "failed"))
        if sync_status == "failed":
            status = "failed"
        elif missing_after == 0:
            status = "success"
        elif repaired_instrument_count > 0 or sync_status in {"success", "degraded"}:
            status = "degraded"
        else:
            status = sync_status

        return {
            "status": status,
            "requested": {
                "exchanges": exchanges,
                "taxonomy_system": taxonomy_system,
                "taxonomy_version": taxonomy_version,
                "missing_limit_per_exchange": missing_limit_per_exchange,
                "budget_mode": budget_mode,
                "allow_paid_proxy": allow_paid_proxy,
            },
            "targeted_exchanges": targeted_exchanges,
            "targeted_instrument_count": targeted_instrument_count,
            "targeted_missing_instrument_ids_by_exchange": instrument_ids_by_exchange,
            "coverage_before": coverage_before,
            "coverage_after": coverage_after,
            "repaired_instrument_count": repaired_instrument_count,
            "remaining_missing_instrument_count": missing_after,
            "sync": sync_result,
        }

    async def sync_risk_free_rate(
        self,
        *,
        data_as_of: Optional[str] = None,
        include_multi_tenor: bool = False,
        lookback_days: int = 30,
    ) -> Dict[str, Any]:
        """采集无风险利率序列（及可选多期限国债/AAA信用曲线）写入研究存储 (REQ-13 / Wave 2)。"""
        from research.risk_free_rate_sync import RiskFreeRateSyncService

        storage = self._require_research_storage()
        service = RiskFreeRateSyncService(storage)
        if include_multi_tenor:
            return await asyncio.to_thread(
                service.sync_yield_curve,
                data_as_of=data_as_of,
                include_multi_tenor=True,
                lookback_days=lookback_days,
            )
        return await asyncio.to_thread(service.sync, data_as_of=data_as_of)

    async def sync_macro_prosperity(
        self,
        *,
        data_as_of: Optional[str] = None,
        series_ids: Optional[List[str]] = None,
    ) -> Dict[str, Any]:
        """采集 8 项中国宏观景气度 PIT 序列写入 interests.db (Wave 2)。"""
        from research.macro_prosperity_sync import MacroProsperitySyncService

        storage = self._require_research_storage()
        service = MacroProsperitySyncService(storage)
        return await asyncio.to_thread(
            service.sync,
            data_as_of=data_as_of,
            series_ids=series_ids,
        )
