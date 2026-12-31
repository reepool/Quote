"""Thin compatibility re-export facade for ``research.special_commodity``.

All domain implementation lives in ``research/special_commodity/``. This module
preserves legacy import paths and monkeypatch targets (``request_get``,
``request_post``, ``request_with_akshare_proxy``, ``get_shanghai_time``,
``_request_with_retry``, ``_request_json_with_retry``,
``_request_nbs_official_page``, ``importlib``, ``time``, ``logger``).
"""

from __future__ import annotations

import importlib
import time

from utils.config_manager import ResearchConfig
from utils.date_utils import get_shanghai_time
from utils.http_transport import request_get, request_post, tls_config_from_source_config
from utils.logging_manager import ds_logger
from utils.proxy_patch_runtime import ProxyResponseRejectedError, request_with_akshare_proxy

from research.special_commodity.calendar_governance import (
    SpecialCommodityCalendarGovernanceService,
)
from research.special_commodity.common import (
    NDRC_POLICY_DISCOVERY_VERSION,
    SPECIAL_COMMODITY_SYNC_VERSION,
    _SECRET_QUERY_IN_TEXT,
    _SECRET_QUERY_KEYS,
    _URL_IN_TEXT,
    _actual_contract_series_blockers,
    _build_observation,
    _call_with_progress_logging,
    _coerce_bool,
    _hash_payload,
    _html_to_text,
    _json_default,
    _json_dumps,
    _normalize_list,
    _observation_quality_diagnostics,
    _parse_date,
    _redact_exception_text,
    _redact_url,
    _request_json_with_retry,
    _request_post_with_retry,
    _request_with_retry,
    _row_to_dict,
    _source_document_semantic_hash,
    _special_cfg,
    logger,
)
from research.special_commodity.governance_common import (
    AssociationPublicPriceGovernanceAdapter,
    CompilerPublicPriceGovernanceAdapter,
    EiaCommodityGovernanceAdapter,
    FredCommodityGovernanceAdapter,
    OfficialPublicIndicatorGovernanceAdapter,
    PublicWebCommodityGovernanceAdapter,
    SourceObservedDateGovernanceAdapter,
    WorldBankCommodityGovernanceAdapter,
    _blocked_master_governance_record,
    _is_governed_empty_provider_window,
    _master_governance_record,
    _normalized_source_unit,
    _reused_master_governance_record,
    _source_freshness_warnings,
    _source_unit_matches,
)
from research.special_commodity.governance_pipeline import (
    SpecialCommodityGovernancePipeline,
)
from research.special_commodity.governance_source_chain import (
    ConfiguredSourceChainGovernanceAdapter,
    SourceChainMasterState,
    _FALLBACK_MASTER_QUALITY_FLAG,
    _PRIMARY_MASTER_QUALITY_FLAG,
    _REQUEST_CLASS_MASTER_REASONS,
    _blockers_affecting_series,
    _chain_blocked_master_record,
    _copy_source_chain_master_state,
    _finalize_unresolved_chain_series,
    _is_request_class_master_blocker,
    _master_request_error_summary,
    _provider_blocked_series_ids,
    _stamp_master_blocker,
    _success_master_record,
    apply_source_chain_master_profile,
)
from research.special_commodity.governance_specialized import (
    CommodityAdapterRegistry,
    ForeignFuturesCommodityGovernanceAdapter,
    NbsProductionMaterialsGovernanceAdapter,
)
from research.special_commodity.models import (
    CommodityDateGovernanceResult,
    CommodityDocumentDiscoveryAdapter,
    CommodityGovernanceAdapter,
    CommodityInstrument,
    CommodityMasterGovernanceResult,
    CommodityObservation,
    CommodityPolicyEvent,
    CommodityPriceProvider,
    CommodityProviderResult,
    CommoditySeries,
    CommoditySeriesCandidateAdapter,
)
from research.special_commodity.policies import (
    ConfiguredPolicyEventProvider,
    SpecialCommodityPolicyEventService,
)
from research.special_commodity.policy_discovery import (
    CommodityDocumentDiscoveryRegistry,
    NdrcPolicyDiscoveryAdapter,
    SpecialCommodityPolicyDiscoveryService,
)
from research.special_commodity.price_sync import SpecialCommodityPriceSyncService
from research.special_commodity.providers_akshare_spot import (
    AkshareCommoditySpotProvider,
    ShanghaiShippingExchangeCbcfiProvider,
    _100PPI_HEADER_NAMES,
    _100ppi_row_name,
    _filter_unmapped_100ppi_rows,
    _patched_100ppi_symbol_map,
)
from research.special_commodity.providers_bspi import (
    CctdaBspiPortPriceProvider,
    CqcoalBspiPortPriceProvider,
    _BSPI_BODY_VALUE,
    _BSPI_PERIOD,
    _BSPI_TITLE_VALUE,
    _BspiMetricNotReportedError,
    _CctdaBspiMetricNotReportedError,
    _ISOLATED_COMPARISON_REASONS,
    _annotate_source_diagnostics,
    _bspi_overlap_conflict_warnings,
    _bspi_plain_text,
    _is_isolated_comparison_diagnostic,
    _research_role,
    parse_bspi_period_and_value,
)
from research.special_commodity.providers_cctda_inventory import (
    CctdaTtciPortInventoryProvider,
    _CctdaInventoryAmbiguousError,
    _CctdaInventoryNotReportedError,
)
from research.special_commodity.providers_foreign_futures import (
    AkshareForeignFuturesProvider,
)
from research.special_commodity.providers_global import (
    ConfiguredSourceChainProvider,
    EiaCommodityProvider,
    FredCommodityProvider,
    WorldBankCommodityProvider,
)
from research.special_commodity.providers_nbs_common import (
    NbsOfficialAccessChallengeError,
    NbsOfficialSearchBlockedError,
    NbsOfficialSearchRejectedError,
    NbsOfficialSearchTransientError,
    _looks_like_nbs_access_challenge,
    _nbs_search_ip_blocked,
    _query_nbs_official_search,
    _request_nbs_official_page,
)
from research.special_commodity.providers_nbs_industrial import (
    NbsMonthlyIndustrialOutputProvider,
)
from research.special_commodity.providers_nbs_materials import (
    NbsProductionMaterialsProvider,
)
from research.special_commodity.read_service import SpecialCommodityReadService
from research.special_commodity.repository import SpecialCommodityStorageManager
from research.special_commodity.series_catalog import (
    AkShare100PpiSeriesCandidateAdapter,
    CommoditySeriesCandidateRegistry,
    ConfiguredSeriesCandidateAdapter,
    SpecialCommoditySeriesCatalogService,
)
from research.special_commodity.universe import (
    CommodityUniverseSelector,
    SpecialCommodityMasterDataService,
)

__all__ = [
    "AkShare100PpiSeriesCandidateAdapter",
    "AkshareCommoditySpotProvider",
    "AkshareForeignFuturesProvider",
    "AssociationPublicPriceGovernanceAdapter",
    "CctdaBspiPortPriceProvider",
    "CctdaTtciPortInventoryProvider",
    "CommodityAdapterRegistry",
    "CommodityDateGovernanceResult",
    "CommodityDocumentDiscoveryAdapter",
    "CommodityDocumentDiscoveryRegistry",
    "CommodityGovernanceAdapter",
    "CommodityInstrument",
    "CommodityMasterGovernanceResult",
    "CommodityObservation",
    "CommodityPolicyEvent",
    "CommodityPriceProvider",
    "CommodityProviderResult",
    "CommoditySeries",
    "CommoditySeriesCandidateAdapter",
    "CommoditySeriesCandidateRegistry",
    "CommodityUniverseSelector",
    "CompilerPublicPriceGovernanceAdapter",
    "ConfiguredPolicyEventProvider",
    "ConfiguredSeriesCandidateAdapter",
    "ConfiguredSourceChainGovernanceAdapter",
    "ConfiguredSourceChainProvider",
    "CqcoalBspiPortPriceProvider",
    "EiaCommodityGovernanceAdapter",
    "EiaCommodityProvider",
    "ForeignFuturesCommodityGovernanceAdapter",
    "FredCommodityGovernanceAdapter",
    "FredCommodityProvider",
    "NDRC_POLICY_DISCOVERY_VERSION",
    "NbsMonthlyIndustrialOutputProvider",
    "NbsOfficialAccessChallengeError",
    "NbsOfficialSearchBlockedError",
    "NbsOfficialSearchRejectedError",
    "NbsOfficialSearchTransientError",
    "NbsProductionMaterialsGovernanceAdapter",
    "NbsProductionMaterialsProvider",
    "NdrcPolicyDiscoveryAdapter",
    "OfficialPublicIndicatorGovernanceAdapter",
    "PublicWebCommodityGovernanceAdapter",
    "SPECIAL_COMMODITY_SYNC_VERSION",
    "ShanghaiShippingExchangeCbcfiProvider",
    "SourceChainMasterState",
    "SourceObservedDateGovernanceAdapter",
    "SpecialCommodityCalendarGovernanceService",
    "SpecialCommodityGovernancePipeline",
    "SpecialCommodityMasterDataService",
    "SpecialCommodityPolicyDiscoveryService",
    "SpecialCommodityPolicyEventService",
    "SpecialCommodityPriceSyncService",
    "SpecialCommodityReadService",
    "SpecialCommoditySeriesCatalogService",
    "SpecialCommodityStorageManager",
    "WorldBankCommodityGovernanceAdapter",
    "WorldBankCommodityProvider",
    "_100PPI_HEADER_NAMES",
    "_100ppi_row_name",
    "_BSPI_BODY_VALUE",
    "_BSPI_PERIOD",
    "_BSPI_TITLE_VALUE",
    "_BspiMetricNotReportedError",
    "_CctdaBspiMetricNotReportedError",
    "_CctdaInventoryAmbiguousError",
    "_CctdaInventoryNotReportedError",
    "_FALLBACK_MASTER_QUALITY_FLAG",
    "_ISOLATED_COMPARISON_REASONS",
    "_PRIMARY_MASTER_QUALITY_FLAG",
    "_REQUEST_CLASS_MASTER_REASONS",
    "_SECRET_QUERY_IN_TEXT",
    "_SECRET_QUERY_KEYS",
    "_URL_IN_TEXT",
    "_actual_contract_series_blockers",
    "_annotate_source_diagnostics",
    "_blocked_master_governance_record",
    "_blockers_affecting_series",
    "_bspi_overlap_conflict_warnings",
    "_bspi_plain_text",
    "_build_observation",
    "_call_with_progress_logging",
    "_chain_blocked_master_record",
    "_coerce_bool",
    "_copy_source_chain_master_state",
    "_filter_unmapped_100ppi_rows",
    "_finalize_unresolved_chain_series",
    "_hash_payload",
    "_html_to_text",
    "_is_governed_empty_provider_window",
    "_is_isolated_comparison_diagnostic",
    "_is_request_class_master_blocker",
    "_json_default",
    "_json_dumps",
    "_looks_like_nbs_access_challenge",
    "_master_governance_record",
    "_master_request_error_summary",
    "_nbs_search_ip_blocked",
    "_normalize_list",
    "_normalized_source_unit",
    "_observation_quality_diagnostics",
    "_parse_date",
    "_patched_100ppi_symbol_map",
    "_provider_blocked_series_ids",
    "_query_nbs_official_search",
    "_redact_exception_text",
    "_redact_url",
    "_request_json_with_retry",
    "_request_nbs_official_page",
    "_request_post_with_retry",
    "_request_with_retry",
    "_research_role",
    "_reused_master_governance_record",
    "_row_to_dict",
    "_source_document_semantic_hash",
    "_source_freshness_warnings",
    "_source_unit_matches",
    "_special_cfg",
    "_stamp_master_blocker",
    "_success_master_record",
    "apply_source_chain_master_profile",
    "logger",
    "parse_bspi_period_and_value",
]
