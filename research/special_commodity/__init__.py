"""Special commodity market-data domain subpackage."""

from __future__ import annotations

from .calendar_governance import SpecialCommodityCalendarGovernanceService
from .common import (
    NDRC_POLICY_DISCOVERY_VERSION,
    SPECIAL_COMMODITY_SYNC_VERSION,
    logger,
)
from .governance_common import (
    AssociationPublicPriceGovernanceAdapter,
    CompilerPublicPriceGovernanceAdapter,
    EiaCommodityGovernanceAdapter,
    FredCommodityGovernanceAdapter,
    OfficialPublicIndicatorGovernanceAdapter,
    PublicWebCommodityGovernanceAdapter,
    SourceObservedDateGovernanceAdapter,
    WorldBankCommodityGovernanceAdapter,
)
from .governance_pipeline import SpecialCommodityGovernancePipeline
from .governance_source_chain import (
    ConfiguredSourceChainGovernanceAdapter,
    SourceChainMasterState,
    apply_source_chain_master_profile,
)
from .governance_specialized import (
    CommodityAdapterRegistry,
    ForeignFuturesCommodityGovernanceAdapter,
    NbsProductionMaterialsGovernanceAdapter,
)
from .models import (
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
from .policies import (
    ConfiguredPolicyEventProvider,
    SpecialCommodityPolicyEventService,
)
from .policy_discovery import (
    CommodityDocumentDiscoveryRegistry,
    NdrcPolicyDiscoveryAdapter,
    SpecialCommodityPolicyDiscoveryService,
)
from .price_sync import SpecialCommodityPriceSyncService
from .providers_akshare_spot import (
    AkshareCommoditySpotProvider,
    ShanghaiShippingExchangeCbcfiProvider,
)
from .providers_bspi import (
    CctdaBspiPortPriceProvider,
    CqcoalBspiPortPriceProvider,
    parse_bspi_period_and_value,
)
from .providers_cctda_inventory import CctdaTtciPortInventoryProvider
from .providers_foreign_futures import AkshareForeignFuturesProvider
from .providers_global import (
    ConfiguredSourceChainProvider,
    EiaCommodityProvider,
    FredCommodityProvider,
    WorldBankCommodityProvider,
)
from .providers_nbs_common import (
    NbsOfficialAccessChallengeError,
    NbsOfficialSearchBlockedError,
    NbsOfficialSearchRejectedError,
    NbsOfficialSearchTransientError,
)
from .providers_nbs_industrial import NbsMonthlyIndustrialOutputProvider
from .providers_nbs_materials import NbsProductionMaterialsProvider
from .read_service import SpecialCommodityReadService
from .repository import SpecialCommodityStorageManager
from .series_catalog import (
    AkShare100PpiSeriesCandidateAdapter,
    CommoditySeriesCandidateRegistry,
    ConfiguredSeriesCandidateAdapter,
    SpecialCommoditySeriesCatalogService,
)
from .universe import (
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
    "apply_source_chain_master_profile",
    "logger",
    "parse_bspi_period_and_value",
]
