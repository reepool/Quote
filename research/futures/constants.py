"""Futures market-data constants, schema versions, and default registries."""

from __future__ import annotations

import logging

from typing import (
    Any,
    Dict,
    List,
)


logger = logging.getLogger("research.futures_market_data")

FUTURES_DIAGNOSTICS_VERSION = "futures_cycle_diagnostics.v1"


FUTURES_SYNC_VERSION = "futures_market_data_sync.v1"


FUTURES_CONTINUOUS_CONSTRUCTION_VERSION = "futures_continuous_mapping.v1"


FUTURES_TRADING_DAY_GOVERNANCE_VERSION = "futures_trading_day_governance.v1"


FUTURES_CALENDAR_QUALITY_RANK: Dict[str, int] = {
    "conflict": 0,
    "missing": 0,
    "estimated_unverified": 1,
    "estimated": 1,
    "backfilled_verified": 2,
    "manual_verified": 3,
    "official_parsed": 4,
    "official": 5,
}


DEFAULT_FUTURES_PUBLICATION_POLICY: Dict[str, Dict[str, str]] = {
    exchange: {"timezone": "Asia/Shanghai", "cutoff": "18:00"}
    for exchange in ("SHFE", "INE", "DCE", "CZCE", "GFEX")
}


FUTURES_WRITE_SEMANTIC_ROW_KEYS = (
    "new_business_date_rows",
    "source_upgrade_rows",
    "same_source_correction_rows",
    "post_cutoff_verified_unchanged_rows",
)


FUTURES_WRITE_SEMANTIC_DATE_KEYS = (
    "new_business_dates",
    "source_upgrade_dates",
    "same_source_correction_dates",
    "post_cutoff_verified_dates",
    "finalized_dates",
)


FUTURES_CATEGORY_DEFINITIONS: List[Dict[str, str]] = [
    {"category": "coal", "name": "Coal", "parent_category": "energy"},
    {"category": "ferrous", "name": "Ferrous Metals", "parent_category": "commodity"},
    {"category": "nonferrous", "name": "Nonferrous Metals", "parent_category": "commodity"},
    {"category": "precious_metal", "name": "Precious Metals", "parent_category": "commodity"},
    {"category": "energy", "name": "Energy", "parent_category": "commodity"},
    {"category": "chemical", "name": "Chemicals", "parent_category": "commodity"},
    {"category": "agriculture", "name": "Agriculture", "parent_category": "commodity"},
    {"category": "rubber", "name": "Rubber", "parent_category": "commodity"},
    {"category": "new_energy_material", "name": "New Energy Materials", "parent_category": "commodity"},
    {"category": "building_material", "name": "Building Materials", "parent_category": "commodity"},
    {"category": "pulp_paper", "name": "Pulp And Paper", "parent_category": "commodity"},
    {"category": "commodity", "name": "Other Commodity", "parent_category": ""},
]


DEFAULT_P0_FUTURES_INSTRUMENTS: List[Dict[str, str]] = [
    {"instrument_id": "CNF.ZC.CZCE", "symbol": "ZC", "name": "CZCE Thermal Coal", "exchange": "CZCE", "category": "coal", "unit": "CNY/ton"},
    {"instrument_id": "CNF.JM.DCE", "symbol": "JM", "name": "DCE Coking Coal", "exchange": "DCE", "category": "coal", "unit": "CNY/ton"},
    {"instrument_id": "CNF.J.DCE", "symbol": "J", "name": "DCE Coke", "exchange": "DCE", "category": "coal", "unit": "CNY/ton"},
    {"instrument_id": "CNF.I.DCE", "symbol": "I", "name": "DCE Iron Ore", "exchange": "DCE", "category": "ferrous", "unit": "CNY/ton"},
    {"instrument_id": "CNF.RB.SHFE", "symbol": "RB", "name": "SHFE Rebar", "exchange": "SHFE", "category": "ferrous", "unit": "CNY/ton"},
    {"instrument_id": "CNF.HC.SHFE", "symbol": "HC", "name": "SHFE Hot Rolled Coil", "exchange": "SHFE", "category": "ferrous", "unit": "CNY/ton"},
    {"instrument_id": "CNF.SS.SHFE", "symbol": "SS", "name": "SHFE Stainless Steel", "exchange": "SHFE", "category": "ferrous", "unit": "CNY/ton"},
    {"instrument_id": "CNF.SF.CZCE", "symbol": "SF", "name": "CZCE Ferrosilicon", "exchange": "CZCE", "category": "ferrous", "unit": "CNY/ton"},
    {"instrument_id": "CNF.SM.CZCE", "symbol": "SM", "name": "CZCE Silicomanganese", "exchange": "CZCE", "category": "ferrous", "unit": "CNY/ton"},
    {"instrument_id": "CNF.CU.SHFE", "symbol": "CU", "name": "SHFE Copper", "exchange": "SHFE", "category": "nonferrous", "unit": "CNY/ton"},
    {"instrument_id": "CNF.AL.SHFE", "symbol": "AL", "name": "SHFE Aluminum", "exchange": "SHFE", "category": "nonferrous", "unit": "CNY/ton"},
    {"instrument_id": "CNF.AO.SHFE", "symbol": "AO", "name": "SHFE Alumina", "exchange": "SHFE", "category": "nonferrous", "unit": "CNY/ton"},
    {"instrument_id": "CNF.ZN.SHFE", "symbol": "ZN", "name": "SHFE Zinc", "exchange": "SHFE", "category": "nonferrous", "unit": "CNY/ton"},
    {"instrument_id": "CNF.PB.SHFE", "symbol": "PB", "name": "SHFE Lead", "exchange": "SHFE", "category": "nonferrous", "unit": "CNY/ton"},
    {"instrument_id": "CNF.NI.SHFE", "symbol": "NI", "name": "SHFE Nickel", "exchange": "SHFE", "category": "nonferrous", "unit": "CNY/ton"},
    {"instrument_id": "CNF.SN.SHFE", "symbol": "SN", "name": "SHFE Tin", "exchange": "SHFE", "category": "nonferrous", "unit": "CNY/ton"},
    {"instrument_id": "CNF.AU.SHFE", "symbol": "AU", "name": "SHFE Gold", "exchange": "SHFE", "category": "precious_metal", "unit": "CNY/gram"},
    {"instrument_id": "CNF.AG.SHFE", "symbol": "AG", "name": "SHFE Silver", "exchange": "SHFE", "category": "precious_metal", "unit": "CNY/kg"},
    {"instrument_id": "CNF.SC.INE", "symbol": "SC", "name": "INE Crude Oil", "exchange": "INE", "category": "energy", "unit": "CNY/barrel"},
    {"instrument_id": "CNF.FU.SHFE", "symbol": "FU", "name": "SHFE Fuel Oil", "exchange": "SHFE", "category": "energy", "unit": "CNY/ton"},
    {"instrument_id": "CNF.LU.INE", "symbol": "LU", "name": "INE Low Sulfur Fuel Oil", "exchange": "INE", "category": "energy", "unit": "CNY/ton"},
    {"instrument_id": "CNF.BU.SHFE", "symbol": "BU", "name": "SHFE Bitumen", "exchange": "SHFE", "category": "energy", "unit": "CNY/ton"},
    {"instrument_id": "CNF.PG.DCE", "symbol": "PG", "name": "DCE LPG", "exchange": "DCE", "category": "energy", "unit": "CNY/ton"},
    {"instrument_id": "CNF.TA.CZCE", "symbol": "TA", "name": "CZCE PTA", "exchange": "CZCE", "category": "chemical", "unit": "CNY/ton"},
    {"instrument_id": "CNF.PX.CZCE", "symbol": "PX", "name": "CZCE Paraxylene", "exchange": "CZCE", "category": "chemical", "unit": "CNY/ton"},
    {"instrument_id": "CNF.EG.DCE", "symbol": "EG", "name": "DCE Ethylene Glycol", "exchange": "DCE", "category": "chemical", "unit": "CNY/ton"},
    {"instrument_id": "CNF.MA.CZCE", "symbol": "MA", "name": "CZCE Methanol", "exchange": "CZCE", "category": "chemical", "unit": "CNY/ton"},
    {"instrument_id": "CNF.V.DCE", "symbol": "V", "name": "DCE PVC", "exchange": "DCE", "category": "chemical", "unit": "CNY/ton"},
    {"instrument_id": "CNF.L.DCE", "symbol": "L", "name": "DCE LLDPE", "exchange": "DCE", "category": "chemical", "unit": "CNY/ton"},
    {"instrument_id": "CNF.PP.DCE", "symbol": "PP", "name": "DCE Polypropylene", "exchange": "DCE", "category": "chemical", "unit": "CNY/ton"},
    {"instrument_id": "CNF.EB.DCE", "symbol": "EB", "name": "DCE Styrene", "exchange": "DCE", "category": "chemical", "unit": "CNY/ton"},
    {"instrument_id": "CNF.SA.CZCE", "symbol": "SA", "name": "CZCE Soda Ash", "exchange": "CZCE", "category": "chemical", "unit": "CNY/ton"},
    {"instrument_id": "CNF.SH.CZCE", "symbol": "SH", "name": "CZCE Caustic Soda", "exchange": "CZCE", "category": "chemical", "unit": "CNY/ton"},
    {"instrument_id": "CNF.UR.CZCE", "symbol": "UR", "name": "CZCE Urea", "exchange": "CZCE", "category": "chemical", "unit": "CNY/ton"},
    {"instrument_id": "CNF.RU.SHFE", "symbol": "RU", "name": "SHFE Natural Rubber", "exchange": "SHFE", "category": "rubber", "unit": "CNY/ton"},
    {"instrument_id": "CNF.NR.INE", "symbol": "NR", "name": "INE TSR 20 Rubber", "exchange": "INE", "category": "rubber", "unit": "CNY/ton"},
    {"instrument_id": "CNF.BR.SHFE", "symbol": "BR", "name": "SHFE Butadiene Rubber", "exchange": "SHFE", "category": "rubber", "unit": "CNY/ton"},
    {"instrument_id": "CNF.LC.GFEX", "symbol": "LC", "name": "GFEX Lithium Carbonate", "exchange": "GFEX", "category": "new_energy_material", "unit": "CNY/ton"},
    {"instrument_id": "CNF.SI.GFEX", "symbol": "SI", "name": "GFEX Industrial Silicon", "exchange": "GFEX", "category": "new_energy_material", "unit": "CNY/ton"},
    {"instrument_id": "CNF.PS.GFEX", "symbol": "PS", "name": "GFEX Polysilicon", "exchange": "GFEX", "category": "new_energy_material", "unit": "CNY/ton"},
    {"instrument_id": "CNF.FG.CZCE", "symbol": "FG", "name": "CZCE Glass", "exchange": "CZCE", "category": "building_material", "unit": "CNY/ton"},
    {"instrument_id": "CNF.SP.SHFE", "symbol": "SP", "name": "SHFE Pulp", "exchange": "SHFE", "category": "pulp_paper", "unit": "CNY/ton"},
]


EXTRA_DISCOVERY_KNOWN_PRODUCTS: Dict[str, Dict[str, Dict[str, Any]]] = {
    "GFEX": {
        "PT": {
            "name": "GFEX Platinum",
            "category": "precious_metal",
            "currency": "CNY",
            "unit": "CNY/gram",
        },
        "PD": {
            "name": "GFEX Palladium",
            "category": "precious_metal",
            "currency": "CNY",
            "unit": "CNY/gram",
        },
    }
}
