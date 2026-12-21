from types import SimpleNamespace
from unittest.mock import create_autospec

import pandas as pd
import pytest

from scripts import akshare_smoke
from utils.dependency_upgrade import DEPENDENCY_UPGRADE_SPECS, upgrade_one_package


def _top10_frame():
    return pd.DataFrame([
        {
            "编号": rank,
            "股东名称": f"fixture-holder-{rank}",
            "持股数量": 1000,
            "持股比例": 1.0,
            "股本性质": "流通股",
            "截至日期": "2026-09-30",
        }
        for rank in range(1, 11)
    ])


def _case(symbol="600519"):
    return next(
        case for case in akshare_smoke.build_cases()
        if case[0] == f"shareholder_top10_provider_{symbol}"
    )


@pytest.mark.parametrize("symbol", ["600519", "000001"])
def test_shareholder_smoke_uses_installed_signature_and_production_parser(monkeypatch, symbol):
    import akshare

    upstream = create_autospec(akshare.stock_main_stock_holder, return_value=_top10_frame())
    monkeypatch.setattr(akshare_smoke, "_load_akshare", lambda: SimpleNamespace(stock_main_stock_holder=upstream))
    result = akshare_smoke.run_cases([_case(symbol)])[0]
    assert result["ok"] is True
    assert result["rows"] == 10
    upstream.assert_called_once_with(symbol=symbol)


def test_upgrade_rolls_back_when_shareholder_contract_is_broken(monkeypatch):
    current = {}
    installs, pins = [], []

    def compatible(*, symbol):
        return _top10_frame()

    def incompatible(*, renamed_argument):
        raise AssertionError("signature binding must fail before invocation")

    def install(version, reinstall):
        installs.append((version, reinstall))
        current["function"] = compatible if reinstall else incompatible
        return 0

    monkeypatch.setattr(akshare_smoke, "_load_akshare", lambda: SimpleNamespace(stock_main_stock_holder=current["function"]))

    def smoke():
        results = akshare_smoke.run_cases([_case()])
        failed = sum(not row["ok"] for row in results)
        return {"status": "failed" if failed else "success", "failed": failed, "cases": results}

    assert DEPENDENCY_UPGRADE_SPECS["akshare"].smoke_script == "scripts/akshare_smoke.py"
    result = upgrade_one_package(
        name="akshare", distribution="akshare", previous_version="previous",
        target_version="candidate", install=install, run_smoke=smoke,
        pin=lambda version: pins.append(version),
    )
    assert result["outcome"] == "failed"
    assert result["stage"] == "smoke"
    assert "TypeError" in result["smoke"]["cases"][0]["error"]
    assert result["rollback_smoke"]["status"] == "success"
    assert installs == [("candidate", False), ("previous", True)]
    assert pins == []


@pytest.mark.parametrize("symbol", ["600519", "000001"])
def test_shareholder_smoke_rejects_empty_top_holder_data(monkeypatch, symbol):
    monkeypatch.setattr(
        akshare_smoke, "_load_akshare",
        lambda: SimpleNamespace(stock_main_stock_holder=lambda *, symbol: pd.DataFrame()),
    )
    result = akshare_smoke.run_cases([_case(symbol)])[0]
    assert result["ok"] is False
    assert "report date is missing" in result["error"]


def test_upgrade_smoke_covers_both_production_shareholder_markets():
    names = {name for name, _call, _assertions in akshare_smoke.build_cases()}
    assert {
        "shareholder_top10_provider_600519",
        "shareholder_top10_provider_000001",
    } <= names
