"""Backtest point-in-time data API routes delegated to BacktestQueryService."""

from __future__ import annotations

from datetime import date
from typing import Optional

from fastapi import APIRouter, HTTPException, Query

from ..data_query_contract import DataQueryRoute
from .common import get_backtest_query_service

router = APIRouter(route_class=DataQueryRoute)


@router.get("/backtest-data/capabilities", tags=["Backtest Data"])
async def get_backtest_data_capabilities(
    market: Optional[str] = Query(None),
    start_date: Optional[date] = Query(None),
    end_date: Optional[date] = Query(None),
    strict_pit: bool = Query(True),
):
    """Return catalog route decisions and scoped local readiness."""
    try:
        return get_backtest_query_service().get_capabilities(
            market=market,
            start_date=start_date,
            end_date=end_date,
            strict_pit=strict_pit,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"Failed to read backtest capabilities: {exc}")


@router.get("/indices/{instrument_id}/constituents", tags=["Backtest Data"])
async def get_backtest_index_constituents(
    instrument_id: str,
    as_of_date: date = Query(...),
    known_at: Optional[str] = Query(None),
    strict: bool = Query(True),
    limit: int = Query(1000, ge=1, le=5000),
    offset: int = Query(0, ge=0),
):
    try:
        return get_backtest_query_service().list_index_constituents(
            instrument_id,
            as_of_date=as_of_date,
            known_at=known_at,
            strict=strict,
            limit=limit,
            offset=offset,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"Failed to read index constituents: {exc}")


@router.get("/instruments/{instrument_id}/market-state", tags=["Backtest Data"])
async def get_backtest_market_state(
    instrument_id: str,
    effective_date: date = Query(...),
    known_at: str = Query(...),
    strict: bool = Query(True),
):
    try:
        return get_backtest_query_service().resolve_security_state(
            instrument_id,
            effective_date=effective_date,
            known_at=known_at,
            strict=strict,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"Failed to read market state: {exc}")


@router.get("/instruments/{instrument_id}/price-limits", tags=["Backtest Data"])
async def get_backtest_price_limits(
    instrument_id: str,
    trade_date: date = Query(...),
    known_at: str = Query(...),
    strict: bool = Query(True),
):
    try:
        return get_backtest_query_service().resolve_price_limit(
            instrument_id,
            trade_date=trade_date,
            known_at=known_at,
            strict=strict,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"Failed to read price limits: {exc}")


@router.get("/research/company/{instrument_id}/financial-facts/as-of", tags=["Backtest Data"])
async def get_financial_facts_as_of(
    instrument_id: str,
    known_at: str = Query(...),
    report_period: Optional[date] = Query(None),
    fact_name: Optional[str] = Query(None),
    period_semantic: Optional[str] = Query(None),
    strict: bool = Query(True),
    availability_policy: str = Query("strict"),
    limit: int = Query(1000, ge=1, le=5000),
    offset: int = Query(0, ge=0),
):
    try:
        return get_backtest_query_service().resolve_financial_facts(
            instrument_id,
            known_at=known_at,
            report_period=report_period,
            fact_name=fact_name,
            period_semantic=period_semantic,
            strict=strict,
            availability_policy=availability_policy,
            limit=limit,
            offset=offset,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"Failed to read financial facts: {exc}")


@router.get("/corporate-actions/canonical", tags=["Backtest Data"])
async def list_canonical_corporate_actions(
    instrument_id: Optional[str] = Query(None),
    start_date: Optional[date] = Query(None),
    end_date: Optional[date] = Query(None),
    action_type: Optional[str] = Query(None),
    ready_only: bool = Query(False),
    known_at: Optional[str] = Query(None),
    limit: int = Query(100, ge=1, le=5000),
    offset: int = Query(0, ge=0),
    cursor: Optional[str] = Query(None),
):
    try:
        return get_backtest_query_service().list_canonical_corporate_actions(
            instrument_id=instrument_id,
            start_date=start_date,
            end_date=end_date,
            action_type=action_type,
            ready_only=ready_only,
            known_at=known_at,
            limit=limit,
            offset=offset,
            cursor=cursor,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    except Exception as exc:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to read canonical corporate actions: {exc}",
        )
