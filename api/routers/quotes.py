"""Daily quote, coverage, latest quote, and incremental change API routes."""

import io
import pandas as pd
from data_manager import DataManager
from datetime import date, datetime, timedelta
from fastapi import (
    APIRouter,
    Depends,
    HTTPException,
    Query,
)
from fastapi.responses import JSONResponse, StreamingResponse
from research.quote_read_semantics import (
    batch_identity_kind,
    eod_timing,
    preserve_raw_quote_fields,
    project_quote_frame,
    quote_units,
)
from typing import List, Optional
from utils.code_utils import convert_to_database_format
from utils.date_utils import get_shanghai_time
from ..data_query_contract import DataQueryRoute
from ..schemas import (
    ChangeLogPageResponse,
    ChangeWatermarkResponse,
    DailyCoverageItem,
    DailyCoverageResponse,
    DailyQuoteResponse,
    DailyQuotesEnvelopeResponse,
    QuoteQueryRequest,
)
from .common import (
    _ca_read_service,
    _normalize_optional_query,
    _query_default,
    get_data_manager,
)

router = APIRouter(route_class=DataQueryRoute)

@router.get(
    "/changes/latest",
    response_model=ChangeWatermarkResponse,
    tags=["Changes"],
)
async def get_latest_change_watermark(
    domain: Optional[str] = Query(None, description="变更域, 如 quotes / adjustment_factor"),
    dataset: Optional[str] = Query(None, description="具体数据集"),
):
    """查询最新本地变更水位。"""
    try:
        domain = _normalize_optional_query(domain)
        dataset = _normalize_optional_query(dataset)
        payload = await get_data_manager().db_ops.get_change_watermark(
            domain=domain,
            dataset=dataset,
        )
        return ChangeWatermarkResponse(**payload)
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to get latest watermark: {str(e)}")


@router.get(
    "/changes",
    response_model=ChangeLogPageResponse,
    tags=["Changes"],
)
async def get_data_changes(
    since_sequence: int = Query(0, description="起始水位, 返回 sequence_id > since_sequence", ge=0),
    domain: Optional[str] = Query(None, description="变更域过滤"),
    dataset: Optional[str] = Query(None, description="数据集过滤"),
    instrument_id: Optional[str] = Query(None, description="证券/合约 ID 过滤"),
    series_id: Optional[str] = Query(None, description="序列 ID 过滤"),
    start_date: Optional[datetime] = Query(None, description="观测日起始"),
    end_date: Optional[datetime] = Query(None, description="观测日结束"),
    limit: Optional[int] = Query(None, description="返回数量限制; 省略时使用 change_watermark.default_limit", ge=1),
):
    """按水位查询本地已观测变更记录。"""
    try:
        since_sequence = _normalize_optional_query(since_sequence, 0)
        domain = _normalize_optional_query(domain)
        dataset = _normalize_optional_query(dataset)
        instrument_id = _normalize_optional_query(instrument_id)
        series_id = _normalize_optional_query(series_id)
        start_date = _normalize_optional_query(start_date)
        end_date = _normalize_optional_query(end_date)
        limit = _normalize_optional_query(limit)
        payload = await get_data_manager().db_ops.get_data_changes(
            since_sequence=since_sequence,
            domain=domain,
            dataset=dataset,
            instrument_id=instrument_id,
            series_id=series_id,
            start_date=start_date,
            end_date=end_date,
            limit=limit,
        )
        return ChangeLogPageResponse(**payload)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to get changes: {str(e)}")


@router.get(
    "/quotes/daily/changes",
    response_model=ChangeLogPageResponse,
    tags=["Changes", "Quotes"],
)
async def get_daily_quote_changes(
    since_sequence: int = Query(0, description="起始水位, 返回 sequence_id > since_sequence", ge=0),
    instrument_id: Optional[str] = Query(None, description="证券 ID 过滤"),
    start_date: Optional[datetime] = Query(None, description="交易日起始"),
    end_date: Optional[datetime] = Query(None, description="交易日结束"),
    limit: Optional[int] = Query(None, description="返回数量限制; 省略时使用 change_watermark.default_limit", ge=1),
):
    """查询日行情行的增量变更键; 完整行情仍通过 /quotes/daily 补拉。"""
    return await get_data_changes(
        since_sequence=since_sequence,
        domain="quotes",
        dataset="daily_quotes",
        instrument_id=instrument_id,
        series_id=None,
        start_date=start_date,
        end_date=end_date,
        limit=limit,
    )


@router.get(
    "/quotes/daily",
    tags=["Quotes"],
    responses={
        200: {
            "model": DailyQuotesEnvelopeResponse,
            "description": "日线行情外层结构; data 中每行字段见 DailyQuoteResponse",
        }
    },
)
async def get_daily_quotes(
    request: QuoteQueryRequest = Depends(),
    adjust: str = Query("qfq", description="复权类型: qfq=前复权, hfq=后复权, none=不复权"),
    include_delisted: bool = Query(
        False,
        description="是否允许取回已退市证券的历史行情 (REQ-01.1); 默认 false 保持既有行为。"
        "按 instrument_id 精确查询本就不受 active 状态限制。",
    ),
    exclude_reference_price_adjustments: bool = Query(
        False,
        description=(
            "是否排除交易所非对称重整/特殊事项除权参考价调整（按 1.0 处理），"
            "用于量化回测还原原股东真实持仓收益率；默认 false 对齐外部行情软件。"
            "注意：该参数仅调整复权价格序列；return_basis='source_reference' 表示沿用行情数据源提供的"
            "参考涨跌幅（具体基准因数据源而异，不保证与交易所除权参考价一致），pre_close/change 会随复权倍率缩放"
            "（原始值见 raw_pre_close/raw_change），回测持仓收益请基于复权后的 close 序列计算。"
        ),
    ),
):
    """获取日线行情数据

    复权语义 (REQ-04):
    - adjust=qfq: 前复权（默认）, 以查询区间最后一条行情为基准的前复权; 后复权价 = 原始价 × cumulative_factor(t),
      前复权价 = 原始价 × cumulative_factor(t) / cumulative_factor(latest)。
    - adjust=hfq: 后复权, 以上市日为基准。
    - adjust=none: 不复权, 返回原始价格 (factor=1.0, adjustment_type='none')。

    字段与单位 (REQ-04):
    - tradestatus: 1=正常交易, 0=停牌。
    - pre_close / change: 除权日 pre_close 通常为数据源参考前收，复权时会随复权倍率缩放，原始值见 raw_pre_close / raw_change。
    - pct_change / pct_change_pct / pct_change_ratio: 沿用行情数据源提供的参考涨跌幅 (return_basis='source_reference')，
      具体基准因数据源而异，不保证与交易所除权参考价一致；即使开启 exclude_reference_price_adjustments=true，
      回测计算原股东真实收益仍须基于复权后的 close 序列。
    - volume 单位为股, amount 为成交额 (人民币元); time 字段为 Asia/Shanghai 时区。

    分页 (REQ-11.1):
    - 显式传入 limit 时按稳定顺序 (time 升序) 返回 offset 之后至多 limit 行, 并在 pagination 中给出 total_available。
    - 不传 limit (默认) 时返回全量, 行为与既有一致。
    - start_date / end_date 双端包含。

    退市证券 (REQ-01.1):
    - include_delisted=true 时不因证券已退市而排除; 默认 false 保持既有行为。
    """
    try:
        # 归一化 include_delisted: 直接以函数方式调用(单测)时 FastAPI 默认值不会被解析,
        # 此处将 Query 默认对象回落为其 bool 默认, 保证既有调用路径与响应序列化不受影响。
        if not isinstance(include_delisted, bool):
            include_delisted = getattr(include_delisted, "default", False)
            if not isinstance(include_delisted, bool):
                include_delisted = False
        if not isinstance(exclude_reference_price_adjustments, bool):
            exclude_reference_price_adjustments = getattr(
                exclude_reference_price_adjustments, "default", False
            )
            if not isinstance(exclude_reference_price_adjustments, bool):
                exclude_reference_price_adjustments = False

        adjust = _query_default(adjust, "qfq")
        adjust_type = (adjust or "qfq").lower().strip()
        if adjust_type not in {"qfq", "hfq", "none", "forward", "backward"}:
            raise HTTPException(status_code=422, detail={
                "error_code": "invalid_query_parameter", "message": "adjust must be qfq, hfq or none",
                "field": "adjust", "hint": "Use qfq, hfq, none, forward or backward",
            })
        # 参数验证
        if not (request.instrument_id or request.symbol):
            raise HTTPException(status_code=400, detail="Either instrument_id or symbol must be provided")

        # 获取品种信息；symbol 查询先解析为单个品种，避免同代码股票/指数混读
        instrument_info = None
        query_instrument_id = None
        query_symbol = None
        if request.instrument_id:
            query_instrument_id = convert_to_database_format(request.instrument_id)
            instrument_info = await get_data_manager().db_ops.get_instrument_by_id(query_instrument_id)
        elif request.symbol:
            instrument_info = await get_data_manager().db_ops.get_instrument_by_symbol(request.symbol)
            if instrument_info:
                query_instrument_id = instrument_info['instrument_id']
            else:
                query_symbol = request.symbol

        if not instrument_info:
            raise HTTPException(status_code=404, detail="Instrument information not found")

        # 获取数据
        data_return_format = request.return_format
        if request.return_format == 'csv':
            data_return_format = 'pandas'

        data = await get_data_manager().get_quotes(
            instrument_id=query_instrument_id,
            symbol=query_symbol,
            start_date=request.start_date,
            end_date=request.end_date,
            include_quality=True,
            return_format=data_return_format
        )

        if data is None or (hasattr(data, 'empty') and data.empty):
            raise HTTPException(status_code=404, detail="No quote data found")

        data = preserve_raw_quote_fields(data)

        # 应用过滤器
        try:
            filtered_data = await get_data_manager()._apply_quote_filters(data, request.__dict__)
        except ValueError as exc:
            raise HTTPException(status_code=503, detail={
                "error_code": "quote_filter_data_unavailable", "message": str(exc),
                "field": None, "hint": "Required quote filter inputs are unavailable",
            }) from exc

        # ---- 动态复权计算 ----
        adjust_type = (adjust or "qfq").lower().strip()
        actual_instrument_id = instrument_info['instrument_id']
        instrument_type = instrument_info.get('type', 'stock')

        # 仅股票类型品种需要复权；指数/ETF/期货不存在除权概念，直接返回原始数据
        needs_adjust = (
            adjust_type in ("qfq", "hfq", "forward", "backward")
            and instrument_type.lower() == 'stock'
        )

        factor_metadata = {
            "requested_dataset": "none",
            "actual_dataset": "none",
            "series_version": None,
            "fallback_used": False,
            "availability_error": None,
            "coverage_status": None,
        }
        if needs_adjust:
            # 从缓存或 DB 加载复权因子
            if isinstance(get_data_manager(), DataManager) and hasattr(type(get_data_manager()), "corporate_action_read_service") and "get_cached_adjustment_factor_bundle" not in getattr(get_data_manager(), "__dict__", {}):
                factor_bundle = await _ca_read_service().get_cached_adjustment_factor_bundle(actual_instrument_id)
            elif hasattr(get_data_manager(), "get_cached_adjustment_factor_bundle"):
                factor_bundle = await get_data_manager().get_cached_adjustment_factor_bundle(actual_instrument_id)
            else:
                factor_bundle = {
                    "factors": await get_data_manager().get_cached_adjustment_factors(
                        actual_instrument_id
                    ),
                    "requested_dataset": "legacy",
                    "actual_dataset": "legacy",
                    "series_version": None,
                    "fallback_used": False,
                    "availability_error": None,
                }
            factors = factor_bundle["factors"]
            factor_metadata = {
                key: factor_bundle.get(key)
                for key in (
                    "requested_dataset", "actual_dataset", "series_version",
                    "fallback_used", "availability_error", "activation",
                )
            }
            factor_metadata["coverage_status"] = (
                (factor_bundle.get("instrument_status") or {}).get("coverage_status")
            )
            if exclude_reference_price_adjustments:
                factor_metadata["exclude_reference_price_adjustments"] = True
            if factor_metadata.get("availability_error"):
                raise HTTPException(
                    status_code=409,
                    detail=factor_metadata["availability_error"],
                )

            if factors:
                from utils.adjustment import AdjustmentEngine

                if isinstance(filtered_data, pd.DataFrame):
                    records = filtered_data.to_dict('records')
                else:
                    records = list(filtered_data) if not isinstance(filtered_data, list) else filtered_data

                adjusted_records = AdjustmentEngine.apply_adjustment(
                    records,
                    factors,
                    adjust_type,
                    price_fields=("open", "high", "low", "close", "pre_close", "change"),
                    exclude_reference_price_adjustments=exclude_reference_price_adjustments,
                )

                if isinstance(filtered_data, pd.DataFrame):
                    filtered_data = pd.DataFrame(adjusted_records)
                else:
                    filtered_data = adjusted_records
            else:
                # 无复权因子（如新股未收录除权事件）：返回原始数据并标记
                adj_label = "forward" if adjust_type in ("qfq", "forward") else "backward"
                if isinstance(filtered_data, pd.DataFrame):
                    filtered_data = filtered_data.copy()
                    filtered_data['adjustment_type'] = adj_label
                    filtered_data['factor'] = 1.0
                else:
                    for record in (filtered_data if isinstance(filtered_data, list) else []):
                        if isinstance(record, dict):
                            record['adjustment_type'] = adj_label
                            record['factor'] = 1.0
        else:
            # adjust=none 或 指数/ETF/期货：返回原始数据
            if isinstance(filtered_data, pd.DataFrame):
                filtered_data = filtered_data.copy()
                filtered_data['adjustment_type'] = 'none'
                filtered_data['factor'] = 1.0
            elif isinstance(filtered_data, list):
                for record in filtered_data:
                    if isinstance(record, dict):
                        record['adjustment_type'] = 'none'
                        record['factor'] = 1.0

        filtered_data = project_quote_frame(filtered_data, instrument_info)
        units = quote_units(filtered_data["currency"].iloc[0] if not filtered_data.empty else instrument_info.get("currency"))

        # 生成统计信息
        stats = await get_data_manager()._generate_quote_statistics(filtered_data)

        # 生成质量摘要
        quality_summary = None
        if request.include_quality:
            quality_scores = []
            if isinstance(filtered_data, pd.DataFrame):
                if not filtered_data.empty and 'quality_score' in filtered_data.columns:
                    quality_scores = filtered_data['quality_score'].dropna().tolist()
            elif isinstance(filtered_data, list):
                quality_scores = [
                    q.get('quality_score')
                    for q in filtered_data
                    if isinstance(q, dict) and q.get('quality_score') is not None
                ]

            if quality_scores:
                quality_summary = {
                    'average_quality': sum(quality_scores) / len(quality_scores),
                    'min_quality': min(quality_scores),
                    'max_quality': max(quality_scores),
                    'records_below_threshold': len([q for q in quality_scores if q < 0.7])
                }

        # ---- 分页 (REQ-11.1) ----
        # 仅当调用方显式传入 limit 时才切片; limit=None (默认) 保持全量返回, 行为与既有一致。
        # 切片前固定 time 升序以保证跨请求分页稳定。
        total_available = len(filtered_data) if isinstance(filtered_data, (list, pd.DataFrame)) else 0
        page_offset = request.offset or 0
        if request.limit is not None:
            if isinstance(filtered_data, pd.DataFrame):
                if 'time' in filtered_data.columns:
                    filtered_data = filtered_data.sort_values(
                        'time', kind='mergesort'
                    ).reset_index(drop=True)
                filtered_data = filtered_data.iloc[page_offset:page_offset + request.limit]
            elif isinstance(filtered_data, list):
                if filtered_data and isinstance(filtered_data[0], dict) and 'time' in filtered_data[0]:
                    filtered_data = sorted(
                        filtered_data, key=lambda r: (r.get('time') is None, r.get('time'))
                    )
                filtered_data = filtered_data[page_offset:page_offset + request.limit]
        pagination_meta = {
            "limit": request.limit,
            "offset": page_offset,
            "total_available": total_available,
            "returned_records": (
                len(filtered_data) if isinstance(filtered_data, (list, pd.DataFrame)) else 0
            ),
        }
        instrument_delisted = bool(instrument_info.get('delisted_date'))

        def _serialize_value(value):
            import math
            try:
                import numpy as np
            except Exception:
                np = None

            if isinstance(value, (datetime, date)):
                return value.isoformat()
            if isinstance(value, float):
                return value if math.isfinite(value) else None
            if np is not None:
                if isinstance(value, (np.integer,)):
                    return int(value)
                if isinstance(value, (np.floating,)):
                    float_value = float(value)
                    return float_value if math.isfinite(float_value) else None
                if isinstance(value, (np.bool_,)):
                    return bool(value)
            if isinstance(value, dict):
                return {k: _serialize_value(v) for k, v in value.items()}
            if isinstance(value, list):
                return [_serialize_value(v) for v in value]
            return value

        def _serialize_records(records):
            return _serialize_value(records)

        serialized_filters = _serialize_value(
            {k: v for k, v in request.__dict__.items() if v is not None}
        )
        serialized_stats = _serialize_value(stats)

        if not request.include_quality:
            hidden = [key for key in ("quality_score", "missing_fields", "missing_reason", "is_complete") if key in filtered_data]
            filtered_data = filtered_data.drop(columns=hidden)
            units = {key: unit for key, unit in units.items() if key not in hidden}

        # 根据格式返回数据
        if request.return_format == 'pandas':
            data_records = _serialize_records(filtered_data.to_dict('records'))
            response_payload = {
                "instrument_id": instrument_info['instrument_id'],
                "symbol": instrument_info['symbol'],
                "name": instrument_info['name'],
                "exchange": instrument_info['exchange'],
                "data": data_records,
                "total_records": len(filtered_data),
                "start_date": request.start_date.isoformat() if request.start_date else None,
                "end_date": request.end_date.isoformat() if request.end_date else None,
                "format": request.return_format,
                "adjust": adjust_type,
                "filters": serialized_filters,
                "stats": serialized_stats,
                "quality_summary": quality_summary,
                "pagination": pagination_meta,
                "include_delisted": include_delisted,
                "instrument_delisted": instrument_delisted,
                "factor_metadata": factor_metadata,
                "units": units,
            }
            return JSONResponse(content=_serialize_value(response_payload))

        elif request.return_format == 'json':
            if isinstance(filtered_data, list):
                data_records = _serialize_records(filtered_data)
            else:
                data_records = _serialize_records(filtered_data.to_dict('records'))
            response_payload = {
                "instrument_id": instrument_info['instrument_id'],
                "symbol": instrument_info['symbol'],
                "name": instrument_info['name'],
                "exchange": instrument_info['exchange'],
                "data": data_records,
                "total_records": len(filtered_data) if isinstance(filtered_data, list) else len(filtered_data),
                "start_date": request.start_date.isoformat() if request.start_date else None,
                "end_date": request.end_date.isoformat() if request.end_date else None,
                "format": request.return_format,
                "adjust": adjust_type,
                "filters": serialized_filters,
                "stats": serialized_stats,
                "quality_summary": quality_summary,
                "pagination": pagination_meta,
                "include_delisted": include_delisted,
                "instrument_delisted": instrument_delisted,
                "factor_metadata": factor_metadata,
                "units": units,
            }
            return JSONResponse(content=_serialize_value(response_payload))

        elif request.return_format == 'csv':
            if not isinstance(filtered_data, pd.DataFrame):
                filtered_data = pd.DataFrame(filtered_data)
            output = io.StringIO()
            filtered_data.to_csv(output, index=False)
            output.seek(0)
            return StreamingResponse(
                io.StringIO(output.getvalue()),
                media_type="text/csv",
                headers={"Content-Disposition": f"attachment; filename=quotes_{request.instrument_id or request.symbol}.csv"}
            )

    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to get daily quotes: {str(e)}")


@router.get("/quotes/coverage", response_model=DailyCoverageResponse, tags=["Quotes"])
async def get_quotes_coverage(
    date: Optional[date] = Query(None, description="单个交易日 (与 start_date/end_date 二选一)"),
    start_date: Optional[date] = Query(None, description="区间起 (含)"),
    end_date: Optional[date] = Query(None, description="区间止 (含)"),
    exchange: Optional[str] = Query(None, description="交易所过滤 (可选)"),
    instrument_type: str = Query("stock", description="品种类型, 默认 stock"),
):
    """行情覆盖率: 当日上市证券数 vs 库内有行情证券数 (REQ-01.3)

    用于量化幸存者偏差残余。传单个 `date` 返回一行; 或传 `start_date`/`end_date`
    返回区间内每日 (区间上限 366 天)。
    """
    try:
        from datetime import timedelta
        if date is None and start_date is None:
            raise HTTPException(
                status_code=400,
                detail="Provide either 'date' or 'start_date'/'end_date'",
            )

        if date is not None:
            dates = [date]
        else:
            rng_end = end_date or start_date
            if rng_end < start_date:
                raise HTTPException(status_code=400, detail="end_date must be >= start_date")
            span = (rng_end - start_date).days
            if span > 366:
                raise HTTPException(status_code=400, detail="date range too large (max 366 days)")
            dates = [start_date + timedelta(days=i) for i in range(span + 1)]

        items = []
        for d in dates:
            cov = await get_data_manager().db_ops.get_daily_coverage(
                d, exchange=exchange, instrument_type=instrument_type
            )
            items.append(DailyCoverageItem(**cov))

        return DailyCoverageResponse(total=len(items), items=items)
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to get quotes coverage: {str(e)}")


@router.get("/quotes/latest", response_model=List[DailyQuoteResponse], response_model_exclude_unset=True, tags=["Quotes"])
async def get_latest_quotes(
    instrument_ids: List[str] = Query(..., description="交易品种ID列表"),
    include_quality: bool = Query(True, description="是否包含质量信息")
):
    """非实时，最新已入库日线收盘价。as_of是日线日期，computed_at是响应装配时间。"""
    include_quality = _query_default(include_quality, True)
    if not instrument_ids:
        raise HTTPException(status_code=400, detail="At least one instrument_id must be provided")
    latest_quotes = []
    for instrument_id in instrument_ids:
        db_id = convert_to_database_format(instrument_id)
        end_date = get_shanghai_time()
        data = await get_data_manager().get_quotes(
            instrument_id=db_id, start_date=end_date - timedelta(days=5),
            end_date=end_date, include_quality=True, return_format="pandas",
        )
        db_ops = getattr(get_data_manager(), "db_ops", None)
        if (data is None or data.empty) and callable(getattr(db_ops, "get_daily_data", None)):
            data = await db_ops.get_daily_data(instrument_id=db_id, end_date=end_date, limit=1)
        if data is None or data.empty:
            continue
        times = pd.to_datetime(data["time"], errors="coerce")
        if not times.notna().any():
            raise HTTPException(status_code=503, detail="Stored quote date is unavailable")
        row = data.loc[times.idxmax()].to_dict()
        instrument = {}
        if callable(getattr(db_ops, "get_instrument_by_id", None)):
            instrument = await db_ops.get_instrument_by_id(db_id) or {}
        instrument.setdefault("instrument_id", db_id)
        instrument.setdefault("symbol", row.get("symbol") or db_id.split(".")[0])
        instrument.setdefault("exchange", {"SH": "SSE", "SZ": "SZSE", "BJ": "BSE", "HK": "HKEX"}.get(db_id.rsplit(".", 1)[-1]))
        normalized = preserve_raw_quote_fields([row])
        normalized["adjustment_type"] = "none"
        normalized["factor"] = 1.0
        projected = project_quote_frame(normalized, instrument).to_dict("records")[0]
        projected["symbol"] = row.get("symbol") or instrument["symbol"]
        projected["batch_id_kind"] = batch_identity_kind(row)
        projected["units"] = quote_units(projected["currency"])
        projected.update(await eod_timing(row, instrument, db_ops))
        for key in ("created_at", "updated_at", "turnover", "pre_close", "change", "raw_pre_close", "raw_change", "pct_change", "pct_change_pct", "pct_change_ratio"):
            if key in projected and not isinstance(projected[key], (dict, list)) and pd.isna(projected[key]):
                projected[key] = None
        if not include_quality:
            for key in ("quality_score", "missing_fields", "missing_reason", "is_complete"):
                projected.pop(key, None)
                projected["units"].pop(key, None)
        latest_quotes.append(DailyQuoteResponse(**projected))
    return latest_quotes
