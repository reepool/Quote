"""Data management, gap detection/repair, trading calendar, stats, and validation routes."""

import math
import time
from datetime import date, datetime, timedelta
from fastapi import (
    APIRouter,
    BackgroundTasks,
    Depends,
    HTTPException,
    Query,
)
from fastapi.responses import JSONResponse
from typing import (
    Any,
    Dict,
    List,
    Optional,
)
from utils.date_utils import get_shanghai_time
from utils.validation import DataValidator
from ..data_query_contract import DataQueryRoute
from ..security import require_scopes
from ..schemas import (
    BatchDownloadRequest,
    DataGapFillRequest,
    DataGapResponse,
    DataQualityReportResponse,
    DataStatsResponse,
    DataValidationRequest,
    DataValidationResponse,
    DownloadProgressResponse,
    QuoteQueryRequest,
    TaskStartResponse,
    TradingCalendarQueryRequest,
    TradingCalendarResponse,
)
from .common import _run_data_task_workload, get_data_manager

router = APIRouter(route_class=DataQueryRoute)

@router.post(
    "/data/update",
    response_model=TaskStartResponse,
    tags=["Data Management"],
    dependencies=[Depends(require_scopes("write"))],
)
async def update_data(request: QuoteQueryRequest, background_tasks: BackgroundTasks):
    """数据更新"""
    try:
        # 启动后台任务
        background_tasks.add_task(
            _run_data_task_workload,
            get_data_manager().update_daily_data,
            request.exchanges,
            request.start_date
        )

        return {
            "success": True,
            "message": "data update task started",
            "data": {"task_type": "daily_update", "exchanges": request.exchanges},
            "timestamp": get_shanghai_time()
        }

    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to start data update: {str(e)}")


@router.post(
    "/data/download/historical",
    response_model=TaskStartResponse,
    tags=["Data Management"],
    dependencies=[Depends(require_scopes("write"))],
)
async def download_historical_data(request: BatchDownloadRequest, background_tasks: BackgroundTasks):
    """历史数据下载"""
    try:
        # 启动后台任务
        background_tasks.add_task(
            _run_data_task_workload,
            get_data_manager().download_all_historical_data,
            request.exchanges,
            request.start_date,
            request.end_date,
            request.precise_mode,
            request.resume,
            request.quality_threshold
        )

        return {
            "success": True,
            "message": "historical data download started",
            "data": {
                "task_type": "historical_download",
                "exchanges": request.exchanges,
                "start_date": request.start_date.isoformat() if request.start_date else None,
                "end_date": request.end_date.isoformat() if request.end_date else None,
                "precise_mode": request.precise_mode,
                "quality_threshold": request.quality_threshold,
                "batch_size": request.batch_size
            },
            "timestamp": get_shanghai_time()
        }

    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to start historical download: {str(e)}")


@router.get("/data/download/progress", response_model=DownloadProgressResponse, tags=["Data Management"])
async def get_download_progress():
    """获取下载进度"""
    try:
        progress = get_data_manager().progress

        # 计算预计剩余时间
        elapsed = progress.get_elapsed_time()
        progress_pct = progress.get_progress_percentage()
        if progress_pct > 0:
            estimated_total = elapsed.total_seconds() / (progress_pct / 100)
            remaining_seconds = estimated_total - elapsed.total_seconds()
            estimated_remaining = str(timedelta(seconds=int(remaining_seconds)))
        else:
            estimated_remaining = None

        return DownloadProgressResponse(
            batch_id=progress.batch_id,
            total_instruments=progress.total_instruments,
            processed_instruments=progress.processed_instruments,
            successful_downloads=progress.successful_downloads,
            failed_downloads=progress.failed_downloads,
            total_quotes=progress.total_quotes,
            trading_days_processed=progress.trading_days_processed,
            total_trading_days=progress.total_trading_days,
            data_gaps_detected=progress.data_gaps_detected,
            quality_issues=progress.quality_issues,
            progress_percentage=progress.get_progress_percentage(),
            success_rate=progress.get_success_rate(),
            quality_score=progress.get_data_quality_score(),
            elapsed_time=str(elapsed),
            estimated_remaining_time=estimated_remaining,
            current_exchange=progress.current_exchange,
            current_batch=progress.current_batch,
            total_batches=progress.total_batches,
            recent_errors=progress.errors[-10:]
        )

    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to get download progress: {str(e)}")


@router.get("/gaps", response_model=List[DataGapResponse], tags=["Data Gaps"])
async def get_data_gaps(
    exchange: Optional[str] = Query(None, description="交易所代码"),
    instrument_id: Optional[str] = Query(None, description="交易品种ID"),
    severity: Optional[str] = Query(None, description="严重程度过滤"),
    gap_type: Optional[str] = Query(None, description="缺口类型过滤"),
    start_date: date = Query(..., description="开始日期"),
    end_date: date = Query(..., description="结束日期")
):
    """获取数据缺口信息"""
    try:
        gaps = await get_data_manager().detect_data_gaps(
            [exchange] if exchange else None,
            start_date,
            end_date
        )

        # 应用过滤器
        if severity:
            gaps = [g for g in gaps if g.severity == severity]
        if gap_type:
            gaps = [g for g in gaps if g.gap_type == gap_type]
        if instrument_id:
            gaps = [g for g in gaps if g.instrument_id == instrument_id]

        return [
            DataGapResponse(
                instrument_id=gap.instrument_id,
                symbol=gap.symbol,
                exchange=gap.exchange,
                gap_start=gap.gap_start,
                gap_end=gap.gap_end,
                gap_days=gap.gap_days,
                gap_type=gap.gap_type,
                severity=gap.severity,
                recommendation=gap.recommendation
            )
            for gap in gaps
        ]

    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to get data gaps: {str(e)}")


@router.post(
    "/gaps/fill",
    response_model=TaskStartResponse,
    tags=["Data Gaps"],
    dependencies=[Depends(require_scopes("write"))],
)
async def fill_data_gaps(request: DataGapFillRequest, background_tasks: BackgroundTasks):
    """填补数据缺口"""
    try:
        # 启动后台任务
        background_tasks.add_task(
            _run_data_task_workload,
            get_data_manager().fill_data_gaps,
            exchange=request.exchange,
            severity_filter=request.severity_filter,
            instrument_ids=request.instrument_ids,
            gap_type_filter=request.gap_type_filter,
            max_gap_days=request.max_gap_days,
            dry_run=request.dry_run,
        )

        return {
            "success": True,
            "message": "Data gap filling task started",
            "data": {
                "task_type": "gap_filling",
                "exchange": request.exchange,
                "severity_filter": request.severity_filter,
                "instrument_ids": request.instrument_ids,
                "gap_type_filter": request.gap_type_filter,
                "max_gap_days": request.max_gap_days,
                "dry_run": request.dry_run
            },
            "timestamp": get_shanghai_time()
        }

    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to start gap filling: {str(e)}")


@router.get("/gaps/report", response_model=DataQualityReportResponse, tags=["Data Gaps"])
async def get_data_quality_report(
    batch_id: Optional[str] = Query(None, description="批次ID"),
    exchange: Optional[str] = Query(None, description="交易所代码")
):
    """获取数据质量报告"""
    try:
        # 这里应该从报告文件或数据库中读取分析报告
        # 简化实现，返回基本信息
        return DataQualityReportResponse(
            batch_id=batch_id or "latest",
            generated_at=get_shanghai_time(),
            total_instruments=0,
            total_quotes=0,
            quality_score=0.0,
            data_gaps_count=0,
            quality_issues_count=0,
            gaps_by_severity={},
            gaps_by_exchange={},
            gaps=[]
        )

    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to get data quality report: {str(e)}")


@router.get("/calendar/trading", response_model=List[TradingCalendarResponse], tags=["Calendar"])
async def get_trading_calendar(
    request: TradingCalendarQueryRequest = Depends()
):
    """获取交易日历"""
    try:
        trading_days = await get_data_manager().source_factory.get_trading_days(
            request.exchange,
            request.start_date,
            request.end_date
        )

        # 获取该日期范围的所有日期
        calendar_days = []
        current_date = request.start_date
        while current_date <= request.end_date:
            is_trading = current_date in trading_days
            if request.include_weekends or current_date.weekday() < 5 or is_trading:
                calendar_days.append(TradingCalendarResponse(
                    id=0,  # 暂时设为0
                    instrument_id="",  # 暂时设为空
                    exchange=request.exchange,
                    date=datetime.combine(current_date, datetime.min.time()),
                    is_trading_day=is_trading,
                    reason=None,
                    session_type=request.session_type,
                    source=None,
                    created_at=get_shanghai_time(),
                    updated_at=get_shanghai_time()
                ))
            current_date += timedelta(days=1)

        return calendar_days

    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to get trading calendar: {str(e)}")


@router.get("/calendar/trading/next", tags=["Calendar"])
async def get_next_trading_day(
    exchange: str = Query(..., description="交易所代码"),
    date: date = Query(..., description="参考日期")
):
    """获取下一个交易日"""
    try:
        next_trading_day = await get_data_manager().source_factory.get_next_trading_day(
            exchange, date
        )

        if not next_trading_day:
            raise HTTPException(status_code=404, detail="No next trading day found")

        return JSONResponse(content={
            "exchange": exchange,
            "reference_date": date,
            "next_trading_day": next_trading_day,
            "days_until": (next_trading_day - date).days
        })

    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to get next trading day: {str(e)}")


@router.get("/calendar/trading/previous", tags=["Calendar"])
async def get_previous_trading_day(
    exchange: str = Query(..., description="交易所代码"),
    date: date = Query(..., description="参考日期")
):
    """获取上一个交易日"""
    try:
        previous_trading_day = await get_data_manager().source_factory.get_previous_trading_day(
            exchange, date
        )

        if not previous_trading_day:
            raise HTTPException(status_code=404, detail="No previous trading day found")

        return JSONResponse(content={
            "exchange": exchange,
            "reference_date": date,
            "previous_trading_day": previous_trading_day,
            "days_since": (date - previous_trading_day).days
        })

    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to get previous trading day: {str(e)}")


@router.get("/stats", response_model=DataStatsResponse, tags=["Statistics"])
async def get_data_statistics():
    """获取数据统计信息"""
    try:
        # get_database_statistics() 返回嵌套结构 (与 /system/status 同源); 此前按扁平键读取
        # 导致全部静默落空值 (A3)，此处改为按实际嵌套路径读取。
        # fast_mode=True: 跳过 daily_quotes 的 by_trading_status/by_source group-by ——
        # 在当前 2900万+ 行规模下这两项合计耗时 ~35s 且 /stats 从不消费, 与 /system/status
        # 的既有用法一致 (data_manager.py 对 /system/status 同样传 fast_mode=True)。
        stats = await get_data_manager().db_ops.get_database_statistics(fast_mode=True)
        instruments = stats.get('instruments') or {}
        daily_quotes = stats.get('daily_quotes') or {}
        trading_calendar = stats.get('trading_calendar') or {}
        data_updates = stats.get('data_updates') or {}

        supplement = await get_data_manager().db_ops.get_stats_supplement()

        quotes_date_range: Dict[str, Any] = {}
        if supplement.get('quotes_earliest') and supplement.get('quotes_latest'):
            quotes_date_range = {
                'start': supplement['quotes_earliest'],
                'end': supplement['quotes_latest'],
            }

        trading_calendar_range: Dict[str, Any] = {}
        if supplement.get('trading_calendar_earliest') and supplement.get('trading_calendar_latest'):
            trading_calendar_range = {
                'start': supplement['trading_calendar_earliest'],
                'end': supplement['trading_calendar_latest'],
            }

        # 计算质量摘要
        quality_summary = {
            'overall_score': 1.0,
            'total_records': daily_quotes.get('total', 0),
            'quality_issues': 0,
            'completeness_rate': 1.0
        }

        # 计算缺口摘要 (当前无缺口聚合接入此端点, 保持默认值)
        gap_summary = {
            'total_gaps': 0,
            'critical_gaps': 0,
            'high_gaps': 0,
            'medium_gaps': 0,
            'low_gaps': 0
        }

        return DataStatsResponse(
            instruments_count=instruments.get('total', 0) or 0,
            quotes_count=daily_quotes.get('total', 0) or 0,
            trading_days_count=trading_calendar.get('trading_days', 0) or 0,
            quotes_date_range=quotes_date_range,
            trading_calendar_range=trading_calendar_range,
            instruments_by_exchange=instruments.get('by_exchange', {}),
            instruments_by_type=instruments.get('by_type', {}),
            instruments_by_industry=supplement.get('by_industry', {}),
            data_quality_summary=quality_summary,
            gap_summary=gap_summary,
            recent_updates=[],
            last_data_update=(data_updates.get('latest') or {}).get('created_at')
        )

    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to get statistics: {str(e)}")


def _quote_rows_from_result(raw_quotes: Any) -> List[Dict[str, Any]]:
    if raw_quotes is None:
        return []
    if isinstance(raw_quotes, list):
        return [row for row in raw_quotes if isinstance(row, dict)]
    to_dict = getattr(raw_quotes, "to_dict", None)
    if callable(to_dict):
        return [row for row in to_dict("records") if isinstance(row, dict)]
    return []


def _validate_instrument_quotes(
    instrument_id: str,
    rows: List[Dict[str, Any]],
    validation_type: str,
    strict_mode: bool,
) -> Dict[str, Any]:
    errors: List[str] = []
    warnings: List[str] = []
    check_completeness = validation_type in {"completeness", "all"}
    check_quality = validation_type in {"quality", "all"}
    check_consistency = validation_type in {"consistency", "all"}

    if not rows:
        return {
            "instrument_id": instrument_id,
            "rows_checked": 0,
            "passed": False,
            "errors": ["missing_data"],
            "warnings": [],
            "quality_score": 0.0,
        }

    valid_rows = 0
    seen_dates: set[str] = set()
    prev_close: Optional[float] = None
    ordered_rows = sorted(rows, key=lambda item: str(item.get("time") or item.get("date") or ""))

    for row in ordered_rows:
        row_ok = True
        raw_time = row.get("time") if row.get("time") is not None else row.get("date")
        date_key = str(raw_time)[:10] if raw_time is not None else ""
        if check_consistency and date_key:
            if date_key in seen_dates:
                errors.append(f"duplicate_date:{date_key}")
                row_ok = False
            seen_dates.add(date_key)

        if check_completeness:
            missing = [f for f in ("open", "high", "low", "close") if row.get(f) is None]
            if raw_time is None:
                missing.insert(0, "time")
            if missing:
                errors.append(f"missing_fields:{date_key or 'unknown'}:{','.join(missing)}")
                row_ok = False
                continue

        if check_quality or check_consistency:
            candidate = dict(row)
            candidate.setdefault("instrument_id", instrument_id)
            if "time" not in candidate and raw_time is not None:
                candidate["time"] = raw_time
            try:
                validated = DataValidator.validate_quote_data(candidate)
            except (ValueError, TypeError) as exc:
                errors.append(f"invalid_quote:{date_key or 'unknown'}:{exc}")
                row_ok = False
                continue
            if validated is None:
                errors.append(f"price_consistency:{date_key or 'unknown'}")
                row_ok = False
                continue

            if check_quality:
                volume_val = validated.get("volume")
                if volume_val is not None and volume_val < 0:
                    errors.append(f"negative_volume:{date_key or 'unknown'}")
                    row_ok = False
                close_val = float(validated["close"])
                if not math.isfinite(close_val):
                    errors.append(f"non_finite_close:{date_key or 'unknown'}")
                    row_ok = False
                elif prev_close and prev_close > 0:
                    jump = abs(close_val - prev_close) / prev_close
                    if jump > 0.5:
                        warnings.append(f"outlier_jump:{date_key or 'unknown'}:{jump:.2%}")
                prev_close = close_val

        if row_ok:
            valid_rows += 1

    base_score = valid_rows / len(ordered_rows)
    if warnings:
        base_score = max(0.0, base_score - min(0.2, 0.05 * len(warnings)))
    passed = (len(errors) == 0) and (not strict_mode or len(warnings) == 0)
    return {
        "instrument_id": instrument_id,
        "rows_checked": len(ordered_rows),
        "passed": passed,
        "errors": errors,
        "warnings": warnings,
        "quality_score": round(base_score, 4),
    }


@router.post(
    "/data/validate",
    response_model=DataValidationResponse,
    tags=["Data Validation"],
    dependencies=[Depends(require_scopes("write"))],
)
async def validate_data(request: DataValidationRequest):
    """验证行情数据完整性、质量与一致性（基于 DataValidator 实测校验）。"""
    started = time.perf_counter()
    try:
        db_ops = get_data_manager().db_ops
        exchange_val = (
            request.exchange.value
            if hasattr(request.exchange, "value")
            else request.exchange
        )
        if request.instrument_ids:
            target_ids = list(dict.fromkeys(str(i).strip() for i in request.instrument_ids if str(i).strip()))
        else:
            instruments = await db_ops.get_instruments_with_filters(
                exchange=exchange_val,
                is_active=True,
                limit=50,
            )
            target_ids = [
                str(inst["instrument_id"])
                for inst in (instruments or [])
                if isinstance(inst, dict) and inst.get("instrument_id")
            ]

        start_dt = datetime.combine(request.start_date, datetime.min.time())
        end_dt = datetime.combine(request.end_date, datetime.max.time())
        details: List[Dict[str, Any]] = []
        quality_scores: Dict[str, float] = {}
        passed_count = 0
        failed_count = 0

        for instrument_id in target_ids:
            raw_quotes = await db_ops.get_daily_quotes(
                instrument_id=instrument_id,
                start_date=start_dt,
                end_date=end_dt,
                return_format="dict",
            )
            rows = _quote_rows_from_result(raw_quotes)
            result = _validate_instrument_quotes(
                instrument_id=instrument_id,
                rows=rows,
                validation_type=request.validation_type,
                strict_mode=request.strict_mode,
            )
            details.append(result)
            quality_scores[instrument_id] = result["quality_score"]
            if result["passed"]:
                passed_count += 1
            else:
                failed_count += 1

        elapsed = round(time.perf_counter() - started, 6)
        return DataValidationResponse(
            validation_type=request.validation_type,
            total_instruments_checked=len(target_ids),
            passed_validations=passed_count,
            failed_validations=failed_count,
            validation_details=details,
            quality_scores=quality_scores,
            processing_time=elapsed,
            validation_timestamp=get_shanghai_time(),
        )

    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to validate data: {str(e)}")
