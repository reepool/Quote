"""Data management, gap detection/repair, trading calendar, stats, and validation routes."""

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
from ..data_query_contract import DataQueryRoute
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

@router.post("/data/update", response_model=TaskStartResponse, tags=["Data Management"])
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


@router.post("/data/download/historical", response_model=TaskStartResponse, tags=["Data Management"])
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


@router.post("/gaps/fill", response_model=TaskStartResponse, tags=["Data Gaps"])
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


@router.post("/data/validate", response_model=DataValidationResponse, tags=["Data Validation"])
async def validate_data(request: DataValidationRequest):
    """验证数据质量"""
    try:
        # 这里应该实现数据验证逻辑
        # 简化实现，返回基本结果
        return DataValidationResponse(
            validation_type=request.validation_type,
            total_instruments_checked=0,
            passed_validations=0,
            failed_validations=0,
            validation_details=[],
            quality_scores={},
            processing_time=0.0,
            validation_timestamp=get_shanghai_time()
        )

    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to validate data: {str(e)}")
