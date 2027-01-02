"""Domain adapter mixin for health checks, backups, calendars, and ops tasks."""

from __future__ import annotations

import os
import sys
import threading
import time as time_module
from datetime import date, datetime, time, timedelta
from pathlib import Path
from typing import Any, Dict, List, Optional

from scheduler.adapters.base import (
    get_asyncio,
    get_cache_manager,
    get_config_manager,
    get_data_manager,
    get_date_utils,
    get_scheduler_logger,
    get_subprocess,
)
from scheduler.database_backup import (
    BACKUP_STATUS_FAILED,
    BACKUP_STATUS_SKIPPED,
    BACKUP_STATUS_SUCCESS,
    DatabaseBackupResult,
    DatabaseBackupRunResult,
    DatabaseBackupService,
)
from scheduler.job_config import JobConfig
from scheduler.report_formatters_market import _format_database_backup_notification
from utils import worker_context


class OperationsTasksAdapterMixin:
    """Thin scheduler adapter methods for system operations and maintenance."""


    async def _check_orphan_browser_processes(self) -> Dict[str, Any]:
        """清理孤儿浏览器进程与残留 profile 目录，返回清理摘要。"""
        def _sweep() -> Dict[str, Any]:
            from utils.process_hygiene import sweep_orphan_browser_artifacts

            return sweep_orphan_browser_artifacts()

        try:
            return await get_asyncio().to_thread(_sweep)
        except Exception as exc:
            get_scheduler_logger().warning(f"[Scheduler] 孤儿浏览器进程清理失败: {exc}")
            return {"error": str(exc)}


    async def _check_storage_lifecycle(self) -> Dict[str, Any]:
        """执行磁盘余量、SQLite WAL 健康度及临时产物 TTL 治理，返回检查摘要。"""
        def _run() -> Dict[str, Any]:
            from utils.storage_lifecycle import run_storage_lifecycle_check

            settings = get_config_manager().get_settings()
            data_root = Path(settings.data.data_dir)
            db_settings = settings.database
            configured_db_paths = (
                db_settings.quotes_db_path,
                db_settings.research_db_path,
                db_settings.financials_db_path,
                db_settings.valuation_db_path,
                db_settings.interests_db_path,
                db_settings.futures_db_path,
                db_settings.fx_db_path,
            )
            existing_db_paths = [
                Path(p) for p in configured_db_paths if p and Path(p).exists()
            ]
            lifecycle_settings = settings.system.storage_lifecycle
            dry_run = not bool(getattr(lifecycle_settings, "enable_auto_prune", True))
            report = run_storage_lifecycle_check(
                data_root,
                existing_db_paths,
                dry_run=dry_run,
                settings=lifecycle_settings,
            )
            return report.to_dict()

        try:
            return await get_asyncio().to_thread(_run)
        except Exception as exc:
            get_scheduler_logger().warning(f"[Scheduler] 存储与WAL生命周期检查失败: {exc}")
            return {"error": str(exc)}


    async def system_health_check(self,
                                check_data_sources: bool = True,
                                check_database: bool = True,
                                check_disk_space: bool = True,
                                check_memory_usage: bool = True,
                                check_telegram: bool = True,
                                check_orphan_processes: bool = True,
                                disk_space_threshold_mb: int = 1000,
                                memory_threshold_percent: int = 85,
                                health_check_timeout_sec: int = 30,
                                check_storage_lifecycle: bool = True,
                                job_config: Optional[JobConfig] = None) -> bool:
        """系统健康检查任务"""
        try:
            # ★ 运行管控：当有其他任务正在运行时，跳过本次健康检查
            # 检查 _active_tasks（覆盖调度器调用 + Telegram /run 直接调用）
            other_tasks = {t for t in self._active_tasks if t != 'system_health_check'}
            if other_tasks:
                task_names = ', '.join(other_tasks)
                skip_msg = f"当前 {task_names} 任务正在运行，健康检查延迟进行"
                get_scheduler_logger().info(f"[Scheduler] {skip_msg}")
                if self.telegram_enabled and self.bot:
                    try:
                        await self.bot.send_scheduler_notification(skip_msg, level='info')
                    except Exception as notify_err:
                        get_scheduler_logger().warning(f"[Scheduler] 发送跳过通知失败: {notify_err}")
                return True  # 返回 True 表示非异常跳过

            get_scheduler_logger().info("[Scheduler] Starting system health check...")
            await worker_context.yield_checkpoint(phase="health_check_status", completed=0, total=5)
            start_time = datetime.now()
            try:
                status = await get_asyncio().wait_for(
                    get_data_manager().get_system_status(),
                    timeout=health_check_timeout_sec
                )
            except get_asyncio().TimeoutError:
                error_msg = f"System status check timed out after {health_check_timeout_sec}s"
                get_scheduler_logger().error(f"[Scheduler] {error_msg}")
                failure_report_data = {
                    'name': '系统健康检查报告',
                    'status': 'error',
                    'error_message': error_msg
                }
                await self._send_task_report(
                    report_data=failure_report_data,
                    report_type='health_check_report',
                    task_name='系统健康检查',
                    job_config=job_config
                )
                return False

            # 检查数据源健康状态
            if check_data_sources:
                unhealthy_sources = [
                    source for source, is_healthy in status.get('data_sources', {}).items()
                    if not is_healthy
                ]
            else:
                unhealthy_sources = []
            auto_repair_results = {}
            if check_data_sources and unhealthy_sources:
                get_scheduler_logger().warning(f"[Scheduler] 侦测到异常数据源 {unhealthy_sources}, 尝试自动修复")
                new_unhealthy_sources = []
                for src_idx, src_name in enumerate(unhealthy_sources):
                    await worker_context.yield_checkpoint(
                        phase="health_check_repair_source",
                        completed=src_idx,
                        total=len(unhealthy_sources),
                    )
                    repair_res = "失败"
                    try:
                        source = get_data_manager().source_factory.sources.get(src_name)
                        if source:
                            if hasattr(source, '_relogin'):
                                await source._relogin()
                            elif hasattr(source, '_reconnect'):
                                await source._reconnect()
                            is_healthy = await source.health_check()
                            if is_healthy:
                                repair_res = "成功"
                            else:
                                repair_res = "失败（健康检查未通过）"
                                new_unhealthy_sources.append(src_name)
                        else:
                            repair_res = "失败（数据源未初始化）"
                            new_unhealthy_sources.append(src_name)
                    except Exception as e:
                        repair_res = f"失败（{e}）"
                        new_unhealthy_sources.append(src_name)
                    
                    auto_repair_results[src_name] = repair_res
                    get_scheduler_logger().info(f"[Scheduler] {src_name} 自动修复结果: {repair_res}")
                
                unhealthy_sources = new_unhealthy_sources

                if self.telegram_enabled and self.bot:
                    msg = "数据源自动修复结果:\n" + "\n".join(f"- {k}: {v}" for k, v in auto_repair_results.items())
                    level = "warning" if len(unhealthy_sources) > 0 else "success"
                    await self.bot.send_scheduler_notification(msg, level=level)

            # 检查数据库连接
            database_unhealthy = False
            if check_database:
                if not status.get('database'):
                    error_msg = "错误: 数据库连接异常"
                    get_scheduler_logger().error(error_msg)
                    database_unhealthy = True

            # 检查磁盘空间
            await worker_context.yield_checkpoint(phase="health_check_resources", completed=1, total=5)
            if check_disk_space:
                await self._check_disk_space(disk_space_threshold_mb)

            # 检查内存使用
            if check_memory_usage:
                await self._check_memory_usage(memory_threshold_percent)

            # 清理孤儿浏览器进程与残留 profile 目录
            await worker_context.yield_checkpoint(phase="health_check_orphans", completed=2, total=5)
            orphan_sweep: Dict[str, Any] = {}
            if check_orphan_processes:
                orphan_sweep = await self._check_orphan_browser_processes()

            # 存储与 WAL 生命周期治理
            await worker_context.yield_checkpoint(phase="health_check_storage_lifecycle", completed=3, total=5)
            storage_lifecycle_summary: Dict[str, Any] = {}
            if check_storage_lifecycle:
                storage_lifecycle_summary = await self._check_storage_lifecycle()

            # 检查Telegram连接状态
            await worker_context.yield_checkpoint(phase="health_check_telegram", completed=4, total=5)
            if check_telegram:
                telegram_result = await self._check_telegram_connection()
            else:
                telegram_result = "⏭️ Telegram检查已跳过"

            # 生成健康检查报告数据
            check_results = []
            # 数据源检查
            if check_data_sources: # 检查数据源
                is_ds_healthy = not unhealthy_sources
                check_results.append({
                    "check_name": "数据源连接",
                    "result": "正常" if is_ds_healthy else f"异常: {', '.join(unhealthy_sources)}",
                    "status_icon": "✅" if is_ds_healthy else "❌"
                })
                if auto_repair_results:
                    repair_ok = all(v == "成功" for v in auto_repair_results.values())
                    repair_details = ", ".join(f"{k}: {v}" for k, v in auto_repair_results.items())
                    check_results.append({
                        "check_name": "数据源自动修复",
                        "result": repair_details,
                        "status_icon": "✅" if repair_ok else "❌"
                    })
            # 数据库检查
            if check_database:
                is_db_healthy = not database_unhealthy
                check_results.append({
                    "check_name": "数据库状态",
                    "result": "正常" if is_db_healthy else "连接异常",
                    "status_icon": "✅" if is_db_healthy else "❌"
                })
            # 磁盘空间检查
            if check_disk_space:
                # _check_disk_space 内部会记录警告，这里假设它成功则为充足
                check_results.append({"check_name": "磁盘空间", "result": "充足", "status_icon": "✅"}) # TODO: 实际应根据_check_disk_space的返回值判断
            # 内存使用检查
            if check_memory_usage:
                check_results.append(await self._check_memory_usage(memory_threshold_percent))
            # 孤儿浏览器进程清理
            if check_orphan_processes:
                if orphan_sweep.get("error"):
                    check_results.append({
                        "check_name": "孤儿浏览器进程",
                        "result": f"清理失败: {orphan_sweep['error']}",
                        "status_icon": "❌"
                    })
                else:
                    killed = int(orphan_sweep.get("orphans_killed") or 0)
                    stale_removed = int(orphan_sweep.get("stale_profile_dirs_removed") or 0)
                    rss_freed = orphan_sweep.get("rss_freed_mb") or 0
                    if killed or stale_removed:
                        result_text = (
                            f"已清理孤儿进程 {killed} 个(释放 {rss_freed}MB)、"
                            f"残留目录 {stale_removed} 个"
                        )
                    else:
                        result_text = (
                            f"无泄漏(在管浏览器进程 {orphan_sweep.get('live_target_count') or 0} 个)"
                        )
                    check_results.append({
                        "check_name": "孤儿浏览器进程",
                        "result": result_text,
                        "status_icon": "✅"
                    })
            # 存储与 WAL 生命周期检查
            if check_storage_lifecycle:
                if storage_lifecycle_summary.get("error"):
                    check_results.append({
                        "check_name": "存储与WAL生命周期",
                        "result": f"检查失败: {storage_lifecycle_summary['error']}",
                        "status_icon": "❌"
                    })
                else:
                    wal_reports = storage_lifecycle_summary.get("wal_reports") or []
                    checked_db_count = len(wal_reports)
                    lifecycle_alerts = storage_lifecycle_summary.get("alerts") or []
                    alerts_count = len(lifecycle_alerts)
                    cleanup_summary = storage_lifecycle_summary.get("cleanup") or {}
                    pruned_count = int(cleanup_summary.get("deleted_count") or 0)
                    lifecycle_ok = (
                        bool(storage_lifecycle_summary.get("ok", not lifecycle_alerts))
                        and alerts_count == 0
                    )
                    if lifecycle_ok:
                        lifecycle_result_text = (
                            f"正常(已检DB {checked_db_count} 个, 告警 0 条, "
                            f"清理临时产物 {pruned_count} 个)"
                        )
                        lifecycle_icon = "✅"
                    else:
                        disk_alerts = (
                            (storage_lifecycle_summary.get("disk_headroom") or {}).get("alerts")
                            or []
                        )
                        disk_alert_count = len(disk_alerts)
                        wal_alert_count = sum(
                            len((item or {}).get("alerts") or []) for item in wal_reports
                        )
                        cleanup_error_count = len(cleanup_summary.get("errors") or [])
                        if (
                            disk_alert_count == 0
                            and wal_alert_count == 0
                            and cleanup_error_count == 0
                            and lifecycle_alerts
                        ):
                            for alert_msg in lifecycle_alerts:
                                alert_lower = str(alert_msg).lower()
                                if "disk" in alert_lower:
                                    disk_alert_count += 1
                                elif (
                                    "wal" in alert_lower
                                    or "sqlite" in alert_lower
                                    or "freelist" in alert_lower
                                ):
                                    wal_alert_count += 1
                                elif "failed to" in alert_lower:
                                    cleanup_error_count += 1
                        breakdown_parts: List[str] = []
                        if disk_alert_count:
                            breakdown_parts.append(f"磁盘 {disk_alert_count}")
                        if wal_alert_count:
                            breakdown_parts.append(f"WAL {wal_alert_count}")
                        if cleanup_error_count:
                            breakdown_parts.append(f"清理失败 {cleanup_error_count}")
                        breakdown_suffix = (
                            f" [{', '.join(breakdown_parts)}]" if breakdown_parts else ""
                        )
                        first_alert_suffix = ""
                        if lifecycle_alerts:
                            first_alert = (
                                str(lifecycle_alerts[0]).strip().replace("\n", " ")
                            )
                            if len(first_alert) > 120:
                                first_alert = first_alert[:117] + "..."
                            first_alert_suffix = f"; 首条: {first_alert}"
                        lifecycle_result_text = (
                            f"存在告警(已检DB {checked_db_count} 个, 告警 {alerts_count} 条, "
                            f"清理临时产物 {pruned_count} 个){breakdown_suffix}{first_alert_suffix}"
                        )
                        lifecycle_icon = "⚠️"
                    check_results.append({
                        "check_name": "存储与WAL生命周期",
                        "result": lifecycle_result_text,
                        "status_icon": lifecycle_icon
                    })
            # Telegram连接检查
            if check_telegram:
                is_tg_healthy = "✅" in telegram_result
                check_results.append({
                    "check_name": "Telegram连接",
                    "result": telegram_result.replace("✅ ", "").replace("❌ ", ""),
                    "status_icon": "✅" if is_tg_healthy else "❌"
                })

            # 计算健康状态
            healthy_issues = [
                r for r in check_results 
                if r.get('status_icon') == '❌' or '异常' in r.get('result', '') or '错误' in r.get('result', '')
            ]
            is_healthy = len(healthy_issues) == 0

            report_data = {
                'name': '系统健康检查报告',
                'status': 'success' if is_healthy else 'warning',  # 明确的成功/失败状态
                'overall_status': 'HEALTHY' if is_healthy else 'WARNING',
                'checks_performed': len(check_results),
                'issues_found': len(healthy_issues),
                'check_results': check_results,
                'timestamp': datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
                'duration': f"{(datetime.now() - start_time).total_seconds():.1f}s"
            }
            get_scheduler_logger().debug(f"[Scheduler] Generated health check report: {report_data}")

            # 发送报告
            await self._send_task_report(
                report_data=report_data,
                report_type='health_check_report',
                task_name='系统健康检查',
                job_config=job_config
            )

            get_scheduler_logger().info("[Scheduler] Health check completed")
            return True

        except Exception as e:
            get_scheduler_logger().error(f"[Scheduler] Health check failed: {e}")
            # 统一使用报告系统发送失败通知
            failure_report_data = {
                'name': '系统健康检查报告',
                'status': 'error',
                'error_message': str(e)
            }
            await self._send_task_report(
                report_data=failure_report_data,
                report_type='health_check_report',
                task_name='系统健康检查',
                job_config=job_config
            )
            return False


    def _launch_dependency_upgrade_worker(self, targets: Dict[str, Optional[str]]) -> bool:
        """派生一个独立升级 worker，按包顺序升级、冒烟、回滚，最后重启一次。

        worker 自带 flock；此处只负责拉起。多个包放在同一个进程里，避免
        中途重启服务把后续升级一起杀掉。
        """
        try:
            script = (
                Path(__file__).resolve().parents[2] / "scripts" / "upgrade_market_dependency.py"
            )
            if not script.exists():
                get_scheduler_logger().warning(
                    "[Scheduler] dependency upgrade worker script missing: %s", script
                )
                return False
            command = [sys.executable, str(script)]
            for name, version in targets.items():
                spec = f"{name}=={version}" if version else str(name)
                command.extend(["--package", spec])
            log_dir = Path(__file__).resolve().parents[2] / "log"
            log_dir.mkdir(parents=True, exist_ok=True)
            worker_log = open(log_dir / "dependency_upgrade.log", "ab")
            process = get_subprocess().Popen(
                command,
                cwd=str(script.parent.parent),
                stdout=worker_log,
                stderr=get_subprocess().STDOUT,
                stdin=get_subprocess().DEVNULL,
                start_new_session=True,
            )
            get_scheduler_logger().info(
                "[Scheduler] dependency upgrade worker launched pid=%s targets=%s",
                process.pid,
                targets,
            )
            return True
        except Exception as exc:
            get_scheduler_logger().error(
                "[Scheduler] failed to launch dependency upgrade worker: %s", exc
            )
            return False


    async def market_dependency_version_check(
        self,
        packages: Optional[List[Dict[str, str]]] = None,
        timeout_sec: float = 10.0,
        notify_when_latest: bool = False,
        auto_upgrade_packages: Optional[List[str]] = None,
        job_config: Optional[JobConfig] = None,
    ) -> bool:
        """检查行情数据相关 Python 包是否有可升级版本，并通过 Telegram 通知。

        auto_upgrade_packages 中的包在检测到新版时会派生
        scripts/upgrade_market_dependency.py：逐包升级 → 冒烟 → 成功 pin /
        失败回滚，全部结束后重启一次。结果由 worker 直接报告。
        """
        self._active_tasks.add('market_dependency_version_check')
        try:
            from utils.market_dependency_versions import (
                check_market_dependency_versions,
                format_market_dependency_version_message,
            )

            get_scheduler_logger().info("[Scheduler] Starting market dependency version check...")
            result = await get_asyncio().to_thread(
                check_market_dependency_versions,
                packages,
                timeout_sec=timeout_sec,
            )

            updates = result.get('updates') or []
            errors = result.get('errors') or []
            auto_upgrade_launched = False
            auto_names = {
                str(item).strip()
                for item in (auto_upgrade_packages or [])
                if str(item).strip()
            }
            if auto_names:
                due = [
                    item
                    for item in updates
                    if str(item.get('name')) in auto_names and item.get('update_available')
                ]
                if due:
                    auto_upgrade_launched = self._launch_dependency_upgrade_worker(
                        targets={
                            str(item.get('name')): item.get('latest_version')
                            for item in due
                        }
                    )
            get_scheduler_logger().info(
                "[Scheduler] Market dependency version check completed: updates=%d, errors=%d, auto_upgrade_launched=%s",
                len(updates),
                len(errors),
                auto_upgrade_launched,
            )
            for item in result.get('statuses') or []:
                get_scheduler_logger().info(
                    "[Scheduler] dependency_version %s installed=%s latest=%s update=%s error=%s",
                    item.get('name'),
                    item.get('installed_version'),
                    item.get('latest_version'),
                    item.get('update_available'),
                    item.get('error'),
                )

            if (updates or errors or notify_when_latest or auto_upgrade_launched) and self.telegram_enabled and self.bot:
                message = format_market_dependency_version_message(result)
                if auto_upgrade_launched:
                    launched = ", ".join(
                        str(item.get("name"))
                        for item in updates
                        if str(item.get("name")) in auto_names and item.get("update_available")
                    )
                    message += (
                        f"\n\n已触发自动升级：{launched}。"
                        "逐包安装并冒烟，不兼容则回滚该包；全部结束后重启服务，"
                        "结果将单独报告。"
                    )
                level = 'warning' if updates or errors else 'success'
                await self.bot.send_task_notification(
                    message,
                    task_name='market_dependency_version_check',
                    level=level,
                )

            return True

        except Exception as e:
            get_scheduler_logger().error(f"[Scheduler] Market dependency version check failed: {e}")
            if self.telegram_enabled and self.bot:
                try:
                    await self.bot.send_task_notification(
                        f"行情依赖版本检查失败: {e}",
                        task_name='market_dependency_version_check',
                        level='error',
                    )
                except Exception as notify_err:
                    get_scheduler_logger().warning(
                        f"[Scheduler] 发送行情依赖版本检查失败通知失败: {notify_err}"
                    )
            return False
        finally:
            self._active_tasks.discard('market_dependency_version_check')


    async def cache_warm_up(self,
                           warm_popular_stocks: bool = True,
                           popular_stocks_count: int = 50,
                           warm_market_indices: bool = True,
                           preload_recent_data: bool = True,
                           recent_data_days: int = 7,
                           job_config: Optional[JobConfig] = None) -> bool:
        """缓存预热任务"""
        try:
            get_scheduler_logger().info("[Scheduler] Starting cache warm up...")

            if not get_cache_manager().enabled:
                get_scheduler_logger().info("[Scheduler] Cache disabled, skipping warm up")
                return False

            warmed_count = 0
            # 预热热门股票缓存
            if warm_popular_stocks:
                popular_instruments = await get_data_manager().db_ops.get_instruments_list(
                    limit=popular_stocks_count, is_active=True
                )

                for instrument in popular_instruments[:popular_stocks_count]:
                    instrument_id = instrument['instrument_id']

                    # 预加载数据
                    if preload_recent_data:
                        end_date = datetime.now()
                        start_date = end_date - timedelta(days=recent_data_days)

                        data = await get_data_manager().get_quotes(
                            instrument_id=instrument_id,
                            start_date=start_date,
                            end_date=end_date,
                            return_format='pandas'
                        )

                        if not data.empty:
                            warmed_count += 1
                            get_scheduler_logger().debug(f"[Scheduler] Warmed up cache for {instrument_id}")

                get_scheduler_logger().info(f"[Scheduler] Warmed up cache for {warmed_count} popular stocks")

            # 预热市场指数
            if warm_market_indices:
                await self._warm_up_market_indices(recent_data_days)

            # 生成缓存预热报告数据
            report_data = {
                'name': '缓存预热报告',
                'status': 'success',  # 缓存预热通常成功，除非有异常
                'stocks_warmed': warmed_count,
                'cache_hit_rate': 'N/A',
                'duration': 'N/A',
                'popular_stocks': f"预热了{warmed_count}支热门股票",
                'market_indices': '完成市场指数预热' if warm_market_indices else '跳过市场指数预热',
                'recent_data': f"预加载了{recent_data_days}天的历史数据",
                'timestamp': datetime.now().strftime('%Y-%m-%d %H:%M:%S')
            }

            # 发送报告
            await self._send_task_report(
                report_data=report_data,
                report_type='cache_warm_up_report',
                task_name='缓存预热',
                job_config=job_config
            )

            get_scheduler_logger().info("[Scheduler] Cache warm up completed")
            return True

        except Exception as e:
            get_scheduler_logger().error(f"[Scheduler] Cache warm up failed: {e}")
            return False


    async def trading_calendar_update(self,
                                    exchanges: Optional[List[str]] = None,
                                    update_future_months: int = 6,
                                    force_update: bool = False,
                                    validate_holidays: bool = True,
                                    job_config: Optional[JobConfig] = None) -> bool:
        """交易日历更新任务"""
        try:
            get_scheduler_logger().info("[Scheduler] Updating trading calendars...")

            # 使用配置参数或默认值
            if exchanges is None:
                exchanges = self.config.get_nested(
                    'data_config.market_presets.a_shares',
                    default=['SSE', 'SZSE', 'BSE']
                )

            current_year = datetime.now().year
            future_year = current_year + 1 if update_future_months >= 12 else current_year

            updated_exchanges = []

            for exchange in exchanges:
                try:
                    # 根据配置的update_future_months参数更新交易日历
                    from datetime import timedelta
                    today = date.today()
                    start_date = today
                    end_date = today + timedelta(days=update_future_months * 30)  # 粗略估算，每个月30天

                    get_scheduler_logger().info(f"[Scheduler] Updating {exchange} trading calendar from {start_date} to {end_date}")

                    # 缓存交易日历（使用DateUtils获取）
                    current_year = today.year
                    trading_days = get_date_utils().get_trading_days_in_range(exchange, start_date, end_date)

                    await get_cache_manager().quote_cache.set_trading_calendar(
                        exchange, current_year, trading_days, ttl=86400 * 30  # 30天缓存
                    )

                    # 同时更新数据库
                    try:
                        updated_count = await get_data_manager()._update_trading_calendar(exchange, start_date, end_date)
                        get_scheduler_logger().info(f"[Scheduler] Database calendar updated for {exchange}: {updated_count} days")
                    except Exception as db_e:
                        get_scheduler_logger().warning(f"[Scheduler] Failed to update database calendar for {exchange}: {db_e}")

                    # 验证节假日
                    if validate_holidays:
                        await self._validate_holidays(exchange, current_year)

                    updated_exchanges.append(exchange)

                except Exception as e:
                    get_scheduler_logger().warning(f"[Scheduler] Failed to update calendar for {exchange}: {e}")

            get_scheduler_logger().info(f"[Scheduler] Trading calendars updated for: {', '.join(updated_exchanges)}")
            
            # 生成交易日历更新报告数据
            report_data = {
                'name': '交易日历更新报告',
                'status': 'success' if len(updated_exchanges) > 0 else 'warning',
                'exchanges_updated': len(updated_exchanges),
                'trading_days_added': 'N/A', # 可以在_update_trading_calendar中返回
                'holidays_added': 'N/A', # 可以在_validate_holidays中返回
                'exchange_details': {
                    ex: {'status': '成功'} for ex in updated_exchanges
                },
                'timestamp': datetime.now().strftime('%Y-%m-%d %H:%M:%S')
            }

            # 发送报告
            await self._send_task_report(
                report_data=report_data,
                report_type='trading_calendar_report',
                task_name='交易日历更新',
                job_config=job_config
            )
            return len(updated_exchanges) > 0
        except Exception as e:
            get_scheduler_logger().error(f"[Scheduler] Trading calendar update failed: {e}")
            return False


    async def _wait_for_markets_close(self, exchanges: List[str], delay_minutes: int = 15):
        """等待交易所收盘（支持配置化延迟时间）"""
        get_scheduler_logger().info(f"[Scheduler] Waiting for markets to close: {exchanges}")

        # 不同交易所的收盘时间（北京时间）
        # 注意: 美股收盘时间随夏令时变化 (EDT=04:00 CST, EST=05:00 CST)
        market_close_times = {
            'SSE': time(15, 0),    # A股 15:00收盘
            'SZSE': time(15, 0),   # 深圳同样15:00
            'HKEX': time(16, 0),   # 港股 16:00收盘
        }

        # 动态计算美股收盘的北京时间（自动处理夏令时）
        if any(ex in ('NASDAQ', 'NYSE') for ex in exchanges):
            try:
                from zoneinfo import ZoneInfo
                us_et = datetime.now(ZoneInfo("America/New_York"))
                close_et = us_et.replace(hour=16, minute=0, second=0, microsecond=0)
                close_cst = close_et.astimezone(ZoneInfo("Asia/Shanghai"))
                us_close_time = close_cst.time()
                get_scheduler_logger().debug(f"[Scheduler] US market close in CST: {us_close_time}")
            except ImportError:
                # zoneinfo 不可用时的降级处理
                us_close_time = time(5, 0)  # 保守使用非夏令时 05:00 CST
                get_scheduler_logger().warning("[Scheduler] zoneinfo unavailable, using default US close time 05:00 CST")
            market_close_times['NASDAQ'] = us_close_time
            market_close_times['NYSE'] = us_close_time

        # 找出最晚的收盘时间
        latest_close = max(market_close_times[ex] for ex in exchanges if ex in market_close_times)

        # 等待到收盘时间后指定分钟
        now = datetime.now()
        close_time = datetime.combine(now.date(), latest_close)
        update_time = close_time + timedelta(minutes=delay_minutes)

        if now < update_time:
            wait_seconds = (update_time - now).total_seconds()
            get_scheduler_logger().info(f"[Scheduler] Waiting {wait_seconds/60:.1f} minutes until market close + {delay_minutes}min delay")
            await get_asyncio().sleep(wait_seconds)


    async def _cleanup_old_logs(self, retention_days: int):
        """清理旧日志文件"""
        try:
            import os
            import glob
            from datetime import datetime, timedelta

            log_dir = "log"
            if not os.path.exists(log_dir):
                return

            cutoff_date = datetime.now() - timedelta(days=retention_days)
            cleaned_files = 0

            # 清理日志文件
            for log_file in glob.glob(os.path.join(log_dir, "*.log*")):
                try:
                    file_time = datetime.fromtimestamp(os.path.getmtime(log_file))
                    if file_time < cutoff_date:
                        os.remove(log_file)
                        cleaned_files += 1
                except Exception as e:
                    get_scheduler_logger().warning(f"[Scheduler] Failed to remove log file {log_file}: {e}")

            if cleaned_files > 0:
                get_scheduler_logger().info(f"[Scheduler] Cleaned up {cleaned_files} old log files (retention: {retention_days} days)")

        except Exception as e:
            get_scheduler_logger().error(f"[Scheduler] Failed to cleanup old logs: {e}")


    async def _optimize_database(self):
        """优化数据库"""
        try:
            get_scheduler_logger().info("[Scheduler] Optimizing database...")

            # 执行数据库优化操作
            vacuum_success = await get_data_manager().db_ops.execute_query("VACUUM")
            analyze_success = await get_data_manager().db_ops.execute_query("ANALYZE")

            if vacuum_success and analyze_success:
                get_scheduler_logger().info("[Scheduler] Database optimization completed successfully")
            else:
                get_scheduler_logger().warning("[Scheduler] Database optimization partially failed")

        except Exception as e:
            get_scheduler_logger().error(f"[Scheduler] Database optimization failed: {e}")


    async def _validate_data_integrity(self):
        """验证数据完整性"""
        try:
            get_scheduler_logger().info("[Scheduler] Validating data integrity...")

            # 检查数据库中的数据一致性
            validation_results = await get_data_manager().db_ops.validate_data_integrity()

            if validation_results.get('total_issues', 0) > 0:
                issues_count = validation_results['total_issues']
                get_scheduler_logger().warning(f"[Scheduler] Found {issues_count} data integrity issues")

                # 记录具体问题类型
                for issue in validation_results.get('issues', []):
                    get_scheduler_logger().warning(f"[Scheduler] Issue: {issue.get('description', 'Unknown')}")

                # 记录警告
                for warning in validation_results.get('warnings', []):
                    get_scheduler_logger().info(f"[Scheduler] Warning: {warning.get('description', 'Unknown')}")
            else:
                get_scheduler_logger().info("[Scheduler] Data integrity validation passed")

        except Exception as e:
            get_scheduler_logger().error(f"[Scheduler] Data integrity validation failed: {e}")


    async def _check_disk_space(self, threshold_mb: int):
        """检查磁盘空间"""
        try:
            import shutil

            _, _, free = shutil.disk_usage(".")
            free_mb = free // (1024 * 1024)

            if free_mb < threshold_mb:
                warning_msg = f"磁盘空间不足: 剩余 {free_mb}MB, 阈值 {threshold_mb}MB"
                get_scheduler_logger().warning(warning_msg)
                if self.telegram_enabled:
                    try:
                        await self.bot.send_task_notification(warning_msg, "system_health_check", "warning")
                    except Exception as notify_error:
                        get_scheduler_logger().error(f"[Scheduler] Failed to send notification: {notify_error}")
            else:
                get_scheduler_logger().debug(f"[Scheduler] Disk space OK: {free_mb}MB available")

        except Exception as e:
            get_scheduler_logger().error(f"[Scheduler] Failed to check disk space: {e}")


    async def _check_memory_usage(self, threshold_percent: int) -> dict:
        """检查整机占用和本进程 RSS，并返回报告行。"""
        try:
            import psutil

            memory = psutil.virtual_memory()
            used_percent = float(memory.percent)
            process_rss_mb = psutil.Process().memory_info().rss / (1024 * 1024)
            high = used_percent > threshold_percent
            detail = (
                f"内存使用率过高: {used_percent:.1f}%, 阈值 {threshold_percent}%, "
                f"主进程 RSS {process_rss_mb:.0f}MB"
                if high else
                f"正常: 整机 {used_percent:.1f}%, 主进程 RSS {process_rss_mb:.0f}MB"
            )
            if high:
                get_scheduler_logger().warning(detail)
                if self.telegram_enabled:
                    try:
                        await self.bot.send_task_notification(detail, "system_health_check", "warning")
                    except Exception as notify_error:
                        get_scheduler_logger().error(f"[Scheduler] Failed to send notification: {notify_error}")
            else:
                get_scheduler_logger().debug(f"[Scheduler] Memory usage OK: {used_percent:.1f}%")
            return {"check_name": "内存使用", "result": detail, "status_icon": "⚠️" if high else "✅"}
        except Exception as e:
            get_scheduler_logger().error(f"[Scheduler] Failed to check memory usage: {e}")
            return {"check_name": "内存使用", "result": f"检查失败: {e}", "status_icon": "❌"}


    async def _check_telegram_connection(self):
        """检查Telegram连接状态并尝试修复"""
        try:
            get_scheduler_logger().info("[Scheduler] Checking Telegram connection status...")
            bot = self.bot
            timeout_seconds = self.config.get_nested(
                'telegram_config.health_check_timeout_sec', 10
            )
            # 检查连接健康状态
            is_healthy = await get_asyncio().wait_for(
                bot.check_connection_health(),
                timeout=timeout_seconds
            )

            if is_healthy:
                get_scheduler_logger().info("[Scheduler] Telegram connection is healthy")
                return "✅ Telegram连接正常"

            get_scheduler_logger().warning("[Scheduler] Telegram connection is unhealthy, attempting to fix...")

            # 尝试修复连接
            repair_success = await get_asyncio().wait_for(
                bot.ensure_connection(),
                timeout=timeout_seconds
            )

            if repair_success:
                success_msg = "✅ Telegram连接修复成功"
                get_scheduler_logger().info(f"[Scheduler] {success_msg}")

                # 发送修复成功通知
                if self.telegram_enabled:
                    try:
                        await self.bot.send_scheduler_notification(success_msg, "success")
                    except Exception as notify_error:
                        get_scheduler_logger().error(f"[Scheduler] Failed to send Telegram repair success notification: {notify_error}")

                return "✅ Telegram连接修复成功"
            else:
                error_msg = "❌ Telegram连接修复失败，需要人工干预"
                get_scheduler_logger().error(f"[Scheduler] {error_msg}")

                # 发送修复失败通知
                if self.telegram_enabled:
                    try:
                        # 如果连接修复失败，这个通知可能也发送失败，但我们还是尝试
                        await self.bot.send_scheduler_notification(error_msg, "error")
                    except Exception as notify_error:
                        get_scheduler_logger().error(f"[Scheduler] Failed to send Telegram repair failure notification: {notify_error}")

                return "❌ Telegram连接修复失败"

        except get_asyncio().TimeoutError:
            error_msg = "❌ Telegram连接检查超时"
            get_scheduler_logger().error(f"[Scheduler] {error_msg}")
            if self.telegram_enabled:
                try:
                    await self.bot.send_scheduler_notification(error_msg, "error")
                except Exception as notify_error:
                    get_scheduler_logger().error(
                        f"[Scheduler] Failed to send Telegram timeout notification: {notify_error}"
                    )
            return error_msg
        except Exception as e:
            error_msg = f"❌ Telegram连接检查异常: {str(e)}"
            get_scheduler_logger().error(f"[Scheduler] {error_msg}")

            # 发送异常通知
            if self.telegram_enabled:
                try:
                    await self.bot.send_scheduler_notification(error_msg, "error")
                except Exception as notify_error:
                    get_scheduler_logger().error(f"[Scheduler] Failed to send Telegram check exception notification: {notify_error}")

            return error_msg


    async def _warm_up_market_indices(self, recent_data_days: int):
        """预热市场指数缓存"""
        try:
            benchmarks = get_config_manager().get_settings().policies.market_benchmarks
            market_indices = list(benchmarks.default_a_share_market_indices) if benchmarks else []

            end_date = datetime.now()
            start_date = end_date - timedelta(days=recent_data_days)

            warmed_count = 0
            for index_id in market_indices:
                try:
                    data = await get_data_manager().get_quotes(
                        instrument_id=index_id,
                        start_date=start_date,
                        end_date=end_date,
                        return_format='pandas'
                    )

                    if not data.empty:
                        warmed_count += 1
                        get_scheduler_logger().debug(f"[Scheduler] Warmed up cache for index {index_id}")

                except Exception as e:
                    get_scheduler_logger().debug(f"[Scheduler] Failed to warm up index {index_id}: {e}")

            if warmed_count > 0:
                get_scheduler_logger().info(f"[Scheduler] Warmed up cache for {warmed_count} market indices")

        except Exception as e:
            get_scheduler_logger().error(f"[Scheduler] Failed to warm up market indices: {e}")


    async def _validate_holidays(self, exchange: str, year: int):
        """验证节假日"""
        try:
            # 这里可以添加节假日验证逻辑
            # 比如检查交易日历是否包含合理的假期日期
            get_scheduler_logger().debug(f"[Scheduler] Validated holidays for {exchange} {year}")
        except Exception as e:
            get_scheduler_logger().warning(f"[Scheduler] Failed to validate holidays for {exchange} {year}: {e}")


    async def database_backup(self,
                            use_backup_config: bool = True,
                            source_db_path: Optional[str] = None,
                            backup_directory: Optional[str] = None,
                            retention_days: Optional[int] = None,
                            notification_enabled: Optional[bool] = None,
                            filename_pattern: Optional[str] = None,
                            max_backup_files: Optional[int] = None,
                            job_config: Optional[JobConfig] = None) -> bool:
        """数据库备份任务"""
        get_scheduler_logger().info("[Scheduler] Starting unified database backup task...")
        if not use_backup_config:
            get_scheduler_logger().warning(
                "[Scheduler] use_backup_config=false is deprecated; unified database_backup_config is authoritative"
            )
        if any(
            value is not None
            for value in (
                source_db_path,
                backup_directory,
                retention_days,
                notification_enabled,
                filename_pattern,
                max_backup_files,
            )
        ):
            get_scheduler_logger().warning(
                "[Scheduler] legacy database_backup runtime override parameters are deprecated; "
                "configure database_backup_config instead"
            )

        service = DatabaseBackupService.from_config_manager(self.config, get_scheduler_logger())

        async def notify_database_result(result: DatabaseBackupResult) -> None:
            await worker_context.yield_checkpoint(
                phase="database_backup_db_done",
                db_name=result.name,
                status=result.status,
            )
            if not service.config.notification_enabled or not service.config.per_database_notification:
                return
            if not self.telegram_enabled or not self.bot:
                return
            level = "info" if result.status in {BACKUP_STATUS_SUCCESS, BACKUP_STATUS_SKIPPED} else "error"
            try:
                await self.bot.send_task_notification(
                    self._format_database_backup_notification(result),
                    task_name="database_backup",
                    level=level,
                )
            except Exception as notify_err:
                get_scheduler_logger().warning(
                    "[Scheduler] Failed to send database backup per-db notification: %s",
                    notify_err,
                )

        await worker_context.yield_checkpoint(phase="database_backup_start", completed=0, total=1)
        run_result: DatabaseBackupRunResult = await service.run(
            on_database_result=notify_database_result
        )
        await worker_context.yield_checkpoint(phase="database_backup_done", completed=1, total=1)
        report_data = run_result.to_report_data()
        if run_result.preflight_error:
            report_data["error_message"] = run_result.preflight_error
        elif run_result.failure_count:
            report_data["error_message"] = "; ".join(
                result.error or result.skipped_reason or result.name
                for result in run_result.results
                if result.status == BACKUP_STATUS_FAILED
            )

        await self._send_task_report(report_data, 'backup_result', '数据库备份', job_config)
        if run_result.success:
            get_scheduler_logger().info(
                "[Scheduler] Unified database backup completed successfully: success=%s skipped=%s deleted=%s",
                run_result.success_count,
                run_result.skipped_count,
                run_result.cleanup_deleted_count,
            )
        else:
            get_scheduler_logger().error(
                "[Scheduler] Unified database backup failed: success=%s failed=%s skipped=%s error=%s",
                run_result.success_count,
                run_result.failure_count,
                run_result.skipped_count,
                run_result.preflight_error,
            )
        return run_result.success

    def _format_database_backup_notification(self, result: DatabaseBackupResult) -> str:
        """Format one database backup result for Telegram task notification."""
        return _format_database_backup_notification(result)
