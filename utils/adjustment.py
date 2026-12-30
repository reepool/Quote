"""
通用复权计算引擎

支持多市场（A股/港股/美股/期货）的动态复权计算：
- 前复权 (forward): 以最新日为基准, 历史价格向下调整
- 后复权 (backward): 以上市日为基准, 价格向上调整
- 期货连续合约调整 (预留)

核心公式:
  单日除权因子   F_day = P_prev / P_ex
  累积后复权因子 F_cum(t) = ∏ F_day(i)  (i: 上市日 → t)
  前复权价      = 原始价 × F_cum(t) / F_cum(latest)
  后复权价      = 原始价 × F_cum(t)
"""

import logging
from datetime import date, datetime
from typing import Dict, List, Optional, Tuple

logger = logging.getLogger("quote_system.adjustment")

# ---------------------------------------------------------------------------
# 默认字段名
# ---------------------------------------------------------------------------
DEFAULT_PRICE_FIELDS: Tuple[str, ...] = ("open", "high", "low", "close")
DEFAULT_VOLUME_FIELDS: Tuple[str, ...] = ("volume",)
PRECISION: int = 6  # 中间计算保留精度


class AdjustmentEngine:
    """通用复权计算引擎

    设计要点:
    1. 纯静态方法, 无状态, 线程安全
    2. price_fields / volume_fields 参数化, 适配不同市场
    3. 期货用价差（Gap）而非比例（Factor）, 用独立方法
    """

    # ------------------------------------------------------------------
    # 公开 API
    # ------------------------------------------------------------------

    @staticmethod
    def _validate_single_instrument_factors(factors: List[Dict]) -> None:
        instrument_ids = {
            str(item.get("instrument_id") or "").strip()
            for item in factors
            if isinstance(item, dict)
            and str(item.get("instrument_id") or "").strip()
        }
        if len(instrument_ids) > 1:
            sample = ", ".join(sorted(instrument_ids)[:5])
            raise ValueError(
                f"AdjustmentEngine expects factors for a single instrument, "
                f"got {len(instrument_ids)} ({sample})"
            )

    @staticmethod
    def _convert_single_instrument_return_factors(
        factors: List[Dict],
    ) -> List[Dict]:
        if not factors:
            return []
        has_ref_price = any(
            str(item.get("factor_basis") or "").strip().lower()
            == "official_reference_price"
            for item in factors
        )
        if not has_ref_price:
            return [item.copy() for item in factors]

        sorted_factors = sorted(
            factors,
            key=lambda item: AdjustmentEngine._extract_date(item["ex_date"]),
        )
        raw_segments = next(
            (
                item.get("continuity_segments")
                for item in sorted_factors
                if item.get("continuity_segments")
            ),
            None,
        )
        segment_bounds: List[Tuple[date, Optional[date]]] = []
        if raw_segments:
            seen_bounds = set()
            for raw_seg in raw_segments:
                if not isinstance(raw_seg, dict):
                    continue
                try:
                    start = AdjustmentEngine._extract_date(
                        raw_seg.get("start_date")
                    )
                    end = AdjustmentEngine._extract_date(
                        raw_seg.get("end_date")
                    )
                except (TypeError, ValueError):
                    continue
                if end < start or (start, end) in seen_bounds:
                    continue
                seen_bounds.add((start, end))
                segment_bounds.append((start, end))
            segment_bounds.sort(key=lambda pair: pair[0])
            if segment_bounds:
                segment_bounds[-1] = (segment_bounds[-1][0], None)

        def _segment_index(target: date) -> Optional[int]:
            if not segment_bounds:
                return 0
            for idx, (start, end) in enumerate(segment_bounds):
                if target >= start and (end is None or target <= end):
                    return idx
            return None

        divisors_by_segment: Dict[Optional[int], float] = {}
        converted: List[Dict] = []
        for item in sorted_factors:
            copy_item = item.copy()
            ex_day = AdjustmentEngine._extract_date(item["ex_date"])
            seg_idx = _segment_index(ex_day)
            divisor = divisors_by_segment.get(seg_idx, 1.0)
            basis = str(item.get("factor_basis") or "").strip().lower()
            raw_factor = float(item.get("factor", 1.0) or 1.0)
            if basis == "official_reference_price":
                if raw_factor > 0:
                    divisor *= raw_factor
                    divisors_by_segment[seg_idx] = divisor
                if copy_item.get("original_factor") is None:
                    copy_item["original_factor"] = raw_factor
                copy_item["factor"] = 1.0
            if "cumulative_factor" in copy_item and copy_item["cumulative_factor"] is not None:
                copy_item["cumulative_factor"] = round(
                    float(copy_item["cumulative_factor"]) / divisor, PRECISION
                )
            converted.append(copy_item)
        return converted

    @staticmethod
    def to_original_shareholder_return_factors(
        factors: List[Dict],
    ) -> List[Dict]:
        """转换为原股东真实持仓回报口径的复权因子序列（不修改输入）。

        将 ``factor_basis == 'official_reference_price'`` 的交易所非对称重整/特殊事项
        除权参考价调整事件按 1.0 处理，并在各自标的与连续区间内重新计算
        ``cumulative_factor``，避免把非向原股东分配的股权稀释计为回测虚假正收益。

        支持单只股票因子序列，也支持含 ``instrument_id`` 的多只股票批量因子列表
        （按 ``instrument_id`` 独立分组计算，互不污染，并保留原始输入位置）。
        """
        if not factors:
            return []
        inst_keys = [
            str(item.get("instrument_id") or "").strip()
            for item in factors
        ]
        distinct_inst_ids = {key for key in inst_keys if key}
        if distinct_inst_ids and "" in inst_keys:
            raise ValueError(
                "factors cannot mix items with and without instrument_id"
            )
        if len(distinct_inst_ids) <= 1:
            return AdjustmentEngine._convert_single_instrument_return_factors(
                factors
            )

        indexed_groups: Dict[str, List[Tuple[int, Dict]]] = {}
        for idx, (inst_key, item) in enumerate(zip(inst_keys, factors)):
            indexed_groups.setdefault(inst_key, []).append((idx, item))

        output: List[Optional[Dict]] = [None] * len(factors)
        for indexed_items in indexed_groups.values():
            ordered_indexed = sorted(
                indexed_items,
                key=lambda pair: AdjustmentEngine._extract_date(
                    pair[1]["ex_date"]
                ),
            )
            converted_group = (
                AdjustmentEngine._convert_single_instrument_return_factors(
                    [item for _, item in ordered_indexed]
                )
            )
            for (orig_idx, _), converted_item in zip(
                ordered_indexed, converted_group
            ):
                output[orig_idx] = converted_item
        return [item for item in output if item is not None]

    @staticmethod
    def forward_adjust(
        quotes: List[Dict],
        factors: List[Dict],
        price_fields: Tuple[str, ...] = DEFAULT_PRICE_FIELDS,
        volume_fields: Tuple[str, ...] = DEFAULT_VOLUME_FIELDS,
        exclude_reference_price_adjustments: bool = False,
    ) -> List[Dict]:
        """前复权计算

        以查询范围内最新交易日的累积因子为基准(=1.0),
        历史价格按比例缩小, 使得价格序列连续.

        Args:
            quotes: 非复权原始行情列表, 必须包含 'time' 字段
            factors: 复权因子事件列表, 每项含 {ex_date, cumulative_factor}
            price_fields: 需要调整的价格字段
            volume_fields: 需要反向调整的成交量字段
            exclude_reference_price_adjustments: 是否排除交易所参考价调整（回测原股东真实回报口径）

        Returns:
            前复权后的行情列表(新列表, 不修改原数据)
        """
        if not quotes:
            return []

        AdjustmentEngine._validate_single_instrument_factors(factors)
        effective_factors = (
            AdjustmentEngine.to_original_shareholder_return_factors(factors)
            if exclude_reference_price_adjustments
            else factors
        )
        contexts = AdjustmentEngine._build_continuity_contexts(effective_factors)
        latest_by_context: Dict[int, float] = {}
        for index, context in enumerate(contexts):
            context_quotes = [
                quote for quote in quotes
                if AdjustmentEngine._date_in_context(
                    AdjustmentEngine._extract_date(quote["time"]),
                    context,
                )
            ]
            latest_by_context[index] = (
                AdjustmentEngine._get_latest_cum_factor(
                    context_quotes,
                    context["daily_cum"],
                    base_cum=context.get("base_cum", 1.0),
                )
            )

        result = []
        for q in quotes:
            adjusted = q.copy()
            q_date = AdjustmentEngine._extract_date(q["time"])
            context_index = AdjustmentEngine._context_index_for_date(
                q_date, contexts
            )
            if context_index is None:
                cum_factor = 1.0
                latest_cum = 1.0
            else:
                context = contexts[context_index]
                cum_factor = AdjustmentEngine._lookup_cumulative_factor(
                    q_date,
                    context["daily_cum"],
                    base_cum=context.get("base_cum", 1.0),
                )
                latest_cum = latest_by_context[context_index]
            if latest_cum == 0:
                logger.warning(
                    "[AdjustmentEngine] 最新累积因子为0, 跳过当前连续区间"
                )
                latest_cum = 1.0
                cum_factor = 1.0

            # 前复权因子 = 累积因子 / 最新累积因子
            forward_factor = round(cum_factor / latest_cum, PRECISION)

            # 调整价格字段
            for field in price_fields:
                if field in adjusted and adjusted[field] is not None:
                    adjusted[field] = round(
                        float(adjusted[field]) * forward_factor, 4
                    )

            # 反向调整成交量 (价格缩小, 量放大)
            if forward_factor > 0:
                for field in volume_fields:
                    if field in adjusted and adjusted[field] is not None:
                        adjusted[field] = int(
                            float(adjusted[field]) / forward_factor
                        )

            # 填充 factor 和 adjustment_type 供 API 输出
            adjusted["factor"] = forward_factor
            adjusted["adjustment_type"] = "forward"

            result.append(adjusted)

        return result

    @staticmethod
    def backward_adjust(
        quotes: List[Dict],
        factors: List[Dict],
        price_fields: Tuple[str, ...] = DEFAULT_PRICE_FIELDS,
        volume_fields: Tuple[str, ...] = DEFAULT_VOLUME_FIELDS,
        exclude_reference_price_adjustments: bool = False,
    ) -> List[Dict]:
        """后复权计算

        以上市首日为基准(累积因子=1.0),
        后续价格按除权事件累乘放大, 反映真实持股收益.

        Args:
            quotes: 非复权原始行情列表
            factors: 复权因子事件列表
            price_fields: 需要调整的价格字段
            volume_fields: 需要反向调整的成交量字段
            exclude_reference_price_adjustments: 是否排除交易所参考价调整（回测原股东真实回报口径）

        Returns:
            后复权后的行情列表
        """
        if not quotes:
            return []

        AdjustmentEngine._validate_single_instrument_factors(factors)
        effective_factors = (
            AdjustmentEngine.to_original_shareholder_return_factors(factors)
            if exclude_reference_price_adjustments
            else factors
        )
        contexts = AdjustmentEngine._build_continuity_contexts(effective_factors)

        result = []
        for q in quotes:
            adjusted = q.copy()
            q_date = AdjustmentEngine._extract_date(q["time"])
            context_index = AdjustmentEngine._context_index_for_date(
                q_date, contexts
            )
            cum_factor = (
                AdjustmentEngine._lookup_cumulative_factor(
                    q_date,
                    contexts[context_index]["daily_cum"],
                    base_cum=contexts[context_index].get("base_cum", 1.0),
                )
                if context_index is not None
                else 1.0
            )

            # 调整价格字段
            for field in price_fields:
                if field in adjusted and adjusted[field] is not None:
                    adjusted[field] = round(
                        float(adjusted[field]) * cum_factor, 4
                    )

            # 反向调整成交量
            if cum_factor > 0:
                for field in volume_fields:
                    if field in adjusted and adjusted[field] is not None:
                        adjusted[field] = int(
                            float(adjusted[field]) / cum_factor
                        )

            adjusted["factor"] = round(cum_factor, PRECISION)
            adjusted["adjustment_type"] = "backward"

            result.append(adjusted)

        return result

    @staticmethod
    def no_adjust(quotes: List[Dict]) -> List[Dict]:
        """不复权 - 标记 adjustment_type 为 none

        Args:
            quotes: 非复权原始行情列表

        Returns:
            标记了 adjustment_type='none' 的行情列表
        """
        if not quotes:
            return []

        result = []
        for q in quotes:
            adjusted = q.copy()
            adjusted["factor"] = 1.0
            adjusted["adjustment_type"] = "none"
            result.append(adjusted)

        return result

    @staticmethod
    def apply_adjustment(
        quotes: List[Dict],
        factors: List[Dict],
        adjust_type: str = "qfq",
        price_fields: Tuple[str, ...] = DEFAULT_PRICE_FIELDS,
        volume_fields: Tuple[str, ...] = DEFAULT_VOLUME_FIELDS,
        exclude_reference_price_adjustments: bool = False,
    ) -> List[Dict]:
        """统一入口: 根据 adjust_type 分发到具体的复权方法

        Args:
            quotes: 非复权原始行情
            factors: 复权因子
            adjust_type: 'qfq'(前复权) / 'hfq'(后复权) / 'none'(不复权)
            price_fields: 价格字段
            volume_fields: 成交量字段
            exclude_reference_price_adjustments: 是否排除交易所参考价调整（回测原股东真实回报口径）

        Returns:
            复权后的行情列表
        """
        adjust_type = (adjust_type or "qfq").lower().strip()

        if adjust_type in ("qfq", "forward"):
            return AdjustmentEngine.forward_adjust(
                quotes,
                factors,
                price_fields,
                volume_fields,
                exclude_reference_price_adjustments=exclude_reference_price_adjustments,
            )
        elif adjust_type in ("hfq", "backward"):
            return AdjustmentEngine.backward_adjust(
                quotes,
                factors,
                price_fields,
                volume_fields,
                exclude_reference_price_adjustments=exclude_reference_price_adjustments,
            )
        elif adjust_type in ("none", ""):
            return AdjustmentEngine.no_adjust(quotes)
        else:
            logger.warning(
                "[AdjustmentEngine] 未知复权类型 '%s', 默认使用前复权", adjust_type
            )
            return AdjustmentEngine.forward_adjust(
                quotes,
                factors,
                price_fields,
                volume_fields,
                exclude_reference_price_adjustments=exclude_reference_price_adjustments,
            )

    @staticmethod
    def compute_cumulative_factors(
        factor_events: List[Dict],
    ) -> List[Dict]:
        """从单日除权因子事件计算累积复权因子

        输入: [{ex_date, factor}, ...]  (factor 为单日除权因子, >1 表示除权)
        输出: [{ex_date, factor, cumulative_factor}, ...]

        Args:
            factor_events: 单日除权因子列表, 按 ex_date 升序

        Returns:
            带有 cumulative_factor 的因子列表
        """
        if not factor_events:
            return []

        # 按日期升序排列
        sorted_events = sorted(
            factor_events,
            key=lambda x: AdjustmentEngine._extract_date(x["ex_date"]),
        )

        cumulative = 1.0
        result = []
        for event in sorted_events:
            day_factor = float(event.get("factor", 1.0))
            cumulative *= day_factor
            enriched = event.copy()
            enriched["cumulative_factor"] = round(cumulative, PRECISION)
            result.append(enriched)

        return result

    @staticmethod
    def futures_continuous_adjust(
        quotes: List[Dict],
        roll_gaps: List[Dict],
        method: str = "back-adjusted",
        price_fields: Tuple[str, ...] = DEFAULT_PRICE_FIELDS,
    ) -> List[Dict]:
        """期货主力合约连续调整（预留扩展）

        与股票复权不同, 期货使用价差（加减法）而非比例（乘除法）:
        - back-adjusted: 保持最新价格不变, 历史价格 += 累积Gap
        - ratio-adjusted: 类似股票, 使用比例因子

        Args:
            quotes: 原始行情
            roll_gaps: [{roll_date, gap}, ...] 换月日和价差
            method: 'back-adjusted' / 'ratio-adjusted'
            price_fields: 价格字段

        Returns:
            调整后的行情列表
        """
        if not quotes or not roll_gaps:
            return [q.copy() for q in quotes]

        # 按换月日降序排列, 从最新向历史回溯
        sorted_gaps = sorted(
            roll_gaps,
            key=lambda x: AdjustmentEngine._extract_date(x["roll_date"]),
            reverse=True,
        )

        if method == "back-adjusted":
            return AdjustmentEngine._back_adjusted_futures(
                quotes, sorted_gaps, price_fields
            )
        else:
            logger.warning(
                "[AdjustmentEngine] 期货调整方法 '%s' 暂不支持, 返回原始数据",
                method,
            )
            return [q.copy() for q in quotes]

    # ------------------------------------------------------------------
    # 内部辅助方法
    # ------------------------------------------------------------------

    @staticmethod
    def _build_daily_cumulative_map(
        factors: List[Dict],
    ) -> Dict[date, float]:
        """构建逐日累积因子映射

        factors 中每条记录代表一个除权事件, 含 ex_date 和 cumulative_factor.
        对于无事件的普通交易日, 累积因子等于前一个事件日的累积因子.

        返回 {date -> cumulative_factor} 的字典, 用于快速查找.
        对于无记录的日期, 调用方使用 .get(date, 1.0) 获取默认值 1.0.
        """
        if not factors:
            return {}

        # 按 ex_date 升序排列
        sorted_factors = sorted(
            factors,
            key=lambda x: AdjustmentEngine._extract_date(x["ex_date"]),
        )

        cum_map: Dict[date, float] = {}
        for f in sorted_factors:
            d = AdjustmentEngine._extract_date(f["ex_date"])
            cum_val = float(f.get("cumulative_factor", 1.0))
            cum_map[d] = cum_val

        return cum_map

    @staticmethod
    def _infer_base_cumulative_factor(factors: List[Dict]) -> float:
        """推导首个因子事件之前的有效累积因子基准。

        对于从上市日起完整的历史序列，首条记录满足 ``cumulative_factor == factor``，
        推导结果为 ``1.0``；对于按日期窗口截取的子集，首条记录携带历史累积值，
        ``first.cumulative_factor / first.factor`` 精确等于窗口开始前的有效累积因子，
        避免把窗口之前多年的历史复权错误计入窗口首笔事件的区间收益。
        """
        if not factors:
            return 1.0
        sorted_factors = sorted(
            factors,
            key=lambda x: AdjustmentEngine._extract_date(x["ex_date"]),
        )
        first_date = AdjustmentEngine._extract_date(sorted_factors[0]["ex_date"])
        first_day_factors = [
            f
            for f in sorted_factors
            if AdjustmentEngine._extract_date(f["ex_date"]) == first_date
        ]
        cum_raw = first_day_factors[-1].get("cumulative_factor")
        if cum_raw is None:
            return 1.0
        try:
            cum_val = float(cum_raw)
        except (TypeError, ValueError):
            return 1.0
        if cum_val <= 0:
            return 1.0
        day_factor_product = 1.0
        for item in first_day_factors:
            factor_raw = item.get("factor")
            if factor_raw is None:
                return 1.0
            try:
                factor_val = float(factor_raw)
            except (TypeError, ValueError):
                return 1.0
            if factor_val <= 0:
                return 1.0
            day_factor_product *= factor_val
        base_cum = cum_val / day_factor_product
        return round(base_cum, PRECISION) if base_cum > 0 else 1.0

    @staticmethod
    def _build_continuity_contexts(
        factors: List[Dict],
    ) -> List[Dict]:
        """Build independently anchored factor maps for legal-subject ranges."""

        raw_segments = next(
            (
                factor.get("continuity_segments")
                for factor in factors
                if factor.get("continuity_segments")
            ),
            None,
        )
        if not raw_segments:
            return [{
                "start_date": None,
                "end_date": None,
                "daily_cum": (
                    AdjustmentEngine._build_daily_cumulative_map(factors)
                ),
                "base_cum": (
                    AdjustmentEngine._infer_base_cumulative_factor(factors)
                ),
            }]

        segments: List[Dict] = []
        seen = set()
        for raw_segment in raw_segments:
            if not isinstance(raw_segment, dict):
                continue
            try:
                start = AdjustmentEngine._extract_date(
                    raw_segment.get("start_date")
                )
                end = AdjustmentEngine._extract_date(
                    raw_segment.get("end_date")
                )
            except (TypeError, ValueError):
                continue
            if end < start or (start, end) in seen:
                continue
            seen.add((start, end))
            segment_factors = [
                factor for factor in factors
                if start
                <= AdjustmentEngine._extract_date(factor["ex_date"])
                <= end
            ]
            segments.append({
                "start_date": start,
                "end_date": end,
                "daily_cum": (
                    AdjustmentEngine._build_daily_cumulative_map(
                        segment_factors
                    )
                ),
                "base_cum": (
                    AdjustmentEngine._infer_base_cumulative_factor(
                        segment_factors
                    )
                ),
            })
        if not segments:
            return [{
                "start_date": None,
                "end_date": None,
                "daily_cum": (
                    AdjustmentEngine._build_daily_cumulative_map(factors)
                ),
                "base_cum": (
                    AdjustmentEngine._infer_base_cumulative_factor(factors)
                ),
            }]
        ordered = sorted(segments, key=lambda item: item["start_date"])
        # A report's end date is a build horizon, not a legal-subject boundary.
        # Keep only the latest continuity segment open for later quote reads.
        ordered[-1]["end_date"] = None
        return ordered

    @staticmethod
    def _date_in_context(target_date: date, context: Dict) -> bool:
        start = context.get("start_date")
        end = context.get("end_date")
        return (
            (start is None or target_date >= start)
            and (end is None or target_date <= end)
        )

    @staticmethod
    def _context_index_for_date(
        target_date: date,
        contexts: List[Dict],
    ) -> Optional[int]:
        return next(
            (
                index for index, context in enumerate(contexts)
                if AdjustmentEngine._date_in_context(
                    target_date, context
                )
            ),
            None,
        )

    @staticmethod
    def _lookup_cumulative_factor(
        target_date: date,
        daily_cum: Dict[date, float],
        base_cum: float = 1.0,
    ) -> float:
        """查找指定日期的有效累积因子

        逻辑: 如果 target_date 本身是除权日, 直接返回其因子.
        否则, 返回 target_date 之前最近一个除权事件日的因子值.
        如果 target_date 早于所有除权事件, 返回期初基准累积因子 base_cum
        (完整历史序列下为 1.0; 日期截断子集下为窗口首事件前的历史累积因子).
        """
        if not daily_cum:
            return base_cum

        # 精确命中
        if target_date in daily_cum:
            return daily_cum[target_date]

        # 找 <= target_date 的最近因子日期
        candidates = [d for d in daily_cum.keys() if d <= target_date]
        if candidates:
            return daily_cum[max(candidates)]

        # target_date 早于所有除权事件
        return base_cum

    @staticmethod
    def _get_latest_cum_factor(
        quotes: List[Dict],
        daily_cum: Dict[date, float],
        base_cum: float = 1.0,
    ) -> float:
        """获取查询范围内最新交易日的累积因子

        逻辑: 找到 quotes 中最大日期, 然后向前搜索 daily_cum 中
              最近的一个累积因子. 如果早于所有因子记录, 返回 base_cum.
        """
        if not quotes:
            return base_cum

        # 找到行情数据中的最大日期
        max_date = max(
            AdjustmentEngine._extract_date(q["time"]) for q in quotes
        )

        if not daily_cum:
            return base_cum

        # 找 <= max_date 的最近因子日期
        max_factor_date = max(daily_cum.keys())

        if max_date >= max_factor_date:
            return daily_cum[max_factor_date]

        # max_date 早于所有因子日期 — 使用窗口期初基准累积因子
        candidates = [d for d in daily_cum.keys() if d <= max_date]
        if candidates:
            return daily_cum[max(candidates)]

        return base_cum

    @staticmethod
    def _extract_date(dt_value) -> date:
        """从各种日期类型中提取 date 对象"""
        if isinstance(dt_value, datetime):
            return dt_value.date()
        if isinstance(dt_value, date):
            return dt_value
        if isinstance(dt_value, str):
            # 支持 'YYYY-MM-DD' 和 'YYYY-MM-DDTHH:MM:SS' 格式
            return datetime.fromisoformat(dt_value.replace("Z", "")).date()
        raise TypeError(
            f"无法从 {type(dt_value).__name__} 类型提取 date: {dt_value}"
        )

    @staticmethod
    def _back_adjusted_futures(
        quotes: List[Dict],
        sorted_gaps: List[Dict],
        price_fields: Tuple[str, ...],
    ) -> List[Dict]:
        """期货后复权（价差调整法）

        从最新换月日开始向历史回溯:
        - 换月日之前的价格, 加上该次换月的 gap
        - 多次换月的 gap 累加
        """
        result = [q.copy() for q in quotes]

        for gap_info in sorted_gaps:
            roll_date = AdjustmentEngine._extract_date(gap_info["roll_date"])
            gap = float(gap_info.get("gap", 0.0))

            if gap == 0.0:
                continue

            for adjusted in result:
                q_date = AdjustmentEngine._extract_date(adjusted["time"])
                if q_date < roll_date:
                    for field in price_fields:
                        if field in adjusted and adjusted[field] is not None:
                            adjusted[field] = round(
                                float(adjusted[field]) + gap, 4
                            )

        return result


# ---------------------------------------------------------------------------
# 便捷函数 (模块级)
# ---------------------------------------------------------------------------

def apply_adjustment(
    quotes: List[Dict],
    factors: List[Dict],
    adjust_type: str = "qfq",
    exclude_reference_price_adjustments: bool = False,
) -> List[Dict]:
    """模块级便捷函数, 调用 AdjustmentEngine.apply_adjustment"""
    return AdjustmentEngine.apply_adjustment(
        quotes,
        factors,
        adjust_type,
        exclude_reference_price_adjustments=exclude_reference_price_adjustments,
    )


def adjust_quotes(
    quotes: List[Dict],
    factors: List[Dict],
    adjust_type: str = "qfq",
    time_field: str = "time",
    price_fields: Tuple[str, ...] = DEFAULT_PRICE_FIELDS,
    volume_fields: Tuple[str, ...] = DEFAULT_VOLUME_FIELDS,
    exclude_reference_price_adjustments: bool = False,
) -> List[Dict]:
    """通用复权入口 — 支持日线/周线/月线及自定义字段

    设计为多频率数据的统一接口, 通过参数化 time_field 和 price_fields
    支持不同时间粒度（日线/周线/月线）及不同市场的价格字段命名约定。

    复权逻辑与 AdjustmentEngine 完全一致:
    - 以 time_field 字段提取记录日期, 匹配 factors 中的 ex_date
    - 日线以外的频率（周线、月线）按记录所在日期向前查找最近因子

    Args:
        quotes:       行情列表 (日线/周线/月线均可), 每条须含 time_field 字段
        factors:      复权因子事件列表, 来自 adjustment_factors 表
        adjust_type:  'qfq'(前复权) / 'hfq'(后复权) / 'none'(不复权)
        time_field:   时间字段名 (日线='time', 周线/月线视实现而定)
        price_fields: 需调整的价格字段名元组
        volume_fields:需反向调整的成交量字段名元组
        exclude_reference_price_adjustments: 是否排除交易所参考价调整（回测原股东真实回报口径）

    Returns:
        复权后的行情列表 (新列表, 不修改原数据)

    使用示例:
        # 日线复权 (标准)
        adjusted = adjust_quotes(daily_quotes, factors, adjust_type='qfq')

        # 周线复权 (预留接口, 时间字段名为 'week_start')
        adjusted = adjust_quotes(
            weekly_quotes, factors,
            adjust_type='qfq',
            time_field='week_start',   # 周线记录使用周起始日期
        )

        # 月线复权 (预留接口)
        adjusted = adjust_quotes(
            monthly_quotes, factors,
            adjust_type='qfq',
            time_field='month_start',  # 月线记录使用月起始日期
        )

        # 港股/美股 (自定义价格字段, 无成交量反向调整)
        adjusted = adjust_quotes(
            hk_quotes, factors,
            price_fields=('open', 'high', 'low', 'close', 'adj_close'),
            volume_fields=(),
        )
    """
    if not quotes:
        return []

    # 若使用非默认 time_field, 临时转换为引擎期望的 'time' 字段
    if time_field != "time":
        normalized = []
        for q in quotes:
            nq = q.copy()
            nq["time"] = nq.pop(time_field, None)
            normalized.append(nq)
        adjusted = AdjustmentEngine.apply_adjustment(
            normalized,
            factors,
            adjust_type,
            price_fields,
            volume_fields,
            exclude_reference_price_adjustments=exclude_reference_price_adjustments,
        )
        # 还原 time_field 字段名
        result = []
        for adj_q, orig_q in zip(adjusted, quotes):
            rq = adj_q.copy()
            rq[time_field] = rq.pop("time", orig_q.get(time_field))
            result.append(rq)
        return result
    else:
        return AdjustmentEngine.apply_adjustment(
            quotes,
            factors,
            adjust_type,
            price_fields,
            volume_fields,
            exclude_reference_price_adjustments=exclude_reference_price_adjustments,
        )
