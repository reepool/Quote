"""Optional per-business-run admission at the gateway's physical send boundary."""

from __future__ import annotations

import json
import math
import threading
import time
from collections.abc import Mapping
from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path
from typing import Any

from .errors import LlmConfigurationError, LlmDeadlineExceededError
from .models import LlmUsage


@dataclass(frozen=True)
class LogicalRecoveryPolicy:
    """Card-scoped recovery limit. Absent on the public budget.

    A recovery is any physical send after the first send of the same logical
    request: same-source retry, schema repair, or a failover that minted a new
    request id. The public client does not assume a card's numeric cap.
    """

    max_recoveries: int
    max_per_logical_request: int = 1

    def __post_init__(self) -> None:
        if self.max_recoveries < 1 or self.max_per_logical_request < 1:
            raise ValueError("recovery policy requires positive limits")


@dataclass(frozen=True)
class LlmPrice:
    """Frozen CNY prices per million tokens, with the original billing basis."""

    input_cny_per_million: Decimal
    output_cny_per_million: Decimal
    basis: str
    context_tokens: int

    def __post_init__(self):
        if not self.basis.strip() or self.context_tokens < 1:
            raise ValueError("price basis and context limit are required")
        for value in (self.input_cny_per_million, self.output_cny_per_million):
            if not value.is_finite() or value < 0:
                raise ValueError("token prices must be finite and nonnegative")

    def cost(self, inputs: int, outputs: int) -> Decimal:
        return (
            inputs * self.input_cny_per_million + outputs * self.output_cny_per_million
        ) / 1_000_000


STRICT_BILLING = "strict"
DEVELOPMENT_UNPRICED_BILLING = "development_unpriced"
DEVELOPMENT_PAYLOAD_BYTE_LIMIT = 65_536
DEVELOPMENT_MAX_OUTPUT_TOKENS = 4_000
WORKPAPER_DEVELOPMENT_MAX_OUTPUT_TOKENS = 327_680
# Half of the 120000 development ledger. One unknown failure can be resent once.
# This is not a payload cap; DEVELOPMENT_PAYLOAD_BYTE_LIMIT remains the hard cap.
DEVELOPMENT_RECOVERY_RESERVATION = 60_000
# Earlier four-slot tactic. New reading plans use DEVELOPMENT_RECOVERY_RESERVATION.
RECOVERY_ATTEMPT_RESERVE = 30_000


def _recovery_block(
    history: list[Mapping[str, Any]],
    logical_id: str,
    policy: LogicalRecoveryPolicy | None,
    source_label: str | None = None,
) -> str | None:
    """Return a refusal reason when this send would exceed the card policy.

    The first send of a logical request is the primary request. Every later
    physical send of that same id is one recovery, whether it stays on the
    same source, switches source, repairs a schema, or resets the attempt
    number to 1. The third send of that id is refused for that request only.
    """
    if policy is None:
        return None
    del source_label
    counts: dict[str, int] = {}
    recoveries = 0
    for item in history:
        key = str(item.get("logical_request_id") or item.get("request_id") or "")
        if not key:
            continue
        counts[key] = counts.get(key, 0) + 1
        if counts[key] > 1:
            recoveries += 1
    used = counts.get(logical_id, 0)
    if used >= 1 + policy.max_per_logical_request:
        return "logical_recovery_already_used"
    if used >= 1 and recoveries >= policy.max_recoveries:
        return "card_recovery_exhausted"
    return None


class LlmRunBudget:
    """One deadline and ledger shared by every retry, repair and routed source.

    Unknown usage retains its complete reservation. UTF-8 payload bytes plus
    framing are a deliberately conservative token bound; this is not a model
    tokenizer or a performance estimate. No pricing or route is guessed.

    ``development_unpriced`` is the single B1 first-observation exception: a
    source without a frozen price can still be sent. Its fee stays unknown and
    is not treated as zero. Strict mode still refuses an unpriced source.
    """

    def __init__(
        self,
        *,
        deadline: float,
        prices: Mapping[tuple[str, str], LlmPrice],
        max_tokens: int = 120_000,
        max_requests: int = 16,
        max_cost_cny: Decimal = Decimal(10),
        ledger_path: Path | None = None,
        billing_mode: str = STRICT_BILLING,
        recovery_policy: LogicalRecoveryPolicy | None = None,
        prior_logical_attempts: tuple[Mapping[str, Any], ...] | list[Mapping[str, Any]] = (),
        run_authorization: str | None = None,
    ):
        authorized_evidence = run_authorization == "company_profile_company_evidence.2026-10-22"
        authorized_workpaper = run_authorization == "company_profile_workpaper_development.2026-11-11"
        authorized_fulltext = run_authorization == "company_profile_fulltext_core.2026-10-22"
        authorized_b2 = run_authorization == "company_profile_b2_cross_industry.2026-10-23"
        authorized_s1 = run_authorization == "company_profile_s1_regression.2026-10-26"
        authorized_core = run_authorization == "company_profile_b2_core_closeout.2026-10-25"
        authorized_company = run_authorization == "company_profile_company_core.2026-10-21"
        authorized_repair = run_authorization == "company_profile_repair.2026-10-21"
        authorized_f1 = run_authorization == "company_profile_f1.2026-10-20"
        authorized_e2 = run_authorization == "company_profile_e2.2026-10-20"
        authorized_e1 = run_authorization == "company_profile_e1.2026-10-20"
        authorized_s16 = run_authorization == "company_profile_s16_core.2026-10-30"
        authorized_s17 = run_authorization == "company_profile_s17_continue.2026-10-31"
        authorized_s19 = run_authorization == "company_profile_s19_core.2026-10-31"
        authorized_s20 = run_authorization == "company_profile_s20_draft.2026-10-31"
        authorized_s21 = run_authorization == "company_profile_s21_closeout.2026-10-31"
        authorized_s22 = run_authorization == "company_profile_s22_core.2026-10-31"
        authorized_s23 = run_authorization == "company_profile_s23_chapter.2026-11-01"
        authorized_s27 = (
            run_authorization == "company_profile_s27_offline_diagnostic.2026-11-01"
        )
        authorized_s35 = run_authorization == "company_profile_s35_observation.2026-11-04"
        authorized_s38 = run_authorization == "company_profile_s38_observation.2026-11-05"
        authorized_s41 = run_authorization == "company_profile_s41_observation.2026-11-06"
        authorized_s32 = run_authorization == "company_profile_s32_regression.2026-11-03"
        authorized_s31 = run_authorization == "company_profile_s31_coverage.2026-11-03"
        authorized_s30 = run_authorization == "company_profile_s30_observation.2026-11-02"
        authorized_s28 = run_authorization == "company_profile_s28_observation.2026-11-01"
        if authorized_workpaper:
            token_cap, request_cap, cost_cap = 15_000_000, 192, Decimal(5000)
        elif authorized_s41 or authorized_s38 or authorized_s35 or authorized_s32:
            token_cap, request_cap, cost_cap = 120_000, 16, Decimal(10)
        elif authorized_s31:
            token_cap, request_cap, cost_cap = 40_000, 4, Decimal(10)
        elif authorized_s30 or authorized_s28:
            token_cap, request_cap, cost_cap = 240_000, 16, Decimal(10)
        elif authorized_s27:
            token_cap, request_cap, cost_cap = 480_000, 32, Decimal(10)
        elif authorized_s23:
            token_cap, request_cap, cost_cap = 120_000, 16, Decimal(10)
        elif authorized_s22:
            token_cap, request_cap, cost_cap = 40_000, 4, Decimal(10)
        elif authorized_s21:
            token_cap, request_cap, cost_cap = 80_000, 8, Decimal(20)
        elif authorized_s19 or authorized_s20:
            token_cap, request_cap, cost_cap = 120_000, 16, Decimal(20)
        elif authorized_s17:
            token_cap, request_cap, cost_cap = 115_000, 20, Decimal(40)
        elif authorized_s16:
            token_cap, request_cap, cost_cap = 400_000, 40, Decimal(40)
        elif authorized_s1:
            token_cap, request_cap, cost_cap = 1_200_000, 96, Decimal(50)
        elif authorized_core:
            token_cap, request_cap, cost_cap = 5_400_000, 208, Decimal(200)
        elif authorized_b2:
            token_cap, request_cap, cost_cap = 3_600_000, 160, Decimal(200)
        elif authorized_fulltext:
            token_cap, request_cap, cost_cap = 2_000_000, 64, Decimal(100)
        elif authorized_evidence:
            token_cap, request_cap, cost_cap = 400_000, 24, Decimal(50)
        elif authorized_company:
            token_cap, request_cap, cost_cap = 400_000, 40, Decimal(50)
        elif authorized_repair:
            token_cap, request_cap, cost_cap = 153_695, 23, Decimal(10)
        elif authorized_f1:
            token_cap, request_cap, cost_cap = 90_000, 13, Decimal(10)
        elif authorized_e2:
            token_cap, request_cap, cost_cap = 180_000, 20, Decimal(10)
        elif authorized_e1:
            token_cap, request_cap, cost_cap = 240_000, 24, Decimal(10)
        else:
            token_cap, request_cap, cost_cap = 120_000, 16, Decimal(10)
        e2_shaped = (
            (max_tokens > 120_000 or max_requests > 16)
            and max_tokens <= 180_000
            and max_requests <= 20
        )
        if authorized_e1 and e2_shaped:
            raise ValueError("invalid bounded run limits")
        if (
            not math.isfinite(deadline)
            or not 0 < max_tokens <= token_cap
            or not 0 < max_requests <= request_cap
        ):
            raise ValueError("invalid bounded run limits")
        if not max_cost_cny.is_finite() or not 0 < max_cost_cny <= cost_cap:
            raise ValueError("invalid run cost limit")
        if billing_mode not in {STRICT_BILLING, DEVELOPMENT_UNPRICED_BILLING}:
            raise ValueError("unknown billing mode")
        self.deadline = deadline
        self.run_authorization = run_authorization
        self.prices = dict(prices)
        self.max_tokens = max_tokens
        self.max_requests = max_requests
        self.max_cost_cny = max_cost_cny
        self.ledger_path = ledger_path
        self.billing_mode = billing_mode
        self.recovery_policy = recovery_policy
        self.prior_logical_attempts = [dict(item) for item in prior_logical_attempts]
        self.attempts: list[dict[str, Any]] = []
        self._lock = threading.RLock()
        self._stopped: str | None = None
        self._denied_request: dict[str, Any] | None = None
        self._recovery_closed = False

    def cancel(self, reason: str = "run_cancelled") -> None:
        with self._lock:
            self._stopped = reason
            self._persist()

    def _persist(self) -> None:
        if self.ledger_path is not None:
            temporary = self.ledger_path.with_suffix(".pending")
            temporary.write_text(
                json.dumps(self.snapshot(), ensure_ascii=False, indent=2),
                encoding="utf-8",
            )
            temporary.replace(self.ledger_path)

    def remaining(self) -> float:
        with self._lock:
            if self._stopped:
                raise LlmDeadlineExceededError(self._stopped)
            return self.remaining_time()

    def remaining_time(self) -> float:
        """Allow partial query/export after resource exhaustion, within the deadline."""
        value = self.deadline - time.monotonic()
        if value <= 0:
            raise LlmDeadlineExceededError("business entry deadline exhausted")
        return value

    def reserve(
        self,
        *,
        resource: str,
        model: str,
        profile: str,
        payload: Mapping[str, Any],
        request_id: str,
        attempt: int,
        logical_request_id: str | None = None,
        source_label: str | None = None,
    ) -> int:
        with self._lock:
            self.remaining()
            price = self.prices.get((resource, model))
            if price is None and self.billing_mode != DEVELOPMENT_UNPRICED_BILLING:
                raise LlmConfigurationError(
                    "physical source/model has no frozen billing basis"
                )
            output = payload.get("max_completion_tokens", payload.get("max_tokens"))
            if isinstance(output, bool) or not isinstance(output, int) or output <= 0:
                raise LlmConfigurationError(
                    "physical budget requires a bounded maximum output"
                )
            payload_bytes = len(
                json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode(
                    "utf-8"
                )
            )
            inputs = payload_bytes + 256
            tokens = inputs + output
            priced = price is not None
            cost = price.cost(inputs, output) if priced else None
            used_tokens = sum(x["charged_tokens"] for x in self.attempts)
            known_costs = [
                Decimal(x["charged_cost_cny"])
                for x in self.attempts
                if x["charged_cost_cny"] != "unknown"
            ]
            cost_known = priced and len(known_costs) == len(self.attempts)
            used_cost = sum(known_costs, Decimal(0)) if cost_known else None
            context_exceeded = priced and tokens > price.context_tokens
            payload_limit = (
                1_000_000
                if self.run_authorization == "company_profile_workpaper_development.2026-11-11"
                else 60_000
                if self.run_authorization
                in {
                    "company_profile_company_evidence.2026-10-22",
                    "company_profile_fulltext_core.2026-10-22",
                    "company_profile_b2_cross_industry.2026-10-23",
                    "company_profile_b2_core_closeout.2026-10-25",
                    "company_profile_s1_regression.2026-10-26",
                }
                else DEVELOPMENT_PAYLOAD_BYTE_LIMIT
            )
            payload_exceeded = self.billing_mode == DEVELOPMENT_UNPRICED_BILLING and (
                payload_bytes > payload_limit
                or output > (
                    WORKPAPER_DEVELOPMENT_MAX_OUTPUT_TOKENS
                    if self.run_authorization == "company_profile_workpaper_development.2026-11-11"
                    else DEVELOPMENT_MAX_OUTPUT_TOKENS
                )
            )
            logical_id = str(logical_request_id or request_id)
            if self._recovery_closed:
                blocked = "card_recovery_exhausted"
            else:
                blocked = _recovery_block(
                    [*self.prior_logical_attempts, *self.attempts],
                    logical_id,
                    self.recovery_policy,
                    source_label,
                )
            if blocked is not None:
                # A card-level recovery refusal ends every later send in this entry.
                if blocked == "card_recovery_exhausted":
                    self._recovery_closed = True
                self._denied_request = {
                    "request_id": request_id,
                    "logical_request_id": logical_id,
                    "attempt": attempt,
                    "payload_utf8_bytes": payload_bytes,
                    "reason": blocked,
                }
                self._persist()
                raise LlmDeadlineExceededError(blocked)
            if payload_exceeded:
                self._denied_request = {
                    "request_id": request_id,
                    "payload_utf8_bytes": payload_bytes,
                    "reserved_input_tokens": inputs,
                    "reserved_output_tokens": output,
                    "required_tokens": tokens,
                    "reason": "payload_not_admitted",
                }
                self._persist()
                raise LlmDeadlineExceededError("payload_not_admitted")
            if (
                context_exceeded
                or len(self.attempts) >= self.max_requests
                or used_tokens + tokens > self.max_tokens
                or (
                    cost_known
                    and used_cost is not None
                    and cost is not None
                    and used_cost + cost > self.max_cost_cny
                )
            ):
                self._stopped = "physical_request_token_context_or_cost_budget_exhausted"
                self._denied_request = {
                    "request_id": request_id,
                    "payload_utf8_bytes": payload_bytes,
                    "reserved_input_tokens": inputs,
                    "reserved_output_tokens": output,
                    "required_tokens": tokens,
                    "remaining_tokens": self.max_tokens - used_tokens,
                    "required_cost_cny": str(cost) if cost is not None else "unknown",
                    "remaining_cost_cny": (
                        str(self.max_cost_cny - used_cost)
                        if used_cost is not None
                        else "unknown"
                    ),
                    "context_tokens": price.context_tokens if priced else None,
                    "remaining_requests": self.max_requests - len(self.attempts),
                }
                self._persist()
                raise LlmDeadlineExceededError(self._stopped)
            ticket = len(self.attempts)
            self.attempts.append(
                {
                    "sequence": ticket + 1,
                    "request_id": request_id,
                    "logical_request_id": logical_id,
                    "source_label": source_label,
                    "attempt": attempt,
                    "profile": profile,
                    "provider_resource": resource,
                    "model": model,
                    "reserved_input_tokens": inputs,
                    "reserved_output_tokens": output,
                    "charged_tokens": tokens,
                    "charged_cost_cny": str(cost) if cost is not None else "unknown",
                    "usage": None,
                    "status": "reserved",
                    "billing_basis": (
                        price.basis if priced else "unpriced_development_observation"
                    ),
                    "cost_status": "priced" if priced else "unknown",
                }
            )
            self._persist()
            return ticket

    def settle(
        self,
        ticket: int,
        usage: LlmUsage | None,
        *,
        status: str,
        status_code: int | None = None,
        finish_reason: str | None = None,
        stream_summary: Mapping[str, Any] | None = None,
    ) -> None:
        with self._lock:
            item = self.attempts[ticket]
            item["status"] = status
            if status_code is not None and not isinstance(status_code, bool):
                item["http_status_code"] = int(status_code)
            if finish_reason:
                item["finish_reason"] = finish_reason
            if stream_summary:
                item["stream_summary"] = dict(stream_summary)
            if usage is not None:
                usage_payload: dict[str, Any] = {
                    "input_tokens": usage.input_tokens,
                    "output_tokens": usage.output_tokens,
                    "total_tokens": usage.total_tokens,
                }
                if usage.cached_tokens is not None:
                    usage_payload["cached_tokens"] = usage.cached_tokens
                if usage.reasoning_tokens is not None:
                    usage_payload["reasoning_tokens"] = usage.reasoning_tokens
                item["usage"] = usage_payload
            values = (
                (usage.input_tokens, usage.output_tokens, usage.total_tokens)
                if usage
                else ()
            )
            has_streamed_output = bool(
                stream_summary
                and (
                    int(stream_summary.get("content_chars") or 0) > 0
                    or int(stream_summary.get("reasoning_chars") or 0) > 0
                    or bool(stream_summary.get("reasoning_present"))
                )
            )
            http_rejected_no_inference = (
                status == "http_failure"
                and status_code is not None
                and not isinstance(status_code, bool)
                and int(status_code) in {429, 503}
                and usage is None
                and not has_streamed_output
            )
            price = self.prices.get((item["provider_resource"], item["model"]))
            if (
                price is not None
                and len(values) == 3
                and all(
                    isinstance(x, int) and not isinstance(x, bool) and x >= 0
                    for x in values
                )
                and usage.total_tokens >= usage.input_tokens + usage.output_tokens
            ):
                # Any extra reported tokens are conservatively priced at the higher rate.
                extra = usage.total_tokens - usage.input_tokens - usage.output_tokens
                cost = (
                    price.cost(usage.input_tokens, usage.output_tokens)
                    + extra
                    * max(price.input_cny_per_million, price.output_cny_per_million)
                    / 1_000_000
                )
                item["charged_tokens"] = usage.total_tokens
                item["charged_cost_cny"] = str(cost)
                item["cost_status"] = "priced"
            elif (
                len(values) == 3
                and all(
                    isinstance(x, int) and not isinstance(x, bool) and x >= 0
                    for x in values
                )
                and usage is not None
                and usage.total_tokens >= usage.input_tokens + usage.output_tokens
            ):
                item["charged_tokens"] = usage.total_tokens
                item["charged_cost_cny"] = "unknown"
                item["cost_status"] = "unknown"
            elif http_rejected_no_inference:
                item["usage_status"] = "http_rejected_no_inference"
                item["charged_tokens"] = 0
                item["charged_cost_cny"] = "0"
                item["cost_status"] = "zero_inference"
            else:
                item["usage_status"] = "unknown_reserved"
            known_costs = [
                Decimal(x["charged_cost_cny"])
                for x in self.attempts
                if x["charged_cost_cny"] != "unknown"
            ]
            cost_exceeded = (
                len(known_costs) == len(self.attempts)
                and sum(known_costs, Decimal(0)) > self.max_cost_cny
            )
            if (
                sum(x["charged_tokens"] for x in self.attempts) > self.max_tokens
                or cost_exceeded
            ):
                self._stopped = "provider_usage_exceeded_reserved_run_budget"
                self._persist()
                raise LlmDeadlineExceededError(self._stopped)
            self._persist()

    def note_response_diagnosis(
        self,
        *,
        error_code: str,
        finish_reason: str | None = None,
        stream_summary: Mapping[str, Any] | None = None,
    ) -> None:
        """Attach the response diagnosis without clearing charged usage."""
        with self._lock:
            if not self.attempts:
                return
            item = self.attempts[-1]
            item["error_code"] = error_code
            if finish_reason:
                item["finish_reason"] = finish_reason
            if stream_summary:
                item["stream_summary"] = dict(stream_summary)
            self._persist()

    def note_source_error(self, *, source_label: str, error_code: str) -> None:
        """Record why a physical send failed. The ledger itself is not cleared."""
        with self._lock:
            for item in reversed(self.attempts):
                if item.get("source_label") != source_label:
                    continue
                if item.get("status") not in {
                    "reserved",
                    "http_failure",
                    "failed",
                    "failed_or_cancelled",
                }:
                    continue
                item["error_code"] = error_code
                self._persist()
                return

    def hard_excluded_source_labels(self) -> set[str]:
        """Authentication and configuration failures stay out of later requests.

        A timeout or an empty response does not. A later success clears the ban.
        """
        hard = {"authentication_error", "configuration_error"}
        latest: dict[str, str] = {}
        for item in [*self.prior_logical_attempts, *self.attempts]:
            label = str(item.get("source_label") or "")
            if not label:
                continue
            if item.get("status") == "success":
                latest[label] = "success"
                continue
            code = item.get("error_code")
            if code in hard:
                latest[label] = str(code)
            elif item.get("status") in {"http_failure", "failed", "failed_or_cancelled"}:
                if latest.get(label) not in hard:
                    latest[label] = "transient"
        return {label for label, state in latest.items() if state in hard}

    def failed_source_labels(self) -> set[str]:
        """Sources that already failed in this card. Successes stay eligible."""
        labels = set()
        for item in [*self.prior_logical_attempts, *self.attempts]:
            if item.get("status") not in {
                "http_failure",
                "failed",
                "failed_or_cancelled",
            }:
                continue
            label = item.get("source_label")
            if label:
                labels.add(str(label))
        return labels

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            known_costs = [
                Decimal(x["charged_cost_cny"])
                for x in self.attempts
                if x["charged_cost_cny"] != "unknown"
            ]
            cost_known = len(known_costs) == len(self.attempts)
            reported_cached = 0
            reported_reasoning = 0
            http_rejected_no_inference_count = 0
            pool_source_summary: dict[str, dict[str, Any]] = {}
            for attempt in self.attempts:
                usage_obj = attempt.get("usage")
                if isinstance(usage_obj, Mapping):
                    if isinstance(usage_obj.get("cached_tokens"), int):
                        reported_cached += usage_obj["cached_tokens"]
                    if isinstance(usage_obj.get("reasoning_tokens"), int):
                        reported_reasoning += usage_obj["reasoning_tokens"]
                if attempt.get("usage_status") == "http_rejected_no_inference":
                    http_rejected_no_inference_count += 1
                label = str(attempt.get("source_label") or attempt.get("model") or "unknown")
                entry = pool_source_summary.setdefault(
                    label,
                    {
                        "attempts": 0,
                        "successes": 0,
                        "http_failures": 0,
                        "http_rejected_no_inference": 0,
                        "other_failures": 0,
                        "http_status_codes": [],
                    },
                )
                entry["attempts"] += 1
                st = attempt.get("status")
                if st == "success":
                    entry["successes"] += 1
                elif st == "http_failure":
                    entry["http_failures"] += 1
                    if attempt.get("usage_status") == "http_rejected_no_inference":
                        entry["http_rejected_no_inference"] += 1
                    code = attempt.get("http_status_code")
                    if isinstance(code, int) and code not in entry["http_status_codes"]:
                        entry["http_status_codes"].append(code)
                        entry["http_status_codes"].sort()
                elif st in {"failed", "failed_or_cancelled"}:
                    entry["other_failures"] += 1
            return {
                "physical_requests": len(self.attempts),
                "charged_tokens": sum(x["charged_tokens"] for x in self.attempts),
                "charged_cost_cny": (
                    str(sum(known_costs, Decimal(0))) if cost_known else "unknown"
                ),
                "cost_status": "priced" if cost_known else "unknown",
                "billing_mode": self.billing_mode,
                "token_reservation_method": "utf8_payload_bytes_plus_256_framing",
                "reported_cached_tokens": reported_cached,
                "reported_reasoning_tokens": reported_reasoning,
                "http_rejected_no_inference_count": http_rejected_no_inference_count,
                "pool_source_summary": pool_source_summary,
                "stopped_reason": self._stopped,
                "denied_request": self._denied_request,
                "attempts": [dict(x) for x in self.attempts],
            }
