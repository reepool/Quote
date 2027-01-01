"""Sequential binary log-odds and multi-hypothesis discrete Bayesian updating."""

from __future__ import annotations

import math
from typing import Dict, List

from .contracts import (
    BayesianAuditStep,
    BayesianEvidenceItem,
    BayesianUpdateRequest,
    BayesianUpdateResult,
)


def _clamp_prob(value: float, eps: float) -> float:
    return min(1.0 - eps, max(eps, float(value)))


def _logit(prob: float) -> float:
    return math.log(prob / (1.0 - prob))


def _sigmoid(value: float) -> float:
    if value >= 0.0:
        exp_neg = math.exp(-min(value, 700.0))
        return 1.0 / (1.0 + exp_neg)
    exp_pos = math.exp(max(value, -700.0))
    return exp_pos / (1.0 + exp_pos)


def _resolve_binary_lr(item: BayesianEvidenceItem, eps: float) -> float:
    if item.likelihood_ratio is not None:
        return float(item.likelihood_ratio)
    if item.p_e_given_h is None or item.p_e_given_not_h is None:
        raise ValueError(
            f"binary evidence '{item.name}' requires either likelihood_ratio or both "
            "p_e_given_h and p_e_given_not_h"
        )
    p_h = max(float(item.p_e_given_h), min(eps, 1e-9))
    p_not_h = max(float(item.p_e_given_not_h), min(eps, 1e-9))
    return p_h / p_not_h


def _run_binary_update(request: BayesianUpdateRequest) -> BayesianUpdateResult:
    eps = request.clamp_eps
    raw_prior = float(request.prior if request.prior is not None else 0.5)
    warnings: List[str] = []
    prior_clamped = _clamp_prob(raw_prior, eps)
    if prior_clamped != raw_prior:
        warnings.append("prior_clamped")

    current_prob = prior_clamped
    current_logit = _logit(current_prob)
    total_log_odds_delta = 0.0
    audit_trail: List[BayesianAuditStep] = []

    for idx, item in enumerate(request.evidence, start=1):
        raw_lr = _resolve_binary_lr(item, eps)
        effective_lr = raw_lr ** float(item.weight)
        step_delta = math.log(effective_lr) if effective_lr > 0.0 else -700.0
        before = current_prob
        next_logit = current_logit + step_delta
        unclamped_post = _sigmoid(next_logit)
        after = _clamp_prob(unclamped_post, eps)
        if after != unclamped_post:
            warnings.append(f"posterior_clamped_step_{idx}")
        current_prob = after
        current_logit = _logit(after)
        total_log_odds_delta += step_delta
        audit_trail.append(
            BayesianAuditStep(
                step=idx,
                name=item.name,
                weight=float(item.weight),
                raw_lr=round(raw_lr, 8),
                effective_lr=round(effective_lr, 8),
                log_odds_delta=round(step_delta, 8),
                prior_before=round(before, 8),
                posterior_after=round(after, 8),
            )
        )

    clamped_delta = max(-700.0, min(700.0, total_log_odds_delta))
    total_bf = math.exp(clamped_delta)
    return BayesianUpdateResult(
        mode="binary",
        prior=round(prior_clamped, 8),
        posterior=round(current_prob, 8),
        total_bayes_factor=round(total_bf, 8),
        log_odds_delta=round(total_log_odds_delta, 8),
        audit_trail=audit_trail,
        warnings=warnings,
    )


def _run_multi_hypothesis_update(
    request: BayesianUpdateRequest,
) -> BayesianUpdateResult:
    eps = request.clamp_eps
    raw_priors = dict(request.priors or {})
    if any(float(v) < 0.0 for v in raw_priors.values()):
        raise ValueError("hypothesis priors must be non-negative")
    prior_sum = sum(float(v) for v in raw_priors.values())
    if prior_sum <= 0.0:
        raise ValueError("sum of hypothesis priors must be positive")

    warnings: List[str] = []
    if abs(prior_sum - 1.0) > 1e-6:
        warnings.append("priors_renormalized")
    norm_priors: Dict[str, float] = {
        key: float(val) / prior_sum for key, val in raw_priors.items()
    }
    probs: Dict[str, float] = dict(norm_priors)
    audit_trail: List[BayesianAuditStep] = []

    for idx, item in enumerate(request.evidence, start=1):
        if item.hypothesis_likelihoods is None:
            raise ValueError(
                f"multi_hypothesis evidence '{item.name}' requires hypothesis_likelihoods"
            )
        before = {k: round(v, 8) for k, v in probs.items()}
        used_likelihoods: Dict[str, float] = {}
        unnorm: Dict[str, float] = {}
        for hyp, prior_p in probs.items():
            if hyp not in item.hypothesis_likelihoods:
                warnings.append(f"missing_likelihood_defaulted_neutral:{item.name}:{hyp}")
                raw_lik = 1.0
            else:
                raw_lik = float(item.hypothesis_likelihoods[hyp])
                if raw_lik < 0.0:
                    raise ValueError(
                        f"negative likelihood for hypothesis '{hyp}' in evidence '{item.name}'"
                    )
            used_likelihoods[hyp] = raw_lik
            safe_lik = max(raw_lik, min(eps, 1e-9))
            unnorm[hyp] = prior_p * (safe_lik ** float(item.weight))
        total = sum(unnorm.values())
        if total <= 0.0:
            raise ValueError(
                f"evidence '{item.name}' collapsed total posterior probability to zero"
            )
        probs = {hyp: val / total for hyp, val in unnorm.items()}
        audit_trail.append(
            BayesianAuditStep(
                step=idx,
                name=item.name,
                weight=float(item.weight),
                likelihoods=used_likelihoods,
                priors_before=before,
                posteriors_after={k: round(v, 8) for k, v in probs.items()},
            )
        )

    return BayesianUpdateResult(
        mode="multi_hypothesis",
        priors={k: round(v, 8) for k, v in norm_priors.items()},
        posteriors={k: round(v, 8) for k, v in probs.items()},
        total_bayes_factor=None,
        log_odds_delta=None,
        audit_trail=audit_trail,
        warnings=warnings,
    )


def update_bayesian_beliefs(request: BayesianUpdateRequest) -> BayesianUpdateResult:
    """Apply sequential Bayesian updating in binary log-odds or multi-hypothesis mode."""
    if request.mode == "binary":
        return _run_binary_update(request)
    return _run_multi_hypothesis_update(request)


__all__ = ["update_bayesian_beliefs"]
