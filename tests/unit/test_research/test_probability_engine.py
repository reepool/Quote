"""Unit tests for conditional probability and Bayesian updating engine."""

from __future__ import annotations

import math

import pytest

from research.probability import (
    BayesianEvidenceItem,
    BayesianUpdateRequest,
    ConditionalEventRequest,
    EventObservation,
    estimate_conditional_probability,
    norm_ppf_upper,
    update_bayesian_beliefs,
    wilson_score_interval,
)


def test_norm_ppf_and_wilson_score_interval_accuracy():
    z95 = norm_ppf_upper(0.95)
    assert z95 == pytest.approx(1.959964, abs=1e-5)
    z90 = norm_ppf_upper(0.90)
    assert z90 == pytest.approx(1.644854, abs=1e-5)

    low, high, z = wilson_score_interval(0, 10, confidence_level=0.95)
    assert z == pytest.approx(1.959964, abs=1e-5)
    assert low == pytest.approx(0.0, abs=1e-9)
    assert 0.25 < high < 0.30

    low_all, high_all, _ = wilson_score_interval(20, 20, confidence_level=0.95)
    assert 0.80 < low_all < 0.86
    assert high_all == pytest.approx(1.0, abs=1e-9)

    low_none, high_none, _ = wilson_score_interval(0, 0)
    assert low_none is None and high_none is None


def test_conditional_probability_deduplicates_overlaps_and_filters_future():
    observations = [
        # Cluster of 3 triggers within 20-day window: only 2026-01-01 accepted
        EventObservation(
            event_date="2026-01-01",
            outcome_date="2026-01-21",
            condition_met=True,
            target_occurred=True,
            forward_return=0.10,
            regime="expansion",
        ),
        EventObservation(
            event_date="2026-01-05",
            outcome_date="2026-01-25",
            condition_met=True,
            target_occurred=True,
            forward_return=0.08,
            regime="expansion",
        ),
        EventObservation(
            event_date="2026-01-10",
            outcome_date="2026-01-30",
            condition_met=True,
            target_occurred=True,
            forward_return=0.05,
            regime="expansion",
        ),
        # Next valid trigger >= 20 days later
        EventObservation(
            event_date="2026-02-01",
            outcome_date="2026-02-21",
            condition_met=True,
            target_occurred=False,
            forward_return=-0.04,
            regime="recession",
        ),
        # Non-condition baseline events
        EventObservation(
            event_date="2026-02-15",
            outcome_date="2026-03-07",
            condition_met=False,
            target_occurred=False,
            forward_return=-0.01,
            regime="recession",
        ),
        EventObservation(
            event_date="2026-03-01",
            outcome_date="2026-03-21",
            condition_met=False,
            target_occurred=False,
            forward_return=0.00,
            regime="expansion",
        ),
        # Future outcome exceeding as_of_date -> MUST be excluded
        EventObservation(
            event_date="2026-04-20",
            outcome_date="2026-05-10",
            condition_met=True,
            target_occurred=True,
            forward_return=0.25,
            regime="expansion",
        ),
    ]
    res = estimate_conditional_probability(
        ConditionalEventRequest(
            as_of_date="2026-05-01",
            observations=observations,
            horizon_days=20,
            min_separation_days=20,
            confidence_level=0.95,
            min_samples=5,
        )
    )
    assert res.excluded_future_events == 1
    assert res.raw_condition_count == 4
    assert res.effective_sample_size == 2
    assert res.dropped_overlapping_events == 2
    assert res.condition_success_count == 1
    assert res.conditional_probability == pytest.approx(0.5, abs=1e-6)
    assert res.base_rate == pytest.approx(3 / 6, abs=1e-6)
    assert res.lift == pytest.approx(1.0, abs=1e-6)
    assert res.ci_lower is not None and res.ci_upper is not None
    assert 0.0 < res.ci_lower < 0.5 < res.ci_upper < 1.0
    assert res.avg_win == pytest.approx(0.10, abs=1e-6)
    assert res.avg_loss == pytest.approx(0.04, abs=1e-6)
    assert res.payoff_ratio == pytest.approx(2.5, abs=1e-6)
    assert res.expectancy == pytest.approx(0.03, abs=1e-6)
    assert res.statistically_reliable is False
    assert "insufficient_sample_size" in res.warnings
    assert "expansion" in res.by_regime
    assert "recession" in res.by_regime
    assert res.data_available_cutoff == "2026-03-21"


def test_bayesian_binary_log_odds_with_evidence_weighting():
    req = BayesianUpdateRequest(
        mode="binary",
        prior=0.30,
        evidence=[
            BayesianEvidenceItem(
                name="earnings_beat",
                p_e_given_h=0.80,
                p_e_given_not_h=0.20,
                weight=1.0,
            ),
            BayesianEvidenceItem(
                name="correlated_momentum",
                likelihood_ratio=4.0,
                weight=0.5,  # effective LR = 2.0
            ),
        ],
    )
    res = update_bayesian_beliefs(req)
    assert res.mode == "binary"
    assert res.total_bayes_factor == pytest.approx(8.0, rel=1e-6)
    expected_post = (0.30 * 8.0) / (0.30 * 8.0 + 0.70)
    assert res.posterior == pytest.approx(expected_post, rel=1e-6)
    assert len(res.audit_trail) == 2
    assert res.audit_trail[0].raw_lr == pytest.approx(4.0, rel=1e-6)
    assert res.audit_trail[1].effective_lr == pytest.approx(2.0, rel=1e-6)
    assert res.log_odds_delta == pytest.approx(math.log(8.0), rel=1e-6)


def test_bayesian_binary_extreme_clamping():
    res = update_bayesian_beliefs(
        BayesianUpdateRequest(
            mode="binary",
            prior=0.0,
            evidence=[
                BayesianEvidenceItem(
                    name="extreme_bullish",
                    likelihood_ratio=1e12,
                    weight=1.0,
                )
            ],
            clamp_eps=1e-6,
        )
    )
    assert 0.0 < res.posterior < 1.0
    assert "prior_clamped" in res.warnings
    assert any(w.startswith("posterior_clamped_step_") for w in res.warnings)


def test_bayesian_multi_hypothesis_normalization():
    req = BayesianUpdateRequest(
        mode="multi_hypothesis",
        priors={"bull": 1.0, "base": 2.0, "bear": 1.0},  # normalized -> 0.25, 0.50, 0.25
        evidence=[
            BayesianEvidenceItem(
                name="pmi_surprise",
                hypothesis_likelihoods={"bull": 0.7, "base": 0.4, "bear": 0.1},
                weight=1.0,
            ),
            BayesianEvidenceItem(
                name="credit_expansion",
                hypothesis_likelihoods={"bull": 0.6, "base": 0.5, "bear": 0.2},
                weight=0.5,
            ),
        ],
    )
    res = update_bayesian_beliefs(req)
    assert res.mode == "multi_hypothesis"
    assert res.priors == {"bull": 0.25, "base": 0.5, "bear": 0.25}
    assert sum(res.posteriors.values()) == pytest.approx(1.0, abs=1e-6)
    assert res.posteriors["bull"] > res.posteriors["bear"]
    assert len(res.audit_trail) == 2
    assert "priors_renormalized" in res.warnings
