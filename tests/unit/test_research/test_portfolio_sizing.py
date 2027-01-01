"""Unit tests for institutional position sizing and risk-control constraint layer."""

from __future__ import annotations

import pytest

from research.portfolio import (
    AssetSignalInput,
    BlackLittermanView,
    PositionSizingRequest,
    RiskConstraints,
    size_portfolio,
)


def test_fractional_kelly_binary_uncertainty_shrinkage_and_negative_edge():
    res = size_portfolio(
        PositionSizingRequest(
            method="fractional_kelly",
            kelly_fraction=0.5,
            uncertainty_aversion=1.0,
            assets=[
                AssetSignalInput(
                    asset_id="A",
                    win_probability=0.60,
                    win_loss_ratio=2.0,
                    probability_ci_width=0.25,  # shrink = 1 / (1 + 1*0.25*4) = 0.5
                ),
                AssetSignalInput(
                    asset_id="B",
                    win_probability=0.30,
                    win_loss_ratio=1.0,  # negative edge -> clamped to 0
                ),
            ],
            constraints=RiskConstraints(long_only=True, max_single_weight=1.0, max_gross_exposure=1.0),
        )
    )
    # Full Kelly for A: (0.6*2 - 0.4)/2 = 0.4; half Kelly = 0.2; shrink 0.5 -> 0.1
    assert res.raw_weights["A"] == pytest.approx(0.10, abs=1e-6)
    assert res.target_weights["A"] == pytest.approx(0.10, abs=1e-6)
    assert res.target_weights["B"] == pytest.approx(0.0, abs=1e-9)
    assert res.uncertainty_shrinkage["A"] == pytest.approx(0.5, abs=1e-6)
    assert res.cash_weight == pytest.approx(0.90, abs=1e-6)


def test_volatility_target_hits_target_vol():
    cov = [
        [0.04, 0.0],
        [0.0, 0.16],
    ]
    res = size_portfolio(
        PositionSizingRequest(
            method="volatility_target",
            target_annual_vol=0.10,
            assets=[
                AssetSignalInput(asset_id="LOW_VOL", volatility=0.20),
                AssetSignalInput(asset_id="HIGH_VOL", volatility=0.40),
            ],
            covariance_matrix=cov,
            constraints=RiskConstraints(max_single_weight=1.0, max_gross_exposure=2.0),
        )
    )
    assert res.target_weights["LOW_VOL"] == pytest.approx(2.0 * res.target_weights["HIGH_VOL"], rel=1e-5)
    assert res.portfolio_ex_ante_vol == pytest.approx(0.10, abs=1e-4)


def test_risk_parity_equalizes_risk_contributions():
    cov = [
        [0.04, 0.015, 0.005],
        [0.015, 0.09, 0.012],
        [0.005, 0.012, 0.16],
    ]
    res = size_portfolio(
        PositionSizingRequest(
            method="risk_parity",
            assets=[
                AssetSignalInput(asset_id="EQ1"),
                AssetSignalInput(asset_id="EQ2"),
                AssetSignalInput(asset_id="EQ3"),
            ],
            covariance_matrix=cov,
            constraints=RiskConstraints(max_single_weight=1.0, max_gross_exposure=1.0),
        )
    )
    assert sum(res.target_weights.values()) == pytest.approx(1.0, abs=1e-6)
    for rc in res.risk_contribution_pct.values():
        assert rc == pytest.approx(1.0 / 3.0, abs=1e-3)


def test_black_litterman_blends_equilibrium_and_views():
    cov = [
        [0.04, 0.01],
        [0.01, 0.09],
    ]
    no_view = size_portfolio(
        PositionSizingRequest(
            method="black_litterman",
            assets=[
                AssetSignalInput(asset_id="A", market_weight=0.6),
                AssetSignalInput(asset_id="B", market_weight=0.4),
            ],
            covariance_matrix=cov,
            constraints=RiskConstraints(max_single_weight=1.0, max_gross_exposure=1.0),
        )
    )
    assert no_view.target_weights["A"] == pytest.approx(0.6, abs=1e-3)
    assert no_view.target_weights["B"] == pytest.approx(0.4, abs=1e-3)

    with_view = size_portfolio(
        PositionSizingRequest(
            method="black_litterman",
            assets=[
                AssetSignalInput(asset_id="A", market_weight=0.6),
                AssetSignalInput(asset_id="B", market_weight=0.4),
            ],
            covariance_matrix=cov,
            bl_views=[
                BlackLittermanView(
                    name="B_outperforms",
                    weights={"B": 1.0, "A": -1.0},
                    expected_return=0.10,
                    confidence=0.8,
                )
            ],
            constraints=RiskConstraints(max_single_weight=1.0, max_gross_exposure=1.0),
        )
    )
    assert with_view.posterior_returns["B"] > with_view.equilibrium_returns["B"]
    assert with_view.target_weights["B"] > no_view.target_weights["B"]


def test_risk_constraints_enforce_st_block_sector_cap_drawdown_and_turnover():
    res = size_portfolio(
        PositionSizingRequest(
            method="fractional_kelly",
            kelly_fraction=1.0,
            assets=[
                AssetSignalInput(asset_id="ST_BLOCK", sector="tech", win_probability=0.8, win_loss_ratio=2.0, is_st=True),
                AssetSignalInput(asset_id="T1", sector="tech", win_probability=0.8, win_loss_ratio=2.0),
                AssetSignalInput(asset_id="T2", sector="tech", win_probability=0.8, win_loss_ratio=2.0),
                AssetSignalInput(asset_id="FIN1", sector="fin", win_probability=0.75, win_loss_ratio=2.0),
            ],
            current_weights={"ST_BLOCK": 0.0, "T1": 0.15, "T2": 0.15, "FIN1": 0.10},
            constraints=RiskConstraints(
                max_single_weight=0.25,
                max_sector_weight=0.35,
                max_gross_exposure=1.0,
                current_drawdown=0.175,  # midpoint between 0.10 and 0.25 -> scale 0.5
                drawdown_soft_limit=0.10,
                drawdown_hard_limit=0.25,
                min_exposure_floor=0.0,
                block_st_positions=True,
                min_trade_threshold=0.01,
            ),
        )
    )
    assert res.target_weights["ST_BLOCK"] == 0.0
    assert res.drawdown_scale_factor == pytest.approx(0.5, abs=1e-4)
    assert res.gross_exposure <= 0.5 + 1e-6
    assert res.sector_exposures["tech"] <= 0.35 + 1e-6
    assert all(w <= 0.25 + 1e-6 for w in res.target_weights.values())
    assert "st_or_limit_blocked:ST_BLOCK" in res.binding_constraints
    assert any(c.startswith("drawdown_throttle:") for c in res.binding_constraints)
    assert "max_sector_weight:tech" in res.binding_constraints
    assert "max_gross_exposure" in res.binding_constraints
    assert res.turnover is not None and res.turnover > 0.0
    assert res.cash_weight == pytest.approx(1.0 - res.net_exposure, abs=1e-6)


def test_singular_covariance_is_regularized_without_crashing():
    singular_cov = [
        [0.04, 0.04],
        [0.04, 0.04],
    ]
    res = size_portfolio(
        PositionSizingRequest(
            method="risk_parity",
            assets=[AssetSignalInput(asset_id="X"), AssetSignalInput(asset_id="Y")],
            covariance_matrix=singular_cov,
            constraints=RiskConstraints(max_single_weight=1.0, max_sector_weight=1.0),
        )
    )
    assert "covariance_ridge_regularized" in res.warnings
    assert sum(res.target_weights.values()) == pytest.approx(1.0, abs=1e-6)
    assert res.raw_weights["X"] == pytest.approx(0.5, abs=1e-4)
