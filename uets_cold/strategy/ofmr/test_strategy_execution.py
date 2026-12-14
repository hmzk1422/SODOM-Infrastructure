from uets_cold.strategy.ofmr.strategy import OfmrStrategy, TradeDecision


def test_target_uses_volatility_barrier_times_reward_risk_ratio() -> None:
    strategy = OfmrStrategy()
    strategy._predict_proba = lambda _: 1.0
    features = [0.0] * 15
    entry_price = 100.0

    decision, entry = strategy.update(features, 3_600_000, entry_price, 0.001)
    assert decision is TradeDecision.ENTER_LONG
    assert abs(entry["stop_price"] - 99.97) < 1e-12
    assert abs(entry["target_price"] - 100.3) < 1e-12

    decision, _ = strategy.update(features, 3_601_000, 100.1, 0.001)
    assert decision is TradeDecision.HOLD

    decision, result = strategy.update(features, 3_602_000, 100.31, 0.001)
    assert decision is TradeDecision.EXIT
    assert result["hit_target"]


def test_stop_uses_volatility_barrier_without_fixed_bps_floor() -> None:
    strategy = OfmrStrategy()
    strategy._predict_proba = lambda _: 1.0
    features = [0.0] * 15

    decision, _ = strategy.update(features, 3_600_000, 100.0, 0.001)
    assert decision is TradeDecision.ENTER_LONG

    decision, result = strategy.update(features, 3_601_000, 99.96, 0.001)
    assert decision is TradeDecision.EXIT
    assert result["hit_stop"]


def test_concurrency_cap_allows_multiple_lots_and_closes_only_triggered_lots() -> None:
    strategy = OfmrStrategy(max_concurrent_positions=2)
    strategy._predict_proba = lambda _: 1.0
    features = [0.0] * 15

    assert strategy.update(features, 3_600_000, 100.0, 0.001)[0] is TradeDecision.ENTER_LONG
    assert strategy.update(features, 3_601_000, 100.1, 0.002)[0] is TradeDecision.ENTER_LONG
    decision, info = strategy.update(features, 3_602_000, 100.1, 0.001)
    assert decision is TradeDecision.HOLD
    assert info["reason"] == "max_concurrent_positions"
    assert info["open_positions"] == 2

    decision, info = strategy.update(features, 3_603_000, 100.31, 0.001)
    assert decision is TradeDecision.EXIT
    assert len(info["closed_trades"]) == 1
    assert info["open_positions"] == 1


def test_zero_concurrency_cap_is_unbounded() -> None:
    strategy = OfmrStrategy(max_concurrent_positions=0)
    strategy._predict_proba = lambda _: 1.0
    features = [0.0] * 15

    decisions = [
        strategy.update(features, 3_600_000 + i * 1_000, 100.0, 0.001)[0]
        for i in range(3)
    ]

    assert decisions == [TradeDecision.ENTER_LONG] * 3
    assert len(strategy._open_trades) == 3


def test_closed_trade_reuses_its_slot_after_lockout_cooldown() -> None:
    strategy = OfmrStrategy(max_concurrent_positions=1, lockout_seconds=2.0)
    strategy._predict_proba = lambda _: 1.0
    features = [0.0] * 15

    assert strategy.update(features, 3_600_000, 100.0, 0.001)[0] is TradeDecision.ENTER_LONG
    assert strategy.update(features, 3_601_000, 100.31, 0.001)[0] is TradeDecision.EXIT
    decision, info = strategy.update(features, 3_602_000, 100.0, 0.001)
    assert decision is TradeDecision.HOLD
    assert info["reason"] == "max_concurrent_positions"
    assert strategy.update(features, 3_604_000, 100.0, 0.001)[0] is TradeDecision.ENTER_LONG
