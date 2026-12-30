from datetime import datetime, timezone

import pytest

from crypto_platform.core.catalog import VenueType
from crypto_platform.core.events import DerivedMetrics, EnrichedMarketEvent, EventType, NormalizedMarketEvent
from crypto_platform.core.rules import AlertRule, ConditionType, Operator, RuleCondition, RuleScope, validate_rule_condition
from crypto_platform.workers.rules import RuleEngine


def build_event(
    price: float,
    *,
    event_type: EventType = EventType.TICKER,
    metrics: DerivedMetrics | None = None,
    listing_status: str | None = None,
    metadata: dict | None = None,
) -> EnrichedMarketEvent:
    return EnrichedMarketEvent(
        event=NormalizedMarketEvent(
            event_type=event_type,
            venue_id="binance",
            venue_type=VenueType.CEX,
            instrument_id="binance:btc-usdt",
            base_asset_id="btc",
            quote_asset_id="usdt",
            price=price,
            listing_status=listing_status,
            ts_source=datetime.now(timezone.utc),
            metadata=metadata or {},
        ),
        metrics=metrics or DerivedMetrics(),
    )


def test_rule_engine_matches_threshold() -> None:
    engine = RuleEngine()
    rule = AlertRule(
        name="BTC above 100k",
        condition=RuleCondition(type=ConditionType.PRICE_THRESHOLD, metric="price", operator=Operator.GTE, value=100000.0),
        cooldown=10,
    )
    result = engine.evaluate(rule, build_event(100500.0))
    assert result.matched is True
    assert result.measured_value == 100500.0


def test_valid_metadata_and_text_rules_and_legacy_values() -> None:
    event = build_event(5, metadata={"counter": 3, "label": "active", "details": {}})
    for condition in [
        RuleCondition(type=ConditionType.PRICE_THRESHOLD, operator=Operator.BETWEEN, lower=5, upper=5),
        RuleCondition(type=ConditionType.PRICE_THRESHOLD, metric="counter", value=2),
        RuleCondition(type=ConditionType.PRICE_THRESHOLD, metric="venue_id", operator=Operator.EQ, value="binance"),
    ]:
        validate_rule_condition(condition)
        assert RuleEngine().evaluate(AlertRule(name="Demo", condition=condition), event).matched

    for metric, threshold in [("price", "bad"), ("label", 1.0), ("details", 1.0)]:
        legacy = AlertRule.model_validate({
            "name": "Stored rule", "condition": {"type": "price_threshold", "metric": metric, "value": threshold},
        })
        assert not RuleEngine().evaluate(legacy, event).matched


def test_rule_validation_handles_status_and_finite_bounds() -> None:
    validate_rule_condition(RuleCondition(type=ConditionType.NEW_POOL))
    validate_rule_condition(RuleCondition(type=ConditionType.VENUE_STATUS))
    with pytest.raises(ValueError, match="finite"):
        validate_rule_condition(RuleCondition(
            type=ConditionType.PRICE_THRESHOLD, operator=Operator.BETWEEN, lower=0, upper=float("inf")
        ))
    with pytest.raises(ValueError, match="number"):
        validate_rule_condition(RuleCondition(
            type=ConditionType.PRICE_THRESHOLD, operator=Operator.EQ, metric="rolling_volume_5m", value="3"
        ))


def test_rule_engine_applies_cooldown() -> None:
    engine = RuleEngine()
    rule = AlertRule(
        name="BTC above 100k",
        condition=RuleCondition(type=ConditionType.PRICE_THRESHOLD, metric="price", operator=Operator.GTE, value=100000.0),
        cooldown=3600,
    )
    first = engine.evaluate(rule, build_event(100500.0))
    second = engine.evaluate(rule, build_event(100600.0))
    assert first.matched is True
    assert second.matched is False
    assert second.reason == "cooldown"


@pytest.mark.parametrize(
    ("condition_type", "metric_name", "metric_value", "threshold", "operator"),
    [
        (ConditionType.BREAKOUT, "breakout_pct", 6.5, 5.0, Operator.GTE),
        (ConditionType.VOLUME_SPIKE, "volume_spike_ratio", 3.2, 2.0, Operator.GTE),
        (ConditionType.SPREAD_GAP, "spread_gap_bps", 60.0, 50.0, Operator.GTE),
        (ConditionType.FUNDING_ANOMALY, "funding_anomaly_score", 12.0, 10.0, Operator.GTE),
        (ConditionType.OPEN_INTEREST_ANOMALY, "open_interest_anomaly_score", 14.0, 10.0, Operator.GTE),
        (ConditionType.LIQUIDATION_BURST, "liquidation_burst_score", 25.0, 20.0, Operator.GTE),
        (ConditionType.DEPEG, "depeg_distance_pct", 3.0, 2.0, Operator.GTE),
        (ConditionType.LP_CHANGE, "liquidity_change_pct", -12.5, 10.0, Operator.ABS_GTE),
        (ConditionType.LOW_LIQUIDITY, "liquidity_depth_ratio", 0.75, 1.0, Operator.LT),
        (ConditionType.BRIDGE_FLOW, "bridge_flow_usd", 150_000.0, 100_000.0, Operator.GTE),
        (ConditionType.SMART_MONEY, "smart_money_score", 0.92, 0.8, Operator.GTE),
        (ConditionType.STABLECOIN_MINT_BURN, "supply_change_pct", 2.5, 2.0, Operator.GTE),
    ],
)
def test_rule_engine_supports_signal_conditions(
    condition_type: ConditionType,
    metric_name: str,
    metric_value: float,
    threshold: float,
    operator: Operator,
) -> None:
    engine = RuleEngine()
    rule = AlertRule(
        name=f"{condition_type.value} rule",
        scope=RuleScope(asset_ids=["btc"]),
        condition=RuleCondition(type=condition_type, metric="price", operator=operator, value=threshold),
        cooldown=10,
    )
    event = build_event(112.0, metrics=DerivedMetrics(**{metric_name: metric_value}))

    result = engine.evaluate(rule, event)

    assert result.matched is True
    assert result.measured_value == metric_value


def test_rule_engine_supports_event_based_conditions() -> None:
    engine = RuleEngine()
    new_listing_rule = AlertRule(
        name="new listing",
        condition=RuleCondition(type=ConditionType.NEW_LISTING, metric="price", operator=Operator.GTE, value=1.0),
        cooldown=10,
    )
    delisting_rule = AlertRule(
        name="delisting",
        condition=RuleCondition(type=ConditionType.DELISTING, metric="price", operator=Operator.GTE, value=1.0),
        cooldown=10,
    )
    new_pool_rule = AlertRule(
        name="new pool",
        condition=RuleCondition(type=ConditionType.NEW_POOL, metric="price", operator=Operator.GTE, value=1.0),
        cooldown=10,
    )
    venue_status_rule = AlertRule(
        name="venue maintenance",
        condition=RuleCondition(type=ConditionType.VENUE_STATUS, metric="status", operator=Operator.EQ, value="maintenance"),
        cooldown=10,
    )

    assert engine.evaluate(new_listing_rule, build_event(1.0, listing_status="new")).matched is True
    assert engine.evaluate(delisting_rule, build_event(1.0, listing_status="delisted")).matched is True
    assert engine.evaluate(new_pool_rule, build_event(1.0, event_type=EventType.NEW_POOL)).matched is True
    assert engine.evaluate(venue_status_rule, build_event(1.0, metadata={"status": "maintenance"})).matched is True
