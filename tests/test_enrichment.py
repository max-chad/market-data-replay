from datetime import datetime, timedelta, timezone

import pytest

from crypto_platform.core.catalog import VenueType
from crypto_platform.core.events import EventType, NormalizedMarketEvent
from crypto_platform.workers.enrichment import RollingMetricsEngine


def test_enrichment_computes_price_change_and_volume() -> None:
    engine = RollingMetricsEngine(window_seconds=3600)
    base_time = datetime.now(timezone.utc) - timedelta(minutes=30)
    for offset, price in enumerate([100.0, 105.0, 110.0]):
        event = NormalizedMarketEvent(
            event_type=EventType.TICKER,
            venue_id="binance",
            venue_type=VenueType.CEX,
            instrument_id="binance:btc-usdt",
            base_asset_id="btc",
            quote_asset_id="usdt",
            price=price,
            size=10.0,
            ts_source=base_time + timedelta(minutes=offset * 10),
        )
        enriched = engine.enrich(event)

    assert enriched.metrics.price_change_pct_1h == 10.0
    assert enriched.metrics.rolling_volume_1h == 30.0
    assert enriched.metrics.volatility_1h is not None


def test_enrichment_uses_dex_activity_and_confidence() -> None:
    engine = RollingMetricsEngine(window_seconds=3600)
    event = NormalizedMarketEvent(
        event_type=EventType.POOL_SWAP,
        venue_id="uniswap_v3",
        venue_type=VenueType.DEX,
        pool_id="uniswap_v3:eth:0xpool",
        base_asset_id="eth:0xusdc",
        quote_asset_id="eth:0xweth",
        price=0.985,
        volume_24h=500000.0,
        quality_flags={"degraded_source": True},
        metadata={
            "transactions": {"m5": {"buys": 2, "sells": 1}},
            "volume_usd": {"m5": 12500.0},
        },
    )

    enriched = engine.enrich(event)

    assert enriched.metrics.connector_confidence < 1.0
    assert enriched.metrics.metadata["activity_count_5m"] == 3.0
    assert enriched.metrics.rolling_volume_5m == 500000.0
    assert enriched.metrics.depeg_distance_pct == pytest.approx(1.5)


def test_enrichment_derived_signal_metrics_are_computed_from_history() -> None:
    engine = RollingMetricsEngine(window_seconds=3600)
    base_time = datetime.now(timezone.utc) - timedelta(minutes=30)

    prior_events = [
        NormalizedMarketEvent(
            event_type=EventType.TICKER,
            venue_id="binance",
            venue_type=VenueType.CEX,
            instrument_id="binance:btc-usdt",
            base_asset_id="btc",
            quote_asset_id="usdt",
            price=100.0,
            size=10.0,
            liquidity_usd=10_000.0,
            funding_rate=0.001,
            open_interest=100_000.0,
            bid=99.5,
            ask=100.5,
            ts_source=base_time,
        ),
        NormalizedMarketEvent(
            event_type=EventType.TICKER,
            venue_id="binance",
            venue_type=VenueType.CEX,
            instrument_id="binance:btc-usdt",
            base_asset_id="btc",
            quote_asset_id="usdt",
            price=104.0,
            size=12.0,
            liquidity_usd=9_500.0,
            funding_rate=0.0012,
            open_interest=110_000.0,
            bid=103.5,
            ask=104.5,
            ts_source=base_time + timedelta(minutes=10),
        ),
    ]
    for event in prior_events:
        engine.enrich(event)

    current = NormalizedMarketEvent(
        event_type=EventType.LIQUIDATION,
        venue_id="binance",
        venue_type=VenueType.CEX,
        instrument_id="binance:btc-usdt",
        base_asset_id="btc",
        quote_asset_id="usdt",
        price=112.0,
        mark_price=111.5,
        index_price=110.0,
        high_24h=115.0,
        low_24h=95.0,
        size=50.0,
        liquidity_usd=3_000.0,
        funding_rate=0.0105,
        open_interest=250_000.0,
        bid=100.0,
        ask=102.0,
        liquidation_notional=25_000.0,
        liquidation_count=5.0,
        lp_change_usd=-6_500.0,
        ts_source=base_time + timedelta(minutes=20),
        metadata={
            "transactions": {"m5": {"buy": 3, "sell": 2}},
            "bridge_flow_usd": 75_000.0,
            "smart_money_score": 0.82,
            "supply_change_pct": 1.75,
            "whale_transfer_usd": 240_000.0,
        },
    )

    enriched = engine.enrich(current)

    assert enriched.metrics.price_change_pct_1h == pytest.approx(12.0)
    assert enriched.metrics.breakout_pct == pytest.approx((112.0 - 104.0) / 104.0 * 100)
    assert enriched.metrics.breakout_strength is not None
    assert enriched.metrics.price_position_pct == pytest.approx(((112.0 - 95.0) / (115.0 - 95.0)) * 100)
    assert enriched.metrics.mark_index_basis_bps == pytest.approx(((111.5 - 110.0) / 110.0) * 10_000)
    assert enriched.metrics.volume_spike_ratio == pytest.approx(50.0 / 11.0)
    assert enriched.metrics.spread_gap_bps is not None and enriched.metrics.spread_gap_bps > 0
    assert enriched.metrics.liquidity_change_pct == pytest.approx(-68.4210526316)
    assert enriched.metrics.liquidity_depth_ratio == pytest.approx(3000.0 / 72.0)
    assert enriched.metrics.low_liquidity_ratio == pytest.approx(72.0 / 3000.0)
    assert enriched.metrics.funding_basis_bps == pytest.approx(105.0)
    assert enriched.metrics.funding_anomaly_score is not None and enriched.metrics.funding_anomaly_score > 10
    assert enriched.metrics.open_interest_change_pct == pytest.approx(127.2727272727)
    assert enriched.metrics.open_interest_to_volume_ratio == pytest.approx(250000.0 / 72.0)
    assert enriched.metrics.open_interest_anomaly_score is not None
    assert enriched.metrics.liquidation_burst_score is not None and enriched.metrics.liquidation_burst_score > 0
    assert enriched.metrics.lp_change_pct == pytest.approx(-68.4210526316)
    assert enriched.metrics.connector_confidence == 1.0
    assert enriched.metrics.bridge_flow_usd == pytest.approx(75_000.0)
    assert enriched.metrics.smart_money_score == pytest.approx(0.82)
    assert enriched.metrics.supply_change_pct == pytest.approx(1.75)
    assert enriched.metrics.whale_transfer_usd == pytest.approx(240_000.0)
