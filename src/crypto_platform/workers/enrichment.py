from __future__ import annotations

import math
from collections import defaultdict, deque
from dataclasses import dataclass
from datetime import timedelta

from crypto_platform.core.events import DerivedMetrics, EnrichedMarketEvent, NormalizedMarketEvent


@dataclass(slots=True)
class Observation:
    ts: float
    price: float | None
    size: float | None
    liquidity_usd: float | None
    volume_24h: float | None
    activity_count: float
    funding_rate: float | None
    open_interest: float | None
    spread_bps: float | None
    liquidation_notional: float | None
    liquidity_change_usd: float | None
    lp_change_usd: float | None


class RollingMetricsEngine:
    def __init__(self, window_seconds: int = 3600) -> None:
        self.window_seconds = window_seconds
        self._observations: dict[str, deque[Observation]] = defaultdict(deque)
        self._latest_price_by_asset: dict[str, float] = {}

    def _entity_key(self, event: NormalizedMarketEvent) -> str:
        return event.instrument_id or event.pool_id or event.base_asset_id or event.venue_id

    @staticmethod
    def _coerce_float(value) -> float | None:
        if isinstance(value, bool):
            return None
        if isinstance(value, (int, float)):
            return float(value)
        if isinstance(value, str):
            try:
                return float(value)
            except ValueError:
                return None
        return None

    def _metadata_float(self, event: NormalizedMarketEvent, *keys: str) -> float | None:
        for key in keys:
            value = self._coerce_float(event.metadata.get(key))
            if value is not None:
                return value
        return None

    def _trim(self, key: str, now_ts: float) -> None:
        history = self._observations[key]
        while history and now_ts - history[0].ts > self.window_seconds:
            history.popleft()

    def _extract_activity_count(self, event: NormalizedMarketEvent) -> float:
        transactions = event.metadata.get("transactions")
        if not isinstance(transactions, dict):
            return 0.0
        recent = transactions.get("m5") or transactions.get("h1") or {}
        return float(sum(value or 0.0 for value in recent.values() if isinstance(value, (int, float))))

    def _extract_volume_hint(self, event: NormalizedMarketEvent) -> float | None:
        if event.size is not None:
            return event.size
        if event.volume_24h is not None and event.event_type.value in {"pool_swap", "pool_liquidity_change"}:
            return event.volume_24h
        volume_map = event.metadata.get("volume_usd")
        if isinstance(volume_map, dict):
            for key in ("m5", "h1", "h24"):
                value = self._coerce_float(volume_map.get(key))
                if value is not None:
                    return value
        return self._metadata_float(event, "volume_usd", "trade_size_usd", "notional_usd")

    def _confidence_score(self, event: NormalizedMarketEvent) -> float:
        confidence = 1.0
        if event.quality_flags.delayed:
            confidence -= 0.2
        if event.quality_flags.synthetic_price:
            confidence -= 0.15
        if event.quality_flags.partial_book:
            confidence -= 0.1
        if event.quality_flags.degraded_source:
            confidence -= 0.25
        if event.price is None and event.bid is None and event.ask is None:
            confidence -= 0.2
        if event.event_type.value in {"pool_swap", "pool_liquidity_change"} and not event.metadata.get("transactions"):
            confidence -= 0.1
        if (
            event.event_type.value == "liquidation"
            and event.liquidation_notional is None
            and self._metadata_float(event, "liquidation_notional", "liquidation_usd") is None
        ):
            confidence -= 0.05
        return max(0.0, min(confidence, 1.0))

    def _derive_spread_bps(self, event: NormalizedMarketEvent) -> float | None:
        if event.spread_bps is not None:
            return float(event.spread_bps)
        if event.bid is not None and event.ask is not None and event.ask:
            return ((event.ask - event.bid) / event.ask) * 10_000
        return None

    def _derive_liquidity_value(self, event: NormalizedMarketEvent) -> float | None:
        return (
            event.liquidity_usd
            if event.liquidity_usd is not None
            else self._metadata_float(event, "liquidity_usd", "pool_tvl_usd", "tvl_usd", "liquidity_depth_usd")
        )

    def _derive_funding_rate(self, event: NormalizedMarketEvent) -> float | None:
        if event.funding_rate is not None:
            return float(event.funding_rate)
        return self._metadata_float(event, "funding_rate", "funding")

    def _derive_open_interest(self, event: NormalizedMarketEvent) -> float | None:
        if event.open_interest is not None:
            return float(event.open_interest)
        return self._metadata_float(event, "open_interest", "oi")

    def _derive_liquidation_notional(self, event: NormalizedMarketEvent) -> float | None:
        if event.liquidation_notional is not None:
            return float(event.liquidation_notional)
        return self._metadata_float(event, "liquidation_notional", "liquidation_usd", "notional_usd")

    def _derive_lp_change(self, event: NormalizedMarketEvent) -> float | None:
        if event.lp_change_usd is not None:
            return float(event.lp_change_usd)
        return self._metadata_float(event, "lp_change_usd", "liquidity_change_usd", "tvl_change_usd")

    def _derive_bridge_flow(self, event: NormalizedMarketEvent) -> float | None:
        return self._metadata_float(event, "bridge_flow_usd", "bridge_flow_notional", "bridge_flow_value_usd")

    def _derive_whale_transfer(self, event: NormalizedMarketEvent) -> float | None:
        return self._metadata_float(event, "whale_transfer_usd", "wallet_transfer_usd", "transfer_notional_usd")

    def _derive_smart_money(self, event: NormalizedMarketEvent) -> float | None:
        return self._metadata_float(event, "smart_money_score", "smart_money_flow_score")

    def _derive_supply_change(self, event: NormalizedMarketEvent) -> float | None:
        return self._metadata_float(
            event,
            "supply_change_pct",
            "circulating_supply_change_pct",
            "mint_burn_pct",
            "stablecoin_mint_burn_pct",
        )

    def _history_slice(self, history: deque[Observation]) -> list[Observation]:
        return list(history)

    def _compute_price_metrics(self, event: NormalizedMarketEvent, metrics: DerivedMetrics, current_price: float | None, previous_prices: list[float], recent_prices: list[float]) -> None:
        if current_price is not None and previous_prices:
            first_price = previous_prices[0]
            if first_price:
                metrics.price_change_pct_1h = ((current_price - first_price) / first_price) * 100

            if recent_prices:
                baseline = recent_prices[0]
                if baseline:
                    metrics.price_change_pct_5m = ((current_price - baseline) / baseline) * 100

            price_mean = sum(previous_prices + [current_price]) / (len(previous_prices) + 1)
            variance = sum((price - price_mean) ** 2 for price in previous_prices + [current_price]) / (
                len(previous_prices) + 1
            )
            metrics.volatility_1h = math.sqrt(variance)

            prev_high = max(previous_prices)
            prev_low = min(previous_prices)
            if prev_high > 0 and current_price > prev_high:
                metrics.breakout_pct = ((current_price - prev_high) / prev_high) * 100
            elif prev_low > 0 and current_price < prev_low:
                metrics.breakout_pct = -((prev_low - current_price) / prev_low) * 100
            else:
                metrics.breakout_pct = 0.0
            price_range = prev_high - prev_low
            if prev_low > 0 and price_range > 0:
                metrics.price_range_pct = (price_range / prev_low) * 100
                metrics.breakout_strength = abs(metrics.breakout_pct or 0.0) / max(metrics.price_range_pct, 1.0)
            else:
                metrics.breakout_strength = abs(metrics.breakout_pct or 0.0)
        elif current_price is not None and (event.high_24h is not None or event.low_24h is not None):
            high_24h = self._coerce_float(event.high_24h)
            low_24h = self._coerce_float(event.low_24h)
            if high_24h is not None and low_24h is not None and high_24h > low_24h:
                metrics.price_range_pct = ((high_24h - low_24h) / low_24h) * 100 if low_24h > 0 else None
                if current_price > high_24h:
                    metrics.breakout_pct = ((current_price - high_24h) / high_24h) * 100
                elif current_price < low_24h and low_24h > 0:
                    metrics.breakout_pct = -((low_24h - current_price) / low_24h) * 100
                else:
                    metrics.breakout_pct = 0.0
                metrics.breakout_strength = abs(metrics.breakout_pct or 0.0) / max(metrics.price_range_pct or 1.0, 1.0)

        if current_price is not None and event.high_24h is not None and event.low_24h is not None:
            high_24h = self._coerce_float(event.high_24h)
            low_24h = self._coerce_float(event.low_24h)
            if high_24h is not None and low_24h is not None and high_24h > low_24h:
                metrics.price_position_pct = ((current_price - low_24h) / (high_24h - low_24h)) * 100

        if event.mark_price is not None and event.index_price is not None and event.index_price > 0:
            metrics.mark_index_basis_bps = ((event.mark_price - event.index_price) / event.index_price) * 10_000

    def _compute_volume_metrics(self, metrics: DerivedMetrics, current_volume: float | None, previous_volumes: list[float], current_volume_1h: float, history_len: int) -> None:
        if current_volume is not None and previous_volumes:
            baseline_volume = sum(previous_volumes) / len(previous_volumes)
            if baseline_volume > 0:
                metrics.volume_spike_ratio = current_volume / baseline_volume
                metrics.volume_spike_delta = current_volume - baseline_volume
        elif current_volume is not None and current_volume_1h > 0:
            average_volume = current_volume_1h / history_len
            if average_volume > 0:
                metrics.volume_spike_ratio = current_volume / average_volume
                metrics.volume_spike_delta = current_volume - average_volume

    def _compute_liquidity_metrics(self, metrics: DerivedMetrics, current_liquidity: float | None, previous_liquidity_value: float | None, liquidity_change_usd: float | None, current_volume_1h: float) -> None:
        if current_liquidity is not None and previous_liquidity_value is not None:
            liquidity_change = current_liquidity - previous_liquidity_value
            metrics.liquidity_change_usd = liquidity_change_usd if liquidity_change_usd is not None else liquidity_change
            if previous_liquidity_value > 0:
                metrics.liquidity_change_pct = (liquidity_change / previous_liquidity_value) * 100
        elif liquidity_change_usd is not None:
            metrics.liquidity_change_usd = liquidity_change_usd

        if current_liquidity is not None and current_volume_1h > 0:
            metrics.liquidity_depth_ratio = current_liquidity / current_volume_1h
            metrics.low_liquidity_ratio = current_volume_1h / max(current_liquidity, 1.0)
            metrics.liquidity_pressure_ratio = metrics.low_liquidity_ratio

    def _compute_spread_metrics(self, metrics: DerivedMetrics, spread_bps: float | None, previous_spreads: list[float]) -> None:
        if spread_bps is not None:
            metrics.cross_venue_spread_bps = spread_bps
            if previous_spreads:
                metrics.spread_gap_bps = spread_bps - (sum(previous_spreads) / len(previous_spreads))
            else:
                metrics.spread_gap_bps = spread_bps

    def _compute_peg_metrics(self, event: NormalizedMarketEvent, metrics: DerivedMetrics, current_price: float | None) -> None:
        peg_price = self._coerce_float(event.peg_price)
        if peg_price is None:
            peg_price = self._metadata_float(event, "stablecoin_peg", "peg_price")
        if peg_price is not None and current_price is not None and peg_price > 0:
            metrics.depeg_distance_pct = abs((current_price - peg_price) / peg_price) * 100
        elif (event.base_asset_id or "").lower().endswith(("usdt", "usdc", "dai", "usde", "fdusd")) and current_price is not None:
            metrics.depeg_distance_pct = abs(current_price - 1.0) * 100

    def _compute_funding_metrics(self, metrics: DerivedMetrics, funding_rate: float | None, previous_funding: list[float]) -> None:
        if funding_rate is not None:
            metrics.funding_basis_bps = funding_rate * 10_000
            funding_anomaly = abs(funding_rate) * 1_000
            if previous_funding:
                funding_mean = sum(previous_funding) / len(previous_funding)
                variance = sum((item - funding_mean) ** 2 for item in previous_funding) / len(previous_funding)
                funding_stdev = math.sqrt(variance) if variance > 0 else 0.0
                if funding_stdev > 0:
                    funding_anomaly = max(funding_anomaly, abs(funding_rate - funding_mean) / funding_stdev * 10)
                else:
                    funding_anomaly = max(funding_anomaly, abs(funding_rate - funding_mean) * 1_000)
            metrics.funding_anomaly_score = funding_anomaly

    def _compute_open_interest_metrics(self, metrics: DerivedMetrics, open_interest: float | None, previous_open_interest: list[float], current_volume_1h: float) -> None:
        if open_interest is not None:
            if current_volume_1h > 0:
                metrics.open_interest_to_volume_ratio = open_interest / current_volume_1h
            open_interest_anomaly = metrics.open_interest_to_volume_ratio or 0.0
            if previous_open_interest:
                prior_open_interest = previous_open_interest[-1]
                if prior_open_interest and prior_open_interest > 0:
                    metrics.open_interest_change_pct = ((open_interest - prior_open_interest) / prior_open_interest) * 100
                    open_interest_anomaly = abs(metrics.open_interest_change_pct) + open_interest_anomaly * 10
            metrics.open_interest_anomaly_score = open_interest_anomaly

    def _compute_liquidation_metrics(self, event: NormalizedMarketEvent, metrics: DerivedMetrics, liquidation_notional: float | None, current_volume_1h: float) -> float | None:
        liquidation_count = self._coerce_float(event.liquidation_count)
        if liquidation_count is None:
            liquidation_count = self._metadata_float(
                event,
                "liquidation_count",
                "liquidations_count",
            )
        if liquidation_notional is not None:
            metrics.liquidation_notional_ratio = liquidation_notional / max(current_volume_1h, 1.0)
            metrics.liquidation_burst_score = metrics.liquidation_notional_ratio * 100
            if liquidation_count is not None:
                metrics.liquidation_burst_score += liquidation_count * 5
            if metrics.volatility_1h is not None:
                metrics.liquidation_burst_score += metrics.volatility_1h / 10
        return liquidation_count

    def _compute_lp_metrics(self, metrics: DerivedMetrics, lp_change_usd: float | None, liquidity_change_usd: float | None, previous_liquidity_value: float | None, current_liquidity: float | None) -> float | None:
        actual_lp_change_usd = lp_change_usd if lp_change_usd is not None else liquidity_change_usd
        if actual_lp_change_usd is not None:
            metrics.lp_change_usd = actual_lp_change_usd
            if previous_liquidity_value and previous_liquidity_value > 0:
                metrics.lp_change_pct = (actual_lp_change_usd / previous_liquidity_value) * 100
            elif current_liquidity and current_liquidity > 0:
                metrics.lp_change_pct = (actual_lp_change_usd / current_liquidity) * 100
        return actual_lp_change_usd

    def enrich(self, event: NormalizedMarketEvent) -> EnrichedMarketEvent:
        key = self._entity_key(event)
        now_ts = event.ts_source.timestamp()
        self._trim(key, now_ts)

        history = self._observations[key]
        volume_hint = self._extract_volume_hint(event)
        liquidity_usd = self._derive_liquidity_value(event)
        funding_rate = self._derive_funding_rate(event)
        open_interest = self._derive_open_interest(event)
        spread_bps = self._derive_spread_bps(event)
        liquidation_notional = self._derive_liquidation_notional(event)
        liquidity_change_usd = self._coerce_float(event.liquidity_change_usd)
        if liquidity_change_usd is None:
            liquidity_change_usd = self._metadata_float(
                event,
                "liquidity_change_usd",
                "tvl_change_usd",
            )
        lp_change_usd = self._derive_lp_change(event)
        bridge_flow_usd = self._derive_bridge_flow(event)
        whale_transfer_usd = self._derive_whale_transfer(event)
        smart_money_score = self._derive_smart_money(event)
        supply_change_pct = self._derive_supply_change(event)

        history.append(
            Observation(
                ts=now_ts,
                price=self._coerce_float(event.price),
                size=volume_hint,
                liquidity_usd=liquidity_usd,
                volume_24h=self._coerce_float(event.volume_24h),
                activity_count=self._extract_activity_count(event),
                funding_rate=funding_rate,
                open_interest=open_interest,
                spread_bps=spread_bps,
                liquidation_notional=liquidation_notional,
                liquidity_change_usd=liquidity_change_usd,
                lp_change_usd=lp_change_usd,
            )
        )
        if event.base_asset_id and event.price is not None:
            self._latest_price_by_asset[event.base_asset_id] = float(event.price)

        history_slice = self._history_slice(history)
        previous_slice = history_slice[:-1]
        now_window_seconds = timedelta(minutes=5).total_seconds()
        current_price = self._coerce_float(event.price)
        current_volume = volume_hint

        previous_prices = [item.price for item in previous_slice if item.price is not None]
        previous_volumes = [item.size for item in previous_slice if item.size is not None]
        previous_liquidity = [item.liquidity_usd for item in previous_slice if item.liquidity_usd is not None]
        previous_spreads = [item.spread_bps for item in previous_slice if item.spread_bps is not None]
        previous_funding = [item.funding_rate for item in previous_slice if item.funding_rate is not None]
        previous_open_interest = [item.open_interest for item in previous_slice if item.open_interest is not None]

        metrics = DerivedMetrics()

        recent_prices = [
            item.price
            for item in previous_slice
            if item.price is not None and now_ts - item.ts <= now_window_seconds
        ]
        self._compute_price_metrics(event, metrics, current_price, previous_prices, recent_prices)

        current_volume_1h = sum(item.size or 0.0 for item in history_slice)
        current_volume_5m = sum(
            item.size or 0.0 for item in history_slice if now_ts - item.ts <= now_window_seconds
        )
        metrics.rolling_volume_1h = current_volume_1h
        metrics.rolling_volume_5m = current_volume_5m

        self._compute_volume_metrics(metrics, current_volume, previous_volumes, current_volume_1h, len(history_slice))

        current_liquidity = liquidity_usd
        previous_liquidity_value = previous_liquidity[-1] if previous_liquidity else None

        self._compute_liquidity_metrics(metrics, current_liquidity, previous_liquidity_value, liquidity_change_usd, current_volume_1h)

        metrics.synthetic_usd_price = (
            current_price if current_price is not None else self._latest_price_by_asset.get(event.base_asset_id or "", None)
        )
        metrics.connector_confidence = self._confidence_score(event)
        metrics.metadata["activity_count_5m"] = sum(
            item.activity_count for item in history_slice if now_ts - item.ts <= now_window_seconds
        )
        metrics.metadata["rolling_liquidity_observations"] = [
            item.liquidity_usd for item in history_slice if item.liquidity_usd is not None
        ][-5:]
        metrics.metadata["volume_baseline_1h"] = (sum(previous_volumes) / len(previous_volumes)) if previous_volumes else None
        metrics.metadata["liquidity_previous_usd"] = previous_liquidity_value
        metrics.metadata["open_interest_previous"] = previous_open_interest[-1] if previous_open_interest else None

        self._compute_spread_metrics(metrics, spread_bps, previous_spreads)
        self._compute_peg_metrics(event, metrics, current_price)
        self._compute_funding_metrics(metrics, funding_rate, previous_funding)
        self._compute_open_interest_metrics(metrics, open_interest, previous_open_interest, current_volume_1h)

        liquidation_count = self._compute_liquidation_metrics(event, metrics, liquidation_notional, current_volume_1h)
        actual_lp_change_usd = self._compute_lp_metrics(metrics, lp_change_usd, liquidity_change_usd, previous_liquidity_value, current_liquidity)

        concentration_delta = self._metadata_float(
            event,
            "concentration_delta_pct",
            "wallet_concentration_delta_pct",
            "holder_concentration_delta_pct",
            "holder_delta_pct",
        )
        metrics.concentration_delta_pct = concentration_delta
        metrics.bridge_flow_usd = bridge_flow_usd
        metrics.whale_transfer_usd = whale_transfer_usd
        metrics.smart_money_score = smart_money_score
        metrics.supply_change_pct = supply_change_pct

        metrics.metadata["price_breakout_direction"] = "up" if (metrics.breakout_pct or 0.0) > 0 else "down" if (metrics.breakout_pct or 0.0) < 0 else "flat"
        metrics.metadata["price_position_pct"] = metrics.price_position_pct
        metrics.metadata["mark_index_basis_bps"] = metrics.mark_index_basis_bps
        metrics.metadata["liquidation_count"] = liquidation_count
        metrics.metadata["liquidation_notional"] = liquidation_notional
        metrics.metadata["funding_rate"] = funding_rate
        metrics.metadata["open_interest"] = open_interest
        metrics.metadata["spread_bps"] = spread_bps
        metrics.metadata["lp_change_usd"] = actual_lp_change_usd
        metrics.metadata["bridge_flow_usd"] = bridge_flow_usd
        metrics.metadata["whale_transfer_usd"] = whale_transfer_usd
        metrics.metadata["smart_money_score"] = smart_money_score
        metrics.metadata["supply_change_pct"] = supply_change_pct
        metrics.metadata["price_range_pct"] = metrics.price_range_pct
        metrics.metadata["breakout_pct"] = metrics.breakout_pct
        metrics.metadata["breakout_strength"] = metrics.breakout_strength
        metrics.metadata["volume_spike_ratio"] = metrics.volume_spike_ratio
        metrics.metadata["spread_gap_bps"] = metrics.spread_gap_bps
        metrics.metadata["liquidity_change_pct"] = metrics.liquidity_change_pct
        metrics.metadata["liquidity_depth_ratio"] = metrics.liquidity_depth_ratio
        metrics.metadata["low_liquidity_ratio"] = metrics.low_liquidity_ratio
        metrics.metadata["funding_basis_bps"] = metrics.funding_basis_bps
        metrics.metadata["open_interest_change_pct"] = metrics.open_interest_change_pct
        metrics.metadata["liquidation_burst_score"] = metrics.liquidation_burst_score
        metrics.metadata["lp_change_pct"] = metrics.lp_change_pct
        metrics.metadata["concentration_delta_pct"] = metrics.concentration_delta_pct

        return EnrichedMarketEvent(event=event, metrics=metrics)
