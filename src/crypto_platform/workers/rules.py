from __future__ import annotations

from datetime import datetime
from hashlib import sha256
from math import isfinite

from crypto_platform.core.events import DerivedMetrics, EnrichedMarketEvent, NormalizedMarketEvent
from crypto_platform.core.rules import AlertRule, ConditionType, Operator, RuleMatch


class RuleEngine:
    _DEFAULT_SIGNAL_METRICS: dict[ConditionType, str] = {
        ConditionType.PERCENT_MOVE: "price_change_pct_1h",
        ConditionType.BREAKOUT: "breakout_pct",
        ConditionType.VOLUME_SPIKE: "volume_spike_ratio",
        ConditionType.SPREAD_GAP: "spread_gap_bps",
        ConditionType.LIQUIDATION_BURST: "liquidation_burst_score",
        ConditionType.FUNDING_ANOMALY: "funding_anomaly_score",
        ConditionType.OPEN_INTEREST_ANOMALY: "open_interest_anomaly_score",
        ConditionType.LOW_LIQUIDITY: "liquidity_depth_ratio",
        ConditionType.LP_CHANGE: "liquidity_change_pct",
        ConditionType.DEPEG: "depeg_distance_pct",
        ConditionType.WHALE_TRANSFER: "whale_transfer_usd",
        ConditionType.SMART_MONEY: "smart_money_score",
        ConditionType.BRIDGE_FLOW: "bridge_flow_usd",
        ConditionType.STABLECOIN_MINT_BURN: "supply_change_pct",
    }

    def __init__(self) -> None:
        self._cooldowns: dict[str, datetime] = {}

    def _resolved_metric_name(self, rule: AlertRule) -> str:
        metric = (rule.condition.metric or "").strip()
        if rule.condition.type in self._DEFAULT_SIGNAL_METRICS and (not metric or metric == "price"):
            return self._DEFAULT_SIGNAL_METRICS[rule.condition.type]
        return metric or "price"

    def dedupe_key(self, rule: AlertRule, event: EnrichedMarketEvent) -> str:
        if rule.dedupe_key:
            return rule.dedupe_key
        current = event.event
        entity = current.instrument_id or current.pool_id or current.base_asset_id or current.venue_id
        scope_bits = "|".join(
            [
                rule.condition.type.value,
                self._resolved_metric_name(rule),
                current.venue_id,
                current.event_type.value,
                entity or "global",
            ]
        )
        return sha256(scope_bits.encode()).hexdigest()[:24]

    def cooldown_key(self, rule: AlertRule, event: EnrichedMarketEvent) -> str:
        return f"{self.dedupe_key(rule, event)}:{event.event.event_type.value}"

    def _metric_value(self, event: EnrichedMarketEvent, metric: str):
        if metric in NormalizedMarketEvent.model_fields:
            value = getattr(event.event, metric)
            if value is not None:
                return value
        if metric in DerivedMetrics.model_fields:
            value = getattr(event.metrics, metric)
            if value is not None:
                return value
        if metric in event.metrics.metadata:
            return event.metrics.metadata.get(metric)
        return event.event.metadata.get(metric)

    def _compare(self, rule: AlertRule, value) -> bool:
        condition = rule.condition
        if value is None:
            return False
        if condition.operator in {Operator.EQ, Operator.NEQ}:
            if condition.value is None or isinstance(value, str) != isinstance(condition.value, str):
                return False
            return value == condition.value if condition.operator == Operator.EQ else value != condition.value
        if not isinstance(value, (int, float)) or isinstance(value, bool):
            return False
        if condition.operator == Operator.BETWEEN:
            return condition.lower is not None and condition.upper is not None and condition.lower <= value <= condition.upper
        if not isinstance(condition.value, float) or not isfinite(condition.value):
            return False
        if condition.operator == Operator.GT:
            return value > condition.value
        if condition.operator == Operator.GTE:
            return value >= condition.value
        if condition.operator == Operator.LT:
            return value < condition.value
        if condition.operator == Operator.LTE:
            return value <= condition.value
        if condition.operator == Operator.ABS_GTE:
            return abs(value) >= condition.value
        return False

    def _status_value(self, event: EnrichedMarketEvent):
        current = event.event
        return (
            current.listing_status
            or event.metrics.metadata.get("status")
            or current.metadata.get("status")
            or current.metadata.get("venue_status")
        )

    def _special_condition_match(self, rule: AlertRule, event: EnrichedMarketEvent, value) -> bool:
        condition_type = rule.condition.type
        if condition_type == ConditionType.NEW_POOL:
            return event.event.event_type.value == "new_pool"
        if condition_type == ConditionType.NEW_LISTING:
            return event.event.listing_status == "new"
        if condition_type == ConditionType.DELISTING:
            return event.event.listing_status == "delisted"
        if condition_type == ConditionType.VENUE_STATUS:
            metric = self._resolved_metric_name(rule)
            status_value = self._status_value(event) if metric == "price" else (value if value is not None else self._status_value(event))
            if status_value is None:
                return False
            if metric == "price":
                expected = rule.condition.value
                return expected is None or str(status_value).lower() == str(expected).lower()
            return self._compare(rule, status_value)
        return self._compare(rule, value)

    def evaluate(self, rule: AlertRule, event: EnrichedMarketEvent) -> RuleMatch:
        if not rule.enabled:
            return RuleMatch(matched=False, reason="rule_disabled", dedupe_key=f"{rule.id}:disabled")
        if not rule.scope.matches(event):
            return RuleMatch(matched=False, reason="scope_miss", dedupe_key=f"{self.dedupe_key(rule, event)}:scope")

        dedupe_key = self.dedupe_key(rule, event)
        cooldown_key = self.cooldown_key(rule, event)
        last_hit = self._cooldowns.get(cooldown_key)
        current_time = event.event.ts_source
        if last_hit and (current_time - last_hit).total_seconds() < rule.cooldown:
            return RuleMatch(matched=False, reason="cooldown", dedupe_key=dedupe_key)

        metric_name = self._resolved_metric_name(rule)
        value = self._metric_value(event, metric_name)
        if isinstance(value, bool) or not isinstance(value, (int, float, str)) or (isinstance(value, float) and not isfinite(value)):
            value = None
        matched = self._special_condition_match(rule, event, value)

        if matched:
            self._cooldowns[cooldown_key] = current_time
            return RuleMatch(matched=True, reason="condition_matched", dedupe_key=dedupe_key, measured_value=value)
        return RuleMatch(matched=False, reason="condition_miss", dedupe_key=dedupe_key, measured_value=value)
