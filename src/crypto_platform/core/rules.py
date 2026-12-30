from datetime import datetime, timezone
from enum import Enum
from math import isfinite
from typing import Literal, get_args
from uuid import uuid4

from pydantic import BaseModel, Field

from crypto_platform.core.events import DerivedMetrics, EnrichedMarketEvent, NormalizedMarketEvent


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


class Severity(str, Enum):
    INFO = "info"
    LOW = "low"
    MEDIUM = "medium"
    HIGH = "high"
    CRITICAL = "critical"


class ConditionType(str, Enum):
    PRICE_THRESHOLD = "price_threshold"
    PERCENT_MOVE = "percent_move"
    BREAKOUT = "breakout"
    VOLUME_SPIKE = "volume_spike"
    SPREAD_GAP = "spread_gap"
    NEW_LISTING = "new_listing"
    DELISTING = "delisting"
    LIQUIDATION_BURST = "liquidation_burst"
    FUNDING_ANOMALY = "funding_anomaly"
    OPEN_INTEREST_ANOMALY = "open_interest_anomaly"
    LOW_LIQUIDITY = "low_liquidity"
    WHALE_TRANSFER = "whale_transfer"
    SMART_MONEY = "smart_money"
    LP_CHANGE = "lp_change"
    NEW_POOL = "new_pool"
    STABLECOIN_MINT_BURN = "stablecoin_mint_burn"
    BRIDGE_FLOW = "bridge_flow"
    DEPEG = "depeg"
    VENUE_STATUS = "venue_status"


class Operator(str, Enum):
    GT = "gt"
    GTE = "gte"
    LT = "lt"
    LTE = "lte"
    EQ = "eq"
    NEQ = "neq"
    BETWEEN = "between"
    ABS_GTE = "abs_gte"


class RuleScope(BaseModel):
    asset_ids: list[str] = Field(default_factory=list)
    venue_ids: list[str] = Field(default_factory=list)
    chain_ids: list[str] = Field(default_factory=list)
    instrument_ids: list[str] = Field(default_factory=list)
    pool_ids: list[str] = Field(default_factory=list)
    tags: list[str] = Field(default_factory=list)

    def matches(self, event: EnrichedMarketEvent) -> bool:
        current = event.event
        if self.asset_ids and current.base_asset_id not in self.asset_ids and current.quote_asset_id not in self.asset_ids:
            return False
        if self.venue_ids and current.venue_id not in self.venue_ids:
            return False
        if self.chain_ids and current.chain_id not in self.chain_ids:
            return False
        if self.instrument_ids and current.instrument_id not in self.instrument_ids:
            return False
        if self.pool_ids and current.pool_id not in self.pool_ids:
            return False
        return True


class RuleCondition(BaseModel):
    type: ConditionType
    operator: Operator = Operator.GTE
    metric: str = "price"
    value: float | str | None = None
    lower: float | None = None
    upper: float | None = None


_EVENT_CONDITIONS = {ConditionType.NEW_POOL, ConditionType.NEW_LISTING, ConditionType.DELISTING}
_METRIC_IS_NUMERIC = {
    name: set(get_args(field.annotation) or (field.annotation,)) <= {int, float, type(None)}
    for name, field in {**NormalizedMarketEvent.model_fields, **DerivedMetrics.model_fields}.items()
}


def validate_rule_condition(condition: RuleCondition) -> None:
    """Validate new conditions without making previously stored rules unreadable."""
    for threshold in (condition.value, condition.lower, condition.upper):
        if isinstance(threshold, float) and not isfinite(threshold):
            raise ValueError("Thresholds and bounds must be finite numbers.")
    if condition.lower is not None and condition.upper is not None and condition.lower > condition.upper:
        raise ValueError("The lower bound must not exceed the upper bound.")

    if condition.type in _EVENT_CONDITIONS:
        return
    metric = condition.metric.strip() or "price"
    if metric in {"metadata", "quality_flags", "ts_source", "ts_ingested"}:
        raise ValueError("Choose a numeric or text metric.")
    equality = condition.operator in {Operator.EQ, Operator.NEQ}
    if condition.type == ConditionType.VENUE_STATUS:
        if metric == "price":
            # The engine's legacy default matches any status when no value is supplied.
            return
        if not equality:
            raise ValueError("Venue status supports only eq and neq.")

    # Free-form metadata has no declared type until an event arrives.
    numeric = _METRIC_IS_NUMERIC.get(metric)
    if numeric is False and not equality:
        raise ValueError("Use eq or neq for text metrics.")
    if condition.operator == Operator.BETWEEN:
        if condition.lower is None or condition.upper is None:
            raise ValueError("Between requires both lower and upper bounds.")
    elif condition.value is None:
        raise ValueError("A threshold value is required.")
    elif isinstance(condition.value, str):
        if not equality or numeric:
            raise ValueError("The threshold must be a number.")
    elif numeric is False:
        raise ValueError("The threshold must be text for this metric.")


class QuietHours(BaseModel):
    enabled: bool = False
    start_hour_utc: int = 22
    end_hour_utc: int = 7


class NotificationPolicy(BaseModel):
    instant: bool = True
    digest: bool = False
    quiet_hours: QuietHours = Field(default_factory=QuietHours)
    cooldown: int = 300
    routing: list[str] = Field(default_factory=lambda: ["telegram"])
    format: Literal["compact", "rich"] = "rich"
    ack_required: bool = False
    escalation: list[str] = Field(default_factory=list)


class RuleAction(BaseModel):
    type: Literal["telegram", "webhook"] = "telegram"
    target: str | None = None
    template: str | None = None


class AlertRule(BaseModel):
    id: str = Field(default_factory=lambda: str(uuid4()))
    name: str
    enabled: bool = True
    description: str | None = None
    scope: RuleScope = Field(default_factory=RuleScope)
    filters: dict = Field(default_factory=dict)
    condition: RuleCondition
    window: int = 300
    thresholds: dict = Field(default_factory=dict)
    cooldown: int = 300
    dedupe_key: str | None = None
    severity: Severity = Severity.MEDIUM
    delivery_policy: NotificationPolicy = Field(default_factory=NotificationPolicy)
    actions: list[RuleAction] = Field(default_factory=list)
    created_at: datetime = Field(default_factory=utcnow)
    updated_at: datetime = Field(default_factory=utcnow)
    metadata: dict = Field(default_factory=dict)


class RuleMatch(BaseModel):
    matched: bool
    reason: str
    dedupe_key: str
    measured_value: float | str | None = None
