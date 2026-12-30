from __future__ import annotations

from enum import Enum
from typing import Any

from pydantic import BaseModel, Field

from crypto_platform.core.rules import (
    AlertRule, ConditionType, NotificationPolicy, Operator, RuleCondition, RuleScope, Severity, validate_rule_condition,
)


class TemplateTargetKind(str, Enum):
    ASSET = "asset"
    VENUE = "venue"
    CHAIN = "chain"
    GLOBAL = "global"


class RuleTemplate(BaseModel):
    id: str
    name: str
    category: str
    description: str
    condition_type: ConditionType
    metric: str
    operator: Operator = Operator.GTE
    default_value: float | str | None = None
    lower: float | None = None
    upper: float | None = None
    severity: Severity = Severity.MEDIUM
    routing: list[str] = Field(default_factory=lambda: ["telegram", "webhook"])
    cooldown: int = 300
    window: int = 300
    ack_required: bool = False
    target_kind: TemplateTargetKind = TemplateTargetKind.ASSET
    requires_value: bool = True
    default_title: str | None = None
    default_description: str | None = None
    tags: list[str] = Field(default_factory=list)

    def to_rule(
        self,
        *,
        name: str,
        scope: RuleScope,
        value: float | str | None = None,
        lower: float | None = None,
        upper: float | None = None,
        severity: Severity | None = None,
        routing: list[str] | None = None,
        ack_required: bool | None = None,
        cooldown: int | None = None,
        window: int | None = None,
        description: str | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> AlertRule:
        resolved_value = value if value is not None else self.default_value
        if self.requires_value and resolved_value is None and lower is None and upper is None:
            raise ValueError(f"Template {self.id} requires a threshold value")
        if any(isinstance(item, bool) for item in (resolved_value, lower, upper)):
            raise ValueError("Boolean thresholds are not supported.")
        condition = RuleCondition(
            type=self.condition_type,
            metric=self.metric,
            operator=self.operator,
            value=resolved_value,
            lower=lower if lower is not None else self.lower,
            upper=upper if upper is not None else self.upper,
        )
        validate_rule_condition(condition)
        payload = {
            "template_id": self.id,
            "template_category": self.category,
            "template_target_kind": self.target_kind.value,
            "template_tags": self.tags,
            "template_title": self.default_title,
        }
        if metadata:
            payload.update(metadata)
        return AlertRule(
            name=name,
            description=description if description is not None else self.default_description,
            scope=scope,
            condition=condition,
            window=window if window is not None else self.window,
            cooldown=cooldown if cooldown is not None else self.cooldown,
            severity=severity if severity is not None else self.severity,
            delivery_policy=NotificationPolicy(
                instant=True,
                digest=False,
                quiet_hours=NotificationPolicy().quiet_hours,
                cooldown=cooldown if cooldown is not None else self.cooldown,
                routing=routing if routing is not None else list(self.routing),
                format="rich",
                ack_required=ack_required if ack_required is not None else self.ack_required,
            ),
            actions=[],
            metadata=payload,
        )


def _template(
    *,
    id: str,
    name: str,
    category: str,
    description: str,
    condition_type: ConditionType,
    metric: str,
    operator: Operator = Operator.GTE,
    default_value: float | str | None = None,
    lower: float | None = None,
    upper: float | None = None,
    severity: Severity = Severity.MEDIUM,
    routing: list[str] | None = None,
    cooldown: int = 300,
    window: int = 300,
    ack_required: bool = False,
    target_kind: TemplateTargetKind = TemplateTargetKind.ASSET,
    requires_value: bool = True,
    default_title: str | None = None,
    default_description: str | None = None,
    tags: list[str] | None = None,
) -> RuleTemplate:
    return RuleTemplate(
        id=id,
        name=name,
        category=category,
        description=description,
        condition_type=condition_type,
        metric=metric,
        operator=operator,
        default_value=default_value,
        lower=lower,
        upper=upper,
        severity=severity,
        routing=routing or ["telegram", "webhook"],
        cooldown=cooldown,
        window=window,
        ack_required=ack_required,
        target_kind=target_kind,
        requires_value=requires_value,
        default_title=default_title,
        default_description=default_description,
        tags=tags or [],
    )


_RULE_TEMPLATES = (
    _template(
        id="price_threshold",
        name="Price Threshold",
        category="price",
        description="Alert when a market price crosses a fixed threshold.",
        condition_type=ConditionType.PRICE_THRESHOLD,
        metric="price",
        severity=Severity.MEDIUM,
        routing=["telegram", "webhook"],
        cooldown=300,
        target_kind=TemplateTargetKind.ASSET,
        requires_value=True,
        default_description="Fixed price watch for a selected asset.",
        tags=["price", "threshold"],
    ),
    _template(
        id="percent_move",
        name="Percent Move",
        category="price",
        description="Alert on a large relative move over the configured window.",
        condition_type=ConditionType.PERCENT_MOVE,
        metric="price_change_pct_1h",
        operator=Operator.ABS_GTE,
        default_value=5.0,
        severity=Severity.HIGH,
        routing=["telegram", "webhook"],
        cooldown=300,
        target_kind=TemplateTargetKind.ASSET,
        default_description="Directional momentum signal for an asset.",
        tags=["momentum", "change"],
    ),
    _template(
        id="breakout",
        name="Breakout",
        category="price",
        description="Alert when price breaks out above a rolling range.",
        condition_type=ConditionType.BREAKOUT,
        metric="breakout_pct",
        default_value=8.0,
        severity=Severity.HIGH,
        routing=["telegram", "webhook"],
        cooldown=600,
        target_kind=TemplateTargetKind.ASSET,
        default_description="Breakout alert above a recent range.",
        tags=["breakout", "trend"],
    ),
    _template(
        id="volume_spike",
        name="Volume Spike",
        category="flow",
        description="Alert when volume expands sharply relative to baseline.",
        condition_type=ConditionType.VOLUME_SPIKE,
        metric="volume_spike_ratio",
        default_value=3.0,
        severity=Severity.MEDIUM,
        routing=["telegram", "webhook"],
        cooldown=300,
        target_kind=TemplateTargetKind.ASSET,
        default_description="High-volume move worth reviewing.",
        tags=["volume", "flow"],
    ),
    _template(
        id="spread_gap",
        name="Spread Gap",
        category="microstructure",
        description="Alert when cross-venue spread widens beyond the target band.",
        condition_type=ConditionType.SPREAD_GAP,
        metric="spread_gap_bps",
        default_value=50.0,
        severity=Severity.HIGH,
        routing=["telegram", "webhook"],
        cooldown=300,
        target_kind=TemplateTargetKind.ASSET,
        default_description="Cross-venue spread anomaly.",
        tags=["spread", "arb"],
    ),
    _template(
        id="funding_anomaly",
        name="Funding Anomaly",
        category="derivatives",
        description="Alert when funding becomes unusually distorted.",
        condition_type=ConditionType.FUNDING_ANOMALY,
        metric="funding_anomaly_score",
        default_value=0.8,
        severity=Severity.HIGH,
        routing=["telegram", "webhook"],
        cooldown=600,
        target_kind=TemplateTargetKind.ASSET,
        default_description="Derivatives funding is out of the ordinary.",
        tags=["funding", "derivatives"],
    ),
    _template(
        id="open_interest_anomaly",
        name="Open Interest Anomaly",
        category="derivatives",
        description="Alert when open interest expands or contracts abnormally.",
        condition_type=ConditionType.OPEN_INTEREST_ANOMALY,
        metric="open_interest_anomaly_score",
        default_value=0.8,
        severity=Severity.HIGH,
        routing=["telegram", "webhook"],
        cooldown=600,
        target_kind=TemplateTargetKind.ASSET,
        default_description="Unusual open interest activity.",
        tags=["open-interest", "derivatives"],
    ),
    _template(
        id="low_liquidity",
        name="Low Liquidity",
        category="market quality",
        description="Alert when liquidity depth falls below a safe level.",
        condition_type=ConditionType.LOW_LIQUIDITY,
        metric="liquidity_depth_ratio",
        operator=Operator.LTE,
        default_value=0.3,
        severity=Severity.HIGH,
        routing=["telegram", "webhook"],
        cooldown=900,
        target_kind=TemplateTargetKind.ASSET,
        default_description="Liquidity is thin enough to matter for execution.",
        tags=["liquidity", "risk"],
    ),
    _template(
        id="depeg",
        name="Depeg",
        category="stablecoin",
        description="Alert when a peg drifts outside the tolerance band.",
        condition_type=ConditionType.DEPEG,
        metric="depeg_distance_pct",
        operator=Operator.ABS_GTE,
        default_value=1.0,
        severity=Severity.CRITICAL,
        routing=["telegram", "webhook"],
        cooldown=300,
        ack_required=True,
        target_kind=TemplateTargetKind.ASSET,
        default_description="Peg stability needs attention.",
        tags=["stablecoin", "peg"],
    ),
    _template(
        id="whale_transfer",
        name="Whale Transfer",
        category="flows",
        description="Alert on large transfers that may change market structure.",
        condition_type=ConditionType.WHALE_TRANSFER,
        metric="whale_transfer_usd",
        default_value=250000.0,
        severity=Severity.HIGH,
        routing=["telegram", "webhook"],
        cooldown=300,
        ack_required=True,
        target_kind=TemplateTargetKind.ASSET,
        default_description="A large wallet transfer crossed the threshold.",
        tags=["whale", "transfer"],
    ),
    _template(
        id="bridge_flow",
        name="Bridge Flow",
        category="flows",
        description="Alert on large cross-chain bridge inflows or outflows.",
        condition_type=ConditionType.BRIDGE_FLOW,
        metric="bridge_flow_usd",
        default_value=1000000.0,
        severity=Severity.HIGH,
        routing=["telegram", "webhook"],
        cooldown=600,
        ack_required=True,
        target_kind=TemplateTargetKind.CHAIN,
        default_description="Large bridge movement worth operator review.",
        tags=["bridge", "cross-chain"],
    ),
    _template(
        id="smart_money",
        name="Smart Money",
        category="wallets",
        description="Alert when tracked smart-money signals cross a confidence threshold.",
        condition_type=ConditionType.SMART_MONEY,
        metric="smart_money_score",
        default_value=0.7,
        severity=Severity.HIGH,
        routing=["telegram", "webhook"],
        cooldown=600,
        ack_required=False,
        target_kind=TemplateTargetKind.ASSET,
        default_description="Wallet behavior looks unusually strong.",
        tags=["wallets", "smart-money"],
    ),
    _template(
        id="new_listing",
        name="New Listing",
        category="market events",
        description="Alert when a venue lists a new market.",
        condition_type=ConditionType.NEW_LISTING,
        metric="status",
        default_value="new",
        severity=Severity.HIGH,
        routing=["telegram", "webhook"],
        cooldown=1800,
        ack_required=False,
        target_kind=TemplateTargetKind.VENUE,
        requires_value=False,
        default_description="A new market has been listed.",
        tags=["listing", "venue"],
    ),
    _template(
        id="new_pool",
        name="New Pool",
        category="market events",
        description="Alert when a new liquidity pool appears on a venue.",
        condition_type=ConditionType.NEW_POOL,
        metric="status",
        default_value="new",
        severity=Severity.HIGH,
        routing=["telegram", "webhook"],
        cooldown=1800,
        ack_required=False,
        target_kind=TemplateTargetKind.VENUE,
        requires_value=False,
        default_description="A new pool has been created.",
        tags=["pool", "dex"],
    ),
    _template(
        id="venue_status",
        name="Venue Status",
        category="operations",
        description="Alert when a venue starts reporting degraded or offline status.",
        condition_type=ConditionType.VENUE_STATUS,
        metric="status",
        operator=Operator.EQ,
        default_value="down",
        severity=Severity.CRITICAL,
        routing=["telegram", "webhook"],
        cooldown=300,
        ack_required=True,
        target_kind=TemplateTargetKind.VENUE,
        requires_value=False,
        default_description="Venue health state should be watched closely.",
        tags=["ops", "health"],
    ),
)


def get_rule_templates() -> list[RuleTemplate]:
    return list(_RULE_TEMPLATES)


def list_rule_templates() -> list[RuleTemplate]:
    return get_rule_templates()


def get_rule_template(template_id: str) -> RuleTemplate | None:
    normalized = template_id.strip().lower()
    return next((template for template in _RULE_TEMPLATES if template.id == normalized), None)


def build_rule_from_template(
    template_id: str,
    *,
    name: str,
    scope: RuleScope,
    value: float | str | None = None,
    lower: float | None = None,
    upper: float | None = None,
    severity: Severity | None = None,
    routing: list[str] | None = None,
    ack_required: bool | None = None,
    cooldown: int | None = None,
    window: int | None = None,
    description: str | None = None,
    metadata: dict[str, Any] | None = None,
) -> AlertRule:
    template = get_rule_template(template_id)
    if template is None:
        raise KeyError(template_id)
    return template.to_rule(
        name=name,
        scope=scope,
        value=value,
        lower=lower,
        upper=upper,
        severity=severity,
        routing=routing,
        ack_required=ack_required,
        cooldown=cooldown,
        window=window,
        description=description,
        metadata=metadata,
    )
