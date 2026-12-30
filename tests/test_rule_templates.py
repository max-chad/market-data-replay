import pytest

from crypto_platform.core.rule_templates import build_rule_from_template, get_rule_template, list_rule_templates
from crypto_platform.core.rules import RuleScope, Severity


def test_all_templates_produce_valid_conditions() -> None:
    for template in list_rule_templates():
        value = 0 if template.requires_value and template.default_value is None else None
        rule = template.to_rule(name=template.name, scope=RuleScope(), value=value)
        assert rule.condition.type == template.condition_type


@pytest.mark.parametrize("value", [True, float("nan"), float("inf"), "not numeric"])
def test_numeric_templates_reject_invalid_values(value) -> None:
    with pytest.raises(ValueError):
        build_rule_from_template("price_threshold", name="Example", scope=RuleScope(), value=value)


def test_rule_template_catalog_covers_core_signals() -> None:
    templates = list_rule_templates()
    ids = {template.id for template in templates}
    assert {
        "price_threshold",
        "percent_move",
        "breakout",
        "volume_spike",
        "spread_gap",
        "funding_anomaly",
        "open_interest_anomaly",
        "low_liquidity",
        "depeg",
        "whale_transfer",
        "bridge_flow",
        "smart_money",
        "new_listing",
        "new_pool",
        "venue_status",
    }.issubset(ids)

    breakout = get_rule_template("breakout")
    assert breakout is not None
    assert breakout.severity == Severity.HIGH
    assert breakout.default_value == 8.0
    assert breakout.routing == ["telegram", "webhook"]


def test_build_rule_from_template_includes_template_metadata() -> None:
    rule = build_rule_from_template(
        "bridge_flow",
        name="Bridge flow watch",
        scope=RuleScope(chain_ids=["ethereum"]),
        value=5000000,
    )
    assert rule.condition.type.value == "bridge_flow"
    assert rule.condition.metric == "bridge_flow_usd"
    assert rule.severity == Severity.HIGH
    assert rule.metadata["template_id"] == "bridge_flow"
    assert rule.metadata["template_target_kind"] == "chain"
