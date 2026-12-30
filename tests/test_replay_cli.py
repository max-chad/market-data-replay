import json
from datetime import datetime, timezone
from pathlib import Path

from crypto_platform.core.events import EventQualityFlags, EventType, NormalizedMarketEvent
from crypto_platform.core.rules import (
    AlertRule, ConditionType, NotificationPolicy, Operator, QuietHours, RuleAction,
    RuleCondition, RuleScope, Severity,
)
from replay import main as ops_main
from crypto_platform.tools.replay import (
    ReplayEventFilter,
    ReplayRepairOptions,
    compare_replay_events,
    doctor_replay_events,
    filter_replay_events,
    load_replay_events,
    repair_replay_events,
    summarize_replay_events,
)


def test_load_replay_events_supports_json_array_and_jsonl(tmp_path: Path) -> None:
    payload = NormalizedMarketEvent(
        event_type=EventType.TICKER,
        venue_id="mock",
        venue_type="cex",
        price=100.0,
    ).model_dump(mode="json")

    json_path = tmp_path / "events.json"
    json_path.write_text(json.dumps([payload]), encoding="utf-8")

    jsonl_path = tmp_path / "events.jsonl"
    jsonl_path.write_text("\n".join([json.dumps(payload), json.dumps(payload)]), encoding="utf-8")

    json_events = load_replay_events(json_path)
    jsonl_events = load_replay_events(jsonl_path)

    assert len(json_events) == 1
    assert len(jsonl_events) == 2
    assert json_events[0].event_type == EventType.TICKER
    assert jsonl_events[0].venue_id == "mock"


def test_replay_helpers_filter_and_summarize_quality() -> None:
    events = [
        NormalizedMarketEvent(
            event_id="dup",
            event_type=EventType.TRADE,
            ts_source=datetime(2025, 1, 1, 0, 1, tzinfo=timezone.utc),
            venue_id="binance",
            venue_type="cex",
            instrument_id="binance:BTC/USDT",
            price=100.0,
            size=1.0,
        ),
        NormalizedMarketEvent(
            event_id="dup",
            event_type=EventType.BEST_BID_ASK,
            ts_source=datetime(2025, 1, 1, 0, 0, tzinfo=timezone.utc),
            venue_id="binance",
            venue_type="cex",
            instrument_id="binance:BTC/USDT",
            bid=99.0,
            ask=101.0,
            quality_flags=EventQualityFlags(partial_book=True),
        ),
        NormalizedMarketEvent(
            event_id="unique",
            event_type=EventType.TRADE,
            ts_source=datetime(2025, 1, 1, 0, 2, tzinfo=timezone.utc),
            venue_id="bybit",
            venue_type="cex",
            instrument_id="bybit:ETH/USDT",
            size=2.0,
        ),
    ]

    filtered = filter_replay_events(
        events,
        ReplayEventFilter.from_strings(event_types=["trade"], venue_ids=["bybit"], limit=1),
    )
    summary = summarize_replay_events(events)

    assert len(filtered) == 1
    assert filtered[0].venue_id == "bybit"
    assert summary["quality"]["issues"]["duplicate_event_ids"] == 1
    assert summary["quality"]["issues"]["out_of_order_timestamps"] == 1
    assert summary["quality"]["issues"]["missing_core_fields"]["trade.price"] == 1
    assert summary["quality"]["flags"]["partial_book"] == 1


def test_doctor_repair_and_compare_replay() -> None:
    events = [
        NormalizedMarketEvent(
            event_id="dup",
            event_type=EventType.TRADE,
            ts_source=datetime(2025, 1, 1, 0, 2, tzinfo=timezone.utc),
            venue_id="mock",
            venue_type="cex",
            instrument_id="mock:BTC/USDT",
            price=100.0,
            size=1.0,
        ),
        NormalizedMarketEvent(
            event_id="dup",
            event_type=EventType.TRADE,
            ts_source=datetime(2025, 1, 1, 0, 1, tzinfo=timezone.utc),
            venue_id="mock",
            venue_type="cex",
            instrument_id="mock:BTC/USDT",
            price=101.0,
            size=1.0,
        ),
    ]

    doctor = doctor_replay_events(events)
    repaired, repair_summary = repair_replay_events(
        events,
        ReplayRepairOptions(duplicate_strategy="keep_last", sort_by_ts=True, mark_replayed=True),
    )
    comparison = compare_replay_events(events, repaired)

    assert doctor["status"] == "error"
    assert doctor["quality"]["severity"]["errors"] > 0
    assert repair_summary["events_in"] == 2
    assert repair_summary["events_out"] == 1
    assert repair_summary["duplicates_removed"] == 1
    assert repaired[0].quality_flags.replayed is True
    assert comparison["delta"]["events"] == -1
    assert comparison["delta"]["quality"]["issues"]["duplicate_event_ids"] == -1


def test_ops_inspect_replay_and_filtered_output(tmp_path: Path, capsys) -> None:
    events = [
        NormalizedMarketEvent(
            event_type=EventType.TRADE,
            venue_id="mock",
            venue_type="cex",
            instrument_id="mock:BTC/USDT",
            price=100.0,
            size=1.0,
        ),
        NormalizedMarketEvent(
            event_type=EventType.TICKER,
            venue_id="mock",
            venue_type="cex",
            instrument_id="mock:BTC/USDT",
            price=101.0,
        ),
    ]
    source = tmp_path / "events.jsonl"
    source.write_text("\n".join(event.model_dump_json() for event in events), encoding="utf-8")
    output = tmp_path / "filtered.jsonl"

    assert ops_main(["inspect-replay", "--input", str(source), "--event-type", "trade"]) == 0
    inspect_payload = json.loads(capsys.readouterr().out)
    assert inspect_payload["events_total"] == 2
    assert inspect_payload["events_selected"] == 1
    assert inspect_payload["summary"]["event_types"] == {"trade": 1}

    assert ops_main(["replay-file", "--input", str(source), "--event-type", "trade", "--output", str(output)]) == 0
    replay_payload = json.loads(capsys.readouterr().out)
    assert replay_payload["events_selected"] == 1
    assert len(load_replay_events(output)) == 1


def test_ops_doctor_repair_compare_and_simulate_replay(tmp_path: Path, capsys) -> None:
    source = tmp_path / "events.jsonl"
    repaired = tmp_path / "repaired.jsonl"
    matches_output = tmp_path / "matches.jsonl"
    rules_path = tmp_path / "rules.json"
    future_ts = datetime(2099, 1, 1, tzinfo=timezone.utc)
    events = [
        NormalizedMarketEvent(
            event_id="dup",
            event_type=EventType.TRADE,
            ts_source=datetime(2025, 1, 1, 0, 1, tzinfo=timezone.utc),
            venue_id="mock",
            venue_type="cex",
            instrument_id="mock:BTC/USDT",
            price=101.0,
            size=1.0,
        ),
        NormalizedMarketEvent(
            event_id="dup",
            event_type=EventType.TICKER,
            ts_source=datetime(2025, 1, 1, 0, 0, tzinfo=timezone.utc),
            venue_id="mock",
            venue_type="cex",
            instrument_id="mock:BTC/USDT",
            price=150.0,
            bid=149.5,
            ask=150.5,
        ),
        NormalizedMarketEvent(
            event_id="future",
            event_type=EventType.TICKER,
            ts_source=future_ts,
            venue_id="mock",
            venue_type="cex",
            instrument_id="mock:ETH/USDT",
            price=160.0,
        ),
    ]
    source.write_text("\n".join(event.model_dump_json() for event in events), encoding="utf-8")
    rules_path.write_text(
        json.dumps(
            [
                AlertRule(
                    id="rule-1",
                    name="High price",
                    scope=RuleScope(),
                    condition=RuleCondition(type=ConditionType.PRICE_THRESHOLD, metric="price", operator=Operator.GTE, value=120.0),
                    cooldown=0,
                    delivery_policy=NotificationPolicy(instant=True, digest=False, quiet_hours=QuietHours(enabled=False)),
                    actions=[RuleAction(type="telegram", target="123")],
                    severity=Severity.HIGH,
                ).model_dump(mode="json")
            ]
        ),
        encoding="utf-8",
    )

    assert ops_main(["doctor-replay", "--input", str(source), "--strict"]) == 1
    doctor_payload = json.loads(capsys.readouterr().out)
    assert doctor_payload["doctor"]["status"] == "error"

    assert (
        ops_main(
            [
                "repair-replay",
                "--input",
                str(source),
                "--output",
                str(repaired),
                "--duplicate-strategy",
                "keep_last",
            ]
        )
        == 0
    )
    repair_payload = json.loads(capsys.readouterr().out)
    repaired_events = load_replay_events(repaired)
    assert repair_payload["repair"]["events_out"] == 2
    assert repaired_events[0].ts_source <= repaired_events[1].ts_source
    assert all(event.quality_flags.replayed for event in repaired_events)

    assert ops_main(["compare-replays", "--baseline", str(source), "--candidate", str(repaired)]) == 0
    compare_payload = json.loads(capsys.readouterr().out)
    assert compare_payload["comparison"]["delta"]["quality"]["issues"]["duplicate_event_ids"] == -1

    assert (
        ops_main(
            [
                "simulate-rules",
                "--input",
                str(repaired),
                "--rules",
                str(rules_path),
                "--output",
                str(matches_output),
            ]
        )
        == 0
    )
    simulation_payload = json.loads(capsys.readouterr().out)
    assert simulation_payload["summary"]["matches"] >= 1
    assert matches_output.read_text(encoding="utf-8").strip()
