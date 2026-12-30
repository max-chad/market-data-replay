from datetime import datetime, timedelta, timezone
from io import StringIO
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile

import pytest

from crypto_platform.core.events import NormalizedMarketEvent
import replay as ops
from crypto_platform.tools.replay import (
    ReplayEventFilter,
    ReplayRepairOptions,
    audit_replay_events,
    compare_replay_events,
    doctor_replay_events,
    dump_replay_events,
    inspect_replay_quality,
    iter_replay_events,
    load_replay_events,
    load_simulation_rules,
    repair_replay_events,
)


NOW = datetime(2025, 1, 1, tzinfo=timezone.utc)


def ticker(event_id: str = "first", **changes) -> NormalizedMarketEvent:
    data = {
        "event_id": event_id,
        "event_type": "ticker",
        "venue_id": "mock",
        "venue_type": "cex",
        "instrument_id": "mock:TEST",
        "price": 10.0,
        "ts_source": NOW,
        "ts_ingested": NOW,
    }
    return NormalizedMarketEvent.model_validate(data | changes)


def test_jsonl_yields_before_reading_a_malformed_tail(monkeypatch) -> None:
    class RecordsOnly(StringIO):
        def read(self, *args, **kwargs):
            pytest.fail("JSONL requires incremental reads")

    stream = RecordsOnly(f"\n{ticker().model_dump_json()}\n\n{{bad")
    with monkeypatch.context() as patch:
        patch.setattr(Path, "open", lambda *args, **kwargs: stream)
        events = iter_replay_events("sample.ndjson")
        assert next(events) == ticker()
        with pytest.raises(ValueError, match="sample.ndjson:4:"):
            next(events)
    assert stream.closed


@pytest.mark.parametrize("as_array", [True, False])
def test_pretty_json_and_naive_utc(tmp_path: Path, as_array: bool) -> None:
    record = ticker().model_dump(mode="json")
    record["ts_source"] = record["ts_ingested"] = "2025-01-01T00:00:00"
    source = tmp_path / "events.json"
    source.write_text("\n" + json.dumps([record] if as_array else record, indent=2), encoding="utf-8-sig")
    assert load_replay_events(source) == [ticker()]


@pytest.mark.parametrize("command", ["inspect-replay", "doctor-replay", "replay-file"])
def test_filtered_diagnostic_counts_and_validates_past_limit(command, tmp_path: Path, capsys, monkeypatch) -> None:
    source = tmp_path / "events.jsonl"
    rows = [ticker("skip", venue_id="other"), ticker(), ticker("last", price=None)]
    source.write_text(dump_replay_events(rows), encoding="utf-8-sig")
    monkeypatch.setattr(ops, "load_replay_events", lambda *_: pytest.fail("diagnostics must consume the iterator"))
    args = [command, "--input", str(source), "--event-venue-id", "mock", "--limit", "1"]
    assert ops.main(args) == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["events_total"] == 3
    assert payload["events_selected"] == 1
    report = payload["doctor" if command == "doctor-replay" else "summary"]
    assert report["venue_ids"] == {"mock": 1}
    assert report["quality"]["severity"]["status"] == "ok"

    with source.open("a", encoding="utf-8") as handle:
        handle.write('\n\n{"event_id":"incomplete"}')
    assert ops.main(args) == 1
    assert "events.jsonl:5: ts_source" in json.loads(capsys.readouterr().out)["error"]


def test_invalid_tail_prevents_export(tmp_path: Path, capsys) -> None:
    source = tmp_path / "input.jsonl"
    output = tmp_path / "output.jsonl"
    source.write_text(ticker().model_dump_json() + "\nnull", encoding="utf-8")
    output.write_bytes(b"previous")
    assert ops.main(["replay-file", "--input", str(source), "--limit", "1", "--output", str(output)]) == 1
    assert "input.jsonl:2:" in json.loads(capsys.readouterr().out)["error"]
    assert output.read_bytes() == b"previous"


def test_replay_rejects_zero_limit_without_other_filters(tmp_path: Path, capsys) -> None:
    with pytest.raises(ValueError, match="positive"):
        ReplayEventFilter(limit=0)
    source = tmp_path / "input.jsonl"
    source.write_text(ticker().model_dump_json(), encoding="utf-8")
    assert ops.main(["inspect-replay", "--input", str(source), "--limit", "0"]) == 1
    assert "positive" in json.loads(capsys.readouterr().out)["error"]


@pytest.mark.parametrize("field", ["event_id", "ts_source"])
def test_incomplete_event_does_not_get_live_ingestion_defaults(field, tmp_path: Path) -> None:
    record = ticker().model_dump(mode="json")
    del record[field]
    source = tmp_path / "events.json"
    source.write_text(json.dumps([ticker().model_dump(mode="json"), record]), encoding="utf-8")
    with pytest.raises(ValueError, match=f"item 2: {field}"):
        load_replay_events(source)


def test_trailing_json_and_boolean_prices_are_rejected(tmp_path: Path) -> None:
    source = tmp_path / "events.json"
    source.write_text(ticker().model_dump_json() + " ignored", encoding="utf-8")
    with pytest.raises(ValueError, match="events.json:1:"):
        load_replay_events(source)
    source.write_text(json.dumps(ticker().model_dump(mode="json") | {"price": True}), encoding="utf-8")
    with pytest.raises(ValueError, match="price"):
        load_replay_events(source)


@pytest.mark.parametrize(
    "bad_fields,reason",
    [
        ({"scope": []}, "RuleScope"),
        ({"metadata": []}, "rule metadata"),
        ({"template_id": "unknown"}, "unknown rule template"),
        ({"template_id": None}, "unsupported rule"),
    ],
)
def test_invalid_rule_has_a_location_and_does_not_expand_scope(tmp_path: Path, bad_fields, reason) -> None:
    source = tmp_path / "rules.ndjson"
    rule = {"template_id": "price_threshold", "value": 10, "scope": {"venue_ids": ["mock"]}}
    source.write_text(json.dumps(rule) + "\n\n" + json.dumps(rule | bad_fields), encoding="utf-8")
    with pytest.raises(ValueError, match=f"rules.ndjson:3: {reason}"):
        load_simulation_rules(source)


def test_validation_error_names_the_field_without_echoing_input(tmp_path: Path) -> None:
    source = tmp_path / "events.jsonl"
    row = ticker().model_dump(mode="json") | {"price": "unprintable-invalid-input"}
    source.write_text(json.dumps(row), encoding="utf-8")
    with pytest.raises(ValueError, match="events.jsonl:1: price") as exc:
        load_replay_events(source)
    assert "unprintable-invalid-input" not in str(exc.value)


def test_doctor_uses_one_clock_and_accepts_either_ticker_identity() -> None:
    future = NOW + timedelta(seconds=60)
    rows = [
        ticker(ts_source=future),
        ticker("pool", ts_source=future, venue_type="dex", instrument_id=None, pool_id="pool1"),
    ]
    assert doctor_replay_events(rows, now=NOW, future_skew_seconds=60)["status"] == "ok"
    rows.append(ticker(ts_source=NOW.replace(tzinfo=None), instrument_id="  ", price=None, bid=float("inf"), ask=1))
    result = doctor_replay_events(iter(rows), now=NOW, future_skew_seconds=59, example_limit=1)
    quality = result["quality"]
    errors = result["doctor"]["errors"]
    assert errors["total"] == quality["severity"]["errors"] == 6
    assert errors["future_timestamps"] == quality["issues"]["future_timestamps"] == 2
    assert errors["missing_core_fields"] == {"ticker.price": 1}
    assert errors["missing_identity"] == {"ticker": 1}
    assert errors["duplicate_event_ids"] == 1
    assert errors["invalid_numeric_fields"] == {"bid": 1}
    assert errors["crossed_books"] == 0
    assert quality["severity"]["warnings"] == quality["issues"]["out_of_order_timestamps"] == 1
    assert len(quality["examples"]["future_timestamps"]) == 1
    json.dumps(result, allow_nan=False)
    with pytest.raises(ValueError, match="bid"):
        dump_replay_events(rows)


def test_audit_and_quality_agree_on_negative_values_and_crossed_books() -> None:
    event = ticker(venue_id=" ", price=-2, bid=3, ask=2)
    audit = audit_replay_events([event])
    assert inspect_replay_quality([event])["doctor"] == audit
    assert audit["errors"]["total"] == 3
    assert audit["errors"]["negative_numeric_fields"] == {"price": 1}
    assert audit["errors"]["crossed_books"] == 1
    assert audit["errors"]["missing_identity"] == {"ticker": 1}
    with pytest.raises(ValueError, match="future_skew_seconds"):
        doctor_replay_events([event], future_skew_seconds=-1)


@pytest.mark.parametrize(
    "strategy,sort_by_ts,prices",
    [
        ("keep_first", False, [30, 20]),
        ("keep_first", True, [20, 30]),
        ("keep_last", False, [20, 10]),
        ("keep_last", True, [10, 20]),
        ("preserve", False, [30, 20, 10]),
        ("preserve", True, [10, 20, 30]),
    ],
)
def test_duplicate_winner_uses_file_order_before_sorting(strategy, sort_by_ts, prices) -> None:
    rows = [
        ticker(ts_source=NOW + timedelta(seconds=2), price=30),
        ticker("other", ts_source=NOW + timedelta(seconds=1), price=20),
        ticker(price=10),
    ]
    original = dump_replay_events(rows)
    options = ReplayRepairOptions(duplicate_strategy=strategy, sort_by_ts=sort_by_ts)
    repaired, report = repair_replay_events(iter(rows), options)
    assert [event.price for event in repaired] == prices
    assert all(event.quality_flags.replayed for event in repaired)
    assert report["preserved_duplicates"] == int(strategy == "preserve")
    assert report["dropped_duplicates"] == len(rows) - len(prices)
    assert report["options"]["dedupe_event_ids"] == (strategy != "preserve")
    assert dump_replay_events(rows) == original


def test_reassigned_ids_are_repeatable_and_reserve_later_original_ids() -> None:
    options = ReplayRepairOptions(duplicate_strategy="reassign", sort_by_ts=False, mark_replayed=False)
    rows = [ticker(), ticker()]
    first_pass, _ = repair_replay_events(rows, options)
    reserved_id = first_pass[1].event_id
    rows.extend([ticker(reserved_id), ticker()])
    repaired, report = repair_replay_events(rows, options)
    repeated, _ = repair_replay_events(rows, options)
    assert dump_replay_events(repaired) == dump_replay_events(repeated)
    assert len({event.event_id for event in repaired}) == len(rows)
    assert repaired[0] == rows[0]
    assert repaired[2].event_id == reserved_id
    assert not repaired[1].quality_flags.replayed
    assert repaired[1].quality_flags.metadata["repair_actions"] == ["reassign_event_id"]
    assert report["reassigned_event_ids"] == 2
    assert report["options"]["reassign_duplicate_event_ids"] is True
    assert report["after"]["quality"]["issues"]["duplicate_event_ids"] == 0


def test_repair_only_touches_retained_history() -> None:
    malformed = ticker(quality_flags={"metadata": {"repair_actions": "legacy"}})
    retained, report = repair_replay_events([ticker(), malformed])
    assert len(retained) == 1
    assert report["dropped_duplicates"] == 1
    with pytest.raises(ValueError, match="repair_actions"):
        repair_replay_events([malformed])
    untouched, _ = repair_replay_events([malformed], ReplayRepairOptions(mark_replayed=False))
    assert untouched == [malformed]


def test_comparison_counts_distinct_entities_from_one_shot_sources() -> None:
    pool = ticker("pool", venue_type="dex", instrument_id=None, pool_id="pool1")
    left = iter([ticker(), ticker(), pool])
    right = iter([ticker(), ticker("new", instrument_id="mock:OTHER")])
    comparison = compare_replay_events(left, right)
    assert comparison["delta"]["events"] == -1
    assert comparison["overlap"] == {
        "event_ids": {"shared": 1, "left_only": 1, "right_only": 1},
        "instruments": {"shared": 1, "left_only": 0, "right_only": 1},
        "pools": {"shared": 0, "left_only": 1, "right_only": 0},
    }


@pytest.mark.parametrize("command", ["replay-file", "repair-replay", "simulate-rules"])
def test_output_cannot_alias_input_or_rules(command, tmp_path: Path, capsys) -> None:
    source = tmp_path / "events.jsonl"
    source.write_text(ticker().model_dump_json(), encoding="utf-8")
    args = [command, "--input", str(source)]
    protected = source
    if command == "simulate-rules":
        protected = tmp_path / "rules.json"
        protected.write_text("[]", encoding="utf-8")
        args += ["--rules", str(protected)]
    original = protected.read_bytes()
    alias = tmp_path / "alias.jsonl"
    alias.hardlink_to(protected)
    for output in (protected, alias):
        assert ops.main([*args, "--output", str(output)]) == 1
        assert "separate file" in json.loads(capsys.readouterr().out)["error"]
        assert protected.read_bytes() == original
        assert alias.samefile(protected)


def test_failed_replacement_preserves_output_and_allows_retry(tmp_path: Path, monkeypatch, capsys) -> None:
    source = tmp_path / "source.jsonl"
    source.write_text(ticker().model_dump_json(), encoding="utf-8")
    target = tmp_path / "target.jsonl"
    target.write_bytes(b"previous")
    args = ["replay-file", "--input", str(source), "--output", str(target)]

    def reject_replace(staged, destination):
        assert destination == target
        assert staged.parent == target.parent
        assert load_replay_events(staged) == [ticker()]
        raise OSError("simulated replacement failure")

    with monkeypatch.context() as patch:
        patch.setattr(Path, "replace", reject_replace)
        assert ops.main(args) == 1
    assert "replacement failure" in json.loads(capsys.readouterr().out)["error"]
    assert target.read_bytes() == b"previous"
    assert set(tmp_path.iterdir()) == {source, target}
    assert ops.main(args) == 0
    assert load_replay_events(target) == [ticker()]


def test_standalone_demo_matches_offline_cli_and_leaves_no_files(tmp_path: Path, monkeypatch, capsys) -> None:
    script = Path(__file__).resolve().parents[1] / "src" / "demo.py"
    env = {key: value for key, value in os.environ.items() if not key.startswith("CP_")}
    env.pop("PYTHONPATH", None)
    env.update(
        TMPDIR=str(tmp_path), TMP=str(tmp_path), TEMP=str(tmp_path),
        CP_DATABASE_URL="invalid", CP_ANALYTICS_BACKEND="invalid", CP_DATA_DIR=str(tmp_path / "data"),
    )
    run = subprocess.run(
        [sys.executable, str(script)], cwd=tmp_path, env=env, capture_output=True, text=True, timeout=30, check=True
    )

    def forbidden(*args, **kwargs):
        pytest.fail("the replay demo must stay independent of runtime services")

    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(tempfile, "tempdir", str(tmp_path))
    monkeypatch.setattr("socket.socket.connect", forbidden)
    monkeypatch.setattr("socket.getaddrinfo", forbidden)
    assert ops.main(["demo-replay"]) == 0
    assert capsys.readouterr().out == run.stdout
    rows = [line.split() for line in run.stdout.splitlines() if line.endswith(" units")]
    assert rows == [
        ["received", "B(3)", "A(2)", "B(4)", "C(5)", "1", "1", "14", "units"],
        ["keep_first", "A(2)", "B(3)", "C(5)", "0", "0", "10", "units"],
        ["keep_last", "A(2)", "B(4)", "C(5)", "0", "0", "11", "units"],
    ]
    assert "correction" in run.stdout
    assert "Nothing was published" in run.stdout
    assert not list(tmp_path.iterdir())
    with pytest.raises(SystemExit) as exc:
        ops.main(["demo-replay", "--publish"])
    assert exc.value.code == 2


def test_standalone_demo_explains_missing_dependencies(tmp_path: Path) -> None:
    script = Path(__file__).resolve().parents[1] / "src" / "demo.py"
    run = subprocess.run(
        [sys.executable, "-S", str(script)], cwd=tmp_path, env={**os.environ, "PYTHONPATH": ""},
        capture_output=True, text=True, timeout=30,
    )
    assert run.returncode == 1
    assert "uv run --no-config src/demo.py" in run.stderr
    assert "Traceback" not in run.stderr


def test_demo_cleans_up_after_failed_read(tmp_path: Path, monkeypatch, capsys) -> None:
    def fail_read(source):
        assert source.parent.parent == tmp_path
        assert source.is_file()
        raise OSError("demo read failed")

    monkeypatch.setattr(tempfile, "tempdir", str(tmp_path))
    monkeypatch.setattr("crypto_platform.tools.replay_demo.load_replay_events", fail_read)
    assert ops.main(["demo-replay"]) == 1
    assert json.loads(capsys.readouterr().out) == {"error": "demo read failed"}
    assert not list(tmp_path.iterdir())


def test_file_replay_has_no_network_publish_option() -> None:
    with pytest.raises(SystemExit) as exc:
        ops.main(["replay-file", "--input", "sample.jsonl", "--publish"])
    assert exc.value.code == 2
