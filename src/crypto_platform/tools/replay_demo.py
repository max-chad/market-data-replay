"""A small, fully local replay showing why duplicate policy matters."""

from datetime import datetime, timedelta, timezone
from pathlib import Path
from tempfile import TemporaryDirectory

from crypto_platform.core.catalog import VenueType
from crypto_platform.core.events import EventType, NormalizedMarketEvent
from crypto_platform.tools.replay import (
    ReplayRepairOptions,
    doctor_replay_events,
    dump_replay_events,
    load_replay_events,
    repair_replay_events,
)
from crypto_platform.workers.enrichment import RollingMetricsEngine


def replay_demo() -> str:
    start = datetime(2025, 1, 1, 12, tzinfo=timezone.utc)
    sample = [
        NormalizedMarketEvent(
            event_id=trade_id,
            event_type=EventType.TRADE,
            ts_source=start + timedelta(minutes=minute),
            ts_ingested=start + timedelta(minutes=3, seconds=arrival),
            venue_id="demo",
            venue_type=VenueType.CEX,
            instrument_id="demo:TEST",
            price=1,
            size=size,
        )
        for arrival, (trade_id, minute, size) in enumerate([("B", 1, 3), ("A", 0, 2), ("B", 1, 4), ("C", 2, 5)])
    ]
    with TemporaryDirectory(prefix="replay-demo-") as directory:
        source = Path(directory) / "received.jsonl"
        source.write_text(dump_replay_events(sample), encoding="utf-8")
        original = load_replay_events(source)
        versions = {"received": original}
        for policy in ("keep_first", "keep_last"):
            repaired, _ = repair_replay_events(original, ReplayRepairOptions(duplicate_strategy=policy))
            output = Path(directory) / f"{policy}.jsonl"
            output.write_text(dump_replay_events(repaired), encoding="utf-8")
            versions[policy] = load_replay_events(output)

    lines = [
        "Offline replay of synthetic trades",
        "",
        "Source times in arrival order (UTC)    " + " -> ".join(f"{row.event_id} {row.ts_source:%H:%M}" for row in original),
        "A arrived late. Both copies of B have the same source time but different sizes.",
        "",
        "Policy       Trades in order (size)    Errors   Warnings   5-minute volume",
    ]
    for policy, events in versions.items():
        report = doctor_replay_events(events, now=start + timedelta(minutes=4))
        if policy != "received" and (report["status"] != "ok" or {e.event_id for e in events} != {e.event_id for e in original}):
            raise ValueError(f"{policy} failed the audit or lost a trade ID")
        severity = report["quality"]["severity"]
        metrics = RollingMetricsEngine()
        volume = None
        for event in events:
            volume = metrics.enrich(event).metrics.rolling_volume_5m
        if volume is None:
            raise ValueError(f"{policy} produced no five-minute volume")
        trades = " ".join(f"{event.event_id}({event.size:g})" for event in events)
        lines.append(f"{policy:<13}{trades:<26}{severity['errors']:>2}{severity['warnings']:>11}{volume:>12g} units")

    lines.extend([
        "",
        "Sorting fixes the time warning. Keeping one B clears the duplicate ID error.",
        "keep_first uses the first B received. keep_last uses the last.",
        "Both pass the audit. Check the original feed to see if the second B was a correction.",
        "The temporary files were removed. Nothing was published.",
    ])
    return "\n".join(lines)
