# /// script
# requires-python = ">=3.12"
# dependencies = ["pydantic>=2.11.3,<3"]
# ///
"""Inspect, compare and repair local market event files."""

from __future__ import annotations

import argparse
import json
from collections.abc import Iterator
from pathlib import Path
from tempfile import NamedTemporaryFile
from typing import Any

from crypto_platform.core.events import NormalizedMarketEvent
from crypto_platform.tools.replay import (
    ReplayEventFilter,
    ReplayRepairOptions,
    compare_replay_events,
    doctor_replay_events,
    dump_replay_events,
    dump_simulation_matches,
    filter_replay_events,
    iter_replay_events,
    load_replay_events,
    load_simulation_rules,
    repair_replay_events,
    simulate_rules_on_replay,
    summarize_replay_events,
)
from crypto_platform.tools.replay_demo import replay_demo


def _print_json(payload: Any) -> None:
    print(json.dumps(payload, ensure_ascii=True, sort_keys=True))


def _check_output_path(output: Path | None, *sources: Path | None) -> None:
    if output is None:
        return
    for source in sources:
        if source is None:
            continue
        if output.resolve() == source.resolve() or (output.exists() and source.exists() and output.samefile(source)):
            raise ValueError(f"output must use a separate file from {source}")


def _write_text(path: Path, content: str) -> None:
    path = path.resolve()
    if path.exists() and not path.is_file():
        raise ValueError(f"output must be a regular file: {path}")
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = NamedTemporaryFile("w", encoding="utf-8", delete=False, dir=path.parent, suffix=".tmp")
    temp_path = Path(temp.name)
    try:
        with temp:
            temp.write(content)
        temp_path.replace(path)
    except BaseException:
        temp_path.unlink(missing_ok=True)
        raise


def _build_replay_filter(args: argparse.Namespace) -> ReplayEventFilter | None:
    if not any(
        [
            getattr(args, "event_types", None),
            getattr(args, "event_venue_ids", None),
            getattr(args, "event_venue_types", None),
            getattr(args, "instrument_ids", None),
            getattr(args, "limit", None) is not None,
        ]
    ):
        return None
    return ReplayEventFilter.from_strings(
        event_types=getattr(args, "event_types", None),
        venue_ids=getattr(args, "event_venue_ids", None),
        venue_types=getattr(args, "event_venue_types", None),
        instrument_ids=getattr(args, "instrument_ids", None),
        limit=getattr(args, "limit", None),
    )


def _replay_summary_payload(
    all_events: list,
    selected_events: list,
    event_filter: ReplayEventFilter | None,
    *,
    input_path: Path | None = None,
    output_path: Path | None = None,
) -> dict[str, Any]:
    return {
        "input": str(input_path) if input_path else None,
        "output": str(output_path) if output_path else None,
        "events_total": len(all_events),
        "events_selected": len(selected_events),
        "filter": event_filter.to_dict() if event_filter else None,
        "summary": summarize_replay_events(selected_events),
    }


def _replay_diagnostic(args: argparse.Namespace) -> dict[str, Any]:
    replay_filter = _build_replay_filter(args)
    total = 0

    def selected_events() -> Iterator[NormalizedMarketEvent]:
        nonlocal total
        selected = 0
        for event in iter_replay_events(args.input):
            total += 1
            if replay_filter:
                # Keep validating and counting the file after the selection limit.
                if replay_filter.limit is not None and selected >= replay_filter.limit:
                    continue
                if not replay_filter.matches(event):
                    continue
            selected += 1
            yield event

    details: dict[str, Any]
    if args.command == "doctor-replay":
        report = doctor_replay_events(selected_events(), future_skew_seconds=args.future_skew_seconds)
        details = {"doctor": report}
    else:
        report = summarize_replay_events(selected_events())
        details = {"summary": report, "output": None}
    return {
        "input": str(args.input),
        "events_total": total,
        "events_selected": report["events"],
        "filter": replay_filter.to_dict() if replay_filter else None,
        **details,
    }


def _configure_replay_filter_args(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--event-type", dest="event_types", action="append", help="Filter replay events by event type.")
    parser.add_argument("--event-venue-id", dest="event_venue_ids", action="append", help="Filter replay events by venue id.")
    parser.add_argument("--event-venue-type", dest="event_venue_types", action="append", help="Filter replay events by venue type.")
    parser.add_argument("--instrument-id", dest="instrument_ids", action="append", help="Filter replay events by instrument id.")
    parser.add_argument("--limit", type=int, default=None, help="Limit the number of selected replay events.")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=__doc__,
        epilog=(
            "Replay inputs accept normalized JSON or JSONL events with event_id and ts_source. "
            "Timestamps without an offset use UTC. Include ts_ingested for repeatable exports, "
            "as it defaults to the time of loading. Use separate files for inputs and outputs."
        ),
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    subparsers.add_parser("demo-replay", help="Compare two repairs of a synthetic replay offline.")
    inspect_replay = subparsers.add_parser("inspect-replay", help="Inspect replay file quality and distribution.")
    _configure_replay_filter_args(inspect_replay)
    inspect_replay.add_argument("--input", required=True, type=Path)

    replay_file = subparsers.add_parser("replay-file", help="Filter market events and optionally write a JSONL file.")
    _configure_replay_filter_args(replay_file)
    replay_file.add_argument("--input", required=True, type=Path)
    replay_file.add_argument("--output", type=Path, help="Persist the selected events as JSONL.")

    doctor_replay = subparsers.add_parser("doctor-replay", help="Run strict replay diagnostics.")
    _configure_replay_filter_args(doctor_replay)
    doctor_replay.add_argument("--input", required=True, type=Path)
    doctor_replay.add_argument("--strict", action="store_true", help="Exit non-zero when replay quality is not ok.")
    doctor_replay.add_argument("--future-skew-seconds", type=int, default=300)

    repair_replay = subparsers.add_parser("repair-replay", help="Repair replay anomalies and export a new JSONL file.")
    repair_replay.add_argument("--input", required=True, type=Path)
    repair_replay.add_argument("--output", required=True, type=Path)
    repair_replay.add_argument(
        "--duplicate-strategy",
        choices=("keep_first", "keep_last", "reassign", "preserve"),
        default="keep_first",
        help="Resolve repeated event IDs in input order before sorting the output (default: keep_first).",
    )
    repair_replay.add_argument("--no-sort-by-ts", dest="sort_by_ts", action="store_false")
    repair_replay.add_argument("--no-mark-replayed", dest="mark_replayed", action="store_false")
    repair_replay.set_defaults(sort_by_ts=True, mark_replayed=True)

    compare_replays = subparsers.add_parser("compare-replays", help="Compare two replay files.")
    compare_replays.add_argument("--baseline", required=True, type=Path)
    compare_replays.add_argument("--candidate", required=True, type=Path)

    simulate_rules = subparsers.add_parser("simulate-rules", help="Run rule simulation against replay events.")
    _configure_replay_filter_args(simulate_rules)
    simulate_rules.add_argument("--input", required=True, type=Path)
    simulate_rules.add_argument("--rules", required=True, type=Path)
    simulate_rules.add_argument("--output", type=Path, help="Persist matching rule hits as JSONL.")
    simulate_rules.add_argument("--metrics-window-seconds", type=int, default=3600)

    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    try:
        if args.command == "demo-replay":
            print(replay_demo())
            return 0

        if args.command in {"inspect-replay", "doctor-replay"}:
            payload = _replay_diagnostic(args)
            _print_json(payload)
            return 1 if args.command == "doctor-replay" and args.strict and payload["doctor"]["status"] != "ok" else 0

        if args.command == "replay-file":
            if args.output is None:
                _print_json(_replay_diagnostic(args))
                return 0
            _check_output_path(args.output, args.input)
            all_events = load_replay_events(args.input)
            replay_filter = _build_replay_filter(args)
            selected_events = filter_replay_events(all_events, replay_filter)
            _write_text(args.output, dump_replay_events(selected_events))
            payload = _replay_summary_payload(all_events, selected_events, replay_filter, input_path=args.input, output_path=args.output)
            _print_json(payload)
            return 0

        if args.command == "repair-replay":
            _check_output_path(args.output, args.input)
            repaired, repair = repair_replay_events(
                iter_replay_events(args.input),
                ReplayRepairOptions(
                    duplicate_strategy=args.duplicate_strategy,
                    sort_by_ts=args.sort_by_ts,
                    mark_replayed=args.mark_replayed,
                ),
            )
            _write_text(args.output, dump_replay_events(repaired))
            _print_json({"input": str(args.input), "output": str(args.output), "repair": repair})
            return 0

        if args.command == "compare-replays":
            comparison = compare_replay_events(iter_replay_events(args.baseline), iter_replay_events(args.candidate))
            _print_json({"baseline": str(args.baseline), "candidate": str(args.candidate), "comparison": comparison})
            return 0

        if args.command == "simulate-rules":
            _check_output_path(args.output, args.input, args.rules)
            all_events = load_replay_events(args.input)
            replay_filter = _build_replay_filter(args)
            selected_events = filter_replay_events(all_events, replay_filter)
            matches, summary = simulate_rules_on_replay(
                selected_events,
                load_simulation_rules(args.rules),
                metrics_window_seconds=args.metrics_window_seconds,
            )
            if args.output is not None:
                _write_text(args.output, dump_simulation_matches(matches))
            _print_json(
                {
                    "input": str(args.input),
                    "rules": str(args.rules),
                    "events_total": len(all_events),
                    "events_selected": len(selected_events),
                    "filter": replay_filter.to_dict() if replay_filter else None,
                    "output": str(args.output) if args.output else None,
                    "summary": summary,
                }
            )
            return 0

    except (ValueError, OSError) as exc:
        _print_json({"error": str(exc)})
        return 1

    parser.error(f"unsupported command: {args.command}")
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
