from __future__ import annotations

from collections import Counter
from collections.abc import Callable, Collection, Iterable, Iterator
from dataclasses import dataclass
from datetime import datetime, timezone
import json
import math
from pathlib import Path
from uuid import NAMESPACE_URL, uuid5

from pydantic import ValidationError

from crypto_platform.core.catalog import VenueType
from crypto_platform.core.events import EventType, NormalizedMarketEvent
from crypto_platform.core.rule_templates import build_rule_from_template
from crypto_platform.core.rules import AlertRule, RuleScope
from crypto_platform.workers.enrichment import RollingMetricsEngine
from crypto_platform.workers.rules import RuleEngine

_CORE_FIELDS_BY_EVENT_TYPE: dict[EventType, tuple[str, ...]] = {
    EventType.TRADE: ("price", "size"),
    EventType.TICKER: ("price",),
    EventType.BEST_BID_ASK: ("bid", "ask"),
    EventType.ORDERBOOK_SNAPSHOT: ("bid", "ask"),
    EventType.FUNDING_RATE: ("funding_rate",),
    EventType.OPEN_INTEREST: ("open_interest",),
    EventType.LIQUIDATION: ("price", "size"),
    EventType.LISTING_STATUS: ("listing_status",),
    EventType.POOL_SWAP: ("price", "size"),
    EventType.POOL_LIQUIDITY_CHANGE: ("liquidity_change_usd",),
    EventType.NEW_POOL: ("pool_id",),
}
_IDENTITY_FIELDS_BY_EVENT_TYPE: dict[EventType, tuple[str, ...]] = {
    EventType.TRADE: ("instrument_id",),
    EventType.TICKER: ("instrument_id", "pool_id"),
    EventType.BEST_BID_ASK: ("instrument_id",),
    EventType.ORDERBOOK_SNAPSHOT: ("instrument_id",),
    EventType.FUNDING_RATE: ("instrument_id",),
    EventType.OPEN_INTEREST: ("instrument_id",),
    EventType.LIQUIDATION: ("instrument_id",),
    EventType.LISTING_STATUS: ("instrument_id",),
    EventType.POOL_SWAP: ("pool_id", "chain_id"),
    EventType.POOL_LIQUIDITY_CHANGE: ("pool_id", "chain_id"),
    EventType.NEW_POOL: ("pool_id", "chain_id"),
    EventType.TOKEN_TRANSFER: ("chain_id", "base_asset_id"),
    EventType.BRIDGE_FLOW: ("chain_id", "base_asset_id"),
    EventType.HOLDER_DELTA: ("chain_id", "base_asset_id"),
}
_NUMERIC_FIELDS: tuple[str, ...] = (
    "price",
    "mark_price",
    "index_price",
    "high_24h",
    "low_24h",
    "size",
    "bid",
    "ask",
    "spread_bps",
    "liquidity_usd",
    "liquidity_change_usd",
    "liquidity_depth_usd",
    "funding_rate",
    "open_interest",
    "volume_24h",
    "liquidation_notional",
    "liquidation_count",
    "lp_change_usd",
    "peg_price",
)
_NON_NEGATIVE_NUMERIC_FIELDS = {
    "price",
    "mark_price",
    "index_price",
    "high_24h",
    "low_24h",
    "size",
    "bid",
    "ask",
    "liquidity_usd",
    "liquidity_depth_usd",
    "open_interest",
    "volume_24h",
    "liquidation_notional",
    "liquidation_count",
    "peg_price",
}


@dataclass(slots=True)
class ReplayEventFilter:
    event_types: set[EventType] | None = None
    venue_ids: set[str] | None = None
    venue_types: set[VenueType] | None = None
    instrument_ids: set[str] | None = None
    limit: int | None = None

    def __post_init__(self) -> None:
        if self.limit is not None and self.limit <= 0:
            raise ValueError("limit must be positive")

    @classmethod
    def from_strings(
        cls,
        *,
        event_types: list[str] | None = None,
        venue_ids: list[str] | None = None,
        venue_types: list[str] | None = None,
        instrument_ids: list[str] | None = None,
        limit: int | None = None,
    ) -> "ReplayEventFilter":
        return cls(
            event_types={EventType(item) for item in event_types or []} or None,
            venue_ids=set(venue_ids or []) or None,
            venue_types={VenueType(item) for item in venue_types or []} or None,
            instrument_ids=set(instrument_ids or []) or None,
            limit=limit,
        )

    def matches(self, event: NormalizedMarketEvent) -> bool:
        if self.event_types and event.event_type not in self.event_types:
            return False
        if self.venue_ids and event.venue_id not in self.venue_ids:
            return False
        if self.venue_types and event.venue_type not in self.venue_types:
            return False
        if self.instrument_ids and event.instrument_id not in self.instrument_ids:
            return False
        return True

    def without_limit(self) -> "ReplayEventFilter":
        return ReplayEventFilter(
            event_types=self.event_types,
            venue_ids=self.venue_ids,
            venue_types=self.venue_types,
            instrument_ids=self.instrument_ids,
            limit=None,
        )

    def to_dict(self) -> dict[str, object]:
        return {
            "event_types": sorted(item.value for item in self.event_types) if self.event_types else [],
            "venue_ids": sorted(self.venue_ids) if self.venue_ids else [],
            "venue_types": sorted(item.value for item in self.venue_types) if self.venue_types else [],
            "instrument_ids": sorted(self.instrument_ids) if self.instrument_ids else [],
            "limit": self.limit,
        }


@dataclass(slots=True)
class ReplayRepairOptions:
    duplicate_strategy: str = "keep_first"
    sort_by_ts: bool = True
    dedupe_event_ids: bool = True
    reassign_duplicate_event_ids: bool = False
    mark_replayed: bool = True


def _aware_timestamp(value: datetime) -> datetime:
    return value if value.tzinfo is not None else value.replace(tzinfo=timezone.utc)


def _parse_event_payload(payload: dict) -> NormalizedMarketEvent:
    # Live ingestion defaults would give a historical event a new ID and timestamp on every read.
    if not isinstance(payload.get("event_id"), str) or not payload["event_id"].strip():
        raise ValueError("event_id must be a non-empty string")
    if "ts_source" not in payload:
        raise ValueError("ts_source is required for replay")
    for field in _NUMERIC_FIELDS:
        if isinstance(payload.get(field), bool):
            raise ValueError(f"{field} must be a number, not a boolean")
    event = NormalizedMarketEvent.model_validate(payload)
    event.ts_source = _aware_timestamp(event.ts_source)
    event.ts_ingested = _aware_timestamp(event.ts_ingested)
    return event


def _parse_rule_payload(payload: dict) -> AlertRule:
    if "condition" in payload:
        return AlertRule.model_validate(payload)
    template_id = payload.get("template_id")
    if isinstance(template_id, str) and template_id.strip():
        if payload.get("metadata") is not None and not isinstance(payload["metadata"], dict):
            raise ValueError("rule metadata must be an object")
        scope = payload.get("scope")
        return build_rule_from_template(
            template_id,
            name=payload.get("name") or str(template_id),
            scope=RuleScope.model_validate({} if scope is None else scope),
            value=payload.get("value"),
            lower=payload.get("lower"),
            upper=payload.get("upper"),
            severity=payload.get("severity"),
            routing=payload.get("routing"),
            ack_required=payload.get("ack_required"),
            cooldown=payload.get("cooldown"),
            window=payload.get("window"),
            description=payload.get("description"),
            metadata=payload.get("metadata"),
        )
    raise ValueError("unsupported rule item; expected saved rule or template_id")


def _iter_records[T](source: Path | str, parse: Callable[[dict], T]) -> Iterator[T]:
    path = Path(source)

    def parse_record(record: object, location: str) -> T:
        if not isinstance(record, dict):
            raise ValueError(f"{location}: expected a JSON object")
        try:
            return parse(record)
        except ValidationError as exc:
            error = exc.errors(include_input=False)[0]
            field = ".".join(map(str, error["loc"])) or exc.title
            raise ValueError(f"{location}: {field}: {error['msg']}") from exc
        except KeyError as exc:
            raise ValueError(f"{location}: unknown rule template") from exc
        except ValueError as exc:
            raise ValueError(f"{location}: {exc}") from exc

    first = True
    line_number = 1
    try:
        with path.open(encoding="utf-8-sig") as stream:
            for line_number, line in enumerate(stream, 1):
                if not line.strip():
                    continue
                if first and line.lstrip().startswith("["):
                    for index, item in enumerate(json.loads(line + stream.read()), 1):
                        yield parse_record(item, f"{path}: item {index}")
                    return
                try:
                    record = json.loads(line)
                except json.JSONDecodeError as exc:
                    # A pretty-printed JSON object can span lines. JSONL records must each be complete.
                    if not first or exc.pos < len(line.rstrip()):
                        raise
                    record = json.loads(line + stream.read())
                first = False
                yield parse_record(record, f"{path}:{line_number}")
    except UnicodeDecodeError as exc:
        raise ValueError(f"{path}: invalid UTF-8") from exc
    except json.JSONDecodeError as exc:
        raise ValueError(f"{path}:{line_number + exc.lineno - 1}:{exc.colno}: {exc.msg}") from exc


def load_rules(source: Path | str) -> list[AlertRule]:
    return list(_iter_records(source, _parse_rule_payload))


def iter_replay_events(source: Path | str) -> Iterator[NormalizedMarketEvent]:
    return _iter_records(source, _parse_event_payload)


def load_replay_events(source: Path | str) -> list[NormalizedMarketEvent]:
    return list(iter_replay_events(source))


def filter_replay_events(events: Iterable[NormalizedMarketEvent], event_filter: ReplayEventFilter | None = None) -> list[NormalizedMarketEvent]:
    if event_filter is None:
        return list(events)
    selected: list[NormalizedMarketEvent] = []
    for event in events:
        if not event_filter.matches(event):
            continue
        selected.append(event)
        if event_filter.limit is not None and len(selected) >= event_filter.limit:
            break
    return selected


def _counter_dict(counter: Counter[str]) -> dict[str, int]:
    return dict(sorted(counter.items()))


def _connector_id(event: NormalizedMarketEvent) -> str:
    connector_id = event.metadata.get("connector_id")
    return str(connector_id) if connector_id else event.venue_id


def _event_sort_key(event: NormalizedMarketEvent) -> tuple[datetime, datetime, str]:
    return (_aware_timestamp(event.ts_source), _aware_timestamp(event.ts_ingested), event.event_id)


def _append_example(bucket: list[dict[str, object]], payload: dict[str, object], *, limit: int) -> None:
    if len(bucket) < limit:
        bucket.append(payload)


def _event_identity_ok(event: NormalizedMarketEvent) -> bool:
    if not event.event_id.strip() or not event.venue_id.strip():
        return False
    identity_fields = _IDENTITY_FIELDS_BY_EVENT_TYPE.get(event.event_type, ())
    identifiers = ((getattr(event, field_name) or "").strip() for field_name in identity_fields)
    return any(identifiers) if event.event_type == EventType.TICKER else all(identifiers)


def _audit_replay_events(
    events: Iterable[NormalizedMarketEvent],
    *,
    now: datetime | None = None,
    future_skew_seconds: int = 300,
    example_limit: int = 5,
) -> tuple[dict, set[str]]:
    if future_skew_seconds < 0:
        raise ValueError("future_skew_seconds must be non-negative")
    seen_event_ids: set[str] = set()
    duplicate_event_ids = 0
    out_of_order_timestamps = 0
    future_timestamps = 0
    missing_core_fields: Counter[str] = Counter()
    missing_identity: Counter[str] = Counter()
    invalid_numeric_fields: Counter[str] = Counter()
    negative_numeric_fields: Counter[str] = Counter()
    crossed_books = 0
    examples: dict[str, list[dict[str, object]]] = {
        "duplicate_event_ids": [],
        "future_timestamps": [],
        "missing_core_fields": [],
        "missing_identity": [],
        "invalid_numeric_fields": [],
        "negative_numeric_fields": [],
        "out_of_order_timestamps": [],
        "crossed_books": [],
    }
    reference_now = _aware_timestamp(now or datetime.now(timezone.utc))
    previous_ts: datetime | None = None

    for event in events:
        if event.event_id in seen_event_ids:
            duplicate_event_ids += 1
            _append_example(
                examples["duplicate_event_ids"],
                {"event_id": event.event_id, "event_type": event.event_type.value, "venue_id": event.venue_id},
                limit=example_limit,
            )
        else:
            seen_event_ids.add(event.event_id)

        ts_source = _aware_timestamp(event.ts_source)
        if previous_ts is not None and ts_source < previous_ts:
            out_of_order_timestamps += 1
            _append_example(
                examples["out_of_order_timestamps"],
                {
                    "event_id": event.event_id,
                    "previous_ts": previous_ts.isoformat(),
                    "ts_source": ts_source.isoformat(),
                },
                limit=example_limit,
            )
        previous_ts = ts_source

        if (ts_source - reference_now).total_seconds() > future_skew_seconds:
            future_timestamps += 1
            _append_example(
                examples["future_timestamps"],
                {"event_id": event.event_id, "ts_source": ts_source.isoformat()},
                limit=example_limit,
            )

        for field_name in _CORE_FIELDS_BY_EVENT_TYPE.get(event.event_type, ()):
            value = getattr(event, field_name)
            if value is None or (isinstance(value, str) and not value.strip()):
                key = f"{event.event_type.value}.{field_name}"
                missing_core_fields[key] += 1
                _append_example(
                    examples["missing_core_fields"],
                    {"event_id": event.event_id, "field": key},
                    limit=example_limit,
                )

        if not _event_identity_ok(event):
            key = event.event_type.value
            missing_identity[key] += 1
            _append_example(
                examples["missing_identity"],
                {"event_id": event.event_id, "event_type": event.event_type.value},
                limit=example_limit,
            )

        invalid_book = False
        for field_name in _NUMERIC_FIELDS:
            value = getattr(event, field_name)
            if value is None:
                continue
            try:
                numeric_value = float(value)
            except (TypeError, ValueError, OverflowError):
                numeric_value = math.nan
            if isinstance(value, bool) or not math.isfinite(numeric_value):
                if field_name in {"bid", "ask"}:
                    invalid_book = True
                invalid_numeric_fields[field_name] += 1
                _append_example(
                    examples["invalid_numeric_fields"],
                    {"event_id": event.event_id, "field": field_name, "value": str(value)},
                    limit=example_limit,
                )
                continue
            if field_name in _NON_NEGATIVE_NUMERIC_FIELDS and numeric_value < 0:
                negative_numeric_fields[field_name] += 1
                _append_example(
                    examples["negative_numeric_fields"],
                    {"event_id": event.event_id, "field": field_name, "value": numeric_value},
                    limit=example_limit,
                )

        if not invalid_book and event.bid is not None and event.ask is not None and event.bid > event.ask:
            crossed_books += 1
            _append_example(
                examples["crossed_books"],
                {"event_id": event.event_id, "bid": event.bid, "ask": event.ask},
                limit=example_limit,
            )

    error_total = (
        duplicate_event_ids
        + future_timestamps
        + sum(missing_core_fields.values())
        + sum(missing_identity.values())
        + sum(invalid_numeric_fields.values())
        + sum(negative_numeric_fields.values())
        + crossed_books
    )
    warning_total = out_of_order_timestamps
    score = max(
        0,
        100
        - duplicate_event_ids * 6
        - future_timestamps * 5
        - sum(missing_core_fields.values()) * 4
        - sum(missing_identity.values()) * 4
        - sum(invalid_numeric_fields.values()) * 4
        - sum(negative_numeric_fields.values()) * 3
        - crossed_books * 5
        - out_of_order_timestamps * 2,
    )
    status = "ok"
    if error_total > 0:
        status = "error"
    elif warning_total > 0:
        status = "warn"
    return {
        "status": status,
        "score": score,
        "errors": {
            "total": error_total,
            "duplicate_event_ids": duplicate_event_ids,
            "future_timestamps": future_timestamps,
            "missing_core_fields": _counter_dict(missing_core_fields),
            "missing_identity": _counter_dict(missing_identity),
            "invalid_numeric_fields": _counter_dict(invalid_numeric_fields),
            "negative_numeric_fields": _counter_dict(negative_numeric_fields),
            "crossed_books": crossed_books,
        },
        "warnings": {
            "total": warning_total,
            "out_of_order_timestamps": out_of_order_timestamps,
        },
        "examples": examples,
    }, seen_event_ids


def audit_replay_events(
    events: Iterable[NormalizedMarketEvent],
    *,
    now: datetime | None = None,
    future_skew_seconds: int = 300,
    example_limit: int = 5,
) -> dict:
    doctor, _ = _audit_replay_events(events, now=now, future_skew_seconds=future_skew_seconds, example_limit=example_limit)
    return doctor


def inspect_replay_quality(events: Iterable[NormalizedMarketEvent]) -> dict:
    return summarize_replay_events(events)["quality"]


def doctor_replay_events(
    events: Iterable[NormalizedMarketEvent],
    *,
    now: datetime | None = None,
    future_skew_seconds: int = 300,
    example_limit: int = 5,
) -> dict:
    summary, _ = _summarize_replay(events, now=now, future_skew_seconds=future_skew_seconds, example_limit=example_limit)
    quality = summary["quality"]
    doctor = quality.pop("doctor")
    return {
        "status": doctor["status"],
        "events": summary["events"],
        "time_range": summary["time_range"],
        "event_types": summary["event_types"],
        "venue_ids": summary["venue_ids"],
        "connector_ids": summary["connector_ids"],
        "quality": {**quality, "examples": doctor["examples"]},
        "doctor": doctor,
    }


def _summarize_replay(
    events: Iterable[NormalizedMarketEvent],
    *,
    now: datetime | None = None,
    future_skew_seconds: int = 300,
    example_limit: int = 5,
) -> tuple[dict, dict[str, Collection[str]]]:
    event_types: Counter[str] = Counter()
    venue_ids: Counter[str] = Counter()
    venue_types: Counter[str] = Counter()
    connector_ids: Counter[str] = Counter()
    instruments: Counter[str] = Counter()
    pools: Counter[str] = Counter()
    quality_flags: Counter[str] = Counter()
    start: datetime | None = None
    end: datetime | None = None

    def track_distribution() -> Iterator[NormalizedMarketEvent]:
        nonlocal start, end
        for event in events:
            ts = _aware_timestamp(event.ts_source)
            if start is None or ts < start:
                start = ts
            if end is None or ts > end:
                end = ts
            event_types[event.event_type.value] += 1
            venue_ids[event.venue_id] += 1
            venue_types[event.venue_type.value] += 1
            connector_ids[_connector_id(event)] += 1
            if event.instrument_id:
                instruments[event.instrument_id] += 1
            if event.pool_id:
                pools[event.pool_id] += 1
            flags = event.quality_flags.model_dump(exclude={"metadata"})
            quality_flags.update(name for name, enabled in flags.items() if enabled)
            yield event

    doctor, event_ids = _audit_replay_events(
        track_distribution(), now=now, future_skew_seconds=future_skew_seconds, example_limit=example_limit
    )
    summary = {
        "events": event_types.total(),
        "time_range": {"start": start.isoformat(), "end": end.isoformat()} if start and end else None,
        "event_types": _counter_dict(event_types),
        "venue_ids": _counter_dict(venue_ids),
        "venue_types": _counter_dict(venue_types),
        "connector_ids": _counter_dict(connector_ids),
        "top_instruments": [
            {"instrument_id": instrument_id, "events": count}
            for instrument_id, count in instruments.most_common(10)
        ],
        "top_pools": [{"pool_id": pool_id, "events": count} for pool_id, count in pools.most_common(10)],
        "quality": {
            "severity": {
                "status": doctor["status"],
                "score": doctor["score"],
                "errors": doctor["errors"]["total"],
                "warnings": doctor["warnings"]["total"],
            },
            "flags": _counter_dict(quality_flags),
            "issues": {
                issue: count
                for section in ("errors", "warnings")
                for issue, count in doctor[section].items()
                if issue != "total"
            },
            "doctor": doctor,
        },
    }
    return summary, {"event_ids": event_ids, "instruments": instruments.keys(), "pools": pools.keys()}


def summarize_replay_events(events: Iterable[NormalizedMarketEvent], *, now: datetime | None = None) -> dict:
    summary, _ = _summarize_replay(events, now=now)
    return summary


def _record_repair(event: NormalizedMarketEvent, action: str) -> None:
    actions = event.quality_flags.metadata.setdefault("repair_actions", [])
    if not isinstance(actions, list):
        raise ValueError(f"event {event.event_id}: quality_flags.metadata.repair_actions must be a list")
    if action not in actions:
        actions.append(action)


def repair_replay_events(
    events: Iterable[NormalizedMarketEvent],
    options: ReplayRepairOptions | None = None,
) -> tuple[list[NormalizedMarketEvent], dict]:
    options = options or ReplayRepairOptions()
    duplicate_strategy = options.duplicate_strategy
    if options.reassign_duplicate_event_ids:
        duplicate_strategy = "reassign"
    elif not options.dedupe_event_ids:
        duplicate_strategy = "preserve"
    if duplicate_strategy not in {"keep_first", "keep_last", "reassign", "preserve"}:
        raise ValueError(f"unsupported duplicate strategy: {duplicate_strategy}")

    original = list(events)
    reserved_ids = {event.event_id for event in original} if duplicate_strategy == "reassign" else set()
    selected: list[NormalizedMarketEvent] = []
    seen: Counter[str] = Counter()
    dropped_duplicates = 0
    reassigned_event_ids = 0
    preserved_duplicates = 0

    # First and last refer to the input file, independently of output sorting.
    candidates = reversed(original) if duplicate_strategy == "keep_last" else original
    for source in candidates:
        seen[source.event_id] += 1
        duplicate = seen[source.event_id] > 1
        if duplicate and duplicate_strategy in {"keep_first", "keep_last"}:
            dropped_duplicates += 1
            continue

        event = source.model_copy(deep=True)
        if options.mark_replayed:
            event.quality_flags.replayed = True
            _record_repair(event, "mark_replayed")

        if duplicate and duplicate_strategy == "reassign":
            _record_repair(event, "reassign_event_id")
            occurrence = seen[source.event_id]
            while event.event_id in reserved_ids:
                event.event_id = str(uuid5(NAMESPACE_URL, f"urn:crypto-platform:replay:{source.event_id}:{occurrence}"))
                occurrence += 1
            reserved_ids.add(event.event_id)
            reassigned_event_ids += 1
        elif duplicate:
            preserved_duplicates += 1
        selected.append(event)
    if duplicate_strategy == "keep_last":
        selected.reverse()
    if options.sort_by_ts:
        selected.sort(key=_event_sort_key)

    now = datetime.now(timezone.utc)
    return selected, {
        "options": {
            "duplicate_strategy": duplicate_strategy,
            "sort_by_ts": options.sort_by_ts,
            "dedupe_event_ids": duplicate_strategy in {"keep_first", "keep_last"},
            "reassign_duplicate_event_ids": duplicate_strategy == "reassign",
            "mark_replayed": options.mark_replayed,
        },
        "events_in": len(original),
        "events_out": len(selected),
        "duplicates_removed": dropped_duplicates,
        "dropped_duplicates": dropped_duplicates,
        "reassigned_event_ids": reassigned_event_ids,
        "preserved_duplicates": preserved_duplicates,
        "before": summarize_replay_events(original, now=now),
        "after": summarize_replay_events(selected, now=now),
    }


def _counter_delta(left: dict[str, int], right: dict[str, int]) -> dict[str, int]:
    keys = set(left) | set(right)
    delta = {key: right.get(key, 0) - left.get(key, 0) for key in keys}
    return dict(sorted({key: value for key, value in delta.items() if value != 0}.items()))


def compare_replay_events(left_events: Iterable[NormalizedMarketEvent], right_events: Iterable[NormalizedMarketEvent]) -> dict:
    now = datetime.now(timezone.utc)
    left_summary, left_entities = _summarize_replay(left_events, now=now)
    right_summary, right_entities = _summarize_replay(right_events, now=now)
    overlap = {}
    for kind, left in left_entities.items():
        right = right_entities[kind]
        shared = sum(item in right for item in left)
        overlap[kind] = {"shared": shared, "left_only": len(left) - shared, "right_only": len(right) - shared}
    return {
        "left": left_summary,
        "right": right_summary,
        "delta": {
            "events": right_summary["events"] - left_summary["events"],
            "event_types": _counter_delta(left_summary["event_types"], right_summary["event_types"]),
            "venue_ids": _counter_delta(left_summary["venue_ids"], right_summary["venue_ids"]),
            "venue_types": _counter_delta(left_summary["venue_types"], right_summary["venue_types"]),
            "connector_ids": _counter_delta(left_summary["connector_ids"], right_summary["connector_ids"]),
            "quality": {
                "severity": {
                    "score": right_summary["quality"]["severity"]["score"] - left_summary["quality"]["severity"]["score"],
                    "errors": right_summary["quality"]["severity"]["errors"] - left_summary["quality"]["severity"]["errors"],
                    "warnings": right_summary["quality"]["severity"]["warnings"] - left_summary["quality"]["severity"]["warnings"],
                },
                "flags": _counter_delta(left_summary["quality"]["flags"], right_summary["quality"]["flags"]),
                "issues": {
                    "duplicate_event_ids": right_summary["quality"]["issues"]["duplicate_event_ids"] - left_summary["quality"]["issues"]["duplicate_event_ids"],
                    "out_of_order_timestamps": right_summary["quality"]["issues"]["out_of_order_timestamps"] - left_summary["quality"]["issues"]["out_of_order_timestamps"],
                    "future_timestamps": right_summary["quality"]["issues"]["future_timestamps"] - left_summary["quality"]["issues"]["future_timestamps"],
                    "crossed_books": right_summary["quality"]["issues"]["crossed_books"] - left_summary["quality"]["issues"]["crossed_books"],
                    "missing_core_fields": _counter_delta(
                        left_summary["quality"]["issues"]["missing_core_fields"],
                        right_summary["quality"]["issues"]["missing_core_fields"],
                    ),
                    "missing_identity": _counter_delta(
                        left_summary["quality"]["issues"]["missing_identity"],
                        right_summary["quality"]["issues"]["missing_identity"],
                    ),
                    "invalid_numeric_fields": _counter_delta(
                        left_summary["quality"]["issues"]["invalid_numeric_fields"],
                        right_summary["quality"]["issues"]["invalid_numeric_fields"],
                    ),
                    "negative_numeric_fields": _counter_delta(
                        left_summary["quality"]["issues"]["negative_numeric_fields"],
                        right_summary["quality"]["issues"]["negative_numeric_fields"],
                    ),
                },
            },
        },
        "overlap": overlap,
    }


def simulate_rules_against_events(
    events: Iterable[NormalizedMarketEvent],
    rules: Iterable[AlertRule],
    *,
    window_seconds: int = 3600,
    sample_limit: int = 20,
) -> tuple[list[dict], dict]:
    replay_events = list(events)
    validate_replay_numbers(replay_events)
    loaded_rules = list(rules)
    enrichment = RollingMetricsEngine(window_seconds=window_seconds)
    rule_engine = RuleEngine()

    matched_rules: Counter[str] = Counter()
    matched_rule_names: Counter[str] = Counter()
    miss_reasons: Counter[str] = Counter()
    matched_event_types: Counter[str] = Counter()
    matched_venues: Counter[str] = Counter()
    matches: list[dict] = []

    for event in replay_events:
        enriched = enrichment.enrich(event)
        for rule in loaded_rules:
            result = rule_engine.evaluate(rule, enriched)
            if result.matched:
                matched_rules[rule.id] += 1
                matched_rule_names[rule.name] += 1
                matched_event_types[event.event_type.value] += 1
                matched_venues[event.venue_id] += 1
                matches.append(
                    {
                        "rule_id": rule.id,
                        "rule_name": rule.name,
                        "event_id": event.event_id,
                        "event_type": event.event_type.value,
                        "venue_id": event.venue_id,
                        "instrument_id": event.instrument_id,
                        "pool_id": event.pool_id,
                        "measured_value": result.measured_value,
                        "reason": result.reason,
                        "ts_source": event.ts_source.isoformat(),
                    }
                )
            else:
                miss_reasons[result.reason] += 1

    summary = {
        "events": len(replay_events),
        "rules": len(loaded_rules),
        "matches": len(matches),
        "matched_rules": dict(sorted(matched_rules.items())),
        "matched_rule_names": dict(sorted(matched_rule_names.items())),
        "matched_event_types": dict(sorted(matched_event_types.items())),
        "matched_venues": dict(sorted(matched_venues.items())),
        "miss_reasons": dict(sorted(miss_reasons.items())),
        "rules_without_matches": [
            {"rule_id": rule.id, "rule_name": rule.name}
            for rule in loaded_rules
            if matched_rules.get(rule.id, 0) == 0
        ],
        "sample_matches": matches[:sample_limit],
    }
    return matches, summary


def load_simulation_rules(source: Path | str) -> list[AlertRule]:
    return load_rules(source)


def simulate_rules_on_replay(
    events: Iterable[NormalizedMarketEvent],
    rules: Iterable[AlertRule],
    *,
    metrics_window_seconds: int = 3600,
) -> tuple[list[dict], dict]:
    return simulate_rules_against_events(events, rules, window_seconds=metrics_window_seconds)


def validate_replay_numbers(events: Iterable[NormalizedMarketEvent]) -> None:
    # Non-finite numbers are inspectable, but JSON serialization can silently turn them into null.
    for event in events:
        for field in _NUMERIC_FIELDS:
            value = getattr(event, field)
            if value is not None and (isinstance(value, bool) or not math.isfinite(value)):
                raise ValueError(f"event {event.event_id}: {field} must be a finite number")


def dump_replay_events(events: Iterable[NormalizedMarketEvent]) -> str:
    items = list(events)
    validate_replay_numbers(items)
    return "\n".join(event.model_dump_json() for event in items)


def dump_jsonl_records(records: Iterable[dict]) -> str:
    return "\n".join(json.dumps(record, sort_keys=True, ensure_ascii=True, allow_nan=False) for record in records)


def dump_simulation_matches(records: Iterable[dict]) -> str:
    return dump_jsonl_records(records)
