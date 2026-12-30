# Market Data Replay

A Python toolkit for checking market events before computing metrics. It reads local JSON or JSONL, flags data quality problems and writes repaired copies for comparison. No exchange account, database or API key is required.

## One duplicate, two valid repairs

In the [sample feed](examples/trades.jsonl), trade A arrives late. Trade B arrives twice with the same timestamp but different sizes. All four records fit in one five-minute window.

| Policy | Trades in order, with sizes | Errors | Warnings | Five-minute volume |
| --- | --- | ---: | ---: | ---: |
| As received | B(3) A(2) B(4) C(5) | 1 | 1 | 14 |
| `keep_first` | A(2) B(3) C(5) | 0 | 0 | 10 |
| `keep_last` | A(2) B(4) C(5) | 0 | 0 | 11 |

**Both repaired files pass the checks.** The extra unit depends on whether the second B was a correction. Only the source feed can settle that question. The repair step chooses a record in arrival order before sorting by timestamp.

## Run the demo

[Download the ZIP](https://github.com/max-chad/market-data-replay/archive/refs/heads/main.zip), extract it and open a terminal in the project directory. With uv, run this single command. The first run may download Python and Pydantic.

```sh
uv run --no-config src/demo.py
```

With Python 3.12 or newer in a virtual environment, you can also run the demo directly.

```sh
python -m pip install "pydantic>=2.11.3,<3"
python src/demo.py
```

The [demo](src/crypto_platform/tools/replay_demo.py) uses synthetic trades and a temporary directory. After setup, it runs offline.

## Check and repair a file

These commands use the Python environment above. Choose a fresh output filename. A successful write replaces an existing output file, and the tool rejects paths that point back to the input.

```sh
python src/replay.py doctor-replay --input examples/trades.jsonl
python src/replay.py repair-replay --input examples/trades.jsonl --output repaired.jsonl --duplicate-strategy keep_last
python src/replay.py doctor-replay --input repaired.jsonl --strict
python src/replay.py compare-replays --baseline examples/trades.jsonl --candidate repaired.jsonl
```

The first report identifies a duplicate ID and an out-of-order timestamp. The repaired file has three events. The strict check exits with code 0 when the reported status is `ok`.

### Input and limits

- Each record needs `event_id`, `event_type`, `ts_source`, `venue_id` and `venue_type`. Include `ts_ingested` for repeatable output. Timestamps without an offset use UTC. See the [event schema](src/crypto_platform/core/events.py).
- Use unique event IDs across the entire input. If two venues reuse the same local ID, qualify it with the venue before merging their files.
- JSONL diagnostics read one line at a time and track IDs for duplicate checks. Repair and rule simulation load the file into memory. For large inputs, work with smaller files.
- Reports can include paths, event IDs and sample values. Keep your inputs and reports private. The CLI has no network publisher.

Run `python src/replay.py --help` for filtering, comparison and local rule simulation. The [replay code](src/crypto_platform/tools/replay.py) and [rolling metrics](src/crypto_platform/workers/enrichment.py) are separate so you can inspect how each step affects the result.

## Tests

```sh
python -m pip install "pytest>=9.0.3,<10"
python -m pytest -q
```

The tests cover malformed input, conflicting IDs, order-sensitive repairs, rule evaluation, rolling metrics and protection against overwriting source files.
