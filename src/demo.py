# /// script
# requires-python = ">=3.12"
# dependencies = ["pydantic>=2.11.3,<3"]
# ///
"""Compare two repairs of a synthetic replay without starting any services."""

import argparse
import sys


if __name__ == "__main__":
    argparse.ArgumentParser(description=__doc__).parse_args()
    sys.dont_write_bytecode = True
    setup = "Use Python 3.12+ with Pydantic 2, or run uv run --no-config src/demo.py"
    if sys.version_info < (3, 12):
        raise SystemExit(setup)
    try:
        import pydantic
    except ModuleNotFoundError as exc:
        raise SystemExit(setup) from exc
    if not pydantic.__version__.startswith("2."):
        raise SystemExit(setup)
    from crypto_platform.tools.replay_demo import replay_demo

    try:
        print(replay_demo())
    except (OSError, ValueError) as exc:
        raise SystemExit(f"Replay demo failed. {exc}") from exc
