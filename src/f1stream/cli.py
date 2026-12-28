"""Command line entry point."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from .bench import run_bench
from .clock import RealClock
from .config import ConfigError, load_config
from .pipeline import Pipeline
from .schema import SCHEMAS
from .source.openf1 import OpenF1Client
from .source.recorder import SessionRecorder


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="f1stream", description="Event-time streaming pipeline over OpenF1 timing data"
    )
    parser.add_argument("--config", default=None, help="path to config.yaml")
    sub = parser.add_subparsers(dest="command", required=True)

    run = sub.add_parser("run", help="run the pipeline")
    run.add_argument("--mode", choices=("replay", "live"), default="replay")
    run.add_argument("--speed", type=float, default=None, help="replay speed multiplier")
    run.add_argument("--minutes", type=float, default=30.0, help="live mode: how long to tail")
    run.add_argument(
        "--lateness-s",
        type=int,
        default=None,
        help="override stream.allowed_lateness_s for this run, to show the late-event path",
    )
    run.add_argument("--config", dest="sub_config", default=None)

    record = sub.add_parser("record", help="record a session to fixtures")
    record.add_argument("--session-key", type=int, required=True)
    record.add_argument("--out", default=None)
    record.add_argument("--config", dest="sub_config", default=None)

    bench = sub.add_parser("bench", help="measure sink writes and aggregate queries")
    bench.add_argument("--iterations", type=int, default=60)
    bench.add_argument("--config", dest="sub_config", default=None)

    sub.add_parser("schemas", help="print the declared event schemas")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    config_path = getattr(args, "sub_config", None) or args.config
    try:
        config = load_config(config_path)
    except ConfigError as exc:
        print(f"config error: {exc}", file=sys.stderr)
        return 2

    if args.command == "schemas":
        for name, schema in sorted(SCHEMAS.items()):
            print(f"{name} v{schema.version} fingerprint {schema.fingerprint}")
            for spec in schema.fields:
                required = "required" if spec.required else "optional"
                bounds = ""
                if spec.minimum is not None or spec.maximum is not None:
                    bounds = f" range [{spec.minimum}, {spec.maximum}]"
                print(f"  {spec.name}: {spec.kind} ({required}){bounds}")
        return 0

    if args.command == "record":
        client = OpenF1Client(config.source, RealClock())
        out_dir = Path(args.out) if args.out else Path("data/fixtures") / f"session_{args.session_key}"
        manifest = SessionRecorder(client, out_dir).record(args.session_key)
        print(f"recorded {args.session_key} to {manifest}")
        return 0

    if args.command == "bench":
        payload = run_bench(
            config,
            iterations=args.iterations,
            markdown_path=Path("docs/benchmark.md"),
            json_path=Path("artifacts/bench.json"),
        )
        print(json.dumps(payload["stats"], indent=2))
        return 0

    pipeline = Pipeline(config)
    summary = (
        pipeline.run_replay(args.speed, lateness_s=args.lateness_s)
        if args.mode == "replay"
        else pipeline.run_live(args.minutes)
    )
    print(json.dumps(summary.as_dict(), indent=2))
    print(summary.reconciliation_detail(), file=sys.stderr)
    if not summary.reconciles:
        print("reconciliation failed: event counts do not add up", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
