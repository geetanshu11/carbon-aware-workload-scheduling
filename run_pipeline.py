"""Small command-line entry point for collection, simulation, and reporting."""

import argparse
import json
import logging
from pathlib import Path
import sys
import uuid

from filelock import FileLock, Timeout
import pandas as pd
import requests

from carbon_core import (
    Config,
    ContractError,
    event,
    iso,
    now_utc,
    query,
    utc,
    warehouse,
    write_json,
)
from carbon_ingest import ingest, replay
from carbon_schedule import example_jobs, plan, simulate
from carbon_evaluate import evaluate
from carbon_report import publish
from verify_rebuild import bundled_archives, verify_rebuild


def latest_decision(config, requested=None):
    if requested:
        return requested
    decisions = query(
        config,
        "SELECT decision_id FROM decisions ORDER BY decided_at DESC,decision_id DESC LIMIT 1",
    )
    if decisions.empty:
        raise ValueError("No saved decisions. Run demo or run first.")
    return decisions.iloc[0, 0]


def reevaluate_all(config, as_of=None):
    as_of = utc(as_of) if as_of else now_utc()
    decisions = query(config, "SELECT decision_id FROM decisions ORDER BY decided_at,decision_id")
    return [evaluate(config, decision, as_of) for decision in decisions.decision_id]


def replay_directory(config, directory):
    manifests = sorted(Path(directory).rglob("manifest.json"))
    completed = [
        path
        for path in manifests
        if json.loads(path.read_text(encoding="utf-8")).get("status") == "complete"
    ]
    if not completed:
        raise ValueError("No complete raw captures found in the archive directory.")
    if len(completed) != len(manifests):
        logging.warning("Skipped %d unfinished captures.", len(manifests) - len(completed))
    return [replay(config, path) for path in completed]


def create_simulation(
    config, decision_time, jobs_csv=None, scenario="live_grid_synthetic_jobs", snapshot_id=None
):
    jobs = pd.read_csv(jobs_csv).to_dict("records") if jobs_csv else example_jobs(decision_time)
    decision_id = plan(config, jobs, decision_time, snapshot_id, scenario)
    write_json(
        config.root / "inputs" / f"{decision_id}_jobs.json",
        {
            "provenance": "user_supplied_assumptions"
            if jobs_csv
            else "synthetic_example_workloads",
            "decision_time": iso(decision_time),
            "jobs": jobs,
        },
    )
    simulate(config, decision_id)
    return decision_id


def execute(args, config):
    command = args.command
    if command == "demo":
        source = bundled_archives(config.root / "bundled_archives")
        loaded = replay_directory(config, source)
        # Include later historical observations in the local demo directory when available.
        # Replay later observations when present; otherwise use the bundled demo capture.
        original_captures = {item["capture_id"] for item in loaded}
        for path in sorted((config.root / "bronze").glob("*/manifest.json")):
            manifest = json.loads(path.read_text(encoding="utf-8"))
            if (
                manifest.get("status") == "complete"
                and manifest.get("capture_id") not in original_captures
            ):
                loaded.append(replay(config, path))
        # Select the original demo captures even when later history is present.
        items = [
            item
            for path in sorted(source.rglob("manifest.json"))
            for item in json.loads(path.read_text(encoding="utf-8"))["items"]
            if item["kind"] == "forecast"
        ]
        chosen = max(items, key=lambda item: (utc(item["received_at"]), item["snapshot_id"]))
        decision_time = utc(chosen["received_at"]) + pd.Timedelta(seconds=1)
        decision = create_simulation(
            config,
            decision_time,
            args.jobs_csv,
            "archived_grid_synthetic_jobs",
            chosen["snapshot_id"],
        )
        reevaluate_all(config)
        return dict(publish(config, decision), ingestion=loaded)
    if command == "run":
        loaded = ingest(config, mode=args.mode, progress=logging.info)
        decision = create_simulation(config, now_utc(), args.jobs_csv)
        reevaluate_all(config)
        return dict(publish(config, decision), ingestion=loaded)
    if command == "ingest":
        mode = "backfill" if args.start or args.end else args.mode
        return ingest(config, mode=mode, start=args.start, end=args.end, progress=logging.info)
    if command == "replay":
        if not args.archive_dir:
            raise ValueError("replay needs --archive-dir, for example data/live/bronze.")
        return {"captures": replay_directory(config, args.archive_dir)}
    if command == "simulate":
        decision_time = utc(args.decision_time) if args.decision_time else now_utc()
        scenario = (
            "saved_forecast_synthetic_jobs" if args.decision_time else "live_grid_synthetic_jobs"
        )
        decision = create_simulation(config, decision_time, args.jobs_csv, scenario)
        evaluate(config, decision)
        return publish(config, decision)
    if command == "evaluate":
        if query(config, "SELECT decision_id FROM decisions").empty:
            raise ValueError("No saved decisions to evaluate. Run demo or run first.")
        evaluations = reevaluate_all(config, args.as_of)
        return dict(
            publish(config, latest_decision(config, args.decision_id)), evaluations=evaluations
        )
    if command == "report":
        return publish(config, latest_decision(config, args.decision_id))
    if command == "verify":
        return verify_rebuild(config, config.root / "verification")
    raise ValueError(f"Unknown command: {command}")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "command",
        choices=["run", "demo", "ingest", "replay", "simulate", "evaluate", "report", "verify"],
    )
    parser.add_argument(
        "--root", help="Output folder; default data/demo for demo, data/live otherwise"
    )
    parser.add_argument("--history-days", type=int, default=7)
    parser.add_argument("--capacity", type=int, default=2)
    parser.add_argument("--mode", choices=["auto", "full", "incremental"], default="auto")
    parser.add_argument("--jobs-csv", help="CSV of job requests and assumed power")
    parser.add_argument("--archive-dir", help="Raw capture directory for replay")
    parser.add_argument(
        "--decision-time", help="Explicit UTC/offset time for simulate; forecast must already exist"
    )
    parser.add_argument("--decision-id", help="Saved decision to report; defaults to newest")
    parser.add_argument("--as-of", help="Evaluation cutoff, including timezone")
    parser.add_argument("--start", help="Historical backfill start, including timezone")
    parser.add_argument("--end", help="Historical backfill end, including timezone")
    args = parser.parse_args(argv)
    if (args.start or args.end) and args.command != "ingest":
        parser.error("--start/--end are only valid for ingest")
    if bool(args.start) != bool(args.end):
        parser.error("Backfill needs both --start and --end")
    if args.decision_time and args.command != "simulate":
        parser.error("--decision-time is only valid for simulate")
    if args.as_of and args.command != "evaluate":
        parser.error("--as-of is only valid for evaluate")
    logging.basicConfig(level=logging.INFO, format="%(levelname)s: %(message)s")
    try:
        root = args.root or ("data/demo" if args.command == "demo" else "data/live")
        config = Config(
            root=root,
            history_days=args.history_days,
            overlap_days=min(2, args.history_days),
            capacity=args.capacity,
        )
        config.root.mkdir(parents=True, exist_ok=True)
        # This also prevents two full commands from interleaving between stages.
        with FileLock(str(config.root / ".workflow.lock"), timeout=0):
            workflow_id = "workflow_" + uuid.uuid4().hex[:12]
            with warehouse(config) as con:
                event(con, config, workflow_id, args.command, "running")
            try:
                result = execute(args, config)
            except Exception as exc:
                with warehouse(config) as con:
                    event(con, config, workflow_id, args.command, "failed", {"error": str(exc)})
                raise
            with warehouse(config) as con:
                event(con, config, workflow_id, args.command, "succeeded")
        print(json.dumps(result, indent=2, default=str))
        return 0
    except Timeout:
        logging.error("Another process is using this data folder. Wait for it to finish.")
    except (ContractError, ValueError, OSError, requests.RequestException) as exc:
        logging.error("%s", exc)
    return 1


if __name__ == "__main__":
    sys.exit(main())
