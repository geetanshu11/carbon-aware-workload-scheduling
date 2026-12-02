"""Immutable API capture, validation, incremental loading, and offline replay."""

from __future__ import annotations

from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path
import gzip
import json
import re
import shutil
import time
import uuid

import pandas as pd
import requests

from carbon_core import (
    API_BASE,
    CONTRACT_VERSION,
    ContractError,
    api_time,
    atomic_bytes,
    checkpoint,
    digest,
    event,
    finite_number,
    insert_frame,
    iso,
    now_utc,
    set_checkpoint,
    utc,
    warehouse,
    write_json,
)


class APIClient:
    def __init__(self, config, session=None, sleep=time.sleep, on_retry=None):
        self.config = config
        self.session = session or requests.Session()
        self.sleep = sleep
        self.on_retry = on_retry or (lambda **kwargs: None)

    def get(self, path):
        # Retry temporary failures; surface authentication and invalid-request errors.
        url = API_BASE + path
        for attempt in range(self.config.max_retries + 1):
            try:
                response = self.session.get(
                    url,
                    timeout=self.config.timeout_seconds,
                    headers={
                        "Accept": "application/json",
                        "User-Agent": "CarbonComputePortfolio/1.0",
                    },
                )
                if response.status_code in (429, 500, 502, 503, 504):
                    if attempt == self.config.max_retries:
                        response.raise_for_status()
                    wait = min(2**attempt, 30)
                    retry_after = response.headers.get("Retry-After")
                    if retry_after:
                        try:
                            wait = max(wait, float(retry_after))
                        except ValueError:
                            try:
                                wait = max(
                                    wait,
                                    (
                                        parsedate_to_datetime(retry_after)
                                        - datetime.now(timezone.utc)
                                    ).total_seconds(),
                                )
                            except (ValueError, TypeError):
                                pass
                    if wait > 60:
                        raise RuntimeError(
                            f"Server requested a {wait:.0f}s wait; rerun after that interval"
                        )
                    self.on_retry(
                        url=url, attempt=attempt + 1, status=response.status_code, wait_seconds=wait
                    )
                    self.sleep(max(0, wait))
                    continue
                response.raise_for_status()
                received = now_utc()
                # Save successful HTTP response bytes before validating their body.
                # An HTML error or changed JSON contract then remains inspectable.
                self.sleep(self.config.pause_seconds)
                return response.content, received, response.headers.get("Date", "")
            except (requests.Timeout, requests.ConnectionError) as exc:
                if attempt == self.config.max_retries:
                    raise
                wait = min(2**attempt, 30)
                self.on_retry(
                    url=url, attempt=attempt + 1, error=type(exc).__name__, wait_seconds=wait
                )
                self.sleep(wait)
        raise RuntimeError("Retry loop finished without a response")


def split_range(start, end, days):
    current, end = utc(start), utc(end)
    if current >= end:
        raise ValueError("History start must precede history end")
    while current < end:
        stop = min(current + pd.Timedelta(days=days), end)
        yield current, stop
        current = stop


def capture(config, client, start, end, mode, progress=None):
    capture_id = now_utc().strftime("%Y%m%dT%H%M%S") + "_" + uuid.uuid4().hex[:8]
    folder = config.root / "bronze" / capture_id
    folder.mkdir(parents=True)
    manifest = dict(
        contract_version=CONTRACT_VERSION,
        capture_id=capture_id,
        scope="GB-national-30min",
        mode=mode,
        status="fetching",
        started_at=iso(now_utc()),
        history_start=iso(start),
        history_end=iso(end),
        items=[],
    )
    write_json(folder / "manifest.json", manifest)
    requests_to_make = []
    for low, high in split_range(start, end, config.chunk_days):
        for source in ("intensity", "generation"):
            requests_to_make.append(
                ("history_" + source, low, high, f"/{source}/{api_time(low)}/{api_time(high)}")
            )
    # Fetch forecasts last so historical backfills do not age the scheduling input.
    try:
        for kind, low, high, endpoint in requests_to_make:
            raw, received, http_date = client.get(endpoint)
            _save_response(folder, manifest, kind, low, high, endpoint, raw, received, http_date)
            if progress:
                progress(f"Captured {len(manifest['items'])}/{len(requests_to_make) + 1}: {kind}")
        low = now_utc().floor("30min")
        high = low + pd.Timedelta(hours=48)
        endpoint = f"/intensity/{api_time(low)}/fw48h"
        raw, received, http_date = client.get(endpoint)
        _save_response(folder, manifest, "forecast", low, high, endpoint, raw, received, http_date)
        manifest.update(status="complete", finished_at=iso(now_utc()))
        write_json(folder / "manifest.json", manifest)
        return folder / "manifest.json"
    except Exception as exc:
        manifest.update(status="failed", finished_at=iso(now_utc()), error=str(exc))
        write_json(folder / "manifest.json", manifest)
        raise


def _save_response(folder, manifest, kind, start, end, endpoint, raw, received, http_date):
    name = f"{len(manifest['items']):03d}_{kind}.json.gz"
    packed = gzip.compress(raw, mtime=0)
    atomic_bytes(folder / name, packed)
    checksum = digest(packed)
    manifest["items"].append(
        dict(
            snapshot_id=digest([manifest["capture_id"], name, checksum])[:32],
            kind=kind,
            path=name,
            sha256=checksum,
            received_at=iso(received),
            requested_start=iso(start),
            requested_end=iso(end),
            endpoint=endpoint,
            http_date=http_date,
        )
    )
    write_json(folder / "manifest.json", manifest)


def read_manifest(path):
    path = Path(path).resolve()
    manifest = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(manifest, dict):
        raise ContractError("Archive manifest must be an object")
    if manifest.get("status") != "complete" or manifest.get("contract_version") != CONTRACT_VERSION:
        raise ContractError("Replay requires a complete archive with this contract version")
    if (
        manifest.get("scope") != "GB-national-30min"
        or not isinstance(manifest.get("items"), list)
        or not manifest["items"]
    ):
        raise ContractError("Unexpected archive scope or empty archive")
    if not isinstance(manifest.get("capture_id"), str) or not re.fullmatch(
        r"[A-Za-z0-9_-]{1,80}", manifest["capture_id"]
    ):
        raise ContractError("Invalid capture id in archive manifest")
    seen = set()
    for item in manifest["items"]:
        required = {
            "path",
            "snapshot_id",
            "sha256",
            "kind",
            "received_at",
            "requested_start",
            "requested_end",
            "http_date",
        }
        if not isinstance(item, dict) or not required.issubset(item):
            raise ContractError("Archive response metadata is incomplete")
        if not isinstance(item["path"], str) or not re.fullmatch(r"[A-Za-z0-9_.-]+", item["path"]):
            raise ContractError("Archive member must be a simple filename")
        if not isinstance(item["snapshot_id"], str) or not re.fullmatch(
            r"[A-Za-z0-9_-]{1,80}", item["snapshot_id"]
        ):
            raise ContractError("Invalid snapshot id")
        member = path.parent / item["path"]
        if member.resolve().parent != path.parent or member.is_symlink() or not member.is_file():
            raise ContractError("Archive member must be a regular file inside its capture folder")
        if item["snapshot_id"] in seen:
            raise ContractError("Repeated snapshot id in manifest")
        seen.add(item["snapshot_id"])
        if digest(member.read_bytes()) != item["sha256"]:
            raise ContractError(f"Checksum mismatch: {item['path']}")
    return manifest


def normalize_archive(path):
    path = Path(path)
    manifest = read_manifest(path)
    snapshots, intensities, generations = [], [], []
    total_expected = dict(history_intensity=0, history_generation=0, forecast=0)
    total_present = dict(history_intensity=0, history_generation=0, forecast=0)
    null_forecasts = null_actuals = 0
    for item in manifest["items"]:
        kind = item["kind"]
        if kind not in total_expected:
            raise ContractError(f"Unknown snapshot kind: {kind}")
        low, high, received = (
            utc(item["requested_start"]),
            utc(item["requested_end"]),
            utc(item["received_at"]),
        )
        if low != low.floor("30min") or high != high.floor("30min") or low >= high:
            raise ContractError("Requested intervals must be aligned and nonempty")
        try:
            body = json.loads(gzip.decompress((path.parent / item["path"]).read_bytes()))
        except (ValueError, OSError) as exc:
            raise ContractError(f"Invalid JSON response in {kind}") from exc
        if not isinstance(body, dict) or "error" in body:
            raise ContractError(f"The API returned an invalid object or error in {kind}")
        data = body.get("data")
        if isinstance(data, dict):
            data = [data]
        if not isinstance(data, list) or not data:
            raise ContractError(f"Empty or malformed data in {kind}")
        seen = set()
        for row in data:
            if not isinstance(row, dict):
                raise ContractError("An API row must be an object")
            begin, finish = utc(row.get("from")), utc(row.get("to"))
            if finish - begin != pd.Timedelta(minutes=30) or begin != begin.floor("30min"):
                raise ContractError("Electricity intervals must be aligned 30-minute intervals")
            # Exclude the API's leading boundary interval; tables use [start, end).
            if begin < low or begin >= high or finish > high:
                continue
            if begin in seen:
                raise ContractError("Duplicate interval inside one API response")
            seen.add(begin)
            base = dict(snapshot_id=item["snapshot_id"], interval_start=begin, interval_end=finish)
            if kind in ("forecast", "history_intensity"):
                values = row.get("intensity")
                if not isinstance(values, dict):
                    raise ContractError("Missing intensity object")
                forecast = finite_number(values.get("forecast"), "forecast", nullable=True)
                actual = finite_number(values.get("actual"), "actual", nullable=True)
                null_forecasts += forecast is None
                if kind == "history_intensity":
                    null_actuals += actual is None
                index = values.get("index")
                if index is not None and not isinstance(index, str):
                    raise ContractError("Intensity index must be text or null")
                intensities.append(
                    dict(
                        **base,
                        forecast_gco2_kwh=forecast,
                        actual_gco2_kwh=actual,
                        intensity_index=index,
                    )
                )
            else:
                mix = row.get("generationmix")
                if not isinstance(mix, list) or not mix:
                    raise ContractError("Missing generation mix")
                fuels, shares = set(), []
                for entry in mix:
                    if not isinstance(entry, dict):
                        raise ContractError("Generation mix entries must be objects")
                    fuel = entry.get("fuel")
                    if not isinstance(fuel, str) or not fuel.strip() or fuel in fuels:
                        raise ContractError("Missing or duplicate generation fuel")
                    fuels.add(fuel)
                    share = finite_number(entry.get("perc"), "generation share")
                    if share > 100:
                        raise ContractError("A generation share cannot exceed 100%")
                    shares.append(share)
                    generations.append(dict(**base, fuel=fuel, share_pct=share))
                if abs(sum(shares) - 100) > 1.0:
                    raise ContractError(
                        f"Generation shares sum to {sum(shares):.3f}, outside rounding tolerance"
                    )
        if not seen:
            raise ContractError(f"No intervals remained inside the requested {kind} window")
        total_expected[kind] += int((high - low) / pd.Timedelta(minutes=30))
        total_present[kind] += len(seen)
        snapshots.append(
            dict(
                snapshot_id=item["snapshot_id"],
                capture_id=manifest["capture_id"],
                kind=kind,
                received_at=received,
                requested_start=low,
                requested_end=high,
                sha256=item["sha256"],
                raw_path=f"bronze/{manifest['capture_id']}/{item['path']}",
                http_date=item["http_date"],
            )
        )
    checks = []
    for kind in total_expected:
        missing = total_expected[kind] - total_present[kind]
        checks.append(
            dict(
                capture_id=manifest["capture_id"],
                check_name=kind + "_missing_intervals",
                status="warn" if missing else "pass",
                value=float(missing),
                details=f"{total_present[kind]} of {total_expected[kind]} requested intervals received",
            )
        )
    for name, number in [
        ("missing_forecast_values", null_forecasts),
        ("missing_historical_actuals", null_actuals),
    ]:
        checks.append(
            dict(
                capture_id=manifest["capture_id"],
                check_name=name,
                status="warn" if number else "pass",
                value=float(number),
                details="Null values remain null; no imputation",
            )
        )
    # Explicit types keep an all-null batch numeric and an empty batch readable.
    intensity_frame = typed_frame(
        intensities,
        {
            "snapshot_id": "string",
            "interval_start": "datetime64[ns, UTC]",
            "interval_end": "datetime64[ns, UTC]",
            "forecast_gco2_kwh": "Float64",
            "actual_gco2_kwh": "Float64",
            "intensity_index": "string",
        },
    )
    generation_frame = typed_frame(
        generations,
        {
            "snapshot_id": "string",
            "interval_start": "datetime64[ns, UTC]",
            "interval_end": "datetime64[ns, UTC]",
            "fuel": "string",
            "share_pct": "Float64",
        },
    )
    return (
        manifest,
        pd.DataFrame(snapshots),
        intensity_frame,
        generation_frame,
        pd.DataFrame(checks),
    )


def typed_frame(records, types):
    frame = pd.DataFrame(records, columns=list(types))
    return frame.astype(types)


def load_archive(connection, config, path, advance_checkpoints=False):
    manifest, snapshots, intensities, generations, checks = normalize_archive(path)
    for row in snapshots.itertuples():
        existing = connection.execute(
            "SELECT * FROM snapshots WHERE snapshot_id=?", [row.snapshot_id]
        ).df()
        if not existing.empty:
            old = existing.iloc[0]
            for column in snapshots.columns:
                left, right = old[column], getattr(row, column)
                if left != right:
                    raise ContractError(
                        "A snapshot id already exists with different content or metadata"
                    )
    capture_id = manifest["capture_id"]
    silver = config.root / "silver" / capture_id
    silver.mkdir(parents=True, exist_ok=True)
    for name, frame in [("intensity", intensities), ("generation", generations)]:
        target = silver / (name + ".parquet")
        temporary = target.with_suffix(".parquet.partial")
        frame.to_parquet(temporary, index=False)
        temporary.replace(target)
    write_json(silver / "quality.json", checks.to_dict("records"))
    before = [
        connection.execute(f"SELECT count(*) FROM {t}").fetchone()[0]
        for t in ("intensity_versions", "generation_versions")
    ]
    connection.execute("BEGIN")
    try:
        for table, frame in [
            ("snapshots", snapshots),
            ("intensity_versions", pd.read_parquet(silver / "intensity.parquet")),
            ("generation_versions", pd.read_parquet(silver / "generation.parquet")),
            ("quality_checks", checks),
        ]:
            insert_frame(connection, table, frame)
        if advance_checkpoints:
            high = utc(manifest["history_end"])
            old = checkpoint(connection, "history_requested_until")
            set_checkpoint(connection, "history_requested_until", max(old, high) if old else high)
            if not checkpoint(connection, "initial_history_start"):
                set_checkpoint(connection, "initial_history_start", manifest["history_start"])
            if manifest["mode"] == "full":
                set_checkpoint(connection, "last_full_received_at", manifest["finished_at"])
        connection.execute("COMMIT")
    except Exception:
        connection.execute("ROLLBACK")
        raise
    after = [
        connection.execute(f"SELECT count(*) FROM {t}").fetchone()[0]
        for t in ("intensity_versions", "generation_versions")
    ]
    return dict(
        capture_id=capture_id,
        intensity_rows=after[0] - before[0],
        generation_rows=after[1] - before[1],
        snapshots=len(snapshots),
        warnings=int((checks.status == "warn").sum()),
        manifest=str(Path(path).resolve()),
    )


def ingest(config, mode="auto", start=None, end=None, client=None, progress=print):
    if mode not in ("auto", "full", "incremental", "backfill"):
        raise ValueError("Unknown ingestion mode")
    if (start is not None or end is not None) and mode not in ("backfill", "full", "incremental"):
        raise ValueError("Use an explicit mode when supplying history boundaries")
    if mode not in ("auto", "full", "incremental", "backfill"):
        raise ValueError("mode must be auto, full, incremental, or backfill")
    run_id = "ingest_" + uuid.uuid4().hex
    with warehouse(config) as connection:
        cutoff = utc(end).floor("30min") if end else now_utc().floor("30min")
        previous = checkpoint(connection, "history_requested_until")
        full_at = checkpoint(connection, "last_full_received_at")
        chosen = mode
        if mode == "auto":
            chosen = (
                "full"
                if not previous
                or not full_at
                or now_utc() - full_at >= pd.Timedelta(days=config.full_refresh_days)
                else "incremental"
            )
        if chosen == "incremental" and not previous:
            chosen = "full"
        if chosen == "backfill" and (not start or not end):
            raise ValueError("Backfill requires explicit start and end timestamps")
        if cutoff > now_utc().floor("30min"):
            raise ValueError(
                "Historical data cannot be requested beyond the current interval boundary"
            )
        initial = checkpoint(connection, "initial_history_start")
        low = (
            utc(start).floor("30min")
            if start
            else (
                max(initial, previous - pd.Timedelta(days=config.overlap_days))
                if chosen == "incremental"
                else cutoff.floor("D") - pd.Timedelta(days=config.history_days)
            )
        )
        if previous and chosen == "incremental" and cutoff < previous:
            raise ValueError("Incremental cutoff cannot precede the committed checkpoint")
        connection.execute(
            "INSERT INTO pipeline_runs(run_id,mode,started_at,status) VALUES (?,?,?,?)",
            [run_id, chosen, now_utc().to_pydatetime(), "running"],
        )
        client = client or APIClient(
            config,
            on_retry=lambda **details: event(connection, config, run_id, "http", "retry", details),
        )
        path = None
        try:
            event(
                connection,
                config,
                run_id,
                "capture",
                "running",
                {"start": iso(low), "end": iso(cutoff)},
            )
            path = capture(config, client, low, cutoff, chosen, progress)
            event(
                connection,
                config,
                run_id,
                "capture",
                "succeeded",
                {"manifest": str(path.relative_to(config.root))},
            )
            event(connection, config, run_id, "validate_and_load", "running")
            result = load_archive(
                connection, config, path, advance_checkpoints=(chosen != "backfill")
            )
            event(connection, config, run_id, "validate_and_load", "succeeded", result)
            connection.execute(
                "UPDATE pipeline_runs SET status=?,finished_at=?,capture_id=?,intensity_rows=?,generation_rows=? WHERE run_id=?",
                [
                    "succeeded",
                    now_utc().to_pydatetime(),
                    result["capture_id"],
                    result["intensity_rows"],
                    result["generation_rows"],
                    run_id,
                ],
            )
            return dict(result, run_id=run_id, mode=chosen)
        except Exception as exc:
            connection.execute(
                "UPDATE pipeline_runs SET status=?,finished_at=?,error=? WHERE run_id=?",
                ["failed", now_utc().to_pydatetime(), str(exc), run_id],
            )
            event(connection, config, run_id, "ingestion", "failed", {"error": str(exc)})
            write_json(
                config.root / "quarantine" / f"{run_id}.json",
                dict(error=str(exc), manifest=str(path) if path else None),
            )
            raise


def replay(config, manifest_path):
    """Load one archived capture without moving live API checkpoints."""
    source = Path(manifest_path).resolve()
    run_id = "replay_" + uuid.uuid4().hex
    with warehouse(config) as connection:
        connection.execute(
            "INSERT INTO pipeline_runs(run_id,mode,started_at,status) VALUES (?,?,?,?)",
            [run_id, "replay", now_utc().to_pydatetime(), "running"],
        )
        try:
            manifest = read_manifest(source)
            destination = config.root / "bronze" / manifest["capture_id"]
            if destination.resolve() != source.parent:
                if destination.exists():
                    existing = read_manifest(destination / "manifest.json")
                    if digest(existing) != digest(manifest):
                        raise ContractError("A different archive already uses this capture id")
                else:
                    # Publish a complete directory, so an interrupted copy is safe to retry.
                    temporary = destination.with_name(destination.name + ".partial")
                    if temporary.exists():
                        shutil.rmtree(temporary)
                    shutil.copytree(source.parent, temporary)
                    temporary.rename(destination)
            result = load_archive(connection, config, destination / "manifest.json")
            connection.execute(
                "UPDATE pipeline_runs SET status=?,finished_at=?,capture_id=?,intensity_rows=?,generation_rows=? WHERE run_id=?",
                [
                    "succeeded",
                    now_utc().to_pydatetime(),
                    result["capture_id"],
                    result["intensity_rows"],
                    result["generation_rows"],
                    run_id,
                ],
            )
            event(connection, config, run_id, "replay", "succeeded", result)
            return result
        except Exception as exc:
            connection.execute(
                "UPDATE pipeline_runs SET status=?,finished_at=?,error=? WHERE run_id=?",
                ["failed", now_utc().to_pydatetime(), str(exc), run_id],
            )
            event(connection, config, run_id, "replay", "failed", {"error": str(exc)})
            raise
