"""Deadline-aware planning, a virtual-clock runner, and delayed outcome evaluation."""

from __future__ import annotations

import re

import pandas as pd

from carbon_core import (
    ContractError,
    digest,
    event,
    finite_number,
    insert_frame,
    iso,
    now_utc,
    utc,
    warehouse,
)

HALF_HOUR = pd.Timedelta(minutes=30)
ALGORITHM = "greedy-comparison-v2"
STRATEGIES = ("earliest", "carbon", "capacity_greedy")


def example_jobs(decision_time):
    # These are explicit workload assumptions, not measured jobs from an actual data centre.
    ready = utc(decision_time).ceil("30min")
    specs = [
        ("etl_clickstream", 60, 0.30, 8),
        ("feature_store_refresh", 90, 0.60, 12),
        ("embedding_batch", 120, 1.20, 24),
        ("model_validation", 180, 0.80, 24),
        ("warehouse_compaction", 60, 0.50, 6),
        ("forecast_scoring", 30, 0.20, 4),
        ("report_generation", 30, 0.15, 8),
        ("training_experiment", 240, 1.50, 36),
        ("data_quality_scan", 30, 0.15, 4),
        ("image_preprocessing", 90, 0.90, 18),
        ("backup_export", 120, 0.40, 24),
        ("retrieval_index", 60, 0.65, 12),
    ]
    return [
        dict(
            job_id=name,
            earliest_start=iso(ready),
            deadline=iso(ready + pd.Timedelta(hours=hours)),
            duration_minutes=minutes,
            site_power_kw=power,
        )
        for name, minutes, power, hours in specs
    ]


def validate_jobs(jobs):
    if isinstance(jobs, pd.DataFrame):
        jobs = jobs.to_dict("records")
    if not isinstance(jobs, list) or not 1 <= len(jobs) <= 1000:
        raise ContractError("A workload must contain between 1 and 1000 job records")
    clean, seen = [], set()
    required = {"job_id", "earliest_start", "deadline", "duration_minutes", "site_power_kw"}
    for job in jobs:
        if not isinstance(job, dict) or not required.issubset(job):
            raise ContractError(f"Job columns must include {sorted(required)}")
        name = job["job_id"]
        if (
            not isinstance(name, str)
            or not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", name)
            or name in seen
        ):
            raise ContractError(
                "Job ids must be unique, with letters, digits, underscores, or hyphens"
            )
        seen.add(name)
        duration = finite_number(job["duration_minutes"], "duration_minutes")
        if duration < 30 or duration > 2880 or duration % 30:
            raise ContractError("Duration must be a multiple of 30 minutes between 30 and 2880")
        power = finite_number(job["site_power_kw"], "site_power_kw")
        if power <= 0:
            raise ContractError("Power must be positive")
        earliest, deadline = utc(job["earliest_start"]), utc(job["deadline"])
        if earliest >= deadline:
            raise ContractError("A deadline must follow the earliest start")
        clean.append(
            dict(
                job_id=name,
                earliest_start=iso(earliest),
                deadline=iso(deadline),
                duration_minutes=int(duration),
                site_power_kw=power,
            )
        )
    return sorted(clean, key=lambda x: (utc(x["deadline"]), x["job_id"]))


def compute_schedules(jobs, forecast, decision_time, capacity):
    # All strategies see the same forecast, capacity, and workload constraints.
    jobs = validate_jobs(jobs)
    if not isinstance(capacity, int) or isinstance(capacity, bool) or capacity < 1:
        raise ContractError("Worker capacity must be a positive integer")
    decision_time = utc(decision_time)
    series = {}
    for row in forecast.to_dict("records"):
        begin, end = utc(row["interval_start"]), utc(row["interval_end"])
        if end - begin != HALF_HOUR or begin != begin.floor("30min"):
            raise ContractError("Forecast intervals must be aligned 30-minute slots")
        if begin in series:
            raise ContractError("Duplicate forecast intervals")
        value = row["forecast_gco2_kwh"]
        series[begin] = (
            None if value is None or pd.isna(value) else finite_number(value, "forecast")
        )
    output, candidates = [], []
    for strategy in STRATEGIES:
        reserved = {}
        ordered_jobs = jobs
        if strategy == "capacity_greedy":
            # Reserve space for less flexible jobs first. This is still a heuristic.
            def slack(job):
                ready = max(utc(job["earliest_start"]), decision_time).ceil("30min")
                spare_time = (
                    utc(job["deadline"]) - ready - pd.Timedelta(minutes=job["duration_minutes"])
                )
                return spare_time, utc(job["deadline"]), job["job_id"]

            ordered_jobs = sorted(jobs, key=slack)
        for job in ordered_jobs:
            ready = max(utc(job["earliest_start"]), decision_time).ceil("30min")
            deadline = utc(job["deadline"])
            duration = pd.Timedelta(minutes=job["duration_minutes"])
            slots = int(duration / HALF_HOUR)
            possible = []
            for begin in sorted(series):
                finish = begin + duration
                if begin < ready or finish > deadline:
                    continue
                times = [begin + i * HALF_HOUR for i in range(slots)]
                if any(series.get(t) is None for t in times):
                    continue
                cost = job["site_power_kw"] * 0.5 * sum(series[t] for t in times)
                available = all(reserved.get(t, 0) < capacity for t in times)
                possible.append(
                    dict(
                        strategy=strategy,
                        job_id=job["job_id"],
                        start_at=begin,
                        end_at=finish,
                        predicted_gco2=cost,
                        capacity_available=available,
                        selected=False,
                    )
                )
            feasible = [candidate for candidate in possible if candidate["capacity_available"]]
            chosen = None
            if feasible:
                chosen = min(
                    feasible,
                    key=lambda x: (
                        (x["start_at"],)
                        if strategy == "earliest"
                        else (x["predicted_gco2"], x["start_at"])
                    ),
                )
                chosen["selected"] = True
                for i in range(slots):
                    t = chosen["start_at"] + i * HALF_HOUR
                    reserved[t] = reserved.get(t, 0) + 1
            reason = (
                ""
                if chosen
                else (
                    "deadline_too_short"
                    if ready + duration > deadline
                    else "worker_capacity"
                    if possible
                    else "incomplete_forecast_coverage"
                )
            )
            output.append(
                dict(
                    strategy=strategy,
                    job_id=job["job_id"],
                    status="scheduled" if chosen else "unscheduled",
                    reason=reason,
                    start_at=chosen["start_at"] if chosen else None,
                    end_at=chosen["end_at"] if chosen else None,
                    energy_kwh=job["site_power_kw"] * job["duration_minutes"] / 60,
                    predicted_gco2=chosen["predicted_gco2"] if chosen else None,
                )
            )
            candidates.extend(possible)
    return pd.DataFrame(output), pd.DataFrame(candidates)


def plan(
    config, jobs, decision_time=None, snapshot_id=None, scenario="live_grid_simulated_workloads"
):
    decision_time = utc(decision_time) if decision_time is not None else now_utc()
    jobs = validate_jobs(jobs)
    with warehouse(config) as connection:
        params = [decision_time.to_pydatetime()]
        clause = ""
        if snapshot_id:
            clause = "AND snapshot_id=?"
            params.append(snapshot_id)
        snapshot = connection.execute(
            f"""SELECT snapshot_id,received_at FROM snapshots
            WHERE kind='forecast' AND received_at<=? {clause}
            ORDER BY received_at DESC,snapshot_id DESC LIMIT 1""",
            params,
        ).fetchone()
        if not snapshot:
            raise ContractError("No forecast was captured by the requested decision time")
        snapshot_id, received_at = snapshot
        if decision_time - utc(received_at) > pd.Timedelta(minutes=config.forecast_max_age_minutes):
            raise ContractError("Latest captured forecast is stale; run ingestion again")
        forecast = connection.execute(
            "SELECT * FROM intensity_versions WHERE snapshot_id=? ORDER BY interval_start",
            [snapshot_id],
        ).df()
        if forecast.empty:
            raise ContractError("Selected forecast snapshot has no intervals")
        decision_id = digest(
            [snapshot_id, iso(decision_time), jobs, config.capacity, ALGORITHM, scenario]
        )[:24]
        if connection.execute(
            "SELECT 1 FROM decisions WHERE decision_id=?", [decision_id]
        ).fetchone():
            return decision_id
        schedules, candidates = compute_schedules(jobs, forecast, decision_time, config.capacity)
        schedules.insert(0, "decision_id", decision_id)
        if not candidates.empty:
            candidates.insert(0, "decision_id", decision_id)
        frame = pd.DataFrame(jobs)
        frame.insert(0, "decision_id", decision_id)
        connection.execute("BEGIN")
        try:
            connection.execute(
                "INSERT INTO decisions VALUES (?,?,?,?,?,?,?)",
                [
                    decision_id,
                    decision_time.to_pydatetime(),
                    snapshot_id,
                    config.capacity,
                    digest(jobs),
                    scenario,
                    ALGORITHM,
                ],
            )
            insert_frame(connection, "job_requests", frame, ignore=False)
            insert_frame(connection, "schedules", schedules, ignore=False)
            insert_frame(connection, "candidate_windows", candidates, ignore=False)
            connection.execute("COMMIT")
        except Exception:
            connection.execute("ROLLBACK")
            raise
        event(
            connection,
            config,
            decision_id,
            "plan",
            "succeeded",
            {"jobs": len(jobs), "forecast_snapshot_id": snapshot_id},
        )
        return decision_id


def simulate(config, decision_id, fail_once_job=None, max_attempts=2):
    # Advance simulated time without executing real workloads.
    if (
        not isinstance(max_attempts, int)
        or isinstance(max_attempts, bool)
        or not 1 <= max_attempts <= 5
    ):
        raise ValueError("max_attempts must be between 1 and 5")
    with warehouse(config) as connection:
        decision = connection.execute(
            "SELECT decided_at FROM decisions WHERE decision_id=?", [decision_id]
        ).fetchone()
        if not decision:
            raise ValueError("Unknown decision")
        old = connection.execute(
            "SELECT fail_once_job,max_attempts FROM simulations WHERE decision_id=?", [decision_id]
        ).fetchone()
        if old:
            if old != (fail_once_job, max_attempts):
                raise ContractError("This simulation already exists with a different retry policy")
            return {"new_events": 0, "decision_id": decision_id}
        schedules = connection.execute(
            "SELECT * FROM schedules WHERE decision_id=? AND status='scheduled' ORDER BY start_at,strategy,job_id",
            [decision_id],
        ).df()
        if fail_once_job and fail_once_job not in set(schedules.job_id):
            raise ValueError("The injected dispatch failure must refer to a scheduled job")
        recorded_at = now_utc()
        rows = []

        def add(row, kind, at, attempt, detail=""):
            rows.append(
                dict(
                    event_id=digest([decision_id, row["strategy"], row["job_id"], kind, attempt]),
                    decision_id=decision_id,
                    strategy=row["strategy"],
                    job_id=row["job_id"],
                    event_time=utc(at),
                    recorded_at=recorded_at,
                    event_type=kind,
                    attempt=attempt,
                    mode="virtual_clock",
                    detail=detail,
                )
            )

        for row in schedules.to_dict("records"):
            add(row, "queued", decision[0], 0)
            attempt = 1
            if row["job_id"] == fail_once_job:
                add(
                    row,
                    "dispatch_failed",
                    row["start_at"],
                    1,
                    "Injected failure before any execution or energy use",
                )
                if max_attempts == 1:
                    add(row, "failed", row["start_at"], 1, "Retry budget exhausted")
                    continue
                attempt = 2
                add(
                    row,
                    "retrying",
                    row["start_at"],
                    attempt,
                    "Immediate simulated retry before execution",
                )
            add(row, "running", row["start_at"], attempt)
            add(row, "succeeded", row["end_at"], attempt)
        connection.execute("BEGIN")
        try:
            insert_frame(connection, "job_events", pd.DataFrame(rows), ignore=False)
            virtual_end = schedules.end_at.max() if not schedules.empty else utc(decision[0])
            connection.execute(
                "INSERT INTO simulations VALUES (?,?,?,?,?)",
                [
                    decision_id,
                    fail_once_job,
                    max_attempts,
                    recorded_at.to_pydatetime(),
                    virtual_end.to_pydatetime(),
                ],
            )
            connection.execute("COMMIT")
        except Exception:
            connection.execute("ROLLBACK")
            raise
        event(
            connection,
            config,
            decision_id,
            "simulate",
            "succeeded",
            {"events": len(rows), "mode": "virtual_clock"},
        )
        return {"new_events": len(rows), "decision_id": decision_id}
