"""Shared contracts and storage helpers for the carbon-aware compute platform."""

from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
import hashlib
import json
import logging
import math
import os
import uuid
import warnings

import duckdb
import pandas as pd
from filelock import FileLock

API_BASE = "https://api.carbonintensity.org.uk"
CONTRACT_VERSION = "1"


class ContractError(ValueError):
    pass


def now_utc():
    return pd.Timestamp.now(tz="UTC")


def utc(value):
    # Require a timezone offset to avoid ambiguous local timestamps.
    try:
        result = pd.Timestamp(value)
        if pd.isna(result) or result.tzinfo is None:
            raise ValueError("missing timezone")
        return result.tz_convert("UTC")
    except Exception as exc:
        raise ContractError(f"Expected an offset-aware timestamp: {value!r}") from exc


def iso(value):
    return utc(value).isoformat().replace("+00:00", "Z")


def api_time(value):
    return utc(value).strftime("%Y-%m-%dT%H:%MZ")


def canonical(value):
    return json.dumps(
        value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False
    )


def digest(value):
    data = value if isinstance(value, bytes) else canonical(value).encode()
    return hashlib.sha256(data).hexdigest()


def atomic_bytes(path, data):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_name(path.name + "." + uuid.uuid4().hex + ".partial")
    try:
        with temp.open("wb") as handle:
            handle.write(data)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temp, path)
    finally:
        temp.unlink(missing_ok=True)


def write_json(path, data):
    atomic_bytes(path, (json.dumps(data, indent=2, allow_nan=False, default=str) + "\n").encode())


def finite_number(value, name, nullable=False):
    if value is None and nullable:
        return None
    if isinstance(value, bool):
        raise ContractError(f"{name} cannot be a boolean")
    try:
        number = float(value)
    except (ValueError, TypeError) as exc:
        raise ContractError(f"{name} must be numeric") from exc
    if not math.isfinite(number) or number < 0:
        raise ContractError(f"{name} must be finite and non-negative")
    return number


@dataclass
class Config:
    root: Path = Path("data/live")
    history_days: int = 7
    chunk_days: int = 14
    overlap_days: int = 7
    full_refresh_days: int = 30
    max_retries: int = 4
    timeout_seconds: int = 45
    pause_seconds: float = 0.15
    forecast_max_age_minutes: int = 90
    capacity: int = 2

    def __post_init__(self):
        self.root = Path(self.root).resolve()
        for name in (
            "history_days",
            "chunk_days",
            "overlap_days",
            "full_refresh_days",
            "max_retries",
            "forecast_max_age_minutes",
            "capacity",
        ):
            value = getattr(self, name)
            if not isinstance(value, int) or isinstance(value, bool):
                raise ValueError(f"{name} must be an integer")
        if not 1 <= self.history_days <= 3650:
            raise ValueError("history_days must be between 1 and 3650")
        if not 1 <= self.chunk_days <= 14:
            raise ValueError("chunk_days must be between 1 and 14")
        if not 1 <= self.overlap_days <= self.history_days:
            raise ValueError("overlap_days must be positive and no longer than history_days")
        if not 1 <= self.capacity <= 100:
            raise ValueError("capacity must be between 1 and 100")
        if (
            self.max_retries < 0
            or self.forecast_max_age_minutes <= 0
            or self.full_refresh_days <= 0
        ):
            raise ValueError("Retry, refresh, and freshness settings are invalid")
        if finite_number(self.timeout_seconds, "timeout_seconds") <= 0:
            raise ValueError("timeout_seconds must be positive")
        finite_number(self.pause_seconds, "pause_seconds")

    @property
    def database(self):
        return self.root / "warehouse.duckdb"


@contextmanager
def warehouse(config):
    # One local writer at a time; the lock is released even if a stage fails.
    config.root.mkdir(parents=True, exist_ok=True)
    with FileLock(str(config.root / ".warehouse.lock"), timeout=0):
        connection = duckdb.connect(str(config.database))
        try:
            connection.execute("SET TimeZone='UTC'")
            connection.execute("SET memory_limit='1GB'")
            connection.execute("SET threads=2")
            connection.execute(
                (Path(__file__).parent / "sql/schema.sql").read_text(encoding="utf-8")
            )
            old = connection.execute(
                "SELECT value FROM project_meta WHERE key='contract_version'"
            ).fetchone()
            if old and old[0] != CONTRACT_VERSION:
                raise ContractError(
                    "This database needs a schema migration before it can be opened"
                )
            connection.execute(
                "INSERT OR IGNORE INTO project_meta VALUES ('contract_version',?)",
                [CONTRACT_VERSION],
            )
            yield connection
        finally:
            connection.close()


def query(config, sql, params=None):
    with warehouse(config) as connection:
        return connection.execute(sql, params or []).df()


def event(connection, config, run_id, task, status, details=None):
    record = dict(
        event_id=uuid.uuid4().hex,
        run_id=run_id,
        task=task,
        status=status,
        recorded_at=iso(now_utc()),
        details=details or {},
    )
    connection.execute(
        "INSERT INTO task_events VALUES (?,?,?,?,?,?)",
        [
            record["event_id"],
            run_id,
            task,
            status,
            record["recorded_at"],
            canonical(record["details"]),
        ],
    )
    log = config.root / "logs/events.jsonl"
    log.parent.mkdir(parents=True, exist_ok=True)
    try:
        with log.open("a", encoding="utf-8") as handle:
            handle.write(canonical(record) + "\n")
    except OSError as exc:
        warnings.warn(
            f"JSONL log could not be written; the database audit event is retained: {exc}",
            RuntimeWarning,
        )
    logging.getLogger("carbon").info("%s: %s", task, status)


def insert_frame(connection, table, frame, ignore=True):
    if frame.empty:
        return
    connection.register("_incoming_frame", frame)
    try:
        action = "INSERT OR IGNORE" if ignore else "INSERT"
        connection.execute(f"{action} INTO {table} BY NAME SELECT * FROM _incoming_frame")
    finally:
        connection.unregister("_incoming_frame")


def checkpoint(connection, key):
    row = connection.execute("SELECT value FROM checkpoints WHERE name=?", [key]).fetchone()
    return utc(row[0]) if row else None


def set_checkpoint(connection, key, value):
    connection.execute(
        "INSERT OR REPLACE INTO checkpoints VALUES (?,?)", [key, utc(value).to_pydatetime()]
    )
