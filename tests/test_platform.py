import gzip
import json
import zipfile
from pathlib import Path

import pandas as pd
import pytest
import requests
from filelock import FileLock, Timeout

import carbon_ingest
from carbon_core import (
    Config,
    ContractError,
    canonical,
    checkpoint,
    digest,
    insert_frame,
    iso,
    query,
    utc,
    warehouse,
    write_json,
)
from carbon_ingest import (
    APIClient,
    _save_response,
    ingest,
    load_archive,
    normalize_archive,
    read_manifest,
    replay,
    split_range,
)
from carbon_schedule import STRATEGIES, compute_schedules, plan, simulate, validate_jobs
from carbon_evaluate import evaluate
from verify_rebuild import safe_restore


@pytest.fixture
def config(tmp_path):
    return Config(root=tmp_path / "runtime", history_days=2, overlap_days=1, pause_seconds=0)


def archive_fixture(
    folder, capture_id="fixture", forecast_values=None, received="2025-01-01T00:00:00Z"
):
    folder = Path(folder) / capture_id
    folder.mkdir(parents=True)
    start = utc("2025-01-01T00:00:00Z")
    end = start + pd.Timedelta(hours=4)
    manifest = dict(
        contract_version="1",
        capture_id=capture_id,
        scope="GB-national-30min",
        mode="full",
        status="complete",
        history_start=iso(start),
        history_end=iso(end),
        started_at=received,
        finished_at=received,
        items=[],
    )
    values = forecast_values or [200, 180, 60, 70, 120, 130, 180, 200]
    for kind in ("history_intensity", "history_generation", "forecast"):
        rows = []
        # Include the leading API boundary row to test half-open interval filtering.
        for i in range(-1, 8):
            begin = start + pd.Timedelta(minutes=30 * i)
            row = {"from": iso(begin), "to": iso(begin + pd.Timedelta(minutes=30))}
            if kind == "history_generation":
                row["generationmix"] = [dict(fuel="wind", perc=60), dict(fuel="gas", perc=40)]
            else:
                row["intensity"] = dict(
                    forecast=values[max(0, i)],
                    actual=None if kind == "forecast" else 100 + i,
                    index="low",
                )
            rows.append(row)
        _save_response(
            folder,
            manifest,
            kind,
            start,
            end,
            "/fixture",
            canonical({"data": rows}).encode(),
            utc(received),
            "fixture",
        )
    write_json(folder / "manifest.json", manifest)
    return folder / "manifest.json"


def change_archive(path, kind, edit):
    manifest = json.loads(path.read_text())
    item = next(x for x in manifest["items"] if x["kind"] == kind)
    member = path.parent / item["path"]
    body = json.loads(gzip.decompress(member.read_bytes()))
    edit(body)
    packed = gzip.compress(canonical(body).encode(), mtime=0)
    member.write_bytes(packed)
    item["sha256"] = digest(packed)
    write_json(path, manifest)


def job(
    name="job",
    minutes=60,
    power=1.0,
    earliest="2025-01-01T00:00:00Z",
    deadline="2025-01-01T04:00:00Z",
):
    return dict(
        job_id=name,
        earliest_start=earliest,
        deadline=deadline,
        duration_minutes=minutes,
        site_power_kw=power,
    )


def forecast(values):
    starts = pd.date_range("2025-01-01", periods=len(values), freq="30min", tz="UTC")
    return pd.DataFrame(
        dict(
            interval_start=starts,
            interval_end=starts + pd.Timedelta(minutes=30),
            forecast_gco2_kwh=values,
        )
    )


@pytest.mark.parametrize("value", ["2025-01-01", "bad", None])
def test_ambiguous_timestamps_are_rejected(value):
    with pytest.raises(ContractError):
        utc(value)


def test_offsets_across_dst_are_unambiguous():
    a = utc("2025-10-26T01:30:00+01:00")
    b = utc("2025-10-26T01:30:00+00:00")
    assert b - a == pd.Timedelta(hours=1)


def test_chunk_boundaries_are_contiguous_and_bounded():
    chunks = list(split_range("2025-01-01T00:00Z", "2025-02-01T00:00Z", 14))
    assert len(chunks) == 3
    assert all(b - a <= pd.Timedelta(days=14) for a, b in chunks)
    assert chunks[0][1] == chunks[1][0]


def test_boundary_filter_and_generation_normalization(tmp_path):
    _, s, i, g, q = normalize_archive(archive_fixture(tmp_path))
    assert len(s) == 3 and len(i) == 16 and len(g) == 16
    assert set(q.status) == {"pass"}
    assert i.interval_start.min() == utc("2025-01-01T00:00Z")


@pytest.mark.parametrize(
    "field,bad", [("forecast", -1), ("forecast", True), ("actual", "not-a-number")]
)
def test_bad_intensity_contract(tmp_path, field, bad):
    p = archive_fixture(tmp_path)
    change_archive(p, "history_intensity", lambda b: b["data"][1]["intensity"].update({field: bad}))
    with pytest.raises(ContractError):
        normalize_archive(p)


def test_null_estimates_remain_null(tmp_path):
    p = archive_fixture(tmp_path)
    change_archive(p, "history_intensity", lambda b: b["data"][1]["intensity"].update(actual=None))
    *_, q = normalize_archive(p)
    assert q.loc[q.check_name == "missing_historical_actuals", "value"].iloc[0] == 1


def test_invalid_generation_total_fails(tmp_path):
    p = archive_fixture(tmp_path)
    change_archive(
        p, "history_generation", lambda b: b["data"][1]["generationmix"][0].update(perc=30)
    )
    with pytest.raises(ContractError):
        normalize_archive(p)


def test_duplicate_interval_fails(tmp_path):
    p = archive_fixture(tmp_path)
    change_archive(p, "forecast", lambda b: b["data"].append(b["data"][1]))
    with pytest.raises(ContractError):
        normalize_archive(p)


def test_missing_interval_warns_and_does_not_impute(tmp_path):
    p = archive_fixture(tmp_path)
    change_archive(p, "forecast", lambda b: b["data"].pop(3))
    _, _, i, _, q = normalize_archive(p)
    assert len(i) == 15
    assert q.loc[q.check_name == "forecast_missing_intervals", "value"].iloc[0] == 1


def test_checksum_tampering_fails(tmp_path):
    p = archive_fixture(tmp_path)
    member = next(p.parent.glob("*.gz"))
    member.write_bytes(member.read_bytes() + b"changed")
    with pytest.raises(ContractError, match="Checksum"):
        read_manifest(p)


def test_archive_path_traversal_fails(tmp_path):
    p = archive_fixture(tmp_path)
    m = json.loads(p.read_text())
    m["items"][0]["path"] = "../escape.gz"
    write_json(p, m)
    with pytest.raises(ContractError):
        read_manifest(p)


def test_capture_id_cannot_escape_replay_root(tmp_path):
    p = archive_fixture(tmp_path)
    m = json.loads(p.read_text())
    m["capture_id"] = "../../escape"
    write_json(p, m)
    with pytest.raises(ContractError):
        read_manifest(p)


def test_replay_idempotency_and_no_live_checkpoint(config, tmp_path):
    p = archive_fixture(tmp_path / "source")
    a = replay(config, p)
    b = replay(config, p)
    assert a["intensity_rows"] == 16 and b["intensity_rows"] == 0 and b["generation_rows"] == 0
    assert query(config, "SELECT * FROM checkpoints").empty


def test_failed_load_rolls_back_data_and_checkpoint(config, tmp_path, monkeypatch):
    p = archive_fixture(tmp_path / "source")
    original = carbon_ingest.insert_frame

    def fail(con, table, frame, *args, **kwargs):
        if table == "generation_versions":
            raise RuntimeError("injected write failure")
        return original(con, table, frame, *args, **kwargs)

    monkeypatch.setattr(carbon_ingest, "insert_frame", fail)
    with warehouse(config) as con:
        with pytest.raises(RuntimeError):
            load_archive(con, config, p, advance_checkpoints=True)
        assert con.execute("SELECT count(*) FROM snapshots").fetchone()[0] == 0
        assert checkpoint(con, "history_requested_until") is None


def test_failed_ingestion_records_failure(config, tmp_path, monkeypatch):
    p = archive_fixture(config.root / "bronze")
    change_archive(p, "forecast", lambda b: b["data"].clear())
    monkeypatch.setattr(carbon_ingest, "capture", lambda *a, **kw: p)
    with pytest.raises(ContractError):
        ingest(config, progress=None)
    assert query(config, "SELECT status FROM pipeline_runs").iloc[0, 0] == "failed"
    assert query(config, "SELECT * FROM checkpoints").empty


def test_received_history_revisions_are_retained(config, tmp_path):
    a = archive_fixture(tmp_path / "source", "first", received="2025-01-01T05:00Z")
    b = archive_fixture(tmp_path / "source", "second", received="2025-01-01T06:00Z")
    change_archive(
        b, "history_intensity", lambda body: body["data"][1]["intensity"].update(actual=999)
    )
    replay(config, a)
    replay(config, b)
    assert query(config, "SELECT count(*) n FROM intensity_versions").iloc[0, 0] == 32
    assert (
        query(
            config, "SELECT actual_gco2_kwh FROM v_intensity_latest ORDER BY interval_start"
        ).iloc[0, 0]
        == 999
    )


def test_revised_generation_mix_does_not_keep_a_removed_fuel(config, tmp_path):
    a = archive_fixture(tmp_path / "source", "first", received="2025-01-01T05:00Z")
    b = archive_fixture(tmp_path / "source", "second", received="2025-01-01T06:00Z")

    def update(body):
        for row in body["data"]:
            row["generationmix"] = [dict(fuel="wind", perc=100)]

    change_archive(b, "history_generation", update)
    replay(config, a)
    replay(config, b)
    assert set(query(config, "SELECT fuel FROM v_generation_latest").fuel) == {"wind"}


def test_snapshot_identity_conflict_is_rejected(config, tmp_path):
    p = archive_fixture(tmp_path / "source")
    replay(config, p)
    loaded = config.root / "bronze/fixture/manifest.json"
    change_archive(
        loaded, "history_intensity", lambda b: b["data"][1]["intensity"].update(actual=900)
    )
    with warehouse(config) as con:
        with pytest.raises(ContractError, match="different content"):
            load_archive(con, config, loaded)


def test_incremental_uses_overlap_and_committed_checkpoint(config, tmp_path, monkeypatch):
    p = archive_fixture(config.root / "bronze")
    calls = []

    def fake_capture(cfg, client, start, end, mode, progress):
        calls.append((start, end, mode))
        return p

    monkeypatch.setattr(carbon_ingest, "capture", fake_capture)
    ingest(config, mode="full", end="2025-01-01T04:00:00Z", progress=None)
    ingest(config, mode="incremental", end="2025-01-02T04:00:00Z", progress=None)
    assert calls[-1][0] == utc("2025-01-01T00:00:00Z")
    assert calls[-1][2] == "incremental"


def test_explicit_backfill_does_not_advance_live_checkpoint(config, monkeypatch):
    p = archive_fixture(config.root / "bronze")
    monkeypatch.setattr(carbon_ingest, "capture", lambda *a, **kw: p)
    ingest(
        config,
        mode="backfill",
        start="2025-01-01T00:00:00Z",
        end="2025-01-01T04:00:00Z",
        progress=None,
    )
    assert query(config, "SELECT * FROM checkpoints").empty


class Response:
    def __init__(self, status, body=None, headers=None):
        self.status_code = status
        self.headers = headers or {}
        self.body = body or {"data": [{}]}
        self.content = canonical(self.body).encode()

    def json(self):
        return self.body

    def raise_for_status(self):
        if self.status_code >= 400:
            raise requests.HTTPError(str(self.status_code))


class Session:
    def __init__(self, items):
        self.items = list(items)
        self.calls = 0

    def get(self, *args, **kwargs):
        self.calls += 1
        item = self.items.pop(0)
        if isinstance(item, Exception):
            raise item
        return item


def test_http_429_retry(config):
    session = Session([Response(429, headers={"Retry-After": "2"}), Response(200)])
    waits = []
    APIClient(config, session, sleep=waits.append).get("/intensity")
    assert session.calls == 2 and 2 in waits


def test_auth_error_is_not_retried(config):
    s = Session([Response(403)])
    with pytest.raises(requests.HTTPError):
        APIClient(config, s, sleep=lambda x: None).get("/intensity")
    assert s.calls == 1


def test_timeout_retry(config):
    s = Session([requests.Timeout(), Response(200)])
    APIClient(config, s, sleep=lambda x: None).get("/intensity")
    assert s.calls == 2


def test_upstream_error_response_is_archived_then_rejected(config, tmp_path):
    raw, received, date = APIClient(
        config, Session([Response(200, {"error": "unavailable"})]), sleep=lambda x: None
    ).get("/intensity")
    p = archive_fixture(tmp_path)
    change_archive(p, "forecast", lambda body: body.update(error="unavailable"))
    with pytest.raises(ContractError, match="error"):
        normalize_archive(p)
    assert json.loads(raw) == {"error": "unavailable"}


@pytest.mark.parametrize(
    "change",
    [
        {"duration_minutes": 45},
        {"site_power_kw": 0},
        {"site_power_kw": float("inf")},
        {"deadline": "2025-01-01T00:00Z"},
    ],
)
def test_invalid_jobs_rejected(change):
    j = job()
    j.update(change)
    with pytest.raises(ContractError):
        validate_jobs([j])


def test_duplicates_rejected():
    with pytest.raises(ContractError):
        validate_jobs([job(), job()])


def test_cost_units_and_lowest_contiguous_window():
    s, c = compute_schedules(
        [job()], forecast([200, 180, 60, 70, 120, 130, 180, 200]), "2025-01-01T00:00Z", 1
    )
    b = s[s.strategy == "earliest"].iloc[0]
    o = s[s.strategy == "carbon"].iloc[0]
    assert b.predicted_gco2 == 190 and o.predicted_gco2 == 65
    assert o.energy_kwh == 1 and o.start_at == utc("2025-01-01T01:00Z")


def test_missing_forecast_cannot_be_bridged():
    s, _ = compute_schedules(
        [job(minutes=120)], forecast([100, None, 20, 10]), "2025-01-01T00:00Z", 1
    )
    assert set(s.reason) == {"incomplete_forecast_coverage"}


def test_deadline_infeasibility_is_explicit():
    s, _ = compute_schedules(
        [job(minutes=60, deadline="2025-01-01T00:30Z")], forecast([100] * 8), "2025-01-01T00:00Z", 1
    )
    assert set(s.reason) == {"deadline_too_short"}


def test_capacity_is_never_exceeded():
    jobs = [job(name=f"job{i}", minutes=60) for i in range(4)]
    s, _ = compute_schedules(
        jobs, forecast([100, 50, 10, 10, 50, 60, 70, 80]), "2025-01-01T00:00Z", 1
    )
    for strategy in STRATEGIES:
        slots = []
        for row in s[(s.strategy == strategy) & (s.status == "scheduled")].itertuples():
            slots.extend(pd.date_range(row.start_at, row.end_at, freq="30min", inclusive="left"))
        assert len(slots) == len(set(slots))


def test_ties_choose_earliest_slot():
    s, _ = compute_schedules([job()], forecast([100] * 8), "2025-01-01T00:00Z", 1)
    assert len(set(s.start_at)) == 1


def test_ready_time_rounds_up_not_down():
    s, _ = compute_schedules([job()], forecast([100] * 8), "2025-01-01T00:01Z", 1)
    assert s.start_at.min() == utc("2025-01-01T00:30Z")


def test_future_capture_cannot_inform_past_decision(config, tmp_path):
    replay(config, archive_fixture(tmp_path / "source", received="2025-01-01T01:00Z"))
    with pytest.raises(ContractError, match="No forecast"):
        plan(config, [job()], "2025-01-01T00:00Z")


def test_stale_forecast_blocks_planning(config, tmp_path):
    replay(config, archive_fixture(tmp_path / "source"))
    with pytest.raises(ContractError, match="stale"):
        plan(config, [job()], "2025-01-01T02:00Z")


def test_historical_forecast_is_never_a_planning_snapshot(config, tmp_path):
    replay(config, archive_fixture(tmp_path / "source"))
    with warehouse(config) as con:
        con.execute("DELETE FROM snapshots WHERE kind='forecast'")
    with pytest.raises(ContractError, match="No forecast"):
        plan(config, [job()], "2025-01-01T00:01Z")


def test_plan_and_simulation_are_idempotent(config, tmp_path):
    replay(config, archive_fixture(tmp_path / "source"))
    d = plan(config, [job()], "2025-01-01T00:00Z")
    assert plan(config, [job()], "2025-01-01T00:00Z") == d
    a = simulate(config, d, fail_once_job="job")
    b = simulate(config, d, fail_once_job="job")
    assert a["new_events"] == 15 and b["new_events"] == 0
    states = query(config, "SELECT event_type FROM job_events")
    assert list(states.event_type).count("succeeded") == 3


def test_retry_budget_exhaustion_is_visible(config, tmp_path):
    replay(config, archive_fixture(tmp_path / "source"))
    d = plan(config, [job()], "2025-01-01T00:00Z")
    simulate(config, d, fail_once_job="job", max_attempts=1)
    assert (
        query(config, "SELECT count(*) n FROM job_events WHERE event_type='failed'").iloc[0, 0] == 3
    )
    with pytest.raises(ContractError):
        simulate(config, d, fail_once_job="job", max_attempts=2)


def test_future_outcomes_remain_pending(config, tmp_path):
    replay(config, archive_fixture(tmp_path / "source"))
    d = plan(config, [job()], "2025-01-01T00:00Z")
    simulate(config, d)
    evaluate(config, d, "2025-01-01T00:01Z")
    e = query(config, "SELECT * FROM v_evaluation_latest")
    assert set(e.status) == {"pending_future"} and e.estimated_gco2.isna().all()


def test_late_actuals_excluded_before_they_arrive(config, tmp_path):
    replay(config, archive_fixture(tmp_path / "source", received="2025-01-01T00:00Z"))
    d = plan(config, [job()], "2025-01-01T00:00Z")
    simulate(config, d)
    with warehouse(config) as con:
        con.execute(
            "UPDATE snapshots SET received_at=? WHERE kind='history_intensity'",
            [utc("2025-01-02T00:00Z").to_pydatetime()],
        )
    evaluate(config, d, "2025-01-01T06:00Z")
    assert set(query(config, "SELECT status FROM v_evaluation_latest").status) == {
        "pending_actuals"
    }


def test_synthetic_lab_distinguishes_projected_and_evaluated(tmp_path):
    cfg, result = run_lab(tmp_path / "lab")
    row = result.iloc[0]
    assert row.predicted_difference_gco2 == 165
    assert row.evaluated_difference_gco2 == 100
    d = row.decision_id
    count = query(cfg, "SELECT count(*) n FROM evaluations").iloc[0, 0]
    evaluate(cfg, d, "2025-01-01T06:00Z")
    assert query(cfg, "SELECT count(*) n FROM evaluations").iloc[0, 0] == count


def test_active_lock_blocks_second_writer(config):
    config.root.mkdir()
    with FileLock(str(config.root / ".warehouse.lock")):
        with pytest.raises(Timeout):
            with warehouse(config):
                pass
    with warehouse(config) as con:
        assert con.execute("SELECT 1").fetchone()[0] == 1


def test_archive_restore_keeps_existing_work(tmp_path):
    archive = tmp_path / "source.zip"
    with zipfile.ZipFile(archive, "w") as z:
        z.writestr("file.txt", "hello")
    restored = safe_restore(archive, tmp_path / "restored")
    assert (restored / "file.txt").read_text() == "hello"
    with pytest.raises(ValueError):
        safe_restore(archive, restored)


@pytest.mark.parametrize(
    "name", ["../escape", "/absolute", "folder/../../escape", "folder\\escape", "C:/escape"]
)
def test_unsafe_zip_paths_rejected(tmp_path, name):
    p = tmp_path / "bad.zip"
    with zipfile.ZipFile(p, "w") as z:
        z.writestr(name, "bad")
    with pytest.raises(ValueError):
        safe_restore(p, tmp_path / "out")


def test_equivalent_zip_paths_are_not_overwritten(tmp_path):
    p = tmp_path / "duplicate.zip"
    with zipfile.ZipFile(p, "w") as z:
        z.writestr("folder/file.txt", "one")
        z.writestr("folder/./file.txt", "two")
    with pytest.raises(ValueError):
        safe_restore(p, tmp_path / "out")


def run_lab(root):
    config = Config(root=root)
    with warehouse(config) as con:
        if con.execute("SELECT count(*) FROM snapshots").fetchone()[0]:
            raise ValueError("The synthetic lab requires a fresh database")
        first = utc("2025-01-01T00:00:00Z")
        forecast = [240, 220, 60, 70, 180, 170, 260, 250]
        actual = [200, 210, 100, 110, 160, 180, 220, 230]
        for name, kind, received in [
            ("synthetic_forecast", "forecast", first - pd.Timedelta(minutes=1)),
            ("synthetic_actual", "history_intensity", first + pd.Timedelta(hours=5)),
        ]:
            con.execute(
                "INSERT INTO snapshots VALUES (?,?,?,?,?,?,?,?,?)",
                [
                    name,
                    "synthetic_lab",
                    kind,
                    received.to_pydatetime(),
                    first.to_pydatetime(),
                    (first + pd.Timedelta(hours=4)).to_pydatetime(),
                    "synthetic",
                    "synthetic_fixture",
                    "",
                ],
            )
            rows = []
            for i, (f, a) in enumerate(zip(forecast, actual)):
                start = first + pd.Timedelta(minutes=30 * i)
                rows.append(
                    dict(
                        snapshot_id=name,
                        interval_start=start,
                        interval_end=start + pd.Timedelta(minutes=30),
                        forecast_gco2_kwh=f,
                        actual_gco2_kwh=a if kind == "history_intensity" else None,
                        intensity_index="synthetic",
                    )
                )
            insert_frame(con, "intensity_versions", pd.DataFrame(rows), ignore=False)
    jobs = [
        dict(
            job_id="synthetic_batch",
            earliest_start="2025-01-01T00:00:00Z",
            deadline="2025-01-01T04:00:00Z",
            duration_minutes=60,
            site_power_kw=1.0,
        )
    ]
    d = plan(config, jobs, "2025-01-01T00:00:00Z", scenario="SYNTHETIC_EVALUATION_LAB")
    simulate(config, d)
    evaluate(config, d, "2025-01-01T06:00:00Z")
    return config, query(config, "SELECT * FROM mart_job_comparison")
