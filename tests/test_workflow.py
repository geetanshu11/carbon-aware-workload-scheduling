"""Regressions for local execution, three-strategy comparisons, and time boundaries."""

import json

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from carbon_core import Config, ContractError, query, utc, warehouse, write_json
from carbon_evaluate import evaluate
from carbon_ingest import load_archive, replay
from carbon_report import build_html, summarize_comparisons
from carbon_schedule import compute_schedules, plan, simulate
from run_pipeline import main
from test_platform import archive_fixture, change_archive, forecast, job, run_lab


def test_all_null_numeric_columns_still_have_numeric_parquet_schema(tmp_path):
    config = Config(root=tmp_path / "runtime")
    source = archive_fixture(tmp_path / "source")

    def clear_values(body):
        for row in body["data"]:
            row["intensity"].update(forecast=None, actual=None)

    change_archive(source, "forecast", clear_values)
    change_archive(source, "history_intensity", clear_values)
    replay(config, source)
    schema = pq.read_schema(config.root / "silver/fixture/intensity.parquet")
    assert schema.field("forecast_gco2_kwh").type == pa.float64()
    assert schema.field("actual_gco2_kwh").type == pa.float64()
    assert (
        query(config, "SELECT actual_gco2_kwh FROM v_intensity_latest").actual_gco2_kwh.isna().all()
    )


def test_reusing_snapshot_id_cannot_change_availability_metadata(tmp_path):
    config = Config(root=tmp_path / "runtime")
    replay(config, archive_fixture(tmp_path / "source"))
    manifest = config.root / "bronze/fixture/manifest.json"
    body = json.loads(manifest.read_text())
    body["items"][0]["received_at"] = "2024-12-01T00:00:00Z"
    write_json(manifest, body)
    with warehouse(config) as con:
        with pytest.raises(ContractError, match="metadata"):
            load_archive(con, config, manifest)
    assert query(config, "SELECT min(received_at) t FROM snapshots").iloc[0, 0] == utc(
        "2025-01-01T00:00Z"
    )


def test_less_flexible_job_gets_capacity_before_flexible_job():
    jobs = [
        job("flexible", deadline="2025-01-01T03:00Z"),
        job("tight", minutes=180, earliest="2025-01-01T01:00Z"),
    ]
    values = forecast([100, 100, 10, 10, 20, 20, 30, 30])
    schedules, _ = compute_schedules(jobs, values, "2025-01-01T00:00Z", 1)
    counts = schedules[schedules.status == "scheduled"].groupby("strategy").size()
    assert counts.to_dict() == {"earliest": 2, "carbon": 1, "capacity_greedy": 2}
    greedy = schedules[schedules.strategy == "capacity_greedy"].set_index("job_id")
    assert greedy.loc["tight", "start_at"] == utc("2025-01-01T01:00Z")
    assert greedy.loc["flexible", "end_at"] == utc("2025-01-01T01:00Z")


def test_reordered_inputs_produce_identical_schedules_and_candidates():
    jobs = [job("b"), job("a"), job("c", minutes=30)]
    values = forecast([100, 100, 10, 10, 20, 20, 30, 30])
    expected = compute_schedules(jobs, values, "2025-01-01T00:01Z", 2)
    actual = compute_schedules(list(reversed(jobs)), values.iloc[::-1], "2025-01-01T00:01Z", 2)
    for first, second in zip(expected, actual):
        pd.testing.assert_frame_equal(first, second, check_exact=True)


def test_metrics_keep_unfinished_jobs_in_deadline_denominator(tmp_path):
    config = Config(root=tmp_path / "runtime", capacity=1)
    replay(config, archive_fixture(tmp_path / "source"))
    jobs = [job("fits"), job("impossible", minutes=60, deadline="2025-01-01T00:30Z")]
    decision = plan(config, jobs, "2025-01-01T00:00Z")
    simulate(config, decision)
    evaluate(config, decision, "2025-01-01T06:00Z")
    rows = query(config, "SELECT * FROM mart_strategy_summary")
    assert set(rows.requested_jobs) == {2}
    assert set(rows.completed_on_time) == {1}
    assert set(rows.on_time_pct) == {50}
    with warehouse(config) as con:
        content, metrics, _ = build_html(con, config, decision)
    assert all(row["paired_jobs"] == 1 for row in metrics["comparisons"])
    assert "The timestamps behind the decision" in content
    assert "deadline_too_short" in content
    assert "<script src=" not in content


def test_accuracy_uses_decision_forecast_and_evaluation_cutoff(tmp_path):
    config, result = run_lab(tmp_path / "lab")
    decision = result.iloc[0].decision_id
    row = query(config, "SELECT * FROM mart_forecast_accuracy").iloc[0]
    assert row.matched_intervals == 8
    assert row.mae_gco2_kwh == 27.5
    assert row.bias_gco2_kwh == 5
    with pytest.raises(ValueError, match="precede"):
        evaluate(config, decision, "2024-12-31T00:00Z")
    # Later data is excluded until its capture time, even if already on disk.
    with warehouse(config) as con:
        con.execute(
            "UPDATE snapshots SET received_at=? WHERE kind='history_intensity'",
            [utc("2025-01-02T00:00Z").to_pydatetime()],
        )
    evaluate(config, decision, "2025-01-01T07:00Z")
    row = query(config, "SELECT * FROM mart_forecast_accuracy").iloc[0]
    assert row.matched_intervals == 0 and pd.isna(row.mae_gco2_kwh)


def test_comparison_keeps_negative_savings_and_does_not_treat_missing_as_zero():
    row = dict(
        strategy="carbon",
        baseline_status="scheduled",
        strategy_status="scheduled",
        baseline_predicted_gco2=100.0,
        strategy_predicted_gco2=150.0,
        evaluated_difference_gco2=None,
        baseline_estimated_gco2=None,
        strategy_estimated_gco2=None,
    )
    carbon, greedy = summarize_comparisons(pd.DataFrame([row]))
    assert carbon["predicted_difference_pct"] == -50
    assert carbon["evaluated_difference_pct"] is None
    assert greedy["paired_jobs"] == 0 and greedy["predicted_difference_gco2"] is None


def test_cli_replay_simulate_report_and_rebuild_are_offline(tmp_path, monkeypatch, capsys):
    def network_forbidden(*args, **kwargs):
        raise AssertionError("Offline commands must not contact the API")

    monkeypatch.setattr("requests.Session.get", network_forbidden)
    archive_fixture(tmp_path / "source")
    root = str(tmp_path / "runtime")
    assert main(["replay", "--root", root, "--archive-dir", str(tmp_path / "source")]) == 0
    assert main(["simulate", "--root", root, "--decision-time", "2025-01-01T00:00Z"]) == 0
    assert main(["report", "--root", root]) == 0
    assert main(["verify", "--root", root]) == 0
    assert "second_replay_added_rows" in capsys.readouterr().out
    config = Config(root=root)
    assert query(config, "SELECT * FROM checkpoints").empty
    assert (config.root / "reports/latest.html").is_file()


def test_config_rejects_fractional_workers_and_invalid_timeout(tmp_path):
    with pytest.raises(ValueError, match="integer"):
        Config(root=tmp_path, capacity=1.5)
    with pytest.raises(ValueError, match="positive"):
        Config(root=tmp_path, timeout_seconds=0)
